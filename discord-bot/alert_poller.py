"""
Alert Poller - Fetches alerts from the AusAware API and tracks new incidents.
"""

import aiohttp
import asyncio
import hashlib
import logging
import re
import time
from collections import Counter
from datetime import datetime, timezone, timedelta
from typing import List, Dict, Any, Optional

from dotenv import load_dotenv
import alert_catalog

load_dotenv()

logger = logging.getLogger('nswpsn-bot.poller')


class AlertPoller:
    def __init__(self, api_base_url: str, api_key: str, database):
        self.api_base_url = api_base_url.rstrip('/')
        self.api_key = api_key
        self.db = database
        
        # API endpoints mapping.
        # NOTE: Some canonical alert_types share a single backend fetch and are
        # split out by `_extract_items` / dispatcher inspection:
        #   - 'bom_land' uses /api/v1/bom/warnings (the warnings response is split
        #     into bom_land / bom_marine by category at extraction time).
        #   - 'endeavour_planned' uses /api/endeavour/planned (current outages
        #     come back as 'endeavour_current').
        #   - 'essential_unplanned'/'essential_future' point at the Essential
        #     Energy backend endpoints.
        #   - 'cfa'/'deeca'/'vicses'/'emv'/'esta' share
        #     /api/vic-emergency/events — one feed carries every Victorian
        #     publisher; _extract_items splits on properties.agency. All five
        #     are alertable (the comment here claimed the last three were not,
        #     which stopped being true when the catalog gained them).
        #   - The interstate feeds are all RFS-shaped GeoJSON, refreshed
        #     upstream every 2 min (NT: 5 min) — the 60s cycle just sees an
        #     unchanged snapshot on the off-beats; seen-dedup absorbs it.
        #   - 'wire_article'/'wire_fleet' poll The Wire's public lists. The
        #     Wire went public (app_settings.wire_public) and both types left
        #     the catalog's `soon` state, so they are subscribable now. The
        #     visible:false gate in check_alerts stays regardless: wire_public
        #     is an owner toggle that can go back off, and an API key alone
        #     carries no user session, so "not readable" must keep meaning
        #     "skip without consuming the bootstrap" rather than "no posts".
        #   - 'firms' returns thousands of satellite fire pixels; _extract_items
        #     collapses them into ~100m clusters per pass (see _cluster_firms).
        # Endpoint per alert type, from shared/alert-catalog.json. Types with
        # a bespoke checker (user_incident, radio_summary) have no endpoint and
        # are deliberately absent — see _check_user_incidents / _check_radio_summary.
        self.endpoints = dict(alert_catalog.ENDPOINTS)
        
        # Track last seen pager message ID
        self.last_pager_id = 0

        # Per-source bootstrap tracking. A source is bootstrapped (all its
        # currently-active items marked seen, no alerts fired) on its first
        # SUCCESSFUL fetch after startup. This used to be one global
        # _first_poll flag flipped at the end of cycle 1 — but a source
        # whose first fetch failed (backend still booting after a shared
        # host restart, or a 30s timeout) was never bootstrapped, and on
        # cycle 2 every active item for it fired as "new": exactly the
        # restart flood the bootstrap exists to prevent.
        self._bootstrapped: set = set()

        # alert_type -> {incident guid: (warning rank, when it was last listed)},
        # so a fire whose warning level rises posts again even though its status,
        # which is what its id is built from, has not moved. In memory only: a
        # restart takes the levels it finds as its baseline, like the bootstrap.
        self._warning_ranks: Dict[str, Dict[str, tuple]] = {}

        # BOM alert type -> the states whose feed has been read, so a state
        # seen for the first time is taken as a baseline (see _bom_quiet).
        self._bom_states: Dict[str, set] = {}

        # Shared HTTP session — created lazily on first use so it binds to
        # the running event loop. The subscribed endpoints are fetched each 60s cycle;
        # reusing one session keeps TCP/TLS connections alive instead of
        # paying a fresh handshake per request. Closed via close().
        self._session: Optional[aiohttp.ClientSession] = None

    def _get_session(self) -> aiohttp.ClientSession:
        """Return the shared aiohttp session, (re)creating it if absent or
        closed. Must be called from within the running event loop."""
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession()
        return self._session

    async def close(self) -> None:
        """Close the shared HTTP session. Call on bot shutdown so aiohttp
        doesn't warn about an unclosed session / leaked connector."""
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None

    async def _fetch(self, endpoint: str) -> Optional[Dict[str, Any]]:
        """Fetch data from an API endpoint"""
        url = f"{self.api_base_url}{endpoint}"
        headers = {
            'Authorization': f'Bearer {self.api_key}',
            'User-Agent': 'AusAwareBot/1.0',
            'X-Client-Type': 'discord-bot'
        }

        try:
            session = self._get_session()
            async with session.get(url, headers=headers, timeout=aiohttp.ClientTimeout(total=30)) as response:
                if response.status == 200:
                    return await response.json()
                else:
                    logger.warning(f"API returned {response.status} for {endpoint}")
                    return None
        except asyncio.TimeoutError:
            logger.error(f"Timeout fetching {endpoint}")
            return None
        except Exception as e:
            logger.error(f"Error fetching {endpoint}: {e}")
            return None
    
    def _get_alert_id(self, alert_type: str, item: Dict[str, Any]) -> str:
        """Generate a unique ID for an alert"""
        if alert_type == 'rfs':
            # Use guid (unique incident ID from RFS) + status for re-alerting on status changes
            props = item.get('properties', {})
            guid = props.get('guid', '') or props.get('link', '') or props.get('title', '')
            return f"rfs_{guid}_{props.get('status', '')}"

        elif alert_type == 'firms':
            # One alert per ~100m cluster per satellite pass. cluster_glat/glon
            # are the snapped grid cell (set in _cluster_firms); acq_date+
            # acq_time identify the pass, so a later pass over the same cell
            # produces a new id and re-alerts (once per new pass).
            props = item.get('properties', {})
            glat = props.get('cluster_glat')
            glon = props.get('cluster_glon')
            sat = props.get('satellite_tag') or props.get('satellite') or ''
            acq = f"{props.get('acq_date', '')}{props.get('acq_time', '')}"
            return f"firms_{glat}_{glon}_{sat}_{acq}"

        elif alert_type.startswith('bom_'):
            # Use title + issued date (shared shape between bom_land/bom_marine)
            return f"{alert_type}_{item.get('title', '')}_{item.get('issued', '')}"

        elif alert_type.startswith('traffic_'):
            # Use the ID from properties
            props = item.get('properties', {})
            return str(props.get('id', '')) or hashlib.md5(str(item).encode(), usedforsecurity=False).hexdigest()[:16]

        elif alert_type.startswith('endeavour_'):
            # Use incident ID + suburb + streets to make unique
            # (same incident can have multiple street entries per suburb).
            # Same key shape for endeavour_current and endeavour_planned.
            incident_id = str(item.get('id', '')) or str(item.get('incidentId', ''))
            suburb = item.get('suburb', '') or item.get('location', '')
            streets = item.get('streets', '') or item.get('streetName', '')
            # Create hash of streets to keep ID shorter
            street_hash = hashlib.md5(str(streets).encode(), usedforsecurity=False).hexdigest()[:8] if streets else ''
            prefix = alert_type  # endeavour_current / endeavour_planned
            return f"{prefix}_{incident_id}_{suburb}_{street_hash}" if suburb else f"{prefix}_{incident_id}"

        elif alert_type == 'ausgrid':
            # Ausgrid outages - use OutageId or combine Suburb+StreetName
            outage_id = item.get('OutageId') or item.get('outageId', '')
            if outage_id:
                return f"ausgrid_{outage_id}"
            suburb = item.get('Suburb', '') or item.get('suburb', '')
            street = item.get('StreetName', '') or item.get('streetName', '')
            return f"ausgrid_{suburb}_{street}" if suburb else hashlib.md5(str(item).encode(), usedforsecurity=False).hexdigest()[:16]

        elif alert_type.startswith('essential_'):
            # Essential Energy outages — best-effort key off id-ish fields
            # The live shape keys on incidentId (e.g. "INCD-43264-w") — the
            # id/outageId spellings never matched, so every item fell through
            # to the md5-of-the-whole-dict fallback, and any field change
            # (customersAffected, lastUpdated) re-alerted as a new outage.
            outage_id = (item.get('incidentId') or item.get('id')
                         or item.get('outageId') or item.get('OutageId')
                         or item.get('reference'))
            if outage_id:
                return f"{alert_type}_{outage_id}"
            suburb = item.get('suburb') or item.get('Suburb') or ''
            street = item.get('street') or item.get('streetName') or item.get('StreetName') or ''
            if suburb or street:
                return f"{alert_type}_{suburb}_{street}"
            return hashlib.md5(str(item).encode(), usedforsecurity=False).hexdigest()[:16]

        elif alert_type in alert_catalog.keys_with_shape('outage_v1'):
            # The merged outage feed (/api/v1/outages): the distributor's own
            # id, which is unique with the distributor. Keyed on the id alone,
            # so a customer count or restore time that moves is not a second
            # outage.
            props = item.get('properties') or {}
            outage_id = props.get('id')
            if outage_id:
                return f"{props.get('distributor') or alert_type}_{outage_id}"
            return hashlib.md5(str(item).encode(), usedforsecurity=False).hexdigest()[:16]

        elif alert_type in alert_catalog.keys_with_shape('geo_fire_warning'):
            props = item.get('properties', {})
            guid = props.get('guid', '') or props.get('title', '')
            return f"{alert_type}_{guid}_{props.get('alertLevel', '')}"

        elif alert_type == 'act_ambulance':
            # ESA shape has no guid; id + status mirrors the incident feeds.
            props = item.get('properties', {})
            return f"act_ambulance_{props.get('id', '')}_{props.get('status', '')}"

        elif alert_type in alert_catalog.keys_with_shape('geo_fire'):
            # Interstate fire feeds are RFS-shaped: guid + status, so a status
            # transition re-alerts exactly like RFS above. guids arrive
            # source-namespaced (vic:…, qfd:…, wa:…, sa:cfs:…, ntf:…).
            props = item.get('properties', {})
            guid = props.get('guid', '') or props.get('title', '')
            return f"{alert_type}_{guid}_{props.get('status', '')}"

        elif alert_type in ('wire_article', 'wire_fleet'):
            # One Wire post = one alert. Keyed on the row id alone so edits
            # (which bump updated_at, never the id) can never re-alert.
            return f"{alert_type}_{item.get('id', '')}"

        elif alert_type == 'shark_report':
            # Upstream's own report id, which is stable — 4000 sampled, 4000
            # distinct. Keyed on the id ALONE, deliberately: Dorsal can edit a
            # report (there is an "Updated report" encounter type), and a
            # corrected species is not a second shark. The id must also stay
            # stable for longer than the feed window, or a report still being
            # served when seen_alerts prunes at 7 days would re-fire — which
            # is why the endpoint's default window is 48 hours.
            props = item.get('properties', {})
            return f"shark_{props.get('report_id', '')}"

        elif alert_type == 'user_incident':
            # User incidents from Supabase - use incident ID + latest log ID for update tracking
            incident_id = item.get('id', '')
            logs = item.get('logs', [])
            # Backend log order isn't guaranteed (embeds.py re-sorts for
            # display), so pick the newest by created_at/id rather than
            # trusting logs[0] — otherwise updates can fail to re-fire.
            dict_logs = [row for row in logs if isinstance(row, dict)]
            latest_log = max(
                dict_logs,
                key=lambda row: (str(row.get('created_at', '')), str(row.get('id', ''))),
                default=None,
            ) if dict_logs else None
            latest_log_id = latest_log.get('id', '') if latest_log else ''
            return f"user_{incident_id}_{latest_log_id}"
        
        # Fallback to hash
        return hashlib.md5(str(item).encode(), usedforsecurity=False).hexdigest()[:16]
    
    def _get_alert_timestamp(self, alert_type: str, item: Dict[str, Any]) -> datetime:
        """Extract the source timestamp from an alert item for sorting.

        Always returns a tz-AWARE datetime so mixed-source batches sort cleanly
        (a single naive value mixed with aware ones causes
        `can't compare offset-naive and offset-aware datetimes`).
        Naive parses are normalised to UTC; falls back to current UTC time
        if no timestamp is found.
        """
        def _aware(dt):
            if dt is None:
                return None
            if dt.tzinfo is None:
                return dt.replace(tzinfo=timezone.utc)
            return dt

        try:
            if alert_type == 'rfs':
                # RFS uses updatedISO (ISO format with timezone)
                props = item.get('properties', {})
                ts = props.get('updatedISO') or props.get('updated') or ''
                if ts:
                    return _aware(datetime.fromisoformat(ts.replace('Z', '+00:00')))

            elif alert_type == 'firms':
                # acq_datetime is the satellite acquisition time (ISO UTC).
                ts = item.get('properties', {}).get('acq_datetime', '')
                if ts:
                    return _aware(datetime.fromisoformat(ts.replace('Z', '+00:00')))

            elif alert_type.startswith('bom_'):
                # The backend's BomWarning shape carries `issued` — ISO-ish
                # local time for land warnings, RFC 2822 (mapped from the
                # feed's pubDate) for marine. The old top-level `pubDate`
                # read never matched the API payload, so every BOM alert
                # fell back to "now" and sorted arbitrarily. Try ISO first,
                # then RFC 2822; keep pubDate as a legacy fallback.
                ts = item.get('issued') or item.get('pubDate') or ''
                if ts:
                    try:
                        return _aware(datetime.fromisoformat(str(ts).replace('Z', '+00:00')))
                    except ValueError:
                        from email.utils import parsedate_to_datetime
                        try:
                            return _aware(parsedate_to_datetime(str(ts)))
                        except Exception:
                            pass

            elif alert_type.startswith('traffic_'):
                # The backend GeoJSON carries properties.created (ISO); the
                # old top-level `Created` read never matched, so traffic
                # alerts always sorted as "now". Keep Created as a legacy
                # fallback for raw-feed payload shapes.
                created = item.get('properties', {}).get('created') or item.get('Created')
                if created:
                    if isinstance(created, (int, float)):
                        # Convert ms to seconds if needed
                        if created > 1e12:
                            return datetime.fromtimestamp(created / 1000, tz=timezone.utc)
                        return datetime.fromtimestamp(created, tz=timezone.utc)
                    # Created can also arrive as a string — try numeric epoch
                    # first, then ISO, before falling through to "now".
                    if isinstance(created, str):
                        s = created.strip()
                        try:
                            num = float(s)
                            if num > 1e12:
                                return datetime.fromtimestamp(num / 1000, tz=timezone.utc)
                            return datetime.fromtimestamp(num, tz=timezone.utc)
                        except ValueError:
                            try:
                                return _aware(datetime.fromisoformat(s.replace('Z', '+00:00')))
                            except ValueError:
                                pass

            elif alert_type == 'shark_report':
                # When the shark was seen, not when we noticed. The backend
                # normalises upstream's epoch-ms into both an ISO string and
                # epoch seconds; prefer the seconds, which cannot be
                # misparsed, and keep the ISO as the fallback.
                props = item.get('properties', {})
                unix = props.get('reported_at_unix')
                if isinstance(unix, (int, float)) and unix > 0:
                    return datetime.fromtimestamp(unix, tz=timezone.utc)
                ts = props.get('reported_at') or ''
                if ts:
                    return _aware(datetime.fromisoformat(str(ts).replace('Z', '+00:00')))

            elif alert_type == 'wire_article':
                # First-publish time — stamped once server-side; edits bump
                # updated_at only, so this is monotonic per article.
                ts = item.get('published_at') or item.get('created_at') or ''
                if ts:
                    return _aware(datetime.fromisoformat(str(ts).replace('Z', '+00:00')))

            elif alert_type == 'wire_fleet':
                # Fleet rows have no published_at; the feed orders by created_at.
                ts = item.get('created_at') or ''
                if ts:
                    return _aware(datetime.fromisoformat(str(ts).replace('Z', '+00:00')))

            elif alert_type in alert_catalog.keys_with_shape(
                    'geo_fire', 'geo_fire_warning'):
                # RFS-shaped updatedISO. May be '' (SA rows whose wall-clock
                # date failed to parse) — falls through to now() below.
                ts = item.get('properties', {}).get('updatedISO', '')
                if ts:
                    return _aware(datetime.fromisoformat(str(ts).replace('Z', '+00:00')))

            elif alert_type == 'act_ambulance':
                # ESA carries an epoch-seconds `timestamp`, no updatedISO.
                ts = item.get('properties', {}).get('timestamp')
                if ts:
                    return datetime.fromtimestamp(float(ts), tz=timezone.utc)

            elif alert_type.startswith('endeavour_'):
                # The backend emits startTime + estimatedRestoration (the
                # old `estimatedRestoreTime` field name never matched, so
                # endeavour alerts always sorted as "now"). startTime =
                # when the outage began — the right chronological key;
                # restoration is a future estimate, kept only as fallback.
                ts = item.get('startTime') or item.get('estimatedRestoration') or ''
                if ts:
                    return _aware(datetime.fromisoformat(str(ts).replace('Z', '+00:00')))

            elif alert_type == 'ausgrid':
                # Ausgrid uses StartTime (ISO format)
                start_time = item.get('StartTime') or item.get('startTime', '')
                if start_time:
                    return _aware(datetime.fromisoformat(start_time.replace('Z', '+00:00')))

            elif alert_type.startswith('essential_'):
                # Essential Energy — sourceTimestamp is the ISO field the
                # backend actually stamps; the startTime spellings never
                # matched the live shape, so every item sorted as "now".
                ts = (item.get('sourceTimestamp') or item.get('startTime')
                      or item.get('StartTime') or item.get('start_time')
                      or item.get('plannedStart') or item.get('scheduledStart')
                      or '')
                if ts:
                    try:
                        return _aware(datetime.fromisoformat(str(ts).replace('Z', '+00:00')))
                    except Exception:
                        pass

            elif alert_type in alert_catalog.keys_with_shape('outage_v1'):
                # The merged outage feed: start_at is ISO 8601 UTC, or null
                # when the distributor gives none (then "now", below).
                ts = (item.get('properties') or {}).get('start_at') or ''
                if ts:
                    return _aware(datetime.fromisoformat(str(ts).replace('Z', '+00:00')))

            elif alert_type == 'user_incident':
                # User incidents use created_at (ISO format)
                ts = item.get('created_at', '')
                if ts:
                    return _aware(datetime.fromisoformat(ts.replace('Z', '+00:00')))

            elif alert_type == 'radio_summary':
                ts = item.get('created_at') or item.get('period_start', '')
                if ts:
                    return _aware(datetime.fromisoformat(ts.replace('Z', '+00:00')))

        except (ValueError, TypeError, KeyError) as e:
            logger.debug(f"Could not parse timestamp for {alert_type}: {e}")

        # Fallback to current time
        return datetime.now(timezone.utc)
    
    def _cluster_firms(self, features: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Collapse FIRMS pixel detections into ~100m clusters per satellite pass.

        A single satellite pass over an active fire lights up many adjacent
        375m pixels; alerting on each would flood channels. We snap every
        detection to a ~100m grid (3 decimal places ≈ 110m) and group by
        (grid cell, satellite, acquisition time) so all pixels from one pass
        over one spot collapse to a single alert. The representative pixel is
        the one with the highest fire-radiative-power (FRP); cluster_count and
        cluster_max_frp summarise the rest. A later pass over the same cell has
        a different acquisition time, so it re-alerts (once per new pass).
        """
        GRID = 3  # decimal places ≈ 110m
        clusters: Dict[tuple, Dict[str, Any]] = {}
        for f in features:
            props = f.get('properties') or {}
            lat = props.get('latitude')
            lon = props.get('longitude')
            if lat is None or lon is None:
                continue
            try:
                glat = round(float(lat), GRID)
                glon = round(float(lon), GRID)
            except (TypeError, ValueError):
                continue
            sat = props.get('satellite_tag') or props.get('satellite') or ''
            key = (glat, glon, sat,
                   props.get('acq_date', ''), props.get('acq_time', ''))
            try:
                frp = float(props.get('frp') or 0)
            except (TypeError, ValueError):
                frp = 0.0
            c = clusters.get(key)
            if c is None:
                clusters[key] = {'glat': glat, 'glon': glon,
                                 'rep': f, 'count': 1, 'max_frp': frp}
            else:
                c['count'] += 1
                if frp > c['max_frp']:
                    c['max_frp'] = frp
                    c['rep'] = f  # keep the most intense pixel as representative

        out: List[Dict[str, Any]] = []
        for c in clusters.values():
            rep = dict(c['rep'])
            props = dict(rep.get('properties') or {})
            props['cluster_count'] = c['count']
            props['cluster_max_frp'] = c['max_frp']
            props['cluster_glat'] = c['glat']
            props['cluster_glon'] = c['glon']
            rep['properties'] = props
            out.append(rep)
        return out

    # A cycle with more than this many new items in one source, making up more
    # than this share of it, is an upstream id change, not news (see
    # _new_alerts_for).
    REBASELINE_MIN_NEW = 200
    REBASELINE_SHARE = 0.5
    # The same test for each state of a feed merging several states' records,
    # with a lower floor: one state may have only a few hundred.
    REBASELINE_STATE_MIN_NEW = 50
    # Types the guard never applies to. A FIRMS id is the hotspot's own grid
    # cell, satellite and acquisition time, so no upstream change can re-key
    # it, and a big satellite pass is real news that can be most of the feed
    # (the feed used to start afresh each UTC day, so every afternoon's passes
    # were). The guard dropped them all, thousands of hotspots every evening
    # from at least 10 Dec 2026; the per-channel digest in bot.py is what
    # keeps a pass to one message.
    REBASELINE_EXEMPT = frozenset({'firms'})

    # How long a level is remembered once its incident leaves the feed, so one
    # that drops out for a few polls is still compared with what it was.
    WARNING_RANK_KEEP_S = 7 * 86400

    @staticmethod
    def _warning_rank(alert_type: str, item: Dict[str, Any]) -> int:
        """A record's place on its type's warning scale: 1 Advice, 2 Watch and
        Act, 3 Emergency Warning; 0 when it carries none of them."""
        token = alert_catalog.severity_token(alert_type, item)
        scale = alert_catalog.severity_tokens(alert_type)
        return scale.index(token) + 1 if token in scale else 0

    def _raised_warnings(self, alert_type: str, items: List[Dict[str, Any]]) -> tuple:
        """The incidents whose warning level rose since the last fetch.

        Returns ({alert id: the rank it rose from}, {guid: rank now}). The
        second is for _remember_warnings, once the fetch has been dealt with:
        a database error before then leaves the rise to be found again.

        Only the incident feeds. The warning feeds (geo_fire_warning) carry
        the level in their ids. An incident not met before is not a rise: it
        is new, and posts for that. A level that falls is only remembered, so
        easing off stays quiet and a second rise posts again.
        """
        if alert_type not in alert_catalog.keys_with_shape('geo_fire'):
            return {}, {}
        known = self._warning_ranks.get(alert_type, {})
        raised: Dict[str, int] = {}
        ranks: Dict[str, int] = {}
        for item in items:
            props = item.get('properties') or {}
            guid = props.get('guid') or props.get('link') or props.get('title')
            if not guid:
                continue
            rank = self._warning_rank(alert_type, item)
            # Listed twice in one fetch: the more serious one counts.
            ranks[guid] = max(rank, ranks.get(guid, 0))
            if guid in known and rank > known[guid][0]:
                raised[self._get_alert_id(alert_type, item)] = known[guid][0]
        return raised, ranks

    def _remember_warnings(self, alert_type: str, ranks: Dict[str, int]) -> None:
        """Keep this fetch's levels, and forget incidents long out of the feed."""
        now = time.monotonic()
        known = self._warning_ranks.setdefault(alert_type, {})
        known.update({guid: (rank, now) for guid, rank in ranks.items()})
        for guid in [g for g, (_, at) in known.items() if now - at > self.WARNING_RANK_KEEP_S]:
            del known[guid]

    @staticmethod
    def _record_state(item: Any) -> str:
        """The state a record says it is in (properties.state), '' for none."""
        props = item.get('properties') if isinstance(item, dict) else None
        return str(props.get('state') or '') if isinstance(props, dict) else ''

    @staticmethod
    def _outage_feed_unread(data: Any) -> bool:
        """True when a merged outage feed answer says a distributor in it has
        not been read: sources[].updated_at is null. An answer with no
        `sources` at all is taken as read."""
        sources = data.get('sources') if isinstance(data, dict) else None
        if not isinstance(sources, list):
            return False
        return any(isinstance(s, dict) and not s.get('updated_at') for s in sources)

    def _bom_quiet(self, alert_type: str, data: Any) -> set:
        """The states whose BOM warnings are being seen for the first time.

        One answer holds every state's feeds, and lists when each was read. A
        state that was missing (its feed down since the backend started, or an
        API from before the other states were added) arrives with everything
        already in force, which is a baseline and not news. Empty for other
        alert types, and for an answer that lists no feeds.
        """
        if not alert_type.startswith('bom_'):
            return set()
        body = data.get('data', data) if isinstance(data, dict) else None
        feeds = body.get('feeds') if isinstance(body, dict) else None
        category = 'marine' if alert_type == 'bom_marine' else 'land'
        read = {
            f.get('state') for f in (feeds or [])
            if isinstance(f, dict) and f.get('category') == category and f.get('updatedAt')
        }
        return read - self._bom_states.get(alert_type, set())

    async def _new_alerts_for(self, loop, alert_type: str, data: Any) -> List[Dict[str, Any]]:
        """The alerts in one fetched feed that have not been seen, marked seen."""
        items = self._extract_items(alert_type, data)
        raised, warning_ranks = self._raised_warnings(alert_type, items)
        bom_quiet = self._bom_quiet(alert_type, data)

        # On a source's first SUCCESSFUL fetch after startup, bootstrap
        # it: mark every currently-active item as seen without firing
        # an alert. Without this, a restart after downtime surfaces
        # every active outage / incident / pager hit as "new" — the
        # bot then tries to send thousands of messages at once,
        # saturates the 500-message queue, and drops a bunch of them
        # as "Message queue full". Production saw 2126 alerts on a
        # single restart cycle.
        #
        # Per-source (not a global first-cycle flag) so a source whose
        # first fetch failed still gets bootstrapped when it recovers,
        # instead of flooding on cycle 2. Counted as bootstrapped only once
        # the batch is written, so a failed write is tried again next cycle.
        if alert_type not in self._bootstrapped:
            logger.info(
                f"  → {alert_type}: Bootstrapping {len(items)} items "
                "(marking as seen, no alerts)"
            )
            batch = [(alert_type, self._get_alert_id(alert_type, item)) for item in items]
            await loop.run_in_executor(None, self.db.mark_alerts_seen_batch, batch)
            self._bootstrapped.add(alert_type)
            if bom_quiet:
                self._bom_states.setdefault(alert_type, set()).update(bom_quiet)
            self._remember_warnings(alert_type, warning_ranks)
            return []
        logger.debug(f"  → {alert_type}: {len(items)} items")

        # Build candidate list and check all at once (one DB query per few
        # hundred instead of one per alert). De-dupe by id WITHIN this cycle:
        # two distinct items can resolve to the same alert id (the
        # stable-fields fallback for alerts with no upstream id
        # collides when type/subtype/street/rounded-location match — e.g.
        # several flood road-closures on the same street). Without de-duping,
        # filter_unseen_alerts returns that id once per copy and we post
        # the identical alert several times in one batch.
        item_by_id = {}
        candidates = []
        for item in items:
            aid = self._get_alert_id(alert_type, item)
            if aid in item_by_id:
                continue
            item_by_id[aid] = item
            candidates.append((alert_type, aid))

        # Run synchronous DB calls in executor to avoid blocking the event loop
        unseen = await loop.run_in_executor(None, self.db.filter_unseen_alerts, candidates)
        if unseen:
            # Mark all unseen as seen in one batch commit
            await loop.run_in_executor(None, self.db.mark_alerts_seen_batch, unseen)
        self._remember_warnings(alert_type, warning_ranks)
        if bom_quiet:
            # Marked seen above, so only what these states issue next posts.
            # A warning also in a state already followed is news as usual.
            self._bom_states.setdefault(alert_type, set()).update(bom_quiet)
            before = len(unseen)
            unseen = [
                u for u in unseen
                if not set(alert_catalog.alert_states(alert_type, item_by_id[u[1]])) <= bom_quiet
            ]
            logger.info(
                f"{alert_type}: first read of {', '.join(sorted(bom_quiet))}, "
                f"{before - len(unseen)} warnings already in force marked as seen"
            )
        if not unseen and not raised:
            logger.debug(f"  → No new {alert_type} alerts")
            return []

        # Most of a feed new at once is not news: the ids changed upstream —
        # a source swapped behind an endpoint (the interstate road feeds
        # moving off Live Traffic's aggregate), or a new id scheme — and the
        # bot was not restarted to bootstrap it. Re-baseline quietly instead
        # of posting the whole feed to every channel subscribed without a
        # region. Real bursts stay well under half a feed.
        exempt = alert_type in self.REBASELINE_EXEMPT
        if (not exempt and len(unseen) > self.REBASELINE_MIN_NEW
                and len(unseen) > len(candidates) * self.REBASELINE_SHARE):
            logger.warning(
                f"re-baselining {alert_type}: {len(unseen)} of {len(candidates)} items new at once"
            )
            unseen = []

        # A feed merging several states' records (the road feeds) can have one
        # state's ids change — SA's roadworks becoming one record per job, VIC
        # moving to Transport Victoria's own API — while staying well under
        # half new as a whole. The same test for each state absorbs that state
        # alone, and the others' news still goes out.
        state_of = {aid: self._record_state(item_by_id[aid]) for _, aid in candidates}
        if not exempt and len(set(state_of.values()) - {''}) > 1:
            total = Counter(state_of.values())
            new = Counter(state_of[aid] for _, aid in unseen)
            quiet = {
                s for s, n in new.items()
                if s and n > self.REBASELINE_STATE_MIN_NEW and n > total[s] * self.REBASELINE_SHARE
            }
            for s in sorted(quiet):
                logger.warning(
                    f"re-baselining {alert_type} for {s}: {new[s]} of {total[s]} items new at once"
                )
            unseen = [u for u in unseen if state_of[u[1]] not in quiet]

        # Seen already, but under a higher warning than last time. Added after
        # the guards above, which are about ids changing, not levels.
        new_ids = {aid for _, aid in unseen}
        unseen = unseen + [(alert_type, aid) for aid in raised if aid not in new_ids]

        scale = alert_catalog.severity_tokens(alert_type)
        alerts = []
        for _, alert_id in unseen:
            item = item_by_id[alert_id]
            source_ts = self._get_alert_timestamp(alert_type, item)
            alert = {
                'type': alert_type,
                'id': alert_id,
                'data': item,
                'timestamp': source_ts.isoformat()
            }
            if alert_id in raised:
                # The token it rose from ('advice'), '' for no warning at all.
                was = raised[alert_id]
                alert['warning_was'] = scale[was - 1] if was else ''
                logger.info(f"Warning raised: {alert_type} - {alert_id} (was {alert['warning_was'] or 'none'})")
            else:
                logger.info(f"New alert: {alert_type} - {alert_id}")
            alerts.append(alert)
        return alerts

    async def check_alerts(self) -> List[Dict[str, Any]]:
        """Check all alert types for new alerts"""
        new_alerts = []

        # Single event-loop handle reused for all run_in_executor calls below,
        # so every sync DB call is offloaded off the gateway heartbeat path.
        loop = asyncio.get_event_loop()

        # Fetch all subscribed endpoints CONCURRENTLY. This loop used to fetch
        # each of the ~18 endpoints sequentially, every one with a 30s
        # timeout — so a single slow or unreachable source could stall the
        # whole cycle for minutes and delay EVERY source's alerts (and, with
        # @tasks.loop, push back the next cycle too). Now we first resolve
        # which alert types have subscribers (cheap local DB), then fire all
        # their HTTP fetches at once, so a cycle is bounded by the single
        # slowest fetch instead of the sum of all of them.
        subscribed = []  # [(alert_type, endpoint)]
        for alert_type, endpoint in self.endpoints.items():
            presets = await loop.run_in_executor(
                None, self.db.get_presets_for_alert_type, alert_type
            )
            if not presets:
                logger.debug(f"Skipping {alert_type} - no subscribers")
                continue  # Skip if no one is subscribed
            subscribed.append((alert_type, endpoint))

        # Fetch each DISTINCT endpoint once. Several alert types can share an
        # upstream feed — the five Victorian agencies all come off
        # /api/vic-emergency/events, and NT Fire & Rescue shares one with
        # Bushfires NT — so fetching per type pulled the same feed once per
        # subscribed agency, every cycle.
        unique_endpoints = list(dict.fromkeys(ep for (_, ep) in subscribed))
        results = await asyncio.gather(
            *[self._fetch(ep) for ep in unique_endpoints],
            return_exceptions=True,
        )
        by_endpoint = dict(zip(unique_endpoints, results))

        for alert_type, _endpoint in subscribed:
            data = by_endpoint.get(_endpoint)
            # _fetch swallows its own errors and returns None, but gather can
            # still surface an unexpected exception — treat it like no data.
            if isinstance(data, Exception):
                logger.warning(f"Fetch error for {alert_type}: {data}")
                continue
            # An empty list counts as no data too, as it always has: the
            # bootstrap waits for a feed with something in it. /api/v1/ wraps
            # a bare list, so there an empty one arrives as {data: []}.
            if not data or (isinstance(data, dict) and 'data' in data and not data['data']):
                logger.debug(f"  → No data returned for {alert_type}")
                continue

            # The Wire soft-launch gate: while The Wire is not live, its list
            # endpoints answer 200 with an empty list + visible:false. Treat
            # that as "cannot see" and skip WITHOUT consuming the bootstrap —
            # so the first fetch after the owner flips The Wire live marks the
            # whole back-catalogue as seen (no launch-day flood), and only
            # posts published AFTER that ever alert.
            if (alert_type.startswith('wire_') and isinstance(data, dict)
                    and data.get('visible') is False):
                logger.debug(f"  → {alert_type}: The Wire is not live — skipping")
                continue

            # The merged outage feed answers 200 with no features for a
            # distributor the backend has not read (not yet since a restart,
            # or switched off), and says so in sources[].updated_at. Skip it
            # like The Wire above, without consuming the bootstrap: an empty
            # bootstrap would be followed by every outage under way arriving
            # as new on the backend's first read.
            if (alert_type in alert_catalog.keys_with_shape('outage_v1')
                    and self._outage_feed_unread(data)):
                logger.debug(f"  → {alert_type}: distributor not read yet — skipping")
                continue

            # A source that fails here (a database error on its ids, say) is
            # skipped for this cycle. It used to end the cycle, and with it
            # every other source's alerts, user incidents and radio summaries.
            try:
                new_alerts.extend(await self._new_alerts_for(loop, alert_type, data))
            except Exception as e:
                logger.error(f"Error checking {alert_type} alerts: {e}")

        # Check user incidents from Supabase
        user_incident_alerts = await self._check_user_incidents()
        if user_incident_alerts:
            logger.info(f"Found {len(user_incident_alerts)} new user incidents")
        new_alerts.extend(user_incident_alerts)

        # Check for new rdio-scanner hourly summaries
        radio_summary_alerts = await self._check_radio_summary()
        if radio_summary_alerts:
            logger.info(f"Found {len(radio_summary_alerts)} new radio summaries")
        new_alerts.extend(radio_summary_alerts)

        # R2 fix: mark radio_summary alerts as seen only AFTER they have been
        # appended to new_alerts. This mirrors the filter_unseen / mark_seen
        # batching used above and narrows the window in which a crash could
        # lose a summary (previously mark-seen happened inside
        # _check_radio_summary before the alert was even returned).
        if radio_summary_alerts:
            for rs_alert in radio_summary_alerts:
                await loop.run_in_executor(
                    None, self.db.mark_alert_seen, 'radio_summary', rs_alert['id']
                )
        
        # Sort all alerts by source timestamp (oldest first) for chronological posting
        if new_alerts:
            new_alerts.sort(key=lambda a: self._get_alert_timestamp(a['type'], a['data']))
            logger.debug(f"Sorted {len(new_alerts)} alerts chronologically")
        
        return new_alerts
    
    async def _check_user_incidents(self) -> List[Dict[str, Any]]:
        """Check for new user-submitted incidents from Supabase"""
        new_alerts = []

        # Run synchronous DB calls in executor to avoid blocking the Discord
        # gateway heartbeat under Postgres latency (mirrors _check_radio_summary).
        loop = asyncio.get_event_loop()

        # Check if anyone is subscribed to user_incidents
        presets = await loop.run_in_executor(
            None, self.db.get_presets_for_alert_type, 'user_incident'
        )
        if not presets:
            return new_alerts

        # Fetch user incidents from backend API. None = fetch FAILED (as
        # opposed to a successful fetch with zero incidents) — skip the
        # cycle without consuming the bootstrap, so a backend that's still
        # booting doesn't cause a cycle-2 flood.
        incidents = await self._fetch_user_incidents()
        if incidents is None:
            return new_alerts

        # Bootstrap on the first successful fetch — mark currently-ready
        # incidents as seen without firing alerts. Same anti-flood
        # reasoning as check_alerts: restart after downtime would
        # otherwise re-emit every active user incident as new.
        if 'user_incident' not in self._bootstrapped:
            self._bootstrapped.add('user_incident')
            ready = [i for i in incidents if self._is_incident_ready(i)]
            for incident in ready:
                alert_id = self._get_alert_id('user_incident', incident)
                await loop.run_in_executor(
                    None, self.db.mark_alert_seen, 'user_incident', alert_id
                )
            if ready:
                logger.info(
                    f"  → user_incident: Bootstrapping {len(ready)} items "
                    "(marking as seen, no alerts)"
                )
            return new_alerts

        pending_seen = []
        for incident in incidents:
            # Skip incidents that don't have minimum required data
            # (prevents posting when marker just created but not filled in)
            if not self._is_incident_ready(incident):
                continue

            alert_id = self._get_alert_id('user_incident', incident)

            seen = await loop.run_in_executor(
                None, self.db.is_alert_seen, 'user_incident', alert_id
            )
            if not seen:
                # Use actual source timestamp for proper ordering
                source_ts = self._get_alert_timestamp('user_incident', incident)
                alert = {
                    'type': 'user_incident',
                    'id': alert_id,
                    'data': incident,
                    'timestamp': source_ts.isoformat()
                }
                new_alerts.append(alert)
                pending_seen.append(alert_id)
                logger.info(f"New user incident: {incident.get('title', 'Unknown')}")

        # Defer mark-seen until AFTER the alerts are appended (mirrors the
        # radio_summary path). Cross-cycle dedup is preserved because this
        # still completes before the function returns, but the window in
        # which a crash could drop an alert shrinks to these milliseconds.
        for alert_id in pending_seen:
            await loop.run_in_executor(
                None, self.db.mark_alert_seen, 'user_incident', alert_id
            )

        return new_alerts

    async def _check_radio_summary(self) -> List[Dict[str, Any]]:
        """Poll /api/v1/summaries/latest and emit an alert when a new summary id
        appears. The backend releases scheduled hourly rows just before the
        top-of-hour (release_at ~= hour-top - 30s) so this naturally fires
        within one poll tick of a new summary going live.

        NOTE: This function DOES NOT call mark_alert_seen. The mark-seen is
        deferred to check_alerts() after the alert is appended to new_alerts,
        so a crash between the is_alert_seen check and returning here does not
        permanently lose the summary. The is_alert_seen guard stays to avoid
        re-emitting within a single poll; the mark commits only once the
        alert has been handed back to the caller.
        """
        # Skip the heavy bits if nobody's subscribed
        loop = asyncio.get_event_loop()
        presets = await loop.run_in_executor(
            None, self.db.get_presets_for_alert_type, 'radio_summary'
        )
        if not presets:
            return []

        payload = await self._fetch('/api/v1/summaries/latest')
        if not payload:
            return []

        row = (payload.get('data') or {}).get('hourly')
        if not row or not row.get('id'):
            return []

        # Consume the bootstrap on the first SUCCESSFUL fetch — checked
        # BEFORE the seen guard, so a restart whose inherited summary is
        # already seen doesn't leave the bootstrap pending to swallow the
        # next genuinely-new summary.
        first_success = 'radio_summary' not in self._bootstrapped
        self._bootstrapped.add('radio_summary')

        alert_id = f"radio_summary_{row['id']}"
        seen = await loop.run_in_executor(
            None, self.db.is_alert_seen, 'radio_summary', alert_id
        )
        if seen:
            return []

        # Bootstrap — the latest summary the bot inherits at startup may
        # already be hours old; firing it as "new" once the bot reconnects
        # is misleading (and noisy if downtime spanned multiple summary
        # boundaries; a quiet hour summary then a backlog of new alerts is
        # the typical stack).
        if first_success:
            await loop.run_in_executor(
                None, self.db.mark_alert_seen, 'radio_summary', alert_id
            )
            logger.info(
                f"  → radio_summary: Bootstrapping {alert_id} (marking as seen, no alert)"
            )
            return []

        # Prefer created_at for chronological ordering alongside other alerts
        created_at = row.get('created_at')
        try:
            source_ts = (
                datetime.fromisoformat(created_at.replace('Z', '+00:00'))
                if created_at else datetime.now(timezone.utc)
            )
        except Exception:
            source_ts = datetime.now(timezone.utc)

        return [{
            'type': 'radio_summary',
            'id': alert_id,
            'data': row,
            'timestamp': source_ts.isoformat(),
        }]

    def _is_incident_ready(self, incident: Dict[str, Any]) -> bool:
        """Check if incident has minimum required data to be posted.
        
        Returns False for incidents that were just created but not filled in yet.
        Requires at least one of:
        - A type selected (not empty)
        - A log entry added
        - A responding agency selected
        """
        # Check if type is set (can be array or string)
        inc_type = incident.get('type')
        has_type = False
        if isinstance(inc_type, list) and len(inc_type) > 0:
            has_type = True
        elif isinstance(inc_type, str) and inc_type.strip():
            has_type = True
        
        # Check if has log entries
        logs = incident.get('logs', [])
        has_logs = len(logs) > 0
        
        # Check if has responding agencies
        agencies = incident.get('responding_agencies', [])
        has_agencies = isinstance(agencies, list) and len(agencies) > 0
        
        # Incident is ready if it has type, logs, or agencies
        return has_type or has_logs or has_agencies
    
    async def _fetch_user_incidents(self) -> Optional[List[Dict[str, Any]]]:
        """Fetch active user incidents from backend API.

        Returns None on a FAILED fetch (HTTP error / timeout / exception)
        so the caller can distinguish "backend unreachable" from "no
        incidents" — the bootstrap must only be consumed by a successful
        fetch, and a malformed-but-200 payload counts as failure too.
        """
        url = f"{self.api_base_url}/api/incidents?active=true"
        headers = {
            'Authorization': f"Bearer {self.api_key}",
            'Content-Type': 'application/json'
        }

        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url, headers=headers, timeout=aiohttp.ClientTimeout(total=30)) as response:
                    if response.status == 200:
                        incidents = await response.json()
                        if not isinstance(incidents, list):
                            return None

                        # Filter out RFS stubs client-side
                        incidents = [i for i in incidents if not i.get('is_rfs_stub')]

                        # Fetch incident logs for each incident
                        for incident in incidents:
                            incident_id = incident.get('id')
                            if incident_id:
                                logs = await self._fetch_incident_logs(incident_id)
                                incident['logs'] = logs

                        return incidents
                    else:
                        logger.warning(f"Backend returned {response.status} for user incidents")
                        return None
        except asyncio.TimeoutError:
            logger.error("Timeout fetching user incidents from backend")
            return None
        except Exception as e:
            logger.error(f"Error fetching user incidents: {e}")
            return None

    async def _fetch_incident_logs(self, incident_id: str) -> List[Dict[str, Any]]:
        """Fetch incident logs/updates from backend API"""
        url = f"{self.api_base_url}/api/incidents/{incident_id}/updates"
        headers = {
            'Authorization': f"Bearer {self.api_key}",
            'Content-Type': 'application/json'
        }

        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url, headers=headers, timeout=aiohttp.ClientTimeout(total=15)) as response:
                    if response.status == 200:
                        data = await response.json()
                        return data if isinstance(data, list) else []
                    return []
        except Exception as e:
            logger.debug(f"Error fetching incident logs: {e}")
            return []
    
    def _extract_items(self, alert_type: str, data: Any) -> List[Dict[str, Any]]:
        """Pull this alert type's records out of its endpoint's response.

        Driven entirely by shared/alert-catalog.json: `itemsPath` names the
        wrapping key and `discriminator` narrows a feed shared by several
        types (the five Victorian agencies, NT Fire & Rescue vs Bushfires NT,
        BOM land vs marine).

        This used to be a hand-written if/elif ladder ending in a bare
        `return []`, so a type that was wired up but missing a branch failed
        SILENTLY and simply never alerted. Anything unrecognised is now loud.
        """
        t = alert_catalog.type_def(alert_type)
        if t is None:
            logger.error(
                "No catalog entry for alert type %r — cannot extract items. "
                "Add it to shared/alert-catalog.json.", alert_type
            )
            return []

        if t.get('extract') == 'firms_cluster':
            # NASA FIRMS ships satellite fire PIXELS; cluster to ~100m so one
            # fire is one alert. Each returned item is a cluster representative.
            return self._cluster_firms(alert_catalog.items_from(data, alert_type))

        if t.get('extract') == 'bespoke':
            # user_incident / radio_summary never reach here — they have their
            # own checkers and no endpoint to poll.
            return []

        return alert_catalog.items_from(data, alert_type)
    
    async def check_pager(self) -> List[Dict[str, Any]]:
        """Check for new pager messages from API"""
        new_messages = []

        # Run sync DB calls in the default executor so a slow Postgres
        # commit can't block the gateway heartbeat.
        loop = asyncio.get_event_loop()

        # Check if anyone has pager subscriptions
        presets = await loop.run_in_executor(None, self.db.get_presets_for_pager)
        if not presets:
            logger.debug("Skipping pager - no subscribers")
            return new_messages

        logger.debug(f"Checking pager ({len(presets)} subscribers)...")

        # Fetch recent pager messages from API
        messages = await self._fetch_pager_from_api()
        logger.debug(f"  → Fetched {len(messages)} pager messages from API")

        pending_seen = []
        for msg in messages:
            # Use pager_msg_id as unique identifier
            pager_msg_id = str(msg.get('pager_msg_id', ''))
            if not pager_msg_id:
                continue

            msg_hash = f"pager_{pager_msg_id}"

            seen = await loop.run_in_executor(None, self.db.is_pager_seen, msg_hash)
            if not seen:
                # Parse and format the message
                # Returns None for test messages that should be filtered
                parsed = self._format_api_pager(msg)
                if parsed:
                    parsed['_msg_hash'] = msg_hash
                    new_messages.append(parsed)
                    # Defer mark-seen for REAL messages until after append
                    # (see below) so a crash can't drop an unsent pager alert.
                    pending_seen.append(msg_hash)
                    logger.info(f"New pager message: {parsed.get('capcode', 'UNKNOWN')} - {parsed.get('incident_id', '')} - {parsed.get('type', '')}")
                else:
                    # Filtered/test messages are never sent, so mark them seen
                    # immediately — there's nothing to lose and we want them
                    # suppressed on the next cycle.
                    await loop.run_in_executor(None, self.db.mark_pager_seen, msg_hash)
                    logger.debug(f"Filtered pager message (test/invalid): {pager_msg_id}")

        # Mark real messages seen AFTER they're appended to new_messages.
        # This still runs before check_pager returns, so the next poll cycle
        # (~30s later) sees them as seen and won't re-queue — cross-cycle
        # dedup is intact — while the crash-loss window shrinks to here.
        for msg_hash in pending_seen:
            await loop.run_in_executor(None, self.db.mark_pager_seen, msg_hash)

        return new_messages
    
    async def _fetch_pager_from_api(self) -> List[Dict[str, Any]]:
        """Fetch recent pager messages (NSW paging network) from the backend.

        Stays on /api/, not /api/v1/: when the database is slow or down,
        /api/pager/hits still answers from the hits the backend holds in
        memory, where /api/v1/pager/hits answers 503 and alerts would stop.
        """
        url = f"{self.api_base_url}/api/pager/hits"
        headers = {
            'Authorization': f'Bearer {self.api_key}',
            'User-Agent': 'AusAwareBot/1.0',
            'X-Client-Type': 'discord-bot'
        }
        
        # Get messages from the last 1 hour (for near-realtime alerts)
        params = {
            'hours': '1',
            'limit': '100'
        }
        
        try:
            session = self._get_session()
            async with session.get(url, headers=headers, params=params, timeout=aiohttp.ClientTimeout(total=30)) as response:
                if response.status == 200:
                    data = await response.json()
                    # API returns GeoJSON FeatureCollection, extract features
                    if isinstance(data, dict) and 'features' in data:
                        # Convert features to flat format for processing
                        messages = []
                        for feature in data.get('features', []):
                            props = feature.get('properties', {})
                            messages.append(props)
                        return messages
                    return []
                else:
                    logger.warning(f"API returned {response.status} for pager/hits")
                    return []
        except asyncio.TimeoutError:
            logger.error("Timeout fetching pager messages from API")
            return []
        except Exception as e:
            logger.error(f"Error fetching pager from API: {e}")
            return []
    
    def _format_api_pager(self, msg: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Format an API pager_hits response into our standard format"""
        message_text = msg.get('message', '')
        
        # Skip test pages
        if self._is_test_message(message_text):
            return None
        
        # Check if it's a stop message
        is_stop = 'stop message' in message_text.lower()
        
        # Parse type and category from message. The backend's parsed `type`
        # (sources/pager.ts parsePagerType) wins: it is what the map and logs
        # show and what the incident-type filter is chosen from. The local
        # regex is only a fallback for messages the backend could not parse.
        msg_type, category = self._extract_incident_type_and_category(message_text)
        api_type = str(msg.get('type') or '').strip()
        if api_type:
            msg_type = api_type
        api_call_class = str(msg.get('call_class') or '').strip().upper()
        if api_call_class:
            category = api_call_class
        if is_stop:
            msg_type = 'STOP MESSAGE'
            category = 'STOP'
        
        # Extract station code from raw message (e.g., "SNOPS12" from "SNOPS12 - 25-142476 - ...")
        station_code = self._extract_station_code(message_text)
        
        # Parse address details from message
        address_info = self._parse_address_from_message(message_text)
        
        return {
            'raw': message_text,
            'capcode': msg.get('capcode', ''),
            'station_code': station_code,
            'incident_id': msg.get('incident_id', ''),
            'type': msg_type,
            'category': category,
            'description': f"{msg_type} - {category}" if category and category != msg_type else msg_type,
            'alias': msg.get('alias', ''),
            'agency': msg.get('agency', ''),
            'address': address_info.get('address', ''),
            'suburb': address_info.get('suburb', ''),
            'council': address_info.get('council', ''),
            'postcode': address_info.get('postcode', ''),
            'coordinates': {
                'lat': msg.get('lat'),
                'lon': msg.get('lon')
            } if msg.get('lat') is not None and msg.get('lon') is not None else None,
            'timestamp': msg.get('incident_time', ''),
            'pager_msg_id': msg.get('pager_msg_id'),
            # 'station': an FRNSW page placed at the station that turned out;
            # the page names no incident location. The card must say so.
            'location': 'station' if msg.get('location') == 'station' else 'incident',
            'station': msg.get('station') if isinstance(msg.get('station'), dict) else None,
        }
    
    def _is_test_message(self, message: str) -> bool:
        """Check if a message is a test page that should be filtered"""
        if not message:
            return False
        upper = message.upper()
        test_patterns = [
            'DAILY TEST',
            'TEST PAGE',
            'WEEKLY TEST',
            'SUNDAY TEST',
            'DO NOT RESPOND',
            'NO ACTION REQUIRED'
        ]
        return any(pattern in upper for pattern in test_patterns)
    
    def _extract_station_code(self, message: str) -> str:
        """Extract station code from the start of a pager message"""
        if not message:
            return ''
        
        # Remove leading timestamp if present (HH:MM:SS)
        clean_msg = message.strip()
        time_match = re.match(r'^\d{2}:\d{2}:\d{2}\s+', clean_msg)
        if time_match:
            clean_msg = clean_msg[time_match.end():]
        
        # Station code is at the start, before the first " - "
        # Format: SNOPS12, SHBERRI7, ISBULLI1A, etc.
        match = re.match(r'^([A-Z]{2}[A-Z0-9]+)', clean_msg)
        if match:
            return match.group(1)
        
        return ''
    
    def _parse_address_from_message(self, message: str) -> Dict[str, str]:
        """Parse address, suburb, council, postcode from pager message"""
        result = {'address': '', 'suburb': '', 'council': '', 'postcode': ''}
        
        if not message:
            return result
        
        # Remove coordinates from end - handle various formats
        clean_msg = re.sub(r'\s*-?\s*\[[-\d.,\s]+\]\s*$', '', message)
        clean_msg = re.sub(r'\s*\([-\d.,\s]+\)\s*$', '', clean_msg)
        
        # Split by " - " to get parts
        parts = [p.strip() for p in clean_msg.split(' - ') if p.strip()]
        
        # Find the part that looks like an address (contains commas, ends with postcode)
        # Format: ADDRESS,SUBURB,COUNCIL (NSW),POSTCODE
        address_part = None
        
        # Work backwards to find address-like part
        for i in range(len(parts) - 1, -1, -1):
            part = parts[i]
            # Check if it contains comma-separated values with postcode
            if ',' in part:
                # Check for postcode at end
                postcode_match = re.search(r'(\d{4})\s*$', part)
                if postcode_match:
                    address_part = part
                    break
                # Also check if it contains NSW or council indicator
                if '(NSW)' in part.upper() or 'COUNCIL' in part.upper():
                    address_part = part
                    break
        
        # Fallback: use last part if it has commas
        if not address_part and len(parts) >= 1 and ',' in parts[-1]:
            address_part = parts[-1]
        
        if address_part:
            addr_parts = [a.strip() for a in address_part.split(',')]
            
            if len(addr_parts) >= 1:
                result['address'] = addr_parts[0]
            if len(addr_parts) >= 2:
                result['suburb'] = addr_parts[1]
            if len(addr_parts) >= 3:
                # Council might have (NSW) suffix
                council = addr_parts[2]
                result['council'] = council
            if len(addr_parts) >= 4:
                # Extract postcode from last part
                last_part = addr_parts[-1]
                postcode_match = re.search(r'(\d{4})', last_part)
                if postcode_match:
                    result['postcode'] = postcode_match.group(1)
            elif len(addr_parts) >= 3:
                # Postcode might be in the council part
                postcode_match = re.search(r'(\d{4})', addr_parts[-1])
                if postcode_match:
                    result['postcode'] = postcode_match.group(1)
        
        return result
    
    def _extract_incident_type_and_category(self, message: str) -> tuple:
        """Extract incident type and category from pager message
        
        Returns:
            tuple: (type, category) e.g. ('Bush Fire', 'FIRECALL')
        """
        if not message:
            return ('Pager Alert', '')
        
        # Categories (dispatch classifications) - expanded list
        categories = [
            'FIRECALL', 'STRUCTURE FIRE', 'VEHICLE FIRE', 'MVA', 
            'INCIDENT CALL', 'ASSIST AMBOS', 'ASSIST POLICE', 'ASSIST AMBULANCE',
            'HAZMAT', 'RESCUE', 'WATER RESCUE', 'ROAD RESCUE',
            'GRASS AND SCRUB', 'BUSH FIRE', 'GRASS FIRE', 'CAR FIRE',
            'RUBBISH FIRE', 'ILLEGAL BURN', 'SMOKE SIGHTING',
            'ALARM', 'AFA', 'AUTOMATIC FIRE ALARM', 'INVESTIGATION'
        ]
        category_pattern = '|'.join(re.escape(c) for c in categories)
        
        # Pattern 1: " - Type - CATEGORY - " (most common format)
        # e.g., " - Bush Fire - FIRECALL - "
        pattern1 = rf' - ([^-]+?) - ({category_pattern})\s*-'
        match = re.search(pattern1, message, re.IGNORECASE)
        if match:
            return (match.group(1).strip(), match.group(2).strip().upper())
        
        # Pattern 2: Category at end without trailing dash
        pattern2 = rf' - ([^-]+?) - ({category_pattern})\s*$'
        match = re.search(pattern2, message, re.IGNORECASE)
        if match:
            return (match.group(1).strip(), match.group(2).strip().upper())
        
        # Pattern 3: Just look for category anywhere after station code
        # Format: STATIONCODE - ID - Type - CATEGORY - address
        pattern3 = rf'^\w+ - [\d-]+ - ([^-]+?) - ({category_pattern})'
        match = re.search(pattern3, message, re.IGNORECASE)
        if match:
            return (match.group(1).strip(), match.group(2).strip().upper())
        
        # Pattern for known incident types (case insensitive)
        known_types = [
            'Car fire', 'Bush Fire', 'Grass', 'Grass Fire', 'Tree alight', 
            'Tree down', 'Tree down on power lines', 'Tree on fire',
            'MVA', 'MVA persons trapped', 'Motor vehicle accident',
            'AFA', 'Explosion', 'Structure/building/house fire', 'Shed fire',
            'Backyard fire', 'Assist Ambulance', 'Assist Police', 'Assist public',
            'Electrical appliance fire', 'Tip/rubbish fire', 'Unknown fire',
            'House fire', 'Building fire', 'Smoke in area', 'Smoke investigation',
            'Hazmat', 'Rescue', 'Water rescue', 'Search and rescue',
            'LPG leak', 'Gas leak', 'Fuel spill', 'Power lines down',
            'Illegal burn', 'Rubbish fire', 'Pile burn', 'Controlled burn',
            'Alarm', 'Automatic fire alarm', 'Investigation'
        ]
        
        for known_type in known_types:
            # Look for " - known_type - " pattern
            pattern = rf' - ({re.escape(known_type)}) - '
            match = re.search(pattern, message, re.IGNORECASE)
            if match:
                # Try to find category after
                category_match = re.search(rf'{re.escape(known_type)}\s*-\s*({category_pattern})', message, re.IGNORECASE)
                category = category_match.group(1).upper() if category_match else ''
                return (match.group(1).strip(), category)
        
        # Fallback: look for category alone and use it
        category_match = re.search(rf' - ({category_pattern}) - ', message, re.IGNORECASE)
        if category_match:
            return (category_match.group(1).strip(), category_match.group(1).strip().upper())
        
        # Last fallback: check for category without dashes
        category_match = re.search(rf'\b({category_pattern})\b', message, re.IGNORECASE)
        if category_match:
            return (category_match.group(1).strip(), category_match.group(1).strip().upper())
        
        return ('Pager Alert', '')
    
    def _hash_pager_message(self, message: str) -> str:
        """Create a hash for a pager message to detect duplicates"""
        if isinstance(message, dict):
            message = str(message)
        return hashlib.md5(message.encode(), usedforsecurity=False).hexdigest()

