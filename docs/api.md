# The public data API — `/api/v1/`

**Base URL: `https://api.forcequit.xyz`. Reference: signed in at `https://ausaware.forcequit.xyz/api-docs`.**

The data AusAware shows on its map — fire and emergency incidents, warnings,
hazards — available to scripts and servers with an API key. It is the same data,
from the same handlers, that the site's own pages read.

AusAware is an independent project. It relays what agencies publish in their
own public feeds; it is not affiliated with, endorsed by or acting for any of
them, and the data stays theirs. Credit NT Fire and Rescue Service wherever you
show its records — its feed asks not to be re-published, and the reference
repeats this on the fires endpoint.

This document is for people using the API and for anyone changing it. How the
backend is put together is in [`components/backend.md`](components/backend.md);
read [`../OPERATING-RULES.md`](../OPERATING-RULES.md) before changing anything.

---

## Getting a key

1. Sign in at ausaware.forcequit.xyz and open your profile → **API keys**.
   Request a key: a name, what it is for, and optionally which feeds you want,
   live, history or both.
2. Staff review the request and choose what the key may read — its **feeds**
   (below) — its per-minute limit (120 unless set otherwise) and, optionally,
   an expiry.
3. Once approved, press **Generate key** on the same card. The key
   (`ak_<prefix>_<secret>`) is shown **once**; only its hash is stored.

From the same card you can re-issue a key (new secret, same settings and
history) or delete it, and open the API reference. A person holds at most three
active keys.

Send the key on every request, either way:

```bash
curl -H "X-API-Key: ak_…" https://api.forcequit.xyz/api/v1/fires
curl -H "Authorization: Bearer ak_…" https://api.forcequit.xyz/api/v1/fires
```

**Keys are for scripts and servers, not web pages.** A request that carries a
key and a browser's `Origin` or `Sec-Fetch-Site` header is refused
(`403 api_key_browser_use`) — whichever site it comes from,
ausaware.forcequit.xyz included. A key in a web page
would be a key anyone could copy. Keys only read: GET (and HEAD), nothing else.

## Feeds and scopes

A key is granted **feeds**, each **live**, **history** or both — on the staff
page and the profile that is a table, one row per feed. *Live* is what the map
shows now, polled from each source and held in memory; *history* is the records
this server stored over time. Each ticked cell is one scope, written
`<feed>:<window>`:

| Feed | Scope(s) | Covers |
|---|---|---|
| Fires | `fires:live` · `fires:history` | Every fire service in one feed — NSW RFS, QLD Fire Department, VIC Emergency, WA DFES, SA CFS and MFS, NT Fire and Rescue, TasALERT — with the QLD Fire Department, WA DFES and TasALERT public warnings, plus satellite hotspots and fire danger ratings |
| Weather warnings | `warnings:live` · `warnings:history` | Bureau of Meteorology land and marine warnings |
| ACT Ambulance | `ambulance:live` · `ambulance:history` | ACT Ambulance Service incidents |
| Power outages | `outages:live` · `outages:history` | Electricity distributors in one feed — NSW (Endeavour Energy, Essential Energy, Ausgrid), VIC (AusNet, CitiPower, Powercor, Jemena), SA (SA Power Networks) and WA (Western Power, Horizon Power) ([below](#outages)) |
| Road hazards | `roads:live` · `roads:history` | Road incidents, roadworks, flooded roads and major events in NSW, QLD, VIC, SA and the ACT ([below](#roads)); NSW road fires, alpine conditions and council works |
| Public transport | `transport:live` | Vehicles, stops, lines, trips, departures, alerts |
| Aircraft | `aircraft:live` · `aircraft:history` | ADS-B positions, trails, photos; history replays past positions |
| Ships | `ships:live` | AIS vessel positions and details |
| Weather | `weather:live` | Current conditions, radar, the forecast grid, point forecasts |
| Beaches & sharks | `beaches:live` · `beaches:history` | Beachwatch, BeachSafe, SharkSmart reports |
| Pager messages | `pager:live` · `pager:history` | Pager hits from the Pagermon relay |
| Radio summaries | `summaries:history` | The hourly and ad-hoc radio summaries |

Every endpoint declares the one cell it serves, and a key reads it when it holds
that cell — nothing broader: there are no wildcards, and a feed added later is
granted to nobody until staff tick it. The reference lists each endpoint's cell
as `x-scopes`. A refusal names what was missing:

```json
{ "error": { "code": "api_key_scope_forbidden",
             "message": "This key's scopes do not cover this endpoint. It needs warnings:live." } }
```

No feed reaches anything about people or the receiving nodes — accounts and
profiles, user-submitted incidents, site statistics, node status — nor this
site's own reference data: boundaries, the radio site list and reception
transcripts are not part of the API. Nor are other people's pictures and words:
no key reads a camera image (traffic, QLD traffic and flood, airport or
fire-tower cameras) or the news outlets' RSS feeds, and `/traffic/all-feeds`
leaves out the camera records Live Traffic's aggregate feed carries.

**`read`** is the rule every key made before scopes still holds: GET on the
fixed list of paths keys could always read, on `/api/` and on `/api/v1/` alike.
That list is by path prefix and predates scopes, so it is broader in places: it
includes the per-agency fire feeds at their old paths, `/api/boundaries/` and
everything under `/api/radio/` — and it reaches `/api/v1/fires` and
`/api/v1/outages`, the fire and outage feeds it already read, merged. It once held the camera and news routes too; those
came off it with the cameras and news (2026-11-02). A scope that is neither
`read` nor a cell of the table grants nothing. New keys are granted feeds; a
request cannot ask for `read`.

## What is on `/api/v1/`

| Tag | Endpoint | Scope |
|---|---|---|
| Fires | `GET /api/v1/fires` — every fire service and the QFD, DFES and TasALERT warnings, one feed ([below](#fires)) | `fires:live` |
| Fires | `GET /api/v1/firms/hotspots` — satellite hotspots | `fires:live` |
| Fires | `GET /api/v1/rfs/fdr` — fire danger ratings and total fire bans by district | `fires:live` |
| Weather warnings (all states; each has `state`, `states` and `warningType`) | `GET /api/v1/bom/warnings` | `warnings:live` |
| Ambulance | `GET /api/v1/act-ambulance/incidents` | `ambulance:live` |
| Power outages | `GET /api/v1/outages` — every distributor this server reads, one feed ([below](#outages)) | `outages:live` |
| Power outages | `GET /api/v1/outages/areas` — each distributor's supply area, as outlines ([below](#outages)) | `outages:live` |
| Road hazards | `GET /api/v1/traffic/{incidents,roadwork,flood,fire,majorevent,alpine,lga}` ([below](#roads)) and each one's `/raw` · `/traffic/lga-incidents` · `/traffic/all-feeds` | `roads:live` |
| Public transport | `GET /api/v1/transport/{vehicles,lines,stops,alerts}` · `/transport/shape/{id}` · `/transport/trip/{date}/{tripId}/{instance}` · `/transport/departures/{stopId}` | `transport:live` |
| Aircraft | `GET /api/v1/adsb/aircraft` · `/adsb/trails` · `/adsb/photo/{hex}` · `/adsb/info/{hex}` | `aircraft:live` |
| Aircraft | `GET /api/v1/adsb/history` | `aircraft:history` |
| Ships | `GET /api/v1/marinetraffic/vessels` · `/marinetraffic/vessel/{id}` | `ships:live` |
| Weather | `GET /api/v1/weather/{current,radar,point}` · `/weather/grid/manifest` · `/weather/grid` | `weather:live` |
| Beaches & sharks | `GET /api/v1/beachwatch` · `/beachsafe` · `/beachsafe/beach/{slug}` · `/dorsal/reports` | `beaches:live` |
| Pager | `GET /api/v1/pager/hits` | `pager:live` |
| Pager | `GET /api/pager/filter-options` | `pager:history` |
| Radio summaries | `GET /api/v1/summaries` · `/summaries/latest` | `summaries:history` |
| History | `GET /api/v1/history` · `/history/incident/{source}/{source_id}` | the history of at least one stored feed (`*:history`) — see [Stored history](#stored-history) |
| History | `GET /api/v1/history/filters` | none — public |
| Reference | `GET /api/v1/agency/extended` · `/agency/extended/{slug}` | none — public |
| Service | `GET /api/v1/health` · `/api/v1/status` | none — public |
| — | `GET /api/v1/openapi.json` | any valid key |

Most of these are still served at their old `/api/…` path as well, the same
handler with the same scope, until that path is retired. Not on `/api/v1/`, and
not readable by a key in the feed form: the per-agency fire incident and
warning feeds (`/api/rfs/incidents`, the safer places list `/api/rfs/safer-places`, `/api/qld-fire/incidents` and `/warnings`,
`/api/vic-emergency/events` and `/fire-danger`, `/api/nt-fire/incidents`,
`/api/wa-emergency/incidents` and `/warnings`, `/api/sa-fire/cfs` and `/mfs`,
`/api/tas-alert/…`, its fire bans and safer places included),
and each distributor's outage routes (`/api/endeavour/…`, `/api/essential/…`,
`/api/ausgrid/…`), which this site's map and live page and the Discord bot
read — keys read them merged, at `/api/v1/fires` and `/api/v1/outages` —
boundaries (`/api/boundaries/…`, the council names included),
the radio site list, reception transcripts, and the camera and news routes
(`/api/traffic/cameras`, `/api/qld/…`, `/api/aviation/…`,
`/api/centralwatch/…`, `/api/news/…`) and IronSights' data breach tracker
(`/api/breaches`), which no key reads at all. The breach tracker's archived
history (source `breach`) is in no history scope either.

`/api/beachsafe/details` has no `/api/v1/` twin: it is always empty (use
`/beachsafe/beach/{slug}`), and it goes when the old paths are retired.

### Roads

`/traffic/incidents`, `/traffic/roadwork`, `/traffic/flood` and
`/traffic/majorevent` carry every state the site reads, NSW's records first:

| State | From | Licence |
|---|---|---|
| NSW | Live Traffic NSW (Transport for NSW) | |
| QLD | QLDTraffic (Department of Transport and Main Roads), councils' events credited to the council | CC BY 4.0 |
| VIC | Transport Victoria's planned and unplanned road disruptions | CC BY 4.0 |
| SA | The Department for Infrastructure and Transport: roadworks, incidents, the closures and detours on Traffic SA's map, and the outback road report | CC BY 4.0 |
| ACT | Roads ACT: approved traffic-management plans and unplanned closures | |
| TAS | TasALERT: road closures only, not roadworks or crashes | |

Every record says its `state`, its publisher (`source`) and the attribution
that publisher asks for (`credit`) — show the credit with the record.
`?state=QLD,SA` keeps only those states (`400 validation_failed` for one the
feed does not know). Each record sits on the feed for its kind — a QLD flooded
road on `/traffic/flood`, an ACT event closure on `/traffic/majorevent` — and
other states' times are ISO 8601 in UTC where NSW's are unix milliseconds
written as text. `/traffic/fire`, `/traffic/alpine` and `/traffic/lga` are
NSW's alone. There used to be a `/traffic/works`, Live Traffic's re-share of
the other states; it is gone, its records now on the feed for their kind.

SA lists its roadworks site by site, a record for each cross street along a
job. Here each job is one record, pinned at the site nearest its middle: its
`roads` names the suburbs at either end ("Barrier Highway, Cockburn to
Paratoo"), its `otherAdvice` says how many sites over what distance and what
they do to traffic ("59 sites over 373 km. Shuttle flow at each."), and
`sites` lists every one in order along the road. Its `encodedPolylines` are
the road between the end sites, from the Department for Infrastructure and
Transport's drawing of SA's main roads (its Functional Hierarchy, CC BY 3.0
AU), which covers about nine in ten roadwork sites; a job on a road it does
not draw has no line. Sites that restrict nothing — no lane closed and no
speed limit — are left out. A job keeps its `id` while SA adds sites to it or
moves its end, which SA does as the works go on.

### Fires

`GET /api/v1/fires` is every fire service's incidents in one GeoJSON
FeatureCollection — NSW RFS, the QLD Fire Department, VIC Emergency, WA DFES,
SA CFS and MFS, NT Fire and Rescue and TasALERT — together with the public
warnings the QLD Fire Department, WA DFES and TasALERT issue, each record in the same shape:

| Property | |
|---|---|
| `id` | Stable across polls, built from the agency's own id |
| `source` | `rfs`, `qld_fire`, `qld_warning`, `vic_emergency`, `nt_fire`, `wa_incident`, `wa_warning`, `sa_cfs`, `sa_mfs`, `tas_incident` or `tas_warning` — the same names stored history uses |
| `kind` | `incident` — something a service is attending — or `warning`, a public warning QFD, DFES or TasALERT has issued for an area (`qld_warning`, `wa_warning`, `tas_warning`), often for an incident also in the feed. A Tasmanian incident can have several, at different levels: a warning's `details.incidentRef` is its incident's `details.eventRef` |
| `agency` | The publishing service: `RFS`, `QFD`, `CFA`, `SES`, `DFES`, `SACFS`, `SAMFS`, `NTFRS`, `TasALERT`, … |
| `state` | `NSW`, `QLD`, `VIC`, `NT`, `WA`, `SA` or `TAS` |
| `layer` | `fire`, or `flood` / `hazard` for the other incidents these services publish (and `hazard` for any kind of record not known yet) |
| `title`, `status`, `location` | As the agency words them |
| `category` | What it is as the agency classes it — "Grass Fire", "Building Fire", …; for a warning, the hazard ("Bushfire") |
| `alert_level` | Advice, Watch and Act, Emergency Warning — or empty / "Not Applicable" |
| `responsible_agency` | As the agency gives it |
| `updated_at` | Last update, ISO 8601 UTC; `null` when the agency gives no time with a zone — then `details.updated` has its own wording |
| `is_active` | `false` once closed (only with `all=1`) |
| `polygons` | Fire grounds, burnt areas or warning areas, outer rings of `[longitude, latitude]`; empty when none |
| `details` | The agency's own extra fields under their own names (RFS `size`, `councilArea`; QFD `vehiclesOnScene`; VIC `capEvent`, `text`; WA `region`; SA `district`; …) |

The services publish more than fires — VIC Emergency carries floods and other
hazards, the QLD and NT services rescues and hazmat — and those come too,
tagged by `layer`. Filters, each a comma list: `source=`, `state=` (any case),
`layer=` (`layer=fire` for fires only) and `kind=` (`kind=incident` leaves the
warnings out); an unknown value is a `400 validation_failed` naming it. Closed
records are left out unless `all=1`. The collection also carries `sources`,
one entry per feed asked for — each service, and the QFD, DFES and TasALERT warnings —
with its `kind`, how many records it gave (after the filters) and when this
server last read it (`updated_at`, `null` if it has not yet) — so a service
that is down shows as missing, not as having no fires. Records from NT Fire and
Rescue are theirs: credit NTFRS if you republish them.

### Outages

`GET /api/v1/outages` is the outages of every electricity distributor this
server reads in one GeoJSON FeatureCollection, unplanned and planned, now and
to come, each record in the same shape. The distributors, in the order the
answer lists them:

| State | `distributor` |
|---|---|
| NSW | `endeavour` (Endeavour Energy), `essential` (Essential Energy), `ausgrid` (Ausgrid) |
| VIC | `ausnet` (AusNet), `citipower` (CitiPower), `powercor` (Powercor), `jemena` (Jemena) |
| SA | `sapn` (SA Power Networks) |
| WA | `westernpower` (Western Power), `horizon` (Horizon Power) |

| Property | |
|---|---|
| `id` | The distributor's own id; unique with `source` |
| `source` | What stored history files it under, so `/history?source=…&source_id=<id>` finds its past: `endeavour_current` (unplanned) or `endeavour_planned`; `essential_current` (unplanned), `essential_planned` (planned, under way) or `essential_future` (to come); for every other distributor its own name, the same as `distributor` |
| `distributor` | One of the names in the table above |
| `state` | The state the distributor's network is in: `NSW`, `VIC`, `SA` or `WA` — or `QLD` for an Essential Energy outage in the southern Queensland towns it supplies |
| `kind` | `unplanned` (a fault) or `planned` (scheduled work) |
| `status` | `active` — the power is off now (every unplanned outage, and planned work under way) — or `scheduled`, planned work not yet started. Decided from the start time each time the feed is read |
| `area` | The suburb or locality as the distributor names it; empty when it gives none |
| `customers_affected` | Customers without power; 0 when not given |
| `cause` | As the distributor gives it; empty when not given |
| `start_at`, `restore_at`, `updated_at` | When the power went or goes off, when it is expected back, and the distributor's last update — ISO 8601 UTC, or `null` when not given or not readable (then `details` has it as written) |
| `polygons` | The outage area's outline, outer rings of `[longitude, latitude]`; empty when the distributor gives none (of the NSW distributors, only Essential Energy gives one) |
| `details` | The distributor's own extra fields under their own names; what is in it differs by distributor (Endeavour Energy `streets`, `postcode` and its own `status` wording; Essential Energy `title`; Ausgrid `streets`, `status` in words, `power_status` as Ausgrid writes it, and `reason`) |

The geometry is the distributor's marker, or `null` when it gives no position.
Every time in the answer is ISO 8601 UTC. Distributors write theirs in local
time, most with no zone; each is read in its own state's time zone, daylight
saving included, so nothing in the answer is local time. Filters, each a comma
list in any case: `state=` (`NSW`, `VIC`, `QLD`, `SA`, `WA`), `distributor=`,
`kind=` and `status=` (`status=active` for the power off now); an unknown value
is a `400 validation_failed` naming it. The collection also carries `sources`,
one entry per distributor asked for (with `state=`, the distributors of those
states), with its `name` and `state`, how many outages it gave (after the
filters) and when this server last read all of its feeds (`updated_at`, `null`
if one has not been read yet or the distributor is switched off — its count of
0 then does not mean it has no outages). Planned work is listed as far ahead as
each distributor publishes it; Ausgrid lists it up to 30 days ahead, so most
of its records are `scheduled`. Distributors are read every one to fifteen
minutes.

`GET /api/v1/outages/areas` is each distributor's supply area — whose outages
to expect where — as one GeoJSON FeatureCollection, read with the same
`outages:live` scope. There is one feature per distributor that publishes its
area (`ausgrid`, `citipower`, `powercor`, `jemena`); the others publish none
and have no feature. The
geometry is a `Polygon` or `MultiPolygon` of closed rings of
`[longitude, latitude]` to four decimals, and the properties are
`distributor`, `name` and `state`. The outlines are simplified for drawing on
a map — within about 200 m of the distributor's own, with islets and pockets
under about 1 km² left out — and are not a statement of who supplies an
address. `sources` lists the distributors that publish an area, each with its
`name`, `state` and when this server read the area it is serving
(`updated_at`, `null` when it has none: not read yet, the read failed, or the
distributor is switched off — it then has no feature). It takes no parameters.
Each area is read at most once a day, and the answer may be reused for a day
(`Cache-Control: private, max-age=86400`) once every area has been read.

### Stored history

`/history` serves what this server stored from each source over time —
by default one record per incident, its latest, newest first — and
`/history/incident/{source}/{source_id}` every stored snapshot of one
incident. Records carry the archived source they came from (`source`), and a
key reads an archived source when it holds that feed's history:

| Feed | Archived `source` |
|---|---|
| `fires:history` | `rfs`, `qld_fire`, `qld_warning`, `vic_emergency`, `nt_fire`, `wa_incident`, `wa_warning`, `sa_cfs`, `sa_mfs`, `tas_incident`, `tas_warning` |
| `warnings:history` | `bom_land`, `bom_marine` |
| `ambulance:history` | `act_ambulance` |
| `roads:history` | `traffic_incident`, `traffic_roadwork`, `traffic_flood`, `traffic_fire`, `traffic_majorevent`, `traffic_alpine`, `traffic_lga` (every state's, each under its kind), and `traffic_works` (older records only) |
| `outages:history` | `endeavour_current`, `endeavour_planned`, `endeavour_maintenance`, `ausgrid`, `essential_current`, `essential_planned`, `essential_future`, `ausnet`, `citipower`, `powercor`, `jemena`, `sapn`, `westernpower`, `horizon` |
| `beaches:history` | `dorsal` |
| `pager:history` | `pager` |

So `fires:history` reads the stored history of every fire service and the QFD,
DFES and TasALERT warnings, but not the BOM's (`bom_land`). Without `?source=`, a key's answer holds only the sources it
covers; naming one it does not is a `403 api_key_scope_forbidden` that says
which. `?feed=fires,roads` names feeds of this table instead — every archived
source of each; with `?source=` too, the sources named must be in those feeds
(`400 validation_failed` otherwise, and for a feed the table does not have);
a feed whose history the key does not hold is a `403` naming it. People's own reports (`user_incident`) are never readable through a key.
Because the answer depends on the key, it comes with
`Cache-Control: private, no-store`. In the reference these endpoints list
`*:history` as their `x-scopes`: the history of any feed in the table above
gets in (`aircraft:history` and `summaries:history` have endpoints of their
own, so they do not), and the answer is narrowed to the feeds the key holds.

`full=1` puts each record as the source gave it in `data`; add
`fields=status,alertLevel,size` to keep only those keys of it. That is how to
read one incident's every snapshot cheaply: an RFS record otherwise carries
the whole fire perimeter each time.

Page with `cursor` (the previous page's `next_cursor`); `offset` works too, up
to 10,000. `total` is the number of matching records, or 0 when they could not
be counted in time, and is not computed for a page fetched by cursor. A page
that some part of the archive did not answer in time is not served: it is a
`503 service_unavailable` naming the tables in `details.failed_tables`, so a
short page never reads as the whole answer. `/history/filters` (public)
lists the sources, categories, statuses and states there are to filter by,
with counts. It takes the same window parameters as `/history` (`since`,
`until`, `date_from`, `date_to`, `hours`, `days`) and reads them the same
way, so a count is the `total` the matching `/history?unique=1` search
returns; with none of them it counts everything stored, as `/history` does.
In `/history?unique=1`, `category`, `subcategory`, `status` and `severity`
match ignoring case, as the filter counts fold them; `search`, `title` and
`location` match the text as typed, with `%` and `_` taken literally.

Pager messages have three more filters. `type` takes incident types
(`MVA,Bush Fire`), ignoring case and spacing. When the search is pager-only
(`source=pager`), `subcategory` is the capcode and matches without leading
zeros, and `category` is the agency (`NSWRFS`, `FRNSW`, `SES`, `VRA`, ...),
which also matches older rows that kept Pagermon's own wording. Each takes a
comma-separated list, where any value matches; filters that are set must all
match. `GET /api/pager/filter-options` lists the choices for a window (`hours`,
or `date_from`/`date_to`; with neither, the last 31 days): incident types and
agencies with message counts, and every capcode Pagermon knows, with alias and
agency.

These were `/api/v1/data/history…` at first (the v1 twin of
`/api/data/history`, which keeps its name). That old v1 name still answers for
now, for this site's pages opened before they moved, and is not in the
reference; use `/history`.

## Versions

`/api/v1/` is the public data API. Within v1 a change only adds: new endpoints,
new fields, new optional parameters. Removing or renaming something, or
changing what a field means, is a new version.

Before v1 had any outside users (2026-11-02), its shape was still being
settled, and some of it changed: the per-agency fire feeds, then each
distributor's outage routes, were merged into `/api/v1/fires` and
`/api/v1/outages` and left v1; the camera and news routes left it;
`/traffic/works` became part of the feed for each record's kind; and
`/data/history` became `/history`.

Each v1 endpoint is also still served at its original `/api/…` path, by the
same handler. The old path answers exactly as it always did — same body, same
errors — and is there for the clients that use it now. Once every client of a
feed has moved to `/api/v1/`, its old path is retired. Staff can see, per key,
how many requests still use unversioned paths (Moderation → API keys,
**Unversioned**), which is how they tell who to warn first.

Not part of the versioned API, and staying where they are for good:

- **Site-internal routes** — accounts, profiles, staff tools, tickets, the
  Wire, the editor, the dashboard, key management. They serve this site's
  pages, not third parties, and are not a public contract.
- **Machine endpoints with callers that cannot move**: the feeder-node routes
  (`/api/node-ingest/`, `/api/node-enrol`, `/api/node-updates/`, the node
  WebSocket) — an agent that receives a 404 deletes the data it was sending;
  the scanner feed (`/api/scanner-ingest/`), the transcription service
  (`/api/whisper/`), the Discord dashboard's OAuth callback.
- **`/api/health` and `/api/status`** — monitors point at them. Both are on
  `/api/v1/` as well.

## Requests and responses

**JSON, wrapped.** Every v1 answer that is not GeoJSON is an object with the
payload under `data`:

```json
{ "data": { "warnings": [ … ], "count": 3, "counts": { "land": 3, "marine": 0 } } }
```

**GeoJSON is not wrapped.** A FeatureCollection is answered as itself, so
GeoJSON tools can read the response directly. Coordinates are
`[longitude, latitude]` (WGS84), as GeoJSON has them.

**Field names.** Names the API itself defines — `data`, `error`, query
parameters, and every field of an endpoint made for this API, such as
`/api/v1/fires` — are `snake_case`. A feed carried over from the old paths
keeps the field names it always had, which for some are camelCase
(`alertLevel`, `updatedISO`): the map, the bot and existing clients read those
names, and v1 does not rename them.

**Times** take the form each feed gives them, and the reference says which:
an ISO 8601 timestamp (with its offset), unix seconds, or text for display
(`updated`, `issued`). Where a record has both, the ISO field (`updatedISO`,
`acq_datetime`) is the one to compute with. Times this API writes itself —
stored history's `fetched_at_iso` and `last_seen_iso`, the filters' date range,
every time in `/fires` and `/outages` —
are ISO 8601 in UTC (`…Z`) on `/api/v1/`. (The old paths write those as Sydney
wall-clock time with no offset, and still do.)

**Query parameters** are listed per endpoint; a parameter given twice is read by
its first value. An optional switch such as `all=1` reads anything else as
"off"; a required parameter that is missing or wrong is a
`400 validation_failed`, with the failing fields in `details.issues`.

**How fresh.** Most feeds are served from memory, refreshed from their source on
its own cadence — every fifteen seconds or so for aircraft, every one to fifteen
minutes for the rest — so asking more often than that gains nothing. The fire
danger ratings change a few times a day and are read from the RFS at most every
ten minutes. Some endpoints read their source when asked instead — the traffic
`/raw` feeds, a vessel's details, and the transport endpoints, which keep each
answer for a few seconds; the reference says so on each. Some responses carry their
own `Cache-Control`; an error is never marked cacheable.

**When a source can't be read.** A feed served from memory keeps answering with
its last good data. An endpoint that reads its source when asked answers an
error on `/api/v1/` — `503 service_unavailable`, or `502` where the source
answered but gave nothing usable — so an outage never reads as "nothing to
report". (The old `/api/…` paths answered an empty list in some of those cases,
and still do.)

**Rate limit.** Per key, per minute — 120 unless staff set otherwise. Over it:
`429 rate_limited`. Requests refused for scope or path count against the limit
too.

## Errors

```json
{ "error": { "code": "rate_limited", "message": "This key is limited to 120 requests per minute" } }
```

`code` is stable — branch on it. `message` is for people and may change.
`details` appears for some codes.

| Status | `code` | When |
|---|---|---|
| 400 | `validation_failed` | A query parameter is missing or not valid |
| 401 | `unauthorized` | No key |
| 401 | `token_origin`, `token_expired`, `token_invalid` | A browser session token (the site's own pages) that is not valid here |
| 403 | `invalid_api_key` | The key is wrong, revoked or expired |
| 403 | `api_key_browser_use` | A key sent from a web page |
| 403 | `api_key_scope_forbidden` | The key's scopes do not cover the endpoint |
| 403 | `api_key_path_forbidden` | A `read` key on a path outside its list |
| 403 | `forbidden` | Not allowed for another reason |
| 404 | `not_found` | No endpoint at that path, or nothing by that id |
| 429 | `rate_limited` | Over the key's per-minute limit |
| 502 | `service_unavailable` | The source the endpoint reads answered, but with an error or nothing usable |
| 503 | `auth_unavailable` | The key could not be checked just now |
| 503 | `service_unavailable` | Something the endpoint depends on is down |
| 500 | `internal_error` | A fault on this side |

The unversioned `/api/…` paths keep the error bodies they always had.

## The reference: `openapi.json` and `/api-docs`

`GET /api/v1/openapi.json` is the OpenAPI 3.1 description of `/api/v1/`, and
every valid key may fetch it — a `read` key too. It is **filtered to the key**:
the public endpoints plus the ones its scopes reach. It is not wrapped in
`data`, so tools can read it as it is, and it is never cached.

The readable reference is a page on the site, linked to your account:
`https://ausaware.forcequit.xyz/api-docs`, and the **API docs** button on your
profile's API keys card. Sign in and it shows the description as far as your
**active** keys reach — every endpoint at least one of them can read, plus the
public ones; a revoked or expired key adds nothing. Owner and staff see the
whole document. With no active key the page says so and points to the API keys
card; signed out, it asks you to sign in.

The page never handles a key. It reads the description signed in, from
`GET /api/api-keys/openapi.json` on the API (`api/apiKeys.ts`) — the Supabase
session, not a key; `403 no_active_key` when you hold none; never cached — the
same committed document `/api/v1/openapi.json` serves, filtered once per key
and joined (`filterSpecForKeys` in `api/v1/openapi.ts`). "Try it" is off:
a key sent from a web page is refused (`api_key_browser_use`), so it could never
work there. Each endpoint keeps its example request to copy into a terminal.

The viewer is [Scalar](https://github.com/scalar/scalar) (MIT), vendored at
`vendor/scalar/` in the site and loaded from there — nothing comes from a CDN.
It is set to send nothing anywhere (no telemetry, request proxy, web fonts, AI
agent or MCP), and loads only once there is a reference to show. That
directory's README says how to update it.

## Changing the API

The description is generated from the routes, so the code is the documentation.
To put an endpoint on `/api/v1/`, or change one that is there:

1. **Scope.** The route declares the feed and window it serves, as its first
   middleware: `scoped({ feed, window })` (`services/auth/apiKeyScopes.ts`).
   Without one, no scoped key can read it. A new feed is a new row in `FEEDS`
   there (label, what it covers, its windows) — staff then see it in the table,
   and nobody holds it until they tick it.
2. **Description.** `describeRoute({ operationId, tags: [the feed's tag], summary,
   description, responses })` from `hono-openapi`. Responses come from
   `api/v1/schemas.ts`: `okJson(schema, …)` plus `GATED_ERRORS` for a route that
   needs a key, `VALIDATION_ERROR` where input can be refused.
3. **Response schema.** A zod schema of what the handler returns, named with
   `.meta({ id })`, and checked against the handler at compile time:
   `assertShape<SameShape<z.infer<typeof Schema>, TheType>>()` where the handler
   returns a named type, `body satisfies z.infer<typeof Schema>` where it builds
   the body inline. If the two drift, `tsc` fails.
4. **Input.** `queryValidator(z.object({ … }), legacyBody?)`. The same chain
   serves the old path, so the schema must keep any tolerance the old parsing
   had (`.catch(default)`), and a refusal passes the old 400 body for the old
   path. It reads each parameter's first value, as `c.req.query(name)` does.
5. **Answer** with `ok(c, data)`, `geo(c, featureCollection)` or
   `fail(c, status, code, message, legacyBody?)` (`api/v1/respond.ts`) — never
   `c.json` directly — so each path gets its own shape.
6. **Mirror** it: `mirror(app, router, ['/api/…'])` in `src/server.ts`, after the
   router's `app.route`. Only the paths listed are versioned.
7. **Regenerate**: `npm run openapi` in `backends/node`, and commit
   `openapi.json` with the change. `test/unit/api/openapi.test.ts` fails while
   it is stale, and checks every v1 operation is described and declares its
   credential.
8. **Deploy before anything uses it.** Nothing goes live until the owner
   deploys. A page, the bot or a document switches to a v1 path in a later
   commit, pushed after the deploy that brings the path. The bot reads the
   catalog when it starts, so its switch takes a restart as well.
