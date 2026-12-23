/**
 * Live Traffic NSW — six sub-feeds: incidents, roadwork, flood, fire,
 * majorevent, cameras.
 *
 * All five hazard feeds share the same structure (a JSON list of
 * geo-keyed items) so they share parsing logic. Cameras have a
 * different upstream (`all-feeds-web.json`) and a different output
 * shape; they get their own fetcher.
 *
 * Output shape mirrors the Python routes at external_api_proxy.py:7239
 * onwards — each is a GeoJSON FeatureCollection.
 */
import { createHash } from 'node:crypto';
import { fetchJson } from './shared/http.js';
import { htmlToProse } from './shared/prose.js';
import { registerSource } from '../services/sourceRegistry.js';
import { liveStore } from '../store/live.js';
import { log } from '../lib/log.js';

const HAZARD_BASE = 'https://www.livetraffic.com/traffic/hazards';
// all-feeds-web.json is the site's own aggregate layer: its live cameras, and
// other jurisdictions' road events re-shared to NSW (SA, QLD, VIC, ACT). The
// interstate road records now come from each state's own feed
// (sources/interstateRoads.ts); this aggregate is read for the cameras, and
// for VIC while no Transport Victoria key is set (fetchTrafficWorks).
const CAMERAS_URL = 'https://www.livetraffic.com/datajson/all-feeds-web.json';
const WEB_FEED_URL = CAMERAS_URL;

/** The aggregate's `apiSource` for each state it re-shares. */
export const AGGREGATE_GROUP_STATE: Readonly<Record<string, RoadState>> = {
  saRoadInfo: 'SA',
  qldRoad: 'QLD',
  vicRoadInfo: 'VIC',
  actRoadInfo: 'ACT',
};

/** Categories served by their own dedicated source already, or that are
 *  facilities rather than road events. Rest areas (850) and heavy vehicle
 *  checking stations (7) are static infrastructure that never changes —
 *  showing them as incident pins just adds permanent noise. */
const WEB_FEED_SKIP = new Set(['livecams', 'restareas', 'hvcs']);

/**
 * Last good batch of records per upstream `apiSource`.
 *
 * all-feeds-web is an aggregate of per-jurisdiction APIs, and it drops
 * whole groups intermittently: one poll carries 3,215 items including
 * 135 `actRoadInfo` and 394 `vicRoadInfo`, the next carries 2,687 with
 * BOTH of those groups entirely absent while every other group is
 * byte-identical. Storing the short payload as-is is what empties
 * Canberra off the map for minutes at a time.
 *
 * So remember each group's last good batch and splice it back in when
 * the group vanishes wholesale. A group that returns even one record is
 * trusted as current and replaces its remembered batch.
 */
const _worksBySource = new Map<string, { at: number; items: unknown[] }>();
/** Forget a group that has been gone this long — it has probably been
 *  retired upstream rather than being mid-outage. */
const WORKS_CARRY_TTL_MS = 6 * 60 * 60_000;

/**
 * Stable id for a works record.
 *
 * This feed's `id` is a surrogate key that upstream REGENERATES on each
 * rebuild — measured across two snapshots ~90 min apart, 689 of 1,277
 * unchanged works came back under a new id (3322871441 -> 3322908764).
 * Archiving on it would treat every rebuild as ~1,700 brand-new
 * incidents (~288k junk rows/day) and make the sidecar useless.
 *
 * Coordinates + title + category are stable across those rebuilds, so
 * hash those instead. Same approach bom.ts uses for its id-less feed.
 */
function stableWorksId(lon: number, lat: number, title: string, cat: string): string {
  return (
    'ltw:' +
    createHash('sha1')
      .update(`${lon.toFixed(5)}|${lat.toFixed(5)}|${title}|${cat}`)
      .digest('hex')
      .slice(0, 20)
  );
}

export interface TrafficFeature {
  type: 'Feature';
  geometry: { type: 'Point'; coordinates: [number, number] };
  properties: {
    id: string;
    type: string;
    incidentType: string;
    mainCategory: string;
    subCategory: string;
    /** Lowercase twin consumed by archiveExtract's facet promotion —
     *  without it the archive's subcategory column only ever gets
     *  incidentType, which is blank for 190 of 482 council rows. */
    subcategory: string;
    incidentKind: string;
    title: string;
    headline: string;
    displayName: string;
    subtitle: string;
    otherAdvice: string;
    adviceB: string;
    roads: string;
    affectedDirection: string;
    impactedLanes: unknown[];
    speedLimit: string;
    expectedDelay: string;
    diversions: string;
    encodedPolyline: string;
    /** Every polyline the item carries, not just the first. */
    encodedPolylines: { coords: string; direction: string }[];
    created: string;
    lastUpdated: string;
    start: string;
    end: string;
    isEnded: boolean;
    isMajor: boolean;
    arrangement: string;
    periods: unknown[];
    /** 'State road' | 'Local road' — upstream's road-ownership flag. */
    isLocalRoad: string;
    region: string;
    crossStreet: string;
    secondLocation: string;
    locationQualifier: string;
    queueLength: number | null;
    duration: string;
    adviceC: string;
    webLinks: unknown[];
    /** Upstream's own key. Volatile on the works feed — see
     *  stableWorksId() — so never use it as an identity. */
    upstreamId?: string;
    /** Council attribution — only the LGA feed carries these. */
    orgName: string;
    orgContact: string;
    orgEmail: string;
    orgWebsite: string;
    /** Where the record is: NSW for the Live Traffic NSW feeds, the state's own for interstate records. */
    state: RoadState;
    /** Who publishes it: Live Traffic NSW, or another state's own feed (sources/interstateRoads.ts). */
    source: RoadSource;
    /** The attribution its publisher asks for, to show beside it. */
    credit: string;
    /** A job its publisher lists site by site (SA's roadworks): every site, the record's own place among them. */
    sites?: RoadSite[];
  };
}

/** One site of a job listed site by site. */
export interface RoadSite {
  lat: number;
  lon: number;
  crossStreet: string;
  suburb: string;
  direction: string;
  /** What the site does to the lanes, in words ("shuttle flow", "one lane closed"); '' for nothing. */
  lanes: string;
  /** km/h; '' for no limit. */
  speedLimit: string;
}

/** The states road records come from. */
export type RoadState = 'NSW' | 'QLD' | 'VIC' | 'SA' | 'ACT' | 'TAS';

/** Publishers of road records, in the `source` field. */
export type RoadSource = 'livetraffic' | 'qldtraffic' | 'traffic_sa' | 'roads_act' | 'transport_vic' | 'tasalert';

export const LIVE_TRAFFIC_CREDIT = 'Live Traffic NSW (Transport for NSW)';

export interface TrafficSnapshot {
  type: 'FeatureCollection';
  features: TrafficFeature[];
  count: number;
}

export interface TrafficCameraFeature {
  type: 'Feature';
  geometry: { type: 'Point'; coordinates: [number, number] };
  properties: {
    id: string;
    title: string;
    view: string;
    direction: string;
    region: string;
    imageUrl: string;
    path: string;
    source: 'livetraffic_cameras';
  };
}

export interface TrafficCamerasSnapshot {
  type: 'FeatureCollection';
  features: TrafficCameraFeature[];
  count: number;
}

const INCIDENT_TYPE_PREFIXES = [
  'SPECIAL EVENT CLEARWAYS',
  'MAJOR EVENT CLEARWAYS',
  'TRAFFIC LIGHTS BLACKED OUT',
  'CHANGED TRAFFIC CONDITIONS',
  'HOLIDAY TRAFFIC EXPECTED',
  'ADVERSE WEATHER',
  'BUILDING FIRE',
  'EARLIER FIRE',
  'GRASS FIRE',
  'BUSH FIRE',
  'CLEARWAYS',
  'BREAKDOWN',
  'FLOODING',
  'CRASH',
  'HAZARD',
  'LANDSLIDE',
  'SMOKE',
  'FIRE',
  'FLOOD',
  'ROADWORK',
  'ROAD CLOSURE',
  'SPECIAL EVENT',
  'MAJOR EVENT',
] as const;

export function extractIncidentType(title: string): { incidentType: string; cleanTitle: string } {
  if (!title) return { incidentType: '', cleanTitle: title || '' };
  const trimmed = title.trim();
  const upper = trimmed.toUpperCase();
  for (const prefix of INCIDENT_TYPE_PREFIXES) {
    if (!upper.startsWith(prefix)) continue;
    if (upper.length > prefix.length) {
      const next = upper[prefix.length];
      if (next && /[A-Z]/.test(next)) continue; // word-boundary check
    }
    let remaining = trimmed.slice(prefix.length).trim();
    remaining = remaining.replace(/^[\s\-:,]+/, '').trim();
    if (remaining && (remaining.length < 5 || /^[A-Z]{2,4}$/i.test(remaining))) {
      remaining = '';
    }
    return { incidentType: prefix, cleanTitle: remaining || trimmed };
  }
  return { incidentType: '', cleanTitle: trimmed };
}

function asNumber(v: unknown): number | null {
  if (typeof v === 'number' && Number.isFinite(v)) return v;
  if (typeof v === 'string' && v.trim() !== '') {
    const n = Number(v);
    if (Number.isFinite(n)) return n;
  }
  return null;
}

function asString(v: unknown): string {
  if (typeof v === 'string') return v;
  if (typeof v === 'number' || typeof v === 'boolean') return String(v);
  return '';
}

/**
 * Advice fields come through with HTML markup embedded (`<p>`, `<br>`,
 * `&nbsp;`). Consumers render them as text, so the tags showed up
 * literally on the page. Strip to plain prose here rather than in each
 * of the three frontends.
 */
function asProse(v: unknown): string {
  return htmlToProse(v);
}

function asArray(v: unknown): unknown[] {
  return Array.isArray(v) ? v : [];
}

function asBool(v: unknown): boolean {
  return v === true;
}

/**
 * Upstream sends `encodedPolylines` as an ARRAY of
 * `{ levels, direction, coords }`, never a bare string — a plain
 * asString() on it yields '' and silently drops the road geometry.
 * Roughly a fifth of incidents carry one.
 */
function parsePolylines(v: unknown): { coords: string; direction: string }[] {
  const out: { coords: string; direction: string }[] = [];
  if (typeof v === 'string' && v) {
    out.push({ coords: v, direction: '' });
    return out;
  }
  for (const el of asArray(v)) {
    if (typeof el === 'string' && el) {
      out.push({ coords: el, direction: '' });
      continue;
    }
    if (el && typeof el === 'object') {
      const o = el as Record<string, unknown>;
      const coords = asString(o['coords']) || asString(o['encodedPolyline']);
      if (coords) out.push({ coords, direction: asString(o['direction']) });
    }
  }
  return out;
}

export function parseTrafficItem(item: unknown, hazardType: string): TrafficFeature | null {
  if (item === null || typeof item !== 'object') return null;
  const it = item as Record<string, unknown>;

  let lat: number | null = null;
  let lon: number | null = null;
  const geometry = it['geometry'] as Record<string, unknown> | undefined;
  if (geometry) {
    const coords = geometry['coordinates'];
    if (Array.isArray(coords) && coords.length >= 2) {
      lon = asNumber(coords[0]);
      lat = asNumber(coords[1]);
    }
  } else if ('latitude' in it && 'longitude' in it) {
    lat = asNumber(it['latitude']);
    lon = asNumber(it['longitude']);
  } else if ('lat' in it && 'lng' in it) {
    lat = asNumber(it['lat']);
    lon = asNumber(it['lng']);
  }
  if (lat === null || lon === null) return null;

  const rawProps = (it['properties'] as Record<string, unknown> | undefined) ?? {};
  const props: Record<string, unknown> = { ...rawProps };
  for (const [k, v] of Object.entries(it)) {
    if (k !== 'geometry' && k !== 'properties' && k !== 'type' && v) {
      props[k] = v;
    }
  }

  // roads[] holds the useful location detail. Previous versions read only
  // mainStreet/suburb off roads[0] and looked for an `affectedDirection`
  // key that upstream does not have; the real keys are below.
  const roadsInfo = props['roads'];
  let roadsStr = '';
  let affectedDirection = '';
  let impactedLanes: unknown[] = [];
  let region = '';
  let crossStreet = '';
  let secondLocation = '';
  let locationQualifier = '';
  let queueLength: number | null = null;
  if (Array.isArray(roadsInfo) && roadsInfo.length > 0) {
    // Join every road, not just the first — an incident can span several.
    roadsStr = roadsInfo
      .map((entry) => {
        if (!entry || typeof entry !== 'object') return '';
        const r = entry as Record<string, unknown>;
        return `${asString(r['mainStreet'])} ${asString(r['suburb'])}`.trim();
      })
      .filter(Boolean)
      .join('; ');
    const first = roadsInfo[0];
    if (first && typeof first === 'object') {
      const r = first as Record<string, unknown>;
      affectedDirection =
        asString(r['affectedDirection']) || asString(r['conditionTendency']);
      impactedLanes = asArray(r['impactedLanes']);
      region = asString(r['region']);
      crossStreet = asString(r['crossStreet']);
      secondLocation = asString(r['secondLocation']);
      locationQualifier = asString(r['locationQualifier']);
      queueLength = asNumber(r['queueLength']);
    }
  } else if (roadsInfo) {
    roadsStr = asString(roadsInfo);
  }

  const polylines = parsePolylines(
    props['encodedPolylines'] ?? props['encodedPolyline'],
  );

  const rawTitle =
    asString(props['headline']) ||
    asString(props['title']) ||
    asString(props['displayName']);
  const { incidentType, cleanTitle } = extractIncidentType(rawTitle);

  return {
    type: 'Feature',
    geometry: { type: 'Point', coordinates: [lon, lat] },
    properties: {
      id: asString(it['id']),
      type: hazardType,
      incidentType,
      mainCategory: asString(props['mainCategory']),
      // Upstream has subCategoryA/subCategoryB, never a plain
      // `subCategory` — reading that key alone left this always empty.
      subCategory:
        asString(props['subCategory']) ||
        asString(props['subCategoryA']) ||
        asString(props['subCategoryB']),
      // The archive facet key. incidentType first (keeps the dashboard's
      // existing CRASH/BREAKDOWN tokens stable), mainCategory as the
      // fallback so items whose title has no known prefix — e.g. council
      // 'SCHEDULED ROADWORK' rows — still land in the logs filter.
      subcategory: incidentType || asString(props['mainCategory']),
      incidentKind: asString(props['incidentKind']),
      title: cleanTitle || rawTitle,
      headline: asString(props['headline']),
      displayName: asString(props['displayName']),
      subtitle: asString(props['subtitle']),
      otherAdvice:
        asProse(props['otherAdvice']) || asProse(props['adviceA']),
      adviceB: asProse(props['adviceB']),
      roads: roadsStr,
      affectedDirection,
      // impactedLanes is nested under roads[], not top level.
      impactedLanes: impactedLanes.length
        ? impactedLanes
        : asArray(props['impactedLanes']),
      speedLimit: asString(props['speedLimit']),
      expectedDelay:
        asString(props['expectedDelay']) || asString(props['delay']),
      diversions:
        asString(props['diversions']) || asString(props['diversion']),
      encodedPolyline: polylines[0]?.coords ?? '',
      encodedPolylines: polylines,
      created: asString(props['created']) || asString(props['start']),
      lastUpdated:
        asString(props['lastUpdated']) || asString(props['end']),
      start: asString(props['start']),
      end: asString(props['end']),
      isEnded:
        asBool(props['ended']) || asBool(props['isEnded']),
      isMajor: asBool(props['isMajor']),
      arrangement:
        asString(props['arrangement']) ||
        asString(props['arrangementElements']),
      periods: asArray(props['periods']),
      isLocalRoad: asString(props['isLocalRoad']),
      region,
      crossStreet,
      secondLocation,
      locationQualifier,
      queueLength,
      duration: asString(props['duration']),
      adviceC: asProse(props['adviceC']),
      webLinks: asArray(props['webLinks']),
      // Present only on the council-submitted LGA feed.
      orgName: asString(props['OrgName']),
      orgContact: asString(props['OrgContact']),
      orgEmail: asString(props['OrgEmail']),
      orgWebsite: asString(props['OrgWebsite']),
      // The Live Traffic NSW feeds are NSW's. The aggregate's interstate
      // records are re-labelled by their caller (fetchTrafficWorks).
      state: 'NSW',
      source: 'livetraffic',
      credit: LIVE_TRAFFIC_CREDIT,
    },
  };
}

interface HazardKind {
  storeKey: string;
  /** Source value written to archive_traffic rows. Mirrors python's
   *  data_history source value (singular) — keep distinct from the
   *  LiveStore key (plural) so we don't break /api/traffic/incidents. */
  archiveSource: string;
  endpoint: string; // 'incident', 'roadwork', etc.
  label: string;    // 'Incident', 'Roadwork', etc.
  intervalMs: number;
}

const HAZARD_KINDS: HazardKind[] = [
  { storeKey: 'traffic_incidents', archiveSource: 'traffic_incident', endpoint: 'incident', label: 'Incident', intervalMs: 60_000 },
  { storeKey: 'traffic_roadwork', archiveSource: 'traffic_roadwork', endpoint: 'roadwork', label: 'Roadwork', intervalMs: 300_000 },
  { storeKey: 'traffic_flood', archiveSource: 'traffic_flood', endpoint: 'flood', label: 'Flood', intervalMs: 300_000 },
  { storeKey: 'traffic_fire', archiveSource: 'traffic_fire', endpoint: 'fire', label: 'Fire', intervalMs: 300_000 },
  { storeKey: 'traffic_majorevent', archiveSource: 'traffic_majorevent', endpoint: 'majorevent', label: 'Major Event', intervalMs: 300_000 },
  { storeKey: 'traffic_alpine', archiveSource: 'traffic_alpine', endpoint: 'alpine', label: 'Alpine', intervalMs: 300_000 },
  // Council-submitted local-road records. A completely separate reporting
  // stream from the five feeds above: verified zero overlap with them on
  // id, coordinate AND street+suburb, and every row carries Org* council
  // attribution that no other feed has.
  { storeKey: 'traffic_lga', archiveSource: 'traffic_lga', endpoint: 'regional/lga-incidents', label: 'Council', intervalMs: 300_000 },
];

async function fetchHazard(kind: HazardKind): Promise<TrafficSnapshot> {
  const url = `${HAZARD_BASE}/${kind.endpoint}.json`;
  const data = await fetchJson<unknown>(url, {
    headers: { 'User-Agent': 'Mozilla/5.0' },
  });
  const items: unknown[] = Array.isArray(data)
    ? data
    : (() => {
        if (data && typeof data === 'object' && 'features' in data) {
          const f = (data as Record<string, unknown>)['features'];
          return Array.isArray(f) ? f : [];
        }
        return [];
      })();

  const features: TrafficFeature[] = [];
  for (const item of items) {
    if (!item || typeof item !== 'object') continue;
    const props = ((item as Record<string, unknown>)['properties'] ??
      item) as Record<string, unknown>;
    if (props['ended'] === true) continue;
    const f = parseTrafficItem(item, kind.label);
    if (f) features.push(f);
  }
  return {
    type: 'FeatureCollection',
    features,
    count: features.length,
  };
}

/** Cached fetcher pair so /api/.../raw can return upstream verbatim
 *  without us sourcing it again from LiveStore. The raw endpoint isn't
 *  polled — it's request-scoped because Python applies a TTL via its
 *  own HTTP cache. We treat each /raw call as a live passthrough for
 *  byte-for-byte parity. */
export async function fetchHazardRaw(endpoint: string): Promise<unknown> {
  const url = `${HAZARD_BASE}/${endpoint}.json`;
  return fetchJson<unknown>(url, {
    headers: { 'User-Agent': 'Mozilla/5.0' },
  });
}

/**
 * Works + hazards out of all-feeds-web.json — the other states' road events
 * Live Traffic NSW re-shares. `only` keeps just those apiSource groups (VIC,
 * while sources/interstateRoads.ts has no Transport Victoria key); each record
 * is labelled with its group's state.
 *
 * This file is Python-serialised: nested values arrive as `str()` output
 * ("[{'suburb': 'MOLONGLO'}]", "False", epoch-millis as strings), so the
 * generic parser can't read its `roads`. We take the flat fields it does
 * expose and let `otherAdvice` carry the road description, which upstream
 * writes as plain prose.
 *
 * Geometry casing is inconsistent here — 'Point', 'POINT' and '' all
 * occur — so match case-insensitively rather than on the exact string.
 */
/** Clear the works carry-forward memory — tests need a clean slate. */
export function _resetWorksCarryForward(): void {
  _worksBySource.clear();
}

export async function fetchTrafficWorks(only?: ReadonlySet<string>): Promise<TrafficSnapshot> {
  const data = await fetchJson<unknown>(WEB_FEED_URL, {
    headers: { 'User-Agent': 'Mozilla/5.0' },
  });
  const all = Array.isArray(data) ? data : [];
  const fetched = only
    ? all.filter((it) => it && typeof it === 'object' && only.has(asString((it as Record<string, unknown>)['apiSource'])))
    : all;

  // Group this poll by apiSource, then restore any group that has gone
  // missing entirely since the last poll (see _worksBySource).
  const now = Date.now();
  const seen = new Map<string, unknown[]>();
  for (const it of fetched) {
    if (!it || typeof it !== 'object') continue;
    const key = asString((it as Record<string, unknown>)['apiSource']);
    const bucket = seen.get(key);
    if (bucket) bucket.push(it);
    else seen.set(key, [it]);
  }
  for (const [key, group] of seen) {
    if (group.length) _worksBySource.set(key, { at: now, items: group });
  }
  const items: unknown[] = [...fetched];
  for (const [key, remembered] of _worksBySource) {
    if (seen.has(key) || (only && !only.has(key))) continue;
    if (now - remembered.at > WORKS_CARRY_TTL_MS) {
      _worksBySource.delete(key);
      continue;
    }
    log.warn(
      { apiSource: key, carried: remembered.items.length },
      'traffic works: upstream dropped an apiSource group — carrying the last good batch',
    );
    items.push(...remembered.items);
  }

  const features: TrafficFeature[] = [];
  for (const item of items) {
    if (!item || typeof item !== 'object') continue;
    const it = item as Record<string, unknown>;
    const cat = asString(it['eventCategory']);
    const kind = asString(it['eventType']);
    const key = cat.toLowerCase().replace(/[^a-z]/g, '');
    const kindKey = kind.toLowerCase().replace(/[^a-z]/g, '');
    if (WEB_FEED_SKIP.has(key) || WEB_FEED_SKIP.has(kindKey)) continue;
    // apiSource 'rfsNSW' is the RFS's incident list re-published into this
    // aggregate — our own rfs source already ingests the same incidents.
    // Other agencies' eventType 'Fire' records stay: QLD's are road
    // hazards ("Hazard: Fire"), which nothing else here carries.
    if (asString(it['apiSource']) === 'rfsNSW') continue;

    const geom = it['geometry'] as Record<string, unknown> | undefined;
    if (!geom) continue;
    if (asString(geom['type']).toLowerCase() !== 'point') continue;

    // This feed is Python-serialised: timestamps arrive as epoch millis
    // (sometimes as numeric strings) where the hazard feeds use ISO text.
    // Normalise them, then let parseTrafficItem do the real work — it is
    // what knows how to unpack roads[] (street, suburb, region, delay),
    // advice and polylines, all of which the old hand-rolled mapping
    // dropped, leaving tooltips with nothing but a category name.
    const props = (it['properties'] as Record<string, unknown> | undefined) ?? {};
    if (asString(props['ended']).toLowerCase() === 'true') continue;
    const msToIso = (v: unknown): string => {
      const n = typeof v === 'number' ? v : Number(asString(v));
      if (!Number.isFinite(n) || n <= 0) return '';
      return new Date(n).toISOString();
    };
    const normalised = {
      ...it,
      properties: {
        ...props,
        start: msToIso(props['start']) || asString(props['start']),
        end: msToIso(props['end']) || asString(props['end']),
        created: msToIso(props['created']) || asString(props['created']),
        lastUpdated: msToIso(props['lastUpdated']) || asString(props['lastUpdated']),
      },
    };

    const f = parseTrafficItem(normalised, cat || kind || 'Works');
    if (!f) continue;
    const [lon, lat] = f.geometry.coordinates;
    const title = f.properties.title || f.properties.displayName;
    f.properties.id = stableWorksId(lon, lat, title, cat);
    f.properties.upstreamId = asString(it['id']);
    f.properties.mainCategory = cat;
    f.properties.incidentKind = kind;
    // Facet key: eventCategory is the only complete dimension this feed
    // has, so it doubles as the logs-filter subcategory.
    f.properties.subcategory = cat || kind;
    // A re-shared record is its own state's, credited through Live Traffic.
    const state = AGGREGATE_GROUP_STATE[asString(it['apiSource'])];
    if (state) f.properties.state = state;
    features.push(f);
  }
  return { type: 'FeatureCollection', features, count: features.length };
}

export async function fetchTrafficCameras(): Promise<TrafficCamerasSnapshot> {
  const data = await fetchJson<unknown>(CAMERAS_URL, {
    headers: { 'User-Agent': 'Mozilla/5.0' },
  });
  const items = Array.isArray(data) ? data : [];
  const features: TrafficCameraFeature[] = [];
  for (const item of items) {
    if (!item || typeof item !== 'object') continue;
    const it = item as Record<string, unknown>;
    const eventType = asString(it['eventType']).toLowerCase();
    const eventCategory = asString(it['eventCategory']).toLowerCase();
    const props = (it['properties'] as Record<string, unknown> | undefined) ?? {};
    const href = asString(props['href']);
    const looksLikeCam =
      eventType.includes('livecam') ||
      eventCategory.includes('livecam') ||
      href.endsWith('.jpeg') ||
      href.endsWith('.jpg');
    if (!looksLikeCam) continue;

    const geom = it['geometry'] as Record<string, unknown> | undefined;
    if (!geom || geom['type'] !== 'Point') continue;
    const coords = geom['coordinates'];
    if (!Array.isArray(coords) || coords.length < 2) continue;
    const lon = asNumber(coords[0]);
    const lat = asNumber(coords[1]);
    if (lon === null || lat === null) continue;

    features.push({
      type: 'Feature',
      geometry: { type: 'Point', coordinates: [lon, lat] },
      properties: {
        id: asString(it['id']),
        title: asString(props['title']) || 'Traffic Camera',
        view: asString(props['view']),
        direction: asString(props['direction']),
        region: asString(props['region']),
        imageUrl: asString(props['href']),
        path: asString(it['path']),
        source: 'livetraffic_cameras',
      },
    });
  }
  return {
    type: 'FeatureCollection',
    features,
    count: features.length,
  };
}

/**
 * Which hazard feed (by its archive source) an aggregate record belongs to.
 *
 * The all-feeds-web aggregate is a mixed bag — roadwork, construction,
 * utilities, light rail, hazards, flooding, events — so its records are
 * split by category onto the incident, roadwork, flood and major-event
 * feeds rather than given one of their own (sources/interstateRoads.ts,
 * for VIC while it is read from here).
 */
export function worksArchiveSource(mainCategory: string): string {
  const c = mainCategory.toLowerCase().replace(/[^a-z]/g, '');
  if (c.includes('flood')) return 'traffic_flood';
  if (/roadwork|construction|utilit|lightrail|telecommunication|charitable/.test(c)) {
    return 'traffic_roadwork';
  }
  if (/majorevent|specialevent/.test(c)) return 'traffic_majorevent';
  return 'traffic_incident';
}

export default function register(): void {
  for (const k of HAZARD_KINDS) {
    registerSource<TrafficSnapshot>({
      name: k.storeKey,
      archiveSource: k.archiveSource,
      family: 'traffic',
      intervalMs: k.intervalMs,
      fetch: () => fetchHazard(k),
    });
  }
  // No traffic_works source any more: the other states' road events come
  // from their own feeds (sources/interstateRoads.ts), each record on the
  // endpoint for its kind.
  registerSource<TrafficCamerasSnapshot>({
    name: 'traffic_cameras',
    family: 'traffic',
    intervalMs: 60_000,
    fetch: fetchTrafficCameras,
  });
}

export function trafficHazardSnapshot(name: string): TrafficSnapshot {
  return (
    liveStore.getData<TrafficSnapshot>(name) ?? {
      type: 'FeatureCollection',
      features: [],
      count: 0,
    }
  );
}

export function trafficCamerasSnapshot(): TrafficCamerasSnapshot {
  return (
    liveStore.getData<TrafficCamerasSnapshot>('traffic_cameras') ?? {
      type: 'FeatureCollection',
      features: [],
      count: 0,
    }
  );
}
