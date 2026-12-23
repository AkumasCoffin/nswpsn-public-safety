/**
 * Tasmania — TasALERT's live incidents and public warnings, and the two
 * reference layers its map carries: fire bans and permit areas, and nearby
 * safer places. (Its road closures are road records: interstateRoads.ts.)
 *
 *   /data/data.geojson                incidents AND warnings, in one file
 *   /proxy/fire-bans-and-permits      one area per council under a ban or permits
 *   /proxy/nearby-safer-places        places of last resort, as points
 *
 * No key. The property names are the RFS ones, as waEmergency.ts explains.
 *
 * WHAT THE DATA DICTATES.
 *
 * 1. ONE FILE, TWO SOURCES. Each record says which it is in `feedType`. The
 *    file is about 7 MB, nearly all of it burnt-area outlines at survey
 *    detail, so `tas_incident` and `tas_warning` share one download
 *    (readFeed) and an outline is simplified before it is kept.
 * 2. ONE FIRE CAN HAVE SEVERAL WARNINGS, at different levels for different
 *    places: six on one Flinders Island fire when this was written, three
 *    Advice and three Watch and Act. WA's warnings pair off one to one with
 *    their incidents; these do not, so anything that joins them has to take
 *    the highest level and keep every area. A warning carries its incident
 *    in `incident`, whose id is `incidentRef` here and `eventRef` there.
 * 3. SOME WARNINGS HAVE NO LEVEL: smoke alerts and "Other Non-Urgent Alert"
 *    (recovery grants, for one) come with alertLevel null. They stay
 *    without one.
 * 4. IT IS THE STATE'S FEED, not a fire service's: floods, storms and
 *    hazmat come through the same file (see tasLayerFor).
 * 5. Nothing closes. A record that ends drops out of the file.
 */
import { fetchJson } from './shared/http.js';
import { htmlToProse } from './shared/prose.js';
import { simplifyArea, simplifyRing } from './outages/boundaries.js';
import { registerSource } from '../services/sourceRegistry.js';
import { liveStore } from '../store/live.js';

const BASE = 'https://alert.tas.gov.au';
export const TAS_FEED_URL = `${BASE}/data/data.geojson`;
export const TAS_FIRE_BANS_URL = `${BASE}/proxy/fire-bans-and-permits`;
export const TAS_SAFER_PLACES_URL = `${BASE}/proxy/nearby-safer-places`;

/** Which map layer a record belongs on. */
export type TasLayer = 'fire' | 'flood' | 'hazard';

export interface TasFeature {
  type: 'Feature';
  geometry: { type: 'Point'; coordinates: [number, number] };
  properties: {
    title: string;
    guid: string;
    status: string;
    location: string;
    alertLevel: string;
    fireType: string;
    responsibleAgency: string;
    updated: string;
    updatedISO: string;
    layer: TasLayer;
    /** Outer rings, [lon, lat]: the burnt area of an incident, the area of a warning. */
    polygons: number[][][];
    /** The incident this record is, or is about; '' for a warning about none. */
    eventRef: string;
    /** Warnings only: the incident it is attached to. */
    incidentRef: string;
    /** Warnings only: what to do, in a few words ("Not safe to return"). */
    action: string;
    /** The published text. */
    text: string;
    /** Warnings only: the evacuation centre and nearby safer place named, if any. */
    evacuationCentre: string;
    saferPlace: string;
    /** Incidents only. */
    incidentNumber: string;
    size: string;
    callTime: string;
    link: string;
    is_active: boolean;
    agency: 'TasALERT';
    source: 'tas_incident' | 'tas_warning';
  };
}

export interface TasSnapshot {
  type: 'FeatureCollection';
  features: TasFeature[];
  count: number;
}

type Obj = Record<string, unknown>;
const obj = (v: unknown): Obj => (v && typeof v === 'object' && !Array.isArray(v) ? (v as Obj) : {});
const tidy = (v: unknown): string =>
  typeof v === 'string' ? v.replace(/\s+/g, ' ').trim() : typeof v === 'number' ? String(v) : '';

/** "19 CAVALRY ROAD" → "19 Cavalry Road"; text already in mixed case is left alone. */
function titleCase(s: string): string {
  if (s !== s.toUpperCase()) return s;
  return s.toLowerCase().replace(/(^|[\s\-(/])([a-z])/g, (_, before: string, c: string) => before + c.toUpperCase());
}

/**
 * The Australian Warning System level: `watch_and_act` → "Watch and Act".
 * A level not known here is shown in its own words rather than dropped.
 */
export function tasAlertLevel(v: unknown): string {
  const t = tidy(v).toLowerCase().replace(/[_-]+/g, ' ');
  if (!t) return '';
  if (t === 'emergency warning') return 'Emergency Warning';
  if (t === 'watch and act') return 'Watch and Act';
  if (t === 'advice') return 'Advice';
  return t[0]!.toUpperCase() + t.slice(1);
}

/**
 * Where a record belongs, from its event code and type name.
 *
 * Floods and hazmat are carved out first, as for WA. After that an incident
 * is a job a fire service is at (crashes and rescues included), so it stays
 * on Fires; but a warning can be about anything the state warns of, so only
 * one about fire or smoke goes there and the rest (storms, community
 * notices) are hazards.
 */
export function tasLayerFor(code: unknown, name: unknown, isWarning: boolean): TasLayer {
  const t = `${tidy(code)} ${tidy(name)}`.toLowerCase();
  if (/flood|storm surge|tsunami/.test(t)) return 'flood';
  if (/hazmat|hazardous|chemical|toxic|radiolog/.test(t)) return 'hazard';
  if (!isWarning) return 'fire';
  return /fire|smoke|burn/.test(t) ? 'fire' : 'hazard';
}

/** A Point's position, or null when it holds no two numbers. */
function readPoint(c: unknown): [number, number] | null {
  if (!Array.isArray(c) || c.length < 2 || c[0] === null || c[1] === null) return null;
  const lon = Number(c[0]);
  const lat = Number(c[1]);
  return Number.isFinite(lon) && Number.isFinite(lat) ? [lon, lat] : null;
}

/** The first point and every polygon a geometry holds, however it nests them. */
function geometryOf(g: unknown): { point: [number, number] | null; polygons: number[][][][] } {
  const out = { point: null as [number, number] | null, polygons: [] as number[][][][] };
  const walk = (geom: unknown): void => {
    const { type, coordinates: c, geometries } = obj(geom);
    if (type === 'GeometryCollection' && Array.isArray(geometries)) geometries.forEach(walk);
    else if (type === 'Point') out.point ??= readPoint(c);
    else if (type === 'Polygon' && Array.isArray(c)) out.polygons.push(c as number[][][]);
    else if (type === 'MultiPolygon' && Array.isArray(c)) out.polygons.push(...(c as number[][][][]));
  };
  walk(g);
  return out;
}

/** The pin: the record's Point, else its `location`, else a corner of its area. */
function pointFor(p: Obj, geo: ReturnType<typeof geometryOf>): [number, number] | null {
  const loc = obj(p['location']);
  return geo.point ?? readPoint([loc['lng'] ?? null, loc['lat'] ?? null]) ?? readPoint(geo.polygons[0]?.[0]?.[0]);
}

/**
 * A burnt area may stray this far, in degrees, from the published outline:
 * about 55 m. A 20,000 ha fire's 19,000 points come down to about 900.
 * Patches under about 2 ha go, unless that is all there is.
 */
const BURNT_TOLERANCE_DEG = 0.0005;
const BURNT_MIN_RING_DEG2 = 2e-6;

function burntRings(g: unknown): number[][][] {
  const outers = geometryOf(g).polygons.map((poly) => poly[0]).filter((r): r is number[][] => Array.isArray(r));
  const at = (tolerance: number, minArea: number): number[][][] =>
    outers.map((r) => simplifyRing(r, tolerance, minArea)).filter((r): r is number[][] => r !== null);
  const rings = at(BURNT_TOLERANCE_DEG, BURNT_MIN_RING_DEG2);
  return rings.length ? rings : at(BURNT_TOLERANCE_DEG / 5, 0);
}

/**
 * An incident's address as its parts: "PALANA ROAD,PALANA,7255". The suburb
 * is second last and the postcode last; a named site is given twice.
 */
export function tasAddress(v: unknown): { location: string; suburb: string } {
  const parts: string[] = [];
  for (const raw of tidy(v).split(',')) {
    const part = titleCase(raw.trim());
    if (part && !/^\d{4}$/.test(part) && !parts.includes(part)) parts.push(part);
  }
  return { location: parts.join(', '), suburb: parts[parts.length - 1] ?? '' };
}

/**
 * What a warning's title asks people to do. Titles read
 * "Bushfire Watch and Act - West End and Leeka - Not safe to return"; one
 * of two parts ("Emergency Assistance Grants - Flinders Island") asks nothing.
 */
export function tasAction(title: unknown): string {
  const parts = tidy(title).split(/\s+[-–]\s+/);
  return parts.length >= 3 ? parts[parts.length - 1]! : '';
}

/** A place a warning names, as "Name, street, town". */
function placeText(v: unknown): string {
  if (typeof v === 'string') return tidy(v);
  const p = obj(v);
  const a = obj(p['address']);
  return [tidy(p['title']), tidy(a['address_line1']), tidy(a['locality'])].filter(Boolean).join(', ');
}

function hobartTime(iso: string): string {
  const d = new Date(iso);
  return !iso || Number.isNaN(d.getTime()) ? '' : d.toLocaleString('en-AU', { timeZone: 'Australia/Hobart' });
}

function common(p: Obj, id: string, isWarning: boolean) {
  const type = obj(p['type']);
  const iso = tidy(p['changed']) || tidy(p['publishedAt']) || tidy(p['created']);
  return {
    fireType: tidy(type['name']),
    responsibleAgency: 'TasALERT',
    updated: hobartTime(iso),
    updatedISO: iso,
    layer: tasLayerFor(type['eventCode'], type['name'], isWarning),
    text: htmlToProse(p['bodyHtml']),
    link: `${BASE}/?list=${isWarning ? 'warnings' : 'incidents'}&id=${encodeURIComponent(id)}`,
    is_active: true,
    agency: 'TasALERT' as const,
  };
}

/** One TasALERT incident, or null when it can't be placed. */
export function toTasIncident(raw: unknown): TasFeature | null {
  const p = obj(obj(raw)['properties']);
  const id = tidy(p['id']);
  const coords = pointFor(p, geometryOf(obj(raw)['geometry']));
  if (!id || !coords) return null;

  const { location, suburb } = tasAddress(p['address']);
  const shared = common(p, id, false);
  const status = tidy(p['status']);
  const ha = Number(p['burntArea'] ?? NaN);
  return {
    type: 'Feature',
    geometry: { type: 'Point', coordinates: coords },
    properties: {
      ...shared,
      // The feed's own title is only the type again.
      title: [shared.fireType || tidy(p['title']), suburb].filter(Boolean).join(' - ') || 'TasALERT incident',
      guid: `tas:${id}`,
      // The dispatch system's word for a fire being contained. TasALERT's
      // own map shows it as "Being Controlled"; the rest read as they are.
      status: status === 'Stop' ? 'Being Controlled' : status,
      location,
      alertLevel: '',
      polygons: burntRings(p['burntAreaGeometry']),
      eventRef: id,
      incidentRef: '',
      action: '',
      evacuationCentre: '',
      saferPlace: '',
      incidentNumber: tidy(p['number']),
      size: ha > 0 ? `${ha.toLocaleString('en-AU')} ha` : '',
      callTime: tidy(p['callTime']),
      source: 'tas_incident',
    },
  };
}

/** One TasALERT public warning, or null when it can't be placed. */
export function toTasWarning(raw: unknown): TasFeature | null {
  const p = obj(obj(raw)['properties']);
  const id = tidy(p['id']);
  const geo = geometryOf(obj(raw)['geometry']);
  const coords = pointFor(p, geo);
  if (!id || !coords) return null;

  const incident = tidy(obj(p['incident'])['id']);
  return {
    type: 'Feature',
    geometry: { type: 'Point', coordinates: coords },
    properties: {
      ...common(p, id, true),
      title: tidy(p['title']) || 'TasALERT warning',
      guid: `tasw:${id}`,
      // A warning has no containment state; what it says to do is `action`.
      status: '',
      location: tidy(p['area']),
      alertLevel: tasAlertLevel(p['alertLevel']),
      // Drawn by hand and small (50 points at most), so kept as published.
      polygons: geo.polygons.map((poly) => poly[0]).filter((r): r is number[][] => Array.isArray(r)),
      eventRef: incident,
      incidentRef: incident,
      action: tasAction(p['title']),
      evacuationCentre: placeText(p['evacuationCentre']),
      saferPlace: placeText(p['nearbySaferPlace']),
      incidentNumber: '',
      size: '',
      callTime: '',
      source: 'tas_warning',
    },
  };
}

/** The file's incidents and warnings, each as a snapshot of its own. */
export function parseTasFeed(data: unknown): { incidents: TasSnapshot; warnings: TasSnapshot } {
  const items = obj(data)['features'];
  // Thrown, so the poller backs off instead of publishing an empty state.
  if (!Array.isArray(items)) throw new Error('tas_alert: feed returned no features array');
  const incidents = new Map<string, TasFeature>();
  const warnings = new Map<string, TasFeature>();
  for (const item of items) {
    const kind = obj(obj(item)['properties'])['feedType'];
    const f = kind === 'incident' ? toTasIncident(item) : kind === 'warning' ? toTasWarning(item) : null;
    if (!f) continue;
    const into = kind === 'incident' ? incidents : warnings;
    if (!into.has(f.properties.guid)) into.set(f.properties.guid, f);
  }
  const snapshot = (m: Map<string, TasFeature>): TasSnapshot => ({
    type: 'FeatureCollection',
    features: [...m.values()],
    count: m.size,
  });
  return { incidents: snapshot(incidents), warnings: snapshot(warnings) };
}

/** Both sources poll on the same beat; within this long they share a download. */
const SHARE_MS = 60_000;
let shared: { at: number; read: Promise<ReturnType<typeof parseTasFeed>> } | null = null;

function readFeed(): Promise<ReturnType<typeof parseTasFeed>> {
  if (shared && Date.now() - shared.at < SHARE_MS) return shared.read;
  const read = fetchJson<unknown>(TAS_FEED_URL, { timeoutMs: 45_000 }).then(parseTasFeed);
  const mine = { at: Date.now(), read };
  shared = mine;
  // A failed read is not shared with the next poll.
  read.catch(() => {
    if (shared === mine) shared = null;
  });
  return read;
}

/** Tests only. */
export function _resetTasFeed(): void {
  shared = null;
}

export const fetchTasIncidents = async (): Promise<TasSnapshot> => (await readFeed()).incidents;
export const fetchTasWarnings = async (): Promise<TasSnapshot> => (await readFeed()).warnings;

// ---------------------------------------------------------------------------
// Fire bans and permit areas
// ---------------------------------------------------------------------------

export interface TasFireBanFeature {
  type: 'Feature';
  geometry:
    | { type: 'Polygon'; coordinates: number[][][] }
    | { type: 'MultiPolygon'; coordinates: number[][][][] };
  properties: {
    id: string;
    /** The council area. */
    title: string;
    /** `tfb` or `permits_required` as published; anything new comes through as it is. */
    kind: string;
    label: string;
    start: string;
    /** Empty while it runs until further notice. */
    end: string;
    state: 'TAS';
    agency: 'TasALERT';
  };
}

export interface TasFireBanSnapshot {
  type: 'FeatureCollection';
  features: TasFireBanFeature[];
  count: number;
}

const BAN_LABEL: Readonly<Record<string, string>> = {
  tfb: 'Total Fire Ban',
  permits_required: 'Fire permit required',
};

/** Council outlines: drawn state-wide, so about 100 m is close enough (1.2 MB as published). */
const COUNCIL_TOLERANCE_DEG = 0.001;
const COUNCIL_MIN_RING_DEG2 = 2e-5;

export function parseTasFireBans(data: unknown): TasFireBanSnapshot {
  const items = obj(data)['features'];
  if (!Array.isArray(items)) throw new Error('tas_fire_bans: feed returned no features array');
  const features: TasFireBanFeature[] = [];
  for (const item of items) {
    const p = obj(obj(item)['properties']);
    const title = tidy(p['NAME']);
    const kind = tidy(p['state']);
    const geometry = simplifyArea(geometryOf(obj(item)['geometry']).polygons, COUNCIL_TOLERANCE_DEG, COUNCIL_MIN_RING_DEG2);
    if (!title || !kind || !geometry) continue;
    const words = kind.replace(/_/g, ' ');
    features.push({
      type: 'Feature',
      geometry,
      properties: {
        id: `tas:${kind}:${title}`,
        title,
        kind,
        label: BAN_LABEL[kind] ?? words[0]!.toUpperCase() + words.slice(1),
        start: tidy(p['start']),
        end: tidy(p['end']),
        state: 'TAS',
        agency: 'TasALERT',
      },
    });
  }
  return { type: 'FeatureCollection', features, count: features.length };
}

// ---------------------------------------------------------------------------
// Nearby safer places
// ---------------------------------------------------------------------------

export interface TasSaferPlaceFeature {
  type: 'Feature';
  geometry: { type: 'Point'; coordinates: [number, number] };
  properties: { id: string; title: string; address: string; state: 'TAS'; agency: 'TasALERT' };
}

export interface TasSaferPlaceSnapshot {
  type: 'FeatureCollection';
  features: TasSaferPlaceFeature[];
  count: number;
}

export function parseTasSaferPlaces(data: unknown): TasSaferPlaceSnapshot {
  const items = obj(data)['features'];
  if (!Array.isArray(items)) throw new Error('tas_safer_places: feed returned no features array');
  const features: TasSaferPlaceFeature[] = [];
  for (const item of items) {
    const p = obj(obj(item)['properties']);
    const id = tidy(obj(item)['id']);
    const title = tidy(p['title']);
    const point = geometryOf(obj(item)['geometry']).point;
    if (!id || !title || !point) continue;
    features.push({
      type: 'Feature',
      geometry: { type: 'Point', coordinates: point },
      properties: { id: `tas:${id}`, title, address: tidy(p['address']), state: 'TAS', agency: 'TasALERT' },
    });
  }
  // A standing list, never empty: none at all is a broken answer, and the
  // places already held stay.
  if (!features.length) throw new Error('tas_safer_places: feed returned no places');
  return { type: 'FeatureCollection', features, count: features.length };
}

export default function register(): void {
  // archive_rfs, beside the other fire services.
  registerSource<TasSnapshot>({ name: 'tas_incident', family: 'rfs', intervalMs: 120_000, fetch: fetchTasIncidents });
  registerSource<TasSnapshot>({ name: 'tas_warning', family: 'rfs', intervalMs: 120_000, fetch: fetchTasWarnings });
  // Neither of these is a list of incidents, so neither is archived
  // (SKIP_ARCHIVE, services/poller.ts).
  registerSource<TasFireBanSnapshot>({
    name: 'tas_fire_bans',
    family: 'misc',
    intervalMs: 15 * 60_000,
    fetch: async () => parseTasFireBans(await fetchJson<unknown>(TAS_FIRE_BANS_URL, { timeoutMs: 45_000 })),
  });
  registerSource<TasSaferPlaceSnapshot>({
    name: 'tas_safer_places',
    family: 'misc',
    intervalMs: 6 * 3_600_000,
    fetch: async () => parseTasSaferPlaces(await fetchJson<unknown>(TAS_SAFER_PLACES_URL, { timeoutMs: 45_000 })),
  });
}

const EMPTY = { type: 'FeatureCollection' as const, features: [], count: 0 };

export const tasIncidentsSnapshot = (): TasSnapshot => liveStore.getData<TasSnapshot>('tas_incident') ?? EMPTY;
export const tasWarningsSnapshot = (): TasSnapshot => liveStore.getData<TasSnapshot>('tas_warning') ?? EMPTY;
export const tasFireBansSnapshot = (): TasFireBanSnapshot =>
  liveStore.getData<TasFireBanSnapshot>('tas_fire_bans') ?? EMPTY;
export const tasSaferPlacesSnapshot = (): TasSaferPlaceSnapshot =>
  liveStore.getData<TasSaferPlaceSnapshot>('tas_safer_places') ?? EMPTY;
