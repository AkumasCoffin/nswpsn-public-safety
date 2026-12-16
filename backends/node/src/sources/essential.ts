/**
 * Essential Energy outage feed.
 *
 * Essential Energy retired its public KML files (Assets/kmz/current.kml and
 * future.kml both 404 since about 12 Dec 2026). Its outage map now reads
 * JSON from /api/outagedata/{current,future,restored,cancelled}; we poll
 * current and future, the same two feeds the KML pair covered.
 *
 * JSON record shape (one per incident):
 *   incidentId, outageType ("Planned" | "Unplanned"), subType, status
 *   ("Current" | "Future" | ...), reason, startTime, endTime,
 *   estimatedRestoreTime, lastUpdated (ISO 8601 with a Sydney offset),
 *   customersAffected, additionalInfo, link, stormLevel, and coordinates:
 *   [[lon, lat], ...] — one point per affected premise, not an outline.
 *
 * Two things the KML gave that the JSON does not:
 *   - a locality name. Essential's own map takes the nearest entry in
 *     Assets/kmz/cache/locations-api.txt ("lat,lng|Suburb, LGA" per line);
 *     we do the same, and leave the suburb empty when the list can't be read.
 *   - an outline. We draw the convex hull of the premise points, closed, so
 *     consumers that expected the KML ring keep working.
 *
 * The output record (EssentialOutage) is unchanged, times included: they are
 * written as Sydney wall-clock "DD/MM/YYYY HH:mm:ss", as the KML wrote them,
 * because api/outages.ts and the site read that format.
 *
 * Fetching: Cloudflare refuses plain requests from the web host, so both
 * feeds are read through one load of Essential's public outage page in a
 * headed browser (services/essentialBrowser.ts). One load serves both
 * sources: the first poll in a cycle loads the page, the other reuses it.
 * When Cloudflare challenges, nothing retries: the next load waits at least
 * 15 min, then 30, 60, and 2 h (the poller's failure backoff can add more), and both sources fail their polls meanwhile
 * so the status page shows them as down.
 *
 * register() binds two LiveStore keys:
 *   - essential_current  → normalised outages from the current feed
 *   - essential_future   → normalised outages from the future feed
 *
 * Cadence: 300s for both, which is one page load every 5 minutes.
 */
import {
  essentialBrowser,
  EssentialChallengeError,
  type EssentialPageLoad,
} from '../services/essentialBrowser.js';
import { registerSource } from '../services/sourceRegistry.js';
import { log } from '../lib/log.js';
import type { ArchiveRow } from '../store/archive.js';

const POLL_MS = 300_000;
// A load younger than this is shared: the second source's poll in the same
// cycle, and /api/essential/outages/raw, reuse it instead of loading again.
const SHARE_MS = POLL_MS - 30_000;
// Waits after a Cloudflare challenge, one step per challenge in a row.
const CHALLENGE_BACKOFF_MS = [15, 30, 60, 120].map((m) => m * 60_000);

// The locality list changes rarely; read it once a day, and retry sooner
// when a read fails.
const LOCATIONS_TTL_MS = 24 * 60 * 60 * 1000;
const LOCATIONS_RETRY_MS = 60 * 60 * 1000;
// Further than this from any listed locality, an outage gets no suburb
// rather than a misleading one.
const MAX_LOCALITY_KM = 30;

export type EssentialFeedType = 'current' | 'future';

export interface EssentialOutage {
  incidentId: string;
  title: string;
  suburb: string;
  outageType: 'planned' | 'unplanned';
  feedType: EssentialFeedType;
  latitude: number | null;
  longitude: number | null;
  cause: string;
  customersAffected: number;
  timeOff: string;
  estTimeOn: string;
  lastUpdated: string;
  status: 'active' | 'scheduled';
  source: 'essential_current' | 'essential_planned' | 'essential_future';
  sourceTimestamp: string | null;
  /** Outline as [[lon, lat], ...], closed, or null when there are under 3 points. */
  polygon: Array<[number, number]> | null;
  provider: 'Essential Energy';
}

/** One record of Essential Energy's /api/outagedata feeds. */
export interface EssentialApiRecord {
  incidentId?: string | null;
  outageType?: string | null;
  subType?: string | null;
  status?: string | null;
  reason?: string | null;
  startTime?: string | null;
  endTime?: string | null;
  estimatedRestoreTime?: string | null;
  lastUpdated?: string | null;
  customersAffected?: number | null;
  additionalInfo?: string | null;
  link?: string | null;
  stormLevel?: string | null;
  coordinates?: Array<[number, number] | number[]> | null;
}

export interface EssentialLocality {
  lat: number;
  lon: number;
  name: string;
}

/**
 * "2026-12-16T16:54:17+11:00" → "16/12/2026 16:54:17", the wall-clock time
 * as Essential wrote it (its offset is Sydney's). Anything that isn't an ISO
 * time is passed through as written, as the KML parser did; null is "".
 */
export function formatEssentialTime(raw: string | null | undefined): string {
  if (!raw) return '';
  const m = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2})(?::(\d{2}))?/.exec(raw.trim());
  if (!m) return raw;
  const [, yyyy, mm, dd, hh, mi, ss] = m;
  return `${dd}/${mm}/${yyyy} ${hh}:${mi}:${ss ?? '00'}`;
}

/** Convert "DD/MM/YYYY HH:mm:ss" to "YYYY-MM-DDTHH:mm:ss". */
function timeOffToIso(timeOff: string): string | null {
  if (!timeOff) return null;
  const m = /^(\d{2})\/(\d{2})\/(\d{4})\s+(\d{2}):(\d{2}):(\d{2})$/.exec(timeOff.trim());
  if (!m) return timeOff;
  const [, dd, mm, yyyy, hh, mi, ss] = m;
  return `${yyyy}-${mm}-${dd}T${hh}:${mi}:${ss}`;
}

/** Parse locations-api.txt: "lat,lng|Name" per line. Bad lines are skipped. */
export function parseLocalities(txt: string): EssentialLocality[] {
  const out: EssentialLocality[] = [];
  for (const line of txt.split(/\r?\n/)) {
    const bar = line.indexOf('|');
    if (bar < 0) continue;
    const [latS, lonS] = line.slice(0, bar).split(',');
    const lat = Number(latS);
    const lon = Number(lonS);
    const name = line.slice(bar + 1).trim();
    if (!Number.isFinite(lat) || !Number.isFinite(lon) || !name) continue;
    out.push({ lat, lon, name });
  }
  return out;
}

/** The suburb part of the nearest locality ("Jugiong, Hilltops" → "Jugiong"), or "". */
export function nearestLocality(
  lat: number,
  lon: number,
  localities: readonly EssentialLocality[],
): string {
  let best: EssentialLocality | null = null;
  let bestD2 = Infinity;
  const kx = Math.cos((lat * Math.PI) / 180);
  for (const l of localities) {
    const dx = (l.lon - lon) * kx;
    const dy = l.lat - lat;
    const d2 = dx * dx + dy * dy;
    if (d2 < bestD2) {
      bestD2 = d2;
      best = l;
    }
  }
  if (!best || Math.sqrt(bestD2) * 111.32 > MAX_LOCALITY_KM) return '';
  return best.name.split(',')[0]!.trim();
}

/** Convex hull (monotone chain), closed. Null for fewer than 3 distinct points. */
export function hullOf(points: Array<[number, number]>): Array<[number, number]> | null {
  const uniq = new Map<string, [number, number]>();
  for (const p of points) uniq.set(`${p[0]},${p[1]}`, p);
  const pts = [...uniq.values()].sort((a, b) => a[0] - b[0] || a[1] - b[1]);
  if (pts.length < 3) return null;
  const cross = (o: [number, number], a: [number, number], b: [number, number]) =>
    (a[0] - o[0]) * (b[1] - o[1]) - (a[1] - o[1]) * (b[0] - o[0]);
  const lower: Array<[number, number]> = [];
  for (const p of pts) {
    while (lower.length >= 2 && cross(lower[lower.length - 2]!, lower[lower.length - 1]!, p) <= 0) lower.pop();
    lower.push(p);
  }
  const upper: Array<[number, number]> = [];
  for (let i = pts.length - 1; i >= 0; i--) {
    const p = pts[i]!;
    while (upper.length >= 2 && cross(upper[upper.length - 2]!, upper[upper.length - 1]!, p) <= 0) upper.pop();
    upper.push(p);
  }
  const hull = [...lower.slice(0, -1), ...upper.slice(0, -1)];
  // All points on one line: no area to draw.
  if (hull.length < 3) return null;
  return [...hull, hull[0]!];
}

export function parseEssentialJson(
  records: unknown,
  feedType: EssentialFeedType,
  localities: readonly EssentialLocality[] = [],
): EssentialOutage[] {
  if (!Array.isArray(records)) return [];
  const out: EssentialOutage[] = [];
  for (const r of records as EssentialApiRecord[]) {
    if (!r || typeof r !== 'object' || !r.incidentId) continue;
    const outageType: 'planned' | 'unplanned' =
      (r.outageType ?? '').toLowerCase() === 'planned' ? 'planned' : 'unplanned';

    const points: Array<[number, number]> = [];
    for (const c of r.coordinates ?? []) {
      if (!Array.isArray(c) || c.length < 2) continue;
      const lon = Number(c[0]);
      const lat = Number(c[1]);
      if (Number.isFinite(lon) && Number.isFinite(lat)) points.push([lon, lat]);
    }
    let lat: number | null = null;
    let lon: number | null = null;
    if (points.length > 0) {
      lon = points.reduce((n, p) => n + p[0], 0) / points.length;
      lat = points.reduce((n, p) => n + p[1], 0) / points.length;
    }

    const suburb = lat !== null && lon !== null ? nearestLocality(lat, lon, localities) : '';
    const reason = (r.reason ?? '').trim();
    const timeOff = formatEssentialTime(r.startTime);

    let source: EssentialOutage['source'];
    let status: EssentialOutage['status'];
    if (feedType === 'future') {
      source = 'essential_future';
      status = 'scheduled';
    } else {
      source = outageType === 'unplanned' ? 'essential_current' : 'essential_planned';
      status = 'active';
    }

    out.push({
      incidentId: r.incidentId,
      title: suburb || reason || 'Power Outage',
      suburb,
      outageType,
      feedType,
      latitude: lat,
      longitude: lon,
      cause: reason || 'Unknown',
      customersAffected:
        typeof r.customersAffected === 'number' && Number.isFinite(r.customersAffected)
          ? r.customersAffected
          : 0,
      timeOff,
      estTimeOn: formatEssentialTime(r.estimatedRestoreTime),
      lastUpdated: formatEssentialTime(r.lastUpdated),
      status,
      source,
      sourceTimestamp: timeOffToIso(timeOff),
      polygon: hullOf(points),
      provider: 'Essential Energy',
    });
  }
  return out;
}

let localityCache: { list: EssentialLocality[]; fetchedAt: number; ok: boolean } | null = null;

/** Whether the next page load should also read the locality list. */
function localitiesDue(now: number): boolean {
  if (!localityCache) return true;
  const ttl = localityCache.ok ? LOCATIONS_TTL_MS : LOCATIONS_RETRY_MS;
  return now - localityCache.fetchedAt >= ttl;
}

/** Take the locality list from a load. A failed read keeps the last good list. */
function updateLocalities(txt: string | null, asked: boolean, now: number): EssentialLocality[] {
  if (!asked) return localityCache?.list ?? [];
  const list = txt ? parseLocalities(txt) : [];
  if (list.length > 0) {
    localityCache = { list, fetchedAt: now, ok: true };
  } else {
    log.warn('essential: locality list read failed, suburbs left empty');
    localityCache = { list: localityCache?.list ?? [], fetchedAt: now, ok: false };
  }
  return localityCache.list;
}

export interface EssentialSnapshot {
  current: EssentialOutage[];
  /** Null when the future feed could not be read on that load. */
  future: EssentialOutage[] | null;
  futureError: string | null;
  loadedAt: number;
}

type Loader = (opts: { localities: boolean }) => Promise<EssentialPageLoad>;
let loader: Loader = (opts) => essentialBrowser.load(opts);

let snapshot: EssentialSnapshot | null = null;
let inflight: Promise<EssentialSnapshot> | null = null;
let lastFailure: { at: number; error: Error } | null = null;
let challengesInARow = 0;
let blockedUntil = 0;
let lastChallengeAt: number | null = null;
let lastChallenge: string | null = null;
let loadsOk = 0;
let loadsFailed = 0;

function parseFeedBody(body: string, feedType: EssentialFeedType, localities: EssentialLocality[]): EssentialOutage[] {
  let records: unknown;
  try {
    records = JSON.parse(body);
  } catch (err) {
    throw new Error(`essential ${feedType}: JSON parse failed: ${(err as Error).message}`);
  }
  if (!Array.isArray(records)) throw new Error(`essential ${feedType}: expected a JSON array`);
  return parseEssentialJson(records, feedType, localities);
}

async function loadSnapshot(now: number): Promise<EssentialSnapshot> {
  const wantLocalities = localitiesDue(now);
  try {
    const page = await loader({ localities: wantLocalities });
    const localities = updateLocalities(page.localities, wantLocalities, now);
    const current = parseFeedBody(page.current, 'current', localities);
    let future: EssentialOutage[] | null = null;
    let futureError = page.futureError;
    if (page.future !== null) {
      try {
        future = parseFeedBody(page.future, 'future', localities);
      } catch (err) {
        futureError = (err as Error).message;
      }
    }
    if (futureError) log.warn({ err: futureError }, 'essential: future feed not read on this load');
    if (challengesInARow > 0) log.info('essential: page loads get through again');
    challengesInARow = 0;
    blockedUntil = 0;
    lastFailure = null;
    loadsOk += 1;
    snapshot = { current, future, futureError, loadedAt: now };
    return snapshot;
  } catch (err) {
    const error = err as Error;
    loadsFailed += 1;
    lastFailure = { at: now, error };
    if (error instanceof EssentialChallengeError) {
      const wait = CHALLENGE_BACKOFF_MS[Math.min(challengesInARow, CHALLENGE_BACKOFF_MS.length - 1)]!;
      challengesInARow += 1;
      blockedUntil = now + wait;
      lastChallengeAt = now;
      lastChallenge = error.message;
      log.warn(
        { err: error.message, challengesInARow, waitMin: wait / 60_000 },
        'essential: challenged by Cloudflare; backing off, not retrying',
      );
    }
    throw error;
  }
}

/**
 * The latest page load: shared when it is recent, loaded when it is not.
 * Throws while backing off from a challenge, and repeats a recent failure
 * instead of loading again, so the second source can't double the load.
 */
export function getEssentialSnapshot(now = Date.now()): Promise<EssentialSnapshot> {
  if (inflight) return inflight;
  if (snapshot && now - snapshot.loadedAt < SHARE_MS) return Promise.resolve(snapshot);
  if (now < blockedUntil) {
    const mins = Math.ceil((blockedUntil - now) / 60_000);
    return Promise.reject(new Error(`essential: challenged by Cloudflare; next page load in ${mins} min`));
  }
  if (lastFailure && now - lastFailure.at < SHARE_MS) return Promise.reject(lastFailure.error);
  inflight = loadSnapshot(now).finally(() => {
    inflight = null;
  });
  return inflight;
}

/** The last load, without loading. Null before the first good one. */
export function lastEssentialSnapshot(): EssentialSnapshot | null {
  return snapshot;
}

export interface EssentialBrowserStats {
  enabled: boolean;
  state: 'ok' | 'challenged' | 'failing' | 'starting' | 'disabled';
  display: string | null;
  display_source: 'env' | 'xvfb' | null;
  last_ok_age_secs: number | null;
  loads_ok: number;
  loads_failed: number;
  challenges_in_a_row: number;
  last_challenge_age_secs: number | null;
  last_challenge: string | null;
  next_try_in_secs: number | null;
  future_error: string | null;
  last_error: string | null;
}

export function essentialBrowserStats(now = Date.now()): EssentialBrowserStats {
  const enabled = !essentialBrowser.isDisabled();
  const age = (t: number | null | undefined) => (t == null ? null : Math.max(0, Math.round((now - t) / 1000)));
  let state: EssentialBrowserStats['state'];
  if (!enabled) state = 'disabled';
  else if (now < blockedUntil) state = 'challenged';
  else if (lastFailure) state = 'failing';
  else if (!snapshot) state = 'starting';
  else state = 'ok';
  const { display, source } = essentialBrowser.displayInfo();
  return {
    enabled,
    state,
    display,
    display_source: source,
    last_ok_age_secs: age(snapshot?.loadedAt),
    loads_ok: loadsOk,
    loads_failed: loadsFailed,
    challenges_in_a_row: challengesInARow,
    last_challenge_age_secs: age(lastChallengeAt),
    last_challenge: lastChallenge,
    next_try_in_secs: now < blockedUntil ? Math.ceil((blockedUntil - now) / 1000) : null,
    future_error: snapshot?.futureError ?? null,
    last_error: lastFailure?.error.message ?? null,
  };
}

export function _resetEssentialForTests(fakeLoader?: Loader): void {
  localityCache = null;
  snapshot = null;
  inflight = null;
  lastFailure = null;
  challengesInARow = 0;
  blockedUntil = 0;
  lastChallengeAt = null;
  lastChallenge = null;
  loadsOk = 0;
  loadsFailed = 0;
  loader = fakeLoader ?? ((opts) => essentialBrowser.load(opts));
}

export async function fetchFeed(feedType: EssentialFeedType): Promise<EssentialOutage[]> {
  const snap = await getEssentialSnapshot();
  if (feedType === 'current') return snap.current;
  if (snap.future === null) throw new Error(`essential future: ${snap.futureError ?? 'not read'}`);
  return snap.future;
}

/**
 * Per-outage archive fan-out that respects each row's own `source`
 * field. The default extractor would tag every row from the
 * `essential_current` LiveStore key as `essential_current`, but
 * the current feed mixes planned + unplanned and python writes them under
 * different source values (external_api_proxy.py:3940). Without this
 * the logs page filter for "essential_planned" misses the planned-
 * from-current rows entirely.
 */
function essentialArchiveItems(
  data: unknown,
  fetched_at: number,
  _source: string,
): ArchiveRow[] {
  if (!Array.isArray(data)) return [];
  const out: ArchiveRow[] = [];
  for (const o of data as EssentialOutage[]) {
    if (!o || typeof o !== 'object') continue;
    out.push({
      source: o.source,
      source_id: o.incidentId || null,
      fetched_at,
      lat: o.latitude,
      lng: o.longitude,
      category: o.outageType,
      subcategory: o.status,
      data: { ...o, title: o.title || o.suburb || 'Outage' },
    });
  }
  return out;
}

export function register(): void {
  registerSource<EssentialOutage[]>({
    name: 'essential_current',
    family: 'power',
    intervalMs: POLL_MS,
    fetch: () => fetchFeed('current'),
    archiveItems: essentialArchiveItems,
  });
  registerSource<EssentialOutage[]>({
    name: 'essential_future',
    family: 'power',
    intervalMs: POLL_MS,
    fetch: () => fetchFeed('future'),
    archiveItems: essentialArchiveItems,
  });
}

export default register;
