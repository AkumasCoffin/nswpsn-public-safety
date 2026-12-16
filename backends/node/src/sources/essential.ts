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
 * register() binds two LiveStore keys:
 *   - essential_current  → normalised outages from the current feed
 *   - essential_future   → normalised outages from the future feed
 *
 * Cadence: 180s for both feeds.
 */
import { fetchText } from './shared/http.js';
import { ProxyPool, type ProxyPoolStats } from './shared/proxyPool.js';
import { config } from '../config.js';
import { registerSource } from '../services/sourceRegistry.js';
import { log } from '../lib/log.js';
import type { ArchiveRow } from '../store/archive.js';

const ORIGIN = 'https://www.essentialenergy.com.au';
const FEEDS = {
  current: `${ORIGIN}/api/outagedata/current`,
  future: `${ORIGIN}/api/outagedata/future`,
} as const;
const LOCATIONS_URL = `${ORIGIN}/Assets/kmz/cache/locations-api.txt`;

// The feed sits behind Cloudflare, which turns away requests that don't look
// like the outage map's own. Send what a browser on that page would.
const REQUEST_HEADERS = {
  'User-Agent':
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/147.0.0.0 Safari/537.36',
  Accept: 'application/json, text/plain, */*',
  'Accept-Language': 'en-AU,en;q=0.9',
  Referer: `${ORIGIN}/outages-and-faults/power-outages`,
};

// The web host's IP is refused by Cloudflare (403, Dec 2026), so when
// ESSENTIAL_PROXY_FILE names a list of proxies the feed goes through them
// (see shared/proxyPool.ts). Unset, requests go direct as before.
const looksLikeJsonArray = (body: string): boolean => body.trimStart().startsWith('[');
const looksLikeLocalityList = (body: string): boolean => body.includes('|');
const proxyPool = new ProxyPool({
  name: 'essential',
  file: () => config.ESSENTIAL_PROXY_FILE,
  checkUrl: FEEDS.current,
  headers: REQUEST_HEADERS,
  validate: looksLikeJsonArray,
});
// With proxies configured, still try a direct request now and then, so the
// pool stops being used as soon as the block is lifted.
const DIRECT_RETRY_MS = 60 * 60 * 1000;
let directOk = false;
let directTriedAt = 0;

export function essentialProxyStats(): ProxyPoolStats & { direct_ok: boolean } {
  return { ...proxyPool.stats(), direct_ok: directOk };
}

/** The map's own cache-buster: Unix seconds in 2-minute buckets. */
function withCacheBucket(url: string, nowMs = Date.now()): string {
  return `${url}?v=${Math.floor(nowMs / 120_000)}`;
}

/** GET a public Essential URL: direct when that works, else through the proxy pool. */
async function getText(url: string, validate: (body: string) => boolean): Promise<string> {
  const direct = async (): Promise<string> => {
    const body = await fetchText(url, { headers: REQUEST_HEADERS, timeoutMs: 20_000 });
    if (!validate(body)) throw new Error('essential: unexpected response body');
    return body;
  };
  if (!proxyPool.isConfigured()) return direct();
  const now = Date.now();
  if (directOk || now - directTriedAt >= DIRECT_RETRY_MS) {
    directTriedAt = now;
    try {
      const body = await direct();
      if (!directOk) log.info('essential: direct requests work again; proxies set aside');
      directOk = true;
      return body;
    } catch {
      directOk = false;
    }
  }
  return proxyPool.fetchText(url, 30_000, validate);
}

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

/** The locality list, cached. A failed read leaves the last good list in place. */
async function loadLocalities(): Promise<EssentialLocality[]> {
  const now = Date.now();
  if (localityCache) {
    const ttl = localityCache.ok ? LOCATIONS_TTL_MS : LOCATIONS_RETRY_MS;
    if (now - localityCache.fetchedAt < ttl) return localityCache.list;
  }
  try {
    const txt = await getText(LOCATIONS_URL, looksLikeLocalityList);
    const list = parseLocalities(txt);
    if (list.length === 0) throw new Error('no localities in the list');
    localityCache = { list, fetchedAt: now, ok: true };
  } catch (err) {
    log.warn({ err: (err as Error).message }, 'essential: locality list read failed, suburbs left empty');
    localityCache = { list: localityCache?.list ?? [], fetchedAt: now, ok: false };
  }
  return localityCache.list;
}

export function _resetEssentialLocalitiesForTests(): void {
  localityCache = null;
  directOk = false;
  directTriedAt = 0;
}

export async function fetchFeed(feedType: EssentialFeedType): Promise<EssentialOutage[]> {
  // Localities first: through a proxy pool, two requests at once would
  // spread over two proxies for no gain.
  const localities = await loadLocalities();
  const body = await getText(withCacheBucket(FEEDS[feedType]), looksLikeJsonArray);
  let records: unknown;
  try {
    records = JSON.parse(body);
  } catch (err) {
    throw new Error(`essential ${feedType}: JSON parse failed: ${(err as Error).message}`);
  }
  if (!Array.isArray(records)) {
    throw new Error(`essential ${feedType}: expected a JSON array`);
  }
  return parseEssentialJson(records, feedType, localities);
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
  proxyPool.start();
  registerSource<EssentialOutage[]>({
    name: 'essential_current',
    family: 'power',
    intervalMs: 180_000,
    fetch: () => fetchFeed('current'),
    archiveItems: essentialArchiveItems,
  });
  registerSource<EssentialOutage[]>({
    name: 'essential_future',
    family: 'power',
    intervalMs: 180_000,
    fetch: () => fetchFeed('future'),
    archiveItems: essentialArchiveItems,
  });
}

export default register;
