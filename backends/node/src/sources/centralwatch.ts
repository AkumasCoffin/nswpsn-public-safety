/**
 * Central Watch fire-tower cameras.
 *
 * Now owned end-to-end by the Node backend. The refresh loop fetches the
 * upstream camera list every 6 hours with a plain request, falling back to
 * the Playwright browser worker (which solves the Vercel Security
 * Checkpoint) when that is refused, normalises the response,
 * and atomically writes backends/data/centralwatch_cameras.json. The camera
 * roster is near-static — new sites land once every few weeks at most — so
 * we don't burn the Vercel WAF budget on more frequent polls. The file
 * readers below stay backwards-compatible — when the writer is disabled
 * (no Playwright), the readers still serve the last-good JSON file so
 * deploys without chromium keep working.
 *
 * Off by default: unless CENTRALWATCH_ENABLED=true, nothing is fetched and
 * the readers answer empty. Central Watch's terms need a Partner API licence
 * for automated collection and republishing.
 *
 * Mirrors python `_refresh_centralwatch_data` and `_update_centralwatch_json`
 * (external_api_proxy.py:8321-8438).
 */
import { promises as fs } from 'node:fs';
import * as path from 'node:path';
import { fileURLToPath } from 'node:url';
import { log } from '../lib/log.js';
import { centralwatchBrowser } from '../services/centralwatchBrowser.js';
import { fetchJson } from './shared/http.js';

// Anchor the data path to this module's directory rather than
// process.cwd() — otherwise launching from another cwd silently serves
// zero cameras (ENOENT is swallowed by the readers). This module lives
// at backends/node/{src,dist}/sources/, so ../../../data reaches
// backends/data in both the tsx and compiled cases.
const __dirname = path.dirname(fileURLToPath(import.meta.url));
const JSON_PATH = path.resolve(
  __dirname,
  '..',
  '..',
  '..',
  'data',
  'centralwatch_cameras.json',
);
const REFRESH_INTERVAL_MS = 60_000; // file-reader cache invalidation
const API_REFRESH_INTERVAL_MS = 6 * 60 * 60 * 1000; // 6 h (4×/day) — roster is near-static
const API_ENDPOINT = 'https://centralwatch.watchtowers.io/au/api/cameras';

export interface CentralwatchSite {
  name: string;
  latitude: number | null;
  longitude: number | null;
  altitude: number | null;
  state: string;
}

export interface CentralwatchCameraRaw {
  id: string;
  name: string;
  siteId: string;
  time: string;
}

export interface CentralwatchCamera {
  id: string;
  name: string;
  siteName: string;
  siteId: string;
  latitude: number | null;
  longitude: number | null;
  altitude: number | null;
  state: string;
  imageUrl: string;
  time: string;
  source: 'centralwatch';
}

interface RawJson {
  lastUpdated?: string;
  source?: string;
  sites?: Record<string, CentralwatchSite>;
  cameras?: CentralwatchCameraRaw[];
}

interface CacheEntry {
  cameras: CentralwatchCamera[];
  sites: Record<string, CentralwatchSite>;
  loadedAt: number;
  fileMtimeMs: number;
}

let cache: CacheEntry | null = null;
let refreshTimer: NodeJS.Timeout | null = null;
let refreshInFlight = false;
let lastRefreshOk = 0;

function normaliseTime(raw: string): string {
  if (!raw) return '';
  if (raw.includes('+') && !raw.endsWith('Z')) {
    const idx = raw.indexOf('+');
    return `${raw.slice(0, idx)}Z`;
  }
  return raw;
}

function joinCameras(raw: RawJson): CentralwatchCamera[] {
  const sites = raw.sites ?? {};
  const cameras = Array.isArray(raw.cameras) ? raw.cameras : [];
  const out: CentralwatchCamera[] = [];
  for (const cam of cameras) {
    if (!cam || typeof cam !== 'object') continue;
    const site = sites[cam.siteId];
    if (!site) continue;
    // Don't drop cameras whose site is missing coordinates — python
    // emits them with `latitude: null` / `longitude: null` and the
    // dashboard tolerates it. Earlier revisions silently filtered
    // these out, hiding rural towers from /api/centralwatch/cameras.
    out.push({
      id: cam.id,
      name: cam.name || 'Fire Watch Camera',
      siteName: site.name || '',
      siteId: cam.siteId,
      latitude: typeof site.latitude === 'number' ? site.latitude : null,
      longitude: typeof site.longitude === 'number' ? site.longitude : null,
      altitude: site.altitude ?? null,
      state: site.state || '',
      imageUrl: `/api/centralwatch/image/${cam.id}`,
      time: normaliseTime(cam.time || ''),
      source: 'centralwatch',
    });
  }
  return out;
}

async function loadFromDisk(): Promise<CacheEntry | null> {
  let stat;
  try {
    stat = await fs.stat(JSON_PATH);
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code !== 'ENOENT') {
      log.warn(
        { err: (err as Error).message, path: JSON_PATH },
        'centralwatch JSON stat failed',
      );
    }
    return null;
  }
  if (cache && stat.mtimeMs === cache.fileMtimeMs) {
    cache.loadedAt = Date.now();
    return cache;
  }
  try {
    const text = await fs.readFile(JSON_PATH, 'utf8');
    const parsed = JSON.parse(text) as RawJson;
    const cameras = joinCameras(parsed);
    const entry: CacheEntry = {
      cameras,
      sites: parsed.sites ?? {},
      loadedAt: Date.now(),
      fileMtimeMs: stat.mtimeMs,
    };
    cache = entry;
    return entry;
  } catch (err) {
    log.warn(
      { err: (err as Error).message },
      'centralwatch JSON parse failed',
    );
    return cache;
  }
}

export async function getCentralwatchCameras(): Promise<CentralwatchCamera[]> {
  // The last-good file may still be on disk; don't publish it while off.
  if (process.env['CENTRALWATCH_ENABLED'] !== 'true') return [];
  if (cache && Date.now() - cache.loadedAt < REFRESH_INTERVAL_MS) {
    return cache.cameras;
  }
  const entry = await loadFromDisk();
  return entry?.cameras ?? [];
}

export async function getCentralwatchSites(): Promise<
  Array<{
    siteId: string;
    siteName: string;
    latitude: number | null;
    longitude: number | null;
    altitude: number | null;
    state: string;
    cameras: Array<{ id: string; name: string; imageUrl: string }>;
  }>
> {
  const cams = await getCentralwatchCameras();
  const groups = new Map<
    string,
    {
      siteId: string;
      siteName: string;
      latitude: number | null;
      longitude: number | null;
      altitude: number | null;
      state: string;
      cameras: Array<{ id: string; name: string; imageUrl: string }>;
    }
  >();
  for (const cam of cams) {
    const key = cam.siteId || cam.id;
    let group = groups.get(key);
    if (!group) {
      group = {
        siteId: key,
        siteName: cam.siteName || 'Unknown Site',
        latitude: cam.latitude,
        longitude: cam.longitude,
        altitude: cam.altitude,
        state: cam.state,
        cameras: [],
      };
      groups.set(key, group);
    }
    group.cameras.push({
      id: cam.id,
      name: cam.name,
      imageUrl: cam.imageUrl,
    });
  }
  return Array.from(groups.values());
}

// =============================================================================
// Writer + refresh loop (W8 port).
// =============================================================================

interface UpstreamSite {
  id?: string;
  name?: string;
  latitude?: number | null;
  longitude?: number | null;
  altitude?: number | null;
  state?: string | null;
}

interface UpstreamCamera {
  id?: string;
  name?: string;
  siteId?: string;
  time?: string;
}

interface UpstreamPayload {
  sites?: UpstreamSite[];
  cameras?: UpstreamCamera[];
}

/**
 * Atomic write — temp file + rename. Mirrors python's
 * `_update_centralwatch_json` (line ~8369).
 */
export async function writeCentralwatchJson(api: UpstreamPayload): Promise<boolean> {
  if (!api || typeof api !== 'object') return false;
  const rawSites = Array.isArray(api.sites) ? api.sites : [];
  const rawCameras = Array.isArray(api.cameras) ? api.cameras : [];
  if (rawSites.length === 0 || rawCameras.length === 0) {
    log.warn(
      { sites: rawSites.length, cameras: rawCameras.length },
      'centralwatch JSON update skipped: empty upstream payload',
    );
    return false;
  }

  const sitesDict: Record<string, CentralwatchSite> = {};
  for (const s of rawSites) {
    if (!s || !s.id) continue;
    sitesDict[s.id] = {
      name: s.name ?? '',
      latitude: typeof s.latitude === 'number' ? s.latitude : (null as unknown as number),
      longitude:
        typeof s.longitude === 'number' ? s.longitude : (null as unknown as number),
      altitude: s.altitude ?? null,
      state: s.state ?? '',
    };
  }

  const camerasList: CentralwatchCameraRaw[] = [];
  for (const cam of rawCameras) {
    if (!cam || !cam.id) continue;
    let camTime = cam.time ?? '';
    if (camTime && camTime.includes('+') && !camTime.endsWith('Z')) {
      camTime = `${camTime.split('+')[0]}Z`;
    }
    camerasList.push({
      id: cam.id,
      name: cam.name ?? '',
      siteId: cam.siteId ?? '',
      time: camTime,
    });
  }

  const lastUpdated = new Date().toISOString().replace(/\.\d{3}Z$/, 'Z');
  const payload = {
    lastUpdated,
    source: API_ENDPOINT,
    sites: sitesDict,
    cameras: camerasList,
  };

  const tmpPath = `${JSON_PATH}.tmp`;
  try {
    await fs.mkdir(path.dirname(JSON_PATH), { recursive: true });
    await fs.writeFile(tmpPath, JSON.stringify(payload, null, 2), 'utf8');
    await fs.rename(tmpPath, JSON_PATH);
    // Drop the in-memory cache so the next reader sees fresh data.
    cache = null;
    log.info(
      { sites: Object.keys(sitesDict).length, cameras: camerasList.length },
      'centralwatch JSON updated',
    );
    return true;
  } catch (err) {
    log.warn(
      { err: (err as Error).message },
      'centralwatch JSON write failed',
    );
    try {
      await fs.unlink(tmpPath);
    } catch {
      // ignore
    }
    return false;
  }
}

/**
 * The camera list by a plain request. Null when it is refused or isn't the
 * JSON we expect (a 429 checkpoint page, for one), so the caller can fall
 * back to the browser.
 */
async function fetchCamerasDirect(): Promise<UpstreamPayload | null> {
  try {
    const data = await fetchJson<UpstreamPayload>(API_ENDPOINT, {
      headers: {
        'User-Agent':
          'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/147.0.0.0 Safari/537.36',
        Accept: 'application/json',
        Referer: 'https://centralwatch.watchtowers.io/au',
      },
      timeoutMs: 20_000,
    });
    return data && typeof data === 'object' && Array.isArray(data.cameras) ? data : null;
  } catch (err) {
    log.info(
      { err: (err as Error).message },
      'centralwatch refresh: plain request refused, trying the browser',
    );
    return null;
  }
}

/**
 * One-shot refresh: pull the camera list (plain request, else the browser),
 * normalise, atomic-write the JSON file. Returns true on success.
 */
export async function refreshCentralwatchJson(): Promise<boolean> {
  try {
    // The camera list answers a plain request; only the images sit behind
    // Vercel's checkpoint. Read it directly, so the roster stays current
    // while the browser can't get through, and use the browser only when the
    // plain request is turned away.
    let data = await fetchCamerasDirect();
    if (!data && centralwatchBrowser.isReady()) {
      data = (await centralwatchBrowser.fetchJson(API_ENDPOINT)) as UpstreamPayload | null;
    }
    if (!data || typeof data !== 'object') {
      log.warn('centralwatch refresh: upstream returned no data');
      return false;
    }
    if (!Array.isArray(data.cameras) || data.cameras.length === 0) {
      log.warn('centralwatch refresh: upstream returned no cameras');
      return false;
    }
    const ok = await writeCentralwatchJson(data);
    if (ok) {
      lastRefreshOk = Date.now();
      log.info(
        { count: data.cameras.length },
        'centralwatch refresh: data refreshed',
      );
    }
    return ok;
  } catch (err) {
    log.warn(
      { err: (err as Error).message },
      'centralwatch refresh: threw',
    );
    return false;
  }
}

export function startCentralwatchRefreshLoop(): void {
  if (refreshTimer) return;
  if (process.env['CENTRALWATCH_ENABLED'] !== 'true') {
    log.info('centralwatch refresh loop off (CENTRALWATCH_ENABLED is not true)');
    return;
  }
  const tick = async (): Promise<void> => {
    if (refreshInFlight) return;
    if (Date.now() - lastRefreshOk < API_REFRESH_INTERVAL_MS) return;
    refreshInFlight = true;
    try {
      await refreshCentralwatchJson();
    } catch (err) {
      log.warn(
        { err: (err as Error).message },
        'centralwatch refresh tick failed',
      );
    } finally {
      refreshInFlight = false;
    }
  };
  // Tick every 5 min; the 6-hour throttle inside `tick` caps actual
  // upstream traffic to ~4 calls/day, but the fast tick lets us recover
  // quickly after a restart or a transient browser failure.
  refreshTimer = setInterval(() => void tick(), 5 * 60 * 1000);
  // First tick a few seconds after boot to let the browser settle.
  setTimeout(() => void tick(), 5_000);
}

export function stopCentralwatchRefreshLoop(): void {
  if (refreshTimer) {
    clearInterval(refreshTimer);
    refreshTimer = null;
  }
}

export function _resetCentralwatchCacheForTests(): void {
  cache = null;
  lastRefreshOk = 0;
}

export const _testHooks = {
  setCacheForTests(entry: CacheEntry | null): void {
    cache = entry;
  },
};
