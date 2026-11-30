/**
 * Fetches the gridded weather field from Open-Meteo and stores it.
 *
 * This is the only code in the project that spends the Open-Meteo budget at
 * scale, so the arithmetic in weatherGrid.ts governs everything here:
 *
 *   - One request per cell carries the WHOLE series (past_days + forecast_days),
 *     so the timeline is free and only cell count x refresh rate costs anything.
 *   - Cells are batched into Open-Meteo's comma-separated coordinate form, so a
 *     full refresh is ~24 HTTP requests rather than 5,865.
 *   - A stored dataset younger than the refresh interval short-circuits the
 *     whole thing, because the poller fires sources on startup and a restart
 *     must not re-spend a day's quota.
 *
 * TIMEZONE
 * Requests are made in UTC and timesteps are stored as UTC instants. Australia
 * spans three time zones (four in summer), so there is no single local clock
 * that makes sense for a continental grid — "09:00" would mean two different
 * moments at opposite ends of the same field. The client formats into the
 * viewer's own zone.
 */
import { config } from '../config.js';
import { log } from '../lib/log.js';
import { fetchJson } from './shared/http.js';
import { registerSource } from '../services/sourceRegistry.js';
import {
  LAND_VARS, VAR_SCALE, type GridVar,
  allCells, batchCells, cellCount, gridGeometry, quantiseOne, reportSpend,
  reserveLocations,
} from './weatherGrid.js';
import {
  geometryMatches,
  mergeManifest,
  pruneGrids, readManifest, writeGrid, writeManifest,
  manifestIsFresh, manifestCovers, type ManifestVar, type WeatherManifest,
} from '../services/weatherStore.js';

const FORECAST_URL = config.OPEN_METEO_FORECAST_URL;

/** Hours between stored timesteps. */
export const STEP_HOURS = 3;

const UNITS: Readonly<Record<string, string>> = {
  temperature_2m: '°C',
  apparent_temperature: '°C',
  relative_humidity_2m: '%',
  precipitation: 'mm',
  pressure_msl: 'hPa',
  uv_index: '',
  cape: 'J/kg',
  wind_speed_10m: 'km/h',
  wind_direction_10m: '°',
  wind_gusts_10m: 'km/h',
};

interface HourlyBlock {
  time?: unknown;
  [key: string]: unknown;
}
interface OpenMeteoPoint {
  hourly?: HourlyBlock;
}

const sleep = (ms: number) => new Promise<void>((r) => { setTimeout(r, ms); });

/**
 * Fetch one batch, pacing first and surviving a rate limit.
 *
 * Shared by the land, marine and flood sources so there is one place that
 * knows how to talk to Open-Meteo at scale.
 *
 * A 429 is retried rather than thrown, because throwing discards every
 * location already spent on this run — the most expensive possible response to
 * being told to slow down. The pacer should prevent it; this is what happens
 * when the pacer is wrong, which it has been once already.
 */
/**
 * Whether a URL points at Open-Meteo's own public service — the one with the
 * rate limit. Everything else (a self-hosted instance, a test server) is a
 * private upstream the operator controls.
 */
export function isPublicOpenMeteo(url: string): boolean {
  try {
    const host = new URL(url).hostname;
    return host === 'open-meteo.com' || host.endsWith('.open-meteo.com');
  } catch {
    // An unparseable URL gets the cautious treatment.
    return true;
  }
}

/**
 * How many batches to keep in flight against this upstream.
 *
 * One, always, for the public API: its limit is per-minute locations, so
 * concurrency there only spends the window faster and earns 429s. Against a
 * private instance the picture inverts — the first 0.1-degree land run left
 * a 4-CPU container near idle (CPU 5%, RAM 2%) because the backend sent one
 * request and waited, 575 times in a row.
 */
export function batchConcurrency(url: string): number {
  if (isPublicOpenMeteo(url)) return 1;
  const n = config.WEATHER_FETCH_CONCURRENCY;
  return Number.isFinite(n) && n > 0 ? Math.floor(n) : 1;
}

/**
 * Run `worker(batch, index, offset)` over every batch with at most
 * `concurrency` in flight. `offset` is the batch's starting position in the
 * flattened cell sequence — precomputed, because with concurrent completion
 * an accumulated counter would assign cells by FINISH order and scatter the
 * field. The first failure stops lanes from starting new batches and the
 * whole run rejects, preserving the all-or-nothing contract of the loops
 * this replaces.
 */
export async function runBatches<T>(
  batches: ReadonlyArray<ReadonlyArray<T>>,
  concurrency: number,
  worker: (batch: ReadonlyArray<T>, index: number, offset: number) => Promise<void>,
): Promise<void> {
  const offsets: number[] = [];
  let acc = 0;
  for (const b of batches) { offsets.push(acc); acc += b.length; }
  let next = 0;
  let failed = false;
  const lanes = Array.from(
    { length: Math.max(1, Math.min(concurrency, batches.length)) },
    async () => {
      for (;;) {
        if (failed) return;
        const i = next;
        next += 1;
        if (i >= batches.length) return;
        try {
          await worker(batches[i]!, i, offsets[i]!);
        } catch (err) {
          failed = true;
          throw err;
        }
      }
    },
  );
  await Promise.all(lanes);
}

export async function pacedFetch<T>(url: string, locations: number): Promise<T> {
  const MAX_ATTEMPTS = 4;
  const publicUpstream = isPublicOpenMeteo(url);
  for (let attempt = 1; ; attempt += 1) {
    await reserveLocations(locations, undefined, publicUpstream);
    try {
      return await fetchJson<T>(url, {
        headers: { 'User-Agent': 'AusAware/1.0 (+https://ausaware.forcequit.xyz)' },
        // Far beyond the 15s default. A freshly started self-hosted instance
        // answers its first request for each variable by pulling model chunks
        // from S3, which takes well over 15s for a 250-location batch — the
        // first self-hosted deploy timed out every source for its first
        // minutes. The public API answers in seconds and never feels this.
        timeoutMs: 120_000,
      });
    } catch (err) {
      const status = (err as { status?: number | null }).status ?? null;
      // Transient: a dropped socket or timeout (status null) or a 5xx. These
      // heal in seconds — the self-hosted container closes connections while
      // it rewrites multi-GB chunk files, and one such blip used to kill a
      // whole 575-batch refresh and restart it from batch zero, which across
      // a ten-minute run meant it might never complete. A 4xx other than 429
      // is a request that can never succeed; retrying it is just noise.
      const transient = status === null || status >= 500;
      if (attempt >= MAX_ATTEMPTS || (!transient && status !== 429)) throw err;
      if (status === 429) {
        // Wait out a whole window: a 429 means the last minute is already
        // spent, so anything shorter just earns another one.
        const waitMs = 60_000 * attempt;
        log.warn(
          { attempt, waitMs, locations },
          'weather: rate limited by Open-Meteo, backing off',
        );
        await sleep(waitMs);
      } else {
        const waitMs = 10_000 * attempt;
        log.warn(
          { attempt, waitMs, err: (err as Error).message },
          'weather: transient upstream failure, retrying',
        );
        await sleep(waitMs);
      }
    }
  }
}

function asNumber(v: unknown): number | null {
  return typeof v === 'number' && Number.isFinite(v) ? v : null;
}

/**
 * Indices of the hourly series to keep, and the instants they fall on.
 *
 * Open-Meteo returns hourly; the map shows 3-hourly. A continental gradient
 * does not read any differently at one-hour resolution, and keeping every hour
 * would triple both the stored bytes and the number of files for no visible
 * gain. The click-readout endpoint serves the full hourly series for a single
 * point, which is where that detail is actually wanted.
 */
export function pickTimesteps(times: readonly string[], stepHours = STEP_HOURS): {
  indices: number[];
  timesteps: string[];
} {
  const indices: number[] = [];
  const timesteps: string[] = [];
  for (let i = 0; i < times.length; i += stepHours) {
    const t = times[i];
    if (typeof t !== 'string') continue;
    const iso = toUtcIso(t);
    if (iso === null) continue;
    indices.push(i);
    timesteps.push(iso);
  }
  return { indices, timesteps };
}

/**
 * Open-Meteo's time strings to real UTC instants.
 *
 * With `timezone=UTC` it returns naive stamps like `2026-10-06T00:00` — no
 * zone designator at all. `new Date()` reads a bare stamp as LOCAL time, so
 * parsing it directly would silently shift the whole time axis by the server's
 * offset, which in Sydney is 10 or 11 hours. The field would be labelled with
 * the wrong times and the "now" marker would land in the wrong place.
 */
export function toUtcIso(t: string): string | null {
  let s = t.trim();
  if (!/[Zz]$/.test(s) && !/[+-]\d\d:?\d\d$/.test(s)) {
    if (/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$/.test(s)) s = `${s}:00Z`;
    else if (/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}$/.test(s)) s = `${s}Z`;
    else return null;
  }
  const ms = Date.parse(s);
  return Number.isFinite(ms) ? new Date(ms).toISOString() : null;
}

function buildUrl(cells: ReadonlyArray<{ lat: number; lon: number }>): string {
  const lats = cells.map((c) => c.lat.toFixed(4)).join(',');
  const lons = cells.map((c) => c.lon.toFixed(4)).join(',');
  const params = new URLSearchParams({
    latitude: lats,
    longitude: lons,
    hourly: LAND_VARS.join(','),
    timezone: 'UTC',
    past_days: String(config.WEATHER_PAST_DAYS),
    forecast_days: String(config.WEATHER_FORECAST_DAYS),
  });
  if (config.OPEN_METEO_FORECAST_MODELS) params.set('models', config.OPEN_METEO_FORECAST_MODELS);
  return `${FORECAST_URL}?${params.toString()}`;
}

/**
 * Fetch, quantise and store one full grid.
 *
 * Returns the manifest, which becomes the LiveStore snapshot — small enough to
 * persist as JSON, unlike the ~5 MB of grids it describes.
 */
export async function refreshWeatherGrid(force = false): Promise<WeatherManifest> {
  const existing = await readManifest();
  // Covers the variable list as well as the age — a deploy that adds a
  // variable has to invalidate the cache, or the new layer has no grids
  // behind it until tomorrow.
  const covered = manifestCovers(existing, LAND_VARS, (v) => !v.marine && !v.flood && !v.air);
  if (!force && covered && geometryMatches(existing?.geometry, gridGeometry())
    && manifestIsFresh(existing, config.WEATHER_GRID_INTERVAL_MS)) {
    log.info({ issuedAt: existing!.issuedAt }, 'weather grid: stored dataset still current, not refetching');
    return existing!;
  }

  const geometry = gridGeometry();
  const cells = allCells(geometry);
  const total = cellCount(geometry);
  const batches = batchCells(cells, config.WEATHER_GRID_BATCH);
  const spend = reportSpend();

  // Allocated up front, one Int16Array per (variable, timestep), filled as
  // batches land. The alternative — holding every batch's JSON until the end —
  // peaks far higher for no benefit, and this process runs with a heap ceiling.
  let timesteps: string[] = [];
  let pick: number[] = [];
  const planes = new Map<GridVar, Int16Array[]>();
  let filled = 0;

  await runBatches(batches, batchConcurrency(FORECAST_URL), async (batch, b, offset) => {
    const data = await pacedFetch<OpenMeteoPoint | OpenMeteoPoint[]>(
      buildUrl(batch), batch.length,
    );
    const points = Array.isArray(data) ? data : [data];

    if (points.length !== batch.length) {
      // Silently accepting a short response would shift every subsequent cell
      // by one and skew the entire field — a wrong map rather than no map.
      throw new Error(
        `weather grid: batch ${b} asked for ${batch.length} locations, got ${points.length}`,
      );
    }

    for (let i = 0; i < points.length; i += 1) {
      // Position in the overall sequence, never a count of successes. A point
      // that comes back without an hourly block must still consume its index
      // and stay NODATA — advancing only on success would slide every cell
      // after the gap one place west and skew the whole field. The offset is
      // the batch's own, precomputed: with concurrent batches an accumulated
      // counter would assign cells by finish order.
      const cellIndex = offset + i;
      const hourly = points[i]?.hourly;
      if (!hourly) continue;

      if (timesteps.length === 0) {
        const times = Array.isArray(hourly.time) ? (hourly.time as string[]) : [];
        const picked = pickTimesteps(times);
        pick = picked.indices;
        timesteps = picked.timesteps;
        for (const v of LAND_VARS) {
          planes.set(v, timesteps.map(() => new Int16Array(total).fill(-32768)));
        }
      }

      for (const v of LAND_VARS) {
        const series = hourly[v];
        if (!Array.isArray(series)) continue;
        const arrays = planes.get(v);
        if (!arrays) continue;
        for (let t = 0; t < pick.length; t += 1) {
          arrays[t]![cellIndex] = quantiseOne(asNumber(series[pick[t]!]), v as GridVar);
        }
      }
      filled += 1;
    }
  });

  if (timesteps.length === 0) throw new Error('weather grid: upstream returned no time axis');

  for (const [v, arrays] of planes) {
    for (let t = 0; t < arrays.length; t += 1) {
      await writeGrid(v, timesteps[t]!, arrays[t]!);
    }
  }

  const vars: ManifestVar[] = LAND_VARS.map((name) => ({
    name,
    scale: VAR_SCALE[name],
    unit: UNITS[name] ?? '',
    marine: false,
  }));

  // Through the serialized merge, against the manifest AS IT IS NOW — not the
  // `existing` read when this refresh started. A land refresh takes minutes,
  // and marine, flood or air may all have folded themselves in during it;
  // building from the stale copy erased their sections (and pruneGrids then
  // deleted their grids from disk).
  //
  // Marine is a separate source on its own grid and time axis, and it folds
  // itself into this manifest. Rebuilding `vars` from LAND_VARS alone would
  // drop it — and because prune below keeps only what the manifest lists,
  // that would delete every marine grid on disk and force a full refetch the
  // same day. Carry whatever the dependents already wrote straight through.
  const manifest = await mergeManifest((current) => ({
    issuedAt: new Date().toISOString(),
    geometry,
    timesteps,
    vars: [...vars, ...(current?.vars.filter((v) => v.marine || v.flood || v.air) ?? [])],
    nodata: -32768,
    ...(current?.marineGeometry ? { marineGeometry: current.marineGeometry } : {}),
    ...(current?.marineTimesteps ? { marineTimesteps: current.marineTimesteps } : {}),
    ...(current?.floodGeometry ? { floodGeometry: current.floodGeometry } : {}),
    ...(current?.floodTimesteps ? { floodTimesteps: current.floodTimesteps } : {}),
    ...(current?.airGeometry ? { airGeometry: current.airGeometry } : {}),
    ...(current?.airTimesteps ? { airTimesteps: current.airTimesteps } : {}),
    ...(current?.marineIssuedAt ? { marineIssuedAt: current.marineIssuedAt } : {}),
    ...(current?.floodIssuedAt ? { floodIssuedAt: current.floodIssuedAt } : {}),
    ...(current?.airIssuedAt ? { airIssuedAt: current.airIssuedAt } : {}),
  }));
  await pruneGrids(manifest);

  log.info(
    {
      cells: total, filled, timesteps: timesteps.length,
      requests: batches.length, locationsPerDay: spend.locationsPerDay,
    },
    'weather grid: refreshed',
  );
  return manifest;
}

export function registerWeatherGridSource(): void {
  registerSource<WeatherManifest>({
    name: 'weather_grid',
    family: 'misc',
    intervalMs: config.WEATHER_GRID_INTERVAL_MS,
    fetch: () => refreshWeatherGrid(false),
  });
}
