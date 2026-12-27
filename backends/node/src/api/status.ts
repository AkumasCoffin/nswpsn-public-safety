/**
 * GET /api/status — Uptime Kuma / JSONata-friendly health endpoint.
 *
 * Mirrors python external_api_proxy.py:11354. The HTTP code reflects
 * critical backend state only (200 healthy or degraded, 503 down). The
 * JSON body has finer status (`ok | degraded | down`) plus a per-check
 * breakdown so monitor JSONata expressions stay short:
 *
 *   status                                      → 'ok' | 'degraded' | 'down'
 *   checks.database.ok                          → true / false
 *   checks.database.latency_ms < 200            → boolean
 *   checks.archive_writer.ok                    → true / false
 *
 * Shape parity with python's response — every check key python's
 * dashboard panels read is present here, even when the underlying
 * Node primitive doesn't exist (those report null/zero so the panels
 * render gracefully instead of as `—`). Specifically:
 *   - police_heatmap, cleanup, ram_cache: Node doesn't have these
 *     subsystems; the blocks are present with informational fields
 *     and `ok: true` so they don't trip the overall status.
 *   - ingest: pulled from archiveWriter.metrics().
 *   - sources rollup: per source, 'unknown' with no snapshot in LiveStore,
 *     otherwise the admin panel's state (services/sourceHealth.ts):
 *     'degraded' or 'down' when polls keep failing or the last good poll
 *     is too old. A snapshot restored from disk no longer reads 'ok' while
 *     every poll fails. Sources never move the overall status.
 *
 * Cached for 5s in-process to absorb monitor + dev-tab refresh storms.
 */
import { Hono } from 'hono';
import { getPool, READ_POOL_MAX } from '../db/pool.js';
import { liveStore } from '../store/live.js';
import { archiveWriter } from '../store/archive.js';
import { filterCacheLastRefreshAt } from '../store/filterCache.js';
import { allSources } from '../services/sourceRegistry.js';
import { getSourceMetrics } from '../services/poller.js';
import { sourceStateFor } from '../services/sourceHealth.js';
import { essentialBrowserStats } from '../sources/essential.js';
import { activeViewerCount } from '../services/activityMode.js';
import { cleanupStatsForStatus } from '../services/cleanup.js';
import { rdioSchedulerStats } from '../services/llm.js';
import { config, modeLabel } from '../config.js';
import { log } from '../lib/log.js';
import { z } from 'zod';
import { describeRoute, resolver } from 'hono-openapi';
import { fail, ok } from './v1/respond.js';
import { assertShape, envelope, ErrorBody, okJson, type SameShape } from './v1/schemas.js';

// Thresholds — match python defaults at lines 11020-11037.
const STATUS_DB_TIMEOUT_SECS = 5;
const STATUS_CACHE_TTL_MS = 5_000;
const STATUS_WRITER_STALE_SECS = 300;
const STATUS_FILTER_CACHE_STALE_SECS = 1800;
const STATUS_HEATMAP_STALE_SECS = 1800;
const STATUS_BUFFER_WARN_RECORDS = 10_000;
const FILTER_CACHE_REFRESH_INTERVAL_SECS = 60;
const ARCHIVE_FLUSH_INTERVAL_SECS_FALLBACK = 30;
// This block only REPORTS the cleanup cadence; services/cleanup.ts is what
// acts on it. The RETENTION figure is not duplicated here at all any more —
// it reaches the payload through cleanupStatsForStatus(), which reads the one
// definition in lib/retention.ts. The local copy this replaced was dead: it
// was computed on every boot and never read, while the number the endpoint
// actually served came from cleanup.ts the whole time.
const DATA_CLEANUP_INTERVAL_SECS = Number.parseInt(
  process.env['DATA_CLEANUP_INTERVAL_SECS']
    ?? process.env['DATA_CLEANUP_INTERVAL']
    ?? '3600',
  10,
);
// Boot grace windows — first heartbeat hasn't fired yet.
const WRITER_BOOT_GRACE_SECS = 60;
const FILTER_CACHE_BOOT_GRACE_SECS = 120;

const PROCESS_START_MS = Date.now();

export interface StatusPayload {
  status: 'ok' | 'degraded' | 'down';
  uptime_secs: number;
  started_at: number;
  now: number;
  mode: 'dev' | 'production';
  active_viewers: number;
  summary: {
    checks_failed: number;
    sources_total: number;
    sources_ok: number;
    sources_degraded: number;
    sources_down: number;
    sources_unknown: number;
  };
  checks: Record<string, Record<string, unknown>>;
}

interface CacheEntry {
  data: StatusPayload;
  httpCode: number;
  ts: number;
}
let statusCache: CacheEntry | null = null;

async function checkDatabase(): Promise<{
  block: Record<string, unknown>;
  critical: boolean;
  degraded: boolean;
}> {
  const t0 = Date.now();
  let pool;
  try {
    pool = await getPool();
  } catch (err) {
    return {
      block: {
        ok: false,
        latency_ms: null,
        error: (err as Error).message.slice(0, 200),
      },
      critical: true,
      degraded: false,
    };
  }
  if (!pool) {
    // No DATABASE_URL configured — treat as ok-but-informational. Most
    // routes that need the DB return 503 themselves; not a hard outage
    // from a status standpoint.
    return {
      block: { ok: true, configured: false, latency_ms: null },
      critical: false,
      degraded: false,
    };
  }
  const client = await pool.connect().catch((err) => err as Error);
  if (client instanceof Error) {
    return {
      block: { ok: false, latency_ms: null, error: client.message.slice(0, 200) },
      critical: true,
      degraded: false,
    };
  }
  try {
    // SET LOCAL is a no-op outside a transaction (postgres just warns),
    // so without the BEGIN/COMMIT the probe silently ran under the
    // pool's 30s default instead of the intended short timeout — on a
    // wedged DB /api/status hung ~30s instead of failing fast.
    await client.query('BEGIN');
    await client.query(
      `SET LOCAL statement_timeout = '${STATUS_DB_TIMEOUT_SECS * 1000}ms'`,
    );
    await client.query('SELECT 1');
    await client.query('COMMIT');
    const latency_ms = Date.now() - t0;
    return {
      block: {
        ok: true,
        latency_ms,
        // Field names mirror python's _db_pool_stats output so
        // dashboard panels render without aliasing.
        pool_in_use: Math.max(0, pool.totalCount - pool.idleCount),
        pool_idle: pool.idleCount,
        // From the pool itself: this was hardcoded at 20 while the read pool
        // is 40 (PG_POOL_MAX), so the DB health panel reported the pool twice
        // as busy as it was — the one number you look at to decide whether
        // saturation is the problem.
        pool_max: READ_POOL_MAX,
        pool_waiting: pool.waitingCount,
        error: null,
      },
      critical: false,
      degraded: false,
    };
  } catch (err) {
    // Roll back the aborted probe transaction so the connection doesn't
    // return to the pool stuck in "current transaction is aborted".
    try { await client.query('ROLLBACK'); } catch { /* ignore */ }
    const msg = (err as Error).message;
    // Postgres SQLSTATE 57014 = query_canceled (statement_timeout).
    // pg surfaces it as code === '57014' on the error.
    const code = (err as { code?: string }).code;
    const isTimeout = code === '57014';
    const latency_ms = Date.now() - t0;
    return {
      block: {
        ok: false,
        latency_ms,
        error: msg.slice(0, 200),
        code: code ?? null,
      },
      critical: !isTimeout,
      degraded: isTimeout,
    };
  } finally {
    client.release();
  }
}

function checkArchiveWriter(now: number): {
  block: Record<string, unknown>;
  critical: boolean;
} {
  const m = archiveWriter.metrics();
  const age = m.last_flush_age_secs;
  const upSecs = (now - PROCESS_START_MS) / 1000;
  // Boot grace: first ARCHIVE_FLUSH_INTERVAL hasn't elapsed yet.
  const stale = age !== null && age > STATUS_WRITER_STALE_SECS;
  const inGrace = age === null && upSecs < WRITER_BOOT_GRACE_SECS;
  const ok = !stale && (age !== null || inGrace);
  return {
    block: {
      ok,
      last_flush_age_secs: age,
      threshold_secs: STATUS_WRITER_STALE_SECS,
      // python's field name is flush_interval_secs; expose both for
      // dashboard frontends that read either.
      flush_interval_secs: Math.round(
        config.ARCHIVE_FLUSH_INTERVAL_MS / 1000,
      ) || ARCHIVE_FLUSH_INTERVAL_SECS_FALLBACK,
      queue_size: m.queue_size,
      dropped: m.dropped,
      total_written: m.total_written,
    },
    critical: !ok,
  };
}

function checkArchiveBuffer(): {
  block: Record<string, unknown>;
  degraded: boolean;
} {
  const m = archiveWriter.metrics();
  const overWarn = m.queue_size > STATUS_BUFFER_WARN_RECORDS;
  return {
    block: {
      ok: !overWarn,
      records: m.queue_size,
      warn_threshold: STATUS_BUFFER_WARN_RECORDS,
      hard_cap: 50_000,
    },
    degraded: overWarn,
  };
}

function checkFilterCache(now: number): {
  block: Record<string, unknown>;
  degraded: boolean;
} {
  // filterCacheLastRefreshAt() returns epoch SECONDS (per its docstring).
  // `now` is epoch milliseconds. Converting before subtracting otherwise
  // age comes out as ~1.7e9 seconds (~493000 hours, the bug the dashboard
  // surfaced as "Filter Cache 493205h").
  const lastTsSecs = filterCacheLastRefreshAt();
  const nowSecs = Math.floor(now / 1000);
  const upSecs = (now - PROCESS_START_MS) / 1000;
  const age = lastTsSecs > 0 ? Math.max(0, nowSecs - lastTsSecs) : null;
  const inGrace = age === null && upSecs < FILTER_CACHE_BOOT_GRACE_SECS;
  const stale = age !== null && age > STATUS_FILTER_CACHE_STALE_SECS;
  const ok = !stale && (age !== null || inGrace);
  return {
    block: {
      ok,
      last_refresh_age_secs: age,
      threshold_secs: STATUS_FILTER_CACHE_STALE_SECS,
      refresh_interval_secs: FILTER_CACHE_REFRESH_INTERVAL_SECS,
    },
    degraded: !ok,
  };
}

// ---------------------------------------------------------------------------
// Sections python has that Node doesn't natively track. We expose the
// shape so dashboard panels render gracefully (no `—` placeholders),
// using sentinel values (null / 0) where there's no Node equivalent yet.
// ---------------------------------------------------------------------------


/** Ingest activity — pulled from the archive writer's flush counters. */
function checkIngest(): Record<string, unknown> {
  const m = archiveWriter.metrics();
  return {
    last_flush_age_secs: m.last_flush_age_secs,
    last_flush_records: m.last_flush_records,
    last_flush_sources: m.last_flush_tables,
    last_flush_ms: m.last_flush_ms,
    total_records_flushed: m.total_written,
    total_flushes: m.total_flushes,
  };
}

/** Cleanup loop — partition drops + stats_snapshots prune. Real
 *  values from services/cleanup.ts. */
function checkCleanup(): Record<string, unknown> {
  return cleanupStatsForStatus();
}

/** RAM-cache hit-rate — LiveStore tracks hits/misses across the
 *  process lifetime. */
function checkRamCache(): Record<string, unknown> {
  return liveStore.cacheStats();
}

/** Hourly rdio summary scheduler. Surfaces enabled/reason/next-fire/
 *  last-fire so the dashboard can show whether the scheduler is alive
 *  without grepping logs. ok=false when enabled but the next fire is
 *  more than 75 min away (means the chain dropped) or the last run
 *  recorded an error. */
function checkRdioScheduler(nowMs: number): Record<string, unknown> {
  const s = rdioSchedulerStats();
  const nowSec = Math.floor(nowMs / 1000);
  const nextAge = s.next_fire_at != null ? s.next_fire_at - nowSec : null;
  // 75 min = one full hour + the worst case where last fire just landed.
  const armedOk = s.next_fire_at == null ? false : nextAge != null && nextAge < 75 * 60;
  return {
    ok: s.enabled ? armedOk && !s.last_error : true, // disabled = informational, not failing
    enabled: s.enabled,
    reason: s.reason,
    next_fire_at: s.next_fire_at,
    next_fire_in_secs: nextAge,
    last_fire_at: s.last_fire_at,
    last_fire_age_secs: s.last_fire_at != null ? nowSec - s.last_fire_at : null,
    last_run_ms: s.last_run_ms,
    last_result: s.last_result,
    last_error: s.last_error,
    total_fires: s.total_fires,
  };
}

// Friendly display labels for the Data Sources health panel, keyed by the actual
// registered source name (allSources()). Without these the dev panel shows raw
// snake_case (e.g. "traffic_roadwork"). Each label names the real UPSTREAM
// provider so a glance tells you where the data comes from (all traffic_* feeds
// are LiveTraffic / Transport for NSW). Unlisted names fall back to Title Case.
const SOURCE_LABELS: Record<string, string> = {
  rfs_incidents: 'RFS incidents',
  bom_warnings: 'BOM warnings',
  pager: 'Pagermon',
  traffic_incidents: 'LiveTraffic — incidents',
  traffic_roadwork: 'LiveTraffic — roadwork',
  traffic_flood: 'LiveTraffic — flood',
  traffic_fire: 'LiveTraffic — fire',
  traffic_majorevent: 'LiveTraffic — major events',
  traffic_cameras: 'LiveTraffic — cameras',
  nt_fire: 'NT Fire & Rescue',
  qld_fire: 'QFD incidents',
  qld_warning: 'QFD warnings',
  vic_emergency: 'VIC emergency events',
  wa_incident: 'DFES incidents',
  wa_warning: 'DFES warnings',
  tas_incident: 'TasALERT incidents',
  tas_warning: 'TasALERT warnings',
  tas_fire_bans: 'TasALERT fire bans and permits',
  tas_safer_places: 'TasALERT safer places',
  rfs_safer_places: 'NSW RFS safer places',
  roads_tas: 'TasALERT road closures',
  sa_cfs: 'SA CFS incidents',
  sa_mfs: 'SA MFS incidents',
  qld_cameras: 'QLD Traffic — cameras',
  qld_flood_cameras: 'QLD Traffic — flood cameras',
  beachwatch: 'Beachwatch',
  beachsafe: 'BeachSafe',
  weather_current: 'BOM weather',
  weather_radar: 'RainViewer radar',
  aviation_cameras: 'Airservices cameras',
  endeavour_current: 'Endeavour outages',
  endeavour_planned: 'Endeavour planned',
  endeavour_maintenance: 'Endeavour maintenance',
  ausgrid: 'Ausgrid outages',
  ausgrid_stats: 'Ausgrid stats',
  essential_current: 'Essential Energy outages',
  essential_future: 'Essential Energy planned',
  ausnet: 'AusNet outages',
  citipower: 'CitiPower outages',
  powercor: 'Powercor outages',
  jemena: 'Jemena outages',
  sapn: 'SA Power Networks outages',
  westernpower: 'Western Power outages',
  horizon: 'Horizon Power outages',
  firms_hotspots: 'NASA FIRMS hotspots',
  adsb_aircraft: 'ADS-B aircraft',
  user_incidents: 'User reports',
  dorsal_reports: 'Dorsal Watch shark reports',
  data_breaches: 'IronSights data breach tracker',
};

function sourceLabel(name: string): string {
  return (
    SOURCE_LABELS[name] ??
    name.replace(/_/g, ' ').replace(/\b\w/g, (c) => c.toUpperCase())
  );
}

function summariseSources(nowMs: number): {
  block: Record<string, Record<string, unknown>>;
  counts: { ok: number; degraded: number; down: number; unknown: number; total: number };
} {
  const sources = allSources();
  const metrics = new Map(getSourceMetrics().map((m) => [m.name, m]));
  const nowSec = Math.floor(nowMs / 1000);
  const block: Record<string, Record<string, unknown>> = {};
  const counts = { ok: 0, degraded: 0, down: 0, unknown: 0, total: sources.length };
  for (const s of sources) {
    const m = metrics.get(s.name);
    // getData returns null, not undefined, when there is no snapshot. The
    // `!== undefined` this replaced made every source read 'ok' forever.
    const has = liveStore.getData(s.name) != null;
    const health = m ? sourceStateFor(m, nowSec) : null;
    let status: 'ok' | 'degraded' | 'down' | 'unknown';
    if (health && (health.state === 'down' || health.state === 'degraded')) {
      status = health.state;
    } else {
      // A snapshot with no verdict yet (e.g. restored from disk, first poll
      // still to come) reads ok; no snapshot reads unknown.
      status = has ? 'ok' : 'unknown';
    }
    const softSec = health?.soft ?? Math.round(s.intervalMs / 1000);
    const hardSec = health?.hard ?? Math.round((s.intervalMs * 2) / 1000);
    block[s.name] = {
      // degraded stays ok so a single bad poll doesn't page anyone; down and
      // unknown do not.
      ok: status === 'ok' || status === 'degraded',
      status,
      family: s.family,
      label: sourceLabel(s.name),
      last_success_age_secs:
        m?.last_ok_at != null ? nowSec - m.last_ok_at : null,
      last_error_age_secs:
        m?.last_error_at != null ? nowSec - m.last_error_at : null,
      last_error: m?.last_error ?? null,
      consec_fails: m?.consec_fails ?? 0,
      soft_threshold_secs: softSec,
      hard_threshold_secs: hardSec,
    };
    counts[status] += 1;
  }
  return { block, counts };
}

async function computeStatus(): Promise<{
  payload: StatusPayload;
  httpCode: number;
}> {
  const nowMs = Date.now();
  const checks: Record<string, Record<string, unknown>> = {};
  let critical = false;
  let degraded = false;

  const db = await checkDatabase();
  checks['database'] = db.block;
  if (db.critical) critical = true;
  if (db.degraded) degraded = true;

  const writer = checkArchiveWriter(nowMs);
  checks['archive_writer'] = writer.block;
  if (writer.critical) critical = true;

  const buffer = checkArchiveBuffer();
  checks['archive_buffer'] = buffer.block;
  if (buffer.degraded) degraded = true;


  const fc = checkFilterCache(nowMs);
  checks['filter_cache'] = fc.block;
  if (fc.degraded) degraded = true;

  // Sections python had that Node doesn't track yet — present so the
  // dashboard panels render with sensible zeros instead of "—".
  checks['ingest'] = checkIngest();
  checks['cleanup'] = checkCleanup();
  checks['ram_cache'] = checkRamCache();
  checks['rdio_scheduler'] = checkRdioScheduler(nowMs);
  // The Essential Energy browser: not ok while Cloudflare is challenging it
  // or its loads are failing; never moves the overall status.
  const eb = essentialBrowserStats(nowMs);
  checks['essential_browser'] = { ok: eb.state !== 'challenged' && eb.state !== 'failing', ...eb };

  const sources = summariseSources(nowMs);
  checks['sources'] = sources.block as unknown as Record<string, unknown>;
  if (sources.counts.unknown > 0 && sources.counts.total > 0) {
    // Boot grace handled per-source via the 'unknown' status; not flipped
    // to degraded here because every source registers its own freshness
    // story via individual checks.
  }

  const failedChecks = Object.values(checks).reduce(
    (n, c) => n + (c['ok'] === false ? 1 : 0),
    0,
  );

  let overall: 'ok' | 'degraded' | 'down';
  let httpCode: number;
  if (critical) {
    overall = 'down';
    httpCode = 503;
  } else if (degraded) {
    overall = 'degraded';
    httpCode = 200;
  } else {
    overall = 'ok';
    httpCode = 200;
  }

  const payload: StatusPayload = {
    status: overall,
    uptime_secs: Math.floor((nowMs - PROCESS_START_MS) / 1000),
    started_at: Math.floor(PROCESS_START_MS / 1000),
    now: Math.floor(nowMs / 1000),
    mode: modeLabel(),
    active_viewers: activeViewerCount(),
    summary: {
      checks_failed: failedChecks,
      sources_total: sources.counts.total,
      sources_ok: sources.counts.ok,
      sources_degraded: sources.counts.degraded,
      sources_down: sources.counts.down,
      sources_unknown: sources.counts.unknown,
    },
    checks,
  };
  return { payload, httpCode };
}

export const statusRouter = new Hono();

// What /api/v1/ documents (api/v1/openapi.ts). The checks are internal and
// change as the backend does, so they are described loosely.
const Status = z.object({
  status: z.enum(['ok', 'degraded', 'down']),
  uptime_secs: z.number().int(),
  started_at: z.number().int().describe('Process start, unix seconds'),
  now: z.number().int().describe('Unix seconds'),
  mode: z.enum(['dev', 'production']),
  active_viewers: z.number().int().describe('Pages open on the site right now'),
  summary: z.object({
    checks_failed: z.number().int(),
    sources_total: z.number().int(),
    sources_ok: z.number().int(),
    sources_degraded: z.number().int(),
    sources_down: z.number().int(),
    sources_unknown: z.number().int(),
  }),
  checks: z
    .record(z.string(), z.record(z.string(), z.unknown()))
    .describe('One block per subsystem; most carry `ok`, and `sources` holds a block per live source'),
}).meta({ id: 'Status' });
assertShape<SameShape<z.infer<typeof Status>, StatusPayload>>();

statusRouter.get(
  '/api/status',
  describeRoute({
    operationId: 'getStatus',
    tags: ['Service'],
    summary: 'Service status',
    description:
      'Whether the API and the systems behind it are working. 200 when ok or degraded, 503 when down — the body says which, with a block per subsystem.',
    responses: {
      ...okJson(envelope(Status), 'ok or degraded'),
      503: {
        description: 'down — the same document with status "down", or an error (service_unavailable) when the status could not be worked out at all',
        content: { 'application/json': { schema: resolver(z.union([envelope(Status), ErrorBody])) } },
      },
    },
  }),
  async (c) => {
    const nowMs = Date.now();
    if (statusCache && nowMs - statusCache.ts < STATUS_CACHE_TTL_MS) {
      // Re-stamp the volatile fields so cached responses don't visibly drift.
      const fresh: StatusPayload = {
        ...statusCache.data,
        now: Math.floor(nowMs / 1000),
        uptime_secs: Math.floor((nowMs - PROCESS_START_MS) / 1000),
        active_viewers: activeViewerCount(),
      };
      return ok(c, fresh, statusCache.httpCode as 200 | 503);
    }
    try {
      const { payload, httpCode } = await computeStatus();
      statusCache = { data: payload, httpCode, ts: nowMs };
      return ok(c, payload, httpCode as 200 | 503);
    } catch (err) {
      log.error({ err }, '/api/status compute failed');
      return fail(c, 503, 'service_unavailable', 'Could not work out the status.', {
        status: 'down',
        error: (err as Error).message,
        now: Math.floor(nowMs / 1000),
      });
    }
  },
);

export function _resetStatusCacheForTests(): void {
  statusCache = null;
}
