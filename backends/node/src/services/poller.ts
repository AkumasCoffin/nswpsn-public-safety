/**
 * Generic source poller — replaces python's `prewarm_loop`.
 *
 * Walks every registered source and runs it on its own setInterval.
 * Each source's failures are tracked independently; on consecutive
 * failure the next attempt waits backoffSeconds(failureCount) past the
 * normal interval. Success resets the counter.
 *
 * Every source polls on its single `intervalMs` cadence 24/7. (The old
 * active/idle split — driven by the page-active heartbeat — was removed;
 * the Discord bot is a round-the-clock consumer, so backend freshness
 * shouldn't depend on whether anyone's viewing the website.)
 *
 * Why each source is its own setInterval rather than one big tick:
 *   - One slow source can't starve the others
 *   - Backoff per-source is simpler to reason about
 */
import { liveStore } from '../store/live.js';
import { archiveWriter } from '../store/archive.js';
import { log } from '../lib/log.js';
import { backoffSeconds } from '../sources/shared/backoff.js';
import { defaultArchiveItems } from './archiveExtract.js';
import {
  allSources,
  familyTable,
  type SourceDefinition,
} from './sourceRegistry.js';

// Sources that go to LiveStore for live serving but are NEVER archived
// to the per-family archive_* tables. Mirrors python's `skip_keys` at
// external_api_proxy.py:4424. These are reference / static data that
// don't represent incidents — including them would flood the logs
// page with camera locations and clog the archive tables.
const SKIP_ARCHIVE = new Set<string>([
  'traffic_cameras',
  'qld_cameras',
  'qld_flood_cameras',
  'aviation_cameras',
  'centralwatch_cameras',
  'weather_current',
  'weather_radar', // tile metadata, not incidents — python never archived
  // The gridded weather field. Same class as weather_radar: a source's
  // snapshot here is a WeatherManifest (timestep axes, variable lists, tile
  // paths), not a list of incidents — so defaultArchiveItems wrote the whole
  // manifest as ONE row with no source_id, on every poll, with nothing to
  // dedup against. The three dependent sources poll every 10 min and return
  // the unchanged manifest on each 'fresh' short-circuit, which was ~430
  // multi-KB rows a day appearing in history and the facet rollups as bogus
  // weather_* sources with no title and no position.
  'weather_grid',
  'weather_marine',
  'weather_flood',
  'weather_air',
  'ausgrid_stats',
  'beachsafe',
  'beachwatch',
  // Live-only aircraft positions — a 12 s cadence would flood
  // archive_misc with hundreds of rows per tick for zero incident value.
  'adsb_aircraft',
  // Satellite fire detections. These never carried a source_id, so dedup
  // could never collapse them: NSW-only they were already writing ~34k
  // rows (16 MB) a day, and nothing surfaces them — there is no FIRMS
  // provider in filterCache, so they never reached the logs page. The
  // Australia-wide bbox would have taken that past half a million rows a
  // day. The live layer reads the snapshot, not the archive.
  'firms_hotspots',
  // IronSights' data breach list: no positions, no logs-page provider, and
  // the feed already keeps its own six weeks of history.
  'data_breaches',
]);

/** How many polls per source the health counts look back over. */
export const RECENT_POLLS = 200;

function recordPoll(state: SourceState, ok: boolean): void {
  state.recent.push(ok);
  if (state.recent.length > RECENT_POLLS) state.recent.splice(0, state.recent.length - RECENT_POLLS);
}

interface SourceState {
  timer: NodeJS.Timeout | null;
  failureCount: number;
  /** How the most recent polls went, oldest first, true = success. At most
   *  RECENT_POLLS long. The admin panel's success / failure counts are over
   *  this window, so an old run of failures ages out by itself and nothing
   *  has to be reset by hand. */
  recent: boolean[];
  /** Wall-clock of last successful fetch (epoch seconds). */
  lastSuccessTs: number | null;
  /** Wall-clock of last attempt (success or failure). */
  lastAttemptTs: number | null;
  lastError: string | null;
  /** Promise of an in-progress runOnce, or null when idle. Used to
   *  coalesce concurrent calls — without this, prewarmAll's timeout
   *  could leave a slow fetch running while startPolling fires
   *  another runOnce for the same source via armOne, doubling the
   *  upstream traffic and racing the LiveStore write. */
  inFlight: Promise<void> | null;
}

const _state = new Map<string, SourceState>();
let _running = false;
// Set by prewarmAll() so startPolling() knows to skip its initial-tick
// scheduling and just arm the regular intervals — the prewarm already
// did the first round.
let _prewarmDone = false;

function intervalFor(src: SourceDefinition): number {
  return src.intervalMs;
}

function ensureState(name: string): SourceState {
  let s = _state.get(name);
  if (!s) {
    s = {
      timer: null,
      failureCount: 0,
      recent: [],
      lastSuccessTs: null,
      lastAttemptTs: null,
      lastError: null,
      inFlight: null,
    };
    _state.set(name, s);
  }
  return s;
}

/** Best-effort row-count for log output. Looks for the common shapes
 *  every source returns — arrays, GeoJSON FeatureCollections, the
 *  pager `{messages}` blob, BOM `{warnings}`. Falls back to "ok" so
 *  the log line still says SOMETHING useful. */
function countItems(data: unknown): string {
  if (Array.isArray(data)) return `${data.length}`;
  if (data && typeof data === 'object') {
    const o = data as Record<string, unknown>;
    if (Array.isArray(o['features'])) return `${(o['features'] as unknown[]).length}`;
    if (Array.isArray(o['messages'])) return `${(o['messages'] as unknown[]).length}`;
    if (Array.isArray(o['warnings'])) return `${(o['warnings'] as unknown[]).length}`;
    if (Array.isArray(o['alerts'])) return `${(o['alerts'] as unknown[]).length}`;
    if (Array.isArray(o['Markers'])) return `${(o['Markers'] as unknown[]).length}`;
    if (typeof o['count'] === 'number') return `${o['count']}`;
  }
  return 'ok';
}

async function runOnce(src: SourceDefinition): Promise<void> {
  const state = ensureState(src.name);
  // Coalesce concurrent invocations. If a previous runOnce is still
  // running (e.g. prewarmAll timed out before its slowest fetch
  // returned, but the regular interval has now armed another), await
  // the in-flight promise instead of starting a parallel fetch.
  if (state.inFlight) return state.inFlight;
  const promise = runOnceInner(src);
  state.inFlight = promise;
  try {
    await promise;
  } finally {
    state.inFlight = null;
  }
}

async function runOnceInner(src: SourceDefinition): Promise<void> {
  const state = ensureState(src.name);
  const startedAt = Date.now();
  state.lastAttemptTs = Math.floor(startedAt / 1000);
  try {
    const data = await src.fetch();
    liveStore.set(src.name, data);
    const fetchedAt = Math.floor(Date.now() / 1000);
    // Mirror to archive (append-only) UNLESS this source is in the
    // skip list (cameras, static metadata, etc.). Each archived poll
    // snapshot is fanned out into one row PER INCIDENT so
    // /api/data/history rows get title/severity/etc. projected from
    // JSONB the same way python's data_history did.
    if (!SKIP_ARCHIVE.has(src.name)) {
      // Use archiveSource if the source overrides it (rfs_incidents
      // -> rfs, bom_warnings -> bom_warning, traffic_incidents ->
      // traffic_incident) so archive rows align with python's
      // data_history source values and the SOURCE_TO_FAMILY lookup
      // in dataHistoryQuery resolves to the right archive table.
      const archiveSource = src.archiveSource ?? src.name;
      const rows = src.archiveItems
        ? src.archiveItems(data, fetchedAt, archiveSource)
        : defaultArchiveItems(archiveSource, data, fetchedAt);
      // Per-incident liveness lives on the sidecar's last_seen_at
      // column — bumped on every UPSERT. No tombstone INSERTs into
      // the parent archive needed.
      const tbl = familyTable(src.family);
      for (const row of rows) {
        archiveWriter.push(tbl, row);
      }
    }

    const wasFailing = state.failureCount > 0;
    state.failureCount = 0;
    recordPoll(state, true);
    state.lastSuccessTs = fetchedAt;
    state.lastError = null;
    const ms = Date.now() - startedAt;
    const count = countItems(data);
    if (wasFailing) {
      log.info({ source: src.name, count, ms }, 'poll recovered');
    } else {
      // Bumped from debug → info so per-source poll activity is
      // visible by default. Matches python's `🔥 RFS refreshed: 47`
      // style. With ~21 sources × 60-300s intervals this is ~5-20
      // lines/min — manageable.
      log.info({ source: src.name, count, ms }, 'poll ok');
    }
  } catch (err) {
    state.failureCount += 1;
    recordPoll(state, false);
    const newErr = (err as Error).message;
    const errChanged = newErr !== state.lastError;
    state.lastError = newErr;
    // Log policy: warn on the FIRST failure (transition) and on every
    // 10th repeat thereafter — chatty upstreams (open-meteo 429,
    // beachsafe 422) used to fire every poll cycle, drowning the log
    // with no new signal. The poll itself still backs off via
    // backoffSeconds(state.failureCount) so cadence drops naturally.
    const shouldLogWarn =
      state.failureCount === 1 || errChanged || state.failureCount % 10 === 0;
    if (shouldLogWarn) {
      log.warn(
        {
          source: src.name,
          consec_fails: state.failureCount,
          err: newErr,
        },
        'poll failed',
      );
    } else {
      log.debug(
        {
          source: src.name,
          consec_fails: state.failureCount,
          err: newErr,
        },
        'poll failed (repeat)',
      );
    }
  }
}

function armOne(src: SourceDefinition): void {
  const state = ensureState(src.name);
  if (state.timer) {
    clearTimeout(state.timer);
    state.timer = null;
  }
  // Backoff added on top of the normal interval after consecutive
  // failures so an unhappy source doesn't spam its upstream every cycle.
  const backoffMs = backoffSeconds(state.failureCount) * 1000;
  const delayMs = intervalFor(src) + backoffMs;
  state.timer = setTimeout(() => {
    void runOnce(src).finally(() => {
      // Re-arm regardless of outcome so the next tick is scheduled.
      if (_running) armOne(src);
    });
  }, delayMs);
  state.timer.unref?.();
}

/**
 * Fire every registered source's first poll in parallel and await all
 * of them with a bounded timeout. After this returns, LiveStore has at
 * least one snapshot per source that succeeded — so the very first
 * /api/* request after boot serves real data instead of an empty cache.
 *
 * Mirrors python's `prewarm_loop` initial pass at external_api_proxy.py
 * lines 4858-4899 (ThreadPoolExecutor over 6 workers, awaited before
 * the loop body starts iterating).
 *
 * The `timeoutMs` cap is a hard ceiling on how long boot will block.
 * Sources whose first fetch is still running when the timeout hits
 * keep running in the background — their state is updated when they
 * complete, just not in time to be reflected in the returned summary.
 */
export async function prewarmAll(timeoutMs: number = 30_000): Promise<{
  attempted: number;
  succeeded: number;
  failed: number;
  pending: number;
  durationMs: number;
}> {
  const t0 = Date.now();
  const sources = allSources();
  // runOnce never rejects (it catches internally and updates state),
  // so Promise.all is enough — but use allSettled for symmetry / future-
  // proofing if the contract ever changes.
  const all = Promise.allSettled(sources.map((src) => runOnce(src)));
  let timedOut = false;
  await Promise.race([
    all,
    new Promise<void>((resolve) =>
      setTimeout(() => {
        timedOut = true;
        resolve();
      }, timeoutMs).unref?.(),
    ),
  ]);
  _prewarmDone = true;

  // Summarise by inspecting state. lastSuccessTs >= t0/1000 = succeeded
  // during this prewarm; lastError set + lastAttemptTs >= t0/1000 = failed;
  // anything else = still pending (timed out).
  const tStartSec = Math.floor(t0 / 1000);
  let succeeded = 0;
  let failed = 0;
  let pending = 0;
  for (const src of sources) {
    const s = _state.get(src.name);
    if (s?.lastSuccessTs && s.lastSuccessTs >= tStartSec) {
      succeeded += 1;
    } else if (s?.lastError && s.lastAttemptTs && s.lastAttemptTs >= tStartSec) {
      failed += 1;
    } else {
      pending += 1;
    }
  }
  const durationMs = Date.now() - t0;
  log.info(
    { attempted: sources.length, succeeded, failed, pending, durationMs, timedOut },
    'pollers prewarmed',
  );
  return {
    attempted: sources.length,
    succeeded,
    failed,
    pending,
    durationMs,
  };
}

/** Start polling every registered source on its own interval. */
export function startPolling(initialDelayMs: number = 0): void {
  if (_running) return;
  _running = true;
  for (const src of allSources()) {
    if (_prewarmDone) {
      // prewarmAll already fired the first tick. Just arm the regular
      // interval timer; no need for the stagger since each source's
      // own armOne() handles its own timing from here.
      armOne(src);
      continue;
    }
    // Stagger the first tick of each source so a fleet of pollers
    // doesn't all hit the DB / network at the same instant after boot.
    const stagger = Math.floor(Math.random() * 2000);
    const delay = initialDelayMs + stagger;
    setTimeout(() => {
      if (!_running) return;
      void runOnce(src).finally(() => {
        if (_running) armOne(src);
      });
    }, delay).unref?.();
  }
  log.info({ count: allSources().length, prewarmed: _prewarmDone }, 'pollers started');
}

export function stopPolling(): void {
  _running = false;
  for (const s of _state.values()) {
    if (s.timer) {
      clearTimeout(s.timer);
      s.timer = null;
    }
  }
}

/** Snapshot of poller health — used by /api/status and /api/collection/status. */
export function pollerHealth(): Record<
  string,
  {
    failure_count: number;
    last_success_age_secs: number | null;
    last_attempt_age_secs: number | null;
    last_error: string | null;
  }
> {
  const now = Math.floor(Date.now() / 1000);
  const out: Record<string, ReturnType<typeof entryFor>> = {};
  for (const [name, s] of _state) {
    out[name] = entryFor(s, now);
  }
  return out;

  function entryFor(s: SourceState, n: number) {
    return {
      failure_count: s.failureCount,
      last_success_age_secs: s.lastSuccessTs ? n - s.lastSuccessTs : null,
      last_attempt_age_secs: s.lastAttemptTs ? n - s.lastAttemptTs : null,
      last_error: s.lastError,
    };
  }
}

// ---------------------------------------------------------------------------
// Per-source metric getters used by the source-health module. These expose
// the same in-memory state used by `pollerHealth()` but in a richer shape
// (raw timestamps + family + last_error) — that lets the admin source-health
// view compute its own derived state. NOT changing existing exports.
// ---------------------------------------------------------------------------
export interface SourceMetricSnapshot {
  name: string;
  family: string;
  /** How often the source is polled, in seconds. */
  interval_s: number;
  /** Epoch seconds. null = source has never succeeded since process start. */
  last_ok_at: number | null;
  /** Epoch seconds. null = source has never errored since process start. */
  last_error_at: number | null;
  /** Last error message, if any (cleared on next success). */
  last_error: string | null;
  consec_fails: number;
  /** Successes among the last `window` polls. */
  total_success: number;
  /** Failures among the last `window` polls. */
  total_fail: number;
  /** How many polls the two counts cover: up to RECENT_POLLS. */
  window: number;
}

/** Returns one entry per registered source. Sources that have never been
 *  polled still appear with all timestamps null and consec_fails 0. */
export function getSourceMetrics(): SourceMetricSnapshot[] {
  const out: SourceMetricSnapshot[] = [];
  for (const src of allSources()) {
    const s = _state.get(src.name);
    out.push({
      name: src.name,
      family: src.family,
      interval_s: Math.round(src.intervalMs / 1000),
      last_ok_at: s?.lastSuccessTs ?? null,
      // The per-source state tracks last_attempt + last_error together;
      // when lastError is set, lastAttemptTs is the failure timestamp.
      last_error_at: s?.lastError ? (s.lastAttemptTs ?? null) : null,
      last_error: s?.lastError ?? null,
      consec_fails: s?.failureCount ?? 0,
      total_success: (s?.recent ?? []).filter(Boolean).length,
      total_fail: (s?.recent ?? []).filter((ok) => !ok).length,
      window: s?.recent.length ?? 0,
    });
  }
  return out;
}

/** TEST-ONLY: seed one source's state directly so source-health tests can
 *  observe specific shapes without driving the full polling lifecycle. */
export function _seedSourceStateForTests(
  name: string,
  patch: Partial<SourceState>,
): void {
  const s = ensureState(name);
  Object.assign(s, patch);
}

/** TEST-ONLY: record one poll outcome the way a real poll does. */
export function _recordPollForTests(name: string, ok: boolean): void {
  recordPoll(ensureState(name), ok);
}

/** TEST-ONLY: reset the in-memory map. */
export function _resetPollerStateForTests(): void {
  for (const s of _state.values()) {
    if (s.timer) clearTimeout(s.timer);
  }
  _state.clear();
  _running = false;
  _prewarmDone = false;
}
