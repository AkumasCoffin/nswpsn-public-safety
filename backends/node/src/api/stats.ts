/**
 * Stats / cache / collection-status routes.
 *
 * Combines several "what's in memory right now?" views into a small
 * router. None of these touch Postgres on the request path — they all
 * roll up data already sitting in the LiveStore + poller-health +
 * archive-writer + activity-mode singletons.
 *
 * Routes (mirrors Python in external_api_proxy.py):
 *   /api/stats/history       → line 6250-6290.
 *     Python reads the `stats_snapshots` table for historical chart data.
 *     We don't write that table from Node yet (no archiver for snapshot
 *     summaries). Returning `[]` is the same shape Python emits when the
 *     DB query errors. See TODO at the bottom.
 *   /api/stats/summary       → line 6497-onwards.
 *     A nested rollup keyed by power/traffic/emergency/environment. We
 *     build the power section directly from LiveStore data we own; the
 *     traffic/emergency/environment branches stay zeroed because the
 *     other agent is wiring those sources. They'll fill in as those
 *     LiveStore keys appear — no contract change needed.
 *   /api/cache/status        → line 11675-11694.
 *   /api/cache/stats         → alias of /api/cache/status (Python aliases
 *                              both to the same handler).
 *   /api/collection/status   → line 6467-6494.
 */
import { Hono } from 'hono';
import { liveStore } from '../store/live.js';
import { pollerHealth } from '../services/poller.js';
import { archiveWriter } from '../store/archive.js';
import {
  activeViewerCount,
  dataViewerCount,
  listSessions,
} from '../services/activityMode.js';
import type { EndeavourOutage } from '../sources/endeavour.js';
import { ausgridScheduled, type AusgridOutagesPayload } from '../sources/ausgrid.js';
import type { EssentialOutage } from '../sources/essential.js';
import type { TrafficSnapshot, TrafficCamerasSnapshot } from '../sources/traffic.js';
import type { RfsSnapshot } from '../sources/rfs.js';
import { getPool } from '../db/pool.js';
import { log } from '../lib/log.js';
import { requireRole, isOwner } from '../services/auth/roles.js';
import type { BomSnapshot } from '../sources/bom.js';
import type { BeachsafeBeach } from '../sources/beach.js';
import { INTERSTATE_STORES } from '../sources/interstateRoads.js';
import { mergedFires } from './fires.js';
import { DISTRIBUTOR_INFO, DISTRIBUTORS, mergedOutages, type Distributor, type Outage } from './outages.js';
import { roadFeed } from './traffic.js';

export const statsRouter = new Hono();

const ACTIVE_INTERVAL_SECS = 60;
const IDLE_INTERVAL_SECS = 300;
const PAGE_SESSION_TIMEOUT_SECS = 120;

// ---------------------------------------------------------------------------
// /api/stats/history — read 5-min snapshots from stats_snapshots.
// Mirrors python external_api_proxy.py:6250-6290.
// ---------------------------------------------------------------------------

interface StatsHistoryRow {
  timestamp: string | number;
  data: Record<string, unknown> | string;
}

// Legacy python rows in stats_snapshots stored data as a JSON string
// inside the JSONB column (double-encoded), so pg returns them as a
// string. New Node rows write a plain object. Coerce to object on read.
function unwrapSnapshotData(raw: unknown): Record<string, unknown> {
  if (typeof raw === 'string') {
    try {
      const parsed: unknown = JSON.parse(raw);
      if (parsed && typeof parsed === 'object') {
        return parsed as Record<string, unknown>;
      }
    } catch {
      // fall through — return empty object so the chart treats it as missing
    }
    return {};
  }
  if (raw && typeof raw === 'object') return raw as Record<string, unknown>;
  return {};
}

/** One row per 5 minutes across the 7-day window the `hours` param caps at,
 *  plus a little headroom. */
const MAX_HISTORY_ROWS = 2200;

const HISTORY_SQL = `SELECT "timestamp", data FROM (
         SELECT "timestamp", data FROM stats_snapshots
          WHERE "timestamp" >= $1
          ORDER BY "timestamp" DESC
          LIMIT $2
       ) recent
       ORDER BY "timestamp" ASC`;

// One row per step bucket: the newest in each. The same range scan over the
// "timestamp" index as above (at most the 7 days the table keeps, ~2,000
// rows); the buckets are then sorted and picked in memory. "timestamp" is a
// positive BIGINT, so the integer division is the floor.
const HISTORY_STEP_SQL = `SELECT "timestamp", data FROM (
         SELECT DISTINCT ON ("timestamp" / $3::bigint) "timestamp", data
           FROM stats_snapshots
          WHERE "timestamp" >= $1
          ORDER BY "timestamp" / $3::bigint DESC, "timestamp" DESC
          LIMIT $2
       ) recent
       ORDER BY "timestamp" ASC`;

const MIN_STEP_MINUTES = 5;
const MAX_STEP_MINUTES = 1440;

/**
 * ?step= in minutes: one row per that many minutes. Null when it is absent or
 * not a whole number, which leaves every row in; otherwise held to 5..1440.
 */
export function parseHistoryStep(raw: string | null | undefined): number | null {
  if (raw == null || !/^\s*-?\d+\s*$/.test(raw)) return null;
  const n = Number.parseInt(raw, 10);
  if (!Number.isFinite(n)) return null;
  return Math.min(MAX_STEP_MINUTES, Math.max(MIN_STEP_MINUTES, n));
}

statsRouter.get('/api/stats/history', async (c) => {
  const url = new URL(c.req.url);
  const hoursParam = url.searchParams.get('hours');
  let hours = Number.parseInt(hoursParam ?? '1', 10);
  if (!Number.isFinite(hours) || hours <= 0) hours = 1;
  hours = Math.min(hours, 168); // 7-day cap, matches python.

  const stepMinutes = parseHistoryStep(url.searchParams.get('step'));

  const pool = await getPool();
  if (!pool) return c.json([]);

  // Python schema: `timestamp BIGINT` ms epoch. See migration 009.
  const cutoffMs = Date.now() - hours * 3_600_000;
  try {
    // Newest MAX_HISTORY_ROWS, re-sorted ascending for the chart. The window is
    // capped at 7 days and the archiver writes one row per 5 minutes, so an
    // honest request is inside the limit; what the limit stops is a response
    // (and a parse, on a phone) that grows with every extra row in the table.
    const result =
      stepMinutes === null
        ? await pool.query<StatsHistoryRow>(HISTORY_SQL, [cutoffMs, MAX_HISTORY_ROWS])
        : await pool.query<StatsHistoryRow>(HISTORY_STEP_SQL, [cutoffMs, MAX_HISTORY_ROWS, stepMinutes * 60_000]);
    return c.json(
      result.rows.map((r) => ({
        timestamp: Number(r.timestamp),
        data: unwrapSnapshotData(r.data),
      })),
    );
  } catch (err) {
    log.warn({ err: (err as Error).message }, '/api/stats/history failed');
    return c.json({ error: (err as Error).message, data: [] }, 200);
  }
});

// ---------------------------------------------------------------------------
// /api/stats/summary — power roll-up from LiveStore.
// ---------------------------------------------------------------------------

interface PowerSummary {
  ausgrid: { unplanned: number; planned: number; customers_affected: number; total: number };
  endeavour: {
    current: number;
    current_active: number;
    future: number;
    customers_affected: number;
    current_maintenance: number;
  };
  essential: {
    unplanned: number;
    planned: number;
    future: number;
    total: number;
    customers_affected: number;
  };
  total_outages: number;
  total_customers: number;
  by_distributor: Record<string, { outages: number; customers: number }>;
}

/**
 * Every distributor's outages off now, from the merged list
 * (/api/v1/outages?status=active), and the distributors read so far. The
 * merged list has an outage once per feed that lists it (Endeavour's current
 * and maintenance overlap), so a distributor's id counts once.
 */
function outagesUnderWay(): { outages: Outage[]; read: Set<Distributor> } {
  const merged = mergedOutages({ status: ['active'] });
  const seen = new Set<string>();
  const outages = merged.outages.filter((o) => {
    if (!o.id) return true;
    const key = `${o.distributor}:${o.id}`;
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  });
  return { outages, read: merged.read };
}

/** Customers as a whole number, never negative. */
const wholeCustomers = (o: Outage): number => Math.max(0, Math.round(o.customers_affected) || 0);

/**
 * The power block of /api/stats/summary.
 *
 * `ausgrid`, `endeavour`, `essential`, `total_outages` and `total_customers`
 * are as they have always been: the three NSW distributors, each counted in
 * its own terms, and the totals are theirs alone. The Discord bot and the
 * archived snapshots read them, so they do not change as other states'
 * distributors are added.
 *
 * `by_distributor` is every distributor in one measure: outages under way
 * and the customers they have off, as the merged feed and by_state count
 * them. A distributor that has not been read yet (or is switched off) is
 * absent from it, not zero.
 */
export function summarisePower(): PowerSummary {
  const power: PowerSummary = {
    ausgrid: { unplanned: 0, planned: 0, customers_affected: 0, total: 0 },
    endeavour: {
      current: 0,
      current_active: 0,
      future: 0,
      customers_affected: 0,
      current_maintenance: 0,
    },
    essential: { unplanned: 0, planned: 0, future: 0, total: 0, customers_affected: 0 },
    total_outages: 0,
    total_customers: 0,
    by_distributor: {},
  };

  // --- Ausgrid: counted from the markers themselves. The snapshot also
  // lists planned work up to 30 days ahead (about 1,300 records); that has
  // not cut anyone off yet, so only outages under way are counted, as
  // Endeavour's future bucket is left out of its totals below.
  const ag = liveStore.getData<AusgridOutagesPayload>('ausgrid');
  if (ag && Array.isArray(ag.Markers)) {
    const now = Date.now();
    for (const m of ag.Markers) {
      if (ausgridScheduled(m, now)) continue;
      if (m.outageType === 'Planned') power.ausgrid.planned += 1;
      else power.ausgrid.unplanned += 1;
      power.ausgrid.customers_affected += m.customersAffected ?? 0;
    }
    power.ausgrid.total = power.ausgrid.planned + power.ausgrid.unplanned;
    power.total_outages += power.ausgrid.total;
    power.total_customers += power.ausgrid.customers_affected;
  }

  // --- Endeavour: three buckets in LiveStore, summed as Python does.
  const endeavCur = liveStore.getData<EndeavourOutage[]>('endeavour_current') ?? [];
  const endeavMaint = liveStore.getData<EndeavourOutage[]>('endeavour_maintenance') ?? [];
  const endeavFut = liveStore.getData<EndeavourOutage[]>('endeavour_planned') ?? [];
  power.endeavour.current = Array.isArray(endeavCur) ? endeavCur.length : 0;
  power.endeavour.current_maintenance = Array.isArray(endeavMaint) ? endeavMaint.length : 0;
  power.endeavour.future = Array.isArray(endeavFut) ? endeavFut.length : 0;
  // Python's `current_active` reflects the Supabase /rpc/get_outage_statistics
  // active_outages number. Without that call we use the sum of unplanned +
  // current-maintenance as a close proxy.
  power.endeavour.current_active = power.endeavour.current + power.endeavour.current_maintenance;
  // Customers affected: only count CURRENT outages (not future planned).
  // Earlier code summed all three buckets, which over-counts by including
  // future outages that aren't affecting anyone yet, and double-counts
  // when the same id appears in both current and maintenance. Dedup by
  // EndeavourOutage.id and sum across current + currentMaintenance only.
  const seen = new Set<string>();
  let endeavCustomers = 0;
  for (const o of [...endeavCur, ...endeavMaint]) {
    const id = o.id || '';
    if (id && seen.has(id)) continue;
    if (id) seen.add(id);
    endeavCustomers += o.customersAffected || 0;
  }
  power.endeavour.customers_affected = endeavCustomers;
  power.total_outages += power.endeavour.current_active;
  power.total_customers += endeavCustomers;

  // --- Essential: union of the two feeds, classified by outageType.
  const essCurrent = liveStore.getData<EssentialOutage[]>('essential_current') ?? [];
  const essFuture = liveStore.getData<EssentialOutage[]>('essential_future') ?? [];
  const essAll = [...essCurrent, ...essFuture];
  for (const o of essAll) {
    if (o.outageType === 'planned') power.essential.planned += 1;
    else power.essential.unplanned += 1;
    if (o.feedType === 'future') power.essential.future += 1;
    power.essential.customers_affected += o.customersAffected || 0;
  }
  power.essential.total = essAll.length;
  power.total_outages += essAll.length;
  power.total_customers += power.essential.customers_affected;

  // --- Every distributor, in the order the merged feed lists them.
  const underWay = outagesUnderWay();
  const counted = new Map<Distributor, { outages: number; customers: number }>();
  for (const o of underWay.outages) {
    let row = counted.get(o.distributor);
    if (!row) counted.set(o.distributor, (row = { outages: 0, customers: 0 }));
    row.outages += 1;
    row.customers += wholeCustomers(o);
  }
  for (const distributor of DISTRIBUTORS) {
    const row = counted.get(distributor);
    if (row) power.by_distributor[distributor] = row;
    else if (underWay.read.has(distributor)) power.by_distributor[distributor] = { outages: 0, customers: 0 };
  }

  return power;
}

// ---------------------------------------------------------------------------
// /api/stats/summary — traffic / emergency / environment roll-ups.
// All three read straight from LiveStore — the upstream calls already
// happened on the poller and the snapshots carry the fields python's
// per-call fetch was extracting (external_api_proxy.py:6634-6776).
// ---------------------------------------------------------------------------

interface TrafficSummary {
  incidents: number;
  crashes: number;
  hazards: number;
  breakdowns: number;
  changed_conditions: number;
  roadwork: number;
  fires: number;
  floods: number;
  major_events: number;
  lga_incidents: number;
  cameras: number;
  total: number;
}

function classifyTrafficIncident(
  props: Record<string, unknown>,
): 'crash' | 'breakdown' | 'hazard' | 'changed_conditions' | null {
  const pickStr = (k: string): string =>
    typeof props[k] === 'string' ? (props[k] as string).toUpperCase() : '';
  const all = [
    pickStr('mainCategory'),
    pickStr('subCategory'),
    pickStr('subCategoryA'),
    pickStr('headline'),
    pickStr('displayName'),
    pickStr('CategoryIcon'),
  ].join(' ');
  if (
    all.includes('CRASH') ||
    all.includes('COLLISION') ||
    all.includes('ROLLOVER')
  ) {
    return 'crash';
  }
  if (
    all.includes('BREAKDOWN') ||
    all.includes('BROKEN DOWN') ||
    all.includes('DISABLED') ||
    all.includes('STALLED')
  ) {
    return 'breakdown';
  }
  if (
    all.includes('HAZARD') ||
    all.includes('DEBRIS') ||
    all.includes('OBSTRUCTION') ||
    all.includes('ANIMAL') ||
    all.includes('OBJECT')
  ) {
    return 'hazard';
  }
  if (all.includes('CHANGED TRAFFIC CONDITIONS')) {
    return 'changed_conditions';
  }
  return null;
}

function isFeatureCollection(
  v: unknown,
): v is { features: Array<Record<string, unknown>> } {
  return (
    !!v &&
    typeof v === 'object' &&
    Array.isArray((v as { features?: unknown[] }).features)
  );
}

/** Count features in a TrafficSnapshot whose properties.ended is falsy
 *  — matches python's `not f.get('properties', f).get('ended', False)`
 *  filter at external_api_proxy.py:6679. */
function countActive(snap: TrafficSnapshot | null): number {
  if (!snap || !Array.isArray(snap.features)) return 0;
  let n = 0;
  for (const f of snap.features) {
    const props = (f as { properties?: Record<string, unknown> }).properties ?? {};
    if (!props['ended']) n += 1;
  }
  return n;
}

export function summariseTraffic(): TrafficSummary {
  const out: TrafficSummary = {
    incidents: 0,
    crashes: 0,
    hazards: 0,
    breakdowns: 0,
    changed_conditions: 0,
    roadwork: 0,
    fires: 0,
    floods: 0,
    major_events: 0,
    lga_incidents: 0,
    cameras: 0,
    total: 0,
  };

  const incidents = liveStore.getData<TrafficSnapshot>('traffic_incidents');
  if (incidents && Array.isArray(incidents.features)) {
    for (const f of incidents.features) {
      const props =
        ((f as unknown as { properties?: Record<string, unknown> }).properties ??
          (f as unknown as Record<string, unknown>));
      if (props['ended']) continue;
      out.incidents += 1;
      const cls = classifyTrafficIncident(props);
      if (cls === 'crash') out.crashes += 1;
      else if (cls === 'breakdown') out.breakdowns += 1;
      else if (cls === 'hazard') out.hazards += 1;
      else if (cls === 'changed_conditions') out.changed_conditions += 1;
    }
  }

  out.roadwork = countActive(liveStore.getData<TrafficSnapshot>('traffic_roadwork'));
  out.fires = countActive(liveStore.getData<TrafficSnapshot>('traffic_fire'));
  out.floods = countActive(liveStore.getData<TrafficSnapshot>('traffic_flood'));
  out.major_events = countActive(
    liveStore.getData<TrafficSnapshot>('traffic_majorevent'),
  );

  const cams = liveStore.getData<TrafficCamerasSnapshot>('traffic_cameras');
  out.cameras = cams && Array.isArray(cams.features) ? cams.features.length : 0;

  out.total =
    out.incidents +
    out.roadwork +
    out.fires +
    out.floods +
    out.major_events;
  return out;
}

interface EmergencySummary {
  rfs_incidents: number;
  rfs_by_level: { emergency_warning: number; watch_and_act: number; advice: number };
  bom_warnings: { land: number; marine: number; total: number };
}

export function summariseEmergency(): EmergencySummary {
  const out: EmergencySummary = {
    rfs_incidents: 0,
    rfs_by_level: { emergency_warning: 0, watch_and_act: 0, advice: 0 },
    bom_warnings: { land: 0, marine: 0, total: 0 },
  };

  const rfs = liveStore.getData<RfsSnapshot>('rfs_incidents');
  if (rfs && Array.isArray(rfs.features)) {
    out.rfs_incidents = rfs.features.length;
    for (const f of rfs.features) {
      const lvl = (f.properties?.alertLevel ?? '').toLowerCase();
      if (lvl.includes('emergency')) out.rfs_by_level.emergency_warning += 1;
      else if (lvl.includes('watch')) out.rfs_by_level.watch_and_act += 1;
      else out.rfs_by_level.advice += 1;
    }
  }

  // BOM snapshot already has a counts object — single read, no walk.
  const bom = liveStore.getData<BomSnapshot>('bom_warnings');
  if (bom && bom.counts) {
    out.bom_warnings.land = bom.counts.land ?? 0;
    out.bom_warnings.marine = bom.counts.marine ?? 0;
    out.bom_warnings.total = out.bom_warnings.land + out.bom_warnings.marine;
  }

  return out;
}

interface EnvironmentSummary {
  beaches_monitored: number;
  beaches_good: number;
  beaches_poor: number;
  beachsafe_patrolled: number;
}

export function summariseEnvironment(): EnvironmentSummary {
  const out: EnvironmentSummary = {
    beaches_monitored: 0,
    beaches_good: 0,
    beaches_poor: 0,
    beachsafe_patrolled: 0,
  };

  const bw = liveStore.getData<unknown>('beachwatch');
  if (isFeatureCollection(bw)) {
    out.beaches_monitored = bw.features.length;
    for (const f of bw.features) {
      const props = (f['properties'] as Record<string, unknown> | undefined) ?? {};
      const result = String(props['latestResult'] ?? '').toLowerCase();
      if (result === 'good' || result === 'excellent') out.beaches_good += 1;
      else if (result === 'bad' || result === 'poor') out.beaches_poor += 1;
    }
  }

  const bs = liveStore.getData<BeachsafeBeach[]>('beachsafe');
  if (Array.isArray(bs)) {
    for (const b of bs) {
      if (b.isPatrolledToday) out.beachsafe_patrolled += 1;
    }
  }

  return out;
}

// ---------------------------------------------------------------------------
// by_state — the same things counted per state, for the national dashboard's
// trend lines. Counted from the merged lists the public feeds answer with
// (api/fires.ts, api/traffic.ts, api/outages.ts), so a state's number here is
// the number of records its feed lists. LiveStore reads only.
// ---------------------------------------------------------------------------

const STATE_METRICS = [
  'fires',
  'fire_warnings',
  'roads',
  'roadwork',
  'road_floods',
  'major_events',
  'outages',
  'customers',
] as const;
export type StateMetric = (typeof STATE_METRICS)[number];
/** Whole numbers; a metric is absent where no feed read so far covers it for the state. */
export type StateStats = Partial<Record<StateMetric, number>>;

/** The order the states are listed in. */
const STATE_ORDER = ['NSW', 'QLD', 'VIC', 'SA', 'ACT', 'WA', 'NT', 'TAS'];

/** /api/traffic/<path> → its metric. */
const ROAD_FEEDS: ReadonlyArray<readonly [string, StateMetric]> = [
  ['incidents', 'roads'],
  ['roadwork', 'roadwork'],
  ['flood', 'road_floods'],
  ['majorevent', 'major_events'],
];

/**
 * Which road metrics each other state's feed can give (the record types
 * sources/interstateRoads.ts makes for it): SA's has no floods or events,
 * the ACT's no floods, and Tasmania's is closures only. NSW has a feed of its own for each.
 */
const INTERSTATE_ROAD_METRICS: Readonly<Record<keyof typeof INTERSTATE_STORES, readonly StateMetric[]>> = {
  QLD: ['roads', 'roadwork', 'road_floods', 'major_events'],
  VIC: ['roads', 'roadwork', 'road_floods', 'major_events'],
  SA: ['roads', 'roadwork'],
  ACT: ['roads', 'roadwork', 'major_events'],
  TAS: ['roads'],
};

export function summariseByState(): Record<string, StateStats> {
  const acc = new Map<string, StateStats>();
  /** Adds to a state's metric; n = 0 only says a feed covers it. */
  const add = (state: string, metric: StateMetric, n = 0): void => {
    let s = acc.get(state);
    if (!s) acc.set(state, (s = {}));
    s[metric] = (s[metric] ?? 0) + n;
  };

  // Fires: open records only (the merged list leaves closed ones out).
  const fires = mergedFires();
  for (const s of fires.sources) {
    if (s.updated_at) add(s.state, s.kind === 'warning' ? 'fire_warnings' : 'fires');
  }
  for (const f of fires.features) {
    const p = f.properties;
    if (p.kind === 'warning') add(p.state, 'fire_warnings', 1);
    else if (p.layer === 'fire') add(p.state, 'fires', 1);
  }

  // Roads: what /api/traffic/{incidents,roadwork,flood,majorevent} list.
  for (const [state, store] of Object.entries(INTERSTATE_STORES)) {
    if (!liveStore.get(store)) continue;
    for (const metric of INTERSTATE_ROAD_METRICS[state as keyof typeof INTERSTATE_STORES]) add(state, metric);
  }
  for (const [path, metric] of ROAD_FEEDS) {
    const feed = roadFeed(path);
    if (!feed) continue;
    if (liveStore.get(feed.store)) add('NSW', metric);
    for (const f of feed.records) add(f.properties.state, metric, 1);
  }

  // Power: outages off now, each under its own state. A state has the two
  // metrics once one of its distributors has been read; until then it is
  // absent, which is not the same as no outages.
  const power = outagesUnderWay();
  for (const distributor of power.read) {
    // Its own state, and any other its network reaches into (Essential, QLD).
    const info = DISTRIBUTOR_INFO[distributor];
    for (const state of [info.state, ...(info.also ?? [])]) {
      add(state, 'outages');
      add(state, 'customers');
    }
  }
  for (const o of power.outages) {
    add(o.state, 'outages', 1);
    add(o.state, 'customers', wholeCustomers(o));
  }

  const out: Record<string, StateStats> = {};
  const states = [...STATE_ORDER.filter((s) => acc.has(s)), ...[...acc.keys()].filter((s) => !STATE_ORDER.includes(s)).sort()];
  for (const state of states) {
    const s = acc.get(state)!;
    const row: StateStats = {};
    for (const m of STATE_METRICS) if (s[m] !== undefined) row[m] = s[m];
    out[state] = row;
  }
  return out;
}

statsRouter.get('/api/stats/summary', (c) =>
  c.json({
    timestamp: new Date().toISOString().replace(/\.\d+Z$/, 'Z'),
    power: summarisePower(),
    traffic: summariseTraffic(),
    emergency: summariseEmergency(),
    environment: summariseEnvironment(),
    by_state: summariseByState(),
  }),
);

// ---------------------------------------------------------------------------
// /api/cache/status (and /api/cache/stats alias) — what's in LiveStore right
// now, plus archive-writer queue depth and recent flush stats.
// ---------------------------------------------------------------------------

interface CacheEntry {
  key: string;
  age_seconds: number | null;
  status: 'fresh' | 'stale';
  size: number;
}

function cacheEntries(): CacheEntry[] {
  const now = Math.floor(Date.now() / 1000);
  const out: CacheEntry[] = [];
  for (const key of liveStore.keys()) {
    const snap = liveStore.get(key);
    if (!snap) continue;
    const age = now - snap.ts;
    out.push({
      key,
      age_seconds: age,
      // No per-key TTL on the Node side (LiveStore is "latest wins") —
      // anything older than 10 minutes counts as stale for this readout.
      status: age <= 600 ? 'fresh' : 'stale',
      // Approx size in bytes, since the snapshot is whatever the source
      // emits. Cheap-and-rough enough for a debug surface.
      size: JSON.stringify(snap.data).length,
    });
  }
  return out.sort((a, b) => a.key.localeCompare(b.key));
}

function cacheStatusBody() {
  const entries = cacheEntries();
  const fresh_count = entries.filter((e) => e.status === 'fresh').length;
  const stale_count = entries.length - fresh_count;
  return {
    prewarm_running: true,
    total_endpoints: entries.length,
    fresh_count,
    stale_count,
    total_fetch_time_ms: 0,
    db_path: 'postgres',
    entries,
    archive: archiveWriter.metrics(),
    poller: pollerHealth(),
  };
}

statsRouter.get('/api/cache/status', (c) => c.json(cacheStatusBody()));
statsRouter.get('/api/cache/stats', (c) => c.json(cacheStatusBody()));

// ---------------------------------------------------------------------------
// /api/collection/status — heartbeat-driven "are we collecting actively"
// view. Mirrors the Python handler at line 6467-6494.
// ---------------------------------------------------------------------------

statsRouter.get('/api/collection/status', (c) => {
  const data = dataViewerCount();
  const total = activeViewerCount();
  const active = data > 0;
  const sessions = listSessions().map(({ id, session }) => ({
    // First 8 chars of id followed by "..." — same short form Python
    // uses (line 6481). Trims the response without losing readability.
    id: id.length > 8 ? `${id.slice(0, 8)}...` : id,
    page_type: session.pageType,
    is_data_page: session.isDataPage,
    // No `ip`, though python sent one. This route is behind the general
    // credential gate — any page visitor's session token passes it — so the
    // field handed every caller the address of everyone currently on the site.
    // Nothing reads it; the counts are what the view is for.
    age_seconds: Math.floor((Date.now() - session.openedAt) / 1000),
  }));
  return c.json({
    mode: active ? 'active' : 'idle',
    interval_seconds: active ? ACTIVE_INTERVAL_SECS : IDLE_INTERVAL_SECS,
    total_viewers: total,
    data_viewers: data,
    sessions,
    last_heartbeat: null,
    idle_interval: IDLE_INTERVAL_SECS,
    active_interval: ACTIVE_INTERVAL_SECS,
    session_timeout: PAGE_SESSION_TIMEOUT_SECS,
    data_retention_days: 7,
  });
});

// ---------------------------------------------------------------------------
// /api/stats/archive/status + /api/stats/archive/trigger
// Mirrors python external_api_proxy.py:6293-6345. Reads stats_snapshots
// row counts (the same table /api/stats/history queries) so the response
// keys match python's contract: total_records, records_last_hour,
// oldest_record, newest_record, db_path, active_sessions.
// ---------------------------------------------------------------------------

import { writeStatsSnapshot } from '../services/statsArchiver.js';
import { sydneyIsoFromDate } from '../lib/sydneyTime.js';

interface ArchiveStatusRow {
  total: string | number;
  last_hour: string | number;
  oldest: string | number | null;
  newest: string | number | null;
}

statsRouter.get('/api/stats/archive/status', async (c) => {
  const data_viewers = dataViewerCount();
  const mode = data_viewers > 0 ? 'active' : 'idle';
  const currentInterval = data_viewers > 0 ? ACTIVE_INTERVAL_SECS : IDLE_INTERVAL_SECS;
  // Match python's response shape exactly. ArchiveWriter metrics are
  // additionally exposed under `archive_writer` so existing operator
  // tooling that checked Node-specific keys still has them.
  const m = archiveWriter.metrics();
  const sessions = listSessions().map(({ id }) =>
    id.length > 8 ? `${id.slice(0, 8)}...` : id,
  );

  let total_records = 0;
  let records_last_hour = 0;
  let oldestMs: number | null = null;
  let newestMs: number | null = null;

  const pool = await getPool();
  if (pool) {
    const cutoffMs = Date.now() - 3_600_000;
    try {
      const r = await pool.query<ArchiveStatusRow>(
        `SELECT
           COUNT(*)::bigint AS total,
           COUNT(*) FILTER (WHERE "timestamp" >= $1)::bigint AS last_hour,
           MIN("timestamp") AS oldest,
           MAX("timestamp") AS newest
         FROM stats_snapshots`,
        [cutoffMs],
      );
      const row = r.rows[0];
      if (row) {
        total_records = Number(row.total ?? 0);
        records_last_hour = Number(row.last_hour ?? 0);
        oldestMs = row.oldest != null ? Number(row.oldest) : null;
        newestMs = row.newest != null ? Number(row.newest) : null;
      }
    } catch (err) {
      log.warn(
        { err: (err as Error).message },
        '/api/stats/archive/status read failed',
      );
    }
  }

  return c.json({
    status: 'running',
    collection_mode: mode,
    current_interval_seconds: currentInterval,
    idle_interval_seconds: IDLE_INTERVAL_SECS,
    active_interval_seconds: ACTIVE_INTERVAL_SECS,
    active_pages: data_viewers,
    active_sessions: sessions,
    total_records,
    records_last_hour,
    oldest_record: oldestMs !== null ? sydneyIsoFromDate(new Date(oldestMs)) : null,
    newest_record: newestMs !== null ? sydneyIsoFromDate(new Date(newestMs)) : null,
    db_path: 'postgres',
    // Node-only extras kept so older tooling that reads them still works.
    archive_writer: {
      queue_size: m.queue_size,
      dropped: m.dropped,
      total_written: m.total_written,
      last_flush_age_secs: m.last_flush_age_secs,
      live_keys: liveStore.keys().length,
    },
  });
});

// /api/stats/archive/trigger — write a stats_snapshots row right now,
// then drain the archive writer queue. Mirrors python's `archive_current_stats`
// at external_api_proxy.py:6341, which also calls back into the snapshot
// writer to populate the table /api/stats/history reads from.
//
// POST + owner, where python had it on an ungated GET: every call writes a
// full-stats row and forces a flush, with no dedup, so anything that could
// reach it could inflate the snapshot table — and with it every chart payload
// read back out of /api/stats/history — as fast as it could loop.
statsRouter.post('/api/stats/archive/trigger', requireRole(isOwner), async (c) => {
  try {
    const wrote = await writeStatsSnapshot();
    const flushed = await archiveWriter.flush();
    return c.json({
      success: true,
      timestamp: new Date().toISOString(),
      stats_snapshot_written: wrote,
      flushed,
      after_flush: archiveWriter.metrics(),
    });
  } catch (err) {
    return c.json(
      { success: false, error: (err as Error).message },
      500,
    );
  }
});
