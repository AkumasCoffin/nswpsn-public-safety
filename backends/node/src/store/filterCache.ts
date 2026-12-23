/**
 * Facet aggregation for /api/data/history/filters.
 *
 * Replaces Python's `data_history_filter_cache` table that was refreshed
 * every 5 min via 5×GROUP BY scans of `data_history`.
 *
 * Counts (rfs / power / traffic / misc) come from a GROUP BY scan over
 * the small archive_* tables on a 5-min loop. Bounded to the last 24h
 * of rows so the dropdown reflects what the user would actually see
 * when filtering. archive_misc has hundreds of pager hits per day; the
 * LiveStore-only walk used to surface just the latest poll's 100
 * messages and showed "Pager: 1".
 *
 * Response shape exactly matches Python's `_build_filters_response`:
 *   {
 *     providers: [{
 *       key, name, icon, color, count,
 *       types: [{ alert_type, name, count, categories, subcategories,
 *                 statuses, severities }]
 *     }],
 *     date_range: { oldest, newest, oldest_unix, newest_unix }
 *   }
 */
import { liveStore } from './live.js';
import { log } from '../lib/log.js';
import { getPool } from '../db/pool.js';
import type { ArchiveTable } from './archive.js';
import { sydneyIsoFromUnix } from '../lib/sydneyTime.js';

// ---------------------------------------------------------------------------
// Source / provider mapping — mirrors external_api_proxy.py:1114-1196
// ---------------------------------------------------------------------------

const RAW_SOURCE_TO_ALERT_TYPE: Record<string, string> = {
  // python canonical source names (also what migration 006 + the
  // archiveSource overrides write into archive_*).
  rfs: 'rfs',
  act_ambulance: 'act_ambulance',
  bom_marine: 'bom_marine',
  bom_land: 'bom_land',
  bom_warning: 'bom_land',
  bom: 'bom_land',
  traffic_incident: 'traffic_incident',
  traffic_roadwork: 'traffic_roadwork',
  traffic_flood: 'traffic_flood',
  traffic_fire: 'traffic_fire',
  traffic_majorevent: 'traffic_majorevent',
  traffic_alpine: 'traffic_alpine',
  traffic_lga: 'traffic_lga',
  livetraffic: 'traffic_incident',
  endeavour_current: 'endeavour_current',
  endeavour_planned: 'endeavour_planned',
  endeavour: 'endeavour_current',
  ausgrid: 'ausgrid',
  // current.kml carries BOTH planned + unplanned outages — essential.ts
  // routes them to raw sources essential_planned and essential_current
  // respectively. Both fold into the single alert_type 'essential_current'
  // ("Current Outages"); the planned/unplanned split lives in the
  // category dim (outageType). The previous mapping labelled this as
  // "Planned Outages" which was misleading for the unplanned half.
  essential_current: 'essential_current',
  essential_planned: 'essential_current',
  essential_future: 'essential_future',
  essential: 'essential_current',
  pager: 'pager',
  dorsal: 'dorsal',
  breach: 'breach',
  // LiveStore keys (the Node poller's source name) → alert_type. Without
  // these, the filter facet computation walks liveStore.keys() and
  // returns 0 for RFS, BoM, traffic_incidents because their LiveStore
  // keys don't match any alert_type. Symptom: logs.html dropdown shows
  // 0 incidents even when those tables are receiving fresh data.
  rfs_incidents: 'rfs',
  bom_warnings: 'bom_land',
  traffic_incidents: 'traffic_incident',
  dorsal_reports: 'dorsal',
  data_breaches: 'breach',
};

const ALERT_TYPE_PROVIDER: Record<string, [string, string]> = {
  // A provider is an ORGANISATION and a type is one of its feeds — the
  // same shape Endeavour Energy (Current / Planned Outages) and the ACT
  // Ambulance Service (Responses) already have. The fire agencies used to
  // be five types inside one provider called 'Fires', which put NSW,
  // Northern Territory, Queensland and Victoria behind a single entry in
  // a dropdown labelled "Data source" — a grouping, not a source.
  //
  // Queensland keeps two types because it genuinely publishes two feeds:
  // what is burning, and what the public is being told about it.
  rfs: ['rfs', 'Incidents'],
  nt_fire: ['nt_fire', 'Incidents'],
  qld_fire: ['qfd', 'Incidents'],
  qld_warning: ['qfd', 'Warnings'],
  vic_emergency: ['vic', 'Events'],
  wa_incident: ['dfes', 'Incidents'],
  wa_warning: ['dfes', 'Warnings'],
  // Two agencies, not two feeds of one: the Country Fire Service and
  // the Metropolitan Fire Service are separate services the way the
  // RFS and Fire & Rescue NSW are.
  sa_cfs: ['sacfs', 'Incidents'],
  sa_mfs: ['samfs', 'Incidents'],
  tas_incident: ['tasalert', 'Incidents'],
  tas_warning: ['tasalert', 'Warnings'],
  bom_land: ['bom', 'Land Warnings'],
  bom_marine: ['bom', 'Marine Warnings'],
  traffic_incident: ['livetraffic', 'Incidents'],
  traffic_roadwork: ['livetraffic', 'Roadwork'],
  traffic_flood: ['livetraffic', 'Flooding'],
  traffic_fire: ['livetraffic', 'Fires'],
  traffic_majorevent: ['livetraffic', 'Major Events'],
  traffic_alpine: ['livetraffic', 'Alpine'],
  traffic_lga: ['livetraffic', 'Council Roads'],
  endeavour_current: ['endeavour', 'Current Outages'],
  endeavour_planned: ['endeavour', 'Planned Outages'],
  ausgrid: ['ausgrid', 'Outages'],
  essential_current: ['essential', 'Current Outages'],
  essential_future: ['essential', 'Future Outages'],
  // The other states' distributors archive every outage, unplanned and
  // planned, under one source named for the distributor (sources/outages/),
  // so each is one provider with one type, as Ausgrid is.
  ausnet: ['ausnet', 'Outages'],
  citipower: ['citipower', 'Outages'],
  powercor: ['powercor', 'Outages'],
  jemena: ['jemena', 'Outages'],
  sapn: ['sapn', 'Outages'],
  westernpower: ['westernpower', 'Outages'],
  horizon: ['horizon', 'Outages'],
  pager: ['pager', 'Messages'],
  user_incident: ['user', 'User Incidents'],
  act_ambulance: ['actas', 'Responses'],
  // Keyed by the archived source, as every other type is: the logs page
  // sends a type's key back as ?source=, and no archive row says
  // 'shark_report' (that is the Discord alert type's name).
  dorsal: ['dorsal', 'Shark Reports'],
  breach: ['ironsights', 'Data Breaches'],
};

const PROVIDER_DISPLAY: Record<string, { name: string; icon: string; color: string }> = {
  // The colours match the agency pills on the map and the incident cards,
  // so an agency is the same colour wherever it appears.
  rfs: { name: 'NSW RFS', icon: 'fire', color: '#ef4444' },
  nt_fire: { name: 'NT Fire & Rescue', icon: 'fire', color: '#f97316' },
  qfd: { name: 'QLD Fire Dept', icon: 'fire', color: '#dc2626' },
  // Not 'fire': this feed carries Victoria's floods, storm damage and
  // hazmat as well, and two national agencies relay earthquake and
  // severe-weather warnings through it.
  vic: { name: 'VIC Emergency', icon: 'triangle-exclamation', color: '#6366f1' },
  // Named for the agency, as NSW RFS and QFD are. A handful of WA
  // records originate with DBCA (Parks & Wildlife) rather than DFES
  // and the feed does not say which, so all of them are attributed
  // to the department that publishes them.
  dfes: { name: 'DFES', icon: 'fire', color: '#e11d48' },
  sacfs: { name: 'SA CFS', icon: 'fire', color: '#ea580c' },
  samfs: { name: 'SA MFS', icon: 'fire', color: '#0ea5e9' },
  // The state's warning service, so floods and storms as well as fires.
  tasalert: { name: 'TasALERT', icon: 'triangle-exclamation', color: '#14b8a6' },
  bom: { name: 'Bureau of Meteorology', icon: 'cloud', color: '#3b82f6' },
  livetraffic: { name: 'LiveTraffic NSW', icon: 'road', color: '#f97316' },
  endeavour: { name: 'Endeavour Energy', icon: 'bolt', color: '#fbbf24' },
  ausgrid: { name: 'Ausgrid', icon: 'plug', color: '#f59e0b' },
  essential: { name: 'Essential Energy', icon: 'bolt', color: '#06b6d4' },
  // One colour for all of them, Endeavour's: nobody has chosen these
  // distributors' own yet, and the logs page will when it lists them.
  ausnet: { name: 'AusNet', icon: 'bolt', color: '#fbbf24' },
  citipower: { name: 'CitiPower', icon: 'bolt', color: '#fbbf24' },
  powercor: { name: 'Powercor', icon: 'bolt', color: '#fbbf24' },
  jemena: { name: 'Jemena', icon: 'bolt', color: '#fbbf24' },
  sapn: { name: 'SA Power Networks', icon: 'bolt', color: '#fbbf24' },
  westernpower: { name: 'Western Power', icon: 'bolt', color: '#fbbf24' },
  horizon: { name: 'Horizon Power', icon: 'bolt', color: '#fbbf24' },
  pager: { name: 'Pager', icon: 'pager', color: '#8b5cf6' },
  user: { name: 'User Submissions', icon: 'user', color: '#a855f7' },
  actas: { name: 'ACT Ambulance Service', icon: 'truck-medical', color: '#ec4899' },
  // Cyan matches the beaches layer this feed is shown on.
  dorsal: { name: 'Dorsal Watch', icon: 'fish-fins', color: '#06b6d4' },
  ironsights: { name: 'IronSights', icon: 'user-shield', color: '#a78bfa' },
};

const PROVIDER_ORDER = [
  'rfs',
  'nt_fire',
  'qfd',
  'vic',
  'dfes',
  'sacfs',
  'samfs',
  'tasalert',
  'bom',
  'livetraffic',
  'endeavour',
  'ausgrid',
  'essential',
  'ausnet',
  'citipower',
  'powercor',
  'jemena',
  'sapn',
  'westernpower',
  'horizon',
  'pager',
  'user',
  'actas',
  'dorsal',
  'ironsights',
];

const PROVIDER_TYPE_ORDER: Record<string, string[]> = {
  rfs: ['rfs'],
  nt_fire: ['nt_fire'],
  qfd: ['qld_fire', 'qld_warning'],
  vic: ['vic_emergency'],
  dfes: ['wa_incident', 'wa_warning'],
  sacfs: ['sa_cfs'],
  samfs: ['sa_mfs'],
  tasalert: ['tas_incident', 'tas_warning'],
  bom: ['bom_land', 'bom_marine'],
  livetraffic: [
    'traffic_incident',
    'traffic_roadwork',
    'traffic_flood',
    'traffic_fire',
    'traffic_majorevent',
    'traffic_alpine',
    'traffic_lga',
  ],
  endeavour: ['endeavour_current', 'endeavour_planned'],
  essential: ['essential_current', 'essential_future'],
};

const DEPRECATED_SOURCES = new Set<string>(['essential_energy_cancelled']);

export function canonicalAlertType(rawSource: string | null | undefined): string | null {
  if (!rawSource) return null;
  return RAW_SOURCE_TO_ALERT_TYPE[rawSource] ?? rawSource;
}

// ---------------------------------------------------------------------------
// Facet shape
// ---------------------------------------------------------------------------

export interface FacetEntry {
  value: string;
  count: number;
}

export interface TypeFacets {
  alert_type: string;
  name: string;
  count: number;
  categories: FacetEntry[];
  subcategories: FacetEntry[];
  statuses: FacetEntry[];
  severities: FacetEntry[];
  /** State/territory breakdown. Empty for sources with no placeable rows. */
  states: FacetEntry[];
}

export interface ProviderFacets {
  key: string;
  name: string;
  icon: string;
  color: string;
  count: number;
  types: TypeFacets[];
}

export interface FilterFacets {
  providers: ProviderFacets[];
  date_range: {
    oldest: string | null;
    newest: string | null;
    oldest_unix: number | null;
    newest_unix: number | null;
  };
}

// ---------------------------------------------------------------------------
// Facet computation
// ---------------------------------------------------------------------------

/** Per-(alert_type, dimension) value->count map. */
type DimMap = Record<string, Record<string, Record<string, number>>>;

function bumpCount(target: Record<string, number>, key: string): void {
  target[key] = (target[key] ?? 0) + 1;
}

function isPlainObject(v: unknown): v is Record<string, unknown> {
  return typeof v === 'object' && v !== null && !Array.isArray(v);
}

function readDim(record: Record<string, unknown>, field: string): string | null {
  const v = record[field];
  if (v === null || v === undefined) return null;
  if (typeof v === 'string') {
    const t = v.trim();
    return t === '' ? null : t;
  }
  if (typeof v === 'number' || typeof v === 'boolean') {
    return String(v);
  }
  return null;
}

/**
 * Walk a snapshot payload and count one record. Most LiveStore snapshots
 * are arrays of records (e.g. `endeavour_current` is an array of
 * outages), some are objects with feature collections or
 * `alerts`/`jams` lists. We handle both shapes — anything else
 * counts as a single "snapshot" record contributing 1 to the type total.
 */
function recordsFromSnapshot(data: unknown): Record<string, unknown>[] {
  if (Array.isArray(data)) {
    return data.filter(isPlainObject) as Record<string, unknown>[];
  }
  if (isPlainObject(data)) {
    // GeoJSON-ish: { features: [...] }
    if (Array.isArray(data['features'])) {
      return (data['features'] as unknown[]).filter(isPlainObject) as Record<
        string,
        unknown
      >[];
    }
    // { alerts: [...], jams: [...] } — flatten both.
    const merged: Record<string, unknown>[] = [];
    if (Array.isArray(data['alerts'])) {
      for (const a of data['alerts'] as unknown[]) {
        if (isPlainObject(a)) merged.push(a);
      }
    }
    if (Array.isArray(data['jams'])) {
      for (const j of data['jams'] as unknown[]) {
        if (isPlainObject(j)) merged.push(j);
      }
    }
    if (merged.length > 0) return merged;
    // Single object snapshot — count as one record.
    return [data];
  }
  return [];
}

/**
 * Pull the dimension fields out of an individual record. Records can
 * have these fields at top level (legacy normalised payloads) or
 * inside a nested `properties` blob (GeoJSON features); check both.
 */
function dimsFromRecord(rec: Record<string, unknown>): {
  category: string | null;
  subcategory: string | null;
  status: string | null;
  severity: string | null;
} {
  const props =
    isPlainObject(rec['properties']) ? (rec['properties'] as Record<string, unknown>) : null;
  const pick = (field: string): string | null => {
    return readDim(rec, field) ?? (props ? readDim(props, field) : null);
  };
  return {
    category: pick('category'),
    subcategory: pick('subcategory'),
    status: pick('status'),
    severity: pick('severity'),
  };
}

interface ComputedFacets {
  /** alert_type -> total record count */
  typeCounts: Record<string, number>;
  /** alert_type -> dim -> value -> count */
  perTypeDims: DimMap;
  /** Min/Max liveStore snapshot timestamp (epoch seconds). */
  oldestUnix: number | null;
  newestUnix: number | null;
}

/**
 * Every dimension a facet slot carries, in one list.
 *
 * The two merge loops below each spelled their own out and both stopped at
 * `severity`, so `state` was counted per table and then dropped on the way
 * out: every type came back with `states: []`, logs.html hid its State
 * dropdown, and the filter migration 082 added could not be used however well
 * archive_*_latest.state was filled. A dimension added here now reaches the
 * response without a second edit.
 */
const FACET_DIMENSIONS = ['category', 'subcategory', 'status', 'severity', 'state'] as const;

function dimSlotFor(
  perTypeDims: DimMap,
  alertType: string,
): Record<string, Record<string, number>> {
  return (perTypeDims[alertType] ??= Object.fromEntries(
    FACET_DIMENSIONS.map((d) => [d, {}]),
  ) as Record<string, Record<string, number>>);
}

/** Full sync LiveStore walk — counts every registered source's current
 *  snapshot. Used as a synchronous fallback (cold start, tests without
 *  DB). The async archive scan replaces these counts when it
 *  completes. */
function computeFacetsLive(): ComputedFacets {
  const typeCounts: Record<string, number> = {};
  const perTypeDims: DimMap = {};
  let oldestUnix: number | null = null;
  let newestUnix: number | null = null;

  for (const source of liveStore.keys()) {
    if (DEPRECATED_SOURCES.has(source)) continue;
    const snap = liveStore.get(source);
    if (!snap) continue;
    if (oldestUnix === null || snap.ts < oldestUnix) oldestUnix = snap.ts;
    if (newestUnix === null || snap.ts > newestUnix) newestUnix = snap.ts;

    const alertType = canonicalAlertType(source);
    if (!alertType) continue;
    if (!ALERT_TYPE_PROVIDER[alertType]) continue;

    const records = recordsFromSnapshot(snap.data);
    typeCounts[alertType] = (typeCounts[alertType] ?? 0) + records.length;

    const slot = dimSlotFor(perTypeDims, alertType);
    for (const rec of records) {
      const dims = dimsFromRecord(rec);
      if (dims.category) bumpCount(slot['category'] as Record<string, number>, dims.category);
      if (dims.subcategory) {
        // Pager numeric capcodes are noise — drop just like Python's filter
        // cache refresh does (line 12635-12636).
        if (!/^\d+$/.test(dims.subcategory)) {
          bumpCount(slot['subcategory'] as Record<string, number>, dims.subcategory);
        }
      }
      if (dims.status) bumpCount(slot['status'] as Record<string, number>, dims.status);
      if (dims.severity) bumpCount(slot['severity'] as Record<string, number>, dims.severity);
    }
  }

  return { typeCounts, perTypeDims, oldestUnix, newestUnix };
}


/**
 * Tables we GROUP BY for facet counts and the per-table lookback
 * window.
 *
 * Per-table windows: archive_traffic + archive_rfs see ~140k+
 * rows/24h; a 7d GROUP BY scan times out at 60s. archive_misc +
 * archive_power are smaller AND host the sparse sources (BOM in
 * particular can go days between warnings) so they get the wider
 * window so their dropdown categories stay populated.
 */
interface FacetTable {
  table: ArchiveTable;
  windowDays: number;
}
const ARCHIVE_FACET_TABLES: FacetTable[] = [
  { table: 'archive_misc', windowDays: 7 },
  { table: 'archive_power', windowDays: 7 },
  { table: 'archive_traffic', windowDays: 1 },
  { table: 'archive_rfs', windowDays: 1 },
];

// node-postgres returns int8/bigint columns as strings by default to
// avoid silent precision loss above 2^53. The MIN/MAX(...)::bigint
// projections below are unix epoch seconds — well within Number range —
// so we parse them on read instead of registering a global type parser
// (which would change behaviour for the whole process).
function bigintToNumber(v: unknown): number | null {
  if (typeof v === 'number') return Number.isFinite(v) ? v : null;
  if (typeof v === 'string') {
    const n = Number(v);
    return Number.isFinite(n) ? n : null;
  }
  return null;
}

interface ArchiveFacetRow {
  source: string;
  category: string | null;
  subcategory: string | null;
  status: string | null;
  severity: string | null;
  state: string | null;
  cnt: string;
  oldest: number | null;
  newest: number | null;
}

/** Default time window for /api/data/history/filters when the caller
 *  doesn't specify one. Matches DATA_RETENTION_DAYS so "no window param"
 *  means "everything currently stored" — the longest meaningful range
 *  because rows beyond retention are pruned anyway. */
const DEFAULT_RETENTION_DAYS = Math.max(
  1,
  Number.parseInt(process.env['DATA_RETENTION_DAYS'] ?? '31', 10) || 31,
);
const DEFAULT_WINDOW_HOURS = DEFAULT_RETENTION_DAYS * 24;

/**
 * The time window facets are counted over, read the way /history reads its
 * own window so the dropdown counts and the search totals are the same
 * numbers:
 *   - `since` / `until` are absolute bounds (epoch seconds), from
 *     since/date_from and until/date_to;
 *   - `hours` is a window ending now, used when `since` is not given;
 *   - nothing at all is "All": every incident stored, no lower bound.
 * "All" used to mean DATA_RETENTION_DAYS here while /history put no bound
 * on it, so every source's dropdown count came up short of its search
 * total by the incidents published before the cut-off.
 */
export interface FacetWindow {
  hours?: number | null;
  since?: number | null;
  until?: number | null;
}

/** Hours past which a window stops being meaningful (ten years); keeps
 *  absurd values out of the SQL and the cache key. */
const MAX_WINDOW_HOURS = 24 * 3650;

interface ResolvedWindow {
  hours: number | null;
  since: number | null;
  until: number | null;
}

function resolveWindow(w: number | FacetWindow | null | undefined): ResolvedWindow {
  const raw: FacetWindow = typeof w === 'number' ? { hours: w } : (w ?? {});
  const num = (v: number | null | undefined): number | null =>
    v != null && Number.isFinite(v) && v > 0 ? Math.floor(v) : null;
  const since = num(raw.since);
  const until = num(raw.until);
  const hoursRaw = num(raw.hours);
  // since wins over hours, as on /history.
  const hours =
    since === null && hoursRaw !== null ? Math.min(Math.max(1, hoursRaw), MAX_WINDOW_HOURS) : null;
  return { hours, since, until };
}

/** The lower bound of a window, in epoch seconds at the time of the query. */
function windowSince(w: ResolvedWindow, nowSecs: number): number | null {
  if (w.since !== null) return w.since;
  if (w.hours !== null) return nowSecs - w.hours * 3600;
  return null;
}

/** The window as whole hours back from now, for the day-bucketed fallbacks
 *  that cannot take exact bounds. "All" becomes the retention window. */
function windowAsHours(w: ResolvedWindow, nowSecs: number): number {
  const since = windowSince(w, nowSecs);
  if (since === null) return DEFAULT_WINDOW_HOURS;
  return Math.min(Math.max(1, Math.ceil((nowSecs - since) / 3600)), MAX_WINDOW_HOURS);
}

/**
 * GROUP BY scan over the small archive_* tables. Bounded to the last
 * 7d so quiet sources (BOM warnings can go days without firing,
 * Ausgrid maintenance is sparse) still surface category options in
 * the dropdown. 24h was too tight — BOM in particular regularly
 * showed `count: 0` with empty categories.
 *
 * Earlier revisions GROUPED BY status + severity (extracted from
 * `data->>` JSONB), which forced per-row JSONB parses for every row
 * in the window — on heavily-loaded archive_traffic that timed out at
 * 30s. Now we only GROUP BY the indexed columns (source, category,
 * subcategory) and skip status/severity facets in the dropdown. Worth
 * the trade: the dropdown's primary use is per-source + per-category
 * filtering; status/severity were nice-to-have.
 */
/**
 * Preferred read path: aggregate from the archive_*_latest sidecar
 * tables (migration 017). Each sidecar row is a unique incident, so
 * counts here match what /api/data/history?unique=1 returns to the
 * frontend list. Joining back to the parent picks up the latest
 * row's category/subcategory for the per-type dim breakdown.
 *
 * Replaces filter_facets_daily-based counting which summed every poll
 * snapshot — Ausgrid showed "1380" in the dropdown but the unique=1
 * list only had 3 rows because every outage was being polled ~460
 * times. Sidecar-driven counts can't drift like that.
 *
 * Returns null if the sidecar is empty (boot before backfill, or no
 * data in the window) so the caller can fall back to filter_facets_daily.
 */
async function archiveFacetsFromSidecar(window: ResolvedWindow): Promise<{
  typeCounts: Record<string, number>;
  perTypeDims: DimMap;
  oldestUnix: number | null;
  newestUnix: number | null;
} | null> {
  const pool = await getPool();
  if (!pool) return null;

  const tables: ArchiveTable[] = [
    'archive_misc',
    'archive_power',
    'archive_traffic',
    'archive_rfs',
  ];

  // Sidecar-only query — category + subcategory live on the sidecar
  // itself now (migration 021); status + severity live on it via
  // migration 022. No JOIN-to-parent needed for the dim breakdown.
  // Single SQL works at every window size.
  //
  // During the dims backfill window (first few minutes after deploy of
  // migration 021/022), some sidecar rows still have NULL category. They
  // contribute to typeCounts but their NULL category is skipped by the
  // truthy check below, so they don't appear as a phantom "uncategorised"
  // dim entry. Once backfill drains they show up correctly.
  //
  // GROUP BY includes status + severity so the dim breakdown can surface
  // them in the dropdown — RFS uses status (Out of control / Being
  // controlled / etc.) and BOM uses severity (severe / warning / watch /
  // advice). Both are bounded enums per source so the GROUP BY
  // cardinality is small (well under 100 distinct tuples per table).
  // The same expression /history's unique=1 path filters on.
  const tsExpr = `COALESCE(source_timestamp_unix, EXTRACT(EPOCH FROM last_seen_at)::bigint)`;
  const since = windowSince(window, Math.floor(Date.now() / 1000));
  const whereParts: string[] = [];
  const whereParams: string[] = [];
  if (since !== null) {
    whereParams.push(String(since));
    whereParts.push(`${tsExpr} >= $${whereParams.length}::bigint`);
  }
  if (window.until !== null) {
    whereParams.push(String(window.until));
    whereParts.push(`${tsExpr} <= $${whereParams.length}::bigint`);
  }
  const whereSql = whereParts.length ? `WHERE ${whereParts.join(' AND ')}` : '';
  const sqlFor = (table: ArchiveTable): string => `
    SELECT source,
           COALESCE(category, '')    AS category,
           COALESCE(subcategory, '') AS subcategory,
           COALESCE(status, '')      AS status,
           COALESCE(severity, '')    AS severity,
           COALESCE(state, '')       AS state,
           COUNT(*)::text AS cnt,
           MIN(COALESCE(source_timestamp_unix,
                        EXTRACT(EPOCH FROM last_seen_at)::bigint))::bigint AS oldest,
           MAX(COALESCE(source_timestamp_unix,
                        EXTRACT(EPOCH FROM last_seen_at)::bigint))::bigint AS newest
      FROM ${table}_latest
     ${whereSql}
     GROUP BY 1, 2, 3, 4, 5, 6
  `;

  // Run the 5 per-table queries in parallel. Each takes its own pool
  // connection; with the default pool size (10) all 5 fit. Cuts cold-
  // cache wall time from ~5× serial to max(individual). On a saturated
  // host (concurrent archive flushes + marinetraffic browser worker)
  // this drops 20s waits to ~5s.
  const perTable = await Promise.all(
    tables.map(async (table) => {
      const acc: {
        typeCounts: Record<string, number>;
        perTypeDims: DimMap;
        oldestUnix: number | null;
        newestUnix: number | null;
      } = { typeCounts: {}, perTypeDims: {}, oldestUnix: null, newestUnix: null };
      let client;
      try {
        client = await pool.connect();
      } catch (err) {
        log.warn({ err: (err as Error).message, table }, 'filterCache (sidecar): pool acquire failed');
        return acc;
      }
      try {
        await client.query('BEGIN');
        try {
          await client.query("SET LOCAL statement_timeout = '30s'");
          const result = await client.query<ArchiveFacetRow>(sqlFor(table), whereParams);
          await client.query('COMMIT');
          for (const row of result.rows) {
            const cnt = parseInt(row.cnt, 10);
            if (!Number.isFinite(cnt) || cnt <= 0) continue;
            if (DEPRECATED_SOURCES.has(row.source)) continue;
            const alertType = canonicalAlertType(row.source);
            if (!alertType || !ALERT_TYPE_PROVIDER[alertType]) continue;
            acc.typeCounts[alertType] = (acc.typeCounts[alertType] ?? 0) + cnt;
            const slot = dimSlotFor(acc.perTypeDims, alertType);
            if (row.category) {
              slot['category']![row.category] = (slot['category']![row.category] ?? 0) + cnt;
            }
            if (row.subcategory && !/^\d+$/.test(row.subcategory)) {
              slot['subcategory']![row.subcategory] =
                (slot['subcategory']![row.subcategory] ?? 0) + cnt;
            }
            if (row.status) {
              slot['status']![row.status] = (slot['status']![row.status] ?? 0) + cnt;
            }
            if (row.state) {
              slot['state']![row.state] = (slot['state']![row.state] ?? 0) + cnt;
            }
            if (row.severity) {
              slot['severity']![row.severity] = (slot['severity']![row.severity] ?? 0) + cnt;
            }
            const rowOldest = bigintToNumber(row.oldest);
            const rowNewest = bigintToNumber(row.newest);
            if (rowOldest !== null) {
              if (acc.oldestUnix === null || rowOldest < acc.oldestUnix) acc.oldestUnix = rowOldest;
            }
            if (rowNewest !== null) {
              if (acc.newestUnix === null || rowNewest > acc.newestUnix) acc.newestUnix = rowNewest;
            }
          }
        } catch (err) {
          try { await client.query('ROLLBACK'); } catch { /* ignore */ }
          log.warn({ err: (err as Error).message, table }, 'filterCache (sidecar): query failed');
        }
      } finally {
        client.release();
      }
      return acc;
    }),
  );

  // Merge per-table partials. typeCounts add; perTypeDims add; date range widens.
  const typeCounts: Record<string, number> = {};
  const perTypeDims: DimMap = {};
  let oldestUnix: number | null = null;
  let newestUnix: number | null = null;
  for (const t of perTable) {
    for (const [k, v] of Object.entries(t.typeCounts)) {
      typeCounts[k] = (typeCounts[k] ?? 0) + v;
    }
    for (const [alertType, dims] of Object.entries(t.perTypeDims)) {
      const slot = dimSlotFor(perTypeDims, alertType);
      for (const dimName of FACET_DIMENSIONS) {
        const src = dims[dimName] ?? {};
        const dst = slot[dimName]!;
        for (const [val, n] of Object.entries(src)) {
          dst[val] = (dst[val] ?? 0) + n;
        }
      }
    }
    if (t.oldestUnix !== null) {
      if (oldestUnix === null || t.oldestUnix < oldestUnix) oldestUnix = t.oldestUnix;
    }
    if (t.newestUnix !== null) {
      if (newestUnix === null || t.newestUnix > newestUnix) newestUnix = t.newestUnix;
    }
  }

  // If every table came up empty (sidecar not populated yet) hand back
  // null so the caller falls through to the legacy paths.
  if (Object.keys(typeCounts).length === 0) return null;
  return { typeCounts, perTypeDims, oldestUnix, newestUnix };
}

/**
 * Fast read path: aggregate filter_facets_daily over the 7-day window.
 * Replaces the per-table GROUP BY scans that timed out at 60s. Returns
 * null if the table is empty (i.e. backfill hasn't run yet) so the
 * caller can fall back to the legacy archiveFacetsLegacy() path.
 */
async function archiveFacetsFromDaily(windowHours: number): Promise<{
  typeCounts: Record<string, number>;
  perTypeDims: DimMap;
  oldestUnix: number | null;
  newestUnix: number | null;
} | null> {
  const pool = await getPool();
  if (!pool) return null;
  // Daily table is day-bucketed; convert hours to days (round up so a
  // 1h window still hits today's bucket). Note: filter_facets_daily has
  // 14d retention so windows > 336h undercount in this fallback path —
  // the sidecar path is preferred and doesn't have that limit.
  const windowDays = Math.max(1, Math.ceil(windowHours / 24));
  const sql = `
    SELECT source,
           category,
           subcategory,
           SUM(count)::bigint AS cnt,
           EXTRACT(EPOCH FROM MIN(day))::bigint AS oldest,
           EXTRACT(EPOCH FROM MAX(day) + INTERVAL '1 day')::bigint AS newest
      FROM filter_facets_daily
     WHERE day >= (NOW() - ($1 || ' days')::interval)::date
     GROUP BY 1, 2, 3
  `;
  let rows: ArchiveFacetRow[];
  try {
    const r = await pool.query<ArchiveFacetRow>(sql, [String(windowDays)]);
    rows = r.rows;
  } catch (err) {
    log.warn(
      { err: (err as Error).message },
      'filterCache: facets-daily query failed; falling back to legacy scan',
    );
    return null;
  }
  if (rows.length === 0) return null;

  const typeCounts: Record<string, number> = {};
  const perTypeDims: DimMap = {};
  let oldestUnix: number | null = null;
  let newestUnix: number | null = null;
  for (const row of rows) {
    const cnt = parseInt(row.cnt, 10);
    if (!Number.isFinite(cnt) || cnt <= 0) continue;
    if (DEPRECATED_SOURCES.has(row.source)) continue;
    const alertType = canonicalAlertType(row.source);
    if (!alertType || !ALERT_TYPE_PROVIDER[alertType]) continue;

    typeCounts[alertType] = (typeCounts[alertType] ?? 0) + cnt;
    const slot = dimSlotFor(perTypeDims, alertType);
    if (row.category && row.category !== '') {
      slot['category']![row.category] = (slot['category']![row.category] ?? 0) + cnt;
    }
    if (row.subcategory && row.subcategory !== '' && !/^\d+$/.test(row.subcategory)) {
      slot['subcategory']![row.subcategory] =
        (slot['subcategory']![row.subcategory] ?? 0) + cnt;
    }
    const rowOldest = bigintToNumber(row.oldest);
    const rowNewest = bigintToNumber(row.newest);
    if (rowOldest !== null) {
      if (oldestUnix === null || rowOldest < oldestUnix) oldestUnix = rowOldest;
    }
    if (rowNewest !== null) {
      if (newestUnix === null || rowNewest > newestUnix) newestUnix = rowNewest;
    }
  }
  return { typeCounts, perTypeDims, oldestUnix, newestUnix };
}

async function archiveFacets(window: ResolvedWindow): Promise<{
  typeCounts: Record<string, number>;
  perTypeDims: DimMap;
  oldestUnix: number | null;
  newestUnix: number | null;
}> {
  // Preferred path: counts from the archive_*_latest sidecars so the
  // dropdown numbers match the unique=1 list. See migration 017.
  const fromSidecar = await archiveFacetsFromSidecar(window);
  if (fromSidecar) return fromSidecar;

  // Fallback: filter_facets_daily-based counts. These over-count
  // because the rollup is per-poll, not per-incident — but better
  // than empty dropdowns while the sidecar's backfilling.
  const fast = await archiveFacetsFromDaily(windowAsHours(window, Math.floor(Date.now() / 1000)));
  if (fast) return fast;

  const typeCounts: Record<string, number> = {};
  const perTypeDims: DimMap = {};
  let oldestUnix: number | null = null;
  let newestUnix: number | null = null;

  const pool = await getPool();
  if (!pool) return { typeCounts, perTypeDims, oldestUnix, newestUnix };

  // Legacy fallback only runs if both the sidecar and the daily table
  // are unavailable — extremely rare. Uses the per-table windowDays
  // from ARCHIVE_FACET_TABLES rather than the user's windowHours to
  // avoid timing out on hour-grained scans of multi-million-row tables.
  for (const { table, windowDays } of ARCHIVE_FACET_TABLES) {
    const sql = `
      SELECT
        source,
        category,
        subcategory,
        COUNT(*)::text AS cnt,
        EXTRACT(EPOCH FROM MIN(fetched_at))::bigint AS oldest,
        EXTRACT(EPOCH FROM MAX(fetched_at))::bigint AS newest
      FROM ${table}
      WHERE fetched_at >= NOW() - ($1 || ' days')::interval
      GROUP BY 1, 2, 3
    `;
    let client;
    try {
      client = await pool.connect();
    } catch (err) {
      log.warn({ err: (err as Error).message, table }, 'filterCache: pool acquire failed');
      continue;
    }
    try {
      await client.query('BEGIN');
      try {
        // 60s — bumped from 30s after seeing the 24h GROUP BY exceed
        // 30s on heavily-loaded archive_traffic. The refresh runs every
        // 5 min; long-tail single failures are tolerable but timing out
        // every cycle is not.
        await client.query("SET LOCAL statement_timeout = '60s'");
        const result = await client.query<ArchiveFacetRow>(sql, [String(windowDays)]);
        await client.query('COMMIT');
        for (const row of result.rows) {
          const cnt = parseInt(row.cnt, 10);
          if (!Number.isFinite(cnt) || cnt <= 0) continue;
          if (DEPRECATED_SOURCES.has(row.source)) continue;
          const alertType = canonicalAlertType(row.source);
          if (!alertType || !ALERT_TYPE_PROVIDER[alertType]) continue;

          typeCounts[alertType] = (typeCounts[alertType] ?? 0) + cnt;
          const slot = dimSlotFor(perTypeDims, alertType);
          if (row.category) {
            slot['category']![row.category] = (slot['category']![row.category] ?? 0) + cnt;
          }
          if (row.subcategory && !/^\d+$/.test(row.subcategory)) {
            slot['subcategory']![row.subcategory] =
              (slot['subcategory']![row.subcategory] ?? 0) + cnt;
          }
          // status/severity facets dropped — see archiveFacets() docstring.
          const rowOldest = bigintToNumber(row.oldest);
          const rowNewest = bigintToNumber(row.newest);
          if (rowOldest !== null) {
            if (oldestUnix === null || rowOldest < oldestUnix) oldestUnix = rowOldest;
          }
          if (rowNewest !== null) {
            if (newestUnix === null || rowNewest > newestUnix) newestUnix = rowNewest;
          }
        }
      } catch (err) {
        try { await client.query('ROLLBACK'); } catch { /* ignore */ }
        log.warn({ err: (err as Error).message, table }, 'filterCache: query failed');
      }
    } finally {
      client.release();
    }
  }

  return { typeCounts, perTypeDims, oldestUnix, newestUnix };
}

/** Merge two ComputedFacets into one. Counts add; date range widens. */
function mergeFacets(a: ComputedFacets, b: ComputedFacets): ComputedFacets {
  const typeCounts: Record<string, number> = { ...a.typeCounts };
  for (const [k, v] of Object.entries(b.typeCounts)) {
    typeCounts[k] = (typeCounts[k] ?? 0) + v;
  }
  const perTypeDims: DimMap = {};
  for (const map of [a.perTypeDims, b.perTypeDims]) {
    for (const [alertType, dims] of Object.entries(map)) {
      const slot = dimSlotFor(perTypeDims, alertType);
      for (const dimName of FACET_DIMENSIONS) {
        const src = dims[dimName] ?? {};
        const dst = slot[dimName]!;
        for (const [val, n] of Object.entries(src)) {
          dst[val] = (dst[val] ?? 0) + n;
        }
      }
    }
  }
  const oldestUnix =
    a.oldestUnix === null
      ? b.oldestUnix
      : b.oldestUnix === null
        ? a.oldestUnix
        : Math.min(a.oldestUnix, b.oldestUnix);
  const newestUnix =
    a.newestUnix === null
      ? b.newestUnix
      : b.newestUnix === null
        ? a.newestUnix
        : Math.max(a.newestUnix, b.newestUnix);
  return { typeCounts, perTypeDims, oldestUnix, newestUnix };
}

/** Sync entry point. Same behaviour as the original implementation —
 *  walks LiveStore for every source. Tests rely on this. */
function computeFacets(): ComputedFacets {
  return computeFacetsLive();
}

/** Async entry point. With DB available, queries archive_*_latest
 *  sidecars for unique-incident counts
 *  in the requested window. Without DB, falls back to a LiveStore walk
 *  for cold-start / test-without-DB scenarios; windowHours is ignored
 *  in that fallback because LiveStore has no historical depth. */
async function computeFacetsAsync(window: ResolvedWindow): Promise<ComputedFacets> {
  const pool = await getPool();
  if (!pool) return computeFacetsLive();
  return archiveFacets(window);
}

// ---------------------------------------------------------------------------
// Response shaping (mirrors Python _build_filters_response)
// ---------------------------------------------------------------------------

function mergeCaseInsensitive(d: Record<string, number>): Record<string, number> {
  const totals: Record<string, number> = {};
  const variants: Record<string, Record<string, number>> = {};
  for (const [k, v] of Object.entries(d)) {
    const lk = k.toLowerCase();
    totals[lk] = (totals[lk] ?? 0) + v;
    const vmap = (variants[lk] ??= {});
    vmap[k] = (vmap[k] ?? 0) + v;
  }
  const out: Record<string, number> = {};
  for (const [lk, total] of Object.entries(totals)) {
    const vmap = variants[lk] ?? {};
    let bestKey = lk;
    let bestCount = -1;
    for (const [orig, count] of Object.entries(vmap)) {
      if (count > bestCount || (count === bestCount && orig < bestKey)) {
        bestKey = orig;
        bestCount = count;
      }
    }
    out[bestKey] = total;
  }
  return out;
}

// Sentinel values that the underlying source uses to mean "missing
// data" — they're not real filter targets and just clutter the
// dropdown. Compared case-insensitively after trimming. Kept narrow:
// "Other", "Not Applicable" etc. ARE real classification buckets users
// may want to filter by, so we don't strip them.
const PLACEHOLDER_VALUES = new Set<string>([
  '',
  'none',
  'null',
  'undefined',
  'n/a',
  'unknown',
  'unspecified',
]);

function isPlaceholderValue(v: string): boolean {
  return PLACEHOLDER_VALUES.has(v.trim().toLowerCase());
}

function toSortedFacetList(d: Record<string, number>, cap?: number): FacetEntry[] {
  const merged = mergeCaseInsensitive(d);
  const entries = Object.entries(merged)
    .filter(([value]) => !isPlaceholderValue(value))
    .map(([value, count]) => ({ value, count }));
  entries.sort((a, b) => {
    if (a.count !== b.count) return b.count - a.count;
    return a.value.localeCompare(b.value);
  });
  return cap ? entries.slice(0, cap) : entries;
}

/**
 * Drop a dim array that is a useless filter. A dim provides no filtering
 * value when it has exactly one entry and either:
 *   - the count covers ≥80% of the type total (effectively a constant
 *     for every row in the type — e.g. essential_future.subcategory is
 *     always "scheduled"), or
 *   - the single value's normalised form matches the alert_type
 *     basename or display name (e.g. traffic_incident.category is
 *     "Incident" — same name as the type).
 * Returns the input untouched otherwise.
 */
function normaliseLabel(s: string): string {
  return s.toLowerCase().replace(/[^a-z0-9]/g, '');
}
function dropTrivialDim(
  dim: FacetEntry[],
  typeTotal: number,
  alertType: string,
  typeName: string,
): FacetEntry[] {
  if (dim.length !== 1) return dim;
  const entry = dim[0];
  if (!entry) return dim;
  // Rule B1 — single value covers ~all rows. Threshold 80% accommodates
  // backfill gaps (NULL category rows that haven't healed yet).
  if (typeTotal > 0 && entry.count / typeTotal >= 0.8) return [];
  // Rule B2 — value duplicates the alert_type name. basename is what's
  // after the provider prefix (traffic_incident → incident); name is
  // the human label ("Incidents"). Normalise both sides so "Major
  // Event" matches alert_type "traffic_majorevent".
  const norm = normaliseLabel(entry.value);
  const basename = alertType.includes('_')
    ? alertType.split('_').slice(1).join('')
    : alertType;
  if (norm === normaliseLabel(basename)) return [];
  if (norm === normaliseLabel(typeName)) return [];
  // Stem match: drop trailing s/es/ing so "Incident" matches "Incidents".
  const stem = (s: string): string => s.replace(/(ies|es|s|ing)$/, '');
  if (stem(norm) === stem(normaliseLabel(typeName))) return [];
  return dim;
}

/**
 * Drop a subcategory list that is just the status list wearing a
 * different label.
 *
 * ACT Ambulance writes its status into `subcategory` as well as `status`
 * (sources/actAmbulance.ts), so the logs page drew the same three values
 * twice — once under "Category / Subtype" and once under "Status" —
 * where picking either did the same thing. Status is the accurate name
 * for what those values are, so that is the one that survives.
 *
 * Compared as a set of values, not counts: the two columns are populated
 * by separate paths and a row that is missing one of them would
 * otherwise defeat the check. Sources whose two columns genuinely differ
 * (RFS alert level vs control state, LiveTraffic incident type vs
 * status, Endeavour planned/unplanned vs crew state) are untouched.
 */
function dropSubcategoriesMirroringStatus(
  subcategories: FacetEntry[],
  statuses: FacetEntry[],
): FacetEntry[] {
  if (!subcategories.length || subcategories.length !== statuses.length) {
    return subcategories;
  }
  const statusValues = new Set(statuses.map((e) => e.value));
  return subcategories.every((e) => statusValues.has(e.value)) ? [] : subcategories;
}

function resolveFilterTarget(
  sourceFilter: string | null | undefined,
): { alertType: string; provider: string } | null {
  if (!sourceFilter) return null;
  const s = sourceFilter.trim();
  if (!s) return null;
  const direct = ALERT_TYPE_PROVIDER[s];
  if (direct) return { alertType: s, provider: direct[0] };
  const canonical = RAW_SOURCE_TO_ALERT_TYPE[s];
  if (canonical && ALERT_TYPE_PROVIDER[canonical]) {
    return { alertType: canonical, provider: ALERT_TYPE_PROVIDER[canonical][0] };
  }
  return null;
}

function buildResponse(
  computed: ComputedFacets,
  sourceFilter: string | null | undefined,
): FilterFacets {
  const { typeCounts, perTypeDims, oldestUnix, newestUnix } = computed;

  // Group alert_types by provider.
  const byProvider: Record<string, string[]> = {};
  for (const [alertType, [provider]] of Object.entries(ALERT_TYPE_PROVIDER)) {
    (byProvider[provider] ??= []).push(alertType);
  }

  const providersMap: Record<string, TypeFacets[]> = {};
  for (const provider of PROVIDER_ORDER) {
    const types = byProvider[provider] ?? [];
    const explicit = PROVIDER_TYPE_ORDER[provider] ?? [];
    const ordered: string[] = [];
    for (const t of explicit) {
      if (types.includes(t)) ordered.push(t);
    }
    for (const t of [...types].sort()) {
      if (!ordered.includes(t)) ordered.push(t);
    }

    const typesOut: TypeFacets[] = [];
    for (const alertType of ordered) {
      const provType = ALERT_TYPE_PROVIDER[alertType];
      if (!provType) continue;
      const cnt = typeCounts[alertType] ?? 0;
      const dims = perTypeDims[alertType] ?? {};
      const typeName = provType[1];
      const rawCategories = toSortedFacetList(dims['category'] ?? {});
      const rawSubcategories = toSortedFacetList(dims['subcategory'] ?? {}, 100);
      const rawStatuses = toSortedFacetList(dims['status'] ?? {});
      const rawSeverities = toSortedFacetList(dims['severity'] ?? {});
      const rawStates = toSortedFacetList(dims['state'] ?? {});
      const statuses = dropTrivialDim(rawStatuses, cnt, alertType, typeName);
      typesOut.push({
        alert_type: alertType,
        name: typeName,
        count: cnt,
        categories: dropTrivialDim(rawCategories, cnt, alertType, typeName),
        subcategories: dropSubcategoriesMirroringStatus(
          dropTrivialDim(rawSubcategories, cnt, alertType, typeName),
          statuses,
        ),
        statuses,
        severities: dropTrivialDim(rawSeverities, cnt, alertType, typeName),
        // NOT passed through dropTrivialDim: a source that is 100% one
        // state is the common case (most feeds are NSW-only), and that
        // is exactly the fact the state filter needs to know.
        states: rawStates,
      });
    }
    providersMap[provider] = typesOut;
  }

  const target = resolveFilterTarget(sourceFilter);
  let providersOut: ProviderFacets[];
  if (sourceFilter) {
    if (!target) {
      providersOut = [];
    } else {
      const types = (providersMap[target.provider] ?? []).filter(
        (t) => t.alert_type === target.alertType,
      );
      if (types.length === 0) {
        providersOut = [];
      } else {
        const disp = PROVIDER_DISPLAY[target.provider];
        if (!disp) {
          providersOut = [];
        } else {
          providersOut = [
            {
              key: target.provider,
              name: disp.name,
              icon: disp.icon,
              color: disp.color,
              count: types.reduce((sum, t) => sum + t.count, 0),
              types,
            },
          ];
        }
      }
    }
  } else {
    providersOut = [];
    for (const provider of PROVIDER_ORDER) {
      const disp = PROVIDER_DISPLAY[provider];
      if (!disp) continue;
      const types = providersMap[provider] ?? [];
      providersOut.push({
        key: provider,
        name: disp.name,
        icon: disp.icon,
        color: disp.color,
        count: types.reduce((sum, t) => sum + t.count, 0),
        types,
      });
    }
  }

  // Naive Sydney to match python's filters_applied date_range.
  return {
    providers: providersOut,
    date_range: {
      oldest: sydneyIsoFromUnix(oldestUnix),
      newest: sydneyIsoFromUnix(newestUnix),
      oldest_unix: oldestUnix,
      newest_unix: newestUnix,
    },
  };
}

// ---------------------------------------------------------------------------
// Cache + scheduler
// ---------------------------------------------------------------------------

interface CacheEntry {
  facets: FilterFacets;
  ts: number;
}
// Keyed by `${windowHours}:${sourceFilter || '*'}`. 60s TTL absorbs the
// hot-path repeat hits (page refresh, multi-pane dashboard) while
// keeping the per-window staleness window short. Capacity-bounded so a
// pathological caller can't blow out RAM with thousands of weird
// window/source permutations.
const FACETS_TTL_MS = 60_000;
const FACETS_CACHE_MAX = 64;
const facetsCache = new Map<string, CacheEntry>();

let lastRefreshAt: number = 0;
let timer: NodeJS.Timeout | null = null;
let refreshing = false;

// 5 min: keeps the default (no-source; 24h and "All") entries warm so
// the most common request is always pre-computed. Other window/source
// combinations are lazy-loaded with the 60s TTL.
const DEFAULT_REFRESH_MS = 5 * 60_000;

function cacheKey(sourceFilter: string | null | undefined, w: ResolvedWindow): string {
  return `h${w.hours ?? ''}|s${w.since ?? ''}|u${w.until ?? ''}:${sourceFilter || '*'}`;
}

function evictOldestIfFull(): void {
  while (facetsCache.size > FACETS_CACHE_MAX) {
    const oldest = facetsCache.keys().next().value;
    if (oldest === undefined) break;
    facetsCache.delete(oldest);
  }
}

/**
 * Build and return the filter facets response for the given source +
 * window. Async — the sidecar query takes ~100ms cold, sub-ms warm
 * via the 60s TTL cache. A number is a window of that many hours; no
 * window at all is "All", every incident stored, which is what /history
 * returns for "All" too.
 */
export async function getFilterFacets(
  sourceFilter?: string | null,
  window?: number | FacetWindow | null,
): Promise<FilterFacets> {
  const resolved = resolveWindow(window);
  const key = cacheKey(sourceFilter, resolved);
  const hit = facetsCache.get(key);
  const nowMs = Date.now();
  if (hit && nowMs - hit.ts < FACETS_TTL_MS) {
    return hit.facets;
  }
  let computed: ComputedFacets;
  try {
    computed = await computeFacetsAsync(resolved);
  } catch (err) {
    log.error({ err: (err as Error).message }, 'filterCache: compute failed, falling back to LiveStore');
    computed = computeFacetsLive();
  }
  const facets = buildResponse(computed, sourceFilter ?? null);
  facetsCache.set(key, { facets, ts: nowMs });
  evictOldestIfFull();
  lastRefreshAt = Math.floor(nowMs / 1000);
  return facets;
}

/** Synchronous variant used by tests + cold-start fast path. Reads
 *  only LiveStore (no DB) — windowHours is ignored. */
export function getFilterFacetsLive(sourceFilter?: string | null): FilterFacets {
  return buildResponse(computeFacetsLive(), sourceFilter ?? null);
}

/**
 * Pre-warm the default cache entries (no source; 24h and "All"). Kept
 * as a function so the scheduler + tests have a single trigger; lazy
 * loading via getFilterFacets is the production path.
 */
export async function refreshFilterCache(): Promise<void> {
  if (refreshing) return;
  refreshing = true;
  try {
    // The two windows /logs asks for most: its default (24h) and "All".
    for (const w of [24, null] as const) {
      facetsCache.delete(cacheKey(null, resolveWindow(w)));
      await getFilterFacets(null, w);
    }
  } catch (err) {
    log.error({ err: (err as Error).message }, 'filterCache: refresh failed');
  } finally {
    refreshing = false;
  }
}

/** Wall-clock of the last successful cache write (epoch seconds). */
export function filterCacheLastRefreshAt(): number {
  return lastRefreshAt;
}

/**
 * Start the periodic warmup timer. Idempotent — second call is a no-op.
 * Pre-warms the default entry; everything else is lazy.
 */
export function startFilterCacheRefresh(intervalMs: number = DEFAULT_REFRESH_MS): void {
  if (timer) return;
  void refreshFilterCache();
  timer = setInterval(() => void refreshFilterCache(), intervalMs);
  timer.unref?.();
}

export function stopFilterCacheRefresh(): void {
  if (timer) {
    clearInterval(timer);
    timer = null;
  }
}

/** Test-only: drop the cached snapshots so the next read recomputes. */
export function _resetFilterCacheForTests(): void {
  facetsCache.clear();
  lastRefreshAt = 0;
  refreshing = false;
  if (timer) {
    clearInterval(timer);
    timer = null;
  }
}
