/**
 * Pure-logic tests for the /api/data/history query builder. We assert
 * against the generated SQL string + params array — no real DB
 * involved. Each test pins a specific behaviour the route depends on:
 * source family routing, DISTINCT ON for unique=1, cursor seek, geo
 * bounding box, JSONB predicate generation.
 */
import { describe, it, expect } from 'vitest';
import {
  ALL_ARCHIVE_TABLES,
  buildPlan,
  buildSqlForTable,
  DEPRECATED_SOURCES,
  mergeAndPaginate,
  sourceFamilies,
  type ArchiveQueryRow,
  type DataHistoryParams,
} from '../../../src/services/dataHistoryQuery.js';
import { OUTAGE_SOURCES } from '../../../src/sources/outages/common.js';

function defaultParams(overrides: Partial<DataHistoryParams> = {}): DataHistoryParams {
  return {
    sources: null,
    sourceId: null,
    category: null,
    subcategory: null,
    status: null,
    severity: null,
    state: null,
    since: null,
    until: null,
    sinceSource: null,
    untilSource: null,
    search: null,
    title: null,
    location: null,
    lat: null,
    lng: null,
    radiusKm: 10,
    unique: false,
    activeOnly: false,
    order: 'DESC',
    limit: 100,
    offset: 0,
    cursor: null,
    includeData: false,
    ...overrides,
  };
}

describe('sourceFamilies', () => {
  it('returns all 5 tables when no source filter is set', () => {
    expect(sourceFamilies(null)).toEqual(ALL_ARCHIVE_TABLES);
    expect(sourceFamilies([])).toEqual(ALL_ARCHIVE_TABLES);
  });

  it('routes a single traffic source to archive_traffic only', () => {
    expect(sourceFamilies(['traffic_incident'])).toEqual(['archive_traffic']);
  });

  it('routes multiple traffic sources to archive_traffic only', () => {
    expect(sourceFamilies(['traffic_incident', 'traffic_flood'])).toEqual(['archive_traffic']);
  });

  it('routes mixed families to the union of their tables', () => {
    expect(sourceFamilies(['rfs', 'bom_warning'])).toEqual(['archive_rfs', 'archive_misc']);
  });

  it('routes power sources to archive_power', () => {
    expect(sourceFamilies(['endeavour_current', 'ausgrid'])).toEqual(['archive_power']);
  });

  it("routes every distributor's archived source to archive_power, not the misc fallback", () => {
    // An unlisted source falls through to archive_misc, where a distributor
    // asked for on its own would find nothing.
    for (const s of OUTAGE_SOURCES) expect(sourceFamilies([s]), s).toEqual(['archive_power']);
    expect(sourceFamilies(['ausnet', 'westernpower', 'ausgrid'])).toEqual(['archive_power']);
  });

  it('routes every fire agency to archive_rfs, not just NSW', () => {
    // These are archived into archive_rfs (each source sets family:'rfs')
    // but only `rfs` was mapped, so on their own they searched
    // archive_misc and returned nothing. The logs page hid it by always
    // asking for them together with `rfs`.
    for (const s of [
      'nt_fire',
      'qld_fire',
      'qld_warning',
      'vic_emergency',
      'wa_incident',
      'wa_warning',
      'sa_cfs',
      'sa_mfs',
      'tas_incident',
      'tas_warning',
    ]) {
      expect(sourceFamilies([s])).toEqual(['archive_rfs']);
    }
    expect(sourceFamilies(['nt_fire', 'qld_warning'])).toEqual(['archive_rfs']);
    expect(sourceFamilies(['wa_incident', 'wa_warning'])).toEqual(['archive_rfs']);
    expect(sourceFamilies(['sa_cfs', 'sa_mfs'])).toEqual(['archive_rfs']);
  });

  it('falls back unknown sources to archive_misc', () => {
    expect(sourceFamilies(['nonsense_source'])).toEqual(['archive_misc']);
  });

  it('returns tables in stable archive_traffic->misc order', () => {
    const fams = sourceFamilies(['pager', 'traffic_incident', 'rfs']);
    expect(fams).toEqual(['archive_traffic', 'archive_rfs', 'archive_misc']);
  });
});

describe('buildSqlForTable — basics', () => {
  it('produces SELECT FROM <table> with only the implicit deprecated-source filter', () => {
    const q = buildSqlForTable('archive_traffic', defaultParams());
    expect(q.sql).toContain('FROM archive_traffic');
    // Only the implicit deprecated-source NOT IN filter is present.
    expect(q.sql).toContain('source NOT IN');
    expect(q.sql).toMatch(/ORDER BY fetched_at DESC, id DESC/);
    // Params: deprecated source name + LIMIT placeholder. fetchSize is
    // offset+limit (0+100) PLUS one sentinel row used to detect a further
    // page, so the LIMIT is 101.
    expect(q.params[q.params.length - 1]).toBe(101);
  });

  it('honours include_data flag', () => {
    const q1 = buildSqlForTable('archive_traffic', defaultParams({ includeData: false }));
    expect(q1.sql).toContain("'{}'::jsonb AS data");
    const q2 = buildSqlForTable('archive_traffic', defaultParams({ includeData: true }));
    expect(q2.sql).not.toContain("'{}'::jsonb AS data");
    // the state probe now sits between subcategory and data
    expect(q2.sql).toMatch(/AS state,\s+data\s/);
  });

  it('emits NOT IN clause for deprecated sources by default', () => {
    const q = buildSqlForTable('archive_power', defaultParams());
    expect(q.sql).toContain('source NOT IN');
    expect(q.params).toContain('essential_energy_cancelled');
  });

  it('omits NOT IN when caller explicitly asks for a deprecated source', () => {
    const dep = Array.from(DEPRECATED_SOURCES)[0];
    if (!dep) throw new Error('expected at least one deprecated source');
    const q = buildSqlForTable(
      'archive_power',
      defaultParams({ sources: [dep] }),
    );
    expect(q.sql).not.toContain('source NOT IN');
  });

  it('fans an `IN (...)` for a multi-value source filter', () => {
    const q = buildSqlForTable(
      'archive_traffic',
      defaultParams({ sources: ['traffic_incident', 'traffic_flood'] }),
    );
    expect(q.sql).toMatch(/source IN \(\$1,\$2\)/);
    expect(q.params.slice(0, 2)).toEqual(['traffic_incident', 'traffic_flood']);
  });

  it('uses `=` for a single-value source filter', () => {
    const q = buildSqlForTable(
      'archive_rfs',
      defaultParams({ sources: ['rfs'] }),
    );
    expect(q.sql).toMatch(/source = \$1/);
  });
});

describe('buildSqlForTable — JSONB filters', () => {
  it('routes status through data->>status (no top-level column)', () => {
    const q = buildSqlForTable(
      'archive_misc',
      defaultParams({ status: ['Advice', 'Watch'] }),
    );
    expect(q.sql).toContain("(data->>'status') IN");
  });

  it('routes severity through data->>severity', () => {
    const q = buildSqlForTable(
      'archive_traffic',
      defaultParams({ severity: ['Major'] }),
    );
    expect(q.sql).toContain("(data->>'severity') = ");
  });

  it('reaches state through the sidecar, since the parent has no such column', () => {
    // state is derived at write time and stored on _latest only, so a
    // history query has to probe the sidecar by its primary key.
    const q = buildSqlForTable(
      'archive_traffic',
      defaultParams({ state: ['NSW'] }),
    );
    expect(q.sql).toContain('EXISTS (SELECT 1 FROM archive_traffic_latest sl');
    expect(q.sql).toContain('sl.source_id = archive_traffic.source_id');
    expect(q.sql).toContain('sl.state IN');
    expect(q.params).toContain('NSW');
  });

  it('accepts several states at once', () => {
    const q = buildSqlForTable(
      'archive_traffic',
      defaultParams({ state: ['NSW', 'QLD', 'VIC'] }),
    );
    expect(q.params).toEqual(expect.arrayContaining(['NSW', 'QLD', 'VIC']));
  });

  it('adds no state FILTER when none is asked for', () => {
    // The SELECT always carries the state so the UI can show it; what
    // must be absent is the EXISTS predicate that narrows the rows.
    const q = buildSqlForTable('archive_traffic', defaultParams({}));
    expect(q.sql).not.toContain('sl.state IN');
    expect(q.sql).toContain('AS state');
  });

  it('search uses ILIKE on title and location_text JSONB fields', () => {
    const q = buildSqlForTable(
      'archive_traffic',
      defaultParams({ search: 'hwy' }),
    );
    expect(q.sql).toMatch(/data->>'title'\) ILIKE/);
    expect(q.sql).toMatch(/data->>'location_text'\) ILIKE/);
    expect(q.params).toContain('%hwy%');
  });

  it('search also matches subcategory, so a pager capcode is findable', () => {
    const q = buildSqlForTable(
      'archive_misc',
      defaultParams({ search: '1410016' }),
    );
    expect(q.sql).toMatch(/subcategory ILIKE/);
    expect(q.params).toContain('%1410016%');
  });

  it('search treats % and _ as the characters typed, not wildcards', () => {
    const q = buildSqlForTable(
      'archive_misc',
      defaultParams({ search: '100%_a\\b' }),
    );
    expect(q.params).toContain('%100\\%\\_a\\\\b%');
  });

});

describe('buildSqlForTable — time, geo, cursor', () => {
  it('translates `since` into fetched_at >= to_timestamp($n)', () => {
    const q = buildSqlForTable(
      'archive_traffic',
      defaultParams({ since: 1_700_000_000 }),
    );
    expect(q.sql).toContain('fetched_at >= to_timestamp(');
    expect(q.params).toContain(1_700_000_000);
  });

  it('translates `until` into fetched_at <= to_timestamp($n)', () => {
    const q = buildSqlForTable(
      'archive_traffic',
      defaultParams({ until: 1_700_000_999 }),
    );
    expect(q.sql).toContain('fetched_at <= to_timestamp(');
    expect(q.params).toContain(1_700_000_999);
  });

  it('emits a bounding-box clause for lat/lng/radius', () => {
    const q = buildSqlForTable(
      'archive_traffic',
      defaultParams({ lat: -33.86, lng: 151.21, radiusKm: 5 }),
    );
    expect(q.sql).toContain('lat BETWEEN');
    expect(q.sql).toContain('lng BETWEEN');
    // Four geo params appended at the tail: latLow, latHigh, lonLow, lonHigh.
    // Plus the LIMIT placeholder.
    expect(q.params.length).toBeGreaterThanOrEqual(5);
  });

  it('cursor seek emits the (fetched_at < t OR (fetched_at = t AND id < id)) shape', () => {
    const q = buildSqlForTable(
      'archive_traffic',
      defaultParams({ cursor: { fetchedAt: 1_700_000_000, rowId: 99 } }),
    );
    expect(q.sql).toMatch(
      /\(fetched_at < to_timestamp\(\$\d+\) OR \(fetched_at = to_timestamp\(\$\d+\) AND id < \$\d+\)\)/,
    );
    expect(q.params).toContain(1_700_000_000);
    expect(q.params).toContain(99);
  });

  it('cursor seek flips comparator for ASC order', () => {
    const q = buildSqlForTable(
      'archive_traffic',
      defaultParams({
        cursor: { fetchedAt: 1_700_000_000, rowId: 99 },
        order: 'ASC',
      }),
    );
    expect(q.sql).toMatch(/fetched_at > to_timestamp/);
  });

  it('a table-less (single-family) cursor keeps the equal-rank row-value seek', () => {
    const q = buildSqlForTable(
      'archive_traffic',
      defaultParams({ cursor: { fetchedAt: 1_700_000_000, rowId: 99 } }),
    );
    expect(q.sql).toMatch(
      /\(fetched_at < to_timestamp\(\$\d+\) OR \(fetched_at = to_timestamp\(\$\d+\) AND id < \$\d+\)\)/,
    );
  });
});

describe('buildSqlForTable — multi-family rank-aware cursor seek (DESC)', () => {
  // Global DESC order is (fetched_at DESC, table_rank DESC, id DESC).
  // ALL_ARCHIVE_TABLES rank: traffic=0, rfs=1, power=2, misc=3.
  // With the cursor's boundary row in archive_rfs (rank 2), at a tied
  // second the lower-rank tables (traffic) sort AFTER the cursor and
  // must include that second; the higher-rank tables (power/misc) already
  // emitted it and must exclude it.
  const cursor = { fetchedAt: 1_700_000_000, rowId: 99, table: 'archive_rfs' };

  it('same table as the cursor → row-value (fetched_at, id) seek', () => {
    const q = buildSqlForTable('archive_rfs', defaultParams({ cursor }));
    expect(q.sql).toMatch(
      /\(fetched_at < to_timestamp\(\$\d+\) OR \(fetched_at = to_timestamp\(\$\d+\) AND id < \$\d+\)\)/,
    );
    expect(q.params).toContain(99); // tiebreaker id present
  });

  it('lower-rank table (sorts after cursor) → inclusive fetched_at <= seek, no id', () => {
    const q = buildSqlForTable('archive_traffic', defaultParams({ cursor }));
    expect(q.sql).toMatch(/fetched_at <= to_timestamp\(\$\d+\)/);
    expect(q.sql).not.toMatch(/AND id </); // no cross-table id comparison
    expect(q.params).not.toContain(99); // boundary id never applied here
  });

  it('higher-rank table (already emitted at tie) → strict fetched_at < seek, no id', () => {
    const q = buildSqlForTable('archive_power', defaultParams({ cursor }));
    expect(q.sql).toMatch(/fetched_at < to_timestamp\(\$\d+\)/);
    expect(q.sql).not.toMatch(/fetched_at <= to_timestamp/);
    expect(q.sql).not.toMatch(/AND id </);
    expect(q.params).not.toContain(99);
  });

  it('ASC flips which side is inclusive (lower rank now sorts before)', () => {
    const q = buildSqlForTable(
      'archive_traffic',
      defaultParams({ cursor, order: 'ASC' }),
    );
    // ASC global order = (fetched_at ASC, rank ASC, id ASC); traffic(0) <
    // rfs(1) so traffic sorts BEFORE the cursor at a tie → strict seek.
    expect(q.sql).toMatch(/fetched_at > to_timestamp\(\$\d+\)/);
    expect(q.sql).not.toMatch(/fetched_at >= to_timestamp/);
  });

  it('an unknown cursor table falls back to the equal-rank seek (graceful)', () => {
    const q = buildSqlForTable(
      'archive_traffic',
      defaultParams({
        cursor: { fetchedAt: 1_700_000_000, rowId: 99, table: 'archive_bogus' },
      }),
    );
    expect(q.sql).toMatch(
      /\(fetched_at < to_timestamp\(\$\d+\) OR \(fetched_at = to_timestamp\(\$\d+\) AND id < \$\d+\)\)/,
    );
  });
});

describe('buildSqlForTable — unique=1', () => {
  it('uses the sidecar + LATERAL JOIN pattern when unique=1 (migration 017)', () => {
    // unique=1 reads from archive_*_latest (the sidecar with one row
    // per incident) via a `top_keys` CTE, then CROSS JOIN LATERAL to
    // the parent for the full record. The previous DISTINCT ON
    // bounded-scan approach was replaced because it timed out at 30s
    // under ingest load.
    const q = buildSqlForTable(
      'archive_traffic',
      defaultParams({ unique: true, sources: ['traffic_incident'] }),
    );
    expect(q.sql).toContain('archive_traffic_latest');
    expect(q.sql).toContain('top_keys');
    expect(q.sql).toContain('CROSS JOIN LATERAL');
  });

  it('non-unique queries do not DRIVE off the sidecar', () => {
    // History rows come from the parent table: the sidecar must not
    // appear as a FROM/JOIN that could reshape the result set. The one
    // permitted reference is the scalar state lookup, which is a
    // primary-key probe per returned row and adds no rows.
    const q = buildSqlForTable('archive_traffic', defaultParams());
    expect(q.sql).not.toContain('JOIN archive_traffic_latest');
    // the only permitted mention is the scalar probe in the SELECT list
    expect(q.sql).toMatch(/\(SELECT sl\.state FROM archive_traffic_latest sl/);
    const mentions = q.sql.match(/archive_traffic_latest/g) ?? [];
    expect(mentions).toHaveLength(1);
  });

  it('matches category and subcategory ignoring case, as the filter counts do', () => {
    // /history/filters folds "Hazard" and "HAZARD" into one entry; an exact
    // match here found 162 of the 238 incidents the dropdown showed.
    const q = buildSqlForTable(
      'archive_traffic',
      defaultParams({ unique: true, sources: ['traffic_incident'], subcategory: ['Hazard'] }),
    );
    expect(q.sql).toMatch(/lower\(subcategory\) = \$\d+/);
    expect(q.params).toContain('hazard');
  });

  it('cursor bounds top_keys AND seeks on effective_ts (not fetched_at)', () => {
    // Regression: the old seek compared a.fetched_at while the query
    // ordered by effective_ts, skipping/repeating rows for sources with
    // their own timestamps — and top_keys ignored the cursor entirely,
    // so pagination dead-ended once the cursor passed cteLimit rows.
    const q = buildSqlForTable(
      'archive_traffic',
      defaultParams({
        unique: true,
        sources: ['traffic_incident'],
        cursor: { fetchedAt: 1_700_000_000, rowId: 42 },
      }),
    );
    // Inclusive pre-filter inside the CTE (before ORDER BY ... LIMIT).
    const cteBody = q.sql.slice(0, q.sql.indexOf('CROSS JOIN LATERAL'));
    expect(cteBody).toContain(
      "COALESCE(source_timestamp_unix, EXTRACT(EPOCH FROM latest_fetched_at)::bigint) <=",
    );
    // Post-JOIN seek on the ordering key, numeric (no to_timestamp).
    expect(q.sql).toContain('k.effective_ts <');
    expect(q.sql).not.toContain('a.fetched_at < to_timestamp');
    // Cursor ts appears for CTE bound + 2 seek slots, rowId once.
    expect(q.params.filter((v) => v === 1_700_000_000)).toHaveLength(3);
    expect(q.params).toContain(42);
  });

  it('ASC cursor flips both the CTE bound and the seek direction', () => {
    const q = buildSqlForTable(
      'archive_traffic',
      defaultParams({
        unique: true,
        sources: ['traffic_incident'],
        order: 'ASC',
        cursor: { fetchedAt: 1_700_000_000, rowId: 42 },
      }),
    );
    expect(q.sql).toContain(
      "COALESCE(source_timestamp_unix, EXTRACT(EPOCH FROM latest_fetched_at)::bigint) >=",
    );
    expect(q.sql).toContain('k.effective_ts >');
  });
});

describe('buildPlan', () => {
  it('produces 1 query for a single-family request', () => {
    const plan = buildPlan(defaultParams({ sources: ['traffic_incident'] }));
    expect(plan.queries).toHaveLength(1);
    expect(plan.queries[0]?.table).toBe('archive_traffic');
  });

  it('produces 4 queries when no source filter is set', () => {
    const plan = buildPlan(defaultParams());
    expect(plan.queries).toHaveLength(4);
  });

  it('produces 2 queries for a 2-family request', () => {
    const plan = buildPlan(defaultParams({ sources: ['traffic_incident', 'rfs'] }));
    expect(plan.queries).toHaveLength(2);
    expect(plan.queries.map((q) => q.table)).toEqual(['archive_traffic', 'archive_rfs']);
  });

  it('zeroes effectiveOffset when a cursor is set', () => {
    const plan = buildPlan(
      defaultParams({
        offset: 500,
        cursor: { fetchedAt: 1_700_000_000, rowId: 1 },
      }),
    );
    expect(plan.effectiveOffset).toBe(0);
  });

  it('preserves offset when no cursor is set', () => {
    const plan = buildPlan(defaultParams({ offset: 500 }));
    expect(plan.effectiveOffset).toBe(500);
  });
});

describe('mergeAndPaginate', () => {
  function row(id: number, ts: number): ArchiveQueryRow {
    return {
      id,
      source: 'x',
      source_id: String(id),
      fetched_at_epoch: ts,
      fetched_at: new Date(ts * 1000),
      lat: null,
      lng: null,
      category: null,
      subcategory: null,
      data: {},
    };
  }

  it('sorts merged rows DESC by (fetched_at, id)', () => {
    const rows = [row(1, 1000), row(2, 1000), row(3, 999)];
    const plan = buildPlan(defaultParams({ limit: 10 }));
    const out = mergeAndPaginate(rows, plan);
    expect(out.map((r) => r.id)).toEqual([2, 1, 3]);
  });

  it('breaks fetched_at ties by table rank before id (DESC: higher rank first)', () => {
    // Same second, but a low id in a high-rank family must still sort
    // ahead of a high id in a low-rank family — rank dominates id.
    const a: ArchiveQueryRow = { ...row(5, 1000), _family: 'archive_traffic' }; // rank 0
    const b: ArchiveQueryRow = { ...row(1, 1000), _family: 'archive_misc' }; // rank 4
    const plan = buildPlan(defaultParams({ limit: 10 }));
    const out = mergeAndPaginate([a, b], plan);
    // DESC → rank 4 (misc, id 1) before rank 0 (traffic, id 5).
    expect(out.map((r) => r._family)).toEqual(['archive_misc', 'archive_traffic']);
  });

  it('falls back to id tiebreak within the same family at a tie', () => {
    const a: ArchiveQueryRow = { ...row(7, 1000), _family: 'archive_traffic' };
    const b: ArchiveQueryRow = { ...row(9, 1000), _family: 'archive_traffic' };
    const plan = buildPlan(defaultParams({ limit: 10 }));
    const out = mergeAndPaginate([a, b], plan);
    expect(out.map((r) => r.id)).toEqual([9, 7]); // DESC by id
  });

  it('applies offset+limit after merge', () => {
    const rows = Array.from({ length: 50 }, (_, i) => row(i, 1000 + i));
    const plan = buildPlan(defaultParams({ limit: 5, offset: 10 }));
    const out = mergeAndPaginate(rows, plan);
    expect(out).toHaveLength(5);
    // DESC: top item is id=49, offset 10 lands on id=39.
    expect(out[0]?.id).toBe(39);
  });

  it('unique mode merges on effective_ts (source_timestamp_unix over fetched_at)', () => {
    // Regression: the merge used fetched_at_epoch while unique-mode SQL
    // orders by effective_ts, so the cross-family order (and the cursor
    // cut from it) contradicted what each family's next page returned.
    const a: ArchiveQueryRow = {
      ...row(1, 2000), // fetched recently...
      source_timestamp_unix: 500, // ...but published long ago
      _family: 'archive_traffic',
    };
    const b: ArchiveQueryRow = {
      ...row(2, 1000),
      source_timestamp_unix: null, // falls back to fetched_at (1000)
      _family: 'archive_traffic',
    };
    const plan = buildPlan(defaultParams({ unique: true, limit: 10 }));
    const out = mergeAndPaginate([a, b], plan);
    // DESC by effective_ts: b (1000) before a (500) — the old
    // fetched_at merge would have put a (2000) first.
    expect(out.map((r) => r.id)).toEqual([2, 1]);
  });
});
