/**
 * /api/data/history route tests.
 *
 * Mocks the pg pool so we drive the route end-to-end without a real DB.
 * Each test feeds a canned `query()` response, exercises the Hono
 * handler, and asserts the JSON shape, cursor encoding, and error paths.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { Hono } from 'hono';

const queryMock = vi.fn();
const releaseMock = vi.fn();
const connectMock = vi.fn(() => Promise.resolve({ query: queryMock, release: releaseMock }));

vi.mock('../../../src/db/pool.js', () => ({
  getPool: vi.fn(() => Promise.resolve({ connect: connectMock, query: queryMock })),
  closePool: vi.fn(),
}));

interface PoolMockRow {
  id: number | string;
  source: string;
  source_id: string | null;
  fetched_at_epoch: number | string;
  fetched_at: Date | string;
  lat: number | null;
  lng: number | null;
  category: string | null;
  subcategory: string | null;
  data: Record<string, unknown> | string;
}

function row(over: Partial<PoolMockRow>): PoolMockRow {
  return {
    id: 1,
    source: 'rfs',
    source_id: 'inc-1',
    fetched_at_epoch: 1_700_000_000,
    fetched_at: new Date(1_700_000_000_000),
    lat: -33.86,
    lng: 151.21,
    category: 'Bushfire',
    subcategory: null,
    data: { title: 'Test' },
    ...over,
  };
}

async function setupApp() {
  const { dataHistoryRouter } = await import('../../../src/api/data-history.js');
  const app = new Hono();
  app.route('/', dataHistoryRouter);
  return app;
}

beforeEach(() => {
  queryMock.mockReset();
  releaseMock.mockReset();
  connectMock.mockClear();
  // Default: SET LOCAL statement_timeout calls + query returning rows.
  // Tests override per-case as needed.
});

describe('GET /api/data/history', () => {
  it('returns the records, cursor, and query info', async () => {
    queryMock.mockImplementation((sql: string) => {
      if (sql.includes('statement_timeout')) return { rows: [] };
      // limit=2 plus one sentinel row (id 3) so the route can prove a
      // further page exists and emit next_cursor.
      return {
        rows: [
          row({ id: 5, source: 'rfs', fetched_at_epoch: 1_700_000_500 }),
          row({ id: 4, source: 'rfs', fetched_at_epoch: 1_700_000_400 }),
          row({ id: 3, source: 'rfs', fetched_at_epoch: 1_700_000_300 }),
        ],
      };
    });

    const app = await setupApp();
    const res = await app.request('/api/data/history?source=rfs&limit=2');
    expect(res.status).toBe(200);
    const body = (await res.json()) as Record<string, unknown>;

    expect(body['count']).toBe(2);
    const records = body['records'] as Array<Record<string, unknown>>;
    expect(records).toHaveLength(2);
    expect(records[0]?.['source']).toBe('rfs');
    expect(records[0]?.['title']).toBe('Test');
    // latitude/longitude legacy keys, mapped from lat/lng columns.
    expect(records[0]?.['latitude']).toBe(-33.86);
    expect(records[0]?.['longitude']).toBe(151.21);

    // next_cursor should encode the last row's (fetched_at, id).
    expect(typeof body['next_cursor']).toBe('string');

    // query.filters_applied echoes the source filter only.
    const q = body['query'] as Record<string, unknown>;
    const filters = q['filters_applied'] as Record<string, unknown>;
    expect(filters['source']).toEqual(['rfs']);
  });

  it('omits next_cursor when fewer rows than limit are returned', async () => {
    queryMock.mockImplementation((sql: string) => {
      if (sql.includes('statement_timeout')) return { rows: [] };
      return { rows: [row({ id: 1 })] };
    });

    const app = await setupApp();
    const res = await app.request('/api/data/history?source=rfs&limit=10');
    const body = (await res.json()) as Record<string, unknown>;
    expect(body['next_cursor']).toBeNull();
  });

  it('trims each record\'s data to ?fields= when full=1', async () => {
    queryMock.mockImplementation((sql: string) => {
      if (sql.includes('statement_timeout')) return { rows: [] };
      return {
        rows: [row({ id: 1, data: { title: 'T', status: 'Being controlled', size: '916 ha', polygons: ['big'] } })],
      };
    });

    const app = await setupApp();
    const trimmed = (await (
      await app.request('/api/data/history?source=rfs&unique=0&full=1&fields=status,size,missing')
    ).json()) as { records: Array<{ data: Record<string, unknown>; title: string }> };
    expect(trimmed.records[0]!.data).toEqual({ status: 'Being controlled', size: '916 ha' });
    // The record's own columns still come from the whole blob.
    expect(trimmed.records[0]!.title).toBe('T');

    const whole = (await (await app.request('/api/data/history?source=rfs&unique=0&full=1')).json()) as {
      records: Array<{ data: Record<string, unknown> }>;
    };
    expect(whole.records[0]!.data['polygons']).toEqual(['big']);
  });

  it('returns 400 for offset > MAX_OFFSET', async () => {
    const app = await setupApp();
    const res = await app.request('/api/data/history?offset=20000');
    expect(res.status).toBe(400);
    const body = (await res.json()) as Record<string, unknown>;
    expect(body['error']).toBe('offset_too_large');
    expect(body['max_offset']).toBe(10_000);
  });

  it('returns 400 for malformed cursor', async () => {
    const app = await setupApp();
    const res = await app.request('/api/data/history?cursor=!!!nope!!!');
    expect(res.status).toBe(400);
    const body = (await res.json()) as Record<string, unknown>;
    expect(body['error']).toBe('invalid_cursor');
  });

  it('routes an unrecognised source to the archive_misc catch-all', async () => {
    queryMock.mockImplementation((sql: string) => {
      if (sql.includes('statement_timeout')) return { rows: [] };
      if (sql.includes('SELECT COUNT(*)')) return { rows: [{ n: 0 }] };
      return { rows: [] };
    });

    const app = await setupApp();
    await app.request('/api/data/history?source=no_such_source');
    const sqls = queryMock.mock.calls
      .map((call) => call[0] as string)
      .filter(
        (s) =>
          !s.includes('statement_timeout') &&
          !s.includes('SELECT COUNT(*)') &&
          s !== 'BEGIN' &&
          s !== 'COMMIT' &&
          s !== 'ROLLBACK',
      );
    // A source no family claims (a retired one, or a typo) takes the
    // documented catch-all to archive_misc and returns nothing — it must
    // never name a table of its own, which may not exist.
    expect(sqls).toHaveLength(1);
    expect(sqls[0]).toContain('FROM archive_misc');
    expect(sqls[0]).not.toContain('archive_no_such');
  });

  it('fans out across 4 family tables when no source filter is set', async () => {
    queryMock.mockImplementation((sql: string) => {
      if (sql.includes('statement_timeout')) return { rows: [] };
      if (sql.includes('SELECT COUNT(*)')) return { rows: [{ n: 0 }] };
      return { rows: [] };
    });

    const app = await setupApp();
    // Default is now unique=1 — pass unique=0 to exercise the
    // parent-table fan-out path (the legacy snapshot view that
    // logs.html's linked-incident lookups need).
    await app.request('/api/data/history?unique=0');
    const sqls = queryMock.mock.calls
      .map((call) => call[0] as string)
      .filter(
        (s) =>
          !s.includes('statement_timeout') &&
          !s.includes('SELECT COUNT(*)') &&
          s !== 'BEGIN' &&
          s !== 'COMMIT' &&
          s !== 'ROLLBACK',
      );
    expect(sqls).toHaveLength(4);
    const targets = sqls.map((s) => {
      // Skip the `FROM fetched_at` inside `extract(epoch FROM fetched_at)`
      // by matching only the archive_* tables we actually care about, and
      // skip the `_latest` sidecar too — the SELECT list carries a scalar
      // state probe against it, but the table the query DRIVES off is the
      // parent, which is what this test is about.
      const all = [...s.matchAll(/FROM\s+(archive_\w+)/g)].map((m) => m[1]!);
      return all.find((t) => !t.endsWith('_latest')) ?? null;
    });
    expect(new Set(targets)).toEqual(
      new Set([
        'archive_traffic',
        'archive_rfs',
        'archive_power',
        'archive_misc',
      ]),
    );
  });

  // SKIPPED: tests the old DISTINCT-ON unique=1 path which migration
  // 017 replaced with a sidecar-CTE JOIN. Needs a rewrite that asserts
  // against the new SQL shape (archive_*_latest + top_keys CTE) — but
  // the unique=1 path is exercised end-to-end by the filterCache +
  // dataHistoryQuery unit tests, so this isn't blocking.
  it.skip('threads unique=1 through to the sidecar (TODO: update for migration 017)', async () => {
    queryMock.mockImplementation((sql: string) => {
      if (sql.includes('statement_timeout')) return { rows: [] };
      return { rows: [] };
    });
    const app = await setupApp();
    await app.request('/api/data/history?source=traffic_incident&unique=1');
  });

  it('refuses the page with 503 when one family\'s data query fails', async () => {
    // Merging the families that did answer produces a page that looks
    // complete: a `total` that still counts the missing family, and a
    // next_cursor built from the last SURVIVING row. The next page then seeks
    // strictly past that boundary, so the records the failed family owed to
    // this page are never served on any later page either.
    queryMock.mockImplementation((sql: string) => {
      const s = String(sql);
      if (s.includes('statement_timeout') || s === 'BEGIN' || s === 'COMMIT' || s === 'ROLLBACK') {
        return { rows: [] };
      }
      if (s.includes('AS total')) return { rows: [{ total: '12' }] };
      if (s.includes('FROM archive_power')) {
        throw new Error('canceling statement due to statement timeout');
      }
      return { rows: [row({ id: 9 }), row({ id: 8 }), row({ id: 7 })] };
    });

    const app = await setupApp();
    // A window no earlier test used, so the route's data cache cannot answer
    // this from a fan-out that succeeded.
    const res = await app.request('/api/data/history?unique=0&hours=3&limit=2');
    expect(res.status).toBe(503);
    const body = (await res.json()) as Record<string, unknown>;
    expect(body['error']).toBe('partial_result');
    expect(body['failed_tables']).toEqual(['archive_power']);
    expect(body['next_cursor']).toBeUndefined();
  });

  it('still serves the page when only the COUNT query fails', async () => {
    // The asymmetry is deliberate: total=0 means "not counted" and the
    // frontend already treats it that way, so a stuck count must not cost the
    // user their records.
    queryMock.mockImplementation((sql: string) => {
      const s = String(sql);
      if (s.includes('statement_timeout') || s === 'BEGIN' || s === 'COMMIT' || s === 'ROLLBACK') {
        return { rows: [] };
      }
      if (s.includes('AS total')) throw new Error('canceling statement due to statement timeout');
      return { rows: [row({ id: 6 })] };
    });

    const app = await setupApp();
    const res = await app.request('/api/data/history?source=rfs&hours=4&limit=10');
    expect(res.status).toBe(200);
    const body = (await res.json()) as Record<string, unknown>;
    expect(body['total']).toBe(0);
    expect(body['count']).toBe(1);
  });

  it('sets statement_timeout = 30s before each data query', async () => {
    queryMock.mockImplementation((sql: string) => {
      if (sql.includes('statement_timeout')) return { rows: [] };
      return { rows: [] };
    });

    const app = await setupApp();
    await app.request('/api/data/history?source=rfs');
    const timeoutCalls = queryMock.mock.calls.filter((c) =>
      String(c[0]).includes('statement_timeout'),
    );
    expect(timeoutCalls.length).toBeGreaterThan(0);
    // 30s budget for the data query (tightened from 60s — the count
    // path uses 15s separately). On a saturated host, the per-query
    // timeout limits each call instead of tying up the connection.
    expect(String(timeoutCalls[0]?.[0])).toContain("'30s'");
  });

  it('echoes since/until as ISO strings in filters_applied', async () => {
    queryMock.mockImplementation((sql: string) => {
      if (sql.includes('statement_timeout')) return { rows: [] };
      return { rows: [] };
    });

    const app = await setupApp();
    const res = await app.request(
      '/api/data/history?source=rfs&since=1700000000&until=1700001000',
    );
    const body = (await res.json()) as Record<string, unknown>;
    const filters = (body['query'] as Record<string, unknown>)['filters_applied'] as Record<
      string,
      unknown
    >;
    expect(typeof filters['since']).toBe('string');
    expect(typeof filters['until']).toBe('string');
  });
});

describe('GET /api/data/history/sources', () => {
  it('aggregates source counts across all remaining tables', async () => {
    let selectCalls = 0;
    queryMock.mockImplementation((sql: string) => {
      // Skip transaction control + SET LOCAL — they're plumbing, not
      // the per-table SELECT we're counting.
      if (
        sql === 'BEGIN' ||
        sql === 'COMMIT' ||
        sql === 'ROLLBACK' ||
        sql.includes('statement_timeout')
      ) {
        return { rows: [] };
      }
      selectCalls += 1;
      // Return different counts for traffic and rfs; empty for the rest.
      if (sql.includes('archive_traffic')) {
        return {
          rows: [
            { source: 'traffic_incident', count: '10', oldest: new Date(1_700_000_000_000), newest: new Date(1_700_001_000_000) },
          ],
        };
      }
      if (sql.includes('archive_rfs')) {
        return {
          rows: [
            { source: 'rfs', count: '5', oldest: new Date(1_700_000_000_000), newest: new Date(1_700_001_000_000) },
          ],
        };
      }
      return { rows: [] };
    });

    const app = await setupApp();
    const res = await app.request('/api/data/history/sources');
    expect(res.status).toBe(200);
    const body = (await res.json()) as Record<string, unknown>;
    const sources = body['sources'] as Array<Record<string, unknown>>;
    expect(sources).toHaveLength(2);
    // Sorted by count DESC.
    expect(sources[0]?.['source']).toBe('traffic_incident');
    expect(sources[0]?.['count']).toBe(10);
    expect(selectCalls).toBe(4); // one SELECT per table
  });
});

describe('GET /api/data/history/stats', () => {
  it('returns total + tables breakdown', async () => {
    queryMock.mockImplementation((sql: string) => {
      if (sql.includes('statement_timeout')) return { rows: [] };
      if (sql.includes('archive_traffic')) {
        return {
          rows: [
            {
              total: '100',
              oldest: new Date(1_700_000_000_000),
              newest: new Date(1_700_001_000_000),
            },
          ],
        };
      }
      return { rows: [{ total: '0', oldest: null, newest: null }] };
    });

    const app = await setupApp();
    const res = await app.request('/api/data/history/stats');
    const body = (await res.json()) as Record<string, unknown>;
    expect(body['total_records']).toBe(100);
    const tables = body['tables'] as Record<string, unknown>;
    expect(tables['archive_traffic']).toBeDefined();
  });
});

describe('GET /api/data/history/incident/:source/:source_id', () => {
  it('returns the snapshot history for a single incident', async () => {
    queryMock.mockImplementation((sql: string) => {
      if (sql.includes('statement_timeout')) return { rows: [] };
      return {
        rows: [
          row({ id: 1, fetched_at_epoch: 1_700_000_000, data: { title: 'a' } }),
          row({ id: 2, fetched_at_epoch: 1_700_000_500, data: { title: 'b' } }),
        ],
      };
    });

    const app = await setupApp();
    const res = await app.request('/api/data/history/incident/rfs/inc-1');
    expect(res.status).toBe(200);
    const body = (await res.json()) as Record<string, unknown>;
    expect(body['source']).toBe('rfs');
    expect(body['source_id']).toBe('inc-1');
    expect(body['snapshots']).toBe(2);
    const history = body['history'] as Array<Record<string, unknown>>;
    expect(history).toHaveLength(2);
    // Full data blob is included on incident endpoint.
    const lastData = history[1]?.['data'] as Record<string, unknown>;
    expect(lastData['title']).toBe('b');
  });
});

describe('GET /api/data/history/filters', () => {
  it('returns the provider/type-nested shape', async () => {
    const app = await setupApp();
    const res = await app.request('/api/data/history/filters');
    expect(res.status).toBe(200);
    const body = (await res.json()) as Record<string, unknown>;
    expect(Array.isArray(body['providers'])).toBe(true);
    expect(body['date_range']).toBeDefined();
  });
});
