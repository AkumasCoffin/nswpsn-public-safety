/**
 * Pager filters on /api/data/history and /api/pager/filter-options:
 * the type= filter (case/spacing-insensitive, on data->>'type'), capcodes
 * matched without leading zeros on pager-only queries, the choices builder,
 * and the window the options are counted over.
 */
import { describe, it, expect } from 'vitest';
import {
  buildSqlForTable,
  buildCountSqlForTable,
  type DataHistoryParams,
} from '../../../src/services/dataHistoryQuery.js';
import { buildPagerFilterOptions } from '../../../src/services/pagerFilterOptions.js';
import { bucketWindow, filterOptionsWindow } from '../../../src/api/pagerFilters.js';

function params(o: Partial<DataHistoryParams> = {}): DataHistoryParams {
  return {
    sources: ['pager'], sourceId: null, category: null, subcategory: null,
    status: null, severity: null, state: null, since: null, until: null,
    sinceSource: null, untilSource: null, search: null, title: null, location: null,
    lat: null, lng: null, radiusKm: 10, unique: true, activeOnly: false,
    order: 'DESC', limit: 50, offset: 0, cursor: null, includeData: false,
    ...o,
  } as DataHistoryParams;
}

describe('history type= filter', () => {
  it('unique query tests the latest parent row, with normalised keys', () => {
    const q = buildSqlForTable('archive_misc', params({ type: ['MVA', ' bush  Fire ', 'mva'] }));
    expect(q.sql).toContain("tp.data->>'type'");
    expect(q.sql).toContain('archive_misc_latest.latest_fetched_at');
    expect(q.params).toContain('mva');
    expect(q.params).toContain('bush fire');
    expect(q.params.filter((p) => p === 'mva')).toHaveLength(1);
  });
  it('count query applies it too', () => {
    const q = buildCountSqlForTable('archive_misc', params({ type: ['MVA'] }));
    expect(q.sql).toContain("tp.data->>'type'");
    expect(q.params).toContain('mva');
  });
  it('non-unique query filters the parent row directly', () => {
    const q = buildSqlForTable('archive_misc', params({ unique: false, type: ['AFA'] }));
    expect(q.sql).toContain("regexp_replace(btrim(data->>'type')");
    expect(q.params).toContain('afa');
  });
  it('no type, no clause', () => {
    expect(buildSqlForTable('archive_misc', params()).sql).not.toContain("->>'type'");
  });
});

describe('pager capcodes ignore leading zeros', () => {
  it('pager-only queries compare ltrimmed subcategory', () => {
    const q = buildSqlForTable('archive_misc', params({ subcategory: ['0012345', '120511'] }));
    expect(q.sql).toContain("ltrim(lower(subcategory), '0')");
    expect(q.params).toContain('12345');
    expect(q.params).toContain('120511');
    const c = buildCountSqlForTable('archive_misc', params({ subcategory: ['0012345'] }));
    expect(c.sql).toContain("ltrim(lower(subcategory), '0')");
  });
  it('other sources keep the plain match', () => {
    const q = buildSqlForTable('archive_traffic', params({ sources: ['traffic_incident'], subcategory: ['CRASH'] }));
    expect(q.sql).not.toContain('ltrim(');
  });
});

describe('buildPagerFilterOptions', () => {
  it('merges type spellings, normalises agencies, adds alias agencies', () => {
    const o = buildPagerFilterOptions(
      [{ v: 'MVA', n: '10' }, { v: 'mva ', n: 2 }, { v: 'Bush  Fire', n: '3' }, { v: '  ', n: 9 }],
      [{ v: 'NSWRFS', n: '7' }, { v: 'RFS', n: '1' }, { v: 'SES', n: '2' }],
      ['FRNSW', 'Volunteer Rescue Association', 'RFS', 'Faulconbridge Brigade'],
    );
    expect(o.types).toEqual([{ value: 'MVA', count: 12 }, { value: 'Bush Fire', count: 3 }]);
    expect(o.agencies).toEqual([
      { value: 'NSWRFS', count: 8 },
      { value: 'SES', count: 2 },
      { value: 'FRNSW', count: 0 },
      { value: 'VRA', count: 0 },
    ]);
  });
});

describe('filterOptionsWindow', () => {
  const now = 1_800_000_000;
  it('reads hours', () => {
    expect(filterOptionsWindow(new URLSearchParams('hours=6'), now)).toEqual({ since: now - 6 * 3600, until: now });
  });
  it('no window at all is the 31-day cap ("All")', () => {
    expect(filterOptionsWindow(new URLSearchParams(''), now)).toEqual({ since: now - 31 * 86400, until: now });
  });
  it('caps long hours at 31 days', () => {
    expect(filterOptionsWindow(new URLSearchParams('hours=9999'), now).since).toBe(now - 31 * 86400);
  });
});

describe('bucketWindow', () => {
  it('keeps one cache key for a rolling window within five minutes', () => {
    const t0 = 1_765_000_200; // on a 5-minute boundary
    const keys = new Set<string>();
    for (let m = 1; m < 5; m++) {
      const now = t0 + m * 60;
      keys.add(bucketWindow(filterOptionsWindow(new URLSearchParams('hours=24'), now)).key);
    }
    expect(keys.size).toBe(1);
  });
  it('only widens the window', () => {
    const b = bucketWindow({ since: 1_000_123, until: 1_000_456 });
    expect(b.since).toBeLessThanOrEqual(1_000_123);
    expect(b.until).toBeGreaterThanOrEqual(1_000_456);
    expect(b.since % 300).toBe(0);
    expect(b.until % 300).toBe(0);
  });
});

describe('pager agency picks match older spellings', () => {
  it('VRA also matches the long form on pager-only queries', () => {
    const q = buildSqlForTable('archive_misc', params({ category: ['VRA'] }));
    expect(q.params).toContain('vra');
    expect(q.params).toContain('volunteer rescue association');
  });
  it('other sources are not expanded', () => {
    const q = buildSqlForTable('archive_misc', params({ sources: ['rfs'], category: ['VRA'] }));
    expect(q.params).not.toContain('volunteer rescue association');
  });
});
