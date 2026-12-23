/**
 * Fleet pager presets: which pages match (OR within capcodes / types, AND
 * across them). Job creation and joining pages to an incident's job were
 * exercised against Postgres when written.
 */
import { describe, it, expect } from 'vitest';
import { freshPages, PAGE_MAX_AGE_SECS, pagesSince, pagerPresetMatches, resetPagerJobs, runPagerJobsOnce } from '../../../../src/services/alerts/pagerJobs.js';
import type { PagerMessage } from '../../../../src/sources/pager.js';

const page = (o: Partial<PagerMessage>): PagerMessage => ({
  id: 1, incident_id: 'I1', capcode: '001234567', alias: 'Hornsby', agency: 'RFS', source: '', message: '', type: 'MVA',
  call_class: '', address_text: '', is_stop: false, lat: null, lon: null, location: null, station: null,
  incident_time: null, timestamp: 0, ...o,
});

describe('pagerPresetMatches', () => {
  it('needs a filter', () => {
    expect(pagerPresetMatches({ pager_capcodes: [], pager_types: [] }, page({}))).toBe(false);
  });
  it('matches any picked capcode, ignoring leading zeros', () => {
    const p = { pager_capcodes: ['1234567', '999'], pager_types: [] };
    expect(pagerPresetMatches(p, page({}))).toBe(true);
    expect(pagerPresetMatches(p, page({ capcode: '0000999' }))).toBe(true);
    expect(pagerPresetMatches(p, page({ capcode: '7654321' }))).toBe(false);
  });
  it('matches any picked type, case and spacing aside', () => {
    const p = { pager_capcodes: [], pager_types: ['MVA', 'BUSH FIRE'] };
    expect(pagerPresetMatches(p, page({ type: 'bush  fire' }))).toBe(true);
    expect(pagerPresetMatches(p, page({ type: 'AFA' }))).toBe(false);
  });
  it('needs both when both are set', () => {
    const p = { pager_capcodes: ['1234567'], pager_types: ['MVA'] };
    expect(pagerPresetMatches(p, page({}))).toBe(true);
    expect(pagerPresetMatches(p, page({ type: 'AFA' }))).toBe(false);
    expect(pagerPresetMatches(p, page({ capcode: '1' }))).toBe(false);
  });
});

describe('freshPages', () => {
  const base = 1_800_000_000;
  it('skips pages already seen', () => {
    expect(freshPages([page({ id: 1, timestamp: base }), page({ id: 2, timestamp: base })], new Set(['1']), base).map((m) => m.id)).toEqual([2]);
  });
  it('skips pages stamped long before the baseline (stale feed after a restart)', () => {
    const pages = [page({ id: 1, timestamp: base - PAGE_MAX_AGE_SECS - 1 }), page({ id: 2, timestamp: base - 60 }), page({ id: 3, timestamp: base + 3600 })];
    expect(freshPages(pages, new Set(), base).map((m) => m.id)).toEqual([2, 3]);
  });
  it('keeps late pages after an outage while running (age is against the baseline, not the clock)', () => {
    expect(freshPages([page({ id: 4, timestamp: base + 7200 })], new Set(), base).map((m) => m.id)).toEqual([4]);
  });
  it('skips a backlog page over a day old, however long this has been running', () => {
    const now = base + 5 * 86_400;
    const pages = [page({ id: 6, timestamp: now - 2 * 86_400 }), page({ id: 7, timestamp: now - 20 * 3600 })];
    expect(freshPages(pages, new Set(), pagesSince(base, now)).map((m) => m.id)).toEqual([7]);
  });
  it('trusts an undated page only after the first change since the baseline', () => {
    expect(freshPages([page({ id: 5, timestamp: null })], new Set(), base, true)).toEqual([]);
    expect(freshPages([page({ id: 5, timestamp: null })], new Set(), base, false).map((m) => m.id)).toEqual([5]);
  });
});

describe('runPagerJobsOnce baseline', () => {
  it('waits for a non-empty feed before taking the baseline', async () => {
    resetPagerJobs();
    const now = Math.floor(Date.now() / 1000);
    expect(await runPagerJobsOnce([])).toBe(0);
    // First real feed: still the baseline, so no jobs and no database call.
    expect(await runPagerJobsOnce([page({ id: 1, timestamp: now }), page({ id: 2, timestamp: now })])).toBe(0);
    // Then only new pages count; an old one turning up is ignored.
    expect(await runPagerJobsOnce([page({ id: 1, timestamp: now }), page({ id: 3, timestamp: now - 3600 })])).toBe(0);
    resetPagerJobs();
  });
});
