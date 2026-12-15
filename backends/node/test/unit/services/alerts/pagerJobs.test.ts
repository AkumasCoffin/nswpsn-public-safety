/**
 * Fleet pager presets: which pages match (OR within capcodes / types, AND
 * across them). Job creation and joining pages to an incident's job were
 * exercised against Postgres when written.
 */
import { describe, it, expect } from 'vitest';
import { pagerPresetMatches } from '../../../../src/services/alerts/pagerJobs.js';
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
