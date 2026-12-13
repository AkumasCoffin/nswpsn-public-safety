/**
 * GRN reference names: the fallback that names a site no feeder node has a
 * channel for (R3 S116 = GRN "003-116").
 */
import { describe, it, expect } from 'vitest';
import { buildGrnSiteNameMap, grnShortName, parseGrnSiteIds } from '../../../src/services/grnSiteNames.js';

describe('parseGrnSiteIds', () => {
  it('reads one id', () => {
    expect(parseGrnSiteIds('003-116')).toEqual([[3, 116]]);
  });
  it('reads every id in a multi-id field', () => {
    expect(parseGrnSiteIds('001-031 & 001-049 (Hidden Host)')).toEqual([[1, 31], [1, 49]]);
  });
  it('ignores missing or non-string fields', () => {
    expect(parseGrnSiteIds(undefined)).toEqual([]);
    expect(parseGrnSiteIds('TBA')).toEqual([]);
  });
});

describe('grnShortName', () => {
  it.each([
    ['Vodafone Telstra Site via Jacky Bulbin Rd Mororo WOOMBAH', 'WOOMBAH'],
    ['Broadcast Australia mast 233 Knights Hill Road KNIGHTS HILL', 'KNIGHTS HILL'],
    ["Broadcast Site Sewage Treatment Plant MANLY (also known as 'North Head' site)", 'MANLY'],
    ['Robertson Comm Site Mackeys Lane ROBERTSON NSW 2577', 'ROBERTSON'],
    ['Market Place Leichardt Cnr Marion & Flood Sts LEICHHARDT- LEICHHARDT NSW 2040', 'LEICHHARDT'],
    ['WIRRINYA NSW 2871 \tAxicom 59.15m Lattice Tower off Mount Tallabung Rd', 'WIRRINYA'],
    ['NSW Police Site Monkey Hill Lot 2 DP 547966, 1545 Hill End Road \tSallys Flat NSW', 'Sallys Flat'],
    ['Hornsby Hospital', 'Hornsby Hospital'],
  ])('%s → %s', (raw, want) => {
    expect(grnShortName(raw)).toBe(want);
  });
  it('cuts a long name with no town to 32 characters', () => {
    const out = grnShortName('Cross City Tunnel Motorway Control Centre 131 Cathedral St');
    expect(out.length).toBeLessThanOrEqual(32);
    expect(out.endsWith('…')).toBe(true);
  });
});

describe('buildGrnSiteNameMap', () => {
  it('keys every GRN id by rfss:site with short and full names', () => {
    const map = buildGrnSiteNameMap([
      { data: { NAME: 'Vodafone Telstra Site via Jacky Bulbin Rd Mororo WOOMBAH', 'GRN Site ID #': '003-116' } },
      { data: { NAME: 'Governor Phillip Tower 1 Farrer Place SYDNEY', 'GRN Site ID #': '001-031 & 001-049 (Hidden Host)' } },
      { data: { NAME: 'No id here' } },
      { data: null },
    ]);
    expect(map.get('3:116')).toEqual({
      short: 'WOOMBAH',
      full: 'Vodafone Telstra Site via Jacky Bulbin Rd Mororo WOOMBAH',
    });
    expect(map.get('1:31')?.short).toBe('SYDNEY');
    expect(map.get('1:49')?.short).toBe('SYDNEY');
    expect(map.size).toBe(3);
  });
  it('keeps the first row when two share an id', () => {
    const map = buildGrnSiteNameMap([
      { data: { NAME: 'First Site ALPHA', 'GRN Site ID #': '002-010' } },
      { data: { NAME: 'Second Site BETA', 'GRN Site ID #': '002-010' } },
    ]);
    expect(map.get('2:10')?.short).toBe('ALPHA');
  });
});
