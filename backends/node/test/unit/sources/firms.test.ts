/**
 * NASA FIRMS source unit tests.
 *
 * FIRMS' DAY_RANGE counts UTC calendar days, so the source asks for two and
 * cuts the rows to a rolling 24 hours. These check that cut, and that the
 * fields the Discord bot builds a hotspot's alert id from (coordinates,
 * acquisition date and time, satellite) come through the parser unchanged.
 */
import { describe, it, expect } from 'vitest';
import { parseFirmsCsv, withinWindow, type FirmsFeature } from '../../../src/sources/firms.js';

const HEADER =
  'latitude,longitude,bright_ti4,scan,track,acq_date,acq_time,satellite,instrument,confidence,version,bright_ti5,frp,daynight';
// Western Sydney: inside the Australia mask.
const row = (date: string, time: string) =>
  `-33.81234,150.71234,340.1,0.39,0.36,${date},${time},N20,VIIRS,n,2.0NRT,290.2,5.4,D`;

const SRC = { id: 'VIIRS_NOAA20_NRT', label: 'VIIRS NOAA-20', satellite: 'NOAA-20' };

describe('parseFirmsCsv', () => {
  it('keeps the fields a hotspot id is built from as FIRMS gives them', () => {
    const [f] = parseFirmsCsv(`${HEADER}\n${row('2026-12-16', '341')}`, SRC);
    expect(f?.properties).toMatchObject({
      latitude: -33.81234,
      longitude: 150.71234,
      acq_date: '2026-12-16',
      acq_time: '0341',
      acq_datetime: '2026-12-16T03:41:00Z',
      satellite_tag: 'NOAA-20',
    });
  });
});

describe('withinWindow', () => {
  const now = Date.parse('2026-12-17T07:00:00Z');
  const feats = (rows: string[]): FirmsFeature[] => parseFirmsCsv([HEADER, ...rows].join('\n'), SRC);

  it('keeps the last 24 hours across the UTC date change', () => {
    const kept = withinWindow(
      feats([row('2026-12-16', '0700'), row('2026-12-16', '1530'), row('2026-12-17', '0341')]),
      now,
    );
    expect(kept.map((f) => f.properties.acq_datetime)).toEqual([
      '2026-12-16T07:00:00Z',
      '2026-12-16T15:30:00Z',
      '2026-12-17T03:41:00Z',
    ]);
  });

  it('drops what is older than 24 hours', () => {
    expect(withinWindow(feats([row('2026-12-16', '0659')]), now)).toEqual([]);
  });

  it('keeps a row with no acquisition time', () => {
    expect(withinWindow(feats([row('2026-12-16', '')]), now)).toHaveLength(1);
  });
});
