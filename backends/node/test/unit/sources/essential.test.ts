/**
 * Essential Energy JSON feed parser tests.
 *
 * Pure-function coverage of `parseEssentialJson` and its helpers against
 * records shaped like the real /api/outagedata/{current,future} responses.
 */
import { describe, it, expect } from 'vitest';
import {
  parseEssentialJson,
  parseLocalities,
  nearestLocality,
  hullOf,
  formatEssentialTime,
} from '../../../src/sources/essential.js';

const LOCALITIES = parseLocalities(
  '-35.108,147.367|Wagga Wagga, Wagga Wagga City\r\n-32.243,148.601|Dubbo, Dubbo Regional\r\nbad line\r\n',
);

// Two records as Essential writes them: an unplanned single premise, and a
// planned outage over several premises.
const RECORDS = [
  {
    incidentId: 'INCD-1-r',
    outageType: 'Unplanned',
    subType: 'SP',
    status: 'Current',
    reason: 'Storm damage',
    startTime: '2024-06-15T14:30:00+10:00',
    endTime: null,
    estimatedRestoreTime: '2024-06-15T17:00:00+10:00',
    lastUpdated: '2024-06-15T14:35:00.123+10:00',
    customersAffected: 42,
    additionalInfo: null,
    link: null,
    stormLevel: 'Normal',
    coordinates: [[147.367, -35.108]],
  },
  {
    incidentId: 'INCD-2-p',
    outageType: 'Planned',
    subType: 'HVN',
    status: 'Current',
    reason: 'Maintenance',
    startTime: '2024-06-20T08:00:00+10:00',
    endTime: '2024-06-20T12:00:00+10:00',
    estimatedRestoreTime: '2024-06-20T12:00:00+10:00',
    lastUpdated: '2024-06-14T09:00:00+10:00',
    customersAffected: 5,
    additionalInfo: null,
    link: null,
    stormLevel: 'Normal',
    coordinates: [[148.6, -32.2], [148.61, -32.2], [148.61, -32.25], [148.6, -32.25], [148.605, -32.22]],
  },
];

describe('parseEssentialJson', () => {
  it('parses records from the current feed', () => {
    const out = parseEssentialJson(RECORDS, 'current', LOCALITIES);
    expect(out).toHaveLength(2);

    const wagga = out[0]!;
    expect(wagga.incidentId).toBe('INCD-1-r');
    expect(wagga.suburb).toBe('Wagga Wagga');
    expect(wagga.title).toBe('Wagga Wagga');
    expect(wagga.outageType).toBe('unplanned');
    expect(wagga.customersAffected).toBe(42);
    expect(wagga.cause).toBe('Storm damage');
    expect(wagga.timeOff).toBe('15/06/2024 14:30:00');
    expect(wagga.estTimeOn).toBe('15/06/2024 17:00:00');
    expect(wagga.lastUpdated).toBe('15/06/2024 14:35:00');
    expect(wagga.latitude).toBeCloseTo(-35.108, 3);
    expect(wagga.longitude).toBeCloseTo(147.367, 3);
    expect(wagga.source).toBe('essential_current');
    expect(wagga.status).toBe('active');
    expect(wagga.feedType).toBe('current');
    expect(wagga.sourceTimestamp).toBe('2024-06-15T14:30:00');
    expect(wagga.polygon).toBeNull();
  });

  it('classifies planned records, places them at the centre of their premises, and outlines them', () => {
    const dubbo = parseEssentialJson(RECORDS, 'current', LOCALITIES)[1]!;
    expect(dubbo.outageType).toBe('planned');
    expect(dubbo.source).toBe('essential_planned');
    expect(dubbo.suburb).toBe('Dubbo');
    expect(dubbo.latitude).toBeCloseTo(-32.224, 3);
    // The four corners, closed; the inner point is not on the outline.
    expect(dubbo.polygon).toHaveLength(5);
    expect(dubbo.polygon?.[0]).toEqual(dubbo.polygon?.[4]);
    expect(dubbo.polygon).not.toContainEqual([148.605, -32.22]);
  });

  it('marks future-feed entries as scheduled whatever their type', () => {
    const out = parseEssentialJson(RECORDS, 'future', LOCALITIES);
    expect(out).toHaveLength(2);
    for (const o of out) {
      expect(o.feedType).toBe('future');
      expect(o.status).toBe('scheduled');
      expect(o.source).toBe('essential_future');
    }
  });

  it('returns an empty list for anything that is not an array, and skips records with no id', () => {
    expect(parseEssentialJson(null, 'current')).toEqual([]);
    expect(parseEssentialJson({ ok: true }, 'current')).toEqual([]);
    expect(parseEssentialJson([{ outageType: 'Planned' }, null, 3], 'current')).toEqual([]);
  });

  it('falls back gracefully when fields are missing', () => {
    const out = parseEssentialJson(
      [{ incidentId: 'X', outageType: 'Unplanned', coordinates: [] }],
      'current',
      LOCALITIES,
    );
    expect(out).toHaveLength(1);
    expect(out[0]).toMatchObject({
      cause: 'Unknown',
      customersAffected: 0,
      title: 'Power Outage',
      suburb: '',
      latitude: null,
      longitude: null,
      timeOff: '',
      sourceTimestamp: null,
      polygon: null,
    });
  });

  it('leaves the suburb empty without a locality list, and titles by reason', () => {
    const out = parseEssentialJson(RECORDS, 'current');
    expect(out[0]?.suburb).toBe('');
    expect(out[0]?.title).toBe('Storm damage');
  });
});

describe('helpers', () => {
  it('formatEssentialTime keeps the wall-clock time as written', () => {
    expect(formatEssentialTime('2026-12-16T16:54:17+11:00')).toBe('16/12/2026 16:54:17');
    expect(formatEssentialTime('2026-12-16T17:00:20.731+11:00')).toBe('16/12/2026 17:00:20');
    expect(formatEssentialTime(null)).toBe('');
    expect(formatEssentialTime('soon')).toBe('soon');
  });

  it('nearestLocality gives nothing when every locality is far away', () => {
    expect(nearestLocality(-35.11, 147.37, LOCALITIES)).toBe('Wagga Wagga');
    expect(nearestLocality(-28.0, 153.0, LOCALITIES)).toBe('');
    expect(nearestLocality(-35.11, 147.37, [])).toBe('');
  });

  it('hullOf needs three points that are not on one line', () => {
    expect(hullOf([[1, 1], [2, 2]])).toBeNull();
    expect(hullOf([[1, 1], [2, 2], [3, 3]])).toBeNull();
    expect(hullOf([[1, 1], [1, 1], [2, 2]])).toBeNull();
    expect(hullOf([[0, 0], [1, 0], [0, 1]])).toHaveLength(4);
  });
});
