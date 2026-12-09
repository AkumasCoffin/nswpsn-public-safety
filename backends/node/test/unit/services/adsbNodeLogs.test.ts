// What a receiver recently heard, and the fleet-wide log of uploads whose
// token did not resolve.
//
// The per-node upload-outcome ring that used to live here was removed: a
// healthy node's only entry said "uploading normally", which is the state of
// every healthy node and so said nothing.

import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import {
  recordNodeAdsbSnapshot,
  recordNodeAdsbReception,
  nodeAdsbRecentAircraft,
  recordAdsbAuthFailure,
  adsbAuthFailures,
  clearAdsbNodeState,
  adsbNodeSourceId,
  nodeAdsbTraces,
  ADSB_RECENT_MAX,
  _resetAdsbNodeStore,
} from '../../../src/services/nodes/adsbNodeStore.js';
import { normalizeNodeUpload } from '../../../src/sources/adsb.js';

const NODE = 'node-logs-1';

function feed(
  aircraft: Array<{ hex: string; lat: number; lon: number; flight?: string; alt_baro?: number }>,
) {
  const records = normalizeNodeUpload(
    { at: new Date().toISOString(), aircraft: aircraft.map((a) => ({ ...a, seen_pos: 1 })) },
    adsbNodeSourceId(NODE, 'adsb-test'),
  );
  // As the route does: reception before the feed gate, snapshot after.
  recordNodeAdsbReception(NODE, records);
  recordNodeAdsbSnapshot(NODE, 'adsb-test', records);
}

describe('recent aircraft', () => {
  beforeEach(() => {
    _resetAdsbNodeStore();
    vi.useFakeTimers();
    vi.setSystemTime(new Date('2026-09-16T00:00:00Z'));
  });
  afterEach(() => vi.useRealTimers());

  it('counts reports even where it declines to store a point', () => {
    // The whole reason `reports` exists. An aircraft holding still is deduped
    // down to one point, but it was heard every single upload — and a point
    // count alone would read as a receiver that barely caught it.
    feed([{ hex: 'aaa111', lat: -33.0, lon: 151.0 }]);
    for (let i = 0; i < 9; i += 1) {
      vi.advanceTimersByTime(5_000);
      feed([{ hex: 'aaa111', lat: -33.0, lon: 151.0 }]);
    }
    const [a] = nodeAdsbRecentAircraft(NODE, 10);
    expect(a!.reports).toBe(10);
    expect(a!.points).toBe(1);
  });

  it('keeps the highest altitude after a descent', () => {
    feed([{ hex: 'bbb222', lat: -33.0, lon: 151.0, alt_baro: 12000 }]);
    vi.advanceTimersByTime(60_000);
    feed([{ hex: 'bbb222', lat: -33.4, lon: 151.4, alt_baro: 34000 }]);
    vi.advanceTimersByTime(60_000);
    feed([{ hex: 'bbb222', lat: -33.8, lon: 151.8, alt_baro: 9000 }]);
    const [a] = nodeAdsbRecentAircraft(NODE, 10);
    expect(a!.maxAltFt).toBe(34000);
    expect(a!.lastAltFt).toBe(9000);
  });

  it('takes first-heard from the points, so a pruned prefix moves it', () => {
    // A cached firstMs would still claim 00:00 here, eight hours after the
    // point it referred to was thrown away.
    feed([{ hex: 'ccc333', lat: -33.0, lon: 151.0 }]);
    vi.advanceTimersByTime(7 * 60 * 60 * 1000);
    feed([{ hex: 'ccc333', lat: -34.0, lon: 152.0 }]);
    const early = nodeAdsbRecentAircraft(NODE, 10)[0]!;
    expect(new Date(early.firstMs).toISOString()).toBe('2026-09-16T00:00:00.000Z');

    vi.advanceTimersByTime(2 * 60 * 60 * 1000);
    const late = nodeAdsbRecentAircraft(NODE, 10)[0]!;
    expect(new Date(late.firstMs).toISOString()).toBe('2026-09-16T07:00:00.000Z');
  });

  it('drops an aircraft that has aged out of the window entirely', () => {
    feed([{ hex: 'ddd444', lat: -33.0, lon: 151.0 }]);
    expect(nodeAdsbRecentAircraft(NODE, 10)).toHaveLength(1);
    vi.advanceTimersByTime(9 * 60 * 60 * 1000);
    expect(nodeAdsbRecentAircraft(NODE, 10)).toHaveLength(0);
  });

  it('sorts newest first and clamps the limit', () => {
    feed([{ hex: 'e00001', lat: -33.0, lon: 151.0 }]);
    vi.advanceTimersByTime(60_000);
    feed([{ hex: 'e00002', lat: -33.5, lon: 151.5 }]);
    expect(nodeAdsbRecentAircraft(NODE, 10).map((a) => a.hex)).toEqual(['e00002', 'e00001']);
    expect(nodeAdsbRecentAircraft(NODE, 1)).toHaveLength(1);
    // A caller cannot ask for the whole 4000-aircraft window as JSON.
    expect(nodeAdsbRecentAircraft(NODE, 99_999)).toHaveLength(2);
    expect(ADSB_RECENT_MAX).toBe(100);
  });
});

describe('auth failures', () => {
  beforeEach(() => {
    _resetAdsbNodeStore();
    vi.useFakeTimers();
    vi.setSystemTime(new Date('2026-09-16T00:00:00Z'));
  });
  afterEach(() => vi.useRealTimers());

  it('records the install id and never the token', () => {
    recordAdsbAuthFailure('7f3a90c1-2b44-4e10-9a77-0d5c1e2f3b48', 'invalid_token');
    const [f] = adsbAuthFailures();
    expect(f!.install).toBe('7f3a90c1');
    expect(JSON.stringify(f)).not.toContain('token=');
    expect(f!.reason).toBe('invalid_token');
  });

  it('separates two machines, and coalesces one machine retrying', () => {
    for (let i = 0; i < 20; i += 1) {
      recordAdsbAuthFailure('aaaaaaaa-1111', 'unknown_node');
      vi.advanceTimersByTime(1_000);
    }
    recordAdsbAuthFailure('bbbbbbbb-2222', 'no_role');
    const log = adsbAuthFailures();
    expect(log).toHaveLength(2);
    expect(log[0]!.install).toBe('bbbbbbbb');
    expect(log[1]!.count).toBe(20);
  });

  it('caps at 25 and tolerates a missing header', () => {
    for (let i = 0; i < 40; i += 1) {
      // Distinct in the first 8 characters, because that is all the ring keeps
      // — `install-0` and `install-1` are the same machine as far as it knows.
      recordAdsbAuthFailure(`${String(i).padStart(8, '0')}-rest`, 'invalid_token');
    }
    expect(adsbAuthFailures()).toHaveLength(25);
    recordAdsbAuthFailure(null, 'invalid_token');
    expect(adsbAuthFailures()[0]!.install).toBe('unknown');
  });
});

describe('clearAdsbNodeState', () => {
  beforeEach(() => {
    _resetAdsbNodeStore();
    vi.useFakeTimers();
    vi.setSystemTime(new Date('2026-09-16T00:00:00Z'));
  });
  afterEach(() => vi.useRealTimers());

  it('forgets a deleted node’s snapshot and traces at once', () => {
    feed([{ hex: 'fff555', lat: -33.0, lon: 151.0 }]);
    vi.advanceTimersByTime(60_000);
    feed([{ hex: 'fff555', lat: -33.5, lon: 151.5 }]);
    expect(nodeAdsbTraces(NODE, 60).aircraft).toBe(1);

    clearAdsbNodeState(NODE);

    expect(nodeAdsbTraces(NODE, 60).aircraft).toBe(0);
    expect(nodeAdsbRecentAircraft(NODE, 10)).toHaveLength(0);
  });
});
