/**
 * Essential Energy: one browser page load shared by both sources, and the
 * backoff after a Cloudflare challenge. The browser itself is replaced by a
 * fake loader; nothing here launches Chromium.
 */
import { describe, it, expect, beforeEach } from 'vitest';
import {
  getEssentialSnapshot,
  essentialBrowserStats,
  fetchFeed,
  _resetEssentialForTests,
} from '../../../src/sources/essential.js';
import {
  EssentialChallengeError,
  challengeFrom,
  isChallengeTitle,
  type EssentialPageLoad,
} from '../../../src/services/essentialBrowser.js';

const RECORD = {
  incidentId: 'INCD-1-r',
  outageType: 'Unplanned',
  reason: 'Storm damage',
  startTime: '2026-12-16T14:30:00+11:00',
  customersAffected: 42,
  coordinates: [[147.367, -35.108]],
};
const PLANNED = { ...RECORD, incidentId: 'INCD-2-p', outageType: 'Planned' };
const LOCATIONS = '-35.108,147.367|Wagga Wagga, Wagga Wagga City\n';
const MIN = 60_000;

function page(over: Partial<EssentialPageLoad> = {}): EssentialPageLoad {
  return {
    current: JSON.stringify([RECORD]),
    future: JSON.stringify([PLANNED]),
    futureError: null,
    localities: LOCATIONS,
    ...over,
  };
}

let calls: Array<{ localities: boolean }>;
let next: () => Promise<EssentialPageLoad>;

beforeEach(() => {
  calls = [];
  next = async () => page();
  _resetEssentialForTests(async (opts) => {
    calls.push(opts);
    return next();
  });
});

describe('one page load for both sources', () => {
  it('parses both feeds from one load, with suburbs from the locality list', async () => {
    const snap = await getEssentialSnapshot(0);
    expect(snap.current).toHaveLength(1);
    expect(snap.current[0]!.suburb).toBe('Wagga Wagga');
    expect(snap.future![0]!.feedType).toBe('future');
    expect(calls).toEqual([{ localities: true }]);
  });

  it('shares a recent load and loads again once the cycle has passed', async () => {
    await getEssentialSnapshot(0);
    await getEssentialSnapshot(2 * MIN);
    expect(calls).toHaveLength(1);
    await getEssentialSnapshot(5 * MIN);
    expect(calls).toHaveLength(2);
    // The locality list is read once a day, not on every load.
    expect(calls[1]).toEqual({ localities: false });
  });

  it('two polls at once wait on the same load', async () => {
    const [a, b] = await Promise.all([getEssentialSnapshot(0), getEssentialSnapshot(0)]);
    expect(a).toBe(b);
    expect(calls).toHaveLength(1);
  });

  it('fetchFeed serves each source from the shared load', async () => {
    const current = await fetchFeed('current');
    const future = await fetchFeed('future');
    expect(current.map((o) => o.incidentId)).toEqual(['INCD-1-r']);
    expect(future.map((o) => o.incidentId)).toEqual(['INCD-2-p']);
    expect(calls).toHaveLength(1);
  });

  it('a missing future feed fails only the future source', async () => {
    next = async () => page({ future: null, futureError: 'future feed HTTP 500' });
    await expect(fetchFeed('current')).resolves.toHaveLength(1);
    await expect(fetchFeed('future')).rejects.toThrow(/future feed HTTP 500/);
    expect(essentialBrowserStats().future_error).toBe('future feed HTTP 500');
  });
});

describe('when Cloudflare challenges', () => {
  it('backs off 15, 30, 60, then 120 minutes, without retrying in between', async () => {
    next = async () => {
      throw new EssentialChallengeError('403 cf-mitigated=challenge /');
    };
    let t = 0;
    for (const waitMin of [15, 30, 60, 120, 120]) {
      await expect(getEssentialSnapshot(t)).rejects.toThrow(/challenged/);
      const loads = calls.length;
      // Polls inside the wait fail at once and load nothing.
      await expect(getEssentialSnapshot(t + (waitMin - 1) * MIN)).rejects.toThrow(/next page load in 1 min/);
      expect(calls).toHaveLength(loads);
      t += waitMin * MIN;
    }
    expect(calls).toHaveLength(5);
    expect(essentialBrowserStats(t - MIN)).toMatchObject({ state: 'challenged', challenges_in_a_row: 5 });
  });

  it('a good load clears the backoff', async () => {
    next = async () => {
      throw new EssentialChallengeError('title "Just a moment..."');
    };
    await expect(getEssentialSnapshot(0)).rejects.toThrow();
    next = async () => page();
    await getEssentialSnapshot(15 * MIN);
    expect(essentialBrowserStats(15 * MIN)).toMatchObject({ state: 'ok', challenges_in_a_row: 0, next_try_in_secs: null });
  });

  it('another failure is repeated for the rest of the cycle, not retried', async () => {
    next = async () => {
      throw new Error('essential: page load failed: timeout');
    };
    await expect(getEssentialSnapshot(0)).rejects.toThrow(/timeout/);
    await expect(getEssentialSnapshot(MIN)).rejects.toThrow(/timeout/);
    expect(calls).toHaveLength(1);
    expect(essentialBrowserStats(MIN).state).toBe('failing');
    await expect(getEssentialSnapshot(5 * MIN)).rejects.toThrow();
    expect(calls).toHaveLength(2);
  });
});

describe('challenge detection', () => {
  it('reads cf-mitigated on any response, and a refusal on the page itself', () => {
    expect(challengeFrom(403, { 'cf-mitigated': 'challenge' }, false)).toMatch(/cf-mitigated=challenge/);
    expect(challengeFrom(403, {}, true)).toMatch(/403 on the page/);
    expect(challengeFrom(403, {}, false)).toBeNull();
    expect(challengeFrom(200, {}, true)).toBeNull();
  });

  it("knows Cloudflare's interstitial titles", () => {
    expect(isChallengeTitle('Just a moment...')).toBe(true);
    expect(isChallengeTitle('Attention Required! | Cloudflare')).toBe(true);
    expect(isChallengeTitle('Power outages | Essential Energy')).toBe(false);
  });
});
