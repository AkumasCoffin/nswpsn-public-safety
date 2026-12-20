/**
 * Node aircraft trust rules (Dec 2026 node review, ADS-B A1/A2, Poller P1/P2):
 *   - a negative seen_pos never makes a record "fresher than now";
 *   - feeder positions that couldn't be reached from the last trusted fix are
 *     dropped;
 *   - a node can't raise an emergency or write reg/type on its own;
 *   - node trails must stay in Australia and fly a possible path.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';

const configMock: Record<string, unknown> = {
  LOG_LEVEL: 'warn',
  NODE_ENV: 'test',
  STATE_DIR: './test/.tmp-state',
  LIVE_PERSIST_INTERVAL_MS: 30_000,
  ARCHIVE_FLUSH_INTERVAL_MS: 30_000,
  NSWPSN_API_KEY: 'test-key',
  PORT: 3001,
  ADSB_DISABLED: false,
  ADSB_UPSTREAMS: 'adsb_fi',
  ADSB_LOL_DAILY_LIMIT: 0,
  POLL_NODES_DISABLED: true,
};
vi.mock('../../../src/sources/shared/http.js', () => ({
  fetchText: vi.fn(),
  fetchJson: vi.fn(),
  fetchRaw: vi.fn(),
  HttpError: class extends Error {},
  parseRetryAfter: () => null,
  parseRateLimitReset: () => null,
}));
vi.mock('../../../src/config.js', () => ({ config: configMock, modeLabel: () => 'dev' }));

const adsb = await import('../../../src/sources/adsb.js');
const NOW = 1_800_000_000_000;

function rec(over: Record<string, unknown>) {
  return adsb.normalizeAircraft({ hex: 'abc123', lat: -33.9, lon: 151.2, seen_pos: 0, ...over } as never, 'node:test')!;
}

describe('node trust rules', () => {
  beforeEach(() => adsb._adsbTrustForTests().reset());

  it('clamps a negative seen_pos to 0', () => {
    expect(rec({ seen_pos: -36000 }).ageSec).toBe(0);
  });

  it('drops a feeder position that jumps from the last trusted fix', () => {
    adsb._adsbTrustForTests().note([adsb.normalizeAircraft({ hex: 'abc123', lat: -33.9, lon: 151.2, seen_pos: 0 } as never, 'adsb_fi')!], NOW - 2_000);
    const out = adsb.vetFeederRecords([rec({ lat: -30.9 })], NOW);
    expect(out).toHaveLength(0);
    const ok = adsb.vetFeederRecords([rec({ lat: -33.901 })], NOW);
    expect(ok).toHaveLength(1);
  });

  it('keeps a feeder-only aircraft but strips its emergency and identity', () => {
    const out = adsb.vetFeederRecords([rec({ squawk: '7700', r: 'VH-FAKE', t: 'B738', flight: 'ABCDEFGHIJKL' })], NOW);
    expect(out).toHaveLength(1);
    expect(out[0]!.emergencySquawk).toBe(false);
    expect(out[0]!.squawk).toBeNull();
    expect(out[0]!.reg).toBeNull();
    expect(out[0]!.type).toBeNull();
    expect(out[0]!.callsign).toBe('ABCDEFGH');
  });

  it('takes the squawk from a trusted source when one has it', () => {
    adsb._adsbTrustForTests().note([adsb.normalizeAircraft({ hex: 'abc123', lat: -33.9, lon: 151.2, seen_pos: 0, squawk: '7700' } as never, 'adsb_fi')!], NOW - 5_000);
    const out = adsb.vetFeederRecords([rec({ squawk: '1200' })], NOW);
    expect(out[0]!.squawk).toBe('7700');
    expect(out[0]!.emergencySquawk).toBe(true);
  });

  it('refuses node trails outside Australia or with impossible jumps', () => {
    adsb.ingestNodeTrailPoints('trail01', [[NOW - 2000, 51.5, -0.1, null], [NOW - 1000, 51.501, -0.1, null]], NOW);
    expect(adsb.adsbTrailsSnapshot(NOW + 5_000).trails['trail01']).toBeUndefined();
    adsb.ingestNodeTrailPoints('trail02', [[NOW - 2000, -33.0, 151.0, null], [NOW - 1000, -31.0, 151.0, null]], NOW);
    expect(adsb.adsbTrailsSnapshot(NOW + 10_000).trails['trail02']).toBeUndefined();
    adsb.ingestNodeTrailPoints('trail03', [[NOW - 2000, -33.0, 151.0, null], [NOW - 1000, -33.001, 151.0, null]], NOW);
    expect(adsb.adsbTrailsSnapshot(NOW + 15_000).trails['trail03']).toHaveLength(2);
  });
});
