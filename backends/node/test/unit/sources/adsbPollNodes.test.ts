/**
 * Poll nodes as ADS-B rotation upstreams: each connected, switched-on poll
 * node is dealt circles like the server's own adsb.fi, its answers are
 * plausibility-checked (a node relaying impossible positions is paused), and
 * the public snapshot lists them as one aggregate, never per volunteer.
 */
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';

const fetchJsonMock = vi.fn();
const pollFetchMock = vi.fn();
let available: string[] = [];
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
  POLL_NODES_DISABLED: false,
};

vi.mock('../../../src/sources/shared/http.js', () => ({
  fetchText: vi.fn(),
  fetchJson: fetchJsonMock,
  fetchRaw: vi.fn(),
  HttpError: class extends Error {},
  parseRetryAfter: () => null,
  parseRateLimitReset: () => null,
}));
vi.mock('../../../src/config.js', () => ({ config: configMock, modeLabel: () => 'dev' }));
vi.mock('../../../src/services/nodes/pollNodes.js', () => ({
  pollNodesAvailable: () => available,
  pollNodeFetchJson: (nodeId: string, url: string) => pollFetchMock(nodeId, url),
  // Each node its own owner unless a test says otherwise.
  pollNodeOwner: (nodeId: string) => owners[nodeId] ?? `owner-of-${nodeId}`,
}));
let owners: Record<string, string> = {};

const T0 = 1_800_000_000_000;

/** One aircraft per circle, at its centre (shifted by `shift` degrees). */
async function answer(url: string, shift = 0) {
  const { CIRCLES } = await import('../../../src/sources/adsb.js');
  const nums = (url.match(/-?\d+(\.\d+)?/g) ?? []).map(Number);
  const c = CIRCLES.find((k) => nums.includes(k.lat) && nums.includes(k.lon));
  if (!c) return { ac: [] };
  const i = CIRCLES.indexOf(c);
  return { ac: [{ hex: `a0${String(i).padStart(4, '0')}`, lat: c.lat + shift, lon: c.lon, seen_pos: 1 }] };
}

async function poll() {
  const { fetchAdsbAircraft } = await import('../../../src/sources/adsb.js');
  const p = fetchAdsbAircraft();
  await vi.runAllTimersAsync();
  return p;
}

describe('adsb poll nodes', () => {
  beforeEach(async () => {
    vi.resetModules();
    fetchJsonMock.mockReset();
    pollFetchMock.mockReset();
    fetchJsonMock.mockImplementation((url: string) => answer(url));
    pollFetchMock.mockImplementation((_n: string, url: string) => answer(url));
    available = [];
    configMock.POLL_NODES_DISABLED = false;
    vi.useFakeTimers();
    vi.setSystemTime(T0);
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  it('deals circles to each poll node and folds them into one public entry', async () => {
    available = ['node-a', 'node-b'];
    const snap = await poll();
    const nodesAsked = new Set(pollFetchMock.mock.calls.map(([n]) => n));
    expect(nodesAsked).toEqual(new Set(['node-a', 'node-b']));
    // Every circle asked exactly once between the server and the two nodes.
    expect(fetchJsonMock.mock.calls.length + pollFetchMock.mock.calls.length).toBe(28);
    expect(fetchJsonMock.mock.calls.length).toBeGreaterThan(0);
    const ids = snap.upstreams.map((u) => u.id);
    expect(ids).toContain('adsb_fi');
    expect(ids).toContain('poll_nodes');
    expect(ids.some((id) => id.startsWith('poll:') || id.includes('node-a'))).toBe(false);
    const pn = snap.upstreams.find((u) => u.id === 'poll_nodes')!;
    expect(pn.circles_total).toBe(pollFetchMock.mock.calls.length);
    // Aircraft only one poll node reported are held until a second source has them.
    expect(snap.count).toBe(fetchJsonMock.mock.calls.length);
  });

  it('holds an aircraft only one poll node reports until another source confirms it', async () => {
    const { _pollConfirmForTests } = await import('../../../src/sources/adsb.js');
    const t = T0;
    expect(_pollConfirmForTests('node-a', 'f00001', t)).toBe(false);
    // The same node again: still unconfirmed (a node can't vouch for itself).
    expect(_pollConfirmForTests('node-a', 'f00001', t + 30_000)).toBe(false);
    // A second node within the window confirms it.
    expect(_pollConfirmForTests('node-b', 'f00001', t + 60_000)).toBe(true);
    // Too late: a stale report from another node doesn't count.
    expect(_pollConfirmForTests('node-a', 'f00002', t)).toBe(false);
    expect(_pollConfirmForTests('node-b', 'f00002', t + 6 * 60_000)).toBe(false);
    // With the server's own upstreams silent for minutes, a lone node is trusted.
    expect(_pollConfirmForTests('node-a', 'f00003', t + 10 * 60_000, t)).toBe(true);
  });

  it('two poll nodes of the same owner cannot confirm each other', async () => {
    const { _pollConfirmForTests } = await import('../../../src/sources/adsb.js');
    owners = { 'node-x': 'same-person', 'node-y': 'same-person' };
    try {
      expect(_pollConfirmForTests('node-x', 'f00009', T0)).toBe(false);
      expect(_pollConfirmForTests('node-y', 'f00009', T0 + 10_000)).toBe(false);
      // Someone else's node does confirm it.
      expect(_pollConfirmForTests('node-b', 'f00009', T0 + 20_000)).toBe(true);
    } finally {
      owners = {};
    }
  });

  it('never shows made-up aircraft from a lone poll node', async () => {
    available = ['node-a'];
    fetchJsonMock.mockImplementation(() => ({ ac: [] }));
    pollFetchMock.mockImplementation((_n: string, url: string) => answer(url));
    const first = await poll();
    expect(first.count).toBe(0);
    vi.setSystemTime(Date.now() + 20_000);
    const second = await poll();
    expect(second.count).toBe(0);
  });

  it('uses no poll nodes when switched off by config', async () => {
    available = ['node-a'];
    configMock.POLL_NODES_DISABLED = true;
    const snap = await poll();
    expect(pollFetchMock).not.toHaveBeenCalled();
    expect(snap.upstreams.map((u) => u.id)).not.toContain('poll_nodes');
  });

  it('drops impossible positions from a node and pauses one that keeps sending them', async () => {
    available = ['node-a'];
    await poll(); // every aircraft now known at its circle centre
    pollFetchMock.mockClear();
    fetchJsonMock.mockClear();
    // Two seconds later the node claims every aircraft moved 10 degrees.
    vi.setSystemTime(Date.now() + 2_000);
    pollFetchMock.mockImplementation((_n: string, url: string) => answer(url, 10));
    const snap = await poll();
    expect(pollFetchMock.mock.calls.length).toBeGreaterThanOrEqual(3);
    const { CIRCLES } = await import('../../../src/sources/adsb.js');
    for (const a of snap.aircraft) {
      const i = Number(a.hex.slice(2));
      expect(Math.abs(a.lat - CIRCLES[i]!.lat)).toBeLessThan(1);
    }
    // A few bad answers are not enough to pause a node (one disagreeing
    // source can't trip it); a node that keeps sending them is paused.
    for (let i = 0; i < 4; i += 1) {
      vi.setSystemTime(Date.now() + 2_000);
      await poll();
    }
    // Quarantined: the next poll deals it nothing.
    pollFetchMock.mockClear();
    vi.setSystemTime(Date.now() + 2_000);
    await poll();
    expect(pollFetchMock).not.toHaveBeenCalled();
  });
});
