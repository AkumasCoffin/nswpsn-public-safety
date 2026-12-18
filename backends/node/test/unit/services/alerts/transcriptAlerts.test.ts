/**
 * The transcript alert loop: baseline on start, talkgroup filter, spike
 * mode, per-talkgroup cooldown, per-minute cap and the role gate.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';

const rdioQuery = vi.fn();
const fetchMock = vi.fn(async (_url: string, _init?: unknown) => ({ ok: true, status: 200, text: async () => '' }));
const hasRoleMock = vi.fn(async (_u: string, _r: readonly string[]) => true);
const createJobMock = vi.fn(async (_n: unknown) => 1);
const sweepMock = vi.fn(async () => undefined);
const cfg = {
  subscribers: [] as unknown[],
  fleetPresets: [] as unknown[],
  vocab: [['mva', 'motor vehicle accident']],
  presets: [
    { key: 'crash', label: 'Crash / MVA', description: '', phrases: ['mva'], sort: 0, enabled: true },
  ],
  settings: null as null | Record<string, unknown>,
};

vi.mock('undici', () => ({ fetch: fetchMock }));
vi.mock('../../../../src/lib/log.js', () => ({
  log: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));
vi.mock('../../../../src/services/rdio.js', () => ({
  getRdioPool: vi.fn(async () => ({ query: rdioQuery })),
  isRdioConfigured: () => true,
  RDIO_CALLS_FROM: '"rdioScannerCalls"',
  RDIO_TRANSCRIPT: '"transcript"',
}));
vi.mock('../../../../src/services/auth/roles.js', () => ({ hasRole: hasRoleMock }));
vi.mock('../../../../src/services/talkgroupCatalog.js', () => ({
  talkgroupCatalog: vi.fn(async () => ({
    labels: new Map([[100, 'Sydney North Fire']]),
    shortLabels: new Map([[100, 'SYD N']]),
  })),
}));
vi.mock('../../../../src/services/alerts/store.js', () => ({
  loadAlertConfig: vi.fn(async () => ({ ...cfg })),
  markSent: vi.fn(async () => undefined),
}));
vi.mock('../../../../src/services/alerts/fleets.js', () => ({
  createJob: createJobMock,
  sweepExpiredJobs: sweepMock,
}));
vi.mock('../../../../src/config.js', () => ({
  config: {
    NTFY_BASE_URL: 'https://ntfy.example',
    NTFY_TOKEN: 'tk_admin',
    RDIO_CALL_URL_BASE: 'https://rdio.example/?call=',
    SUMMARY_TZ: 'Australia/Sydney',
    ALERTS_WINDOW_MIN: 10,
    ALERTS_SPIKE_MIN: 3,
    ALERTS_SPIKE_WINDOW_MIN: 5,
    ALERTS_SPIKE_RATIO: 3,
    ALERTS_SPIKE_BASELINE_MIN: 60,
    ALERTS_SPIKE_WARMUP_MIN: 30,
    ALERTS_COOLDOWN_MIN: 2,
    ALERTS_MAX_PER_MIN: 2,
    ALERTS_MAX_PER_TICK: 100,
  },
}));

const mod = await import('../../../../src/services/alerts/transcriptAlerts.js');

const nowSecs = () => Date.now() / 1000;
function row(id: number, talkgroup: number, transcript: string, agoSecs = 10) {
  return { id, system: 1, talkgroup, ts: nowSecs() - agoSecs, transcript };
}
function sub(over: Record<string, unknown> = {}) {
  return {
    user_id: 'u1',
    ntfy_user: 'aa_u1',
    topic: 'aa-topic1',
    enabled: true,
    mode: 'any',
    presets: ['crash'],
    talkgroups: [],
    keywords: [],
    created_at: '',
    last_sent_at: null,
    ...over,
  };
}
async function tick(rows: ReturnType<typeof row>[]) {
  rdioQuery.mockResolvedValueOnce({ rows });
  await mod.runTranscriptAlertsOnce();
}
const pushedTopics = () => fetchMock.mock.calls.map((c) => String(c[0]));

beforeEach(() => {
  mod._resetTranscriptAlertsForTests();
  rdioQuery.mockReset();
  fetchMock.mockClear();
  hasRoleMock.mockReset();
  hasRoleMock.mockResolvedValue(true);
  cfg.subscribers = [sub()];
  cfg.fleetPresets = [];
  cfg.settings = null;
  createJobMock.mockClear();
  sweepMock.mockClear();
});

describe('spike detection', () => {
  const P = { windowMin: 5, min: 3, ratio: 3, baselineMin: 60, warmupMin: 30 };
  const now = 1_800_000_000;
  const rx = (id: number, tg: number, minsAgo: number) => ({ id, system: 1, talkgroup: tg, ts: now - minsAgo * 60, transcript: 'x' });

  it('a usually quiet talkgroup spikes on the floor alone', () => {
    mod._setObservedSinceForTests(now - 3 * 3600);
    mod.recordReceptions([rx(1, 100, 1), rx(2, 100, 2), rx(3, 100, 3)], now, P);
    expect(mod.spikingTalkgroups(now, P).has(100)).toBe(true);
  });

  it('a busy talkgroup needs three times its usual rate', () => {
    mod._setObservedSinceForTests(now - 3 * 3600);
    // Usual: 2 receptions every 5 minutes over the hour before (24 in 60 min).
    const base = Array.from({ length: 24 }, (_, i) => rx(100 + i, 200, 6 + i * 2.4));
    mod.recordReceptions(base, now, P);
    mod.recordReceptions([rx(1, 200, 1), rx(2, 200, 2), rx(3, 200, 3), rx(4, 200, 4)], now, P);
    expect(mod.spikingTalkgroups(now, P).has(200)).toBe(false); // 4 < 3 x 2
    mod.recordReceptions([rx(5, 200, 1), rx(6, 200, 2)], now, P);
    expect(mod.spikingTalkgroups(now, P).has(200)).toBe(true); // 6 >= 6
  });

  it('only applies the floor while warming up after a restart', () => {
    mod._setObservedSinceForTests(now - 15 * 60);
    const base = Array.from({ length: 20 }, (_, i) => rx(100 + i, 300, 6 + i * 0.2));
    mod.recordReceptions(base, now, P);
    mod.recordReceptions([rx(1, 300, 1), rx(2, 300, 2), rx(3, 300, 3)], now, P);
    expect(mod.spikingTalkgroups(now, P).has(300)).toBe(true);
  });
});

describe('fleet presets in the loop', () => {
  const fleetPreset = (over: Record<string, unknown> = {}) => ({
    id: 7, fleet_id: 3, name: 'North shore', mode: 'any', presets: ['crash'], keywords: [], talkgroups: [100], ...over,
  });

  it('turns a fleet preset match into a job, not a push, without a role check', async () => {
    cfg.subscribers = [];
    cfg.fleetPresets = [fleetPreset()];
    hasRoleMock.mockResolvedValue(false);
    await tick([]);
    await tick([row(5, 100, 'MVA Pacific Hwy'), row(6, 200, 'mva elsewhere')]);
    expect(fetchMock).not.toHaveBeenCalled();
    expect(createJobMock).toHaveBeenCalledTimes(1);
    const n = createJobMock.mock.calls[0]![0] as Record<string, unknown>;
    expect(n).toMatchObject({ fleetId: 3, presetId: 7, presetName: 'North shore', talkgroup: 100, labels: ['Crash / MVA'] });
    expect((n['receptions'] as unknown[]).length).toBe(1);
  });

  it('applies the cooldown to fleet jobs too', async () => {
    cfg.subscribers = [];
    cfg.fleetPresets = [fleetPreset()];
    await tick([]);
    await tick([row(5, 100, 'mva')]);
    await tick([row(5, 100, 'mva'), row(6, 100, 'another mva')]);
    expect(createJobMock).toHaveBeenCalledTimes(1);
  });

  it('skips a fleet preset with nobody available or on duty', async () => {
    cfg.subscribers = [];
    cfg.fleetPresets = [fleetPreset({ active: false })];
    await tick([]);
    await tick([row(5, 100, 'MVA Pacific Hwy')]);
    expect(createJobMock).not.toHaveBeenCalled();
  });

  it('sweeps expired jobs every tick', async () => {
    await tick([]);
    await tick([]);
    expect(sweepMock).toHaveBeenCalledTimes(2);
  });
});

describe('transcript alerts loop', () => {
  it('never pushes what was already there at start', async () => {
    await tick([row(1, 100, 'MVA on the highway')]);
    expect(fetchMock).not.toHaveBeenCalled();
    await tick([row(1, 100, 'MVA on the highway')]);
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it('pushes a new matching reception to the subscriber topic', async () => {
    await tick([]);
    await tick([row(5, 100, 'motor vehicle accident, Pacific Hwy')]);
    expect(pushedTopics()).toEqual(['https://ntfy.example/aa-topic1']);
    const init = fetchMock.mock.calls[0]![1] as { headers: Record<string, string>; body: string };
    expect(init.headers.Authorization).toBe('Bearer tk_admin');
    expect(init.headers.Title).toContain('Crash / MVA');
    expect(init.headers.Title).toContain('Sydney North Fire');
    expect(init.body).toContain('TG 100');
  });

  it('respects the talkgroup filter', async () => {
    cfg.subscribers = [sub({ talkgroups: [200] })];
    await tick([]);
    await tick([row(5, 100, 'mva')]);
    expect(fetchMock).not.toHaveBeenCalled();
    await tick([row(5, 100, 'mva'), row(6, 200, 'mva')]);
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });

  it('skips users without the role', async () => {
    hasRoleMock.mockResolvedValue(false);
    await tick([]);
    await tick([row(5, 100, 'mva')]);
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it('spike mode (before the baseline is learnt) waits for the floor of receptions', async () => {
    cfg.subscribers = [sub({ mode: 'spike' })];
    await tick([]);
    await tick([row(5, 100, 'mva')]);
    expect(fetchMock).not.toHaveBeenCalled();
    await tick([row(5, 100, 'mva'), row(6, 100, 'copy that'), row(7, 100, 'on scene')]);
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });

  it('batches a talkgroup and holds the next hit for the cooldown', async () => {
    await tick([]);
    await tick([row(5, 100, 'mva'), row(6, 100, 'second mva')]);
    expect(fetchMock).toHaveBeenCalledTimes(1);
    await tick([row(5, 100, 'mva'), row(6, 100, 'second mva'), row(7, 100, 'another mva')]);
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });

  it('mentions during the cooldown are absorbed, not pushed when it ends', async () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    try {
      const t0 = Date.now();
      await tick([]);
      await tick([row(5, 100, 'mva')]);
      expect(fetchMock).toHaveBeenCalledTimes(1);
      vi.setSystemTime(t0 + 60_000);
      await tick([row(5, 100, 'mva', 70), row(6, 100, 'still at the mva', 5)]);
      expect(fetchMock).toHaveBeenCalledTimes(1);
      // cooldown (2 min in this test config) has passed: the absorbed one stays quiet
      vi.setSystemTime(t0 + 3 * 60_000);
      await tick([row(5, 100, 'mva', 190), row(6, 100, 'still at the mva', 125)]);
      expect(fetchMock).toHaveBeenCalledTimes(1);
      // a new mention after it does alert
      await tick([row(5, 100, 'mva', 190), row(6, 100, 'still at the mva', 125), row(7, 100, 'new mva', 5)]);
      expect(fetchMock).toHaveBeenCalledTimes(2);
    } finally {
      vi.useRealTimers();
    }
  });

  it('staff can lengthen the cooldown', async () => {
    cfg.settings = { negators: [], negation_window: 3, cancel_phrases: [], cooldown_min: 30 };
    vi.useFakeTimers({ toFake: ['Date'] });
    try {
      const t0 = Date.now();
      await tick([]);
      await tick([row(5, 100, 'mva')]);
      vi.setSystemTime(t0 + 10 * 60_000);
      await tick([row(7, 100, 'new mva', 5)]);
      expect(fetchMock).toHaveBeenCalledTimes(1);
      expect(mod.cooldownMin(cfg as never)).toBe(30);
    } finally {
      vi.useRealTimers();
    }
  });

  it('cooldown is per keyword: a different keyword on the same talkgroup still pushes', async () => {
    cfg.subscribers = [sub({ keywords: [{ keyword: 'tilt tray', exact: false }] })];
    await tick([]);
    await tick([row(5, 100, 'mva')]);
    expect(fetchMock).toHaveBeenCalledTimes(1);
    await tick([row(5, 100, 'mva'), row(6, 100, 'mva again')]);
    expect(fetchMock).toHaveBeenCalledTimes(1);
    await tick([row(5, 100, 'mva'), row(6, 100, 'mva again'), row(7, 100, 'need a tilt tray')]);
    expect(fetchMock).toHaveBeenCalledTimes(2);
    const init = fetchMock.mock.calls[1]![1] as { headers: Record<string, string> };
    expect(init.headers.Title).toContain('tilt tray');
    expect(init.headers.Title).not.toContain('Crash');
  });

  it('changing keywords does not replay receptions already in the window', async () => {
    cfg.subscribers = [sub({ presets: [] , keywords: [{ keyword: 'tilt tray', exact: false }] })];
    await tick([]);
    await tick([row(5, 100, 'mva on the m5')]);
    expect(fetchMock).not.toHaveBeenCalled();
    cfg.subscribers = [sub({ presets: ['crash'] })];
    await tick([row(5, 100, 'mva on the m5')]);
    expect(fetchMock).not.toHaveBeenCalled();
    await tick([row(5, 100, 'mva on the m5'), row(6, 100, 'second mva')]);
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });

  it('escapes markdown in transcripts', () => {
    expect(mod.mdEscape('[click](http://x) *bold*')).toBe('\\[click\\]\\(http://x\\) \\*bold\\*');
  });

  it('caps pushes per user per minute', async () => {
    await tick([]);
    await tick([row(5, 100, 'mva'), row(6, 101, 'mva'), row(7, 102, 'mva')]);
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });

  it('a false alarm does not push', async () => {
    await tick([]);
    await tick([row(5, 100, 'mva, false alarm')]);
    expect(fetchMock).not.toHaveBeenCalled();
  });
});
