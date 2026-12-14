/**
 * The transcript alert loop: baseline on start, talkgroup filter, sustained
 * mode, per-talkgroup cooldown, per-minute cap and the role gate.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';

const rdioQuery = vi.fn();
const fetchMock = vi.fn(async (_url: string, _init?: unknown) => ({ ok: true, status: 200, text: async () => '' }));
const hasRoleMock = vi.fn(async (_u: string, _r: readonly string[]) => true);
const cfg = {
  subscribers: [] as unknown[],
  vocab: [['mva', 'motor vehicle accident']],
  presets: [
    { key: 'crash', label: 'Crash / MVA', description: '', phrases: ['mva'], sort: 0, enabled: true },
  ],
  settings: null,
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
vi.mock('../../../../src/config.js', () => ({
  config: {
    NTFY_BASE_URL: 'https://ntfy.example',
    NTFY_TOKEN: 'tk_admin',
    RDIO_CALL_URL_BASE: 'https://rdio.example/?call=',
    SUMMARY_TZ: 'Australia/Sydney',
    ALERTS_WINDOW_MIN: 10,
    ALERTS_SUSTAINED_MIN: 3,
    ALERTS_SUSTAINED_WINDOW_MIN: 5,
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

  it('sustained mode waits for enough receptions on the talkgroup', async () => {
    cfg.subscribers = [sub({ mode: 'sustained' })];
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
