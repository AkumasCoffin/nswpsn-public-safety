import { describe, it, expect, vi, beforeEach } from 'vitest';

const fetchMock = vi.fn();
vi.mock('undici', () => ({ fetch: fetchMock }));
vi.mock('../../../../src/lib/log.js', () => ({ log: { info: vi.fn(), warn: vi.fn(), error: vi.fn() } }));
vi.mock('../../../../src/config.js', () => ({
  config: { NTFY_BASE_URL: 'https://ntfy.example/', NTFY_TOKEN: 'tk_admin' },
}));
const ntfy = await import('../../../../src/services/alerts/ntfy.js');

const ok = { ok: true, status: 200, text: async () => '' };
const calls = () => fetchMock.mock.calls.map((c) => [c[1].method, c[0], JSON.parse(c[1].body)]);

beforeEach(() => fetchMock.mockReset());

describe('ntfy admin calls', () => {
  it('creates a user add-only, then grants read-only on one topic', async () => {
    fetchMock.mockResolvedValue(ok);
    await ntfy.createNtfyUser('aa_x', 'pw', 'aa-topic');
    expect(calls()).toEqual([
      ['POST', 'https://ntfy.example/v1/users', { username: 'aa_x', password: 'pw' }],
      ['POST', 'https://ntfy.example/v1/users/access', { username: 'aa_x', topic: 'aa-topic', permission: 'read-only' }],
    ]);
    expect(fetchMock.mock.calls[0]![1].headers.Authorization).toBe('Bearer tk_admin');
  });
  it('removes the user again if the grant fails', async () => {
    fetchMock
      .mockResolvedValueOnce(ok)
      .mockResolvedValueOnce({ ok: false, status: 500, text: async () => 'boom' })
      .mockResolvedValueOnce(ok);
    await expect(ntfy.createNtfyUser('aa_x', 'pw', 'aa-topic')).rejects.toThrow();
    expect(calls()[2]).toEqual(['DELETE', 'https://ntfy.example/v1/users', { username: 'aa_x' }]);
  });
  it('treats an already-deleted user as deleted', async () => {
    fetchMock.mockResolvedValue({ ok: false, status: 400, text: async () => '{"code":40031,"error":"invalid request: user does not exist"}' });
    await expect(ntfy.deleteNtfyUser('aa_x')).resolves.toBeUndefined();
  });
  it('checks a login the way the app does', async () => {
    fetchMock.mockResolvedValue({ ok: false, status: 403, text: async () => '' });
    expect(await ntfy.checkLogin('aa_x', 'pw', 'aa-topic')).toBe(403);
    expect(fetchMock.mock.calls[0]![0]).toBe('https://ntfy.example/aa-topic/auth');
    expect(fetchMock.mock.calls[0]![1].headers.Authorization).toBe(`Basic ${Buffer.from('aa_x:pw').toString('base64')}`);
    expect(ntfy.loginProblem(403)).toMatch(/access to the topic/);
    expect(ntfy.loginProblem(200)).toBeNull();
  });
  it('makes valid topic and user names', () => {
    expect(ntfy.newTopicName()).toMatch(/^[-_A-Za-z0-9]{1,64}$/);
    expect(ntfy.newNtfyUsername()).toMatch(/^[-_.+@a-zA-Z0-9]+$/);
  });
});

/**
 * ntfy's simple Actions format, as server/actions.go parses it: ';' ends an
 * action, ',' ends a term, and only the first three terms of a view/http
 * action may go without a "key=". Anything else is refused with
 * 400 "term '…' unknown" — and the whole notification with it.
 */
function ntfyActionTermsOk(header: string): boolean {
  return header.split(';').every((action) => {
    const terms = action.split(',').map((t) => t.trim());
    return terms.slice(3).every((t) => /^[-.\w]+\s*=/.test(t)) && terms.length >= 3;
  });
}

describe('ntfy action URLs', () => {
  it('percent-encodes the characters that end a term or an action', () => {
    expect(ntfy.actionUrl('https://x.example/q?a=1,2;3')).toBe('https://x.example/q?a=1%2C2%3B3');
  });
  it('keeps a map pin link to one term (offers with a location used to be refused)', async () => {
    const { mapsUrl } = await import('../../../../src/services/alerts/fleets.js');
    const url = mapsUrl({ location_lat: -33.8688, location_lng: 151.2093, location_address: '' })!;
    expect(url).not.toContain(',');
    const header = [
      `http, Accept, ${ntfy.actionUrl('https://api.example/api/fleet-jobs/respond?t=abc&a=accept')}, method=POST, clear=true`,
      `view, Map, ${url}`,
    ].join('; ');
    expect(ntfyActionTermsOk(header)).toBe(true);
    // The bug, for the record: the raw comma adds a keyless fourth term.
    expect(ntfyActionTermsOk('view, Map, https://m.example/?query=-33.8,151.2')).toBe(false);
  });
  it('sends the reception button through the same encoding', async () => {
    fetchMock.mockResolvedValue(ok);
    await ntfy.publish('aa-t', { title: 't', body: 'b', priority: 'default', tags: [], click: 'https://s.example/r?ids=1,2' });
    const actions = fetchMock.mock.calls[0]![1].headers.Actions as string;
    expect(actions).toBe('view, Open reception, https://s.example/r?ids=1%2C2');
    expect(ntfyActionTermsOk(actions)).toBe(true);
  });
});
