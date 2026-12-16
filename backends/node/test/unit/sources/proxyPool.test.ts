/**
 * Proxy pool: sticky rotation, benching, the per-request try limit, recheck,
 * and stats that never carry an address. fetchRaw is mocked; which proxy a
 * request went through is told by the dispatcher object the pool passed in.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { promises as fs } from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';

const { fetchRawMock } = vi.hoisted(() => ({ fetchRawMock: vi.fn() }));
vi.mock('../../../src/sources/shared/http.js', () => ({ fetchRaw: fetchRawMock }));

import { ProxyPool, parseProxyList } from '../../../src/sources/shared/proxyPool.js';

const LIST = ['http://10.9.0.1:8080', 'socks5h://10.9.0.2:1080', 'http://10.9.0.3:3128', 'socks4://10.9.0.4:1080'];
let file: string;
let pool: ProxyPool;
beforeEach(async () => {
  file = path.join(await fs.mkdtemp(path.join(os.tmpdir(), 'pp-')), 'list.txt');
  await fs.writeFile(file, `# comment\n${LIST.join('\n')}\njunk\nftp://1.2.3.4:21\n`);
  process.env['PP_TEST_FILE'] = file;
  pool = new ProxyPool({
    name: 'test',
    file: () => process.env['PP_TEST_FILE'],
    checkUrl: 'https://example.test/check',
    headers: {},
    validate: (b) => b.startsWith('['),
  });
  await pool.reload(true);
  fetchRawMock.mockReset();
  fetchRawMock.mockResolvedValue({ status: 200, text: '[]', headers: new Headers() });
});

describe('parseProxyList', () => {
  it('keeps proxy URLs with a known scheme and a port, once each', () => {
    expect(parseProxyList('http://1.2.3.4:80\nhttp://1.2.3.4:80\nsocks5h://5.6.7.8:1080\nftp://x:1\n1.2.3.4:80\n# x\n')).toEqual([
      'http://1.2.3.4:80',
      'socks5h://5.6.7.8:1080',
    ]);
  });
});

describe('ProxyPool', () => {
  it('loads the list (junk and unknown schemes dropped) and sticks with the proxy that works', async () => {
    expect(pool.stats()).toMatchObject({ configured: true, total: 4, healthy: 4, benched: 0, dead: 0 });
    const used: object[] = [];
    fetchRawMock.mockImplementation(async (_u: string, opts: { dispatcher: object }) => {
      used.push(opts.dispatcher);
      return { status: 200, text: '[]', headers: new Headers() };
    });
    await pool.fetchText('https://example.test/a');
    await pool.fetchText('https://example.test/b');
    expect(used[1]).toBe(used[0]);
  });

  it('benches a failing proxy, moves on, and stays on the one that worked', async () => {
    const used: object[] = [];
    fetchRawMock.mockImplementation(async (_u: string, opts: { dispatcher: object }) => {
      used.push(opts.dispatcher);
      if (used.length === 1) throw new Error('timeout after 30000ms');
      return { status: 200, text: '[]', headers: new Headers() };
    });
    await pool.fetchText('https://example.test/a');
    expect(pool.stats()).toMatchObject({ healthy: 3, benched: 1 });
    await pool.fetchText('https://example.test/b');
    expect(used).toHaveLength(3);
    expect(used[1]).not.toBe(used[0]);
    expect(used[2]).toBe(used[1]);
  });

  it('tries at most 3 proxies per request, then fails without naming any', async () => {
    fetchRawMock.mockImplementation(async () => {
      throw new Error('connect ECONNREFUSED 10.9.0.9:8080 via http://10.9.0.9:8080');
    });
    await expect(pool.fetchText('https://example.test/a')).rejects.toThrow(/3 proxies tried/);
    expect(fetchRawMock).toHaveBeenCalledTimes(3);
    const s = pool.stats();
    expect(s).toMatchObject({ healthy: 1, benched: 3, requests_failed: 1 });
    expect(JSON.stringify(s)).not.toMatch(/10\.9\.0\./);
  });

  it('a body the caller rejects counts as that proxy failing', async () => {
    fetchRawMock.mockResolvedValueOnce({ status: 200, text: '<html>challenge</html>', headers: new Headers() });
    fetchRawMock.mockResolvedValueOnce({ status: 200, text: '[1]', headers: new Headers() });
    await expect(pool.fetchText('https://example.test/a')).resolves.toBe('[1]');
    expect(pool.stats().benched).toBe(1);
  });

  it('recheck brings a benched proxy back once its bench has run out', async () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    try {
      fetchRawMock.mockRejectedValueOnce(new Error('timeout after 30000ms'));
      fetchRawMock.mockResolvedValue({ status: 200, text: '[]', headers: new Headers() });
      await pool.fetchText('https://example.test/a');
      expect(pool.stats().benched).toBe(1);
      await pool.recheck();
      expect(pool.stats().benched).toBe(1); // not due yet
      vi.setSystemTime(Date.now() + 31 * 60 * 1000);
      await pool.recheck();
      expect(pool.stats()).toMatchObject({ healthy: 4, benched: 0 });
      expect(pool.stats().last_recheck_age_secs).toBe(0);
    } finally {
      vi.useRealTimers();
    }
  });

  it('five failures in a row mark a proxy dead', async () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    try {
      await fs.writeFile(file, 'http://10.9.0.1:8080\n');
      await pool.reload(true);
      fetchRawMock.mockRejectedValue(new Error('HTTP 403'));
      await expect(pool.fetchText('https://example.test/a')).rejects.toThrow();
      for (let k = 0; k < 4; k++) {
        vi.setSystemTime(Date.now() + 31 * 60 * 1000);
        await pool.recheck();
      }
      expect(pool.stats()).toMatchObject({ dead: 1, healthy: 0 });
    } finally {
      vi.useRealTimers();
    }
  });

  it('is not configured without the environment variable', () => {
    const p = new ProxyPool({ name: 'x', file: () => undefined, checkUrl: 'https://e/', headers: {}, validate: () => true });
    expect(p.isConfigured()).toBe(false);
    expect(p.stats()).toMatchObject({ configured: false, total: 0 });
  });
});
