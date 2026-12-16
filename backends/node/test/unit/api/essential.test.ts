/**
 * Essential Energy outages on their /api/ paths — this site's and the bot's,
 * not on /api/v1/ (an API key reads /api/v1/outages).
 *
 * /outages/raw reads both of Essential Energy's feeds on the request: one
 * failing leaves what the other gave; both failing is an empty 200, as it
 * always has been. Checked byte for byte.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { Hono } from 'hono';
import { liveStore } from '../../../src/store/live.js';
import { parseEssentialJson, parseLocalities, _resetEssentialLocalitiesForTests } from '../../../src/sources/essential.js';

// Hoisted: the static import of sources/essential.js above loads the mocked
// module before this file's own top-level code runs.
const { fetchTextMock, fetchJsonMock, fetchRawMock } = vi.hoisted(() => ({ fetchTextMock: vi.fn(), fetchJsonMock: vi.fn(), fetchRawMock: vi.fn() }));

vi.mock('../../../src/sources/shared/http.js', () => ({
  fetchJson: fetchJsonMock,
  fetchText: fetchTextMock,
  fetchRaw: fetchRawMock,
  HttpError: class extends Error {},
}));

async function app() {
  const { essentialRouter } = await import('../../../src/api/essential.js');
  const { notFound, onError } = await import('../../../src/api/v1/respond.js');
  const a = new Hono();
  a.route('/', essentialRouter);
  a.notFound(notFound);
  a.onError(onError);
  return a;
}

async function get(a: Hono, path: string) {
  const res = await a.request(path);
  return { status: res.status, type: res.headers.get('content-type'), text: await res.text() };
}

// Essential Energy's JSON feed (trimmed): one unplanned outage, one planned over an area.
const RECORDS = [
  {
    incidentId: 'INCD-1-r', outageType: 'Unplanned', subType: 'SP', status: 'Current', reason: 'Storm damage',
    startTime: '2026-10-28T14:30:00+11:00', endTime: null, estimatedRestoreTime: '2026-10-28T17:00:00+11:00',
    lastUpdated: '2026-10-28T14:35:00+11:00', customersAffected: 42, additionalInfo: null, link: null,
    stormLevel: 'Normal', coordinates: [[147.367, -35.108]],
  },
  {
    incidentId: 'INCD-2-p', outageType: 'Planned', subType: 'HVN', status: 'Current', reason: 'Maintenance',
    startTime: '2026-10-30T08:00:00+11:00', endTime: null, estimatedRestoreTime: null,
    lastUpdated: null, customersAffected: 5, additionalInfo: null, link: null,
    stormLevel: 'Normal', coordinates: [[148.6, -32.2], [148.61, -32.2], [148.61, -32.25]],
  },
];
const LOCATIONS_TXT = '-35.108,147.367|Wagga Wagga, Wagga Wagga City\n-32.243,148.601|Dubbo, Dubbo Regional\n';
const LOCALITIES = parseLocalities(LOCATIONS_TXT);

const CURRENT = parseEssentialJson(RECORDS, 'current', LOCALITIES);
const FUTURE = parseEssentialJson(RECORDS, 'future', LOCALITIES);
const sum = (xs: Array<{ customersAffected: number }>) => xs.reduce((n, o) => n + o.customersAffected, 0);
const list = (xs: typeof CURRENT) => ({ outages: xs, count: xs.length, totalCustomersAffected: sum(xs) });

beforeEach(() => {
  fetchTextMock.mockReset();
  fetchJsonMock.mockReset();
  fetchTextMock.mockResolvedValue(LOCATIONS_TXT);
  _resetEssentialLocalitiesForTests();
  liveStore.set('essential_current', CURRENT);
  liveStore.set('essential_future', FUTURE);
});

describe('/essential/outages', () => {
  it("answers the bot's query (feed=current&type=unplanned)", async () => {
    const a = await app();
    const outages = CURRENT.filter((o) => o.outageType === 'unplanned');
    const want = { outages, count: 1, planned: 0, unplanned: 1, future: 0, totalCustomersAffected: 42 };
    const p = '/api/essential/outages?feed=current&type=unplanned';
    expect(await get(a, p)).toEqual({ status: 200, type: 'application/json', text: JSON.stringify(want) });
  });

  it('answers both feeds with counts when not narrowed, and ignores values it does not know', async () => {
    const a = await app();
    const all = [...CURRENT, ...FUTURE];
    const want = { outages: all, count: 4, planned: 2, unplanned: 2, future: 2, totalCustomersAffected: 94 };
    for (const q of ['', '?feed=junk&type=junk&lite=yes', '?feed=&type=']) {
      expect(await get(a, '/api/essential/outages' + q), q).toEqual({ status: 200, type: 'application/json', text: JSON.stringify(want) });
    }
  });

  it('reads feed and type in any case, and the first of a repeated value', async () => {
    const a = await app();
    const outages = FUTURE.filter((o) => o.outageType === 'planned');
    const want = { outages, count: 1, planned: 1, unplanned: 0, future: 1, totalCustomersAffected: 5 };
    const p = '/api/essential/outages?feed=FUTURE&type=Planned&feed=current';
    expect((await get(a, p)).text).toBe(JSON.stringify(want));
  });

  it('lite=1 leaves out the polygons', async () => {
    const a = await app();
    const res = JSON.parse((await get(a, '/api/essential/outages?lite=1')).text);
    expect(res.count).toBe(4);
    for (const o of res.outages) expect(o).not.toHaveProperty('polygon');
    const full = JSON.parse((await get(a, '/api/essential/outages?lite=0')).text);
    expect(full.outages[1].polygon).toHaveLength(4);
  });
});

describe('the other lists', () => {
  it('answers each list', async () => {
    const a = await app();
    const want: Record<string, unknown> = {
      '/api/essential/planned': list([...CURRENT, ...FUTURE].filter((o) => o.outageType === 'planned')),
      '/api/essential/future': list(FUTURE),
      '/api/essential/outages/future': list(FUTURE),
      '/api/essential/outages/current': list(CURRENT),
    };
    for (const [p, body] of Object.entries(want)) {
      expect(await get(a, p), p).toEqual({ status: 200, type: 'application/json', text: JSON.stringify(body) });
    }
  });

  it('empty lists before the first poll', async () => {
    liveStore.delete('essential_current');
    liveStore.delete('essential_future');
    const a = await app();
    const empty = '{"outages":[],"count":0,"totalCustomersAffected":0}';
    for (const p of ['/api/essential/planned', '/api/essential/future', '/api/essential/outages/current']) {
      expect((await get(a, p)).text, p).toBe(empty);
    }
  });
});

describe('/essential/outages/raw', () => {
  const feeds = (current: () => Promise<string>, future: () => Promise<string>) =>
    fetchTextMock.mockImplementation((url: string) =>
      url.includes('locations-api') ? Promise.resolve(LOCATIONS_TXT) : url.includes('/current') ? current() : future(),
    );
  const json = () => Promise.resolve(JSON.stringify(RECORDS));
  const down = () => Promise.reject(new Error('HTTP 503'));

  it('reads both feeds on the request', async () => {
    feeds(json, json);
    const a = await app();
    const want = JSON.stringify([...CURRENT, ...FUTURE]);
    expect(await get(a, '/api/essential/outages/raw')).toEqual({ status: 200, type: 'application/json', text: want });
    const feedCalls = fetchTextMock.mock.calls.filter(([u]) => String(u).includes('/api/outagedata/'));
    expect(feedCalls).toHaveLength(2);
    // The map's own cache-buster rides along.
    expect(String(feedCalls[0]![0])).toMatch(/\/api\/outagedata\/current\?v=\d+$/);
  });

  it('when one feed cannot be read, answers what the other gave', async () => {
    const a = await app();
    feeds(down, json);
    expect((await get(a, '/api/essential/outages/raw')).text).toBe(JSON.stringify(FUTURE));
    feeds(json, down);
    expect((await get(a, '/api/essential/outages/raw')).text).toBe(JSON.stringify(CURRENT));
  });

  it('when neither can be read: an empty 200', async () => {
    feeds(down, down);
    const a = await app();
    expect(await get(a, '/api/essential/outages/raw')).toEqual({ status: 200, type: 'application/json', text: '[]' });
  });
});

describe('through the proxy pool', () => {
  it('when direct requests are refused and ESSENTIAL_PROXY_FILE is set, reads the feeds through a proxy', async () => {
    const { promises: fs } = await import('node:fs');
    const os = await import('node:os');
    const path = await import('node:path');
    const file = path.join(await fs.mkdtemp(path.join(os.tmpdir(), 'ee-')), 'proxies.txt');
    await fs.writeFile(file, 'http://10.9.0.1:8080\n');
    const { config } = await import('../../../src/config.js');
    (config as { ESSENTIAL_PROXY_FILE?: string }).ESSENTIAL_PROXY_FILE = file;
    try {
      fetchTextMock.mockRejectedValue(new Error('HTTP 403'));
      fetchRawMock.mockImplementation(async (url: string) => ({
        status: 200,
        text: url.includes('locations-api') ? LOCATIONS_TXT : JSON.stringify(RECORDS),
        headers: new Headers(),
      }));
      const a = await app();
      const res = await get(a, '/api/essential/outages/raw');
      expect(res.text).toBe(JSON.stringify([...CURRENT, ...FUTURE]));
      // Direct was tried once (then left for an hour); the rest went through the pool.
      expect(fetchTextMock).toHaveBeenCalledTimes(1);
      expect(fetchRawMock.mock.calls.every(([, o]) => (o as { dispatcher?: unknown }).dispatcher)).toBe(true);
      const { essentialProxyStats } = await import('../../../src/sources/essential.js');
      expect(essentialProxyStats()).toMatchObject({ configured: true, direct_ok: false, total: 1, healthy: 1 });
    } finally {
      delete (config as { ESSENTIAL_PROXY_FILE?: string }).ESSENTIAL_PROXY_FILE;
    }
  });
});
