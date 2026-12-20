/**
 * Call relay hardening (Dec 2026 node review, radio H1/M1/M2):
 *   - only radio nodes may upload calls;
 *   - only an allowlist of fields reaches central rdio, one value each, no
 *     labels and no rdio aliases (closes the PF filter bypass);
 *   - a node clock more than 48 h out is replaced with the receipt time;
 *   - a per-call 4xx from central is answered 422 (agent drops it), while a
 *     relay-side 401/403 and every 5xx stay 502 (agent retries).
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';

const { fetchMock, resolveNodeToken } = vi.hoisted(() => ({
  fetchMock: vi.fn(async (_url: string, _init?: RequestInit) => new Response('Call imported successfully.', { status: 200 })),
  resolveNodeToken: vi.fn(async () => ({
    ok: true, nodeId: 'node-cccc-dddd', userId: 'u1', kind: 'radio',
    enabled: true, feedEnabled: true, installId: 'install-1',
  })),
}));

vi.mock('../../../src/config.js', async (orig) => {
  const actual = await orig<typeof import('../../../src/config.js')>();
  return {
    ...actual,
    config: { ...actual.config, RDIO_INTERNAL_URL: 'http://rdio.test', RDIO_INTERNAL_API_KEY: 'internal' },
  };
});
vi.mock('../../../src/services/auth/nodeToken.js', () => ({ resolveNodeToken }));
vi.mock('../../../src/services/nodeEvents.js', async (orig) => {
  const actual = await orig<typeof import('../../../src/services/nodeEvents.js')>();
  return { ...actual, mergeAutomaticPatch: vi.fn(async () => undefined) };
});
vi.mock('../../../src/services/nodes/registry.js', async (orig) => {
  const actual = await orig<typeof import('../../../src/services/nodes/registry.js')>();
  return { ...actual, bumpNodeCallStat: vi.fn(async () => undefined) };
});

import { parseCallDateTime } from '../../../src/api/node-ingest.js';

async function upload(fields: Array<[string, string]>) {
  const { nodeIngestRouter } = await import('../../../src/api/node-ingest.js');
  const fd = new FormData();
  for (const [k, v] of fields) fd.append(k, v);
  fd.set('audio', new File([new Uint8Array(256)], 'call.m4a', { type: 'audio/mp4' }));
  const encoded = new Response(fd);
  const type = encoded.headers.get('content-type')!;
  const body = await encoded.arrayBuffer();
  return nodeIngestRouter.request('/api/node-ingest/call-upload', {
    method: 'POST',
    body,
    headers: {
      'content-type': type,
      'content-length': String(body.byteLength),
      'X-Node-Token': 'npsn_test',
      'X-Node-Install': 'install-1',
    },
  });
}

/** The FormData the relay sent to central rdio on its last forward. */
function forwarded(): FormData {
  const call = fetchMock.mock.calls.at(-1)!;
  return call[1]!.body as FormData;
}

const nowSecs = () => String(Math.floor(Date.now() / 1000));

describe('parseCallDateTime', () => {
  it('reads unix seconds and RFC 3339', () => {
    expect(parseCallDateTime('1792000000')?.getTime()).toBe(1792000000_000);
    expect(parseCallDateTime('2026-12-20T01:02:03Z')?.toISOString()).toBe('2026-12-20T01:02:03.000Z');
  });
  it('is null for missing or garbage', () => {
    expect(parseCallDateTime(null)).toBeNull();
    expect(parseCallDateTime('yesterday')).toBeNull();
  });
});

describe('POST /api/node-ingest/call-upload hardening', () => {
  beforeEach(() => {
    fetchMock.mockClear();
    fetchMock.mockImplementation(async () => new Response('Call imported successfully.', { status: 200 }));
    vi.stubGlobal('fetch', fetchMock);
  });

  it('refuses a pager or adsb node', async () => {
    for (const kind of ['pager', 'adsb', 'poll']) {
      resolveNodeToken.mockResolvedValueOnce({
        ok: true, nodeId: 'node-pppp', userId: 'u1', kind,
        enabled: true, feedEnabled: true, installId: 'install-1',
      });
      const res = await upload([['talkgroup', '30003'], ['dateTime', nowSecs()]]);
      expect(res.status).toBe(403);
    }
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it('forwards only allowlisted fields, one value each, with the internal key', async () => {
    const res = await upload([
      ['key', 'node-key'],
      ['system', '5'],
      ['talkgroup', '30003'],
      ['talkgroup', '12001'],
      ['talkgroupId', '12002'],
      ['systemId', '99'],
      ['talkgroupLabel', 'Fake'],
      ['systemLabel', 'Fake'],
      ['dateTime', nowSecs()],
      ['source', '2019977'],
      ['somePluginHint', 'x'],
    ]);
    expect(res.status).toBe(200);
    const fd = forwarded();
    expect(fd.getAll('talkgroup')).toEqual(['30003']);
    expect(fd.get('system')).toBe('5');
    expect(fd.get('key')).toBe('internal');
    for (const k of ['talkgroupId', 'systemId', 'talkgroupLabel', 'systemLabel', 'somePluginHint']) {
      expect(fd.has(k)).toBe(false);
    }
    expect(fd.get('audio')).toBeInstanceOf(File);
  });

  it('a PF talkgroup hidden behind talkgroupId or a second value never lands as PF', async () => {
    await upload([['talkgroup', '30003'], ['talkgroup', '12001'], ['talkgroupId', '12001'], ['dateTime', nowSecs()]]);
    const fd = forwarded();
    expect(fd.getAll('talkgroup')).toEqual(['30003']);
    expect(fd.has('talkgroupId')).toBe(false);
  });

  it('replaces a dateTime more than 48 h out with the receipt time', async () => {
    const before = Date.now();
    await upload([['talkgroup', '30003'], ['dateTime', String(Math.floor(before / 1000) + 5 * 86400)]]);
    const sent = Date.parse(String(forwarded().get('dateTime')));
    expect(Math.abs(sent - before)).toBeLessThan(5_000);
  });

  it('keeps a dateTime within 48 h as sent', async () => {
    const t = String(Math.floor(Date.now() / 1000) - 3600);
    await upload([['talkgroup', '30003'], ['dateTime', t]]);
    expect(forwarded().get('dateTime')).toBe(t);
  });

  it('answers 422 for a per-call 4xx from central, 502 for 401 and 5xx', async () => {
    fetchMock.mockImplementationOnce(async () => new Response('Incomplete call data', { status: 417 }));
    expect((await upload([['talkgroup', '30003'], ['dateTime', nowSecs()]])).status).toBe(422);
    fetchMock.mockImplementationOnce(async () => new Response('Invalid API key', { status: 401 }));
    expect((await upload([['talkgroup', '30003'], ['dateTime', nowSecs()]])).status).toBe(502);
    fetchMock.mockImplementationOnce(async () => new Response('boom', { status: 500 }));
    expect((await upload([['talkgroup', '30003'], ['dateTime', nowSecs()]])).status).toBe(502);
  });
});
