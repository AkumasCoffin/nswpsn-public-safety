/**
 * Pager relay hardening (Dec 2026 node review, pager H1/H2):
 *   - an address that is not 1-10 digits is never forwarded (Pagermon built
 *     SQL from it) and is acked as dropped so a queue can't wedge on it;
 *   - the node's page time is clamped to [now - 24h, now + 60s], or to 30 days
 *     back when the agent sends its clock (X-Node-Time).
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';

const { fetchMock, recordPagerEvent } = vi.hoisted(() => ({
  fetchMock: vi.fn(async (_u: string, _i?: RequestInit) => new Response('{}', { status: 200 })),
  recordPagerEvent: vi.fn(async (_e: { receivedAt: Date }) => undefined),
}));

vi.mock('../../../src/services/auth/nodeToken.js', () => ({
  resolveNodeToken: vi.fn(async () => ({
    ok: true, nodeId: 'node-pager-2222', userId: 'u1', kind: 'pager',
    enabled: true, feedEnabled: true, installId: 'install-1',
  })),
}));
vi.mock('../../../src/services/nodes/globalConfig.js', async (orig) => {
  const actual = await orig<typeof import('../../../src/services/nodes/globalConfig.js')>();
  return { ...actual, getPagerIngest: vi.fn(async () => ({ url: 'http://pagermon.test', apiKey: 'k' })) };
});
vi.mock('../../../src/services/nodeEvents.js', async (orig) => {
  const actual = await orig<typeof import('../../../src/services/nodeEvents.js')>();
  return { ...actual, recordPagerEvent };
});
vi.mock('../../../src/services/nodes/registry.js', async (orig) => {
  const actual = await orig<typeof import('../../../src/services/nodes/registry.js')>();
  return {
    ...actual,
    getNode: vi.fn(async () => ({ id: 'node-pager-2222', kind: 'pager', name: 'pager-test', state: 'NSW' })),
    bumpNodeCallStat: vi.fn(async () => undefined),
  };
});

import { clampPagerTimestamp } from '../../../src/api/node-ingest.js';

async function upload(msg: Record<string, unknown>, headers: Record<string, string> = {}) {
  const { nodeIngestRouter } = await import('../../../src/api/node-ingest.js');
  const body = JSON.stringify({ function: 0, source: 'NSWRFS', freqMhz: 148.8, ...msg });
  return nodeIngestRouter.request('/api/node-ingest/pager-upload', {
    method: 'POST',
    body,
    headers: {
      'content-type': 'application/json',
      'content-length': String(Buffer.byteLength(body)),
      'X-Node-Token': 'npsn_test',
      'X-Node-Install': 'install-1',
      ...headers,
    },
  });
}

describe('clampPagerTimestamp', () => {
  const now = Date.parse('2026-12-20T02:00:00Z');
  it('keeps a time inside the window', () => {
    expect(clampPagerTimestamp('2026-12-20T01:59:00Z', now)).toBe('2026-12-20T01:59:00.000Z');
    expect(clampPagerTimestamp('2026-12-19T03:00:00Z', now)).toBe('2026-12-19T03:00:00.000Z');
  });
  it('replaces future, very old and garbage times with now', () => {
    for (const ts of ['2026-12-20T02:05:00Z', '2030-01-01T00:00:00Z', '2026-12-18T00:00:00Z', 'garbage', undefined]) {
      expect(clampPagerTimestamp(ts, now)).toBe('2026-12-20T02:00:00.000Z');
    }
  });
  it('keeps the time of an old backlog when the node clock is known to be right', () => {
    expect(clampPagerTimestamp('2026-12-17T00:00:00Z', now, now - 2_000)).toBe('2026-12-17T00:00:00.000Z');
    expect(clampPagerTimestamp('2026-10-01T00:00:00Z', now, now)).toBe('2026-12-20T02:00:00.000Z');
  });
  it('corrects a node clock that is out', () => {
    // Clock three days slow, page an hour old by it.
    const agentNow = now - 3 * 86_400_000;
    expect(clampPagerTimestamp('2026-12-17T01:00:00Z', now, agentNow)).toBe('2026-12-20T01:00:00.000Z');
    expect(clampPagerTimestamp('2026-12-20T01:59:00Z', now, NaN)).toBe('2026-12-20T01:59:00.000Z');
  });
});

describe('POST /api/node-ingest/pager-upload hardening', () => {
  beforeEach(() => {
    fetchMock.mockClear();
    recordPagerEvent.mockClear();
    vi.stubGlobal('fetch', fetchMock);
  });

  it('drops a non-digit address without forwarding or storing it', async () => {
    for (const address of ['" OR id=2 OR "', '12a4', '123456789012', ' ']) {
      const res = await upload({ address, message: 'FIRE CALL' });
      expect(res.status).toBe(200);
      expect(await res.json()).toMatchObject({ ok: true });
    }
    expect(fetchMock).not.toHaveBeenCalled();
    expect(recordPagerEvent).not.toHaveBeenCalled();
  });

  it('stores and forwards a days-old backlog page under its own time', async () => {
    const t = Math.floor(Date.now() / 1000) - 3 * 86_400;
    const res = await upload(
      { address: '1418811', message: 'FIRE CALL AT TEST ST', timestamp: new Date(t * 1000).toISOString() },
      { 'X-Node-Time': new Date().toISOString() },
    );
    expect(res.status).toBe(200);
    expect(recordPagerEvent.mock.calls[0]![0].receivedAt.getTime()).toBe(t * 1000);
    expect(new URLSearchParams(String(fetchMock.mock.calls[0]![1]!.body)).get('datetime')).toBe(String(t));
  });

  it('forwards a digit address with a future time rewritten to now', async () => {
    const before = Date.now();
    const res = await upload({ address: '1418811', message: 'FIRE CALL AT TEST ST', timestamp: '2031-01-01T00:00:00Z' });
    expect(res.status).toBe(200);
    expect(fetchMock).toHaveBeenCalledTimes(1);
    const stored = recordPagerEvent.mock.calls[0]![0].receivedAt.getTime();
    expect(Math.abs(stored - before)).toBeLessThan(5_000);
    const sent = new URLSearchParams(String(fetchMock.mock.calls[0]![1]!.body));
    expect(sent.get('address')).toBe('1418811');
    expect(sent.get('datetime')).not.toContain('2031');
  });
});
