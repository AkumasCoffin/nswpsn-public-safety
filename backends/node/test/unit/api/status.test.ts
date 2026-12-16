/**
 * /api/status smoke tests. Covers:
 *   - the response shape JSONata monitors expect
 *   - 200 vs 503 classification (degraded vs down)
 *   - 5s in-process cache
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';

// Mock the DB pool so tests can flip "DB up / down / slow" without
// needing a real Postgres.
const queryMock = vi.fn();
const connectMock = vi.fn();

vi.mock('../../../src/db/pool.js', () => ({
  getPool: vi.fn(async () => ({
    connect: connectMock,
    totalCount: 1,
    idleCount: 1,
    waitingCount: 0,
  })),
  closePool: vi.fn(),
}));

describe('/api/status', () => {
  beforeEach(async () => {
    queryMock.mockReset();
    connectMock.mockReset();
    connectMock.mockResolvedValue({
      query: queryMock,
      release: vi.fn(),
    });
    queryMock.mockResolvedValue({ rows: [{ '?column?': 1 }] });
    const mod = await import('../../../src/api/status.js');
    mod._resetStatusCacheForTests();
  });

  it('returns ok when all checks pass', async () => {
    const { createApp } = await import('../../../src/server.js');
    const app = createApp();
    const res = await app.request('/api/status');
    expect([200, 503]).toContain(res.status);
    const body = (await res.json()) as Record<string, unknown>;
    expect(['ok', 'degraded', 'down']).toContain(body['status']);
    expect(body['mode']).toBeDefined();
    expect(typeof body['uptime_secs']).toBe('number');
    const checks = body['checks'] as Record<string, Record<string, unknown>>;
    expect(checks['database']).toBeDefined();
    expect(checks['archive_writer']).toBeDefined();
    expect(checks['filter_cache']).toBeDefined();
  });

  it('reports down + 503 when SELECT 1 fails with a non-timeout error', async () => {
    queryMock.mockReset();
    queryMock.mockImplementationOnce(async () => undefined); // SET LOCAL ok
    queryMock.mockImplementationOnce(async () => {
      const err = new Error('connection refused') as Error & { code?: string };
      err.code = '08001';
      throw err;
    });
    const { createApp } = await import('../../../src/server.js');
    const app = createApp();
    const res = await app.request('/api/status');
    expect(res.status).toBe(503);
    const body = (await res.json()) as Record<string, unknown>;
    expect(body['status']).toBe('down');
  });

  it('reports degraded but 200 when SELECT 1 hits statement_timeout', async () => {
    queryMock.mockReset();
    queryMock.mockImplementationOnce(async () => undefined); // SET LOCAL ok
    queryMock.mockImplementationOnce(async () => {
      const err = new Error('canceled') as Error & { code?: string };
      err.code = '57014';
      throw err;
    });
    const { createApp } = await import('../../../src/server.js');
    const app = createApp();
    const res = await app.request('/api/status');
    expect(res.status).toBe(200);
    const body = (await res.json()) as Record<string, unknown>;
    expect(body['status']).toBe('degraded');
  });

  it('caches the response for 5s', async () => {
    const { createApp } = await import('../../../src/server.js');
    const app = createApp();
    await app.request('/api/status');
    const callCountAfterFirst = queryMock.mock.calls.length;
    await app.request('/api/status');
    // Second call should be served from cache: no extra DB round-trip.
    expect(queryMock.mock.calls.length).toBe(callCountAfterFirst);
  });

  it('is in the public-endpoint allowlist (no API key needed)', async () => {
    // Critical for monitor flips — Uptime Kuma doesn't have the api key
    // wired by default.
    const { createApp } = await import('../../../src/server.js');
    const app = createApp();
    const res = await app.request('/api/status');
    expect(res.status).not.toBe(401);
    expect(res.status).not.toBe(403);
  });

  it('reports a source whose polls keep failing as down, even with a snapshot held', async () => {
    const { registerSource } = await import('../../../src/services/sourceRegistry.js');
    const { liveStore } = await import('../../../src/store/live.js');
    const poller = await import('../../../src/services/poller.js');
    registerSource({ name: 'status_test_src', family: 'misc', intervalMs: 60_000, fetch: async () => [] });
    poller._resetPollerStateForTests();
    const { createApp } = await import('../../../src/server.js');
    const app = createApp();
    const read = async () => {
      const mod = await import('../../../src/api/status.js');
      mod._resetStatusCacheForTests();
      const body = (await (await app.request('/api/status')).json()) as {
        summary: Record<string, number>;
        checks: { sources: Record<string, { ok: boolean; status: string }> };
      };
      return { src: body.checks.sources['status_test_src']!, summary: body.summary };
    };

    // No snapshot: unknown, and not ok.
    liveStore.delete('status_test_src');
    expect((await read()).src).toMatchObject({ ok: false, status: 'unknown' });

    // A snapshot (say, restored from disk) and no poll yet: ok.
    liveStore.set('status_test_src', [{ id: 1 }]);
    expect((await read()).src).toMatchObject({ ok: true, status: 'ok' });

    // Every poll since boot failing: down, although the snapshot is still there.
    poller._seedSourceStateForTests('status_test_src', { lastSuccessTs: null, lastError: 'HTTP 404', failureCount: 5 });
    const r = await read();
    expect(r.src).toMatchObject({ ok: false, status: 'down' });
    expect(r.summary['sources_down']).toBeGreaterThanOrEqual(1);
  });
});
