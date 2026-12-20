/**
 * Enrolling rotates a node's token. Rotating from the panel always dropped the
 * agent connected with the old token; enrolling did not, so the previous
 * machine stayed online, kept taking config and commands, and failed every
 * upload until the new one connected.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { Hono } from 'hono';

vi.mock('../../../src/lib/log.js', () => ({
  log: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

const consume = vi.fn();
vi.mock('../../../src/services/auth/nodeEnrol.js', () => ({
  consumeEnrolCode: (...a: unknown[]) => consume(...a),
}));

const forceDisconnectAgent = vi.fn();
vi.mock('../../../src/services/nodes/hub.js', () => ({ hub: { forceDisconnectAgent } }));

const { nodeEnrolRouter, _resetEnrolAttempts } = await import('../../../src/api/node-enrol.js');

const app = new Hono();
app.route('/', nodeEnrolRouter);
const enrol = () =>
  app.request('/api/node-enrol', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'CF-Connecting-IP': '1.2.3.4' },
    body: JSON.stringify({ code: 'nenr_' + 'a'.repeat(32), installId: 'machine-abc1' }),
  });

beforeEach(() => {
  forceDisconnectAgent.mockClear();
  _resetEnrolAttempts();
});

describe('node enrol', () => {
  it('drops the old connection of the node, and of any node that lost the machine', async () => {
    consume.mockResolvedValue({ ok: true, nodeId: 'n1', kind: 'radio', token: 't', released: ['n-old'] });
    const res = await enrol();
    expect(res.status).toBe(200);
    expect(forceDisconnectAgent).toHaveBeenCalledWith('n1', 're-enrolled');
    expect(forceDisconnectAgent).toHaveBeenCalledWith('n-old', expect.any(String));
  });

  it('drops nothing when the code is refused', async () => {
    consume.mockResolvedValue({ ok: false, reason: 'bad_code' });
    const res = await enrol();
    expect(res.status).toBe(401);
    expect(forceDisconnectAgent).not.toHaveBeenCalled();
  });
});
