/**
 * Two owner actions that reach past the owner's own screen.
 *
 * Deleting a node now goes through the coordinated delete staff use, so an
 * online agent wipes its credentials before the row goes. Changing a pager
 * node's state re-routes its pages to another state's Pagermon, so staff are
 * told when an owner does it.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { Hono } from 'hono';

const OWNER = 'user-owner';
const PAGER = { id: 'node-pager-1', name: 'pager-1', kind: 'pager', user_id: OWNER, state: 'NSW', lga: 'Sydney' };
const OTHER = { ...PAGER, id: 'node-pager-2', user_id: 'someone-else' };
const NODES: Record<string, Record<string, unknown>> = { [PAGER.id]: PAGER, [OTHER.id]: OTHER };

vi.mock('../../../src/db/pool.js', () => ({
  getPool: vi.fn(() => Promise.resolve({ query: vi.fn(async () => ({ rows: [] })) })),
  closePool: vi.fn(),
}));

vi.mock('../../../src/services/nodes/registry.js', async (orig) => {
  const actual = await orig<typeof import('../../../src/services/nodes/registry.js')>();
  return {
    ...actual,
    getNode: vi.fn((id: string) => Promise.resolve(NODES[id] ?? null)),
    setNodeLocation: vi.fn((id: string, loc: Record<string, unknown>) => Promise.resolve({ ...NODES[id], ...loc })),
  };
});

vi.mock('../../../src/services/auth/roles.js', async (orig) => {
  const actual = await orig<typeof import('../../../src/services/auth/roles.js')>();
  return { ...actual, hasRole: vi.fn(() => Promise.resolve(true)) };
});

vi.mock('../../../src/services/auth/supabaseJwt.js', async (orig) => {
  const actual = await orig<typeof import('../../../src/services/auth/supabaseJwt.js')>();
  return {
    ...actual,
    requireSupabaseJwt: async (_c: unknown, next: () => Promise<void>) => { await next(); },
  };
});

vi.mock('../../../src/services/nodes/configPush.js', () => ({ pushConfigToNode: vi.fn(async () => undefined) }));

const notifyStaff = vi.fn();
vi.mock('../../../src/services/staffNotify.js', async (orig) => {
  const actual = await orig<typeof import('../../../src/services/staffNotify.js')>();
  return { ...actual, notifyStaff: (...a: unknown[]) => notifyStaff(...a) };
});

const deleteNodeCoordinated = vi.fn(async () => 'pending');
vi.mock('../../../src/services/nodes/nodeDelete.js', () => ({
  deleteNodeCoordinated: (...a: unknown[]) => deleteNodeCoordinated(...(a as [])),
}));

async function ownerApp() {
  const { feederRouter } = await import('../../../src/api/feeder.js');
  const app = new Hono();
  app.use('*', async (c, next) => { c.set('userId', OWNER); await next(); });
  app.route('/', feederRouter);
  return app;
}

const put = (app: Hono, id: string, body: unknown) =>
  app.request(`/api/feeder/nodes/${id}/location`, {
    method: 'PUT',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });

beforeEach(() => {
  notifyStaff.mockClear();
  deleteNodeCoordinated.mockClear();
});

describe('owner delete', () => {
  it('goes through the coordinated delete and answers 202 while the agent acks', async () => {
    const app = await ownerApp();
    const res = await app.request(`/api/feeder/nodes/${PAGER.id}`, { method: 'DELETE' });
    expect(res.status).toBe(202);
    expect(deleteNodeCoordinated).toHaveBeenCalledWith(PAGER.id);
  });

  it('still refuses somebody else’s node', async () => {
    const app = await ownerApp();
    const res = await app.request(`/api/feeder/nodes/${OTHER.id}`, { method: 'DELETE' });
    expect(res.status).toBe(404);
    expect(deleteNodeCoordinated).not.toHaveBeenCalled();
  });
});

describe('pager state change', () => {
  it('tells staff when the owner moves a pager node to another state', async () => {
    const app = await ownerApp();
    const res = await put(app, PAGER.id, { state: 'QLD', lga: 'Brisbane', lat: null, lon: null });
    expect(res.status).toBe(200);
    expect(notifyStaff).toHaveBeenCalledTimes(1);
    const input = notifyStaff.mock.calls[0]![1] as { kind: string; event: string; ref: string };
    expect(input).toMatchObject({ kind: 'new_node', event: 'update', ref: PAGER.id });
  });

  it('says nothing when only the LGA changes', async () => {
    const app = await ownerApp();
    const res = await put(app, PAGER.id, { state: 'NSW', lga: 'Parramatta', lat: null, lon: null });
    expect(res.status).toBe(200);
    expect(notifyStaff).not.toHaveBeenCalled();
  });
});
