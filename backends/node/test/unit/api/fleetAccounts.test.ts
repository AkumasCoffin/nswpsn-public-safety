/**
 * Fleet account routes: membership gate, role checks, and the public
 * ntfy Accept / Decline endpoint. The store (services/alerts/fleets.ts) is
 * mocked; its SQL was exercised against Postgres when it was written.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { Hono } from 'hono';

const F = vi.hoisted(() => ({
  activeMembership: vi.fn(),
  respond: vi.fn(),
  assignJob: vi.fn(async () => undefined),
  getJob: vi.fn(),
  createInvite: vi.fn(async () => 'CODE123456789'),
  setDuty: vi.fn(async () => undefined),
  removeMember: vi.fn(async () => undefined),
  setAssignMode: vi.fn(async () => undefined),
  addJobNote: vi.fn(async () => 1),
  setJobLocation: vi.fn(async () => undefined),
  driverDone: vi.fn(async () => 'mine'),
  closeJob: vi.fn(async () => undefined),
  savePreset: vi.fn(async () => 9),
  listPresets: vi.fn(async () => [] as Array<Record<string, unknown>>),
}));
vi.mock('../../../src/services/alerts/fleets.js', async (orig) => {
  const real = await orig<typeof import('../../../src/services/alerts/fleets.js')>();
  return { ...real, ...F };
});
vi.mock('../../../src/services/auth/roles.js', () => ({
  canManageUsers: vi.fn(async () => false),
  canUseAlerts: vi.fn(async () => false),
  requireRole: () => async (c: { json: (b: unknown, s: number) => Response }) => c.json({ error: 'forbidden' }, 403),
}));
vi.mock('../../../src/lib/log.js', () => ({ log: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() } }));

const { fleetsRouter } = await import('../../../src/api/fleetAccounts.js');
const { _resetAlertThrottles } = await import('../../../src/api/alerts.js');
const { PUBLIC_ENDPOINT_PREFIXES } = await import('../../../src/services/auth/apiKey.js');

function app(userId: string | null) {
  const a = new Hono();
  a.use('*', async (c, next) => {
    if (userId) c.set('userId' as never, userId as never);
    await next();
  });
  a.route('/', fleetsRouter);
  return a;
}
const member = (over: Record<string, unknown> = {}) => ({
  fleet_id: 1, user_id: 'u1', display_name: 'U', is_owner: false, is_coordinator: false, is_driver: true,
  status: 'active', duty: 'on', has_ntfy: true, ...over,
});
const post = (a: Hono, path: string, body?: unknown) =>
  a.request(path, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: body ? JSON.stringify(body) : undefined });

beforeEach(() => {
  _resetAlertThrottles();
  for (const f of Object.values(F)) f.mockClear();
});

describe('fleet account routes', () => {
  it('the ntfy respond endpoint is public and validates its input', async () => {
    expect(PUBLIC_ENDPOINT_PREFIXES).toContain('/api/fleet-jobs/respond');
    const a = app(null);
    expect((await post(a, '/api/fleet-jobs/respond?t=short&a=accept')).status).toBe(400);
    expect((await post(a, '/api/fleet-jobs/respond?t=' + 'x'.repeat(32) + '&a=steal')).status).toBe(400);
    F.respond.mockResolvedValueOnce({ ok: false, status: 409, message: 'Too late: another driver took it.' });
    const r = await post(a, '/api/fleet-jobs/respond?t=' + 'x'.repeat(32) + '&a=accept');
    expect(r.status).toBe(409);
    expect(F.respond).toHaveBeenCalledWith({ token: 'x'.repeat(32) }, 'accept');
  });

  it('needs a login and an active membership', async () => {
    expect((await app(null).request('/api/fleets/1')).status).toBe(401);
    F.activeMembership.mockResolvedValueOnce(null);
    expect((await app('u1').request('/api/fleets/1')).status).toBe(403);
  });

  it('owner and coordinators switch the routing mode; drivers cannot', async () => {
    const put = (body: unknown) => app('u1').request('/api/fleets/1/assign-mode', { method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) });
    F.activeMembership.mockResolvedValue(member());
    expect((await put({ mode: 'self' })).status).toBe(403);
    F.activeMembership.mockResolvedValue(member({ is_driver: false, is_coordinator: true }));
    expect((await put({ mode: 'self' })).status).toBe(200);
    expect(F.setAssignMode).toHaveBeenCalledWith(1, 'self');
    F.activeMembership.mockResolvedValue(member({ is_owner: true, is_driver: false }));
    expect((await put({ mode: 'fc' })).status).toBe(200);
    expect((await put({ mode: 'whatever' })).status).toBe(400);
  });

  it('only the owner can invite', async () => {
    F.activeMembership.mockResolvedValue(member());
    expect((await post(app('u1'), '/api/fleets/1/invites', { is_driver: true, is_coordinator: false })).status).toBe(403);
    F.activeMembership.mockResolvedValue(member({ is_owner: true }));
    const r = await post(app('u1'), '/api/fleets/1/invites', { is_driver: true, is_coordinator: false });
    expect(r.status).toBe(200);
    expect((await r.json()).link).toContain('/fleet-account?invite=CODE123456789');
    expect((await post(app('u1'), '/api/fleets/1/invites', { is_driver: false, is_coordinator: false })).status).toBe(400);
  });

  it('drivers cannot assign; coordinators can, within their own fleet', async () => {
    F.getJob.mockResolvedValue({ id: 5, fleet_id: 1, status: 'awaiting_fc' });
    F.activeMembership.mockResolvedValue(member());
    expect((await post(app('u1'), '/api/fleets/1/jobs/5/assign', { user_id: 'd1' })).status).toBe(403);
    F.activeMembership.mockResolvedValue(member({ is_coordinator: true, is_driver: false }));
    expect((await post(app('u1'), '/api/fleets/1/jobs/5/assign', { user_id: 'd1' })).status).toBe(200);
    expect(F.assignJob).toHaveBeenCalledWith(5, 1, ['d1'], 'all', 'u1');
    expect((await post(app('u1'), '/api/fleets/1/jobs/5/assign', { user_ids: ['d1', 'd2'], kind: 'first' })).status).toBe(200);
    expect(F.assignJob).toHaveBeenLastCalledWith(5, 1, ['d1', 'd2'], 'first', 'u1');
    expect((await post(app('u1'), '/api/fleets/1/jobs/5/assign', { user_ids: [] })).status).toBe(400);
    F.getJob.mockResolvedValue({ id: 5, fleet_id: 2, status: 'awaiting_fc' });
    expect((await post(app('u1'), '/api/fleets/1/jobs/5/assign', { user_id: 'd1' })).status).toBe(404);
  });

  it('pager presets: normalised capcodes and types, need one of them, keep their kind', async () => {
    F.activeMembership.mockResolvedValue(member({ is_owner: true }));
    const body = { kind: 'pager', name: 'Pager MVA', pager_capcodes: ['001234567', '1234567'], pager_types: ['  mva ', 'Bush  fire'], drivers: ['d1'] };
    expect((await post(app('u1'), '/api/fleets/1/presets', body)).status).toBe(200);
    expect(F.savePreset).toHaveBeenCalledWith(1, null, expect.objectContaining({
      kind: 'pager', pager_capcodes: ['1234567'], pager_types: ['MVA', 'BUSH FIRE'], keywords: [], talkgroups: [], presets: [],
    }));
    expect((await post(app('u1'), '/api/fleets/1/presets', { kind: 'pager', name: 'Empty' })).status).toBe(400);
    // An existing radio preset stays radio, whatever the body says.
    F.listPresets.mockResolvedValue([{ id: 4, kind: 'radio' }]);
    const put = await app('u1').request('/api/fleets/1/presets/4', { method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) });
    expect(put.status).not.toBe(200); // treated as radio: needs a preset or keyword
    expect(F.savePreset).not.toHaveBeenCalledWith(1, 4, expect.anything());
    F.listPresets.mockResolvedValue([]);
    const gone = await app('u1').request('/api/fleets/1/presets/4', { method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) });
    expect(gone.status).toBe(404);
    F.activeMembership.mockResolvedValue(member());
    expect((await post(app('u1'), '/api/fleets/1/presets', body)).status).toBe(403);
  });

  it('notes and location: coordinators only, validated', async () => {
    F.getJob.mockResolvedValue({ id: 5, fleet_id: 1, status: 'accepted' });
    F.activeMembership.mockResolvedValue(member());
    expect((await post(app('u1'), '/api/fleets/1/jobs/5/notes', { text: 'hi' })).status).toBe(403);
    F.activeMembership.mockResolvedValue(member({ is_coordinator: true }));
    expect((await post(app('u1'), '/api/fleets/1/jobs/5/notes', { text: '' })).status).toBe(400);
    expect((await post(app('u1'), '/api/fleets/1/jobs/5/notes', { text: 'Blue Hilux' })).status).toBe(200);
    expect(F.addJobNote).toHaveBeenCalledWith(5, 1, 'u1', 'Blue Hilux');
    const put = (b: unknown) => app('u1').request('/api/fleets/1/jobs/5/location', { method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(b) });
    expect((await put({ lat: -33.7 })).status).toBe(400);
    expect((await put({ address: '' })).status).toBe(400);
    expect((await put({ lat: -33.7, lng: 151.1, address: '1 Test St' })).status).toBe(200);
    expect(F.setJobLocation).toHaveBeenLastCalledWith(5, 1, 'u1', { lat: -33.7, lng: 151.1, address: '1 Test St' });
    expect((await put({ clear: true })).status).toBe(200);
    expect(F.setJobLocation).toHaveBeenLastCalledWith(5, 1, 'u1', null);
  });

  it('done: a driver closes their part; only managers close the whole job', async () => {
    F.getJob.mockResolvedValue({ id: 5, fleet_id: 1, status: 'accepted' });
    F.activeMembership.mockResolvedValue(member());
    expect((await post(app('u1'), '/api/fleets/1/jobs/5/done', { all: true })).status).toBe(403);
    const r = await post(app('u1'), '/api/fleets/1/jobs/5/done', {});
    expect(r.status).toBe(200);
    expect(F.driverDone).toHaveBeenCalledWith(5, 1, 'u1');
  });

  it('a coordinator who is not a driver cannot be busy', async () => {
    F.activeMembership.mockResolvedValue(member({ is_coordinator: true, is_driver: false }));
    const put = (duty: string) => app('u1').request('/api/fleets/1/duty', { method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ duty }) });
    expect((await put('busy')).status).toBe(400);
    expect((await put('at_job')).status).toBe(400);
    expect((await put('on')).status).toBe(200);
  });

  it('a driver can pick any of the four statuses', async () => {
    F.activeMembership.mockResolvedValue(member());
    for (const duty of ['off', 'on', 'at_job', 'busy']) {
      const r = await app('u1').request('/api/fleets/1/duty', { method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ duty }) });
      expect(r.status).toBe(200);
    }
    expect(F.setDuty).toHaveBeenLastCalledWith(1, 'u1', 'busy');
    const bad = await app('u1').request('/api/fleets/1/duty', { method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ duty: 'lunch' }) });
    expect(bad.status).toBe(400);
  });

  it('a member can leave, but cannot remove someone else', async () => {
    F.activeMembership.mockResolvedValue(member());
    expect((await app('u1').request('/api/fleets/1/members/u2', { method: 'DELETE' })).status).toBe(403);
    expect((await app('u1').request('/api/fleets/1/members/u1', { method: 'DELETE' })).status).toBe(200);
  });
});
