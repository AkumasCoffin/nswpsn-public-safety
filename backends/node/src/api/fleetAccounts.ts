/**
 * Fleet accounts (services/alerts/fleets.ts). Any signed-in user can apply for
 * a fleet or redeem an invite; everything else needs an ACTIVE membership of
 * an APPROVED fleet, and staff approve both.
 *
 *   GET    /api/fleets/mine                         — fleets I'm in (or waiting on)
 *   POST   /api/fleets                              — apply for a fleet (staff approve); normally from signup
 *   POST   /api/fleets/join                         — redeem an invite (staff approve)
 *   GET    /api/fleets/:id                          — fleet, me, members, presets, jobs
 *   PATCH  /api/fleets/:id                          — owner: name, job timeout, size, area
 *   PUT    /api/fleets/:id/assign-mode              — owner/FC: fc (coordinators assign) or self (drivers take jobs)
 *   POST   /api/fleets/:id/invites                  — owner: new invite link (shown once)
 *   DELETE /api/fleets/:id/invites/:inviteId        — owner: revoke an unused invite
 *   PATCH  /api/fleets/:id/members/:userId          — owner: coordinator / driver flags (own row too)
 *   DELETE /api/fleets/:id/members/:userId          — owner removes, or a member leaves
 *   PUT    /api/fleets/:id/duty                     — my duty status
 *   PUT    /api/fleets/:id/notify-missed            — owner/FC: my missed-job pushes on/off (default off)
 *   POST   /api/fleets/:id/presets                  — owner/FC: new fleet preset
 *   PUT    /api/fleets/:id/presets/:presetId        — owner/FC: edit preset + drivers
 *   DELETE /api/fleets/:id/presets/:presetId        — owner/FC
 *   GET    /api/fleets/:id/jobs/:jobId              — job with its history
 *   POST   /api/fleets/:id/jobs/:jobId/assign       — owner/FC: offer to one driver
 *   POST   /api/fleets/:id/jobs/:jobId/accept|decline — the offered driver
 *   POST   /api/fleets/:id/jobs/:jobId/done         — the driver, or owner/FC
 *   POST   /api/fleets/:id/jobs/:jobId/cancel       — owner/FC
 *   POST   /api/fleet-jobs/respond?t=&a=            — ntfy Accept/Decline button (public; token is the credential)
 *
 * Staff (owner|staff):
 *   GET    /api/fleets/admin                        — fleets + members waiting for approval
 *   POST   /api/fleets/admin/:id/decision           — approve / reject / suspend a fleet
 *   POST   /api/fleets/admin/:id/members/:userId/decision — approve / reject a member
 */
import { Hono, type Context } from 'hono';
import { z } from 'zod';
import { config } from '../config.js';
import { log } from '../lib/log.js';
import { canManageUsers, requireRole } from '../services/auth/roles.js';
import {
  activeMembership,
  applyForFleet,
  assignJob,
  addJobNote,
  closeJob,
  createInvite,
  driverDone,
  setJobLocation,
  withExtras,
  decideFleet,
  decideMember,
  deletePreset,
  applicationSchema,
  FleetError,
  getFleet,
  getJob,
  jobEvents,
  jobsForDriver,
  listInvites,
  listJobs,
  fleetVersion,
  listMembers,
  listPresets,
  myMemberships,
  redeemInvite,
  removeMember,
  respond,
  revokeInvite,
  savePreset,
  setDuty,
  staffOverview,
  ensureJobsTopic,
  setAssignMode,
  setNotifyMissed,
  updateFleet,
  updateMemberRoles,
  type MemberRow,
} from '../services/alerts/fleets.js';
import { getSubscriber, loadAlertConfig } from '../services/alerts/store.js';
import { ntfyPublicUrl } from '../services/alerts/ntfy.js';
import { allowHit, cleanKeywords, talkgroupOptions } from './alerts.js';
import { normalizeCapcode, pagerTypeKey } from '../services/alerts/pagerJobs.js';
import type { PagerCapcodeEntry, FacetCount } from '../services/pagerFilterOptions.js';
import { getPool } from '../db/pool.js';

export const fleetsRouter = new Hono();

const staffGate = requireRole(canManageUsers);

function siteBase(): string {
  return (process.env['DASHBOARD_FRONTEND_URL'] || 'https://ausaware.forcequit.xyz').replace(/\/+$/, '');
}

function fail(c: Context, err: unknown, what: string) {
  if (err instanceof FleetError) return c.json({ error: err.message }, err.status);
  log.error({ err: (err as Error).message }, `fleets: ${what} failed`);
  return c.json({ error: `${what} failed` }, 500);
}

function uid(c: Context): string | null {
  return (c.get('userId') as string | undefined) ?? null;
}

const isManager = (m: MemberRow) => m.is_owner || m.is_coordinator;

/** Load the caller's active membership of fleet :id, or answer 401/403/404. */
async function member(c: Context): Promise<{ me: MemberRow; fleetId: number; userId: string } | Response> {
  const userId = uid(c);
  if (!userId) return c.json({ error: 'authentication required' }, 401);
  const fleetId = Number(c.req.param('id'));
  if (!Number.isInteger(fleetId) || fleetId <= 0) return c.json({ error: 'not found' }, 404);
  const me = await activeMembership(fleetId, userId);
  if (!me) return c.json({ error: 'not a member of this fleet' }, 403);
  return { me, fleetId, userId };
}

const nameSchema = z.string().trim().min(2).max(80);
const countSchema = z.number().int().min(1).max(1000);

fleetsRouter.get('/api/fleets/mine', async (c) => {
  const userId = uid(c);
  if (!userId) return c.json({ error: 'authentication required' }, 401);
  try {
    return c.json({ fleets: await myMemberships(userId) });
  } catch (err) {
    return fail(c, err, 'load');
  }
});

fleetsRouter.post('/api/fleets', async (c) => {
  const userId = uid(c);
  if (!userId) return c.json({ error: 'authentication required' }, 401);
  const parsed = applicationSchema.safeParse(await c.req.json().catch(() => null));
  if (!parsed.success) {
    return c.json({ error: 'company name (2 to 80 characters), vehicles and drivers (1 to 1000) and service area are needed' }, 400);
  }
  if (!allowHit(`fleet-apply:${userId}`, 3, 60 * 60_000)) return c.json({ error: 'too many attempts, try again later' }, 429);
  try {
    const id = await applyForFleet(userId, parsed.data);
    log.info({ userId, fleetId: id }, 'fleets: application');
    return c.json({ ok: true, id });
  } catch (err) {
    return fail(c, err, 'apply');
  }
});

fleetsRouter.post('/api/fleets/join', async (c) => {
  const userId = uid(c);
  if (!userId) return c.json({ error: 'authentication required' }, 401);
  const parsed = z.object({ code: z.string().trim().min(10).max(100) }).safeParse(await c.req.json().catch(() => null));
  if (!parsed.success) return c.json({ error: 'invalid invite' }, 400);
  if (!allowHit(`fleet-join:${userId}`, 10, 10 * 60_000)) return c.json({ error: 'too many attempts, try again later' }, 429);
  try {
    const r = await redeemInvite(userId, parsed.data.code);
    log.info({ userId, fleetId: r.fleet_id }, 'fleets: invite redeemed');
    return c.json({ ok: true, ...r });
  } catch (err) {
    return fail(c, err, 'join');
  }
});

// ---------------------------------------------------------------------------
// Staff. Registered before /:id so "admin" never reaches the id routes.
// ---------------------------------------------------------------------------

fleetsRouter.get('/api/fleets/admin', staffGate, async (c) => {
  try {
    return c.json(await staffOverview(c.req.query('all') === '1'));
  } catch (err) {
    return fail(c, err, 'load');
  }
});

fleetsRouter.post('/api/fleets/admin/:id{[0-9]+}/decision', staffGate, async (c) => {
  const parsed = z.object({ status: z.enum(['approved', 'rejected', 'suspended']) }).safeParse(await c.req.json().catch(() => null));
  if (!parsed.success) return c.json({ error: 'invalid body' }, 400);
  try {
    await decideFleet(Number(c.req.param('id')), parsed.data.status, uid(c) as string);
    log.info({ fleetId: c.req.param('id'), status: parsed.data.status, by: uid(c) }, 'fleets: decision');
    return c.json({ ok: true });
  } catch (err) {
    return fail(c, err, 'decision');
  }
});

fleetsRouter.post('/api/fleets/admin/:id{[0-9]+}/members/:userId/decision', staffGate, async (c) => {
  const parsed = z.object({ approve: z.boolean() }).safeParse(await c.req.json().catch(() => null));
  if (!parsed.success) return c.json({ error: 'invalid body' }, 400);
  try {
    await decideMember(Number(c.req.param('id')), c.req.param('userId'), parsed.data.approve, uid(c) as string);
    return c.json({ ok: true });
  } catch (err) {
    return fail(c, err, 'decision');
  }
});

// Staff: view and manage any fleet (Moderation > Fleets). Same rules as the
// owner's own controls (the owner can't be removed), but no membership needed.

fleetsRouter.get('/api/fleets/admin/:id{[0-9]+}', staffGate, async (c) => {
  const fleetId = Number(c.req.param('id'));
  try {
    const fleet = await getFleet(fleetId);
    if (!fleet) return c.json({ error: 'fleet not found' }, 404);
    const [members, presets, jobs, invites] = await Promise.all([
      listMembers(fleetId), listPresets(fleetId), listJobs(fleetId, 30), listInvites(fleetId),
    ]);
    return c.json({ fleet, members, presets, jobs, invites_open: invites.filter((i) => !i.used_at).length });
  } catch (err) {
    return fail(c, err, 'load');
  }
});

fleetsRouter.patch('/api/fleets/admin/:id{[0-9]+}', staffGate, async (c) => {
  const fleetId = Number(c.req.param('id'));
  const parsed = z
    .object({
      name: nameSchema,
      job_timeout_min: z.number().int().min(1).max(120),
      vehicle_count: countSchema.nullable().default(null),
      driver_count: countSchema.nullable().default(null),
      service_area: z.string().trim().max(120).default(''),
      assign_mode: z.enum(['fc', 'self']),
      updates: z.boolean().optional(),
    })
    .safeParse(await c.req.json().catch(() => null));
  if (!parsed.success) return c.json({ error: 'name 2 to 80 characters, timeout 1 to 120 minutes, counts 1 to 1000' }, 400);
  try {
    if (!(await getFleet(fleetId))) return c.json({ error: 'fleet not found' }, 404);
    const { assign_mode, ...rest } = parsed.data;
    await updateFleet(fleetId, rest);
    await setAssignMode(fleetId, assign_mode);
    log.info({ fleetId, by: uid(c) }, 'fleets: staff edited settings');
    return c.json({ ok: true });
  } catch (err) {
    return fail(c, err, 'save');
  }
});

fleetsRouter.patch('/api/fleets/admin/:id{[0-9]+}/members/:userId', staffGate, async (c) => {
  const parsed = z.object({ is_coordinator: z.boolean(), is_driver: z.boolean() }).safeParse(await c.req.json().catch(() => null));
  if (!parsed.success) return c.json({ error: 'invalid body' }, 400);
  try {
    await updateMemberRoles(Number(c.req.param('id')), c.req.param('userId'), parsed.data);
    log.info({ fleetId: c.req.param('id'), userId: c.req.param('userId'), by: uid(c) }, 'fleets: staff changed roles');
    return c.json({ ok: true });
  } catch (err) {
    return fail(c, err, 'save');
  }
});

fleetsRouter.delete('/api/fleets/admin/:id{[0-9]+}/members/:userId', staffGate, async (c) => {
  try {
    await removeMember(Number(c.req.param('id')), c.req.param('userId'));
    log.info({ fleetId: c.req.param('id'), userId: c.req.param('userId'), by: uid(c) }, 'fleets: staff removed member');
    return c.json({ ok: true });
  } catch (err) {
    return fail(c, err, 'remove');
  }
});

fleetsRouter.post('/api/fleets/admin/:id{[0-9]+}/jobs/:jobId{[0-9]+}/cancel', staffGate, async (c) => {
  try {
    await closeJob(Number(c.req.param('jobId')), Number(c.req.param('id')), uid(c) as string, 'cancelled');
    return c.json({ ok: true });
  } catch (err) {
    return fail(c, err, 'cancel');
  }
});

// ---------------------------------------------------------------------------
// One fleet
// ---------------------------------------------------------------------------

fleetsRouter.get('/api/fleets/:id{[0-9]+}', async (c) => {
  const m = await member(c);
  if (m instanceof Response) return m;
  try {
    const { fleetId, userId } = m;
    // Their own jobs topic, made on the first visit after they have an ntfy login.
    const jobsTopic = await ensureJobsTopic(fleetId, userId).catch((err) => {
      log.warn({ err: (err as Error).message, userId, fleetId }, 'fleet: jobs topic setup failed');
      return null;
    });
    const sub = jobsTopic ? await getSubscriber(userId) : null;
    const [fleet, members, presets] = await Promise.all([getFleet(fleetId), listMembers(fleetId), listPresets(fleetId)]);
    const me = members.find((x) => x.user_id === userId) ?? m.me;
    const manager = isManager(me);
    return c.json({
      fleet,
      me,
      // Login is the person's one ntfy login; the topic is this fleet's own.
      my_ntfy: jobsTopic && sub ? { server: ntfyPublicUrl(), username: sub.ntfy_user, topic: jobsTopic, personal_topic: sub.topic } : null,
      // Drivers see who's in the fleet and on duty, not the invites or settings.
      members,
      presets: manager ? presets : presets.filter((p) => p.drivers.includes(userId)).map((p) => ({ id: p.id, name: p.name, enabled: p.enabled })),
      invites: me.is_owner ? await listInvites(fleetId) : [],
      jobs: manager ? await listJobs(fleetId) : [],
      my_jobs: me.is_driver ? await jobsForDriver(fleetId, userId) : [],
      live: config.TRANSCRIPT_ALERTS_ENABLED,
    });
  } catch (err) {
    return fail(c, err, 'load');
  }
});

fleetsRouter.patch('/api/fleets/:id{[0-9]+}', async (c) => {
  const m = await member(c);
  if (m instanceof Response) return m;
  if (!m.me.is_owner) return c.json({ error: 'only the fleet owner can do that' }, 403);
  const parsed = z
    .object({
      name: nameSchema,
      job_timeout_min: z.number().int().min(1).max(120),
      vehicle_count: countSchema.nullable().default(null),
      driver_count: countSchema.nullable().default(null),
      service_area: z.string().trim().max(120).default(''),
      updates: z.boolean().optional(),
    })
    .safeParse(await c.req.json().catch(() => null));
  if (!parsed.success) return c.json({ error: 'name 2 to 80 characters, timeout 1 to 120 minutes, counts 1 to 1000' }, 400);
  try {
    await updateFleet(m.fleetId, parsed.data);
    return c.json({ ok: true });
  } catch (err) {
    return fail(c, err, 'save');
  }
});

fleetsRouter.put('/api/fleets/:id{[0-9]+}/assign-mode', async (c) => {
  const m = await member(c);
  if (m instanceof Response) return m;
  if (!isManager(m.me)) return c.json({ error: 'only the owner or a coordinator can change this' }, 403);
  const parsed = z.object({ mode: z.enum(['fc', 'self']) }).safeParse(await c.req.json().catch(() => null));
  if (!parsed.success) return c.json({ error: 'mode must be fc or self' }, 400);
  try {
    await setAssignMode(m.fleetId, parsed.data.mode);
    return c.json({ ok: true });
  } catch (err) {
    return fail(c, err, 'save');
  }
});

const rolesSchema = z
  .object({ is_coordinator: z.boolean(), is_driver: z.boolean() })
  .refine((r) => r.is_coordinator || r.is_driver, { message: 'pick coordinator, driver or both' });

fleetsRouter.post('/api/fleets/:id{[0-9]+}/invites', async (c) => {
  const m = await member(c);
  if (m instanceof Response) return m;
  if (!m.me.is_owner) return c.json({ error: 'only the fleet owner can invite' }, 403);
  const parsed = rolesSchema
    .and(z.object({ note: z.string().trim().max(80).default('') }))
    .safeParse(await c.req.json().catch(() => null));
  if (!parsed.success) return c.json({ error: 'pick coordinator, driver or both' }, 400);
  if (!allowHit(`fleet-invite:${m.userId}`, 30, 60 * 60_000)) return c.json({ error: 'too many invites, try again later' }, 429);
  try {
    const code = await createInvite(m.fleetId, m.userId, parsed.data, parsed.data.note);
    return c.json({ ok: true, code, link: `${siteBase()}/fleet-account?invite=${encodeURIComponent(code)}` });
  } catch (err) {
    return fail(c, err, 'invite');
  }
});

fleetsRouter.delete('/api/fleets/:id{[0-9]+}/invites/:inviteId', async (c) => {
  const m = await member(c);
  if (m instanceof Response) return m;
  if (!m.me.is_owner) return c.json({ error: 'only the fleet owner can do that' }, 403);
  try {
    await revokeInvite(m.fleetId, c.req.param('inviteId'));
    return c.json({ ok: true });
  } catch (err) {
    return fail(c, err, 'revoke');
  }
});

fleetsRouter.patch('/api/fleets/:id{[0-9]+}/members/:userId', async (c) => {
  const m = await member(c);
  if (m instanceof Response) return m;
  if (!m.me.is_owner) return c.json({ error: 'only the fleet owner can do that' }, 403);
  const parsed = z
    .object({ is_coordinator: z.boolean(), is_driver: z.boolean() })
    .safeParse(await c.req.json().catch(() => null));
  if (!parsed.success) return c.json({ error: 'invalid body' }, 400);
  try {
    await updateMemberRoles(m.fleetId, c.req.param('userId'), parsed.data);
    return c.json({ ok: true });
  } catch (err) {
    return fail(c, err, 'save');
  }
});

fleetsRouter.delete('/api/fleets/:id{[0-9]+}/members/:userId', async (c) => {
  const m = await member(c);
  if (m instanceof Response) return m;
  const target = c.req.param('userId');
  if (!m.me.is_owner && target !== m.userId) return c.json({ error: 'only the fleet owner can remove members' }, 403);
  try {
    await removeMember(m.fleetId, target);
    return c.json({ ok: true });
  } catch (err) {
    return fail(c, err, 'remove');
  }
});

fleetsRouter.put('/api/fleets/:id{[0-9]+}/notify-missed', async (c) => {
  const m = await member(c);
  if (m instanceof Response) return m;
  if (!isManager(m.me)) return c.json({ error: 'only owners and coordinators get missed-job alerts' }, 403);
  const parsed = z.object({ on: z.boolean() }).safeParse(await c.req.json().catch(() => null));
  if (!parsed.success) return c.json({ error: 'invalid body' }, 400);
  try {
    await setNotifyMissed(m.fleetId, m.userId, parsed.data.on);
    return c.json({ ok: true });
  } catch (err) {
    return fail(c, err, 'save');
  }
});

fleetsRouter.put('/api/fleets/:id{[0-9]+}/duty', async (c) => {
  const m = await member(c);
  if (m instanceof Response) return m;
  const parsed = z.object({ duty: z.enum(['off', 'on', 'at_job', 'busy']) }).safeParse(await c.req.json().catch(() => null));
  if (!parsed.success) return c.json({ error: 'invalid duty' }, 400);
  if (!m.me.is_driver && !m.me.is_coordinator) return c.json({ error: 'only drivers and coordinators go on duty' }, 400);
  if ((parsed.data.duty === 'busy' || parsed.data.duty === 'at_job') && !m.me.is_driver) return c.json({ error: 'only drivers can be at a job or busy' }, 400);
  try {
    await setDuty(m.fleetId, m.userId, parsed.data.duty);
    return c.json({ ok: true });
  } catch (err) {
    return fail(c, err, 'save');
  }
});

const presetSchema = z.object({
  name: z.string().trim().min(1).max(60),
  enabled: z.boolean().default(true),
  mode: z.enum(['any', 'spike']).default('any'),
  presets: z.array(z.string().max(64)).max(100).default([]),
  keywords: z
    .array(z.object({ keyword: z.string().min(1).max(60), exact: z.boolean().default(false) }))
    .max(200)
    .default([]),
  talkgroups: z.array(z.number().int().min(1).max(2_147_483_647)).max(1000).default([]),
  kind: z.enum(['radio', 'pager']).default('radio'),
  pager_capcodes: z.array(z.string().max(16)).max(500).default([]),
  pager_types: z.array(z.string().max(80)).max(200).default([]),
  drivers: z.array(z.string().max(64)).max(500).default([]),
});

async function savePresetRoute(c: Context, presetId: number | null) {
  const m = await member(c);
  if (m instanceof Response) return m;
  if (!isManager(m.me)) return c.json({ error: 'only the owner or a coordinator can edit presets' }, 403);
  const parsed = presetSchema.safeParse(await c.req.json().catch(() => null));
  if (!parsed.success) return c.json({ error: 'invalid preset', issues: parsed.error.issues }, 400);
  try {
    const body = parsed.data;
    // A preset keeps the kind it was made with.
    let kind = body.kind;
    if (presetId !== null) {
      const existing = (await listPresets(m.fleetId)).find((p) => p.id === presetId);
      if (!existing) return c.json({ error: 'preset not found' }, 404);
      kind = existing.kind;
    }
    if (kind === 'pager') {
      const capcodes = [...new Set(body.pager_capcodes.map(normalizeCapcode).filter(Boolean))];
      const types = [...new Set(body.pager_types.map(pagerTypeKey).filter(Boolean))];
      if (capcodes.length === 0 && types.length === 0) {
        return c.json({ error: 'pick at least one capcode or incident type' }, 400);
      }
      const id = await savePreset(m.fleetId, presetId, {
        name: body.name,
        enabled: body.enabled,
        mode: 'any',
        presets: [],
        keywords: [],
        talkgroups: [],
        kind,
        pager_capcodes: capcodes,
        pager_types: types,
        drivers: [...new Set(body.drivers)],
      });
      return c.json({ ok: true, id });
    }
    const kw = cleanKeywords(body.keywords, config.ALERTS_MAX_KEYWORDS);
    if ('error' in kw) return c.json({ error: kw.error }, 400);
    const cfg = await loadAlertConfig();
    const presetKeys = new Set(cfg.presets.filter((p) => p.enabled).map((p) => p.key));
    const presets = [...new Set(body.presets)].filter((k) => presetKeys.has(k));
    if (presets.length === 0 && kw.keywords.length === 0) {
      return c.json({ error: 'pick at least one preset or keyword' }, 400);
    }
    const known = new Set((await talkgroupOptions()).map((t) => t.id));
    const talkgroups = [...new Set(body.talkgroups)].filter((t) => known.size === 0 || known.has(t));
    const id = await savePreset(m.fleetId, presetId, {
      name: body.name,
      enabled: body.enabled,
      mode: body.mode,
      presets,
      keywords: kw.keywords,
      talkgroups,
      kind,
      pager_capcodes: [],
      pager_types: [],
      drivers: [...new Set(body.drivers)],
    });
    return c.json({ ok: true, id });
  } catch (err) {
    return fail(c, err, 'save');
  }
}

// Choices for a pager preset: incident types seen in the last 14 days (most
// common first) and every capcode Pagermon knows. Cached for ten minutes.
let pagerOptsCache: { at: number; body: { types: FacetCount[]; capcodes: PagerCapcodeEntry[] } } | null = null;
// The page polls this every few seconds and reloads the board when it changes.
fleetsRouter.get('/api/fleets/:id{[0-9]+}/version', async (c) => {
  const m = await member(c);
  if (m instanceof Response) return m;
  try {
    c.header('Cache-Control', 'no-store');
    return c.json({ v: await fleetVersion(m.fleetId) });
  } catch (err) {
    return fail(c, err, 'version');
  }
});

fleetsRouter.get('/api/fleets/:id{[0-9]+}/pager-options', async (c) => {
  const m = await member(c);
  if (m instanceof Response) return m;
  if (!isManager(m.me)) return c.json({ error: 'only the owner or a coordinator can edit presets' }, 403);
  if (pagerOptsCache && Date.now() - pagerOptsCache.at < 10 * 60_000) return c.json(pagerOptsCache.body);
  const pool = await getPool();
  if (!pool) return c.json({ types: [], capcodes: [] });
  try {
    const now = Math.floor(Date.now() / 1000);
    const { pagerFilterOptions, pagerCapcodeList } = await import('../services/pagerFilterOptions.js');
    const [opts, capcodes] = await Promise.all([pagerFilterOptions(pool, now - 14 * 86400, now), pagerCapcodeList(pool)]);
    pagerOptsCache = { at: Date.now(), body: { types: opts.types, capcodes } };
    return c.json(pagerOptsCache.body);
  } catch (err) {
    return fail(c, err, 'load');
  }
});

fleetsRouter.post('/api/fleets/:id{[0-9]+}/presets', (c) => savePresetRoute(c, null));
fleetsRouter.put('/api/fleets/:id{[0-9]+}/presets/:presetId{[0-9]+}', (c) =>
  savePresetRoute(c, Number(c.req.param('presetId'))),
);

fleetsRouter.delete('/api/fleets/:id{[0-9]+}/presets/:presetId{[0-9]+}', async (c) => {
  const m = await member(c);
  if (m instanceof Response) return m;
  if (!isManager(m.me)) return c.json({ error: 'only the owner or a coordinator can edit presets' }, 403);
  try {
    await deletePreset(m.fleetId, Number(c.req.param('presetId')));
    return c.json({ ok: true });
  } catch (err) {
    return fail(c, err, 'delete');
  }
});

// ---------------------------------------------------------------------------
// Jobs
// ---------------------------------------------------------------------------

async function jobFor(c: Context) {
  const m = await member(c);
  if (m instanceof Response) return m;
  const job = await getJob(Number(c.req.param('jobId')));
  if (!job || job.fleet_id !== m.fleetId) return c.json({ error: 'job not found' }, 404);
  return { ...m, job };
}

fleetsRouter.get('/api/fleets/:id{[0-9]+}/jobs/:jobId{[0-9]+}', async (c) => {
  try {
    const j = await jobFor(c);
    if (j instanceof Response) return j;
    if (!isManager(j.me)) {
      const mine = await jobsForDriver(j.fleetId, j.userId);
      const offer = mine.find((x) => x.id === j.job.id);
      if (!offer) return c.json({ error: 'job not found' }, 404);
      return c.json({ job: offer, events: [] });
    }
    const [job] = await withExtras([j.job]);
    return c.json({ job, events: await jobEvents(j.job.id) });
  } catch (err) {
    return fail(c, err, 'load');
  }
});

fleetsRouter.post('/api/fleets/:id{[0-9]+}/jobs/:jobId{[0-9]+}/assign', async (c) => {
  const parsed = z
    .object({
      user_id: z.string().min(1).max(64).optional(),
      user_ids: z.array(z.string().min(1).max(64)).max(25).optional(),
      kind: z.enum(['first', 'all']).default('all'),
    })
    .safeParse(await c.req.json().catch(() => null));
  const ids = parsed.success ? [...(parsed.data.user_ids ?? []), ...(parsed.data.user_id ? [parsed.data.user_id] : [])] : [];
  if (!parsed.success || ids.length === 0) return c.json({ error: 'pick a driver' }, 400);
  try {
    const j = await jobFor(c);
    if (j instanceof Response) return j;
    if (!isManager(j.me)) return c.json({ error: 'only the owner or a coordinator can assign' }, 403);
    await assignJob(j.job.id, j.fleetId, ids, parsed.data.kind, j.userId);
    return c.json({ ok: true });
  } catch (err) {
    return fail(c, err, 'assign');
  }
});

for (const action of ['accept', 'decline'] as const) {
  fleetsRouter.post(`/api/fleets/:id{[0-9]+}/jobs/:jobId{[0-9]+}/${action}`, async (c) => {
    try {
      const j = await jobFor(c);
      if (j instanceof Response) return j;
      const r = await respond({ jobId: j.job.id, userId: j.userId }, action);
      return r.ok ? c.json({ ok: true, message: r.message }) : c.json({ error: r.message }, r.status);
    } catch (err) {
      return fail(c, err, action);
    }
  });
}

fleetsRouter.post('/api/fleets/:id{[0-9]+}/jobs/:jobId{[0-9]+}/done', async (c) => {
  try {
    const j = await jobFor(c);
    if (j instanceof Response) return j;
    if (j.job.status !== 'accepted') return c.json({ error: 'only an accepted job can be marked done' }, 409);
    // {all:true} from the board closes the whole job (owner/coordinator);
    // otherwise a driver closes their own part.
    const body = (await c.req.json().catch(() => null)) as { all?: unknown } | null;
    if (body?.all === true) {
      if (!isManager(j.me)) return c.json({ error: 'only the owner or a coordinator can close the whole job' }, 403);
      await closeJob(j.job.id, j.fleetId, j.userId, 'done');
      return c.json({ ok: true, closed: 'job' });
    }
    const closed = await driverDone(j.job.id, j.fleetId, j.userId);
    return c.json({ ok: true, closed });
  } catch (err) {
    return fail(c, err, 'done');
  }
});

fleetsRouter.post('/api/fleets/:id{[0-9]+}/jobs/:jobId{[0-9]+}/notes', async (c) => {
  const parsed = z.object({ text: z.string().trim().min(1).max(500) }).safeParse(await c.req.json().catch(() => null));
  if (!parsed.success) return c.json({ error: 'a note is 1 to 500 characters' }, 400);
  try {
    const j = await jobFor(c);
    if (j instanceof Response) return j;
    if (!isManager(j.me)) return c.json({ error: 'only the owner or a coordinator can add notes' }, 403);
    if (!allowHit(`fleet-note:${j.userId}`, 60, 60 * 60_000)) return c.json({ error: 'too many notes, try again later' }, 429);
    const id = await addJobNote(j.job.id, j.fleetId, j.userId, parsed.data.text);
    return c.json({ ok: true, id });
  } catch (err) {
    return fail(c, err, 'note');
  }
});

const locationSchema = z
  .object({
    lat: z.number().min(-90).max(90).nullable().default(null),
    lng: z.number().min(-180).max(180).nullable().default(null),
    address: z.string().trim().max(200).default(''),
  })
  .refine((l) => (l.lat == null) === (l.lng == null), { message: 'lat and lng go together' })
  .refine((l) => l.lat != null || l.address.length > 0, { message: 'give a pin or an address' });

fleetsRouter.put('/api/fleets/:id{[0-9]+}/jobs/:jobId{[0-9]+}/location', async (c) => {
  const raw = await c.req.json().catch(() => null);
  const parsed = raw === null || (raw && (raw as { clear?: unknown }).clear === true) ? null : locationSchema.safeParse(raw);
  if (parsed && !parsed.success) return c.json({ error: 'give a pin or an address' }, 400);
  try {
    const j = await jobFor(c);
    if (j instanceof Response) return j;
    if (!isManager(j.me)) return c.json({ error: 'only the owner or a coordinator can set the location' }, 403);
    await setJobLocation(j.job.id, j.fleetId, j.userId, parsed ? parsed.data : null);
    return c.json({ ok: true });
  } catch (err) {
    return fail(c, err, 'location');
  }
});

fleetsRouter.post('/api/fleets/:id{[0-9]+}/jobs/:jobId{[0-9]+}/cancel', async (c) => {
  try {
    const j = await jobFor(c);
    if (j instanceof Response) return j;
    if (!isManager(j.me)) return c.json({ error: 'only the owner or a coordinator can cancel' }, 403);
    await closeJob(j.job.id, j.fleetId, j.userId, 'cancelled');
    return c.json({ ok: true });
  } catch (err) {
    return fail(c, err, 'cancel');
  }
});

/**
 * The ntfy notification's Accept / Decline buttons. The app sends a plain POST
 * with no credential, so the single-use token in the URL is the credential
 * (only its hash is stored). Listed in PUBLIC_ENDPOINT_PREFIXES.
 */
fleetsRouter.post('/api/fleet-jobs/respond', async (c) => {
  const token = c.req.query('t') ?? '';
  const action = c.req.query('a');
  if (token.length < 20 || token.length > 100 || (action !== 'accept' && action !== 'decline')) {
    return c.json({ error: 'invalid request' }, 400);
  }
  const ip = c.req.header('cf-connecting-ip') || c.req.header('x-forwarded-for')?.split(',')[0]?.trim() || 'unknown';
  if (!allowHit(`fleet-respond:${ip}`, 60, 60_000)) return c.json({ error: 'too many requests' }, 429);
  try {
    const r = await respond({ token }, action);
    return r.ok ? c.json({ ok: true, message: r.message }) : c.json({ error: r.message }, r.status);
  } catch (err) {
    return fail(c, err, 'respond');
  }
});
