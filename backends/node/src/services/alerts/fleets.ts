/**
 * Fleet accounts: membership, presets and jobs (migration 145).
 *
 * The alert loop (transcriptAlerts.ts) matches fleet presets alongside
 * personal subscribers and hands each fleet match to createJob(). From there:
 *
 *   coordinator on duty  → job waits for the FC ('awaiting_fc'); the FC assigns
 *                          a driver, who gets Accept / Decline. A decline or
 *                          timeout hands it back to the FC.
 *   no coordinator       → offered to every on-duty driver on the preset
 *                          ('offered'); the first to accept gets it.
 *   FC doesn't act       → after the fleet's timeout an 'awaiting_fc' job is
 *                          offered to the preset's on-duty drivers instead.
 *   nobody accepts       → 'missed'; owner and on-duty FCs are told.
 *
 * Accept / Decline work from the ntfy notification itself (http action
 * buttons) through a single-use token, so a driver needn't log in on the road.
 * The same actions are on the /fleet-account page for a signed-in driver.
 */
import { createHash, randomBytes } from 'node:crypto';
import type { PoolClient } from 'pg';
import { z } from 'zod';
import { config } from '../../config.js';
import { getPool } from '../../db/pool.js';
import { log } from '../../lib/log.js';
import { actionUrl, asciiHeader, grantTopic, newJobsTopicName, publish, revokeTopic, type Push } from './ntfy.js';
import { invalidateAlertConfig } from './store.js';

/** off = Off duty, on = Available (the only state offered jobs), at_job = At job (auto on accept), busy = Busy (by hand). */
export type Duty = 'off' | 'on' | 'at_job' | 'busy';

export interface FleetRow {
  id: number;
  name: string;
  owner_user_id: string;
  status: 'pending' | 'approved' | 'rejected' | 'suspended';
  job_timeout_min: number;
  created_at: string;
  vehicle_count?: number | null;
  driver_count?: number | null;
  service_area?: string;
  /** 'fc': coordinators assign (drivers if none on duty); 'self': drivers take jobs directly. */
  assign_mode?: AssignMode;
  /** AI-checked jobs get follow-up notes (migration 157). */
  updates?: boolean;
}

export type AssignMode = 'fc' | 'self';

export const applicationSchema = z.object({
  name: z.string().trim().min(2).max(80),
  vehicle_count: z.number().int().min(1).max(1000),
  driver_count: z.number().int().min(1).max(1000),
  service_area: z.string().trim().min(2).max(120),
});

/** What a fleet application carries (signup page or the fleet page). */
export interface FleetApplication {
  name: string;
  vehicle_count: number;
  driver_count: number;
  service_area: string;
}

export interface MemberRow {
  fleet_id: number;
  user_id: string;
  display_name: string | null;
  is_owner: boolean;
  is_coordinator: boolean;
  is_driver: boolean;
  status: 'pending' | 'active' | 'rejected';
  duty: Duty;
  /** Opt-in "missed job" pushes (owner / coordinator). */
  notify_missed?: boolean;
  has_ntfy: boolean;
}

export interface FleetPresetRow {
  id: number;
  fleet_id: number;
  name: string;
  enabled: boolean;
  mode: 'any' | 'spike';
  presets: string[];
  keywords: Array<{ keyword: string; exact: boolean }>;
  talkgroups: number[];
  /** 'radio' (keywords + talkgroups) or 'pager' (capcodes + incident types). */
  kind: 'radio' | 'pager';
  pager_capcodes: string[];
  pager_types: string[];
  drivers: string[];
}

export interface JobReception {
  id: number | string;
  ts: number;
  text: string;
  /** Pager pages only: who was paged. */
  capcode?: string;
  alias?: string;
}

export interface JobRow {
  id: number;
  fleet_id: number;
  preset_id: number | null;
  preset_name: string;
  talkgroup: number;
  talkgroup_name: string;
  labels: string[];
  receptions: JobReception[];
  status: 'awaiting_fc' | 'offered' | 'accepted' | 'missed' | 'cancelled' | 'done';
  driver_user_id: string | null;
  via: 'broadcast' | 'fc';
  /** Coordinator jobs: 'first' = first of the picked drivers takes it, 'all' = everyone who accepts is on it. */
  assign_kind: 'first' | 'all';
  location_lat: number | null;
  location_lng: number | null;
  location_address: string;
  /** 'radio' (a transcript match) or 'pager' (a page; talkgroup is 0, receptions are the pages). */
  source: 'radio' | 'pager';
  incident_key: string | null;
  pager_type: string;
  /** Radio jobs made from an AI-confirmed incident (migration 156); '' otherwise. */
  ai_type: string;
  ai_overview: string;
  created_at: string;
  expires_at: string | null;
  closed_at: string | null;
}

/** A job with who it went to and its notes, for the board and the driver's dashboard. */
export interface JobView extends JobRow {
  crew: Array<{ user_id: string; display_name: string | null; status: string }>;
  notes: Array<{ id: number; author: string | null; author_name: string | null; text: string; created_at: string }>;
}

async function db() {
  const p = await getPool();
  if (!p) throw new Error('database unavailable');
  return p;
}

async function inTx<T>(fn: (c: PoolClient) => Promise<T>): Promise<T> {
  const c = await (await db()).connect();
  try {
    await c.query('BEGIN');
    const r = await fn(c);
    await c.query('COMMIT');
    return r;
  } catch (err) {
    await c.query('ROLLBACK').catch(() => undefined);
    throw err;
  } finally {
    c.release();
  }
}

export function hashToken(token: string): string {
  return createHash('sha256').update(token).digest('hex');
}
export function newToken(): string {
  return randomBytes(24).toString('base64url');
}

function siteBase(): string {
  return (process.env['DASHBOARD_FRONTEND_URL'] || 'https://ausaware.forcequit.xyz').replace(/\/+$/, '');
}
function apiBase(): string {
  return (config.PUBLIC_BASE_URL || 'https://api.forcequit.xyz').replace(/\/+$/, '');
}

// ---------------------------------------------------------------------------
// Fleets and members
// ---------------------------------------------------------------------------

const MEMBER_SELECT = `
  SELECT m.fleet_id, m.user_id, up.display_name, m.is_owner, m.is_coordinator, m.is_driver,
         m.status, m.duty, m.notify_missed, (s.user_id IS NOT NULL AND m.jobs_topic IS NOT NULL) AS has_ntfy
    FROM fleet_members m
    LEFT JOIN user_profiles up ON up.user_id = m.user_id
    LEFT JOIN alert_subscribers s ON s.user_id = m.user_id`;

export async function myMemberships(userId: string): Promise<Array<MemberRow & { fleet: FleetRow }>> {
  const p = await db();
  const r = await p.query<MemberRow & FleetRow & { fleet_name: string; fleet_status: FleetRow['status']; fleet_created_at: string }>(
    `${MEMBER_SELECT.replace('SELECT', 'SELECT f.name AS fleet_name, f.status AS fleet_status, f.owner_user_id, f.job_timeout_min, f.created_at AS fleet_created_at,')}
      JOIN fleets f ON f.id = m.fleet_id
     WHERE m.user_id = $1 AND m.status <> 'rejected' AND f.status <> 'rejected'
     ORDER BY f.name`,
    [userId],
  );
  return r.rows.map((row) => ({
    fleet_id: row.fleet_id,
    user_id: row.user_id,
    display_name: row.display_name,
    is_owner: row.is_owner,
    is_coordinator: row.is_coordinator,
    is_driver: row.is_driver,
    status: row.status,
    duty: row.duty,
    notify_missed: row.notify_missed,
    has_ntfy: row.has_ntfy,
    fleet: {
      id: row.fleet_id,
      name: row.fleet_name,
      owner_user_id: row.owner_user_id,
      status: row.fleet_status,
      job_timeout_min: row.job_timeout_min,
      created_at: row.fleet_created_at,
    },
  }));
}

/** The caller's ACTIVE membership of an APPROVED fleet, or null. */
export async function activeMembership(fleetId: number, userId: string): Promise<MemberRow | null> {
  const p = await db();
  const r = await p.query<MemberRow>(
    `${MEMBER_SELECT}
      JOIN fleets f ON f.id = m.fleet_id
     WHERE m.fleet_id = $1 AND m.user_id = $2 AND m.status = 'active' AND f.status = 'approved'`,
    [fleetId, userId],
  );
  return r.rows[0] ?? null;
}

/** True if the user is an active member of any approved fleet. */
export async function isActiveFleetMember(userId: string): Promise<boolean> {
  const p = await getPool();
  if (!p) return false;
  const r = await p.query(
    `SELECT 1 FROM fleet_members m JOIN fleets f ON f.id = m.fleet_id
      WHERE m.user_id = $1 AND m.status = 'active' AND f.status = 'approved' LIMIT 1`,
    [userId],
  );
  return (r.rowCount ?? 0) > 0;
}

export async function getFleet(fleetId: number): Promise<FleetRow | null> {
  const p = await db();
  const r = await p.query<FleetRow>(
    `SELECT id, name, owner_user_id, status, job_timeout_min, created_at, vehicle_count, driver_count, service_area, assign_mode, updates
       FROM fleets WHERE id = $1`,
    [fleetId],
  );
  return r.rows[0] ?? null;
}

export async function listMembers(fleetId: number): Promise<MemberRow[]> {
  const p = await db();
  const r = await p.query<MemberRow>(
    `${MEMBER_SELECT} WHERE m.fleet_id = $1 AND m.status <> 'rejected'
     ORDER BY m.is_owner DESC, m.is_coordinator DESC, up.display_name NULLS LAST, m.user_id`,
    [fleetId],
  );
  return r.rows;
}

export async function applyForFleet(userId: string, app: FleetApplication): Promise<number> {
  return inTx(async (c) => {
    const pending = await c.query(
      `SELECT 1 FROM fleets WHERE owner_user_id = $1 AND status = 'pending'`,
      [userId],
    );
    if ((pending.rowCount ?? 0) > 0) throw new FleetError('you already have a fleet waiting for approval', 409);
    const f = await c.query<{ id: number }>(
      `INSERT INTO fleets (name, owner_user_id, vehicle_count, driver_count, service_area)
       VALUES ($1, $2, $3, $4, $5) RETURNING id`,
      [app.name, userId, app.vehicle_count, app.driver_count, app.service_area],
    );
    const id = f.rows[0]!.id;
    // The owner's membership is active from the start; the FLEET is what
    // staff approve, and nothing works until they do. Owning a fleet doesn't
    // make someone a coordinator or driver: they tick those for themselves.
    await c.query(
      `INSERT INTO fleet_members (fleet_id, user_id, is_owner, is_coordinator, is_driver, status, invited_by)
       VALUES ($1, $2, true, false, false, 'active', $2)`,
      [id, userId],
    );
    return id;
  });
}

export class FleetError extends Error {
  constructor(
    message: string,
    readonly status: 400 | 403 | 404 | 409 | 410 = 400,
  ) {
    super(message);
  }
}

/** Owner or coordinator switches how new jobs are routed. Open jobs keep their route. */
export async function setAssignMode(fleetId: number, mode: AssignMode): Promise<void> {
  const p = await db();
  await p.query('UPDATE fleets SET assign_mode = $2 WHERE id = $1', [fleetId, mode]);
}

export async function updateFleet(
  fleetId: number,
  u: {
    name: string;
    job_timeout_min: number;
    vehicle_count: number | null;
    driver_count: number | null;
    service_area: string;
    /** Left as it is when not given. */
    updates?: boolean;
  },
): Promise<void> {
  const p = await db();
  await p.query(
    `UPDATE fleets SET name = $2, job_timeout_min = $3, vehicle_count = $4, driver_count = $5, service_area = $6,
            updates = COALESCE($7, updates)
      WHERE id = $1`,
    [fleetId, u.name, u.job_timeout_min, u.vehicle_count, u.driver_count, u.service_area, u.updates ?? null],
  );
  invalidateAlertConfig();
}

/**
 * A fleet application made on the signup page by someone who had to confirm
 * their email first: it rides in their Supabase user_metadata and is filed at
 * their first signed-in page load (POST /api/profiles/sync). Only files it
 * when they have no fleet of their own yet. Returns the new id, or null.
 */
export async function fileSignupApplication(userId: string, app: FleetApplication): Promise<number | null> {
  const p = await db();
  const has = await p.query('SELECT 1 FROM fleets WHERE owner_user_id = $1 LIMIT 1', [userId]);
  if ((has.rowCount ?? 0) > 0) return null;
  return applyForFleet(userId, app);
}

export async function createInvite(
  fleetId: number,
  by: string,
  roles: { is_coordinator: boolean; is_driver: boolean },
  note: string,
): Promise<string> {
  const code = newToken();
  const p = await db();
  await p.query(
    `INSERT INTO fleet_invites (code_hash, fleet_id, is_coordinator, is_driver, note, created_by, expires_at)
     VALUES ($1, $2, $3, $4, $5, $6, now() + interval '7 days')`,
    [hashToken(code), fleetId, roles.is_coordinator, roles.is_driver, note, by],
  );
  return code;
}

export interface InviteRow {
  id: string;
  is_coordinator: boolean;
  is_driver: boolean;
  note: string;
  created_at: string;
  expires_at: string;
  used_by: string | null;
  used_at: string | null;
}

export async function listInvites(fleetId: number): Promise<InviteRow[]> {
  const p = await db();
  const r = await p.query<InviteRow>(
    `SELECT left(code_hash, 12) AS id, is_coordinator, is_driver, note, created_at, expires_at, used_by, used_at
       FROM fleet_invites WHERE fleet_id = $1 AND (used_at IS NOT NULL OR expires_at > now())
      ORDER BY created_at DESC LIMIT 100`,
    [fleetId],
  );
  return r.rows;
}

export async function revokeInvite(fleetId: number, idPrefix: string): Promise<void> {
  const p = await db();
  await p.query(
    `DELETE FROM fleet_invites WHERE fleet_id = $1 AND left(code_hash, 12) = $2 AND used_at IS NULL`,
    [fleetId, idPrefix],
  );
}

/** Redeem an invite: the user becomes a PENDING member until staff approve. */
export async function redeemInvite(userId: string, code: string): Promise<{ fleet_id: number; fleet_name: string }> {
  return inTx(async (c) => {
    const r = await c.query<{ fleet_id: number; is_coordinator: boolean; is_driver: boolean; created_by: string; name: string; status: string }>(
      `SELECT i.fleet_id, i.is_coordinator, i.is_driver, i.created_by, f.name, f.status
         FROM fleet_invites i JOIN fleets f ON f.id = i.fleet_id
        WHERE i.code_hash = $1 AND i.used_at IS NULL AND i.expires_at > now()
        FOR UPDATE OF i`,
      [hashToken(code)],
    );
    const inv = r.rows[0];
    if (!inv) throw new FleetError('this invite link is not valid, used or expired', 410);
    if (inv.status !== 'approved') throw new FleetError('that fleet is not active', 410);
    const existing = await c.query<{ status: string }>(
      'SELECT status FROM fleet_members WHERE fleet_id = $1 AND user_id = $2',
      [inv.fleet_id, userId],
    );
    if (existing.rows[0] && existing.rows[0].status !== 'rejected') {
      throw new FleetError('you are already in this fleet, or waiting to be', 409);
    }
    // The owner's invite is the approval: they join straight away. Only the
    // fleet itself goes through staff (migration 150).
    await c.query(
      `INSERT INTO fleet_members (fleet_id, user_id, is_coordinator, is_driver, status, invited_by, decided_at, decided_by)
       VALUES ($1, $2, $3, $4, 'active', $5, now(), $5)
       ON CONFLICT (fleet_id, user_id) DO UPDATE
         SET is_coordinator = EXCLUDED.is_coordinator, is_driver = EXCLUDED.is_driver,
             status = 'active', invited_by = EXCLUDED.invited_by, created_at = now(),
             decided_at = now(), decided_by = EXCLUDED.invited_by, duty = 'off'`,
      [inv.fleet_id, userId, inv.is_coordinator, inv.is_driver, inv.created_by],
    );
    await c.query(
      `UPDATE fleet_invites SET used_by = $2, used_at = now() WHERE code_hash = $1`,
      [hashToken(code), userId],
    );
    return { fleet_id: inv.fleet_id, fleet_name: inv.name };
  });
}

export async function updateMemberRoles(
  fleetId: number,
  userId: string,
  roles: { is_coordinator: boolean; is_driver: boolean },
): Promise<void> {
  await inTx(async (c) => {
    const r = await c.query(
      `UPDATE fleet_members SET is_coordinator = $3, is_driver = $4,
              duty = CASE WHEN $3 OR $4 THEN duty ELSE 'off' END
        WHERE fleet_id = $1 AND user_id = $2`,
      [fleetId, userId, roles.is_coordinator, roles.is_driver],
    );
    if ((r.rowCount ?? 0) === 0) throw new FleetError('not a member', 404);
    if (!roles.is_driver) {
      await c.query(WITHDRAW_USER_OFFERS, [fleetId, userId]);
      await c.query('DELETE FROM fleet_preset_drivers d USING fleet_presets p WHERE d.preset_id = p.id AND p.fleet_id = $1 AND d.user_id = $2', [fleetId, userId]);
    }
  });
  invalidateAlertConfig();
}

/**
 * The member's fleet jobs topic, made on first use: separate from their
 * private alerts topic, readable with their existing ntfy login. Null when
 * they have no ntfy login yet (they set one up first) or aren't active.
 */
export async function ensureJobsTopic(fleetId: number, userId: string): Promise<string | null> {
  const p = await db();
  const r = await p.query<{ jobs_topic: string | null; ntfy_user: string | null }>(
    `SELECT m.jobs_topic, s.ntfy_user FROM fleet_members m
       LEFT JOIN alert_subscribers s ON s.user_id = m.user_id
      WHERE m.fleet_id = $1 AND m.user_id = $2 AND m.status = 'active'`,
    [fleetId, userId],
  );
  const row = r.rows[0];
  if (!row || !row.ntfy_user) return null;
  if (row.jobs_topic) return row.jobs_topic;
  const topic = newJobsTopicName();
  await grantTopic(row.ntfy_user, topic);
  const u = await p.query<{ jobs_topic: string }>(
    `UPDATE fleet_members SET jobs_topic = COALESCE(jobs_topic, $3)
      WHERE fleet_id = $1 AND user_id = $2 RETURNING jobs_topic`,
    [fleetId, userId, topic],
  );
  const kept = u.rows[0]?.jobs_topic ?? null;
  // Lost a race with another request: drop the grant we just made.
  if (kept !== topic) await revokeTopic(row.ntfy_user, topic).catch(() => undefined);
  return kept;
}

/** Their ntfy login is gone: forget every fleet jobs topic (they re-make on the next visit). */
export async function clearJobsTopics(userId: string): Promise<void> {
  const p = await db();
  await p.query('UPDATE fleet_members SET jobs_topic = NULL WHERE user_id = $1', [userId]);
}

export async function removeMember(fleetId: number, userId: string): Promise<void> {
  let revoke: { ntfy_user: string; topic: string } | null = null;
  await inTx(async (c) => {
    const m = await c.query<{ is_owner: boolean; jobs_topic: string | null; ntfy_user: string | null }>(
      `SELECT m.is_owner, m.jobs_topic, s.ntfy_user FROM fleet_members m
         LEFT JOIN alert_subscribers s ON s.user_id = m.user_id
        WHERE m.fleet_id = $1 AND m.user_id = $2`,
      [fleetId, userId],
    );
    if (m.rows[0]?.jobs_topic && m.rows[0].ntfy_user) revoke = { ntfy_user: m.rows[0].ntfy_user, topic: m.rows[0].jobs_topic };
    if (!m.rows[0]) throw new FleetError('not a member', 404);
    if (m.rows[0].is_owner) throw new FleetError('the owner cannot be removed', 400);
    await c.query(WITHDRAW_USER_OFFERS, [fleetId, userId]);
    await c.query('DELETE FROM fleet_members WHERE fleet_id = $1 AND user_id = $2', [fleetId, userId]);
    await c.query(
      `DELETE FROM fleet_preset_drivers d USING fleet_presets p
        WHERE d.preset_id = p.id AND p.fleet_id = $1 AND d.user_id = $2`,
      [fleetId, userId],
    );
  });
  invalidateAlertConfig();
  const r = revoke as { ntfy_user: string; topic: string } | null;
  if (r) {
    await revokeTopic(r.ntfy_user, r.topic).catch((err) =>
      log.warn({ err: (err as Error).message, userId }, 'fleet: could not revoke jobs topic'),
    );
  }
}

export async function setNotifyMissed(fleetId: number, userId: string, on: boolean): Promise<void> {
  const p = await db();
  await p.query('UPDATE fleet_members SET notify_missed = $3 WHERE fleet_id = $1 AND user_id = $2', [fleetId, userId, on]);
}

export async function setDuty(fleetId: number, userId: string, duty: Duty): Promise<void> {
  const p = await db();
  await p.query('UPDATE fleet_members SET duty = $3 WHERE fleet_id = $1 AND user_id = $2', [fleetId, userId, duty]);
  // Who is on duty decides which fleet presets the alert loop matches at all.
  invalidateAlertConfig();
}

// ---------------------------------------------------------------------------
// Presets
// ---------------------------------------------------------------------------

export async function listPresets(fleetId: number): Promise<FleetPresetRow[]> {
  const p = await db();
  const r = await p.query<FleetPresetRow>(
    `SELECT fp.id, fp.fleet_id, fp.name, fp.enabled, fp.mode, fp.presets, fp.keywords, fp.talkgroups,
            fp.kind, fp.pager_capcodes, fp.pager_types,
            COALESCE(array_agg(d.user_id) FILTER (WHERE d.user_id IS NOT NULL), '{}') AS drivers
       FROM fleet_presets fp
       LEFT JOIN fleet_preset_drivers d ON d.preset_id = fp.id
      WHERE fp.fleet_id = $1
      GROUP BY fp.id ORDER BY fp.name, fp.id`,
    [fleetId],
  );
  return r.rows;
}

export interface PresetInput {
  name: string;
  enabled: boolean;
  mode: 'any' | 'spike';
  presets: string[];
  keywords: Array<{ keyword: string; exact: boolean }>;
  talkgroups: number[];
  kind: 'radio' | 'pager';
  pager_capcodes: string[];
  pager_types: string[];
  drivers: string[];
}

/** Insert (id null) or update a fleet preset, including its drivers. */
export async function savePreset(fleetId: number, id: number | null, input: PresetInput): Promise<number> {
  const savedId = await inTx(async (c) => {
    let pid = id;
    if (pid === null) {
      const r = await c.query<{ id: number }>(
        `INSERT INTO fleet_presets (fleet_id, name, enabled, mode, presets, keywords, talkgroups, pager_capcodes, pager_types, kind)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) RETURNING id`,
        [fleetId, input.name, input.enabled, input.mode, input.presets, JSON.stringify(input.keywords), input.talkgroups, input.pager_capcodes, input.pager_types, input.kind],
      );
      pid = r.rows[0]!.id;
    } else {
      const r = await c.query(
        `UPDATE fleet_presets SET name = $3, enabled = $4, mode = $5, presets = $6, keywords = $7,
                talkgroups = $8, pager_capcodes = $9, pager_types = $10, updated_at = now()
          WHERE id = $1 AND fleet_id = $2`,
        [pid, fleetId, input.name, input.enabled, input.mode, input.presets, JSON.stringify(input.keywords), input.talkgroups, input.pager_capcodes, input.pager_types],
      );
      if ((r.rowCount ?? 0) === 0) throw new FleetError('preset not found', 404);
      await c.query('DELETE FROM fleet_preset_drivers WHERE preset_id = $1', [pid]);
    }
    // Only active drivers of this fleet can be assigned.
    if (input.drivers.length > 0) {
      await c.query(
        `INSERT INTO fleet_preset_drivers (preset_id, user_id)
         SELECT $1, m.user_id FROM fleet_members m
          WHERE m.fleet_id = $2 AND m.status = 'active' AND m.is_driver AND m.user_id = ANY($3::text[])`,
        [pid, fleetId, input.drivers],
      );
    }
    return pid;
  });
  invalidateAlertConfig();
  return savedId;
}

export async function deletePreset(fleetId: number, id: number): Promise<void> {
  const p = await db();
  await p.query('DELETE FROM fleet_presets WHERE id = $1 AND fleet_id = $2', [id, fleetId]);
  invalidateAlertConfig();
}

// ---------------------------------------------------------------------------
// Staff
// ---------------------------------------------------------------------------

export async function staffOverview(includeRejected = false): Promise<Record<string, unknown>> {
  const p = await db();
  const [fleets, pendingMembers] = await Promise.all([
    p.query(
      `SELECT f.id, f.name, f.status, f.created_at, f.owner_user_id, up.display_name AS owner_name,
              f.vehicle_count, f.driver_count, f.service_area,
              (SELECT COUNT(*)::int FROM fleet_members m WHERE m.fleet_id = f.id AND m.status = 'active') AS members,
              (SELECT COUNT(*)::int FROM fleet_jobs j WHERE j.fleet_id = f.id AND j.created_at > now() - interval '7 days') AS jobs_7d
         FROM fleets f LEFT JOIN user_profiles up ON up.user_id = f.owner_user_id
        WHERE $1 OR f.status <> 'rejected'
        ORDER BY (f.status = 'pending') DESC, f.name`,
      [includeRejected],
    ),
    p.query(
      `SELECT m.fleet_id, f.name AS fleet_name, m.user_id, up.display_name, m.is_coordinator, m.is_driver,
              m.created_at, ib.display_name AS invited_by_name
         FROM fleet_members m
         JOIN fleets f ON f.id = m.fleet_id
         LEFT JOIN user_profiles up ON up.user_id = m.user_id
         LEFT JOIN user_profiles ib ON ib.user_id = m.invited_by
        WHERE m.status = 'pending'
        ORDER BY m.created_at`,
    ),
  ]);
  return { fleets: fleets.rows, pending_members: pendingMembers.rows };
}

export async function decideFleet(fleetId: number, status: 'approved' | 'rejected' | 'suspended', by: string): Promise<void> {
  await inTx(async (c) => {
    const r = await c.query(
      'UPDATE fleets SET status = $2, decided_at = now(), decided_by = $3 WHERE id = $1',
      [fleetId, status, by],
    );
    if ((r.rowCount ?? 0) === 0) throw new FleetError('fleet not found', 404);
    if (status !== 'approved') {
      // Close whatever is still open so nothing can be accepted or time out later.
      await c.query(
        `UPDATE fleet_job_offers o SET status = 'withdrawn', responded_at = now()
           FROM fleet_jobs j WHERE o.job_id = j.id AND j.fleet_id = $1 AND o.status = 'sent'`,
        [fleetId],
      );
      const closed = await c.query<{ id: number }>(
        `UPDATE fleet_jobs SET status = 'cancelled', closed_at = now()
          WHERE fleet_id = $1 AND status IN ('awaiting_fc', 'offered') RETURNING id::int`,
        [fleetId],
      );
      for (const j of closed.rows) await event(c, j.id, by, 'cancelled', `fleet ${status}`);
    }
  });
  invalidateAlertConfig();
}

export async function decideMember(fleetId: number, userId: string, approve: boolean, by: string): Promise<void> {
  const p = await db();
  const r = await p.query(
    `UPDATE fleet_members SET status = $3, decided_at = now(), decided_by = $4
      WHERE fleet_id = $1 AND user_id = $2 AND status = 'pending'`,
    [fleetId, userId, approve ? 'active' : 'rejected', by],
  );
  if ((r.rowCount ?? 0) === 0) throw new FleetError('no pending member', 404);
}

// ---------------------------------------------------------------------------
// Jobs
// ---------------------------------------------------------------------------

const JOB_SELECT = `SELECT id::int, fleet_id, preset_id, preset_name, talkgroup, talkgroup_name, labels,
       receptions, status, driver_user_id, via, assign_kind, location_lat, location_lng, location_address,
       source, incident_key, pager_type, ai_type, ai_overview, created_at, expires_at, closed_at FROM fleet_jobs`;

/** Add each job's crew (who it went to, and their answer) and notes. */
export async function withExtras<T extends JobRow>(jobs: T[]): Promise<Array<T & Pick<JobView, 'crew' | 'notes'>>> {
  if (jobs.length === 0) return [];
  const p = await db();
  const ids = jobs.map((j) => j.id);
  const [crew, notes] = await Promise.all([
    p.query<{ job_id: number; user_id: string; display_name: string | null; status: string }>(
      `SELECT o.job_id::int, o.user_id, up.display_name, o.status FROM fleet_job_offers o
         LEFT JOIN user_profiles up ON up.user_id = o.user_id
        WHERE o.job_id = ANY($1::bigint[]) ORDER BY o.sent_at, o.user_id`,
      [ids],
    ),
    p.query<{ job_id: number; id: number; author: string | null; author_name: string | null; text: string; created_at: string }>(
      `SELECT n.job_id::int, n.id::int, n.author, up.display_name AS author_name, n.text, n.created_at FROM fleet_job_notes n
         LEFT JOIN user_profiles up ON up.user_id = n.author
        WHERE n.job_id = ANY($1::bigint[]) ORDER BY n.created_at, n.id`,
      [ids],
    ),
  ]);
  return jobs.map((j) => ({
    ...j,
    crew: crew.rows.filter((c) => c.job_id === j.id).map(({ job_id: _j, ...c }) => c),
    notes: notes.rows.filter((n) => n.job_id === j.id).map(({ job_id: _j, ...n }) => n),
  }));
}

export async function listJobs(fleetId: number, limit = 50): Promise<JobView[]> {
  const p = await db();
  const r = await p.query<JobRow>(
    `${JOB_SELECT} WHERE fleet_id = $1 ORDER BY created_at DESC LIMIT $2`,
    [fleetId, limit],
  );
  return withExtras(r.rows);
}

export async function jobsForDriver(fleetId: number, userId: string): Promise<Array<JobView & { offer_status: string }>> {
  const p = await db();
  const r = await p.query<JobRow & { offer_status: string }>(
    `SELECT j.id::int, j.fleet_id, j.preset_id, j.preset_name, j.talkgroup, j.talkgroup_name, j.labels,
            j.receptions, j.status, j.driver_user_id, j.via, j.assign_kind, j.location_lat, j.location_lng,
            j.location_address, j.source, j.incident_key, j.pager_type, j.ai_type, j.ai_overview, j.created_at, j.expires_at, j.closed_at, o.status AS offer_status
       FROM fleet_jobs j JOIN fleet_job_offers o ON o.job_id = j.id AND o.user_id = $2
      WHERE j.fleet_id = $1 AND j.created_at > now() - interval '3 days'
      ORDER BY j.created_at DESC LIMIT 50`,
    [fleetId, userId],
  );
  return withExtras(r.rows);
}

export async function getJob(jobId: number): Promise<JobRow | null> {
  const p = await db();
  const r = await p.query<JobRow>(`${JOB_SELECT} WHERE id = $1`, [jobId]);
  return r.rows[0] ?? null;
}

async function event(c: PoolClient, jobId: number, actor: string | null, kind: string, detail = ''): Promise<void> {
  await c.query('INSERT INTO fleet_job_events (job_id, actor, kind, detail) VALUES ($1, $2, $3, $4)', [jobId, actor, kind, detail]);
}

export async function jobEvents(jobId: number): Promise<Array<{ at: string; actor: string | null; actor_name: string | null; kind: string; detail: string }>> {
  const p = await db();
  const r = await p.query<{ at: string; actor: string | null; actor_name: string | null; kind: string; detail: string }>(
    `SELECT e.at, e.actor, up.display_name AS actor_name, e.kind, e.detail
       FROM fleet_job_events e LEFT JOIN user_profiles up ON up.user_id = e.actor
      WHERE e.job_id = $1 ORDER BY e.at, e.id`,
    [jobId],
  );
  return r.rows;
}

interface Topic {
  user_id: string;
  topic: string;
}

async function topicsFor(c: PoolClient | Awaited<ReturnType<typeof db>>, sql: string, params: unknown[]): Promise<Topic[]> {
  const r = await c.query<Topic>(
    `SELECT m.user_id, m.jobs_topic AS topic FROM fleet_members m
       JOIN alert_subscribers s ON s.user_id = m.user_id
      WHERE m.status = 'active' AND m.jobs_topic IS NOT NULL AND ${sql}`,
    params,
  );
  return r.rows;
}

const onDutyCoordinators = (c: PoolClient, fleetId: number) =>
  topicsFor(c, `m.fleet_id = $1 AND m.is_coordinator AND m.duty = 'on'`, [fleetId]);
/**
 * Who hears about missed jobs: only owners and coordinators who switched
 * "Missed job alerts" on (off by default, migration 151), and not while they
 * are At job or Busy. Missed jobs always stay on the board.
 */
const missedAlertRecipients = (c: PoolClient, fleetId: number) =>
  topicsFor(
    c,
    `m.fleet_id = $1 AND m.notify_missed AND (m.is_owner OR m.is_coordinator)
       AND m.duty NOT IN ('at_job', 'busy')`,
    [fleetId],
  );
const onDutyPresetDrivers = (c: PoolClient, fleetId: number, presetId: number | null) =>
  topicsFor(
    c,
    `m.fleet_id = $1 AND m.is_driver AND m.duty = 'on'
       AND m.user_id IN (SELECT user_id FROM fleet_preset_drivers WHERE preset_id = $2)`,
    [fleetId, presetId ?? -1],
  );

function jobTitle(
  j: Pick<JobRow, 'id' | 'labels' | 'talkgroup_name' | 'talkgroup'> & Partial<Pick<JobRow, 'source' | 'ai_type' | 'location_address'>>,
): string {
  // AI-checked radio job: what happened and where, like the personal alert.
  if (j.ai_type && j.source !== 'pager') {
    return `Job #${j.id} · ${j.ai_type} · ${j.location_address || j.talkgroup_name || `TG ${j.talkgroup}`}`;
  }
  if (j.source === 'pager') return `Job #${j.id}: ${j.labels.join(', ')} (pager)${j.talkgroup_name ? ` - ${j.talkgroup_name}` : ''}`;
  return `Job #${j.id}: ${j.labels.join(', ')} - ${j.talkgroup_name || `TG ${j.talkgroup}`}`;
}

function mdEscape(s: string): string {
  return s.replace(/[\\`*_[\]()<>#|~]/g, (ch) => `\\${ch}`);
}

function escRe(s: string): string {
  return s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

/**
 * AI-checked radio job, laid out like the personal alert (option B): lead,
 * type, detected possible address, overview, ONE key reception with the
 * keyword in bold, a count of the rest, and a small footer line.
 */
function aiJobBody(
  j: Pick<JobRow, 'preset_name' | 'talkgroup' | 'talkgroup_name' | 'labels' | 'receptions'> &
    Partial<Pick<JobRow, 'ai_type' | 'ai_overview' | 'location_address'>>,
  lead: string,
): string {
  let body = `${lead}\n\n**Incident type:** ${mdEscape(j.ai_type || '')}\n`;
  if (j.location_address) body += `**Detected possible address:** ${mdEscape(j.location_address)}\n`;
  if (j.ai_overview) body += `**Overview:** ${mdEscape(j.ai_overview)}\n`;
  const rx = [...j.receptions].sort((a, b) => a.ts - b.ts);
  const terms = j.labels.map((l) => l.trim()).filter((l) => l.length >= 2).sort((a, b) => b.length - a.length);
  const hasTerm = (t: string) => terms.some((l) => t.toLowerCase().includes(l.toLowerCase()));
  const key = [...rx].reverse().find((r) => hasTerm(r.text)) ?? rx[rx.length - 1];
  if (key) {
    const t = new Date(key.ts * 1000).toLocaleTimeString('en-AU', { timeZone: config.SUMMARY_TZ, hour12: false });
    let text = mdEscape(key.text.trim().slice(0, 600));
    // Bold the longest keyword found (one only, so overlapping keywords don't nest).
    const hit = terms.find((l) => key.text.toLowerCase().includes(l.toLowerCase()));
    if (hit) text = text.replace(new RegExp(escRe(mdEscape(hit)), 'gi'), (m) => `**${m}**`);
    body += `\n**Key reception · ${t}:**\n"${text}"\n`;
  }
  const more = Math.max(0, rx.length - (key ? 1 : 0));
  if (more > 0) body += `\n+${more} more reception${more === 1 ? '' : 's'} on the job page\n`;
  body += `\n_Keyword: ${mdEscape(j.labels.join(', '))} · ${mdEscape(j.talkgroup_name || '')} (TG ${j.talkgroup}) · Preset: ${mdEscape(j.preset_name)}_`;
  return body.slice(0, 3800);
}

function jobBody(
  j: Pick<JobRow, 'preset_name' | 'talkgroup' | 'talkgroup_name' | 'labels' | 'receptions'> &
    Partial<Pick<JobRow, 'source' | 'ai_type' | 'ai_overview' | 'location_address'>>,
  lead: string,
): string {
  if (j.ai_type && j.source !== 'pager') return aiJobBody(j, lead);
  let body = j.source === 'pager'
    ? `${lead}\n\n**Preset:** ${mdEscape(j.preset_name)}\n**Pager:** ${mdEscape(j.labels.join(', '))}\n`
    : `${lead}\n\n**Preset:** ${mdEscape(j.preset_name)}\n**Matched:** ${mdEscape(j.labels.join(', '))}\n` +
      `**Talkgroup:** ${mdEscape(j.talkgroup_name || '')} (TG ${j.talkgroup})\n`;
  if (j.ai_type) body += `**Incident type:** ${mdEscape(j.ai_type)}\n`;
  if (j.ai_overview) body += `**Overview:** ${mdEscape(j.ai_overview)}\n`;
  for (const r of [...j.receptions].reverse()) {
    const t = new Date(r.ts * 1000).toLocaleTimeString('en-AU', { timeZone: config.SUMMARY_TZ, hour12: false });
    const who = r.alias || r.capcode ? `${mdEscape(r.alias || r.capcode || '')}: ` : '';
    const entry = `\n**[${t}]** ${who}${mdEscape(r.text)}\n`;
    if (body.length + entry.length > 3600) break;
    body += entry;
  }
  return body;
}

function jobUrl(jobId: number): string {
  return actionUrl(`${siteBase()}/fleet-account?job=${jobId}`);
}

function respondUrl(token: string, action: 'accept' | 'decline'): string {
  return actionUrl(`${apiBase()}/api/fleet-jobs/respond?t=${encodeURIComponent(token)}&a=${action}`);
}

/** A maps link for the job's pin (or address alone); opens the maps app on a phone. */
export function mapsUrl(j: Pick<JobRow, 'location_lat' | 'location_lng' | 'location_address'>): string | null {
  if (j.location_lat != null && j.location_lng != null) {
    // %2C, not ',': this URL goes into an ntfy Actions header (see actionUrl).
    return `https://www.google.com/maps/search/?api=1&query=${j.location_lat.toFixed(6)}%2C${j.location_lng.toFixed(6)}`;
  }
  if (j.location_address) return `https://www.google.com/maps/search/?api=1&query=${encodeURIComponent(j.location_address)}`;
  return null;
}

function locationLine(j: Pick<JobRow, 'location_address' | 'location_lat' | 'location_lng'>): string {
  if (j.location_address) return `**Location:** ${mdEscape(j.location_address)}\n`;
  if (j.location_lat != null && j.location_lng != null) return `**Location:** ${j.location_lat.toFixed(5)}, ${j.location_lng.toFixed(5)}\n`;
  return '';
}

async function pushOffer(topic: string, j: JobRow, token: string, lead: string): Promise<void> {
  const loc = locationLine(j);
  const push: Push = {
    title: jobTitle(j),
    // AI jobs show the address in their own layout.
    body: jobBody(j, loc && !(j.ai_type && j.source !== 'pager') ? `${lead}\n\n${loc.trim()}` : lead),
    priority: 'urgent',
    tags: ['rotating_light'],
    click: null,
  };
  // ntfy shows at most three buttons: the map takes the third when there's a location.
  const maps = mapsUrl(j);
  await publishWithActions(topic, push, [
    `http, Accept, ${respondUrl(token, 'accept')}, method=POST, clear=true`,
    `http, Decline, ${respondUrl(token, 'decline')}, method=POST, clear=true`,
    maps ? `view, Map, ${maps}` : `view, Open job, ${jobUrl(j.id)}`,
  ]);
}

/**
 * Who gets a job's notes, updates and location changes: once someone has
 * accepted, only whoever accepted (nox, Dec 18); before that, everyone still
 * holding the offer.
 */
const jobDrivers = (c: PoolClient | Awaited<ReturnType<typeof db>>, j: Pick<JobRow, 'id' | 'fleet_id'>) =>
  topicsFor(
    c,
    `m.fleet_id = $1 AND m.user_id IN (
       SELECT user_id FROM fleet_job_offers o WHERE o.job_id = $2 AND (
         o.status = 'accepted' OR (o.status = 'sent' AND NOT EXISTS (
           SELECT 1 FROM fleet_job_offers a WHERE a.job_id = $2 AND a.status = 'accepted'))))`,
    [j.fleet_id, j.id],
  );

async function pushToDrivers(topics: Topic[], j: JobRow, title: string, body: string): Promise<void> {
  const maps = mapsUrl(j);
  for (const t of topics) {
    await publishWithActions(
      t.topic,
      { title, body, priority: 'high', tags: ['memo'], click: null },
      [`view, Open job, ${jobUrl(j.id)}`, ...(maps ? [`view, Map, ${maps}`] : [])],
    ).catch(() => false);
  }
}

async function publishWithActions(topic: string, push: Push, actions: string[]): Promise<boolean> {
  // Every URL in `actions` went through actionUrl, so any ',' or ';' left is
  // the format's own. Up to 1000 chars an action: a maps link for a long
  // encoded address runs past the 250 a Title gets, and a cut URL is a broken
  // button.
  return publish(topic, { ...push, click: null }, actions.length ? actions.map((a) => asciiHeader(a, 1000)).join('; ') : undefined);
}

async function notify(topics: Topic[], title: string, body: string, jobId: number | null, priority: Push['priority'] = 'default'): Promise<void> {
  for (const t of topics) {
    await publishWithActions(
      t.topic,
      { title, body, priority, tags: ['truck'], click: null },
      jobId ? [`view, Open job, ${jobUrl(jobId)}`] : [],
    ).catch(() => false);
  }
}

/** Create (or renew) one offer per driver, each with its own single-use token. */
async function offerTo(c: PoolClient, j: JobRow, drivers: Topic[]): Promise<Array<{ topic: string; token: string }>> {
  const out: Array<{ topic: string; token: string }> = [];
  for (const d of drivers) {
    const token = newToken();
    await c.query(
      `INSERT INTO fleet_job_offers (job_id, user_id, token_hash) VALUES ($1, $2, $3)
       ON CONFLICT (job_id, user_id) DO UPDATE SET token_hash = EXCLUDED.token_hash, status = 'sent',
         sent_at = now(), responded_at = NULL`,
      [j.id, d.user_id, hashToken(token)],
    );
    out.push({ topic: d.topic, token });
  }
  return out;
}

export interface NewJob {
  fleetId: number;
  presetId: number;
  presetName: string;
  talkgroup: number;
  talkgroupName: string;
  labels: string[];
  receptions: JobReception[];
  /** Pager jobs. */
  source?: 'radio' | 'pager';
  incidentKey?: string | null;
  pagerType?: string;
  location?: { lat: number | null; lng: number | null; address: string } | null;
  /** AI-checked radio jobs: the model's incident type and overview. */
  ai?: { type: string; overview: string; incidentId: number | null } | null;
}

/** Create a job from a fleet preset match and route it (FC mode: FC, else drivers; self mode: drivers). */
export async function createJob(n: NewJob): Promise<number> {
  const pushes: Array<() => Promise<void>> = [];
  const jobId = await inTx(async (c) => {
    const f = await c.query<{ job_timeout_min: number; status: string; assign_mode: AssignMode }>(
      'SELECT job_timeout_min, status, assign_mode FROM fleets WHERE id = $1',
      [n.fleetId],
    );
    const fleet = f.rows[0];
    if (!fleet || fleet.status !== 'approved') return 0;
    const fcs = fleet.assign_mode === 'self' ? [] : await onDutyCoordinators(c, n.fleetId);
    const status = fcs.length > 0 ? 'awaiting_fc' : 'offered';
    const r = await c.query<JobRow>(
      `INSERT INTO fleet_jobs (fleet_id, preset_id, preset_name, talkgroup, talkgroup_name, labels, receptions, status, expires_at,
                               source, incident_key, pager_type, location_lat, location_lng, location_address,
                               ai_type, ai_overview, alert_incident_id)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, now() + make_interval(mins => $9), $10, $11, $12, $13, $14, $15, $16, $17, $18)
       RETURNING id::int, fleet_id, preset_id, preset_name, talkgroup, talkgroup_name, labels, receptions,
                 status, driver_user_id, via, assign_kind, location_lat, location_lng, location_address,
                 source, incident_key, pager_type, ai_type, ai_overview, created_at, expires_at, closed_at`,
      [n.fleetId, n.presetId, n.presetName, n.talkgroup, n.talkgroupName, n.labels, JSON.stringify(n.receptions), status, fleet.job_timeout_min,
        n.source ?? 'radio', n.incidentKey ?? null, n.pagerType ?? '', n.location?.lat ?? null, n.location?.lng ?? null, n.location?.address ?? '',
        n.ai?.type ?? '', n.ai?.overview ?? '', n.ai?.incidentId ?? null],
    );
    const job = r.rows[0]!;
    await event(c, job.id, null, 'created', n.labels.join(', '));
    if (fcs.length > 0) {
      await event(c, job.id, null, 'to_fc', `${fcs.length} coordinator(s) on duty`);
      pushes.push(() => notify(fcs, `Assign ${jobTitle(job)}`, jobBody(job, 'A new job needs a driver. Open it to assign one.'), job.id, 'urgent'));
      return job.id;
    }
    const drivers = await onDutyPresetDrivers(c, n.fleetId, n.presetId);
    if (drivers.length === 0) {
      await c.query(`UPDATE fleet_jobs SET status = 'missed', closed_at = now() WHERE id = $1`, [job.id]);
      await event(c, job.id, null, 'missed', fleet.assign_mode === 'self' ? 'no driver on duty' : 'no coordinator or driver on duty');
      const heads = await missedAlertRecipients(c, n.fleetId);
      pushes.push(() => notify(heads, `Missed ${jobTitle(job)}`, jobBody(job, 'Nobody on this preset was on duty.'), job.id, 'high'));
      return job.id;
    }
    const offers = await offerTo(c, job, drivers);
    await event(c, job.id, null, 'offered', `${offers.length} driver(s)`);
    for (const o of offers) pushes.push(() => pushOffer(o.topic, job, o.token, 'New job. First to accept gets it.'));
    return job.id;
  });
  for (const p of pushes) await p().catch((err) => log.warn({ err: (err as Error).message }, 'fleet push failed'));
  return jobId;
}

/**
 * A coordinator assigns a job to one or more drivers.
 * - kind 'first': the first of them to accept takes it (like self assign, but
 *   only the picked drivers).
 * - kind 'all': every one who accepts is on the job (several trucks).
 * An open job ('awaiting_fc' / 'offered') has its open offers replaced. An
 * accepted job gets the drivers added to it (always 'all'), e.g. one more truck.
 */
export async function assignJob(
  jobId: number,
  fleetId: number,
  driverIds: string[],
  kind: 'first' | 'all',
  by: string,
): Promise<void> {
  const ids = [...new Set(driverIds)];
  if (ids.length === 0) throw new FleetError('pick a driver', 400);
  const pushes: Array<() => Promise<void>> = [];
  await inTx(async (c) => {
    const r = await c.query<JobRow & { job_timeout_min: number }>(
      `SELECT j.id::int, j.fleet_id, j.preset_id, j.preset_name, j.talkgroup, j.talkgroup_name, j.labels, j.receptions,
              j.status, j.driver_user_id, j.via, j.assign_kind, j.location_lat, j.location_lng, j.location_address,
              j.source, j.incident_key, j.pager_type, j.ai_type, j.ai_overview, j.created_at, j.expires_at, j.closed_at, f.job_timeout_min
         FROM fleet_jobs j JOIN fleets f ON f.id = j.fleet_id
        WHERE j.id = $1 AND j.fleet_id = $2 FOR UPDATE OF j`,
      [jobId, fleetId],
    );
    const job = r.rows[0];
    if (!job) throw new FleetError('job not found', 404);
    if (!['awaiting_fc', 'offered', 'accepted'].includes(job.status)) throw new FleetError(`job is ${job.status}`, 409);
    const adding = job.status === 'accepted';
    const already = adding
      ? new Set((await c.query<{ user_id: string }>(`SELECT user_id FROM fleet_job_offers WHERE job_id = $1 AND status IN ('accepted', 'done')`, [jobId])).rows.map((x) => x.user_id))
      : new Set<string>();
    const want = ids.filter((id) => !already.has(id));
    if (want.length === 0) throw new FleetError('those drivers are already on this job', 409);
    const drivers = await topicsFor(c, `m.fleet_id = $1 AND m.user_id = ANY($2::text[]) AND m.is_driver`, [fleetId, want]);
    if (drivers.length !== want.length) {
      throw new FleetError(want.length === 1 ? 'that driver is not active in this fleet or has no ntfy set up' : 'one or more of those drivers is not active in this fleet or has no ntfy set up', 400);
    }
    const effKind = adding ? 'all' : kind;
    if (adding) {
      await c.query(
        `UPDATE fleet_jobs SET via = 'fc', assign_kind = 'all', expires_at = now() + make_interval(mins => $2) WHERE id = $1`,
        [jobId, job.job_timeout_min],
      );
    } else {
      await c.query(`UPDATE fleet_job_offers SET status = 'withdrawn', responded_at = now() WHERE job_id = $1 AND status = 'sent'`, [jobId]);
      await c.query(
        `UPDATE fleet_jobs SET status = 'offered', via = 'fc', assign_kind = $3, expires_at = now() + make_interval(mins => $2) WHERE id = $1`,
        [jobId, job.job_timeout_min, effKind],
      );
    }
    const updated = { ...job, via: 'fc' as const, assign_kind: effKind };
    const offers = await offerTo(c, updated, drivers);
    await event(c, jobId, by, 'assigned', `${want.join(', ')} (${effKind === 'all' ? 'all go' : 'first to accept'})`);
    const lead = adding
      ? 'Your coordinator added you to this job.'
      : effKind === 'all' || drivers.length === 1
        ? drivers.length > 1 ? `Your coordinator assigned you this job, with ${drivers.length - 1} other driver(s).` : 'Your coordinator assigned you this job.'
        : `Your coordinator offered this job to ${drivers.length} drivers. First to accept gets it.`;
    for (const o of offers) pushes.push(() => pushOffer(o.topic, updated, o.token, lead));
  });
  for (const p of pushes) await p().catch(() => undefined);
}

export type RespondResult =
  | { ok: true; message: string }
  | { ok: false; status: 403 | 404 | 409; message: string };

const WITHDRAW_USER_OFFERS = `
  UPDATE fleet_job_offers o SET status = 'withdrawn', responded_at = now()
    FROM fleet_jobs j
   WHERE o.job_id = j.id AND j.fleet_id = $1 AND o.user_id = $2 AND o.status = 'sent'`;

/** A driver accepts or declines an offer, by token (ntfy button) or by user (page). */
export async function respond(
  by: { token: string } | { jobId: number; userId: string },
  action: 'accept' | 'decline',
): Promise<RespondResult> {
  const pushes: Array<() => Promise<void>> = [];
  const result = await inTx(async (c): Promise<RespondResult> => {
    const o = await c.query<{ job_id: number; user_id: string; status: string }>(
      'token' in by
        ? `SELECT job_id::int, user_id, status FROM fleet_job_offers WHERE token_hash = $1 FOR UPDATE`
        : `SELECT job_id::int, user_id, status FROM fleet_job_offers WHERE job_id = $1 AND user_id = $2 FOR UPDATE`,
      'token' in by ? [hashToken(by.token)] : [by.jobId, by.userId],
    );
    const offer = o.rows[0];
    if (!offer) return { ok: false, status: 404, message: 'offer not found' };
    const j = await c.query<JobRow>(`${JOB_SELECT} WHERE id = $1 FOR UPDATE`, [offer.job_id]);
    const job = j.rows[0]!;
    // The token alone isn't enough: the driver must still be an active driver
    // of a fleet that is still approved (removed, demoted or suspended since
    // the offer went out).
    const still = await c.query(
      `SELECT 1 FROM fleet_members m JOIN fleets f ON f.id = m.fleet_id
        WHERE m.fleet_id = $1 AND m.user_id = $2 AND m.status = 'active' AND m.is_driver AND f.status = 'approved'`,
      [job.fleet_id, offer.user_id],
    );
    if ((still.rowCount ?? 0) === 0) {
      await c.query(`UPDATE fleet_job_offers SET status = 'withdrawn', responded_at = now() WHERE job_id = $1 AND user_id = $2`, [job.id, offer.user_id]);
      await event(c, job.id, offer.user_id, 'refused', 'no longer an active driver of an approved fleet');
      return { ok: false, status: 403, message: 'You can no longer take jobs for this fleet.' };
    }
    // An 'all go' job stays open to its other picked drivers after the first accepts.
    const allGo = job.via === 'fc' && job.assign_kind === 'all';
    if (offer.status !== 'sent' || !(job.status === 'offered' || (allGo && job.status === 'accepted'))) {
      const who = job.status === 'accepted' ? 'another driver took it' : `the job is ${job.status}`;
      return { ok: false, status: 409, message: `Too late: ${who}.` };
    }
    if (action === 'decline') {
      await c.query(`UPDATE fleet_job_offers SET status = 'declined', responded_at = now() WHERE job_id = $1 AND user_id = $2`, [job.id, offer.user_id]);
      await event(c, job.id, offer.user_id, 'declined');
      const left = await c.query(`SELECT 1 FROM fleet_job_offers WHERE job_id = $1 AND status = 'sent'`, [job.id]);
      if (job.status === 'accepted') {
        // Someone is already on this 'all go' job: just tell the coordinators.
        const name = await c.query<{ display_name: string | null }>('SELECT display_name FROM user_profiles WHERE user_id = $1', [offer.user_id]);
        const fcs = await onDutyCoordinators(c, job.fleet_id);
        pushes.push(() => notify(fcs, `Declined: ${jobTitle(job)}`, `${name.rows[0]?.display_name || 'A driver'} declined. The drivers who accepted are still on it.`, job.id));
      } else if ((left.rowCount ?? 0) === 0) {
        if (job.via === 'fc') {
          await c.query(`UPDATE fleet_jobs SET status = 'awaiting_fc' WHERE id = $1`, [job.id]);
          await event(c, job.id, null, 'to_fc', 'driver declined');
          const fcs = await onDutyCoordinators(c, job.fleet_id);
          const heads = fcs.length > 0 ? fcs : await missedAlertRecipients(c, job.fleet_id);
          pushes.push(() => notify(heads, `Declined: ${jobTitle(job)}`, 'The driver declined. Assign someone else.', job.id, 'high'));
        } else {
          await c.query(`UPDATE fleet_jobs SET status = 'missed', closed_at = now() WHERE id = $1`, [job.id]);
          await event(c, job.id, null, 'missed', 'every driver declined');
          const heads = await missedAlertRecipients(c, job.fleet_id);
          pushes.push(() => notify(heads, `Missed ${jobTitle(job)}`, 'Every driver it was offered to declined.', job.id, 'high'));
        }
      }
      return { ok: true, message: 'Declined.' };
    }
    // Accept: first one wins (the row lock above serialises racing accepts),
    // except on an 'all go' job, where everyone who accepts is on it.
    await c.query(
      `UPDATE fleet_jobs SET status = 'accepted', driver_user_id = COALESCE(driver_user_id, $2) WHERE id = $1`,
      [job.id, offer.user_id],
    );
    await c.query(`UPDATE fleet_job_offers SET status = 'accepted', responded_at = now() WHERE job_id = $1 AND user_id = $2`, [job.id, offer.user_id]);
    // Withdraw every other open offer (even one whose holder has since removed
    // their ntfy login), then tell the ones we can still reach.
    const others = allGo ? { rows: [] as Topic[] } : await c.query<Topic>(
      `WITH w AS (
         UPDATE fleet_job_offers SET status = 'withdrawn', responded_at = now()
          WHERE job_id = $1 AND status = 'sent' RETURNING user_id)
       SELECT w.user_id, fm.jobs_topic AS topic FROM w
         JOIN alert_subscribers s ON s.user_id = w.user_id
         JOIN fleet_members fm ON fm.user_id = w.user_id AND fm.fleet_id = $2
        WHERE fm.jobs_topic IS NOT NULL`,
      [job.id, job.fleet_id],
    );
    await c.query(`UPDATE fleet_members SET duty = 'at_job' WHERE fleet_id = $1 AND user_id = $2`, [job.fleet_id, offer.user_id]);
    // They're at a job now, so take back their other open broadcast offers in
    // this fleet (the other drivers on those still have them). A job a
    // coordinator assigned to them stays theirs to answer.
    await c.query(
      `UPDATE fleet_job_offers o SET status = 'withdrawn', responded_at = now()
         FROM fleet_jobs j
        WHERE o.job_id = j.id AND j.fleet_id = $1 AND o.user_id = $2 AND o.status = 'sent'
          AND o.job_id <> $3 AND j.via = 'broadcast'`,
      [job.fleet_id, offer.user_id, job.id],
    );
    await event(c, job.id, offer.user_id, 'accepted');
    const name = await c.query<{ display_name: string | null }>('SELECT display_name FROM user_profiles WHERE user_id = $1', [offer.user_id]);
    const who = name.rows[0]?.display_name || 'a driver';
    const mine = await topicsFor(c, `m.fleet_id = $1 AND m.user_id = $2`, [job.fleet_id, offer.user_id]);
    const fcs = await onDutyCoordinators(c, job.fleet_id);
    pushes.push(() => notify(mine, `Yours: ${jobTitle(job)}`, 'You accepted this job. You are now At job; mark it done on the fleet page.', job.id, 'high'));
    if (allGo) {
      pushes.push(() => notify(fcs, `Accepted: ${jobTitle(job)}`, `${who} is on this job.`, job.id));
      return { ok: true, message: 'Accepted. You are on this job.' };
    }
    pushes.push(() => notify(others.rows, `Taken: Job #${job.id}`, `${who} accepted this job.`, job.id, 'low'));
    pushes.push(() => notify(fcs, `Accepted: ${jobTitle(job)}`, `${who} accepted this job.`, job.id));
    return { ok: true, message: 'Accepted. The job is yours.' };
  });
  // Duty may have changed (Available -> At job): fleet presets' "anyone
  // available" flag in the alert config follows it.
  invalidateAlertConfig();
  for (const p of pushes) await p().catch(() => undefined);
  return result;
}

/** The accepted driver (or an FC/owner) closes a job. */
export async function closeJob(jobId: number, fleetId: number, by: string, status: 'done' | 'cancelled'): Promise<void> {
  await inTx(async (c) => {
    const r = await c.query<{ status: string; driver_user_id: string | null }>(
      'SELECT status, driver_user_id FROM fleet_jobs WHERE id = $1 AND fleet_id = $2 FOR UPDATE',
      [jobId, fleetId],
    );
    const job = r.rows[0];
    if (!job) throw new FleetError('job not found', 404);
    if (['missed', 'cancelled', 'done'].includes(job.status)) throw new FleetError(`job is already ${job.status}`, 409);
    await c.query(`UPDATE fleet_jobs SET status = $2, closed_at = now() WHERE id = $1`, [jobId, status]);
    await c.query(`UPDATE fleet_job_offers SET status = 'withdrawn', responded_at = now() WHERE job_id = $1 AND status = 'sent'`, [jobId]);
    // Everyone who was on it is Available again.
    await c.query(
      `UPDATE fleet_members SET duty = 'on' WHERE fleet_id = $1 AND duty = 'at_job'
          AND user_id IN (SELECT user_id FROM fleet_job_offers WHERE job_id = $2 AND status = 'accepted'
                          UNION SELECT $3::text WHERE $3::text IS NOT NULL)`,
      [fleetId, jobId, job.driver_user_id],
    );
    await c.query(`UPDATE fleet_job_offers SET status = 'done' WHERE job_id = $1 AND status = 'accepted'`, [jobId]);
    await event(c, jobId, by, status);
  });
  invalidateAlertConfig();
}

/**
 * A driver marks their part done. On an 'all go' job with others still on
 * it only their own part closes; otherwise the whole job is done.
 */
export async function driverDone(jobId: number, fleetId: number, userId: string): Promise<'job' | 'mine'> {
  const whole = await inTx(async (c) => {
    const r = await c.query<{ status: string }>('SELECT status FROM fleet_jobs WHERE id = $1 AND fleet_id = $2 FOR UPDATE', [jobId, fleetId]);
    if (!r.rows[0]) throw new FleetError('job not found', 404);
    if (r.rows[0].status !== 'accepted') throw new FleetError('only an accepted job can be marked done', 409);
    const mine = await c.query(`SELECT 1 FROM fleet_job_offers WHERE job_id = $1 AND user_id = $2 AND status = 'accepted'`, [jobId, userId]);
    if ((mine.rowCount ?? 0) === 0) throw new FleetError('not your job', 403);
    const rest = await c.query(
      `SELECT 1 FROM fleet_job_offers WHERE job_id = $1 AND user_id <> $2 AND status IN ('accepted', 'sent')`,
      [jobId, userId],
    );
    if ((rest.rowCount ?? 0) === 0) return true;
    await c.query(`UPDATE fleet_job_offers SET status = 'done', responded_at = now() WHERE job_id = $1 AND user_id = $2`, [jobId, userId]);
    await c.query(`UPDATE fleet_members SET duty = 'on' WHERE fleet_id = $1 AND user_id = $2 AND duty = 'at_job'`, [fleetId, userId]);
    await event(c, jobId, userId, 'done', 'their part; others still on it');
    return false;
  });
  if (whole) await closeJob(jobId, fleetId, userId, 'done');
  else invalidateAlertConfig();
  return whole ? 'job' : 'mine';
}

/** A coordinator or owner adds a note; it is pushed to the job's drivers. */
export async function addJobNote(jobId: number, fleetId: number, by: string | null, text: string): Promise<number> {
  const p = await db();
  const job = (await p.query<JobRow>(`${JOB_SELECT} WHERE id = $1 AND fleet_id = $2`, [jobId, fleetId])).rows[0];
  if (!job) throw new FleetError('job not found', 404);
  const id = await inTx(async (c) => {
    const r = await c.query<{ id: number }>('INSERT INTO fleet_job_notes (job_id, author, text) VALUES ($1, $2, $3) RETURNING id::int', [jobId, by, text]);
    await event(c, jobId, by, 'note', text.slice(0, 200));
    return r.rows[0]!.id;
  });
  if (!['missed', 'cancelled', 'done'].includes(job.status)) {
    const to = await jobDrivers(p, job);
    await pushToDrivers(to, job, by ? `Note on Job #${job.id}` : `Update on Job #${job.id}`, mdEscape(text)).catch(() => undefined);
  }
  return id;
}

export interface JobLocation {
  lat: number | null;
  lng: number | null;
  address: string;
}

/** Set (or clear, with null) a job's location; open jobs push it to their drivers. */
export async function setJobLocation(jobId: number, fleetId: number, by: string, loc: JobLocation | null): Promise<void> {
  const p = await db();
  const r = await p.query<JobRow>(
    `UPDATE fleet_jobs SET location_lat = $3, location_lng = $4, location_address = $5 WHERE id = $1 AND fleet_id = $2
     RETURNING id::int, fleet_id, preset_id, preset_name, talkgroup, talkgroup_name, labels, receptions, status, driver_user_id,
               via, assign_kind, location_lat, location_lng, location_address, source, incident_key, pager_type, ai_type, ai_overview, created_at, expires_at, closed_at`,
    [jobId, fleetId, loc?.lat ?? null, loc?.lng ?? null, loc?.address ?? ''],
  );
  const job = r.rows[0];
  if (!job) throw new FleetError('job not found', 404);
  await inTx((c) => event(c, jobId, by, 'location', loc ? (loc.address || `${loc.lat}, ${loc.lng}`) : 'cleared'));
  if (loc && !['missed', 'cancelled', 'done'].includes(job.status)) {
    const to = await jobDrivers(p, job);
    const where = loc.address ? mdEscape(loc.address) : `${loc.lat?.toFixed(5)}, ${loc.lng?.toFixed(5)}`;
    await pushToDrivers(to, job, `Location for Job #${job.id}`, `**Location:** ${where}`).catch(() => undefined);
  }
}

/**
 * Time out open jobs. An FC job nobody assigned goes to the preset's on-duty
 * drivers; an offer nobody took is missed (broadcast) or handed back to the
 * FC (assigned). Run from the alert loop's tick.
 */
let sweeping = false;
export async function sweepExpiredJobs(): Promise<void> {
  // Runs every few seconds on its own timer and from the alert tick.
  if (sweeping) return;
  sweeping = true;
  try {
    await sweepOnce();
  } finally {
    sweeping = false;
  }
}

/**
 * A cheap fingerprint of everything the fleet page shows: job events (created,
 * offered, accepted, missed, notes, location...), new jobs, member duty and
 * roles, and the fleet's settings and presets. The page polls this and
 * reloads only when it changes, so the board updates within seconds.
 */
export async function fleetVersion(fleetId: number): Promise<string> {
  const p = await db();
  const r = await p.query<{ v: string }>(
    `SELECT concat_ws(':',
       (SELECT coalesce(max(e.id), 0) FROM fleet_job_events e JOIN fleet_jobs j ON j.id = e.job_id WHERE j.fleet_id = $1),
       (SELECT coalesce(max(id), 0) FROM fleet_jobs WHERE fleet_id = $1),
       (SELECT md5(coalesce(string_agg(m::text, ',' ORDER BY m.user_id), '')) FROM fleet_members m WHERE m.fleet_id = $1),
       (SELECT md5(coalesce(string_agg(fp::text, ',' ORDER BY fp.id), '')) FROM fleet_presets fp WHERE fp.fleet_id = $1),
       (SELECT md5(f::text) FROM fleets f WHERE f.id = $1)
     ) AS v`,
    [fleetId],
  );
  return r.rows[0]?.v ?? '';
}

async function sweepOnce(): Promise<void> {
  const p = await getPool();
  if (!p) return;
  // 'All go' jobs already under way: picked drivers who never answered drop off.
  const stale = await p.query<{ job_id: number; user_id: string }>(
    `UPDATE fleet_job_offers o SET status = 'withdrawn', responded_at = now()
       FROM fleet_jobs j
      WHERE o.job_id = j.id AND j.status = 'accepted' AND o.status = 'sent' AND j.expires_at < now()
      RETURNING o.job_id::int, o.user_id`,
  );
  for (const x of stale.rows) {
    await p.query(`INSERT INTO fleet_job_events (job_id, actor, kind, detail) VALUES ($1, NULL, 'withdrawn', $2)`, [x.job_id, `${x.user_id} did not answer`]).catch(() => undefined);
  }
  const due = await p.query<{ id: number }>(
    `SELECT id::int FROM fleet_jobs WHERE status IN ('awaiting_fc', 'offered') AND expires_at < now() ORDER BY id LIMIT 50`,
  );
  for (const { id } of due.rows) {
    const pushes: Array<() => Promise<void>> = [];
    try {
      await inTx(async (c) => {
        const r = await c.query<JobRow & { job_timeout_min: number }>(
          `SELECT j.id::int, j.fleet_id, j.preset_id, j.preset_name, j.talkgroup, j.talkgroup_name, j.labels, j.receptions,
                  j.status, j.driver_user_id, j.via, j.assign_kind, j.location_lat, j.location_lng, j.location_address,
              j.source, j.incident_key, j.pager_type, j.ai_type, j.ai_overview, j.created_at, j.expires_at, j.closed_at, f.job_timeout_min
             FROM fleet_jobs j JOIN fleets f ON f.id = j.fleet_id
            WHERE j.id = $1 AND j.status IN ('awaiting_fc', 'offered') AND j.expires_at < now() FOR UPDATE OF j`,
          [id],
        );
        const job = r.rows[0];
        if (!job) return;
        await c.query(`UPDATE fleet_job_offers SET status = 'withdrawn', responded_at = now() WHERE job_id = $1 AND status = 'sent'`, [id]);
        if (job.status === 'awaiting_fc') {
          const drivers = await onDutyPresetDrivers(c, job.fleet_id, job.preset_id);
          if (drivers.length > 0) {
            await c.query(
              `UPDATE fleet_jobs SET status = 'offered', via = 'broadcast', expires_at = now() + make_interval(mins => $2) WHERE id = $1`,
              [id, job.job_timeout_min],
            );
            const offers = await offerTo(c, job, drivers);
            await event(c, id, null, 'offered', `no coordinator assigned it; ${offers.length} driver(s)`);
            for (const o of offers) pushes.push(() => pushOffer(o.topic, job, o.token, 'New job. First to accept gets it.'));
            return;
          }
        } else if (job.via === 'fc') {
          await c.query(
            `UPDATE fleet_jobs SET status = 'awaiting_fc', expires_at = now() + make_interval(mins => $2) WHERE id = $1`,
            [id, job.job_timeout_min],
          );
          await event(c, id, null, 'to_fc', 'assigned driver did not answer');
          const fcs = await onDutyCoordinators(c, job.fleet_id);
          if (fcs.length > 0) {
            pushes.push(() => notify(fcs, `No answer: ${jobTitle(job)}`, 'The assigned driver did not answer in time. Assign someone else.', id, 'high'));
            return;
          }
        }
        await c.query(`UPDATE fleet_jobs SET status = 'missed', closed_at = now() WHERE id = $1`, [id]);
        await event(c, id, null, 'missed', 'timed out');
        const heads = await missedAlertRecipients(c, job.fleet_id);
        pushes.push(() => notify(heads, `Missed ${jobTitle(job)}`, 'Nobody accepted this job in time.', id, 'high'));
      });
    } catch (err) {
      log.warn({ err: (err as Error).message, jobId: id }, 'fleet job sweep failed');
    }
    for (const fn of pushes) await fn().catch(() => undefined);
  }
}

/**
 * A pager job's incident, if one is still recent for this preset: later pages
 * of the same incident join it rather than making a new job.
 */
export async function findPagerJob(presetId: number, incidentKey: string, withinHours = 12): Promise<JobRow | null> {
  const p = await db();
  const r = await p.query<JobRow>(
    `${JOB_SELECT} WHERE preset_id = $1 AND incident_key = $2 AND created_at > now() - make_interval(hours => $3)
      ORDER BY id DESC LIMIT 1`,
    [presetId, incidentKey, withinHours],
  );
  return r.rows[0] ?? null;
}

/** Add a later page to a pager job (no push); fills in the location if the job has none. */
export async function attachPage(
  jobId: number,
  page: JobReception,
  location: { lat: number; lng: number; address: string } | null,
): Promise<boolean> {
  const p = await db();
  const r = await p.query(
    `UPDATE fleet_jobs SET receptions = (receptions || $2::jsonb),
            location_lat = CASE WHEN location_lat IS NULL AND location_address = '' THEN $3 ELSE location_lat END,
            location_lng = CASE WHEN location_lng IS NULL AND location_address = '' THEN $4 ELSE location_lng END,
            location_address = CASE WHEN location_lat IS NULL AND location_address = '' THEN $5 ELSE location_address END
      WHERE id = $1 AND NOT EXISTS (SELECT 1 FROM jsonb_array_elements(receptions) e WHERE e->>'id' = $6)`,
    [jobId, JSON.stringify([page]), location?.lat ?? null, location?.lng ?? null, location?.address ?? '', String(page.id)],
  );
  return (r.rowCount ?? 0) > 0;
}
