/**
 * Manual notifications: a staff member tells users something directly.
 *
 * Every other user-facing message on this site is a side effect — an approval,
 * a ticket reply, a moderation action. This is the one that exists because a
 * person decided to say it, so it is held to a different standard than the
 * ambient ones: the fan-out is a single transaction and its errors surface,
 * because somebody is waiting to be told it went.
 *
 * WHO EXISTS. The roster is `user_roles`, not Supabase: every account is
 * granted `authed` at first sign-in (api/profiles.ts), the table is indexed by
 * role, and it is the only enumeration that does not page through an admin API
 * with a 1000-row ceiling. An account that has somehow never synced has no row
 * here and cannot be reached by any audience — including Everyone.
 *
 * WHERE IT LANDS. The `notifications` table, like everything else, picked up
 * by the bell on its 60s poll. There is no outbound path in this codebase: a
 * notice waits for its recipient to open the site.
 */
import type { Pool, PoolClient } from 'pg';

import { log } from '../lib/log.js';
import { storedRoleNames } from './auth/roles.js';

/** The notification `type` these are filed under, for the bell and for stats. */
export const NOTICE_TYPE = 'staff.notice';

/** How many people one notice may name individually. */
export const MAX_NAMED_RECIPIENTS = 200;

export type NoticeAudience = 'user' | 'users' | 'role' | 'all' | 'fleet';

/** Fleet member groups a notice can go to. */
export const FLEET_ROLES = ['owner', 'coordinator', 'driver'] as const;
export type FleetRole = (typeof FLEET_ROLES)[number];
const FLEET_ROLE_BIT: Record<FleetRole, number> = { owner: 1, coordinator: 2, driver: 4 };

export interface NoticeTarget {
  audience: NoticeAudience;
  /** For 'user' / 'users'. */
  userIds?: readonly string[];
  /** For 'role'. */
  role?: string | null;
  /** For 'fleet': which member groups (any of them), and one fleet or null for all. */
  fleetRoles?: readonly FleetRole[];
  fleetId?: number | null;
}

export interface SendNoticeInput {
  sentBy: string;
  sentByName: string | null;
  target: NoticeTarget;
  title: string;
  body: string;
  link?: string | null;
}

/**
 * Everyone this notice is for, deduped.
 *
 * A role target asks for every name the role may be STORED under, not just the
 * canonical one: migration 059 renamed the roles but left existing rows alone,
 * so selecting `wire:contributor` alone would silently miss everyone still
 * recorded as `media_feeder`.
 *
 * Named recipients are intersected with the roster rather than trusted. The
 * ids come from a picker and should be real, but an id that is not in
 * user_roles belongs to no account this site knows about, and writing a
 * notification row for it would be writing into nobody's inbox forever.
 */
export async function resolveRecipients(pool: Pool, target: NoticeTarget): Promise<string[]> {
  if (target.audience === 'all') {
    const r = await pool.query<{ user_id: string }>(
      `SELECT DISTINCT user_id FROM user_roles WHERE role = 'authed'`,
    );
    return r.rows.map((x) => x.user_id);
  }

  if (target.audience === 'role') {
    const role = (target.role ?? '').trim();
    if (!role) return [];
    const r = await pool.query<{ user_id: string }>(
      `SELECT DISTINCT user_id FROM user_roles WHERE role = ANY($1::text[])`,
      [storedRoleNames(role)],
    );
    return r.rows.map((x) => x.user_id);
  }

  if (target.audience === 'fleet') {
    const roles = new Set(target.fleetRoles ?? []);
    if (roles.size === 0) return [];
    // Active members of approved fleets only: a pending or rejected fleet has
    // nobody to tell yet.
    const r = await pool.query<{ user_id: string }>(
      `SELECT DISTINCT fm.user_id
         FROM fleet_members fm JOIN fleets f ON f.id = fm.fleet_id
        WHERE fm.status = 'active' AND f.status = 'approved'
          AND ($1::int IS NULL OR fm.fleet_id = $1)
          AND (($2 AND fm.is_owner) OR ($3 AND fm.is_coordinator) OR ($4 AND fm.is_driver))`,
      [target.fleetId ?? null, roles.has('owner'), roles.has('coordinator'), roles.has('driver')],
    );
    return r.rows.map((x) => x.user_id);
  }

  const wanted = [...new Set((target.userIds ?? []).map((u) => String(u).trim()).filter(Boolean))];
  if (wanted.length === 0) return [];
  const r = await pool.query<{ user_id: string }>(
    `SELECT DISTINCT user_id FROM user_roles WHERE user_id = ANY($1::text[])`,
    [wanted],
  );
  return r.rows.map((x) => x.user_id);
}

export interface SentNotice {
  noticeId: string;
  recipients: number;
}

/**
 * Record the send and deliver it, or do neither.
 *
 * One transaction on purpose. The alternative — write the record, then fan out
 * best-effort like the ambient notifications do — can report "sent to 340
 * people" when nobody got it, and there is no way to tell afterwards which
 * happened.
 */
export async function sendNotice(
  pool: Pool,
  input: SendNoticeInput,
  recipients: readonly string[],
): Promise<SentNotice> {
  const targets = [...new Set(recipients.filter(Boolean))];
  if (targets.length === 0) {
    throw new Error('a notice needs at least one recipient');
  }

  const client: PoolClient = await pool.connect();
  try {
    await client.query('BEGIN');
    const notice = await client.query<{ id: string }>(
      `INSERT INTO staff_notices
         (sent_by, sent_by_name, audience, target_role, target_user_ids, recipients, title, body, link,
          target_fleet_id, target_fleet_roles)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
       RETURNING id`,
      [
        input.sentBy,
        input.sentByName,
        input.target.audience,
        input.target.audience === 'role' ? (input.target.role ?? null) : null,
        // Only worth keeping for a hand-picked audience: for a role or for
        // everyone the membership is the record, and it moves.
        input.target.audience === 'user' || input.target.audience === 'users' ? targets : null,
        targets.length,
        input.title,
        input.body,
        input.link ?? null,
        input.target.audience === 'fleet' ? (input.target.fleetId ?? null) : null,
        input.target.audience === 'fleet' ? [...(input.target.fleetRoles ?? [])] : null,
      ],
    );
    const noticeId = notice.rows[0]!.id;

    await client.query(
      `INSERT INTO notifications (user_id, type, title, body, link, meta)
       SELECT u, $2, $3, $4, $5, $6::jsonb FROM unnest($1::text[]) AS u`,
      [
        targets,
        NOTICE_TYPE,
        input.title,
        input.body,
        input.link ?? null,
        JSON.stringify({ noticeId: Number(noticeId) }),
      ],
    );

    await client.query('COMMIT');
    return { noticeId, recipients: targets.length };
  } catch (err) {
    await client.query('ROLLBACK').catch(() => undefined);
    log.error({ err, by: input.sentBy, audience: input.target.audience }, 'staff notice failed');
    throw err;
  } finally {
    client.release();
  }
}

export interface NoticeRow {
  id: string;
  sentBy: string;
  sentByName: string | null;
  audience: NoticeAudience;
  targetRole: string | null;
  fleetId: number | null;
  fleetName: string | null;
  fleetRoles: string[] | null;
  recipients: number;
  title: string;
  body: string;
  link: string | null;
  createdAt: string;
}

/** What has been sent, newest first. */
export async function listNotices(pool: Pool, limit = 20): Promise<NoticeRow[]> {
  const n = Math.max(1, Math.min(100, Math.trunc(limit) || 20));
  const r = await pool.query<{
    id: string; sent_by: string; sent_by_name: string | null; audience: NoticeAudience;
    target_role: string | null; recipients: number; title: string; body: string;
    link: string | null; created_at: Date; target_fleet_id: number | null; fleet_name: string | null;
    target_fleet_roles: string[] | null;
  }>(
    `SELECT n.id, n.sent_by, n.sent_by_name, n.audience, n.target_role, n.recipients, n.title, n.body, n.link,
            n.created_at, n.target_fleet_id, n.target_fleet_roles, f.name AS fleet_name
       FROM staff_notices n LEFT JOIN fleets f ON f.id = n.target_fleet_id
      ORDER BY n.created_at DESC
      LIMIT $1`,
    [n],
  );
  return r.rows.map((x) => ({
    id: String(x.id),
    sentBy: x.sent_by,
    sentByName: x.sent_by_name,
    audience: x.audience,
    targetRole: x.target_role,
    fleetId: x.target_fleet_id ?? null,
    fleetName: x.fleet_name ?? null,
    fleetRoles: x.target_fleet_roles ?? null,
    recipients: x.recipients,
    title: x.title,
    body: x.body,
    link: x.link,
    createdAt: x.created_at instanceof Date ? x.created_at.toISOString() : String(x.created_at),
  }));
}

/**
 * Fleet reach: for each mix of groups (bitmask, owner 1, coordinator 2,
 * driver 4), how many distinct active members it reaches.
 */
export type FleetReach = Record<string, number>;

export interface TargetCounts {
  all: number;
  byRole: Array<{ role: string; count: number }>;
  /** Approved fleets, each with its reach; `fleetsAll` is across all of them. */
  fleets: Array<{ id: number; name: string; reach: FleetReach }>;
  fleetsAll: FleetReach;
}

/** Reach per group mix from member rows (one row per fleet membership). */
export function fleetReach(rows: ReadonlyArray<{ user_id: string; is_owner: boolean; is_coordinator: boolean; is_driver: boolean }>): FleetReach {
  const out: FleetReach = {};
  for (let mask = 1; mask <= 7; mask++) {
    const users = new Set<string>();
    for (const r of rows) {
      if ((mask & FLEET_ROLE_BIT.owner && r.is_owner) || (mask & FLEET_ROLE_BIT.coordinator && r.is_coordinator)
        || (mask & FLEET_ROLE_BIT.driver && r.is_driver)) users.add(r.user_id);
    }
    out[String(mask)] = users.size;
  }
  return out;
}

/**
 * How many people each audience would reach, so the compose form can say so
 * BEFORE the send rather than after it. One grouped scan of a small table.
 *
 * Legacy and canonical names are folded together here the same way
 * resolveRecipients expands them, so the number shown is the number that will
 * actually be written.
 */
export async function targetCounts(pool: Pool): Promise<TargetCounts> {
  const r = await pool.query<{ role: string; user_id: string }>(
    `SELECT DISTINCT role, user_id FROM user_roles`,
  );
  const everyone = new Set<string>();
  const byRole = new Map<string, Set<string>>();
  for (const row of r.rows) {
    if (row.role === 'authed') {
      everyone.add(row.user_id);
      continue;
    }
    // A legacy row counts under the canonical name — that is what the picker
    // offers and what resolveRecipients will ask for, so the two agree.
    const canonical = storedRoleNames(row.role)[0]!;
    const set = byRole.get(canonical) ?? new Set<string>();
    set.add(row.user_id);
    byRole.set(canonical, set);
  }
  // Fleet tables arrived later than this page; a database without them
  // just has no fleet audience.
  type FleetMemberRow = { fleet_id: number; name: string; user_id: string; is_owner: boolean; is_coordinator: boolean; is_driver: boolean };
  const fm: FleetMemberRow[] = await pool
    .query<FleetMemberRow>(
      `SELECT f.id AS fleet_id, f.name, fm.user_id, fm.is_owner, fm.is_coordinator, fm.is_driver
         FROM fleets f LEFT JOIN fleet_members fm ON fm.fleet_id = f.id AND fm.status = 'active'
        WHERE f.status = 'approved'
        ORDER BY f.name`,
    )
    .then((x) => x.rows)
    .catch((): FleetMemberRow[] => []);
  const fleets = new Map<number, { name: string; rows: typeof fm }>();
  for (const r of fm) {
    const f = fleets.get(r.fleet_id) ?? { name: r.name, rows: [] };
    if (r.user_id) f.rows.push(r);
    fleets.set(r.fleet_id, f);
  }
  return {
    all: everyone.size,
    byRole: [...byRole.entries()]
      .map(([role, users]) => ({ role, count: users.size }))
      .sort((a, b) => a.role.localeCompare(b.role)),
    fleets: [...fleets.entries()].map(([id, f]) => ({ id, name: f.name, reach: fleetReach(f.rows) })),
    fleetsAll: fleetReach(fm.filter((r) => r.user_id)),
  };
}
