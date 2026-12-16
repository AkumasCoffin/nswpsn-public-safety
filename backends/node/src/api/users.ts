/**
 * User + role management.
 *
 * Mirrors python external_api_proxy.py:13996-14169.
 *   GET    /api/users
 *   PUT    /api/users/:userId/roles            — replace all roles (atomic)
 *   POST   /api/users/:userId/roles            — add a single role
 *   DELETE /api/users/:userId/roles/:role      — remove a single role
 *
 * GET /api/users combines a Supabase Auth Admin API listing (the source
 * of truth for the user objects themselves — email, last sign-in, etc.)
 * with the user_roles rows in our Postgres. Without SUPABASE_URL and
 * SUPABASE_SERVICE_ROLE_KEY the python handler returns 503 with
 *   { error: 'Supabase not configured' }
 * — we match that exactly.
 *
 * Auth: these endpoints require a verified Supabase user (JWT) with the
 * right role — NOT just the public NSWPSN_API_KEY (which is handed to
 * every visitor via /api/config, so key-only gating was effectively
 * unauthenticated). Reads require owner|team_member (canManageUsers).
 *
 * Role mutations are tiered: owners and team members can add/remove the
 * feature roles (map:editor, feeder:rf, feeder:poller, wire:*), but
 * ONLY owners may add or remove the privileged roles (team_member, dev,
 * owner). Each mutating handler checks the specific roles being touched
 * against the actor's ownership, so a team member's PUT that carries an
 * unchanged privileged set through the atomic replace still succeeds.
 */
import { Hono } from 'hono';
import { getPool } from '../db/pool.js';
import { log } from '../lib/log.js';
import { config } from '../config.js';
import { getCachedDiscordName, queueDiscordResolve } from '../services/discordUsers.js';
import { USER_TAGS, isKnownTag, grantTag, revokeTag, tagsFor, tagMap } from '../services/userTags.js';
import { revokeApiKey } from '../services/auth/apiKeys.js';
import {
  invalidateUserRolesCache,
  isPrivilegedRole,
  requireRole,
  canManageUsers,
  canAssignPrivilegedRoles,
  isOwner,
  canonicalRole,
  isKnownRole,
  storedRoleNames,
} from '../services/auth/roles.js';

export const usersRouter = new Hono();

const DB_UNAVAILABLE = { error: 'database unavailable' } as const;
const PRIVILEGED_ONLY = {
  error: 'Only owners can add or remove the staff or owner roles.',
} as const;

interface SupabaseIdentity {
  provider?: string;
  identity_data?: Record<string, unknown>;
}

interface SupabaseUser {
  id?: string;
  email?: string;
  created_at?: string;
  last_sign_in_at?: string;
  email_confirmed_at?: string | null;
  user_metadata?: Record<string, unknown>;
  identities?: SupabaseIdentity[];
}

/**
 * Display username for the admin panel. Same priority chain as the
 * JWT-side displayNameFromClaims: explicit username first, then the
 * display/full-name variants (Discord OAuth populates full_name/name),
 * null when nothing is set.
 */
function usernameFromMetadata(meta: Record<string, unknown> | undefined): string | null {
  if (!meta) return null;
  for (const key of ['username', 'display_name', 'full_name', 'name', 'user_name', 'preferred_username']) {
    const v = meta[key];
    if (typeof v === 'string' && v.trim()) return v.trim();
  }
  return null;
}

/**
 * Best-effort single-user display name (username, else email local-part).
 * Returns null when Supabase isn't configured / the user isn't found, so callers
 * can fall back (e.g. to a slice of the user id).
 */
export async function getUsername(userId: string): Promise<string | null> {
  if (!config.SUPABASE_URL || !config.SUPABASE_SERVICE_ROLE_KEY) return null;
  try {
    const res = await fetch(`${config.SUPABASE_URL}/auth/v1/admin/users/${encodeURIComponent(userId)}`, {
      headers: {
        apikey: config.SUPABASE_SERVICE_ROLE_KEY,
        Authorization: `Bearer ${config.SUPABASE_SERVICE_ROLE_KEY}`,
      },
      signal: AbortSignal.timeout(10_000),
    });
    if (!res.ok) return null;
    const u = (await res.json()) as SupabaseUser;
    return usernameFromMetadata(u.user_metadata) ?? u.email?.split('@')[0] ?? null;
  } catch {
    return null;
  }
}

/**
 * Best-effort map of Supabase user id -> display username (email as fallback).
 * Returns an empty map when Supabase isn't configured or the fetch fails, so
 * callers (e.g. the Nodes list) degrade gracefully to showing ids.
 */
export async function getUsernameMap(): Promise<Map<string, string>> {
  const map = new Map<string, string>();
  if (!config.SUPABASE_URL || !config.SUPABASE_SERVICE_ROLE_KEY) return map;
  try {
    const res = await fetch(`${config.SUPABASE_URL}/auth/v1/admin/users?per_page=1000`, {
      headers: {
        apikey: config.SUPABASE_SERVICE_ROLE_KEY,
        Authorization: `Bearer ${config.SUPABASE_SERVICE_ROLE_KEY}`,
      },
      signal: AbortSignal.timeout(15_000),
    });
    if (!res.ok) return map;
    const data = (await res.json()) as SupabaseUsersResponse;
    for (const u of data.users ?? []) {
      const name = usernameFromMetadata(u.user_metadata) ?? u.email ?? null;
      if (name && u.id) map.set(u.id, name);
    }
  } catch {
    /* best-effort — leave the map empty */
  }
  return map;
}

const str = (v: unknown): string | null => (typeof v === 'string' && v.trim() !== '' ? v.trim() : null);

/** The Discord id (snowflake) out of an identity_data / user_metadata bag. */
function discordIdFrom(bag: Record<string, unknown>): string | null {
  return str(bag['provider_id']) ?? str(bag['sub']);
}

/** The Discord display/handle out of an identity_data / user_metadata bag.
 *  Uses only Discord-provided fields — NOT the generic `username`, which can be
 *  an app-set alias unrelated to the Discord account. */
function discordNameFrom(bag: Record<string, unknown>): string | null {
  const cc = bag['custom_claims'];
  const globalName = cc && typeof cc === 'object' ? (cc as Record<string, unknown>)['global_name'] : undefined;
  return (
    str(globalName) ?? str(bag['full_name']) ?? str(bag['name']) ?? str(bag['user_name']) ?? str(bag['preferred_username'])
  );
}

/**
 * Discord linkage for the admin panel:
 *   discord_linked   — the account is a Discord OAuth account.
 *   discord_id       — the Discord user id (snowflake), or the discord_id a user
 *                      typed into the signup form. Used to spot the same person
 *                      signing up under multiple accounts.
 *   discord_username — the Discord handle, resolved from metadata directly.
 *
 * The admin LIST endpoint does not reliably populate `identities`, so we also
 * read the Discord fields Supabase copies into `user_metadata` (iss/provider_id/
 * sub/full_name…) — otherwise every OAuth account shows blank. Exported for tests.
 */
export function discordInfo(u: SupabaseUser): {
  discord_linked: boolean;
  discord_id: string | null;
  discord_username: string | null;
} {
  const identity = (u.identities ?? []).find((i) => i.provider === 'discord');
  const idData = identity?.identity_data ?? {};
  const meta = u.user_metadata ?? {};
  // A Discord OAuth login stamps its issuer into user_metadata even when the
  // identities array is absent from the list response.
  const metaIsDiscord = /discord/i.test(str(meta['iss']) ?? '');

  const linked = identity !== undefined || metaIsDiscord;
  const oauthId = discordIdFrom(idData) ?? (metaIsDiscord ? discordIdFrom(meta) : null);
  // Legacy: the form/approval flow stores a typed handle here (not an OAuth id).
  const legacyId = str(meta['discord_id']);
  const username = discordNameFrom(idData) ?? (metaIsDiscord ? discordNameFrom(meta) : null);

  return {
    discord_linked: linked,
    discord_id: oauthId ?? legacyId,
    discord_username: username,
  };
}
interface SupabaseUsersResponse {
  users?: SupabaseUser[];
}

/**
 * The site account a Discord user id belongs to, if any — so a bug report
 * posted in Discord can be filed under the reporter's account when their
 * Discord is linked. There is no index for this: the link lives only in
 * Supabase auth, so this walks the admin user list the way getUsernameMap
 * does, page by page until the account turns up or the list ends — a
 * linked member past the first page would otherwise file as nobody, with
 * no bell and nothing on their contact page. Reports are a few a day, so
 * a list walk per report is fine.
 * Best-effort: null when unlinked, unknown, or Supabase is unreachable.
 */
export async function findUserByDiscordId(discordId: string): Promise<{ id: string; name: string } | null> {
  const want = discordId.trim();
  if (!want || !config.SUPABASE_URL || !config.SUPABASE_SERVICE_ROLE_KEY) return null;
  const PER_PAGE = 1000;
  const MAX_PAGES = 20;
  try {
    for (let page = 1; page <= MAX_PAGES; page++) {
      const res = await fetch(`${config.SUPABASE_URL}/auth/v1/admin/users?page=${page}&per_page=${PER_PAGE}`, {
        headers: {
          apikey: config.SUPABASE_SERVICE_ROLE_KEY,
          Authorization: `Bearer ${config.SUPABASE_SERVICE_ROLE_KEY}`,
        },
        signal: AbortSignal.timeout(15_000),
      });
      if (!res.ok) return null;
      const data = (await res.json()) as SupabaseUsersResponse;
      const users = data.users ?? [];
      for (const u of users) {
        if (!u.id) continue;
        const d = discordInfo(u);
        // Only an OAuth link counts: the legacy typed-in discord_id is a
        // handle someone wrote on a form, not proof they hold that account.
        if (d.discord_linked && d.discord_id === want) {
          return { id: u.id, name: usernameFromMetadata(u.user_metadata) ?? u.email?.split('@')[0] ?? 'User' };
        }
      }
      if (users.length < PER_PAGE) break;
    }
  } catch {
    /* best-effort */
  }
  return null;
}

interface UserRoleRow {
  user_id: string;
  role: string;
  created_at: Date | string | null;
  granted_by: string | null;
  id: number;
}

// ---------------------------------------------------------------------------
// GET /api/users
// ---------------------------------------------------------------------------
usersRouter.get('/api/users', requireRole(canManageUsers), async (c) => {
  try {
    if (!config.SUPABASE_URL || !config.SUPABASE_SERVICE_ROLE_KEY) {
      return c.json({ error: 'Supabase not configured' }, 503);
    }

    const usersUrl = `${config.SUPABASE_URL}/auth/v1/admin/users`;
    const headers: Record<string, string> = {
      apikey: config.SUPABASE_SERVICE_ROLE_KEY,
      Authorization: `Bearer ${config.SUPABASE_SERVICE_ROLE_KEY}`,
      'Content-Type': 'application/json',
    };

    const usersResponse = await fetch(usersUrl, {
      headers,
      signal: AbortSignal.timeout(15_000),
    });

    if (!usersResponse.ok) {
      const text = await usersResponse.text().catch(() => '');
      log.error({ status: usersResponse.status, text }, 'Failed to fetch users');
      return c.json({ error: 'Failed to fetch users from Supabase' }, 500);
    }

    const usersData = (await usersResponse.json()) as SupabaseUsersResponse;
    const usersList = usersData.users ?? [];

    const pool = await getPool();
    if (!pool) return c.json(DB_UNAVAILABLE, 503);

    const allRoles = await pool.query<UserRoleRow>(
      'SELECT user_id, role, created_at, granted_by, id FROM user_roles',
    );

    const userRolesMap = new Map<string, Array<Record<string, unknown>>>();
    for (const row of allRoles.rows) {
      const list = userRolesMap.get(row.user_id) ?? [];
      list.push({
        role: row.role,
        // Match python's `str(created_at)` — it relies on psycopg's
        // default datetime-to-string repr, which produces 'YYYY-MM-DD
        // HH:MM:SS.ffffff+TZ'. ISO-8601 from `Date.toISOString()` is a
        // close-enough superset (admins read this for audit only — no
        // client parses it). Documented as a deviation.
        granted_at: row.created_at instanceof Date ? row.created_at.toISOString() : row.created_at,
        granted_by: row.granted_by,
        id: row.id,
      });
      userRolesMap.set(row.user_id, list);
    }

    // Badges for everyone on the page in one query — a per-user round trip
    // would be a query storm on a large user list.
    const userTagsMap = await tagMap(pool, usersList.map((u) => u.id ?? null));

    const result = usersList.map((u) => {
      const d = discordInfo(u);
      // Prefer the handle we read straight from metadata. Only when we have a
      // snowflake id but no name do we background-resolve it via the Discord API
      // (cached; fills in on the next load).
      const isSnowflake = d.discord_id !== null && /^\d+$/.test(d.discord_id);
      if (isSnowflake && !d.discord_username) queueDiscordResolve(d.discord_id!);
      return {
        id: u.id,
        email: u.email,
        username: usernameFromMetadata(u.user_metadata),
        ...d,
        discord_username: d.discord_username ?? (isSnowflake ? getCachedDiscordName(d.discord_id) : null),
        created_at: u.created_at,
        last_sign_in: u.last_sign_in_at,
        email_confirmed: u.email_confirmed_at !== null && u.email_confirmed_at !== undefined,
        roles: u.id ? (userRolesMap.get(u.id) ?? []) : [],
        tags: u.id ? (userTagsMap.get(u.id) ?? []) : [],
      };
    });

    result.sort((a, b) => {
      const ae = (a.email ?? '').toLowerCase();
      const be = (b.email ?? '').toLowerCase();
      return ae < be ? -1 : ae > be ? 1 : 0;
    });

    return c.json({ users: result, count: result.length });
  } catch (err) {
    log.error({ err }, 'Error listing users');
    return c.json({ error: 'Failed to list users' }, 500);
  }
});

// ---------------------------------------------------------------------------
// PUT /api/users/:userId/roles  — atomic replace.
// ---------------------------------------------------------------------------
usersRouter.put('/api/users/:userId/roles', requireRole(canManageUsers), async (c) => {
  const userId = c.req.param('userId');
  try {
    const data = (await c.req.json().catch(() => ({}))) as Record<string, unknown>;
    const newRolesRaw = data['roles'];
    const submitted = Array.isArray(newRolesRaw)
      ? newRolesRaw.filter((x): x is string => typeof x === 'string')
      : [];
    // Canonicalise legacy names then reject unknown ones (user_roles.role is
    // free-form TEXT, so an unvalidated name would be stored verbatim).
    const unknown = submitted.filter((r) => !isKnownRole(r));
    if (unknown.length > 0) {
      return c.json({ error: `Unknown role(s): ${unknown.join(', ')}` }, 400);
    }
    // This replace is atomic over ALL roles, so keep the base 'authed' role —
    // dropping it would make the account look like a deleted/incomplete signup.
    const newRoles = [...new Set([...submitted.map(canonicalRole), 'authed'])];

    const pool = await getPool();
    if (!pool) return c.json(DB_UNAVAILABLE, 503);

    // Team members may replace the feature roles but must leave the
    // privileged set exactly as it is — the replace is all-roles-atomic,
    // so compare the target's CURRENT privileged roles against the
    // incoming set and 403 on any difference (add or remove).
    if (!(await canAssignPrivilegedRoles(c.get('userId') as string))) {
      const existing = await pool.query<{ role: string }>(
        'SELECT role FROM user_roles WHERE user_id = $1',
        [userId],
      );
      // Canonicalise the stored names before comparing — otherwise an
      // un-migrated 'team_member' row wouldn't match the incoming 'staff' and
      // a staff actor would get a spurious 403 for an unchanged privileged set.
      const currentPriv = existing.rows
        .map((r) => canonicalRole(r.role))
        .filter(isPrivilegedRole)
        .sort();
      const newPriv = [...new Set(newRoles.filter(isPrivilegedRole))].sort();
      if (currentPriv.join('\x00') !== newPriv.join('\x00')) {
        return c.json(PRIVILEGED_ONLY, 403);
      }
    }

    // Atomic: DELETE then INSERT in one transaction so a concurrent
    // reader never sees a partial role set. Python issues both
    // statements on the same connection but without a wrapping
    // BEGIN/COMMIT — that's a latent bug in python; we fix it on the
    // way through (the externally observable result is identical).
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      await client.query('DELETE FROM user_roles WHERE user_id = $1', [userId]);
      for (const role of newRoles) {
        await client.query(
          `INSERT INTO user_roles (user_id, role, granted_by)
           VALUES ($1, $2, 'admin')
           ON CONFLICT (user_id, role) DO NOTHING`,
          [userId, role],
        );
      }
      await client.query('COMMIT');
    } catch (err) {
      await client.query('ROLLBACK').catch(() => undefined);
      throw err;
    } finally {
      client.release();
    }

    invalidateUserRolesCache(userId);
    log.info({ userId, roles: newRoles }, 'Updated user roles');
    return c.json({ success: true, user_id: userId, roles: newRoles });
  } catch (err) {
    log.error({ err, userId }, 'Error updating user roles');
    return c.json({ error: 'Failed to update roles' }, 500);
  }
});

// ---------------------------------------------------------------------------
// POST /api/users/:userId/roles  — add a single role.
// ---------------------------------------------------------------------------
usersRouter.post('/api/users/:userId/roles', requireRole(canManageUsers), async (c) => {
  const userId = c.req.param('userId');
  try {
    const data = (await c.req.json().catch(() => ({}))) as Record<string, unknown>;
    const submitted = data['role'];
    if (typeof submitted !== 'string' || !submitted) {
      return c.json({ error: 'Role is required' }, 400);
    }
    if (!isKnownRole(submitted)) {
      return c.json({ error: `Unknown role: ${submitted}` }, 400);
    }
    const role = canonicalRole(submitted);
    if (isPrivilegedRole(role) && !(await canAssignPrivilegedRoles(c.get('userId') as string))) {
      return c.json(PRIVILEGED_ONLY, 403);
    }

    const pool = await getPool();
    if (!pool) return c.json(DB_UNAVAILABLE, 503);

    await pool.query(
      `INSERT INTO user_roles (user_id, role, granted_by)
       VALUES ($1, $2, 'admin')
       ON CONFLICT (user_id, role) DO NOTHING`,
      [userId, role],
    );

    invalidateUserRolesCache(userId);
    log.info({ userId, role }, 'Added role to user');
    return c.json({ success: true, user_id: userId, added_role: role });
  } catch (err) {
    log.error({ err, userId }, 'Error adding user role');
    return c.json({ error: 'Failed to add role' }, 500);
  }
});

// ---------------------------------------------------------------------------
// DELETE /api/users/:userId/roles/:role
// ---------------------------------------------------------------------------
usersRouter.delete('/api/users/:userId/roles/:role', requireRole(canManageUsers), async (c) => {
  const userId = c.req.param('userId');
  const submitted = c.req.param('role');
  // Canonicalise so removing by either the legacy or current name works.
  const role = canonicalRole(submitted);
  try {
    if (role === 'authed') {
      return c.json({ error: 'The base authed role cannot be removed.' }, 400);
    }
    if (isPrivilegedRole(role) && !(await canAssignPrivilegedRoles(c.get('userId') as string))) {
      return c.json(PRIVILEGED_ONLY, 403);
    }

    const pool = await getPool();
    if (!pool) return c.json(DB_UNAVAILABLE, 503);

    // Delete every name the role may be stored under, so a pre-migration
    // row (legacy or merged-away name) is cleared too.
    await pool.query(
      'DELETE FROM user_roles WHERE user_id = $1 AND role = ANY($2::text[])',
      [userId, [...new Set([...storedRoleNames(role), submitted])]],
    );

    invalidateUserRolesCache(userId);
    log.info({ userId, role }, 'Removed role from user');
    return c.json({ success: true, user_id: userId, removed_role: role });
  } catch (err) {
    log.error({ err, userId, role }, 'Error removing user role');
    return c.json({ error: 'Failed to remove role' }, 500);
  }
});

// ---------------------------------------------------------------------------
// DELETE /api/users/:userId — OWNER-only. Deletes the account entirely: the
// Supabase auth user plus their role rows, feeder tokens, and nodes. An owner
// cannot delete their own account (guards against self-lockout).
// ---------------------------------------------------------------------------
usersRouter.delete('/api/users/:userId', requireRole(isOwner), async (c) => {
  const userId = c.req.param('userId');
  const actingUserId = c.get('userId') as string;
  if (!userId) return c.json({ error: 'user id required' }, 400);
  if (userId === actingUserId) {
    return c.json({ error: "You can't delete your own account." }, 400);
  }
  try {
    const pool = await getPool();
    if (!pool) return c.json(DB_UNAVAILABLE, 503);

    // The Supabase auth user is the source of truth for the account.
    if (!(config.SUPABASE_URL && config.SUPABASE_SERVICE_ROLE_KEY)) {
      return c.json({ error: 'Supabase not configured' }, 503);
    }
    const url = `${config.SUPABASE_URL}/auth/v1/admin/users/${encodeURIComponent(userId)}`;
    const res = await fetch(url, {
      method: 'DELETE',
      headers: {
        apikey: config.SUPABASE_SERVICE_ROLE_KEY,
        Authorization: `Bearer ${config.SUPABASE_SERVICE_ROLE_KEY}`,
      },
      signal: AbortSignal.timeout(15_000),
    });
    // 404 = already gone; treat as success so we still clean up our own rows.
    if (![200, 204, 404].includes(res.status)) {
      const errText = await res.text().catch(() => '');
      log.error({ userId, status: res.status, errText }, 'Failed to delete Supabase user');
      return c.json({ error: `Failed to delete account (status ${res.status})` }, 502);
    }

    // Remove our own records for the user (roles + nodes) in a single
    // transaction so a mid-way failure can't leave a half-cleaned account.
    // Per-node tokens live on the node row (token_hash/token_prefix, migration
    // 039 dropped the old per-user feeder_tokens table), so deleting the nodes
    // removes them too — no separate token delete.
    const client = await pool.connect();
    let revokedPrefixes: string[] = [];
    try {
      await client.query('BEGIN');
      await client.query('DELETE FROM user_roles WHERE user_id = $1', [userId]);
      await client.query('DELETE FROM nodes WHERE user_id = $1', [userId]);
      // Their API keys outlive the account otherwise: resolveApiKey only asks
      // whether the key is live, never whether its owner still exists, and an
      // expiry is optional — so a deleted person kept scripted access to every
      // key-gated route indefinitely.
      const keys = await client.query<{ prefix: string }>(
        `UPDATE api_keys SET revoked_at = now()
          WHERE user_id = $1 AND revoked_at IS NULL RETURNING prefix`,
        [userId],
      );
      revokedPrefixes = keys.rows.map((r) => r.prefix);
      // An approved-but-unclaimed request is a key waiting to be minted, and
      // the deleted account's JWT stays valid for up to an hour — long enough
      // to claim it. Close anything still open.
      await client.query(
        `UPDATE api_key_requests
            SET status = 'rejected', review_note = 'Account deleted',
                reviewed_by = $2, reviewed_at = now()
          WHERE user_id = $1 AND status IN ('pending', 'approved') AND claimed_at IS NULL`,
        [userId, actingUserId],
      );
      await client.query('COMMIT');
    } catch (err) {
      await client.query('ROLLBACK').catch(() => {});
      log.error({ err, userId }, 'Local cleanup failed after Supabase account delete');
      // The Supabase account is already gone; surface the partial failure so the
      // operator knows the local rows still need clearing.
      return c.json({ error: 'Account deleted but local cleanup failed; please retry.' }, 500);
    } finally {
      client.release();
    }

    invalidateUserRolesCache(userId);
    // The rows are already revoked; this is what drops each prefix from the
    // in-process resolve cache, which would otherwise keep answering "live"
    // for up to its TTL.
    for (const prefix of revokedPrefixes) {
      await revokeApiKey(prefix).catch(() => {});
    }
    log.info(
      { userId, by: actingUserId, keysRevoked: revokedPrefixes.length },
      'Deleted user account',
    );
    return c.json({ success: true, user_id: userId });
  } catch (err) {
    log.error({ err, userId }, 'Error deleting user');
    return c.json({ error: 'Failed to delete user' }, 500);
  }
});

// ---------------------------------------------------------------------------
// Profile tags (badges)
//
// Decoration, not permissions — see services/userTags.ts. Gated on
// canManageUsers like the role endpoints, because deciding who is publicly
// labelled an "OG Contributor" is still a staff action even though it grants
// nothing.
// ---------------------------------------------------------------------------

/** The vocabulary, so the staff UI can render a dropdown without hardcoding it. */
usersRouter.get('/api/user-tags', requireRole(canManageUsers), (c) =>
  c.json({ tags: USER_TAGS }));

usersRouter.post('/api/users/:userId/tags', requireRole(canManageUsers), async (c) => {
  const pool = await getPool();
  if (!pool) return c.json({ error: 'database unavailable' }, 503);
  const userId = c.req.param('userId');
  const d = (await c.req.json().catch(() => ({}))) as Record<string, unknown>;
  const tag = typeof d['tag'] === 'string' ? d['tag'] : '';
  if (!isKnownTag(tag)) return c.json({ error: 'unknown tag' }, 400);
  const res = await grantTag(pool, userId, tag, c.get('userId') as string ?? null);
  if (!res.ok) return c.json({ error: res.reason }, 409);
  log.info({ userId, tag, by: c.get('userId') }, 'user tag granted');
  return c.json({ success: true, tags: await tagsFor(pool, userId) });
});

usersRouter.delete('/api/users/:userId/tags/:tag', requireRole(canManageUsers), async (c) => {
  const pool = await getPool();
  if (!pool) return c.json({ error: 'database unavailable' }, 503);
  const userId = c.req.param('userId');
  const tag = c.req.param('tag');
  if (!isKnownTag(tag)) return c.json({ error: 'unknown tag' }, 400);
  await revokeTag(pool, userId, tag);
  log.info({ userId, tag, by: c.get('userId') }, 'user tag revoked');
  return c.json({ success: true, tags: await tagsFor(pool, userId) });
});

export { isPrivilegedRole };
