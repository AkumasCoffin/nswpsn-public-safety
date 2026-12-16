/**
 * Public contributor profiles — a custom avatar (overrides Discord) + social
 * links, shown on Wire posts. Stored in Postgres (user_profiles) so any viewer
 * can read another user's public profile; the avatar image lives in R2.
 *
 *   GET  /api/profiles/:userId        — public read (key-gated like other reads)
 *   PUT  /api/profiles                — the caller upserts their OWN profile
 *   POST /api/profiles/avatar-url     — R2 presigned PUT for the caller's pfp
 */
import { Hono } from 'hono';
import type { Pool } from 'pg';
import { getPool } from '../db/pool.js';
import { log } from '../lib/log.js';
import { requireSupabaseJwt } from '../services/auth/supabaseJwt.js';
import { invalidateUserRolesCache } from '../services/auth/roles.js';
import { emailConfirmedByProvider } from '../services/auth/emailConfirmed.js';
import {
  avatarUrl,
  createImageUploadUrl,
  r2Configured,
  readR2ObjectBytes,
  deleteUnreferencedR2Object,
  r2KeysInUse,
} from '../services/wire.js';
import { tagsFor } from '../services/userTags.js';
import { applicationSchema, fileSignupApplication } from '../services/alerts/fleets.js';
import { notifyStaff } from '../services/staffNotify.js';
import { notify } from '../services/wireComments.js';

export const profilesRouter = new Hono();

const DB_UNAVAILABLE = { error: 'database unavailable' } as const;

/** Normalise a social/website value to an http(s) URL, or null. */
function normUrl(v: unknown): string | null {
  if (typeof v !== 'string') return null;
  const s = v.trim().slice(0, 300);
  if (!s) return null;
  const url = /^https?:\/\//i.test(s) ? s : `https://${s}`;
  // Reject anything that could break out of an href/attribute if the frontend
  // ever mis-escapes it (defence in depth on top of frontend escaping).
  if (/["'<>`\\]/.test(url)) return null;
  return /^https?:\/\/[^\s.]+\.[^\s]+$/i.test(url) ? url : null;
}

interface ProfileRow {
  user_id: string;
  display_name: string | null;
  bio: string | null;
  avatar_key: string | null;
  discord_avatar_url: string | null;
  twitter: string | null;
  facebook: string | null;
  instagram: string | null;
  youtube: string | null;
  website: string | null;
  watermark_default: boolean | null;
  map_prefs: unknown;
}

function shapeProfile(userId: string, row?: ProfileRow): Record<string, unknown> {
  return {
    user_id: userId,
    display_name: row?.display_name ?? null,
    bio: row?.bio ?? null,
    // Custom pfp wins; otherwise fall back to the stored Discord avatar so the
    // picture shows to other viewers (who can't read the user's Supabase metadata).
    avatar_url: avatarUrl(row?.avatar_key, row?.discord_avatar_url, 'large'),
    has_custom_avatar: !!row?.avatar_key,
    twitter: row?.twitter ?? null,
    facebook: row?.facebook ?? null,
    instagram: row?.instagram ?? null,
    youtube: row?.youtube ?? null,
    website: row?.website ?? null,
    // Compose-page default for "watermark my media" — an account preference
    // so it follows the contributor across devices (it used to live only in
    // localStorage). Not sensitive: it says nothing about the media itself.
    watermark_default: row?.watermark_default === true,
  };
}

/**
 * Lifetime reach for a contributor: how many posts they have on The Wire, and
 * the total views and likes those posts have drawn.
 *
 * Counts PUBLISHED, non-taken-down work only — on both the public and the
 * private profile. A private view that also counted drafts would show a bigger
 * number than anyone else can see, which makes the figure mean two different
 * things depending on who is looking.
 *
 * Likes come from wire_likes rather than a denormalised column, so unliking
 * is reflected; views are the counters already maintained on each post.
 * Failure returns zeros rather than throwing — a profile still renders.
 */
async function authorStats(pool: Pool, userId: string): Promise<{ posts: number; views: number; likes: number }> {
  const empty = { posts: 0, views: 0, likes: 0 };
  try {
    const r = await pool.query<{ posts: string; views: string; likes: string }>(
      `WITH mine AS (
         SELECT 'article'::text AS t, id, COALESCE(views, 0) AS views FROM articles
           WHERE author_id = $1 AND status = 'published' AND taken_down_at IS NULL
       )
       SELECT COUNT(*)::int AS posts,
              COALESCE(SUM(mine.views), 0)::bigint AS views,
              (SELECT COUNT(*)::int FROM wire_likes l
                 JOIN mine m ON m.t = l.parent_type AND m.id = l.parent_id) AS likes
         FROM mine`,
    [userId]);
    const row = r.rows[0];
    if (!row) return empty;
    return { posts: Number(row.posts) || 0, views: Number(row.views) || 0, likes: Number(row.likes) || 0 };
  } catch (err) {
    log.warn({ err, userId }, 'profiles: author stats failed');
    return empty;
  }
}

// Constrained to the Supabase user-id shape on purpose. Hono matches in
// registration order, so a bare ':userId' here swallowed the literal
// /api/profiles/map-prefs and /api/profiles/watermark routes further down this
// file: both answered 200 with the profile of a user called "map-prefs", which
// read to the client as "no saved prefs" and "watermark isn't a PNG".
profilesRouter.get('/api/profiles/:userId{[0-9a-fA-F-]{36}}', async (c) => {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  const userId = c.req.param('userId');
  try {
    const [r, stats, tags] = await Promise.all([
      pool.query<ProfileRow>('SELECT * FROM user_profiles WHERE user_id = $1', [userId]),
      authorStats(pool, userId),
      tagsFor(pool, userId),
    ]);
    return c.json({ profile: shapeProfile(userId, r.rows[0]), stats, tags });
  } catch (err) {
    log.error({ err, userId }, 'profiles: get failed');
    return c.json({ error: 'failed to load profile' }, 500);
  }
});

profilesRouter.put('/api/profiles', requireSupabaseJwt, async (c) => {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  const uid = c.get('userId') as string;
  try {
    const d = (await c.req.json().catch(() => ({}))) as Record<string, unknown>;
    const displayName = typeof d['display_name'] === 'string' ? d['display_name'].trim().slice(0, 60) || null : null;
    // Short public bio. Plain text, capped; rendered escaped by the frontend.
    const bio = typeof d['bio'] === 'string' ? d['bio'].trim().slice(0, 500) || null : null;
    const twitter = normUrl(d['twitter']);
    const facebook = normUrl(d['facebook']);
    const instagram = normUrl(d['instagram']);
    const youtube = normUrl(d['youtube']);
    const website = normUrl(d['website']);
    // avatar_key is only written when provided (COALESCE keeps the existing one).
    // Must be a key we minted (under wire/avatars/) — never an arbitrary object.
    let avatarKey = typeof d['avatar_key'] === 'string' && d['avatar_key'] ? d['avatar_key'].slice(0, 200) : null;
    if (avatarKey && !avatarKey.startsWith('wire/avatars/')) avatarKey = null;
    // The prefix alone said nothing about WHOSE avatar it is, and every avatar
    // key is readable from the avatar_url this endpoint hands out. Someone
    // else's object is refused rather than quietly ignored: claiming it would
    // show their picture as yours, and clearing it afterwards deleted it.
    if (avatarKey && (await r2KeysInUse(pool, [avatarKey], uid)).length > 0) {
      return c.json({ error: 'that picture belongs to someone else' }, 400);
    }
    // clear_avatar removes the custom picture (COALESCE alone can't: null
    // means "keep"). The old R2 object is deleted best-effort, AFTER the write
    // so the reference check below sees the cleared row.
    const clearAvatar = d['clear_avatar'] === true;
    let clearedKey: string | null = null;
    if (clearAvatar) {
      avatarKey = null;
      try {
        const prevKey = await pool.query<{ avatar_key: string | null }>(
          'SELECT avatar_key FROM user_profiles WHERE user_id = $1', [uid]);
        clearedKey = prevKey.rows[0]?.avatar_key ?? null;
      } catch { /* the clear still proceeds */ }
    }
    // Discord avatar: prefer the verified JWT claim; fall back to a client-sent
    // value. Stored as a public fallback pfp. COALESCE keeps any existing one.
    const jwtAvatar = c.get('userAvatar');
    const discordAvatar = normUrl(jwtAvatar) ?? normUrl(d['discord_avatar_url']);
    const r = await pool.query<ProfileRow>(
      `INSERT INTO user_profiles (user_id, display_name, bio, avatar_key, discord_avatar_url, twitter, facebook, instagram, youtube, website, updated_at)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,now())
       ON CONFLICT (user_id) DO UPDATE SET
         display_name = $2,
         bio          = $3,
         avatar_key   = CASE WHEN $11::boolean THEN NULL ELSE COALESCE($4, user_profiles.avatar_key) END,
         discord_avatar_url = COALESCE($5, user_profiles.discord_avatar_url),
         twitter = $6, facebook = $7, instagram = $8, youtube = $9, website = $10, updated_at = now()
       RETURNING *`,
      [uid, displayName, bio, avatarKey, discordAvatar, twitter, facebook, instagram, youtube, website, clearAvatar],
    );
    if (clearedKey) deleteUnreferencedR2Object(pool, clearedKey).catch(() => {});
    return c.json({ success: true, profile: shapeProfile(uid, r.rows[0]) });
  } catch (err) {
    log.error({ err, uid }, 'profiles: update failed');
    return c.json({ error: 'failed to save profile' }, 500);
  }
});

// Capture the caller's Discord avatar + display name into their public profile
// without touching any other field. Called on load so a contributor's picture
// AND name show to others (and so they're findable in the co-author search)
// even if they never open the profile editor. Both come from the verified JWT;
// the display name only fills in when currently empty, so a user's own chosen
// name is never overwritten.
/**
 * Grant the roles from an approved-but-unlinked request, matched on email.
 *
 * SECURITY. An email match is the whole authorisation here, so the address has
 * to be one the provider confirmed — otherwise signing up as someone else's
 * address would inherit whatever they were approved for. The JWT's own
 * email_verified claim is the gate, and an absent claim does NOT pass: with
 * confirmation switched on there is no session before confirmation and so no
 * token to present, and if it were ever switched off this must fail closed.
 *
 * The request is linked in the same statement that claims it (supabase_user_id
 * IS NULL in the WHERE, RETURNING to see what was taken), so two page loads
 * racing on first sign-in cannot both grant.
 *
 * Best-effort throughout: this runs on a page load and must never be the
 * reason one fails.
 */
async function claimApprovedRoles(
  pool: Pool,
  uid: string,
  c: { get: (k: 'userEmail' | 'userEmailVerified') => unknown },
): Promise<void> {
  const email = (c.get('userEmail') as string | undefined)?.trim().toLowerCase();
  if (!email || !email.includes('@')) return;
  if (c.get('userEmailVerified') !== true) return;

  try {
    // The claim above is only a cheap pre-filter: it can come from
    // user_metadata, which the user writes. Before anything is linked or
    // granted, Supabase's own email_confirmed_at has to agree — asked only
    // when an unlinked request for this address actually exists, so an
    // ordinary page load costs one indexed SELECT and no network call.
    const waiting = await pool.query(
      `SELECT 1 FROM editor_requests
        WHERE status IN ('pending', 'approved') AND supabase_user_id IS NULL AND lower(email) = $1
        LIMIT 1`,
      [email],
    );
    if ((waiting.rowCount ?? 0) === 0) return;
    if (!(await emailConfirmedByProvider(uid, email))) {
      log.warn({ uid }, 'profiles: email claim not confirmed by Supabase; request left unlinked');
      return;
    }

    // PENDING requests link too, not only approved ones. A request filed
    // while email confirmation was pending is identified by email alone, and
    // until it is linked, check-editor's has_request reports false — which
    // read to the login page as "never signed up" and got real applicants
    // bounced back to the signup form. Linking grants nothing; it just ties
    // the request to the account that now provably owns the address.
    const claimed = await pool.query<{ id: number; status: string; approved_roles: string | null }>(
      `UPDATE editor_requests
          SET supabase_user_id = $1
        WHERE status IN ('pending', 'approved')
          AND supabase_user_id IS NULL
          AND lower(email) = $2
        RETURNING id, status, approved_roles`,
      [uid, email],
    );
    if (claimed.rowCount === 0) return;

    const roles = new Set<string>();
    for (const row of claimed.rows) {
      if (row.status !== 'approved') continue;
      for (const r of String(row.approved_roles || '').split(',')) {
        const v = r.trim();
        if (v) roles.add(v);
      }
    }
    // An approval with no recorded roles predates the column. Linking it is
    // still right — it stops the login guard calling this an incomplete signup
    // — but there is nothing to grant, and inventing something would be worse.
    if (roles.size === 0) {
      const approved = claimed.rows.filter((r) => r.status === 'approved');
      if (approved.length > 0) {
        log.warn(
          { uid, requests: approved.map((r) => r.id) },
          'profiles: linked an approved request with no recorded roles',
        );
      } else {
        log.info(
          { uid, requests: claimed.rows.map((r) => r.id) },
          'profiles: linked pending request(s) to their account',
        );
      }
      return;
    }

    for (const role of roles) {
      await pool.query(
        `INSERT INTO user_roles (user_id, role, granted_by, request_id)
         VALUES ($1, $2, 'sync', $3)
         ON CONFLICT (user_id, role) DO NOTHING`,
        [uid, role, claimed.rows[0]!.id],
      );
    }
    invalidateUserRolesCache(uid);
    log.info(
      { uid, roles: [...roles], requests: claimed.rows.map((r) => r.id) },
      'profiles: granted roles approved before this account was linked',
    );
    // The approval notification for the request-before-account case: the
    // roles only became real THIS moment, so this is when the person is told.
    // (The linked case notifies from the approve handler instead.)
    const display = [...roles].filter((r) => r !== 'authed');
    await notify(pool, {
      userId: uid,
      type: 'account.approved',
      title: 'Your access request was approved',
      body: display.length ? `Roles granted: ${display.join(', ')}` : null,
      link: '/',
    });
  } catch (err) {
    log.warn({ err: (err as Error).message, uid }, 'profiles: role claim failed');
  }
}

profilesRouter.post('/api/profiles/sync', requireSupabaseJwt, async (c) => {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  const uid = c.get('userId') as string;
  const discordAvatar = normUrl(c.get('userAvatar'));
  const jwtName = (c.get('userName') as string | undefined)?.trim().slice(0, 60) || null;
  try {
    // Base role: every authenticated account carries 'authed' (see migration
    // 059). This runs on every logged-in page load, so it's how existing and
    // brand-new accounts alike acquire it. It's also what separates the staff
    // "Users" tab (authed only) from "Members" (authed + a real role).
    const granted = await pool.query(
      `INSERT INTO user_roles (user_id, role, granted_by)
       VALUES ($1, 'authed', 'sync')
       ON CONFLICT (user_id, role) DO NOTHING`,
      [uid],
    );
    if ((granted.rowCount ?? 0) > 0) {
      invalidateUserRolesCache(uid);
      // "Register a Fleet" on the signup page, by someone who had to confirm
      // their email first: the application waited in their user_metadata for
      // this, their first signed-in load. Filed once; staff still approve it.
      const fa = applicationSchema.safeParse(c.get('fleetApplication'));
      if (fa.success) {
        await fileSignupApplication(uid, fa.data)
          .then((id) => id && log.info({ userId: uid, fleetId: id }, 'fleets: application filed from signup'))
          .catch((err) => log.warn({ err: (err as Error).message, userId: uid }, 'fleets: signup application failed'));
      }
      // First time this account has ever been seen.
      //
      // This used to say "New account / Someone signed up" and nothing else,
      // on the reasoning that the display name comes off the Discord JWT and
      // so is usually the person's Discord handle. That made the alert
      // useless: it announced that SOMETHING happened without saying enough
      // to act on, and staff had to go and find the account anyway. The
      // channel is private and already carries node names and applicant
      // emails, so it carries this too.
      //
      // The count is the account's position in the queue — "#412" — which is
      // what makes a run of signups readable as a run rather than as four
      // identical messages. One extra count() per new account only.
      let accountNo: string | null = null;
      try {
        const n = await pool.query<{ n: string }>(
          `SELECT count(*)::text AS n FROM user_roles WHERE role = 'authed'`,
        );
        accountNo = n.rows[0]?.n ? `#${n.rows[0].n}` : null;
      } catch {
        /* a headcount is not worth failing the sync over */
      }
      const email = (c.get('userEmail') as string | undefined) || null;
      const provider = (c.get('userProvider') as string | undefined) || null;
      notifyStaff(pool, {
        kind: 'new_user',
        event: 'new',
        // The account id, so a later edit can find this message and so the
        // alert is traceable back to a row. It was empty before.
        ref: uid,
        title: jwtName || email || 'New account',
        subtitle: null,
        fields: [
          { name: 'Name', value: jwtName },
          { name: 'Email', value: email },
          { name: 'Signed up with', value: provider },
          { name: 'Account', value: accountNo },
          { name: 'User ID', value: uid, inline: false },
        ],
      });
    }

    // Roles approved before this account could be linked to its request.
    //
    // A request submitted while email confirmation was still pending has no
    // session to link, so it reaches the queue identified by email alone.
    // Staff approve it, the person confirms and signs in — and until this ran,
    // nothing connected the two: the approval sat on a row nobody read and the
    // account carried 'authed' and nothing else.
    await claimApprovedRoles(pool, uid, c);

    if (!discordAvatar && !jwtName) return c.json({ success: true, skipped: 'nothing to sync' });
    await pool.query(
      `INSERT INTO user_profiles (user_id, discord_avatar_url, display_name, updated_at)
       VALUES ($1, $2, $3, now())
       ON CONFLICT (user_id) DO UPDATE SET
         discord_avatar_url = COALESCE($2, user_profiles.discord_avatar_url),
         display_name = COALESCE(user_profiles.display_name, $3),
         updated_at = now()`,
      [uid, discordAvatar, jwtName],
    );
    return c.json({ success: true });
  } catch (err) {
    log.error({ err, uid }, 'profiles: sync failed');
    return c.json({ error: 'failed to sync profile' }, 500);
  }
});

profilesRouter.post('/api/profiles/avatar-url', requireSupabaseJwt, async (c) => {
  if (!r2Configured()) return c.json({ error: 'avatar uploads not configured' }, 503);
  const up = await createImageUploadUrl('wire/avatars');
  if (!up) return c.json({ error: 'could not create upload url' }, 503);
  return c.json({ uploadURL: up.uploadURL, key: up.key, publicUrl: up.publicUrl });
});

// ---- custom media watermark (transparent PNG, stamped onto photos) ---------

profilesRouter.post('/api/profiles/watermark-url', requireSupabaseJwt, async (c) => {
  if (!r2Configured()) return c.json({ error: 'watermark uploads not configured' }, 503);
  const up = await createImageUploadUrl('wire/watermarks', 'png');
  if (!up) return c.json({ error: 'could not create upload url' }, 503);
  return c.json({ uploadURL: up.uploadURL, key: up.key });
});

/** Set (or clear, with key:null) the caller's watermark. The old object is
 *  deleted so replaced watermarks don't accrue in R2. */
profilesRouter.put('/api/profiles/watermark', requireSupabaseJwt, async (c) => {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  const uid = c.get('userId') as string;
  try {
    const body = (await c.req.json().catch(() => ({}))) as Record<string, unknown>;
    let key = typeof body['key'] === 'string' ? body['key'].slice(0, 300) : null;
    // Only keys we minted -- never an arbitrary object path.
    if (key && !key.startsWith('wire/watermarks/')) key = null;
    // ...and only one nothing else points at, for the same reason as the
    // avatar above: setting then clearing someone else's key deleted it.
    if (key && (await r2KeysInUse(pool, [key], uid)).length > 0) {
      return c.json({ error: 'that watermark belongs to someone else' }, 400);
    }
    const prev = await pool.query<{ watermark_key: string | null }>(
      'SELECT watermark_key FROM user_profiles WHERE user_id = $1', [uid]);
    await pool.query(
      `INSERT INTO user_profiles (user_id, watermark_key, updated_at)
       VALUES ($1, $2, now())
       ON CONFLICT (user_id) DO UPDATE SET watermark_key = $2, updated_at = now()`,
      [uid, key],
    );
    const old = prev.rows[0]?.watermark_key ?? null;
    if (old && old !== key) deleteUnreferencedR2Object(pool, old).catch(() => {});
    return c.json({ success: true, has_watermark: !!key });
  } catch (err) {
    log.error({ err, uid }, 'profiles: watermark save failed');
    return c.json({ error: 'failed to save watermark' }, 500);
  }
});

/** Set the caller's "watermark my media by default" preference. Its own
 *  endpoint on purpose: PUT /api/profiles replaces the whole profile, so a
 *  compose page writing this through there would wipe the user's bio. */
// ---------------------------------------------------------------------------
// Map filter preferences — the caller's OWN, JWT-gated both ways.
//
// Deliberately not part of the public profile: shapeProfile() is an allowlist
// and map_prefs is not in it, so GET /api/profiles/:userId cannot return this.
// Someone's filter choices say a little about what they watch, and none of it
// is anyone else's business.
//
// The body is opaque to the server. The client owns the shape, versions it
// internally, and is the only thing that reads it back — so there is nothing
// here to validate beyond "is it an object" and "is it a sane size". Validating
// its contents would mean a migration every time a filter is added, which is
// exactly what storing a blob avoids.
// ---------------------------------------------------------------------------

/** Bound on the stored blob. The real thing is a few hundred bytes; this is
 *  large enough never to be hit by honest use and small enough that the column
 *  cannot be used as free storage. */
const MAX_MAP_PREFS_BYTES = 16 * 1024;

profilesRouter.get('/api/profiles/map-prefs', requireSupabaseJwt, async (c) => {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  const uid = c.get('userId') as string;
  try {
    const r = await pool.query<{ map_prefs: unknown }>(
      'SELECT map_prefs FROM user_profiles WHERE user_id = $1',
      [uid],
    );
    // null rather than 404 for "never saved any": the client merges against
    // whatever it has locally, and an absent preference is not an error.
    return c.json({ prefs: r.rows[0]?.map_prefs ?? null });
  } catch (err) {
    log.error({ err, uid }, 'profiles: map prefs read failed');
    return c.json({ error: 'failed to load preferences' }, 500);
  }
});

profilesRouter.put('/api/profiles/map-prefs', requireSupabaseJwt, async (c) => {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  const uid = c.get('userId') as string;
  try {
    const body = (await c.req.json().catch(() => ({}))) as Record<string, unknown>;
    const prefs = body['prefs'];
    if (prefs === null || prefs === undefined) {
      // An explicit clear — the user reset their filters and wants that to
      // follow them too, rather than a stale set coming back on the next device.
      await pool.query(
        `INSERT INTO user_profiles (user_id, map_prefs, updated_at)
         VALUES ($1, NULL, now())
         ON CONFLICT (user_id) DO UPDATE SET map_prefs = NULL, updated_at = now()`,
        [uid],
      );
      return c.json({ success: true, prefs: null });
    }
    if (typeof prefs !== 'object' || Array.isArray(prefs)) {
      return c.json({ error: 'prefs must be an object' }, 400);
    }
    const encoded = JSON.stringify(prefs);
    if (encoded.length > MAX_MAP_PREFS_BYTES) {
      return c.json({ error: 'preferences too large' }, 413);
    }
    await pool.query(
      `INSERT INTO user_profiles (user_id, map_prefs, updated_at)
       VALUES ($1, $2::jsonb, now())
       ON CONFLICT (user_id) DO UPDATE SET map_prefs = $2::jsonb, updated_at = now()`,
      [uid, encoded],
    );
    return c.json({ success: true });
  } catch (err) {
    log.error({ err, uid }, 'profiles: map prefs save failed');
    return c.json({ error: 'failed to save preferences' }, 500);
  }
});

profilesRouter.put('/api/profiles/watermark-default', requireSupabaseJwt, async (c) => {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  const uid = c.get('userId') as string;
  try {
    const body = (await c.req.json().catch(() => ({}))) as Record<string, unknown>;
    const enabled = body['enabled'] === true;
    await pool.query(
      `INSERT INTO user_profiles (user_id, watermark_default, updated_at)
       VALUES ($1, $2, now())
       ON CONFLICT (user_id) DO UPDATE SET watermark_default = $2, updated_at = now()`,
      [uid, enabled],
    );
    return c.json({ success: true, watermark_default: enabled });
  } catch (err) {
    log.error({ err, uid }, 'profiles: watermark default save failed');
    return c.json({ error: 'failed to save preference' }, 500);
  }
});

/** The caller's OWN watermark bytes. Served through the API (not the R2
 *  public host) so the compose pages can draw it onto a canvas without
 *  cross-origin taint. 404 when none is set. */
profilesRouter.get('/api/profiles/watermark', requireSupabaseJwt, async (c) => {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  const uid = c.get('userId') as string;
  try {
    const r = await pool.query<{ watermark_key: string | null }>(
      'SELECT watermark_key FROM user_profiles WHERE user_id = $1', [uid]);
    const key = r.rows[0]?.watermark_key ?? null;
    if (!key) return c.json({ error: 'no watermark' }, 404);
    const bytes = await readR2ObjectBytes(key);
    if (!bytes) return c.json({ error: 'no watermark' }, 404);
    return c.body(new Uint8Array(bytes), 200, {
      'Content-Type': 'image/png',
      'Cache-Control': 'private, max-age=60',
    });
  } catch (err) {
    log.error({ err, uid }, 'profiles: watermark read failed');
    return c.json({ error: 'failed to read watermark' }, 500);
  }
});
