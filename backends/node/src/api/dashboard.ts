/**
 * Discord OAuth-driven dashboard endpoints.
 *
 * Mirrors python external_api_proxy.py:16797-19046. The router covers
 * the Discord OAuth login/callback/logout flow, /api/dashboard/me, the
 * guild channel/role lookups, preset CRUD, mute-state CRUD, and the
 * admin overview / broadcast / cleanup / bot-action / source-health
 * panels.
 *
 * Cookie crypto + server-side session map live in
 * src/services/dashboardSession.ts (HMAC-signed, mirroring python's
 * home-spun signer). The bot-data Postgres pool is in
 * src/services/botDb.ts (third pool, separate from DATABASE_URL and
 * RDIO_DATABASE_URL).
 *
 * Public-prefix (`/api/dashboard/*` is in PUBLIC_ENDPOINT_PREFIXES) so
 * requireApiKey doesn't run — the dashboard authenticates via the
 * session cookie instead.
 */
import { Hono } from 'hono';
import type { Context } from 'hono';
import type { Pool } from 'pg';
import { randomBytes } from 'node:crypto';
import { log } from '../lib/log.js';
import {
  getBotDbPool,
  isBotDbConfigured,
  ensurePresetAuditTable,
  ensureBotActionSigColumn,
} from '../services/botDb.js';
import { getBotActionSecret, signBotAction } from '../services/botActionSign.js';
import {
  DASH_OAUTH_COOKIE,
  DASH_OAUTH_STATE_TTL_SECS,
  DASH_SESSION_COOKIE,
  DASH_SESSION_TTL_SECS,
  DASH_GUILD_REFRESH_INTERVAL_SECS,
  buildClearCookie,
  buildSetCookie,
  dropSession,
  getAdminIds,
  getBotGuildIds,
  getCookieDomain,
  getSessionSecret,
  isAdmin,
  isSecureRequest,
  listActiveSessions,
  loadSession,
  makeCookie,
  newSid,
  parseCookie,
  parseCookieHeader,
  persistSessionPublic,
  putSession,
  type DashSession,
  type OAuthStatePayload,
  type SessionCookiePayload,
  type SessionGuild,
} from '../services/dashboardSession.js';
import {
  DISCORD_API_BASE,
  exchangeCode,
  fetchIdentityAndGuilds,
  refreshUserGuilds,
  type DiscordRawGuild,
} from '../services/discordOauth.js';
import {
  botGet,
  getAppInstallCounts,
  getBotToken,
  getGuildMetaBulk,
  getUserMetaBulk,
  guildIconUrl,
  userAvatarUrl,
} from '../services/discordApi.js';
import { requestIsFirstParty } from '../services/auth/firstParty.js';
import { validateFilters, FilterValidationError } from '../services/dashboardFilterValidator.js';
import {
  ALERT_TYPES,
  canonicalAlertType,
  catalogForClient,
} from '../services/alertCatalog.js';
import {
  getSourceHealthSnapshot,
} from '../services/sourceHealth.js';
import { SwrCache } from '../services/swrCache.js';
import { getPool } from '../db/pool.js';
import { normaliseAgency } from '../lib/pagerAgency.js';
import { learnedAliasMap } from '../services/capcodeAliasSync.js';
import { capcodeAliases } from './node-data.js';

export const dashboardRouter = new Hono();

// -- Discord permission flags. Mirrors python lines 16140-16141.
const MANAGE_CHANNELS = 0x10n;
const ADMINISTRATOR = 0x8n;

// ALERT_TYPES now comes from shared/alert-catalog.json via alertCatalog.ts.
// It used to be a literal here, mirrored by hand from bot.py — which is how a
// build older than the catalog came to reject keys the dashboard was already
// offering, surfacing as bad_request on every save.

const PG_UNIQUE_VIOLATION = '23505';

// Warn-once guard so we don't spam the log on every enqueue when
// BOT_ACTION_SIGNING_SECRET is unset (signing disabled / rollout only).
let _botSignDisabledWarned = false;
function botSignForEnqueue(action: string, requestedBy: string, params: unknown): string | null {
  const secret = getBotActionSecret();
  if (!secret) {
    if (!_botSignDisabledWarned) {
      _botSignDisabledWarned = true;
      log.warn(
        'BOT_ACTION_SIGNING_SECRET is unset — bot-action queue signing DISABLED ' +
          '(rows enqueued without a signature; the bot fails open). Set the same ' +
          'value in the backend and discord-bot .env to enable.',
      );
    }
    return null;
  }
  return signBotAction(secret, action, requestedBy, params);
}

// ---------------------------------------------------------------------------
// Tiny helpers.
// ---------------------------------------------------------------------------
function dashErr(c: Context, code: string, message: string, status: number) {
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  return c.json({ error: code, message }, status as any);
}

/** A database failure: the detail goes to the log, not to the browser. */
function dbErr(c: Context, err: unknown) {
  log.error({ err, path: c.req.path }, 'dashboard: database error');
  return dashErr(c, 'db_error', 'Something went wrong on our side. Try again in a moment.', 500);
}

function getCookieMap(c: Context): Record<string, string> {
  return parseCookieHeader(c.req.header('Cookie'));
}

function isReqSecure(c: Context): boolean {
  return isSecureRequest(c.req.header('X-Forwarded-Proto'), c.req.url);
}

function setSignedCookie(c: Context, name: string, value: string, maxAge: number) {
  const secure = isReqSecure(c);
  const domain = getCookieDomain();
  c.header(
    'Set-Cookie',
    buildSetCookie(name, value, { maxAge, secure, ...(domain ? { domain } : {}) }),
    { append: true },
  );
}

function clearCookie(c: Context, name: string) {
  const secure = isReqSecure(c);
  const domain = getCookieDomain();
  c.header('Set-Cookie', buildClearCookie(name, secure, domain), { append: true });
}

interface NormalisedGuild {
  id: string;
  name: string;
  icon: string | null;
  owner: boolean;
  permissions: string;
  has_bot: boolean;
  manage_channels: boolean;
}

function normaliseGuilds(raw: DiscordRawGuild[], botGuildIds: Set<string>): NormalisedGuild[] {
  const out: NormalisedGuild[] = [];
  for (const g of raw ?? []) {
    let perms = 0n;
    try {
      perms = BigInt(g.permissions ?? 0);
    } catch {
      perms = 0n;
    }
    const gid = String(g.id);
    const owner = Boolean(g.owner);
    const manage = owner || (perms & (MANAGE_CHANNELS | ADMINISTRATOR)) !== 0n;
    out.push({
      id: gid,
      name: g.name ?? '',
      icon: g.icon ?? null,
      owner,
      permissions: String(perms),
      has_bot: botGuildIds.has(gid),
      manage_channels: manage,
    });
  }
  return out;
}

function dashPublicBaseUrl(): string {
  return (process.env['PUBLIC_BASE_URL'] ?? '').replace(/\/+$/, '');
}

function dashFrontendBaseUrl(): string {
  return (
    process.env['DASHBOARD_FRONTEND_URL'] ||
    process.env['DASHBOARD_FRONTEND_BASE'] ||
    dashPublicBaseUrl()
  ).replace(/\/+$/, '');
}

function dashRedirectUri(c: Context): string {
  const env = process.env['DASHBOARD_REDIRECT_URI'];
  if (env) return env;
  const base = dashPublicBaseUrl() || new URL(c.req.url).origin;
  return `${base.replace(/\/+$/, '')}/api/dashboard/auth/callback`;
}

function dashEnabled(): boolean {
  return isBotDbConfigured();
}

// Session-loading helper used inside route handlers. Returns the session
// or sends back the appropriate error response.
async function requireSession(c: Context): Promise<DashSession | Response> {
  if (!dashEnabled()) {
    return dashErr(c, 'dashboard_disabled', 'Dashboard is not configured on this server.', 503);
  }
  if (!getSessionSecret()) {
    return dashErr(c, 'missing_session_secret', 'DASHBOARD_SESSION_SECRET is not configured.', 503);
  }
  const session = await loadSession(c.req.header('Cookie'));
  if (!session) {
    return dashErr(c, 'invalid_session', 'Sign in via /api/dashboard/auth/login.', 401);
  }
  // loadSession slid the server-side expiry forward; the cookie carries its
  // own copy of exp and loadSession rejects on THAT, so without re-issuing it
  // here the sliding window would do nothing — the row would live for 30 days
  // while the browser kept presenting a cookie that expires on the old clock.
  if (session._renewedExp && session._sid) {
    const secret = getSessionSecret();
    if (secret) {
      const refreshed = makeCookie(
        { sid: session._sid, exp: session._renewedExp } as SessionCookiePayload,
        secret,
      );
      setSignedCookie(c, DASH_SESSION_COOKIE, refreshed, DASH_SESSION_TTL_SECS);
    }
  }
  return session;
}

async function requireAdmin(c: Context): Promise<DashSession | Response> {
  const result = await requireSession(c);
  if (result instanceof Response) return result;
  if (!isAdmin(result)) {
    return dashErr(c, 'not_admin', 'Admin access required.', 403);
  }
  return result;
}

// ---------------------------------------------------------------------------
// CSRF: a state-changing dashboard request has to come from one of our own
// pages.
//
// The session cookie is SameSite=None (dashboard.html is served from the site
// host and talks to this API host, so the browser treats the call as
// cross-site), /api/dashboard/* skips the API-key gate, and the handlers below
// authenticate on the cookie alone. That combination meant any other site
// could POST as a signed-in dashboard user — a form with enctype=text/plain
// needs no preflight, and c.req.json() parses the body regardless of its
// content type — queueing bot broadcasts or writing alert presets into their
// guild. Origin / Sec-Fetch-Site is what distinguishes the real page from
// that, and a browser sends it on exactly the requests this has to stop.
//
// GET stays open: reads are already protected by CORS (an attacker page can
// send one but cannot read the response), and the OAuth callback is a
// cross-site top-level navigation with no Origin at all.
// ---------------------------------------------------------------------------
dashboardRouter.use('/api/dashboard/*', async (c, next) => {
  const method = c.req.method.toUpperCase();
  if (method !== 'GET' && method !== 'HEAD' && method !== 'OPTIONS' && !requestIsFirstParty(c)) {
    return dashErr(c, 'bad_origin', 'This request must come from the dashboard.', 403);
  }
  await next();
});

// ---------------------------------------------------------------------------
// L1 defense-in-depth: a router-level guard on every /api/dashboard/admin/*
// path that runs the SAME admin check as requireAdmin BEFORE any admin
// handler executes. Belt-and-suspenders — a future admin route that forgets
// its per-handler requireAdmin call still can't be reached unauthenticated.
// The per-handler requireAdmin calls stay in place (idempotent). This guard
// is scoped to the /admin/ prefix only, so it never touches the OAuth flow
// (/api/dashboard/auth/login | /callback | /logout) or any non-admin route.
// ---------------------------------------------------------------------------
dashboardRouter.use('/api/dashboard/admin/*', async (c, next) => {
  const result = await requireAdmin(c);
  if (result instanceof Response) return result;
  await next();
});

interface GuardEntry { id: string; name: string; permissions: string; owner?: boolean; icon?: string | null }

async function guildGuard(
  c: Context,
  session: DashSession,
  guildId: string,
): Promise<{ entry: GuardEntry } | { err: Response }> {
  // Dashboard admins (DASHBOARD_ADMIN_IDS) may view and edit any guild's
  // presets, even guilds they aren't a member of — this powers the admin
  // "all configs" view. Bypass the membership / Manage-Channels / bot-in-
  // guild checks for them and hand back a synthetic owner-level entry.
  if (isAdmin(session)) {
    return { entry: { id: String(guildId), name: '', permissions: ADMINISTRATOR.toString(), owner: true } };
  }
  const entry = (session.guilds ?? []).find((g) => String(g.id) === String(guildId));
  if (!entry) {
    return { err: dashErr(c, 'guild_not_found', 'You are not a member of that guild.', 403) };
  }
  let perms = 0n;
  try {
    perms = BigInt(entry.permissions ?? 0);
  } catch {
    perms = 0n;
  }
  const owner = Boolean(entry.owner);
  if (!owner && (perms & (MANAGE_CHANNELS | ADMINISTRATOR)) === 0n) {
    return {
      err: dashErr(c, 'forbidden', 'Manage Channels permission is required on this guild.', 403),
    };
  }
  const botGuilds = await getBotGuildIds();
  if (!botGuilds.has(String(guildId))) {
    return {
      err: dashErr(c, 'bot_not_in_guild', 'The AusAware bot is not configured in this guild yet.', 403),
    };
  }
  // The session's guild list is as old as the sign-in (or the last page
  // load). Ask Discord what the member can do now, so someone demoted or
  // removed loses the dashboard within a minute, not when the session ends.
  const live = await liveGuildAccess(session.uid, String(guildId));
  if (live === 'not_member') {
    return { err: dashErr(c, 'guild_not_found', 'You are no longer a member of that server.', 403) };
  }
  if (live === 'forbidden') {
    return {
      err: dashErr(c, 'forbidden', 'Manage Channels permission is required on this guild.', 403),
    };
  }
  return { entry };
}

interface DiscordGuildRaw { owner_id?: string; roles?: Array<{ id: string; permissions?: string }> }
interface DiscordMemberRaw { roles?: string[]; code?: number }
type LiveAccess = 'ok' | 'not_member' | 'forbidden' | 'unknown';

/** Discord's code for "this user is not in the guild" on a member lookup. */
const DISCORD_UNKNOWN_MEMBER = 10007;

/**
 * What a member may do in a guild right now, asked with the bot's token:
 * the guild's owner, or anyone whose roles carry Administrator or Manage
 * Channels. Answers are kept for a minute.
 *
 * 'unknown' means Discord could not be asked (an outage, a rate limit, the
 * bot missing from the guild). The caller then goes by the session alone, as
 * it always did: an outage at Discord should not lock every admin out.
 */
async function liveGuildAccess(uid: string, guildId: string): Promise<LiveAccess> {
  if (!/^\d{1,20}$/.test(uid) || !/^\d{1,20}$/.test(guildId)) return 'unknown';
  const key = `${guildId}:${uid}`;
  const cached = cacheGet<LiveAccess>('access', key);
  if (cached) return cached;
  let out: LiveAccess = 'unknown';
  try {
    let guild = cacheGet<DiscordGuildRaw>('guildraw', guildId);
    if (!guild) {
      const g = await botGet<DiscordGuildRaw>(`/guilds/${guildId}`);
      if (g?.status === 200 && g.body && typeof g.body === 'object' && !Array.isArray(g.body)) {
        guild = g.body as DiscordGuildRaw;
        cacheSet('guildraw', guildId, guild);
      }
    }
    if (guild && Array.isArray(guild.roles)) {
      if (String(guild.owner_id ?? '') === uid) {
        out = 'ok';
      } else {
        const m = await botGet<DiscordMemberRaw>(`/guilds/${guildId}/members/${uid}`);
        const member = (m?.body ?? null) as DiscordMemberRaw | null;
        if (m?.status === 404 && Number(member?.code) === DISCORD_UNKNOWN_MEMBER) {
          out = 'not_member';
        } else if (m?.status === 200 && member && Array.isArray(member.roles)) {
          const mine = new Set([guildId, ...member.roles.map(String)]);
          let perms = 0n;
          for (const r of guild.roles) {
            if (!r || !mine.has(String(r.id))) continue;
            try {
              perms |= BigInt(r.permissions ?? 0);
            } catch {
              /* not a number: no permissions from it */
            }
          }
          out = (perms & (MANAGE_CHANNELS | ADMINISTRATOR)) !== 0n ? 'ok' : 'forbidden';
        }
      }
    }
  } catch (err) {
    log.warn({ err, guildId }, 'dashboard: live permission check failed');
  }
  if (out !== 'unknown') cacheSet('access', key, out);
  return out;
}

// ---------------------------------------------------------------------------
// Auth flow.
// ---------------------------------------------------------------------------

dashboardRouter.get('/api/dashboard/auth/login', (c) => {
  if (!dashEnabled()) {
    return dashErr(c, 'dashboard_disabled', 'Dashboard is not configured on this server.', 503);
  }
  const secret = getSessionSecret();
  if (!secret) {
    return dashErr(c, 'missing_session_secret', 'DASHBOARD_SESSION_SECRET is not configured.', 503);
  }
  const clientId = process.env['DISCORD_CLIENT_ID'] ?? '';
  if (!clientId) {
    return dashErr(c, 'dashboard_disabled', 'DISCORD_CLIENT_ID is not configured.', 503);
  }
  const url = new URL(c.req.url);
  const nextPath = url.searchParams.get('next') ?? '/dashboard.html';
  const safeNext = nextPath.startsWith('/') ? nextPath : '/dashboard.html';

  const noncebuf = randomBytes(16);
  const nonce = noncebuf.toString('base64url');
  const statePayload: OAuthStatePayload = {
    nonce,
    next: safeNext,
    exp: Math.floor(Date.now() / 1000) + DASH_OAUTH_STATE_TTL_SECS,
  };
  const stateCookie = makeCookie(statePayload, secret);

  const params = new URLSearchParams({
    client_id: clientId,
    redirect_uri: dashRedirectUri(c),
    response_type: 'code',
    scope: 'identify guilds',
    state: nonce,
    prompt: 'none',
  });
  const target = `https://discord.com/api/oauth2/authorize?${params.toString()}`;
  setSignedCookie(c, DASH_OAUTH_COOKIE, stateCookie, DASH_OAUTH_STATE_TTL_SECS);
  return c.redirect(target, 302);
});

dashboardRouter.get('/api/dashboard/auth/callback', async (c) => {
  if (!dashEnabled()) {
    return dashErr(c, 'dashboard_disabled', 'Dashboard is not configured on this server.', 503);
  }
  const secret = getSessionSecret();
  if (!secret) {
    return dashErr(c, 'missing_session_secret', 'DASHBOARD_SESSION_SECRET is not configured.', 503);
  }
  const url = new URL(c.req.url);
  const code = url.searchParams.get('code');
  const state = url.searchParams.get('state');
  if (!code || !state) {
    return dashErr(c, 'bad_request', 'Missing code or state.', 400);
  }
  const cookieMap = getCookieMap(c);
  const stateCookieVal = cookieMap[DASH_OAUTH_COOKIE];
  const statePayload = parseCookie<OAuthStatePayload>(stateCookieVal, secret);
  if (!statePayload) {
    return dashErr(c, 'bad_request', 'Invalid OAuth state.', 400);
  }
  if (statePayload.nonce !== state) {
    return dashErr(c, 'bad_request', 'OAuth state mismatch.', 400);
  }
  if ((statePayload.exp ?? 0) < Math.floor(Date.now() / 1000)) {
    return dashErr(c, 'bad_request', 'OAuth state expired.', 400);
  }
  const nextPath = statePayload.next?.startsWith('/') ? statePayload.next : '/dashboard.html';

  const clientId = process.env['DISCORD_CLIENT_ID'];
  const clientSecret = process.env['DISCORD_CLIENT_SECRET'];
  if (!clientId || !clientSecret) {
    return dashErr(c, 'dashboard_disabled', 'Discord OAuth is not configured.', 503);
  }

  let token;
  try {
    token = await exchangeCode({
      clientId,
      clientSecret,
      code,
      redirectUri: dashRedirectUri(c),
    });
  } catch (err) {
    return dashErr(c, 'discord_error', `Token exchange failed: ${(err as Error).message}`, 502);
  }

  let user, guildsRaw;
  try {
    const result = await fetchIdentityAndGuilds(token.access_token);
    user = result.user;
    guildsRaw = result.guilds;
  } catch (err) {
    return dashErr(c, 'discord_error', (err as Error).message, 502);
  }

  const botIds = await getBotGuildIds();
  const guildEntries = normaliseGuilds(guildsRaw, botIds);

  const now = Math.floor(Date.now() / 1000);
  const exp = now + DASH_SESSION_TTL_SECS;
  const sid = newSid();

  const sessionGuilds: SessionGuild[] = guildEntries.map((g) => ({
    id: g.id,
    name: g.name,
    icon: g.icon,
    permissions: g.permissions,
    owner: g.owner,
  }));

  await putSession(sid, {
    uid: String(user.id),
    username: user.username || user.global_name || '',
    avatar: user.avatar ?? null,
    access_token: token.access_token,
    token_type: token.token_type ?? 'Bearer',
    refresh_token: token.refresh_token ?? null,
    guilds: sessionGuilds,
    gfresh: now,
    iat: now,
    exp,
  });

  const sessionCookie = makeCookie({ sid, exp } as SessionCookiePayload, secret);
  const base = dashFrontendBaseUrl() || new URL(c.req.url).origin;
  const redirectTarget = base + nextPath;

  setSignedCookie(c, DASH_SESSION_COOKIE, sessionCookie, DASH_SESSION_TTL_SECS);
  clearCookie(c, DASH_OAUTH_COOKIE);
  return c.redirect(redirectTarget, 302);
});

dashboardRouter.post('/api/dashboard/auth/logout', async (c) => {
  const secret = getSessionSecret();
  if (secret) {
    const cookieMap = getCookieMap(c);
    const payload = parseCookie<SessionCookiePayload>(cookieMap[DASH_SESSION_COOKIE], secret);
    if (payload?.sid) {
      await dropSession(payload.sid);
    }
  }
  clearCookie(c, DASH_SESSION_COOKIE);
  clearCookie(c, DASH_OAUTH_COOKIE);
  return c.body(null, 204);
});

// ---------------------------------------------------------------------------
// /me.
// ---------------------------------------------------------------------------
// The catalog the dashboard renders its chips from. Served rather than
// duplicated in the page so the UI can only ever offer keys this process
// accepts — the two read the same file in the same process.
dashboardRouter.get('/api/dashboard/alert-catalog', (c) =>
  c.json(catalogForClient()),
);

// Choices for a preset's pager incident-type and agency filters
// (filters.pager, read by discord-bot/pager_filters.py). Types are the parsed
// `type` of pager messages archived in the last 14 days, most common first;
// agencies are those messages' agencies plus every agency Pagermon has tagged
// on a capcode alias (pager_capcode_aliases), normalised to the codes the feed
// carries. Cached for ten minutes: the lists change slowly and the archive
// scan is not free.
const PAGER_FILTER_OPTIONS_TTL_MS = 10 * 60 * 1000;
let pagerFilterOptionsCache: {
  at: number;
  value: { types: Array<{ value: string; count: number }>; agencies: Array<{ value: string; count: number }> };
} | null = null;

dashboardRouter.get('/api/dashboard/pager-filter-options', async (c) => {
  const session = await requireSession(c);
  if (session instanceof Response) return session;
  if (pagerFilterOptionsCache && Date.now() - pagerFilterOptionsCache.at < PAGER_FILTER_OPTIONS_TTL_MS) {
    return c.json(pagerFilterOptionsCache.value);
  }
  const pool = await getPool();
  if (!pool) return dashErr(c, 'unavailable', 'The archive database is not configured.', 503);
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await client.query("SET LOCAL statement_timeout = '15s'");
    const typeRows = await client.query<{ v: string; n: string }>(
      `SELECT btrim(data->>'type') AS v, count(DISTINCT source_id) AS n
         FROM archive_misc
        WHERE source = 'pager'
          AND fetched_at >= now() - interval '14 days'
          AND coalesce(btrim(data->>'type'), '') <> ''
        GROUP BY 1
        ORDER BY 2 DESC, 1
        LIMIT 300`,
    );
    const agencyRows = await client.query<{ v: string; n: string }>(
      `SELECT category AS v, count(DISTINCT source_id) AS n
         FROM archive_misc
        WHERE source = 'pager'
          AND fetched_at >= now() - interval '14 days'
          AND coalesce(category, '') <> ''
        GROUP BY 1`,
    );
    await client.query('COMMIT');
    let aliasAgencies: string[] = [];
    try {
      const r = await pool.query<{ agency: string }>(
        "SELECT DISTINCT agency FROM pager_capcode_aliases WHERE coalesce(agency, '') <> ''",
      );
      aliasAgencies = r.rows.map((row) => row.agency);
    } catch (err) {
      log.debug({ err }, 'pager filter options: alias agencies unavailable');
    }

    // Same type spelled differently (case/spacing) collapses into its most
    // common spelling, the bot compares them that way.
    const types = new Map<string, { value: string; count: number }>();
    for (const row of typeRows.rows) {
      const key = row.v.replace(/\s+/g, ' ').toUpperCase();
      const cur = types.get(key);
      if (cur) cur.count += Number(row.n) || 0;
      else types.set(key, { value: row.v.replace(/\s+/g, ' '), count: Number(row.n) || 0 });
    }
    const agencies = new Map<string, number>();
    for (const row of agencyRows.rows) {
      const a = normaliseAgency(row.v).toUpperCase();
      if (a) agencies.set(a, (agencies.get(a) ?? 0) + (Number(row.n) || 0));
    }
    for (const raw of aliasAgencies) {
      const a = normaliseAgency(raw).toUpperCase();
      if (a && !agencies.has(a)) agencies.set(a, 0);
    }
    const value = {
      types: [...types.values()].sort((a, b) => b.count - a.count || a.value.localeCompare(b.value)),
      agencies: [...agencies.entries()]
        .map(([v, n]) => ({ value: v, count: n }))
        .sort((a, b) => b.count - a.count || a.value.localeCompare(b.value)),
    };
    pagerFilterOptionsCache = { at: Date.now(), value };
    return c.json(value);
  } catch (err) {
    await client.query('ROLLBACK').catch(() => undefined);
    log.error({ err }, 'dashboard pager_filter_options error');
    return dbErr(c, err);
  } finally {
    client.release();
  }
});

// Every capcode the dashboard's pager capcode picker can offer: Pagermon's
// list as synced into pager_capcode_aliases (services/capcodeAliasSync.ts),
// over the operator's exported CSV. Agency is normalised to the codes the
// pager feed carries so the picker's agency tabs line up with the agency
// filter. Capcodes are stored normalised (leading zeros stripped).
dashboardRouter.get('/api/dashboard/pager-capcodes', async (c) => {
  const session = await requireSession(c);
  if (session instanceof Response) return session;
  const merged = new Map<string, { alias: string; agency: string | null }>();
  try {
    for (const [k, v] of capcodeAliases()) merged.set(k, v);
  } catch (err) {
    log.debug({ err }, 'pager capcodes: CSV unavailable');
  }
  const pool = await getPool();
  if (pool) for (const [k, v] of await learnedAliasMap(pool)) merged.set(k, v);
  const capcodes = [...merged.entries()]
    .map(([capcode, v]) => ({
      capcode,
      alias: v.alias || '',
      agency: normaliseAgency(v.agency ?? '').toUpperCase() || null,
    }))
    .sort((a, b) =>
      (a.agency ?? '~').localeCompare(b.agency ?? '~') ||
      a.alias.localeCompare(b.alias) ||
      a.capcode.localeCompare(b.capcode),
    );
  return c.json({ capcodes });
});

dashboardRouter.get('/api/dashboard/me', async (c) => {
  const session = await requireSession(c);
  if (session instanceof Response) return session;

  const botGuildIds = await getBotGuildIds();
  const now = Math.floor(Date.now() / 1000);

  // Refresh from Discord when stale.
  if (now - Number(session.gfresh ?? 0) > DASH_GUILD_REFRESH_INTERVAL_SECS && session.access_token) {
    const fresh = await refreshUserGuilds(session.access_token, session.token_type ?? 'Bearer');
    if (fresh) {
      const normed = normaliseGuilds(fresh, botGuildIds);
      session.guilds = normed.map((g) => ({
        id: g.id,
        name: g.name,
        icon: g.icon,
        permissions: g.permissions,
        owner: g.owner,
      }));
      session.gfresh = now;
      if (session._sid) {
        void persistSessionPublic(session._sid, session);
      }
    }
  }

  const guildsOut = (session.guilds ?? []).map((g) => {
    const gid = String(g.id);
    let perms = 0n;
    try {
      perms = BigInt(g.permissions ?? 0);
    } catch {
      perms = 0n;
    }
    const isOwner = Boolean(g.owner);
    return {
      id: gid,
      name: g.name ?? '',
      icon_url: guildIconUrl(gid, g.icon),
      has_bot: botGuildIds.has(gid),
      owner: isOwner,
      manage_channels: isOwner || (perms & (MANAGE_CHANNELS | ADMINISTRATOR)) !== 0n,
    };
  });

  let botInviteUrl: string | null = null;
  const clientId = process.env['DISCORD_CLIENT_ID'] ?? '';
  if (clientId) {
    botInviteUrl =
      `https://discord.com/oauth2/authorize?client_id=${clientId}` +
      '&permissions=378091407360&scope=bot+applications.commands';
  }

  return c.json({
    user: {
      id: session.uid,
      username: session.username,
      avatar_url: userAvatarUrl(session.uid, session.avatar),
      is_admin: isAdmin(session),
    },
    guilds: guildsOut,
    bot_invite_url: botInviteUrl,
  });
});

// ---------------------------------------------------------------------------
// Discord channels/roles (cached).
// ---------------------------------------------------------------------------
const DISCORD_CACHE_TTL_MS = 60_000;
interface CacheEntry<T> { ts: number; data: T }
const discordCache = new Map<string, CacheEntry<unknown>>();

function cacheGet<T>(kind: string, key: string): T | null {
  const e = discordCache.get(`${kind}:${key}`);
  if (!e) return null;
  if (Date.now() - e.ts > DISCORD_CACHE_TTL_MS) return null;
  return e.data as T;
}
function cacheSet<T>(kind: string, key: string, data: T) {
  discordCache.set(`${kind}:${key}`, { ts: Date.now(), data });
  // Sweep stale entries (>10x TTL).
  if (discordCache.size > 256) {
    const cutoff = Date.now() - DISCORD_CACHE_TTL_MS * 10;
    for (const [k, v] of discordCache) {
      if (v.ts < cutoff) discordCache.delete(k);
    }
  }
}

interface DiscordChannel { id: string; name?: string; type?: number; position?: number; parent_id?: string | null }
interface DiscordRole { id: string; name?: string; color?: number; position?: number; managed?: boolean }

/** Every channel id in a guild, of any type, as Discord lists them; null when Discord could not be asked. */
async function guildChannelIds(guildId: string): Promise<Set<string> | null> {
  const cached = cacheGet<string[]>('channelids', guildId);
  if (cached) return new Set(cached);
  try {
    const res = await botGet<DiscordChannel[]>(`/guilds/${guildId}/channels`);
    if (res?.status !== 200 || !Array.isArray(res.body)) return null;
    const ids = res.body.filter((ch) => ch && ch.id != null).map((ch) => String(ch.id));
    cacheSet('channelids', guildId, ids);
    return new Set(ids);
  } catch {
    return null;
  }
}

/**
 * A preset may only name a channel of its own guild. Without this, anyone
 * who administers one server with the bot could point a preset at a channel
 * in another, and the bot would post there with nobody in that server able
 * to see the preset or switch it off. Returns the refusal, or null to go on.
 */
async function channelNotInGuild(c: Context, guildId: string, cid: bigint): Promise<Response | null> {
  const ids = await guildChannelIds(guildId);
  if (!ids) {
    return dashErr(c, 'discord_error', 'Could not check that channel with Discord. Try again shortly.', 503);
  }
  if (!ids.has(cid.toString())) {
    return dashErr(c, 'bad_channel', 'That channel is not in this server.', 400);
  }
  return null;
}

dashboardRouter.get('/api/dashboard/guilds/:guildId/channels', async (c) => {
  const session = await requireSession(c);
  if (session instanceof Response) return session;
  const guildId = c.req.param('guildId');
  const guard = await guildGuard(c, session, guildId);
  if ('err' in guard) return guard.err;

  const cached = cacheGet<unknown[]>('channels', guildId);
  if (cached) return c.json(cached);

  const res = await botGet<DiscordChannel[]>(`/guilds/${guildId}/channels`);
  if (res.status === 429) {
    return dashErr(c, 'rate_limited', 'Discord rate limit hit; please retry shortly.', 503);
  }
  if (res.status !== 200 || !Array.isArray(res.body)) {
    return dashErr(
      c,
      'discord_error',
      `Discord responded ${res.status}.`,
      res.status >= 500 ? 502 : 503,
    );
  }
  const channels = res.body
    .filter((ch) => ch && (ch.type === 0 || ch.type === 5))
    .map((ch) => ({
      id: String(ch.id),
      name: ch.name ?? '',
      position: ch.position ?? 0,
      parent_id: ch.parent_id ? String(ch.parent_id) : null,
    }));
  channels.sort((a, b) => {
    const ap = a.parent_id ?? '';
    const bp = b.parent_id ?? '';
    if (ap !== bp) return ap < bp ? -1 : 1;
    return a.position - b.position;
  });
  cacheSet('channels', guildId, channels);
  return c.json(channels);
});

dashboardRouter.get('/api/dashboard/guilds/:guildId/roles', async (c) => {
  const session = await requireSession(c);
  if (session instanceof Response) return session;
  const guildId = c.req.param('guildId');
  const guard = await guildGuard(c, session, guildId);
  if ('err' in guard) return guard.err;

  const cached = cacheGet<unknown[]>('roles', guildId);
  if (cached) return c.json(cached);

  const res = await botGet<DiscordRole[]>(`/guilds/${guildId}/roles`);
  if (res.status === 429) {
    return dashErr(c, 'rate_limited', 'Discord rate limit hit; please retry shortly.', 503);
  }
  if (res.status !== 200 || !Array.isArray(res.body)) {
    return dashErr(
      c,
      'discord_error',
      `Discord responded ${res.status}.`,
      res.status >= 500 ? 502 : 503,
    );
  }
  const roles: Array<{ id: string; name: string; color: number; position: number }> = [];
  for (const r of res.body) {
    if (String(r.id) === String(guildId)) continue;
    if (r.managed) continue;
    roles.push({
      id: String(r.id),
      name: r.name ?? '',
      color: Number(r.color ?? 0),
      position: Number(r.position ?? 0),
    });
  }
  roles.sort((a, b) => b.position - a.position);
  cacheSet('roles', guildId, roles);
  return c.json(roles);
});

// ---------------------------------------------------------------------------
// Preset CRUD.
// ---------------------------------------------------------------------------
interface PresetRow {
  id: number;
  channel_id: number | string;
  name: string;
  alert_types?: string[];
  pager_enabled?: boolean;
  pager_capcodes?: string | null;
  role_ids?: Array<number | string>;
  enabled?: boolean;
  enabled_ping?: boolean;
  type_overrides?: Record<string, { enabled?: boolean; enabled_ping?: boolean }> | null;
  filters?: Record<string, unknown> | null;
  created_at?: Date | string | null;
  updated_at?: Date | string | null;
}

function isoOrNull(v: Date | string | null | undefined): string | null {
  if (!v) return null;
  if (v instanceof Date) return v.toISOString();
  return String(v);
}

function rowToPreset(row: PresetRow): Record<string, unknown> {
  const roleIds = (row.role_ids ?? []).map((r) => String(BigInt(r)));
  // A row saved before a type was renamed or retired still holds the old
  // key. The page resends the whole list on every change, so it is given
  // today's names (the bot folds the same way) and nothing it would be
  // refused for sending back.
  const alertTypes: string[] = [];
  for (const t of row.alert_types ?? []) {
    const canon = typeof t === 'string' ? canonicalAlertType(t) : null;
    if (canon && !alertTypes.includes(canon)) alertTypes.push(canon);
  }
  const overridesRaw = row.type_overrides ?? {};
  const typeOverrides: Record<string, { enabled: boolean; enabled_ping: boolean }> = {};
  if (overridesRaw && typeof overridesRaw === 'object') {
    for (const [k, v] of Object.entries(overridesRaw)) {
      if (!v || typeof v !== 'object') continue;
      typeOverrides[canonicalAlertType(k) ?? k] = {
        enabled: Boolean((v as { enabled?: boolean }).enabled ?? true),
        enabled_ping: Boolean((v as { enabled_ping?: boolean }).enabled_ping ?? true),
      };
    }
  }
  return {
    id: Number(row.id),
    channel_id: String(BigInt(row.channel_id)),
    name: row.name ?? '',
    alert_types: alertTypes,
    pager_enabled: Boolean(row.pager_enabled),
    pager_capcodes: row.pager_capcodes ?? null,
    role_ids: roleIds,
    enabled: Boolean(row.enabled ?? true),
    enabled_ping: Boolean(row.enabled_ping ?? true),
    type_overrides: typeOverrides,
    filters:
      row.filters && typeof row.filters === 'object' ? row.filters : {},
    created_at: isoOrNull(row.created_at),
    updated_at: isoOrNull(row.updated_at),
  };
}

const PRESET_COLS =
  'id, guild_id, channel_id, name, alert_types, pager_enabled, pager_capcodes, ' +
  'role_ids, enabled, enabled_ping, type_overrides, filters, created_at, updated_at';

type AlertTypesParse =
  | { ok: true; types: string[] }
  | { ok: false; message: string };

/**
 * Validate an alert_types array, folding retired keys to their canonical form.
 *
 * Reports the offending key rather than rejecting the array wholesale. The
 * dashboard resends every type on each chip click, so a single unrecognised
 * key used to un-save the types that were already working.
 */
function parseAlertTypes(raw: unknown): AlertTypesParse {
  if (raw == null) return { ok: true, types: [] };
  if (!Array.isArray(raw)) {
    return { ok: false, message: 'alert_types must be an array of strings.' };
  }
  const seen = new Set<string>();
  const out: string[] = [];
  for (const a of raw) {
    if (typeof a !== 'string') {
      return { ok: false, message: 'alert_types must be an array of strings.' };
    }
    const s = a.trim();
    if (!s) continue;
    const canon = canonicalAlertType(s);
    if (!canon) {
      return {
        ok: false,
        message:
          `alert_types contains an unknown type: "${s}". ` +
          'See GET /api/dashboard/alert-catalog for the current set.',
      };
    }
    if (seen.has(canon)) continue;
    seen.add(canon);
    out.push(canon);
  }
  return { ok: true, types: out };
}

function parseRoleIds(raw: unknown): bigint[] | null {
  if (raw == null) return [];
  if (!Array.isArray(raw)) return null;
  const seen = new Set<string>();
  const out: bigint[] = [];
  for (const p of raw) {
    if (p == null) continue;
    const s = String(p).trim();
    if (!s) continue;
    let n: bigint;
    try {
      n = BigInt(s);
    } catch {
      return null;
    }
    const key = n.toString();
    if (seen.has(key)) continue;
    seen.add(key);
    out.push(n);
  }
  return out;
}

// ---------------------------------------------------------------------------
// Preset audit log. Every create / update / delete records who changed what,
// so an unexpected change (e.g. an alert type appearing on a "pager only"
// preset) is traceable on the admin page. Best-effort — a failure here never
// blocks the mutation it's recording.
// ---------------------------------------------------------------------------
const AUDIT_FIELDS = [
  'name', 'channel_id', 'alert_types', 'pager_enabled', 'pager_capcodes',
  'role_ids', 'enabled', 'enabled_ping', 'type_overrides', 'filters',
] as const;

// Deep-normalise so ordering is never mistaken for a change: arrays are
// sorted (recursively) and object keys are sorted. This means e.g. a preset
// whose filters.<alert_type> list is merely re-ordered does NOT register as an
// edit, and the stored from/to render in a stable order. null/undefined
// collapse together.
function auditNormalize(v: unknown): unknown {
  if (Array.isArray(v)) {
    return v
      .map((x) => auditNormalize(x))
      .sort((a, b) => (JSON.stringify(a) < JSON.stringify(b) ? -1 : 1));
  }
  if (v && typeof v === 'object') {
    const src = v as Record<string, unknown>;
    const out: Record<string, unknown> = {};
    for (const k of Object.keys(src).sort()) out[k] = auditNormalize(src[k]);
    return out;
  }
  return v ?? null;
}

function auditSnapshot(row: Record<string, unknown> | null | undefined): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  if (!row) return out;
  for (const f of AUDIT_FIELDS) out[f] = auditNormalize(row[f]);
  return out;
}

function auditDiff(
  before: Record<string, unknown> | null | undefined,
  after: Record<string, unknown> | null | undefined,
): Record<string, { from: unknown; to: unknown }> {
  const changes: Record<string, { from: unknown; to: unknown }> = {};
  for (const f of AUDIT_FIELDS) {
    const b = auditNormalize(before?.[f]);
    const a = auditNormalize(after?.[f]);
    if (JSON.stringify(b) !== JSON.stringify(a)) changes[f] = { from: b, to: a };
  }
  return changes;
}

async function recordPresetAudit(
  pool: Pool,
  entry: {
    presetId: number | null;
    guildId: string;
    channelId?: string | null;
    presetName?: string | null;
    action: 'create' | 'update' | 'delete';
    actor: DashSession;
    changes: Record<string, unknown>;
  },
): Promise<void> {
  try {
    await ensurePresetAuditTable(pool);
    await pool.query(
      `INSERT INTO preset_audit_log
         (preset_id, guild_id, channel_id, preset_name, action, actor_id, actor_name, changes)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb)`,
      [
        entry.presetId,
        entry.guildId,
        entry.channelId ?? null,
        entry.presetName ?? null,
        entry.action,
        entry.actor?.uid ?? null,
        entry.actor?.username ?? null,
        JSON.stringify(entry.changes ?? {}),
      ],
    );
  } catch (err) {
    log.warn({ err }, 'recordPresetAudit failed');
  }
}

dashboardRouter.get('/api/dashboard/guilds/:guildId/presets', async (c) => {
  const session = await requireSession(c);
  if (session instanceof Response) return session;
  const guildId = c.req.param('guildId');
  const guard = await guildGuard(c, session, guildId);
  if ('err' in guard) return guard.err;

  let gid: bigint;
  try {
    gid = BigInt(guildId);
  } catch {
    return dashErr(c, 'bad_request', 'guild_id must be numeric.', 400);
  }
  const pool = await getBotDbPool();
  if (!pool) return dashErr(c, 'dashboard_disabled', 'BOT_DATA_DATABASE_URL is not configured.', 503);

  try {
    const r = await pool.query<PresetRow>(
      `SELECT ${PRESET_COLS} FROM alert_presets WHERE guild_id=$1 ORDER BY channel_id, name`,
      [gid.toString()],
    );
    return c.json({ presets: r.rows.map(rowToPreset) });
  } catch (err) {
    log.error({ err }, 'dashboard presets_get error');
    return dbErr(c, err);
  }
});

dashboardRouter.post('/api/dashboard/guilds/:guildId/presets', async (c) => {
  const session = await requireSession(c);
  if (session instanceof Response) return session;
  const guildId = c.req.param('guildId');
  const guard = await guildGuard(c, session, guildId);
  if ('err' in guard) return guard.err;

  const body = (await c.req.json().catch(() => ({}))) as Record<string, unknown>;
  let gid: bigint;
  let cid: bigint;
  try {
    gid = BigInt(guildId);
    cid = BigInt(String(body['channel_id'] ?? '0'));
  } catch {
    return dashErr(c, 'bad_request', 'channel_id must be numeric.', 400);
  }
  if (cid === 0n) return dashErr(c, 'bad_request', 'channel_id is required.', 400);

  const nameRaw = body['name'];
  if (typeof nameRaw !== 'string') return dashErr(c, 'bad_request', 'name is required.', 400);
  const name = nameRaw.trim();
  if (name.length < 1 || name.length > 64) {
    return dashErr(c, 'bad_request', 'name must be 1-64 characters.', 400);
  }

  const alertTypesParsed = parseAlertTypes(body['alert_types']);
  if (!alertTypesParsed.ok) {
    return dashErr(c, 'bad_request', alertTypesParsed.message, 400);
  }
  const alertTypes = alertTypesParsed.types;
  const roleIds = parseRoleIds(body['role_ids']);
  if (roleIds === null) {
    return dashErr(c, 'bad_request', 'role_ids must be an array of numeric ids.', 400);
  }

  const pagerEnabled = Boolean(body['pager_enabled']);
  const pagerCapcodes = body['pager_capcodes'];
  if (pagerCapcodes != null && typeof pagerCapcodes !== 'string') {
    return dashErr(c, 'bad_request', 'pager_capcodes must be a string.', 400);
  }
  if (alertTypes.length === 0 && !pagerEnabled) {
    return dashErr(
      c,
      'empty_preset',
      'Preset must have at least one alert_type or pager_enabled=true.',
      400,
    );
  }

  const enabled = body['enabled'] === undefined ? true : Boolean(body['enabled']);
  const enabledPing = body['enabled_ping'] === undefined ? true : Boolean(body['enabled_ping']);

  // Filters validation mirrors python's `_dash_validate_filters` —
  // discriminated geofilter union, per-provider severity scales, subtype
  // allow-list, etc. See services/dashboardFilterValidator.ts.
  let filters: Record<string, unknown>;
  try {
    filters = validateFilters(body['filters']);
  } catch (err) {
    if (err instanceof FilterValidationError) {
      return dashErr(c, 'invalid_filters', err.message, 400);
    }
    throw err;
  }

  // Last, because it is the one check that asks Discord.
  const wrongChannel = await channelNotInGuild(c, guildId, cid);
  if (wrongChannel) return wrongChannel;

  const pool = await getBotDbPool();
  if (!pool) return dashErr(c, 'dashboard_disabled', 'BOT_DATA_DATABASE_URL is not configured.', 503);

  try {
    const r = await pool.query<PresetRow>(
      `INSERT INTO alert_presets
         (guild_id, channel_id, name, alert_types, pager_enabled, pager_capcodes,
          role_ids, enabled, enabled_ping, type_overrides, filters, created_at, updated_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, '{}'::jsonb, $10::jsonb, now(), now())
       RETURNING ${PRESET_COLS}`,
      [
        gid.toString(),
        cid.toString(),
        name,
        alertTypes,
        pagerEnabled,
        pagerCapcodes ?? null,
        roleIds.map((b) => b.toString()),
        enabled,
        enabledPing,
        JSON.stringify(filters),
      ],
    );
    if (!r.rows[0]) {
      return dashErr(c, 'db_error', 'INSERT returned no row', 500);
    }
    const created = r.rows[0];
    await recordPresetAudit(pool, {
      presetId: Number(created.id),
      guildId: gid.toString(),
      channelId: cid.toString(),
      presetName: name,
      action: 'create',
      actor: session,
      changes: auditSnapshot(created as unknown as Record<string, unknown>),
    });
    return c.json({ preset: rowToPreset(created) }, 201);
  } catch (err) {
    if ((err as { code?: string }).code === PG_UNIQUE_VIOLATION) {
      return dashErr(
        c,
        'name_conflict',
        'A preset with this name already exists on this channel.',
        409,
      );
    }
    log.error({ err }, 'dashboard presets_create error');
    return dbErr(c, err);
  }
});

dashboardRouter.patch('/api/dashboard/guilds/:guildId/presets/:presetId', async (c) => {
  const session = await requireSession(c);
  if (session instanceof Response) return session;
  const guildId = c.req.param('guildId');
  const presetId = Number(c.req.param('presetId'));
  if (!Number.isSafeInteger(presetId) || presetId <= 0) {
    return dashErr(c, 'bad_request', 'preset_id must be numeric.', 400);
  }
  const guard = await guildGuard(c, session, guildId);
  if ('err' in guard) return guard.err;

  let gid: bigint;
  try {
    gid = BigInt(guildId);
  } catch {
    return dashErr(c, 'bad_request', 'guild_id must be numeric.', 400);
  }

  const body = (await c.req.json().catch(() => ({}))) as Record<string, unknown>;
  const sets: string[] = [];
  const params: unknown[] = [];

  if ('channel_id' in body) {
    let cid: bigint;
    try {
      cid = BigInt(String(body['channel_id']));
    } catch {
      return dashErr(c, 'bad_request', 'channel_id must be numeric.', 400);
    }
    if (cid === 0n) return dashErr(c, 'bad_request', 'channel_id must be non-zero.', 400);
    const wrongChannel = await channelNotInGuild(c, guildId, cid);
    if (wrongChannel) return wrongChannel;
    sets.push(`channel_id=$${params.length + 1}`);
    params.push(cid.toString());
  }
  if ('name' in body) {
    const nm = body['name'];
    if (typeof nm !== 'string') return dashErr(c, 'bad_request', 'name must be a string.', 400);
    const trimmed = nm.trim();
    if (trimmed.length < 1 || trimmed.length > 64) {
      return dashErr(c, 'bad_request', 'name must be 1-64 characters.', 400);
    }
    sets.push(`name=$${params.length + 1}`);
    params.push(trimmed);
  }
  let newAlertTypes: string[] | null = null;
  if ('alert_types' in body) {
    const parsed = parseAlertTypes(body['alert_types']);
    if (!parsed.ok) {
      return dashErr(c, 'bad_request', parsed.message, 400);
    }
    newAlertTypes = parsed.types;
    sets.push(`alert_types=$${params.length + 1}`);
    params.push(newAlertTypes);
  }
  let newPagerEnabled: boolean | null = null;
  if ('pager_enabled' in body) {
    newPagerEnabled = Boolean(body['pager_enabled']);
    sets.push(`pager_enabled=$${params.length + 1}`);
    params.push(newPagerEnabled);
  }
  if ('pager_capcodes' in body) {
    const pc = body['pager_capcodes'];
    if (pc != null && typeof pc !== 'string') {
      return dashErr(c, 'bad_request', 'pager_capcodes must be a string.', 400);
    }
    sets.push(`pager_capcodes=$${params.length + 1}`);
    params.push(pc ?? null);
  }
  if ('role_ids' in body) {
    const rids = parseRoleIds(body['role_ids']);
    if (rids === null) {
      return dashErr(c, 'bad_request', 'role_ids must be an array of numeric ids.', 400);
    }
    sets.push(`role_ids=$${params.length + 1}`);
    params.push(rids.map((b) => b.toString()));
  }
  if ('enabled' in body) {
    sets.push(`enabled=$${params.length + 1}`);
    params.push(Boolean(body['enabled']));
  }
  if ('enabled_ping' in body) {
    sets.push(`enabled_ping=$${params.length + 1}`);
    params.push(Boolean(body['enabled_ping']));
  }
  if ('filters' in body) {
    let normalisedFilters: Record<string, unknown>;
    try {
      normalisedFilters = validateFilters(body['filters']);
    } catch (err) {
      if (err instanceof FilterValidationError) {
        return dashErr(c, 'invalid_filters', err.message, 400);
      }
      throw err;
    }
    sets.push(`filters=$${params.length + 1}::jsonb`);
    params.push(JSON.stringify(normalisedFilters));
  }

  if (sets.length === 0) {
    return dashErr(c, 'bad_request', 'No updatable fields supplied.', 400);
  }

  const pool = await getBotDbPool();
  if (!pool) return dashErr(c, 'dashboard_disabled', 'BOT_DATA_DATABASE_URL is not configured.', 503);

  try {
    const existing = await pool.query<PresetRow>(
      `SELECT ${PRESET_COLS} FROM alert_presets WHERE id=$1 AND guild_id=$2`,
      [presetId, gid.toString()],
    );
    if (existing.rows.length === 0) {
      return dashErr(c, 'not_found', 'Preset not found.', 404);
    }
    const ex = existing.rows[0]!;
    const finalAlertTypes = newAlertTypes ?? (ex.alert_types ?? []);
    const finalPager = newPagerEnabled ?? Boolean(ex.pager_enabled);
    if (finalAlertTypes.length === 0 && !finalPager) {
      return dashErr(
        c,
        'empty_preset',
        'Preset must have at least one alert_type or pager_enabled=true.',
        400,
      );
    }
    sets.push('updated_at=now()');
    const sql =
      `UPDATE alert_presets SET ${sets.join(', ')} ` +
      `WHERE id=$${params.length + 1} AND guild_id=$${params.length + 2} ` +
      `RETURNING ${PRESET_COLS}`;
    params.push(presetId, gid.toString());
    const r = await pool.query<PresetRow>(sql, params);
    if (!r.rows[0]) return dashErr(c, 'not_found', 'Preset not found.', 404);
    const after = r.rows[0];
    const changes = auditDiff(
      ex as unknown as Record<string, unknown>,
      after as unknown as Record<string, unknown>,
    );
    if (Object.keys(changes).length > 0) {
      await recordPresetAudit(pool, {
        presetId: presetId,
        guildId: gid.toString(),
        channelId: String(after.channel_id),
        presetName: after.name,
        action: 'update',
        actor: session,
        changes,
      });
    }
    return c.json({ preset: rowToPreset(after) });
  } catch (err) {
    if ((err as { code?: string }).code === PG_UNIQUE_VIOLATION) {
      return dashErr(
        c,
        'name_conflict',
        'A preset with this name already exists on this channel.',
        409,
      );
    }
    log.error({ err }, 'dashboard presets_patch error');
    return dbErr(c, err);
  }
});

dashboardRouter.delete('/api/dashboard/guilds/:guildId/presets/:presetId', async (c) => {
  const session = await requireSession(c);
  if (session instanceof Response) return session;
  const guildId = c.req.param('guildId');
  const presetId = Number(c.req.param('presetId'));
  if (!Number.isSafeInteger(presetId) || presetId <= 0) {
    return dashErr(c, 'bad_request', 'preset_id must be numeric.', 400);
  }
  const guard = await guildGuard(c, session, guildId);
  if ('err' in guard) return guard.err;

  let gid: bigint;
  try {
    gid = BigInt(guildId);
  } catch {
    return dashErr(c, 'bad_request', 'guild_id must be numeric.', 400);
  }
  const pool = await getBotDbPool();
  if (!pool) return dashErr(c, 'dashboard_disabled', 'BOT_DATA_DATABASE_URL is not configured.', 503);
  try {
    // Snapshot the row before deleting so the audit log keeps what was removed.
    const before = await pool.query<PresetRow>(
      `SELECT ${PRESET_COLS} FROM alert_presets WHERE id=$1 AND guild_id=$2`,
      [presetId, gid.toString()],
    );
    const r = await pool.query(
      'DELETE FROM alert_presets WHERE id=$1 AND guild_id=$2',
      [presetId, gid.toString()],
    );
    if ((r.rowCount ?? 0) === 0) {
      return dashErr(c, 'not_found', 'Preset not found.', 404);
    }
    const ex = before.rows[0];
    await recordPresetAudit(pool, {
      presetId: presetId,
      guildId: gid.toString(),
      channelId: ex ? String(ex.channel_id) : null,
      presetName: ex?.name ?? null,
      action: 'delete',
      actor: session,
      changes: auditSnapshot(ex as unknown as Record<string, unknown>),
    });
    return c.json({ ok: true });
  } catch (err) {
    log.error({ err }, 'dashboard presets_delete error');
    return dbErr(c, err);
  }
});

// ---------------------------------------------------------------------------
// Per-alert-type override mutators on a preset's type_overrides JSONB.
// PUT  sets enabled / enabled_ping for one alert_type.
// DEL  removes the override entry for one alert_type entirely.
// Mirrors python external_api_proxy.py:17800-17909.
// ---------------------------------------------------------------------------
dashboardRouter.put(
  '/api/dashboard/guilds/:guildId/presets/:presetId/type-overrides/:alertType',
  async (c) => {
    const session = await requireSession(c);
    if (session instanceof Response) return session;
    const guildId = c.req.param('guildId');
    const presetId = Number(c.req.param('presetId'));
    const rawAlertType = c.req.param('alertType');
    // Fold retired keys so an override saved under an old name keeps working.
    const alertType = canonicalAlertType(rawAlertType) ?? '';
    if (!Number.isSafeInteger(presetId) || presetId <= 0) {
      return dashErr(c, 'bad_request', 'preset_id must be numeric.', 400);
    }
    if (!alertType) {
      return dashErr(
        c,
        'bad_request',
        `alert_type "${rawAlertType}" is not a known alert type. ` +
          'See GET /api/dashboard/alert-catalog for the current set.',
        400,
      );
    }
    const guard = await guildGuard(c, session, guildId);
    if ('err' in guard) return guard.err;

    let gid: bigint;
    try {
      gid = BigInt(guildId);
    } catch {
      return dashErr(c, 'bad_request', 'guild_id must be numeric.', 400);
    }

    const body = (await c.req.json().catch(() => ({}))) as Record<string, unknown>;
    const hasEnabled = 'enabled' in body && body['enabled'] !== null;
    const hasPing = 'enabled_ping' in body && body['enabled_ping'] !== null;
    if (!hasEnabled && !hasPing) {
      return dashErr(
        c,
        'bad_request',
        'Supply at least one of enabled/enabled_ping; use DELETE to clear.',
        400,
      );
    }
    const enabled = hasEnabled ? Boolean(body['enabled']) : true;
    const enabledPing = hasPing ? Boolean(body['enabled_ping']) : true;
    const overrideValue = JSON.stringify({ enabled, enabled_ping: enabledPing });
    // alertType is allow-list validated above, so it's safe to format
    // into the jsonb path literal {key} that jsonb_set expects.
    const pathLiteral = `{${alertType}}`;

    const pool = await getBotDbPool();
    if (!pool) {
      return dashErr(c, 'dashboard_disabled', 'BOT_DATA_DATABASE_URL is not configured.', 503);
    }
    try {
      const r = await pool.query<PresetRow>(
        `UPDATE alert_presets
            SET type_overrides = jsonb_set(
                     COALESCE(type_overrides, '{}'::jsonb),
                     $1::text[],
                     $2::jsonb,
                     true),
                updated_at = now()
          WHERE id=$3 AND guild_id=$4
          RETURNING ${PRESET_COLS}`,
        [pathLiteral, overrideValue, presetId, gid.toString()],
      );
      if (r.rows.length === 0) {
        return dashErr(c, 'not_found', 'Preset not found.', 404);
      }
      return c.json({ preset: rowToPreset(r.rows[0]!) });
    } catch (err) {
      log.error({ err }, 'dashboard preset_override_put error');
      return dbErr(c, err);
    }
  },
);

dashboardRouter.delete(
  '/api/dashboard/guilds/:guildId/presets/:presetId/type-overrides/:alertType',
  async (c) => {
    const session = await requireSession(c);
    if (session instanceof Response) return session;
    const guildId = c.req.param('guildId');
    const presetId = Number(c.req.param('presetId'));
    const rawAlertType = c.req.param('alertType');
    // Fold retired keys so an override saved under an old name keeps working.
    const alertType = canonicalAlertType(rawAlertType) ?? '';
    if (!Number.isSafeInteger(presetId) || presetId <= 0) {
      return dashErr(c, 'bad_request', 'preset_id must be numeric.', 400);
    }
    if (!alertType) {
      return dashErr(
        c,
        'bad_request',
        `alert_type "${rawAlertType}" is not a known alert type. ` +
          'See GET /api/dashboard/alert-catalog for the current set.',
        400,
      );
    }
    const guard = await guildGuard(c, session, guildId);
    if ('err' in guard) return guard.err;

    let gid: bigint;
    try {
      gid = BigInt(guildId);
    } catch {
      return dashErr(c, 'bad_request', 'guild_id must be numeric.', 400);
    }

    const pool = await getBotDbPool();
    if (!pool) {
      return dashErr(c, 'dashboard_disabled', 'BOT_DATA_DATABASE_URL is not configured.', 503);
    }
    try {
      const r = await pool.query<PresetRow>(
        `UPDATE alert_presets
            SET type_overrides = COALESCE(type_overrides, '{}'::jsonb) #- $1::text[],
                updated_at = now()
          WHERE id=$2 AND guild_id=$3
          RETURNING ${PRESET_COLS}`,
        [[alertType], presetId, gid.toString()],
      );
      if (r.rows.length === 0) {
        return dashErr(c, 'not_found', 'Preset not found.', 404);
      }
      return c.json({ preset: rowToPreset(r.rows[0]!) });
    } catch (err) {
      log.error({ err }, 'dashboard preset_override_delete error');
      return dbErr(c, err);
    }
  },
);

// ---------------------------------------------------------------------------
// Preset stats — stale-while-revalidate. Fresh hits return immediately;
// stale-but-still-valid hits return the cached value AND kick off a
// background refresh; misses block on the DB query. Mirrors python's
// SWR pattern around the same endpoint.
// ---------------------------------------------------------------------------
interface PresetStatsRow {
  preset_id: string | number;
  fires_7d: number | string | null;
  fires_30d: number | string | null;
  last_fire: Date | string | null;
}
interface PresetStatRow {
  preset_id: string;
  fires_7d: number;
  fires_30d: number;
  last_fire: string | null;
}
const PRESET_STATS_FRESH_MS = 60_000;       // 60 s — return without refresh
const PRESET_STATS_STALE_MS = 5 * 60_000;   // 5 min — return + bg refresh
const presetStatsCache = new SwrCache<PresetStatRow[]>();

async function fetchPresetStats(gid: bigint): Promise<PresetStatRow[]> {
  const pool = await getBotDbPool();
  if (!pool) throw new Error('BOT_DATA_DATABASE_URL is not configured.');
  // Push the 30-day filter into the JOIN ON clause so the planner uses
  // the (preset_id, fired_at DESC) partial scan via idx_pfl_preset_fired_at
  // instead of an all-time scan per preset. Production saw a 23s cold
  // call against a guild with ~10 presets and a preset_fire_log that
  // hadn't been cleaned up — the FILTER (...) projection was applied
  // AFTER the join, so every historical fire was read.
  //
  // last_fire is the most recent fire WITHIN 30 days. The cleanup job
  // (cleanup_preset_fire_log at discord-bot/database.py:678) deletes
  // anything older than 30 days anyway, so this matches steady-state
  // behaviour. fires_30d is now COUNT(f.fired_at) since the JOIN
  // already constrained the rows.
  const r = await pool.query<PresetStatsRow>(
    `SELECT p.id AS preset_id,
            COUNT(*) FILTER (WHERE f.fired_at > NOW() - INTERVAL '7 days')  AS fires_7d,
            COUNT(f.fired_at)                                                AS fires_30d,
            MAX(f.fired_at)                                                  AS last_fire
       FROM alert_presets p
       LEFT JOIN preset_fire_log f
              ON f.preset_id = p.id
             AND f.fired_at > NOW() - INTERVAL '30 days'
      WHERE p.guild_id = $1
   GROUP BY p.id`,
    [gid.toString()],
  );
  return r.rows.map((row) => ({
    preset_id: String(row.preset_id),
    fires_7d: Number(row.fires_7d ?? 0),
    fires_30d: Number(row.fires_30d ?? 0),
    last_fire: isoOrNull(row.last_fire),
  }));
}

dashboardRouter.get('/api/dashboard/guilds/:guildId/preset-stats', async (c) => {
  const session = await requireSession(c);
  if (session instanceof Response) return session;
  const guildId = c.req.param('guildId');
  const guard = await guildGuard(c, session, guildId);
  if ('err' in guard) return guard.err;

  let gid: bigint;
  try {
    gid = BigInt(guildId);
  } catch {
    return dashErr(c, 'bad_request', 'guild_id must be numeric.', 400);
  }

  if (!(await getBotDbPool())) {
    return dashErr(c, 'dashboard_disabled', 'BOT_DATA_DATABASE_URL is not configured.', 503);
  }

  // Cold-start stub: if there's no cached value yet, kick off a
  // background refresh and return an empty stub immediately. Without
  // this, the first call after process boot blocks on the
  // preset_fire_log aggregation — production saw a 23s wait while
  // the dashboard spinner sat there. Mirrors python's first-call
  // behaviour the comment below was already describing.
  const swrOpts = {
    fresh: PRESET_STATS_FRESH_MS,
    stale: PRESET_STATS_STALE_MS,
    onError: (err: unknown) => log.warn({ err, guildId }, 'preset_stats refresh failed'),
  };
  if (!presetStatsCache.has(guildId)) {
    presetStatsCache.refresh(guildId, () => fetchPresetStats(gid), swrOpts).catch(() => {});
    return c.json({ stats: [], cache_age_seconds: null, warming: true });
  }

  try {
    const result = await presetStatsCache.get(
      guildId,
      () => fetchPresetStats(gid),
      swrOpts,
    );
    return c.json({
      stats: result.value,
      cache_age_seconds: Math.floor(result.ageMs / 1000),
      ...(result.warming ? { warming: true } : {}),
    });
  } catch (err) {
    log.warn({ err, guildId }, 'preset_stats query failed');
    // Empty stub on hard failure too — frontend renders "warming…"
    // and retries on the next poll.
    return c.json({ stats: [], cache_age_seconds: null, warming: true });
  }
});

// ---------------------------------------------------------------------------
// Mute state.
// ---------------------------------------------------------------------------
interface MuteRow { enabled?: boolean; enabled_ping?: boolean; channel_id?: string | number }

function rowToMute(row: MuteRow, channelMode = false): Record<string, unknown> {
  const base = {
    enabled: Boolean(row.enabled ?? true),
    enabled_ping: Boolean(row.enabled_ping ?? true),
  };
  if (channelMode && row.channel_id != null) {
    return { channel_id: String(BigInt(row.channel_id)), ...base };
  }
  return base;
}

function partialMuteValues(body: Record<string, unknown>):
  | { enabled: boolean | null; enabledPing: boolean | null }
  | { error: string } {
  const hasEnabled = 'enabled' in body && body['enabled'] != null;
  const hasPing = 'enabled_ping' in body && body['enabled_ping'] != null;
  if (!hasEnabled && !hasPing) {
    return { error: 'Supply at least one of enabled/enabled_ping.' };
  }
  return {
    enabled: hasEnabled ? Boolean(body['enabled']) : null,
    enabledPing: hasPing ? Boolean(body['enabled_ping']) : null,
  };
}

dashboardRouter.get('/api/dashboard/guilds/:guildId/mute-state', async (c) => {
  const session = await requireSession(c);
  if (session instanceof Response) return session;
  const guildId = c.req.param('guildId');
  const guard = await guildGuard(c, session, guildId);
  if ('err' in guard) return guard.err;

  let gid: bigint;
  try {
    gid = BigInt(guildId);
  } catch {
    return dashErr(c, 'bad_request', 'guild_id must be numeric.', 400);
  }

  const pool = await getBotDbPool();
  if (!pool) return dashErr(c, 'dashboard_disabled', 'BOT_DATA_DATABASE_URL is not configured.', 503);
  try {
    const g = await pool.query<MuteRow>(
      'SELECT enabled, enabled_ping FROM guild_mute_state WHERE guild_id=$1',
      [gid.toString()],
    );
    const guildState = g.rows[0]
      ? rowToMute(g.rows[0])
      : { enabled: true, enabled_ping: true };
    const ch = await pool.query<MuteRow>(
      'SELECT channel_id, enabled, enabled_ping FROM channel_mute_state ' +
        'WHERE guild_id=$1 ORDER BY channel_id',
      [gid.toString()],
    );
    const channels = ch.rows.map((r) => rowToMute(r, true));
    return c.json({ guild: guildState, channels });
  } catch (err) {
    log.error({ err }, 'dashboard mute_state_get error');
    return dbErr(c, err);
  }
});

dashboardRouter.put('/api/dashboard/guilds/:guildId/mute-state/guild', async (c) => {
  const session = await requireSession(c);
  if (session instanceof Response) return session;
  const guildId = c.req.param('guildId');
  const guard = await guildGuard(c, session, guildId);
  if ('err' in guard) return guard.err;

  let gid: bigint;
  try {
    gid = BigInt(guildId);
  } catch {
    return dashErr(c, 'bad_request', 'guild_id must be numeric.', 400);
  }
  const body = (await c.req.json().catch(() => ({}))) as Record<string, unknown>;
  const partial = partialMuteValues(body);
  if ('error' in partial) return dashErr(c, 'bad_request', partial.error, 400);

  const insEnabled = partial.enabled ?? true;
  const insPing = partial.enabledPing ?? true;

  const pool = await getBotDbPool();
  if (!pool) return dashErr(c, 'dashboard_disabled', 'BOT_DATA_DATABASE_URL is not configured.', 503);
  try {
    const r = await pool.query<MuteRow>(
      `INSERT INTO guild_mute_state (guild_id, enabled, enabled_ping, updated_at)
       VALUES ($1, $2, $3, now())
       ON CONFLICT (guild_id) DO UPDATE SET
         enabled = CASE WHEN $4 THEN EXCLUDED.enabled ELSE guild_mute_state.enabled END,
         enabled_ping = CASE WHEN $5 THEN EXCLUDED.enabled_ping ELSE guild_mute_state.enabled_ping END,
         updated_at = now()
       RETURNING enabled, enabled_ping`,
      [gid.toString(), insEnabled, insPing, partial.enabled !== null, partial.enabledPing !== null],
    );
    return c.json({ guild: rowToMute(r.rows[0] ?? {}) });
  } catch (err) {
    log.error({ err }, 'dashboard mute_state_guild_put error');
    return dbErr(c, err);
  }
});

dashboardRouter.delete('/api/dashboard/guilds/:guildId/mute-state/guild', async (c) => {
  const session = await requireSession(c);
  if (session instanceof Response) return session;
  const guildId = c.req.param('guildId');
  const guard = await guildGuard(c, session, guildId);
  if ('err' in guard) return guard.err;

  let gid: bigint;
  try {
    gid = BigInt(guildId);
  } catch {
    return dashErr(c, 'bad_request', 'guild_id must be numeric.', 400);
  }
  const pool = await getBotDbPool();
  if (!pool) return dashErr(c, 'dashboard_disabled', 'BOT_DATA_DATABASE_URL is not configured.', 503);
  try {
    await pool.query('DELETE FROM guild_mute_state WHERE guild_id=$1', [gid.toString()]);
    return c.json({ ok: true });
  } catch (err) {
    log.error({ err }, 'dashboard mute_state_guild_delete error');
    return dbErr(c, err);
  }
});

dashboardRouter.put(
  '/api/dashboard/guilds/:guildId/mute-state/channels/:channelId',
  async (c) => {
    const session = await requireSession(c);
    if (session instanceof Response) return session;
    const guildId = c.req.param('guildId');
    const channelId = c.req.param('channelId');
    const guard = await guildGuard(c, session, guildId);
    if ('err' in guard) return guard.err;

    let gid: bigint, cid: bigint;
    try {
      gid = BigInt(guildId);
      cid = BigInt(channelId);
    } catch {
      return dashErr(c, 'bad_request', 'guild_id/channel_id must be numeric.', 400);
    }
    if (cid === 0n) return dashErr(c, 'bad_request', 'channel_id must be non-zero.', 400);

    const body = (await c.req.json().catch(() => ({}))) as Record<string, unknown>;
    const partial = partialMuteValues(body);
    if ('error' in partial) return dashErr(c, 'bad_request', partial.error, 400);
    const insEnabled = partial.enabled ?? true;
    const insPing = partial.enabledPing ?? true;

    const pool = await getBotDbPool();
    if (!pool) return dashErr(c, 'dashboard_disabled', 'BOT_DATA_DATABASE_URL is not configured.', 503);
    try {
      const r = await pool.query<MuteRow>(
        `INSERT INTO channel_mute_state (guild_id, channel_id, enabled, enabled_ping, updated_at)
         VALUES ($1, $2, $3, $4, now())
         ON CONFLICT (guild_id, channel_id) DO UPDATE SET
           enabled = CASE WHEN $5 THEN EXCLUDED.enabled ELSE channel_mute_state.enabled END,
           enabled_ping = CASE WHEN $6 THEN EXCLUDED.enabled_ping ELSE channel_mute_state.enabled_ping END,
           updated_at = now()
         RETURNING channel_id, enabled, enabled_ping`,
        [
          gid.toString(),
          cid.toString(),
          insEnabled,
          insPing,
          partial.enabled !== null,
          partial.enabledPing !== null,
        ],
      );
      return c.json({ channel: rowToMute(r.rows[0] ?? { channel_id: cid.toString() }, true) });
    } catch (err) {
      log.error({ err }, 'dashboard mute_state_channel_put error');
      return dbErr(c, err);
    }
  },
);

dashboardRouter.delete(
  '/api/dashboard/guilds/:guildId/mute-state/channels/:channelId',
  async (c) => {
    const session = await requireSession(c);
    if (session instanceof Response) return session;
    const guildId = c.req.param('guildId');
    const channelId = c.req.param('channelId');
    const guard = await guildGuard(c, session, guildId);
    if ('err' in guard) return guard.err;

    let gid: bigint, cid: bigint;
    try {
      gid = BigInt(guildId);
      cid = BigInt(channelId);
    } catch {
      return dashErr(c, 'bad_request', 'guild_id/channel_id must be numeric.', 400);
    }
    const pool = await getBotDbPool();
    if (!pool) return dashErr(c, 'dashboard_disabled', 'BOT_DATA_DATABASE_URL is not configured.', 503);
    try {
      await pool.query(
        'DELETE FROM channel_mute_state WHERE guild_id=$1 AND channel_id=$2',
        [gid.toString(), cid.toString()],
      );
      return c.json({ ok: true });
    } catch (err) {
      log.error({ err }, 'dashboard mute_state_channel_delete error');
      return dbErr(c, err);
    }
  },
);

// ---------------------------------------------------------------------------
// Admin: overview. SwrCache'd because the underlying work — 7 SQL round-
// trips + a Discord API call — can take 5-15s on a contested DB, which
// stalls the dashboard load. SWR semantics: fresh hits return instantly,
// stale hits serve immediately + refresh in the background, cold miss
// returns a `warming:true` stub immediately so the UI never blocks.
// ---------------------------------------------------------------------------
const ADMIN_OVERVIEW_FRESH_MS = 30_000;
const ADMIN_OVERVIEW_STALE_MS = 5 * 60_000;
const adminOverviewCache = new SwrCache<unknown>();
const ADMIN_OVERVIEW_KEY = 'global';

async function buildAdminOverview(): Promise<unknown> {
  const now = Math.floor(Date.now() / 1000);
  const pool = await getBotDbPool();
  if (!pool) throw new Error('bot db not configured');
    // Run every independent SQL query + the Discord install-counts call
    // in parallel. Previously these ran sequentially, and the per-query
    // round-trip latency stacked up to a 13s cold miss against a remote
    // Postgres + a Discord API call. Each connection in the pool can
    // serve one query at a time, so 7 concurrent queries hits 7
    // connections — well under the pg pool's 10-connection default.
    type APRow = {
      total: number | string | null;
      pager: number | string | null;
      muted: number | string | null;
      guilds_with_presets: number | string | null;
      channels_configured: number | string | null;
    };
    type MSRow = {
      guilds_muted: number | string | null;
      channels_muted: number | string | null;
    };
    type TCRow = { t: string; n: number | string | null };
    type GuildRow = {
      guild_id: string | number;
      preset_count: number | string | null;
      channel_count: number | string | null;
      pager_presets: number | string | null;
      muted_presets: number | string | null;
      last_change: Date | string | null;
    };
    type HURow = {
      uid: string;
      username: string | null;
      avatar: string | null;
      last_seen: number | string | null;
      login_count: number | string | null;
    };
    type CntRow = { n: number | string | null };
    const huEmpty: { rows: HURow[] } = { rows: [] };
    const cntEmpty: { rows: CntRow[] } = { rows: [{ n: 0 }] };
    const [apRes, msRes, tcRes, guildsRes, huRes, cntRes, installCounts] =
      await Promise.all([
        pool.query<APRow>(`
          SELECT
            COUNT(*)                                AS total,
            COUNT(*) FILTER (WHERE pager_enabled)   AS pager,
            COUNT(*) FILTER (WHERE NOT enabled)     AS muted,
            COUNT(DISTINCT guild_id)                AS guilds_with_presets,
            COUNT(DISTINCT (guild_id, channel_id))  AS channels_configured
          FROM alert_presets
        `),
        pool.query<MSRow>(`
          SELECT
            (SELECT COUNT(*) FROM guild_mute_state   WHERE NOT enabled) AS guilds_muted,
            (SELECT COUNT(*) FROM channel_mute_state WHERE NOT enabled) AS channels_muted
        `),
        pool.query<TCRow>(
          'SELECT unnest(alert_types) AS t, COUNT(*) AS n FROM alert_presets GROUP BY t',
        ),
        pool.query<GuildRow>(`
          SELECT guild_id,
                 COUNT(*) AS preset_count,
                 COUNT(DISTINCT channel_id) AS channel_count,
                 SUM(CASE WHEN pager_enabled THEN 1 ELSE 0 END) AS pager_presets,
                 SUM(CASE WHEN NOT enabled THEN 1 ELSE 0 END) AS muted_presets,
                 MAX(updated_at) AS last_change
            FROM alert_presets
        GROUP BY guild_id
        ORDER BY preset_count DESC
        `),
        pool
          .query<HURow>(
            'SELECT uid, username, avatar, ' +
              'EXTRACT(EPOCH FROM last_seen)::bigint AS last_seen, ' +
              'login_count FROM dashboard_users ORDER BY last_seen DESC',
          )
          .catch((err) => {
            log.warn({ err }, 'dashboard_users history query failed');
            return huEmpty;
          }),
        pool
          .query<CntRow>('SELECT COUNT(*) AS n FROM dashboard_users')
          .catch((err) => {
            log.warn({ err }, 'dashboard_users count query failed');
            return cntEmpty;
          }),
        getAppInstallCounts(),
      ]);

    const ap = apRes.rows[0] ?? {
      total: 0, pager: 0, muted: 0, guilds_with_presets: 0, channels_configured: 0,
    };
    const ms = msRes.rows[0] ?? { guilds_muted: 0, channels_muted: 0 };

    const typeCounts: Record<string, number> = {};
    for (const t of ALERT_TYPES) typeCounts[t] = 0;
    for (const r of tcRes.rows) {
      if (r.t in typeCounts) typeCounts[r.t] = Number(r.n ?? 0);
    }

    // Pull guild names/icons via the bot token, batched. Returns blanks
    // for any gid Discord couldn't resolve (bot left, transient API error)
    // — admin UI just shows the gid in that case. Has to wait on
    // guildsRes to know which gids to look up.
    const guildIds = guildsRes.rows.map((r) => String(r.guild_id));
    const metaMap = await getGuildMetaBulk(guildIds);
    // Resolve guild owner display names so the admin can tell which server
    // belongs to whom. Owners are usually NOT dashboard users, so look them
    // up via the bot token (cached). One lookup per distinct owner.
    const ownerIds = Array.from(
      new Set(
        guildIds
          .map((gid) => metaMap.get(gid)?.owner_id)
          .filter((v): v is string => Boolean(v)),
      ),
    );
    const ownerMetaMap = await getUserMetaBulk(ownerIds);
    const guildsOut = guildsRes.rows.map((r) => {
      const gid = String(r.guild_id);
      const meta = metaMap.get(gid);
      const ownerId = meta?.owner_id ?? null;
      return {
        guild_id: gid,
        name: meta?.name ?? '',
        icon_url: meta?.icon_url ?? '',
        owner_id: ownerId,
        owner_name: ownerId ? (ownerMetaMap.get(ownerId)?.username ?? '') : '',
        preset_count: Number(r.preset_count ?? 0),
        channel_count: Number(r.channel_count ?? 0),
        pager_presets: Number(r.pager_presets ?? 0),
        muted_presets: Number(r.muted_presets ?? 0),
        last_change: isoOrNull(r.last_change),
      };
    });

    // Snapshot live sessions before building the user list. A user is
    // "active" if any unexpired session in the in-memory map names them.
    // Track the freshest session per uid so the row's session_age_seconds
    // reflects the current visit, not the historical last_seen.
    const activeSessions = listActiveSessions();
    const sessionsByUid = new Map<string, { iat: number; exp: number; lastSeen: number; sessionCount: number; guilds: number }>();
    for (const s of activeSessions) {
      const uid = String(s.uid);
      const lastSeen = s.last_seen ?? s.iat;
      const existing = sessionsByUid.get(uid);
      if (!existing) {
        sessionsByUid.set(uid, { iat: s.iat, exp: s.exp, lastSeen, sessionCount: 1, guilds: s.guilds.length });
      } else {
        existing.sessionCount += 1;
        if (s.guilds.length > existing.guilds) existing.guilds = s.guilds.length;
        if (lastSeen > existing.lastSeen) existing.lastSeen = lastSeen;
        if (s.iat < existing.iat) existing.iat = s.iat;
      }
    }
    const activeUidSet = new Set(sessionsByUid.keys());

    const seenUids = new Set<string>();
    const historicalUsers: unknown[] = huRes.rows.map((r) => {
      const uid = String(r.uid);
      seenUids.add(uid);
      const live = sessionsByUid.get(uid);
      const lastSeenTs = live ? live.lastSeen : Number(r.last_seen ?? 0);
      const sessionStart = live ? live.iat : Number(r.last_seen ?? 0);
      return {
        uid,
        username: r.username ?? '',
        avatar_url: userAvatarUrl(uid, r.avatar),
        // A user's servers are held on their session, not stored. Signed
        // out, the count is not known: null, not a zero that reads as
        // "manages no servers".
        guild_count: live ? live.guilds : null,
        age_seconds: Math.max(0, now - lastSeenTs),
        session_age_seconds: Math.max(0, now - sessionStart),
        is_admin: getAdminIds().has(uid),
        is_active: activeUidSet.has(uid),
        login_count: Number(r.login_count ?? 0),
      };
    });
    // Merge any live-session users that don't yet have a dashboard_users
    // row — happens when a user's persisted row was wiped or the table
    // was truncated, but the in-memory session is still valid. Without
    // this they'd show as offline / missing in the admin panel.
    for (const s of activeSessions) {
      const uid = String(s.uid);
      if (seenUids.has(uid)) continue;
      seenUids.add(uid);
      historicalUsers.push({
        uid,
        username: s.username,
        avatar_url: userAvatarUrl(uid, s.avatar),
        guild_count: s.guilds.length,
        age_seconds: Math.max(0, now - (s.last_seen ?? s.iat)),
        session_age_seconds: Math.max(0, now - s.iat),
        is_admin: getAdminIds().has(uid),
        is_active: true,
        login_count: 1,
      });
    }
    const usersLifetime = Math.max(Number(cntRes.rows[0]?.n ?? 0), seenUids.size);
    const sessionsActive = activeSessions.length;
    const usersActive = activeUidSet.size;
    const payload = {
      stats: {
        sessions_active: sessionsActive,
        dashboard_users: usersLifetime,
        users_active: usersActive,
        users_total: usersLifetime,
        servers_total: installCounts.servers_total,
        user_installs: installCounts.user_installs,
        guilds_with_presets: Number(ap.guilds_with_presets ?? 0),
        channels_configured: Number(ap.channels_configured ?? 0),
        presets_total: Number(ap.total ?? 0),
        presets_pager: Number(ap.pager ?? 0),
        presets_muted: Number(ap.muted ?? 0),
        guilds_muted: Number(ms.guilds_muted ?? 0),
        channels_muted: Number(ms.channels_muted ?? 0),
        alert_type_counts: typeCounts,
      },
      guilds: guildsOut,
      sessions: historicalUsers,
      admin_ids: Array.from(getAdminIds()).sort(),
      server_time: now,
    };
    return payload;
}

dashboardRouter.get('/api/dashboard/admin/overview', async (c) => {
  const session = await requireAdmin(c);
  if (session instanceof Response) return session;
  if (!(await getBotDbPool())) {
    return dashErr(c, 'dashboard_disabled', 'BOT_DATA_DATABASE_URL is not configured.', 503);
  }
  const swrOpts = {
    fresh: ADMIN_OVERVIEW_FRESH_MS,
    stale: ADMIN_OVERVIEW_STALE_MS,
    onError: (err: unknown) => log.warn({ err }, 'admin_overview refresh failed'),
  };
  if (!adminOverviewCache.has(ADMIN_OVERVIEW_KEY)) {
    adminOverviewCache.refresh(ADMIN_OVERVIEW_KEY, buildAdminOverview, swrOpts).catch(() => {});
    return c.json({ warming: true, server_time: Math.floor(Date.now() / 1000) });
  }
  try {
    const r = await adminOverviewCache.get(ADMIN_OVERVIEW_KEY, buildAdminOverview, swrOpts);
    return c.json(r.value);
  } catch (err) {
    log.error({ err }, 'dashboard admin_overview error');
    return dbErr(c, err);
  }
});

// ---------------------------------------------------------------------------
// Admin: preset audit log. Recent preset create/update/delete events with the
// actor + field-level changes, so an unexpected config change is traceable.
// Optional ?guild=<id> filter, ?limit=<n> (default 100, max 500).
// ---------------------------------------------------------------------------
dashboardRouter.get('/api/dashboard/admin/audit', async (c) => {
  const session = await requireAdmin(c);
  if (session instanceof Response) return session;
  const pool = await getBotDbPool();
  if (!pool) return dashErr(c, 'dashboard_disabled', 'BOT_DATA_DATABASE_URL is not configured.', 503);

  const url = new URL(c.req.url);
  const guildFilter = url.searchParams.get('guild');
  let limit = Number(url.searchParams.get('limit') ?? 100);
  if (!Number.isFinite(limit) || limit <= 0) limit = 100;
  limit = Math.min(limit, 500);

  try {
    await ensurePresetAuditTable(pool);
    const params: unknown[] = [];
    let where = '';
    if (guildFilter) {
      try {
        where = 'WHERE guild_id=$1';
        params.push(BigInt(guildFilter).toString());
      } catch {
        return dashErr(c, 'bad_request', 'guild must be numeric.', 400);
      }
    }
    params.push(limit);
    const r = await pool.query(
      `SELECT id, preset_id, guild_id, channel_id, preset_name, action,
              actor_id, actor_name, changes, created_at
         FROM preset_audit_log ${where}
        ORDER BY created_at DESC
        LIMIT $${params.length}`,
      params,
    );
    const guildIds = Array.from(new Set(r.rows.map((row) => String(row.guild_id))));
    const metaMap = await getGuildMetaBulk(guildIds);
    const entries = r.rows.map((row) => {
      const meta = metaMap.get(String(row.guild_id));
      return {
        id: Number(row.id),
        preset_id: row.preset_id == null ? null : Number(row.preset_id),
        guild_id: String(row.guild_id),
        guild_name: meta?.name ?? '',
        guild_icon_url: meta?.icon_url ?? '',
        channel_id: row.channel_id == null ? null : String(row.channel_id),
        preset_name: row.preset_name ?? '',
        action: row.action,
        actor_id: row.actor_id == null ? null : String(row.actor_id),
        actor_name: row.actor_name ?? '',
        changes: row.changes ?? {},
        created_at: isoOrNull(row.created_at),
      };
    });
    return c.json({ entries, server_time: Math.floor(Date.now() / 1000) });
  } catch (err) {
    log.error({ err }, 'dashboard admin_audit error');
    return dbErr(c, err);
  }
});

// ---------------------------------------------------------------------------
// Admin: broadcast targets + broadcast enqueue.
// ---------------------------------------------------------------------------
// Keyword preference for the "detected" broadcast channel guess. Mirrors
// python's _BCAST_CHANNEL_KEYWORDS at external_api_proxy.py:18600.
const BCAST_CHANNEL_KEYWORDS = [
  'staff-alert', 'staff-alerts', 'bot-alerts', 'bot-log', 'bot-logs',
  'staff', 'admin', 'mods', 'mod', 'dev', 'ops', 'announce', 'team',
];

interface BcastChannel { id: string; name: string; type: number; position: number }

async function fetchBroadcastChannels(
  guildId: string,
): Promise<{ channels: BcastChannel[]; error: string | null }> {
  const cached = cacheGet<BcastChannel[]>('bcast_channels', guildId);
  if (cached) return { channels: cached, error: null };
  const res = await botGet<DiscordChannel[]>(`/guilds/${guildId}/channels`);
  if (res.status !== 200 || !Array.isArray(res.body)) {
    return { channels: [], error: `discord ${res.status}` };
  }
  // Type 0 = GUILD_TEXT, 5 = GUILD_ANNOUNCEMENT
  const out = res.body
    .filter((c) => c && (c.type === 0 || c.type === 5))
    .map<BcastChannel>((c) => ({
      id: String(c.id),
      name: c.name ?? '',
      type: c.type ?? 0,
      position: c.position ?? 0,
    }));
  out.sort((a, b) => a.position - b.position || a.name.localeCompare(b.name));
  cacheSet('bcast_channels', guildId, out);
  return { channels: out, error: null };
}

async function guessBroadcastChannel(
  guildId: string,
  channels: BcastChannel[],
): Promise<BcastChannel | null> {
  if (channels.length === 0) return null;
  for (const kw of BCAST_CHANNEL_KEYWORDS) {
    for (const c of channels) {
      if (c.name.toLowerCase().includes(kw)) return c;
    }
  }
  // Fallback: most-used channel for this guild's alert_presets.
  const pool = await getBotDbPool();
  if (pool) {
    try {
      const r = await pool.query<{ channel_id: string | number }>(
        'SELECT channel_id FROM alert_presets ' +
          'WHERE guild_id = $1 ' +
          'GROUP BY channel_id ORDER BY COUNT(*) DESC LIMIT 1',
        [guildId],
      );
      const cid = r.rows[0]?.channel_id;
      if (cid !== undefined && cid !== null) {
        const cs = String(cid);
        const match = channels.find((c) => c.id === cs);
        if (match) return match;
      }
    } catch {
      // fall through to first-channel default
    }
  }
  return channels[0] ?? null;
}

// Bounded-concurrency map to avoid hammering Discord with N parallel
// channel-list calls. 8 matches python's ThreadPoolExecutor sizing.
async function mapWithConcurrency<I, O>(
  items: I[],
  limit: number,
  fn: (item: I) => Promise<O>,
): Promise<O[]> {
  const out: O[] = new Array(items.length);
  let cursor = 0;
  const workers = Array.from({ length: Math.min(limit, items.length) }, async () => {
    while (true) {
      const i = cursor++;
      if (i >= items.length) return;
      const item = items[i] as I;
      out[i] = await fn(item);
    }
  });
  await Promise.all(workers);
  return out;
}

async function fetchBroadcastTargets(): Promise<unknown[]> {
  const pool = await getBotDbPool();
  if (!pool) throw new Error('bot db not configured');
  const r = await pool.query<{ guild_id: string | number }>(
    'SELECT DISTINCT guild_id FROM alert_presets ORDER BY guild_id',
  );
  const guildIds = r.rows.map((row) => String(row.guild_id));
  const [metaMap, channelResults] = await Promise.all([
    getGuildMetaBulk(guildIds),
    mapWithConcurrency(guildIds, 8, fetchBroadcastChannels),
  ]);
  return Promise.all(
    guildIds.map(async (gid, i) => {
      const meta = metaMap.get(gid);
      const cr = channelResults[i] ?? { channels: [], error: 'fetch_failed' };
      const guess = await guessBroadcastChannel(gid, cr.channels);
      return {
        guild_id: gid,
        guild_name: meta?.name ?? '',
        guild_icon_url: meta?.icon_url ?? '',
        detected_channel_id: guess?.id ?? null,
        detected_channel_name: guess?.name ?? '',
        channels: cr.channels,
        channels_error: cr.error,
      };
    }),
  );
}

const BCAST_TARGETS_FRESH_MS = 60_000;
const BCAST_TARGETS_STALE_MS = 10 * 60_000;
const bcastTargetsSwrCache = new SwrCache<unknown[]>();
const BCAST_TARGETS_KEY = 'global';

dashboardRouter.get('/api/dashboard/admin/broadcast/targets', async (c) => {
  const session = await requireAdmin(c);
  if (session instanceof Response) return session;
  if (!(await getBotDbPool())) {
    return dashErr(c, 'dashboard_disabled', 'BOT_DATA_DATABASE_URL is not configured.', 503);
  }
  const swrOpts = {
    fresh: BCAST_TARGETS_FRESH_MS,
    stale: BCAST_TARGETS_STALE_MS,
    onError: (err: unknown) => log.warn({ err }, 'broadcast_targets refresh failed'),
  };
  if (!bcastTargetsSwrCache.has(BCAST_TARGETS_KEY)) {
    bcastTargetsSwrCache
      .refresh(BCAST_TARGETS_KEY, fetchBroadcastTargets, swrOpts)
      .catch(() => {});
    return c.json({ targets: [], warming: true });
  }
  try {
    const r = await bcastTargetsSwrCache.get(
      BCAST_TARGETS_KEY,
      fetchBroadcastTargets,
      swrOpts,
    );
    return c.json({ targets: r.value });
  } catch (err) {
    log.error({ err }, 'dashboard broadcast_targets error');
    return dbErr(c, err);
  }
});

dashboardRouter.post('/api/dashboard/admin/broadcast', async (c) => {
  const session = await requireAdmin(c);
  if (session instanceof Response) return session;

  const body = (await c.req.json().catch(() => ({}))) as Record<string, unknown>;
  const title = typeof body['title'] === 'string' ? body['title'].trim() : '';
  const description = typeof body['description'] === 'string' ? body['description'].trim() : '';
  const colorHex = typeof body['color'] === 'string' ? body['color'].trim() : '';
  const footer = typeof body['footer'] === 'string' ? body['footer'].trim() : '';
  const url = typeof body['url'] === 'string' ? body['url'].trim() : '';
  const targetsRaw = body['targets'];

  if (!title && !description) {
    return dashErr(c, 'bad_request', 'title or description is required.', 400);
  }
  if (!Array.isArray(targetsRaw) || targetsRaw.length === 0) {
    return dashErr(c, 'bad_request', 'targets must be a non-empty list.', 400);
  }

  const seen = new Set<string>();
  const cleanTargets: Array<{ guild_id: string; channel_id: string }> = [];
  for (const t of targetsRaw) {
    if (!t || typeof t !== 'object') continue;
    const tt = t as Record<string, unknown>;
    const gid = String(tt['guild_id'] ?? '').trim();
    const cid = String(tt['channel_id'] ?? '').trim();
    if (!/^\d+$/.test(gid) || !/^\d+$/.test(cid)) continue;
    if (seen.has(cid)) continue;
    seen.add(cid);
    cleanTargets.push({ guild_id: gid, channel_id: cid });
  }
  if (cleanTargets.length === 0) {
    return dashErr(c, 'bad_request', 'no valid targets after normalisation.', 400);
  }

  const params = {
    title: title.slice(0, 256),
    description: description.slice(0, 4000),
    color: colorHex,
    footer: footer.slice(0, 2048),
    url,
    targets: cleanTargets,
  };
  const requestedBy = String(session.uid ?? '');

  const pool = await getBotDbPool();
  if (!pool) return dashErr(c, 'dashboard_disabled', 'BOT_DATA_DATABASE_URL is not configured.', 503);

  const sig = botSignForEnqueue('broadcast', requestedBy, params);

  try {
    await ensureBotActionSigColumn(pool);
    const r = await pool.query<{ id: number | string }>(
      'INSERT INTO pending_bot_actions (action, params, requested_by, sig) ' +
        "VALUES ('broadcast', $1::jsonb, $2, $3) RETURNING id",
      [JSON.stringify(params), requestedBy, sig],
    );
    const newId = Number(r.rows[0]?.id ?? 0);
    log.info(
      { id: newId, targets: cleanTargets.length, by: requestedBy },
      'dashboard broadcast queued',
    );
    return c.json({ id: newId, queued: true, total: cleanTargets.length }, 202);
  } catch (err) {
    log.error({ err }, 'dashboard broadcast enqueue error');
    return dbErr(c, err);
  }
});

// ---------------------------------------------------------------------------
// Admin: cleanup candidates.
// ---------------------------------------------------------------------------
dashboardRouter.get('/api/dashboard/admin/cleanup/candidates', async (c) => {
  const session = await requireAdmin(c);
  if (session instanceof Response) return session;

  // Authoritative live bot guilds via discord.com.
  const liveRes = await botGet<DiscordRawGuild[]>('/users/@me/guilds');
  if (liveRes.status !== 200 || !Array.isArray(liveRes.body)) {
    return dashErr(c, 'discord_error', `discord ${liveRes.status}`, 502);
  }
  const liveIds = new Set<string>();
  for (const g of liveRes.body) {
    if (g?.id) liveIds.add(String(g.id));
  }

  const pool = await getBotDbPool();
  if (!pool) return dashErr(c, 'dashboard_disabled', 'BOT_DATA_DATABASE_URL is not configured.', 503);

  try {
    const r = await pool.query<{
      guild_id: string | number;
      preset_count: number | string | null;
      channel_count: number | string | null;
      pager_presets: number | string | null;
      last_change: Date | string | null;
    }>(`
      SELECT guild_id,
             COUNT(*) AS preset_count,
             COUNT(DISTINCT channel_id) AS channel_count,
             SUM(CASE WHEN pager_enabled THEN 1 ELSE 0 END) AS pager_presets,
             MAX(updated_at) AS last_change
        FROM alert_presets
    GROUP BY guild_id
    `);
    const candidateRows = r.rows.filter((row) => !liveIds.has(String(row.guild_id)));
    const metaMap = await getGuildMetaBulk(candidateRows.map((row) => String(row.guild_id)));
    const candidates = candidateRows.map((row) => {
      const gid = String(row.guild_id);
      const meta = metaMap.get(gid);
      return {
        guild_id: gid,
        name: meta?.name ?? '',
        icon_url: meta?.icon_url ?? '',
        preset_count: Number(row.preset_count ?? 0),
        channel_count: Number(row.channel_count ?? 0),
        pager_presets: Number(row.pager_presets ?? 0),
        last_change: isoOrNull(row.last_change),
      };
    });
    return c.json({ candidates, bot_guild_count: liveIds.size });
  } catch (err) {
    log.error({ err }, 'dashboard cleanup_candidates error');
    return dbErr(c, err);
  }
});

// ---------------------------------------------------------------------------
// Admin: bot-actions list + enqueue.
// ---------------------------------------------------------------------------
const ALLOWED_BOT_ACTIONS = new Set(['sync', 'test', 'cleanup', 'broadcast']);

const BOT_ACTIONS_FRESH_MS = 15_000;
const BOT_ACTIONS_STALE_MS = 5 * 60_000;
const botActionsCache = new SwrCache<unknown[]>();
const BOT_ACTIONS_KEY = 'global';

async function fetchBotActions(): Promise<unknown[]> {
  const pool = await getBotDbPool();
  if (!pool) throw new Error('bot db not configured');
  // Project the heavy `params` JSONB out of the listing — broadcast actions
  // each store ~3-5 KB of markdown description, and 30 rows worth ships ~100
  // KB per request. The UI only needs the small fields here.
  const r = await pool.query<{
    id: number | string;
    action: string;
    params: Record<string, unknown> | null;
    status: string;
    requested_by: string | null;
    requested_at: Date | string | null;
    claimed_at: Date | string | null;
    completed_at: Date | string | null;
    result: string | null;
    error: string | null;
  }>(
    `SELECT id, action,
            CASE
              WHEN action = 'broadcast'
                THEN jsonb_build_object(
                       'title', params->'title',
                       'color', params->'color',
                       'footer', params->'footer',
                       'url', params->'url',
                       'targets', params->'targets',
                       'description_chars', length(COALESCE(params->>'description', ''))
                     )
              ELSE params
            END AS params,
            status, requested_by,
            requested_at, claimed_at, completed_at, result, error
       FROM pending_bot_actions
   ORDER BY requested_at DESC
      LIMIT 30`,
  );
  return r.rows.map((row) => ({
    id: Number(row.id),
    action: row.action,
    params: row.params ?? {},
    status: row.status,
    requested_by: row.requested_by,
    requested_at: isoOrNull(row.requested_at),
    claimed_at: isoOrNull(row.claimed_at),
    completed_at: isoOrNull(row.completed_at),
    result: row.result,
    error: row.error,
  }));
}

dashboardRouter.get('/api/dashboard/admin/bot-actions', async (c) => {
  const session = await requireAdmin(c);
  if (session instanceof Response) return session;
  if (!(await getBotDbPool())) {
    return dashErr(c, 'dashboard_disabled', 'BOT_DATA_DATABASE_URL is not configured.', 503);
  }
  const swrOpts = {
    fresh: BOT_ACTIONS_FRESH_MS,
    stale: BOT_ACTIONS_STALE_MS,
    onError: (err: unknown) => log.warn({ err }, 'bot_actions refresh failed'),
  };
  if (!botActionsCache.has(BOT_ACTIONS_KEY)) {
    botActionsCache.refresh(BOT_ACTIONS_KEY, fetchBotActions, swrOpts).catch(() => {});
    return c.json({ actions: [], warming: true });
  }
  try {
    const r = await botActionsCache.get(BOT_ACTIONS_KEY, fetchBotActions, swrOpts);
    return c.json({ actions: r.value });
  } catch (err) {
    log.error({ err }, 'dashboard bot_actions_list error');
    return dbErr(c, err);
  }
});

dashboardRouter.post('/api/dashboard/admin/bot-actions', async (c) => {
  const session = await requireAdmin(c);
  if (session instanceof Response) return session;

  const body = (await c.req.json().catch(() => ({}))) as Record<string, unknown>;
  const action = String(body['action'] ?? '').trim().toLowerCase();
  if (!ALLOWED_BOT_ACTIONS.has(action)) {
    return dashErr(c, 'bad_request', `action must be one of ${[...ALLOWED_BOT_ACTIONS].sort()}.`, 400);
  }
  const paramsIn = body['params'];
  if (paramsIn != null && (typeof paramsIn !== 'object' || Array.isArray(paramsIn))) {
    return dashErr(c, 'bad_request', 'params must be an object.', 400);
  }
  let params: Record<string, unknown> = (paramsIn as Record<string, unknown>) ?? {};

  if (action === 'test') {
    const gid = params['guild_id'];
    const cid = params['channel_id'];
    if (!gid || !cid) {
      return dashErr(c, 'bad_request', 'test action needs params.guild_id and params.channel_id.', 400);
    }
    const at = params['alert_type'] || 'all';
    params = { guild_id: String(gid), channel_id: String(cid), alert_type: String(at) };
  } else if (action === 'cleanup') {
    const gids = params['guild_ids'];
    if (!Array.isArray(gids) || gids.length === 0) {
      return dashErr(
        c,
        'bad_request',
        'cleanup action needs params.guild_ids (non-empty array).',
        400,
      );
    }
    params = { guild_ids: gids.map((x) => String(x)) };
  } else {
    params = {};
  }

  const requestedBy = String(session.uid ?? '');
  const pool = await getBotDbPool();
  if (!pool) return dashErr(c, 'dashboard_disabled', 'BOT_DATA_DATABASE_URL is not configured.', 503);

  const sig = botSignForEnqueue(action, requestedBy, params);

  try {
    await ensureBotActionSigColumn(pool);
    const r = await pool.query<{ id: number | string }>(
      'INSERT INTO pending_bot_actions (action, params, requested_by, sig) ' +
        'VALUES ($1, $2::jsonb, $3, $4) RETURNING id',
      [action, JSON.stringify(params), requestedBy, sig],
    );
    const newId = Number(r.rows[0]?.id ?? 0);
    log.info({ action, id: newId, by: requestedBy }, 'dashboard bot-action queued');
    return c.json({ id: newId, action, params }, 201);
  } catch (err) {
    log.error({ err }, 'dashboard bot_action_enqueue error');
    return dbErr(c, err);
  }
});

// ---------------------------------------------------------------------------
// Admin: source health. Driven by services/sourceHealth.ts which is a thin
// wrapper over the poller's per-source metrics. No DB persistence — health
// is a runtime view that resets on restart, like python's _SOURCE_HEALTH.
// ---------------------------------------------------------------------------
dashboardRouter.get('/api/dashboard/admin/sources', async (c) => {
  const session = await requireAdmin(c);
  if (session instanceof Response) return session;
  const now = Math.floor(Date.now() / 1000);
  const rows = getSourceHealthSnapshot();
  // Mirror python's response shape (external_api_proxy.py:19015-19026):
  // existing admin frontends expect last_success/last_error timestamps
  // (epoch) plus the derived `state` and `age_seconds`.
  const sources = rows.map((r) => ({
    name: r.name,
    label: r.label,
    last_success: r.last_ok_at,
    last_error: r.last_error_at,
    last_error_msg: r.last_error,
    consec_fails: r.consec_fails,
    total_success: r.total_success,
    total_fail: r.total_fail,
    window: r.window,
    age_seconds: r.age_seconds,
    state: r.state,
  }));
  return c.json({ sources, server_time: now });
});

// ---------------------------------------------------------------------------
// Test-only utilities.
// ---------------------------------------------------------------------------
export function _resetDashboardCachesForTests(): void {
  discordCache.clear();
  presetStatsCache.clear();
  adminOverviewCache.clear();
  bcastTargetsSwrCache.clear();
  botActionsCache.clear();
}

// Ensure unused-import lint doesn't strip these — they're used inside
// helper functions but TypeScript's verbatimModuleSyntax doesn't flag
// type-only imports.
export type { DashSession };
// Reference DISCORD_API_BASE / getBotToken so dead-code elimination is
// stable across consolidator builds — both are reachable through the
// services we import but not directly used in the router file.
void DISCORD_API_BASE;
void getBotToken;
