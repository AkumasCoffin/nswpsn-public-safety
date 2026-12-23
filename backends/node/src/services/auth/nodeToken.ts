/**
 * Per-node feeder credentials.
 *
 * Each node has its OWN token, minted when the node is created in the panel and
 * baked into that node's installer. The token is a random
 *     npsn_<40 hex>            (160 bits; format unchanged so the installer
 *                               parsers keep working)
 * of which only the sha256 (token_hash) + a lookup prefix (token_prefix) are
 * stored, on the node row itself. The plaintext is returned ONCE at create /
 * rotate time and is never re-derivable — re-downloading an installer requires a
 * rotate. Deleting a node hard-revokes its token (no auto-link recreates it);
 * rotating replaces the hash. This is the per-node revocation the old per-user
 * HMAC token could not give.
 *
 * Validity is additionally gated at resolve time on the owner STILL holding
 * `radio_contributor`, so losing the role stops all of that user's nodes.
 */
import { createHash, randomBytes, timingSafeEqual } from 'node:crypto';
import { getPool } from '../../db/pool.js';
import { hasRole } from './roles.js';
import { roleForKind } from '../nodes/registry.js';

const TOKEN_PREFIX = 'npsn_';
// Random hex after the 'npsn_' prefix. 40 hex = 160 bits (20 random bytes).
const TOKEN_BYTES = 20;
// Chars used as the DB lookup key: 'npsn_' + 16 hex = 64 bits, collision-safe.
const LOOKUP_PREFIX_LEN = TOKEN_PREFIX.length + 16;
// Chars shown in logs — enough to tell nodes apart, not the whole key.
const LOG_PREFIX_LEN = TOKEN_PREFIX.length + 7;

function sha256hex(s: string): string {
  return createHash('sha256').update(s).digest('hex');
}

function lookupPrefix(token: string): string {
  return token.slice(0, LOOKUP_PREFIX_LEN);
}

/** First few chars of a token, safe to log. */
export function logPrefix(token: string): string {
  return token.slice(0, LOG_PREFIX_LEN);
}

function safeEqualHex(a: string, b: string): boolean {
  const aBuf = Buffer.from(a, 'utf8');
  const bBuf = Buffer.from(b, 'utf8');
  if (aBuf.length !== bBuf.length) return false;
  return timingSafeEqual(aBuf, bBuf);
}

/**
 * Mint a fresh random per-node token. Returns the plaintext (to hand to the
 * operator / bake into the installer, ONCE) plus the hash + prefix to store on
 * the node row. Nothing here is derivable from the token later.
 */
export function mintNodeToken(): { token: string; tokenHash: string; tokenPrefix: string } {
  const token = TOKEN_PREFIX + randomBytes(TOKEN_BYTES).toString('hex');
  const tokenHash = sha256hex(token);
  rememberGood(tokenHash);
  return { token, tokenHash, tokenPrefix: lookupPrefix(token) };
}

// Short-lived cache so a burst of call uploads from one node doesn't hit the
// DB per request. Keyed by lookup-prefix. Cleared wholesale on rotate/delete.
interface CacheEntry {
  ts: number;
  nodeId: string;
  userId: string;
  kind: string;
  enabled: boolean;
  feedEnabled: boolean;
  installId: string | null;
  tokenHash: string;
  deletePending: boolean;
}
const RESOLVE_CACHE_TTL_MS = 15_000;
const resolveCache = new Map<string, CacheEntry>();

/** The only shape mintNodeToken produces. Checked before any lookup, so a
 *  string that could never be a token never reaches the database. */
const TOKEN_RE = /^npsn_[0-9a-f]{40}$/;

/**
 * Prefixes that matched no node row, kept briefly. Every node route is public
 * (the token is the credential), so without this each made-up token was one
 * Postgres query, as fast as anyone cared to send them. A real token's prefix
 * is random, so a prefix that just missed will not start matching inside the
 * window; minting clears the map anyway.
 */
const UNKNOWN_PREFIX_TTL_MS = 30_000;
const MAX_UNKNOWN_PREFIXES = 10_000;
const unknownPrefixes = new Map<string, number>();

/**
 * Failed node authentications per client address. Past the limit, an address
 * gets no more database lookups until its window ends, except for a token this
 * process minted or has already accepted (goodTokens): one dead node at an
 * address must not take the working ones behind the same router down with it.
 */
const AUTH_FAIL_WINDOW_MS = 10 * 60_000;
const AUTH_FAIL_MAX = 60;
const MAX_FAIL_KEYS = 10_000;
const authFails = new Map<string, { count: number; resetAt: number }>();

/**
 * Hashes of tokens minted or accepted since start. Being here only buys a
 * database lookup from a blocked address; the row still decides, so a rotated
 * or deleted token is refused as usual (and forgotten).
 */
const MAX_GOOD_TOKENS = 10_000;
const goodTokens = new Set<string>();

function rememberGood(tokenHash: string): void {
  if (goodTokens.has(tokenHash)) return;
  if (goodTokens.size >= MAX_GOOD_TOKENS) {
    const first = goodTokens.values().next().value;
    if (first !== undefined) goodTokens.delete(first);
  }
  goodTokens.add(tokenHash);
}

function failBlocked(ip: string, now: number): boolean {
  const cur = authFails.get(ip);
  return !!cur && now <= cur.resetAt && cur.count >= AUTH_FAIL_MAX;
}

function noteAuthFail(ip: string, now: number): void {
  const cur = authFails.get(ip);
  if (!cur || now > cur.resetAt) {
    if (authFails.size >= MAX_FAIL_KEYS) {
      for (const [k, v] of authFails) if (now > v.resetAt) authFails.delete(k);
      while (authFails.size >= MAX_FAIL_KEYS) {
        const first = authFails.keys().next().value;
        if (first === undefined) break;
        authFails.delete(first);
      }
    }
    authFails.set(ip, { count: 1, resetAt: now + AUTH_FAIL_WINDOW_MS });
    return;
  }
  cur.count += 1;
}

function rememberUnknown(prefix: string, now: number): void {
  if (unknownPrefixes.size >= MAX_UNKNOWN_PREFIXES) {
    for (const [k, t] of unknownPrefixes) if (now - t > UNKNOWN_PREFIX_TTL_MS) unknownPrefixes.delete(k);
    while (unknownPrefixes.size >= MAX_UNKNOWN_PREFIXES) {
      const first = unknownPrefixes.keys().next().value;
      if (first === undefined) break;
      unknownPrefixes.delete(first);
    }
  }
  unknownPrefixes.set(prefix, now);
}

export function _clearNodeTokenCache(): void {
  resolveCache.clear();
  unknownPrefixes.clear();
}

/** Test seam. */
export function _resetNodeAuthFailures(): void {
  authFails.clear();
  goodTokens.clear();
}

export type ResolveResult =
  | {
      ok: true;
      nodeId: string;
      userId: string;
      kind: string;
      enabled: boolean;
      feedEnabled: boolean;
      installId: string | null;
    }
  // 'unavailable' is NOT an auth failure: the token could not be checked at
  // all (no database). Callers must answer 5xx for it, never 401 — agents
  // treat 401 as permanent and discard queued data on it.
  //
  // 'invalid_token' vs 'unknown_node' — both answer 401 to the HTTP peer, but
  // they are different situations for the agent to recover from:
  //   invalid_token = malformed or wrong-prefix string. The caller is talking
  //                   nonsense (or probing). Not actionable.
  //   unknown_node  = structurally valid token that does not match any node
  //                   row (hash miss OR the row was deleted). This is the
  //                   delete-and-recreate case: the agent is alive and asking
  //                   for a node that no longer exists, and the operator has
  //                   to re-run the installer. The WS reject path surfaces
  //                   this via X-Node-Reason so the agent can self-disable
  //                   instead of sitting in a silent backoff loop forever.
  | { ok: false; reason: 'invalid_token' | 'unknown_node' | 'no_role' | 'unavailable' };

/**
 * Verify a presented per-node token → the node it belongs to, gated on the
 * owner still holding radio_contributor. Compares against the stored hash
 * (constant-time); no secret needed on the hot path.
 */
export async function resolveNodeToken(token: string, ip?: string): Promise<ResolveResult> {
  const now = Date.now();
  const fail = (reason: 'invalid_token' | 'unknown_node'): ResolveResult => {
    if (ip) noteAuthFail(ip, now);
    return { ok: false, reason };
  };
  if (!token || !TOKEN_RE.test(token)) {
    return fail('invalid_token');
  }
  const prefix = lookupPrefix(token);
  const suppliedHash = sha256hex(token);

  let entry: CacheEntry | null = null;
  // rowExists tracks the distinction unknown_node vs invalid_token wants:
  //   - true  → a node row exists for this prefix, but the hash didn't match
  //             (a typo or corrupted config, NOT a deleted node). Return
  //             invalid_token (no X-Node-Reason: unknown — agents must not
  //             self-disable on a one-character typo).
  //   - false → no row for this prefix at all (deleted node, or a token that
  //             was never minted). Return unknown_node + X-Node-Reason: unknown.
  let rowExists = false;
  const cached = resolveCache.get(prefix);
  const cacheHit = cached && Date.now() - cached.ts < RESOLVE_CACHE_TTL_MS;
  if (cacheHit && safeEqualHex(suppliedHash, cached.tokenHash)) {
    // Fast path: cache hit AND hash matches → trust the cache.
    rowExists = true;
    entry = cached;
  } else if (ip && failBlocked(ip, now) && !goodTokens.has(suppliedHash)) {
    // This address has failed too often: answer without a lookup. Not counted
    // again, so the window still ends on time. 'unavailable' (a 503), not a
    // 401: agents drop their queued data on a 401, and a real node sharing
    // the address that has not connected since this process started should
    // wait this out, not lose what it holds.
    return { ok: false, reason: 'unavailable' };
  } else if ((unknownPrefixes.get(prefix) ?? 0) > now - UNKNOWN_PREFIX_TTL_MS) {
    return fail('unknown_node');
  } else {
    // Either no cache entry, or the hash didn't match. Fall through to the
    // DB so the row-deleted-but-cached-TTL-not-yet-expired case returns
    // unknown_node instead of masquerading as invalid_token for the TTL
    // window after a delete.
    const pool = await getPool();
    // No database: we cannot say whether this token is good. Saying "bad"
    // would make every agent in the fleet drop its queue over an outage the
    // queue was built to ride out.
    if (!pool) return { ok: false, reason: 'unavailable' };
    const res = await pool.query<{
      id: string;
      user_id: string;
      kind: string;
      enabled: boolean;
      feed_enabled: boolean;
      install_id: string | null;
      token_hash: string | null;
      delete_pending: boolean | null;
    }>(
      `SELECT id, user_id, kind, enabled, feed_enabled, install_id, token_hash, delete_pending
         FROM nodes WHERE token_prefix = $1`,
      [prefix],
    );
    const row = res.rows[0];
    if (row && row.token_hash) {
      rowExists = true;
      const e: CacheEntry = {
        ts: Date.now(),
        nodeId: row.id,
        userId: row.user_id,
        kind: row.kind,
        enabled: row.enabled,
        feedEnabled: row.feed_enabled,
        installId: row.install_id,
        tokenHash: row.token_hash,
        deletePending: row.delete_pending === true,
      };
      resolveCache.set(prefix, e);
      if (safeEqualHex(suppliedHash, row.token_hash)) entry = e;
    } else {
      // Row is gone (or never existed). Drop any stale cache entry so
      // subsequent lookups don't re-trip the same disambiguation.
      resolveCache.delete(prefix);
      rememberUnknown(prefix, now);
    }
  }

  if (!entry) {
    goodTokens.delete(suppliedHash);
    // rowExists narrows this: if the DB (or cache) had a row for the prefix,
    // the token just didn't match — that's an invalid token, not a vanished
    // node. Only the no-row case becomes unknown_node → terminal reason.
    return fail(rowExists ? 'invalid_token' : 'unknown_node');
  }
  rememberGood(suppliedHash);
  // A node being deleted is already gone as far as its credential goes: the
  // agent has been told to stop, and one that ignores that must not keep
  // feeding for the ten minutes until the sweeper removes the row. Answered as
  // an unknown node, the terminal reason the agent self-disables on.
  if (entry.deletePending) {
    return { ok: false, reason: 'unknown_node' };
  }
  // Ongoing role gate, matched to the node's KIND (roleForKind is the single
  // definition — see registry.ts). Losing the relevant role stops that user's
  // nodes of that kind.
  const neededRole = roleForKind(entry.kind);
  if (!(await hasRole(entry.userId, [neededRole]))) {
    return { ok: false, reason: 'no_role' };
  }
  return {
    ok: true,
    nodeId: entry.nodeId,
    userId: entry.userId,
    kind: entry.kind,
    enabled: entry.enabled,
    feedEnabled: entry.feedEnabled,
    installId: entry.installId,
  };
}
