/**
 * Has Supabase itself confirmed that this account owns this email address?
 *
 * The JWT's `email_verified` claim is not enough on its own to grant
 * anything. supabaseJwt.ts reads it from `user_metadata` first, and
 * user_metadata is the one part of a Supabase user the user can write
 * themselves (`supabase.auth.updateUser({ data })`). So where an email match
 * is the whole authorisation — an approved request filed before the account
 * existed, claimed by address — the answer comes from the admin API's
 * `email_confirmed_at`, which only Supabase sets.
 *
 * Fails CLOSED: no service key, Supabase unreachable, or a mismatched address
 * all answer false, and the caller grants nothing (staff can still link a
 * request by hand). Callers ask only once they know there is something to
 * claim, so an ordinary page load never makes this call.
 */
import { config } from '../../config.js';
import { log } from '../../lib/log.js';

const CACHE_MS = 5 * 60_000;
const cache = new Map<string, { at: number; ok: boolean }>();

export function _resetEmailConfirmedCache(): void {
  cache.clear();
}

export async function emailConfirmedByProvider(userId: string, email: string): Promise<boolean> {
  const want = email.trim().toLowerCase();
  if (!userId || !want) return false;
  const key = `${userId}\n${want}`;
  const hit = cache.get(key);
  if (hit && Date.now() - hit.at < CACHE_MS) return hit.ok;
  if (!config.SUPABASE_URL || !config.SUPABASE_SERVICE_ROLE_KEY) {
    log.warn({ userId }, 'email confirmation check: SUPABASE_SERVICE_ROLE_KEY unset, refusing the email claim');
    return false;
  }
  let ok = false;
  try {
    const res = await fetch(`${config.SUPABASE_URL}/auth/v1/admin/users/${encodeURIComponent(userId)}`, {
      headers: {
        apikey: config.SUPABASE_SERVICE_ROLE_KEY,
        Authorization: `Bearer ${config.SUPABASE_SERVICE_ROLE_KEY}`,
      },
      signal: AbortSignal.timeout(10_000),
    });
    if (!res.ok) {
      log.warn({ userId, status: res.status }, 'email confirmation check: Supabase refused');
      return false; // not cached: a transient failure should not stick
    }
    const u = (await res.json()) as { email?: unknown; email_confirmed_at?: unknown };
    ok =
      typeof u.email === 'string' &&
      u.email.trim().toLowerCase() === want &&
      typeof u.email_confirmed_at === 'string' &&
      u.email_confirmed_at.length > 0;
  } catch (err) {
    log.warn({ userId, err: (err as Error).message }, 'email confirmation check failed');
    return false;
  }
  if (cache.size > 5000) cache.clear();
  cache.set(key, { at: Date.now(), ok });
  return ok;
}
