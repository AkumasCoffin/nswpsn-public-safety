/**
 * Client for the self-hosted ntfy server that delivers transcript alerts.
 *
 * The backend holds one ntfy ADMIN token (NTFY_TOKEN). With it, it
 *   - creates one ntfy user per subscriber and gives that user read-only
 *     access to the subscriber's own topic (admin API, ntfy >= 2.11:
 *     /v1/users, /v1/users/access),
 *   - publishes to those topics (an admin may write to any topic).
 *
 * The ntfy server should run with `auth-default-access: deny-all`, so a topic
 * name alone gets nobody anything: only its owner's ntfy login can read it.
 *
 * Subscriber passwords are generated here, sent to ntfy and shown to the user
 * once. They are never stored on our side; "reset" sets a new one.
 */
import { randomBytes } from 'node:crypto';
import { fetch } from 'undici';
import { config } from '../../config.js';
import { log } from '../../lib/log.js';

export class NtfyError extends Error {
  constructor(
    message: string,
    readonly status: number,
  ) {
    super(message);
  }
}

export function isNtfyConfigured(): boolean {
  return Boolean(config.NTFY_BASE_URL && config.NTFY_TOKEN);
}

function base(): string {
  return (config.NTFY_BASE_URL ?? '').replace(/\/+$/, '');
}

/** The public URL users point their ntfy app at. */
export function ntfyPublicUrl(): string {
  return (config.NTFY_PUBLIC_URL || config.NTFY_BASE_URL || '').replace(/\/+$/, '');
}

const ALNUM = 'abcdefghijklmnopqrstuvwxyz0123456789';

/** Unbiased random string over [a-z0-9]. */
export function randomId(len: number): string {
  let s = '';
  while (s.length < len) {
    for (const b of randomBytes(len * 2)) {
      if (b >= 252) continue; // 252 = 7 * 36: drop the biased tail
      s += ALNUM[b % 36];
      if (s.length === len) break;
    }
  }
  return s;
}

/** A fresh topic name: unguessable, and valid for ntfy's `^[-_A-Za-z0-9]{1,64}$`. */
export function newTopicName(): string {
  return `aa-${randomId(20)}`;
}

/** A fresh fleet jobs topic (one per fleet membership). */
export function newJobsTopicName(): string {
  return `aj-${randomId(20)}`;
}

/** ntfy username for a site user. Not secret; must match `^[-_.+@a-zA-Z0-9]+$`. */
export function newNtfyUsername(): string {
  return `aa_${randomId(10)}`;
}

export function newPassword(): string {
  return randomBytes(18).toString('base64url');
}

async function adminCall(method: string, path: string, body: unknown): Promise<void> {
  if (!isNtfyConfigured()) throw new NtfyError('ntfy not configured', 503);
  const res = await fetch(`${base()}${path}`, {
    method,
    headers: {
      Authorization: `Bearer ${config.NTFY_TOKEN}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify(body),
  });
  if (!res.ok) {
    const text = await res.text().catch(() => '');
    throw new NtfyError(`ntfy ${method} ${path} → ${res.status}: ${text.slice(0, 200)}`, res.status);
  }
}

/**
 * Create a NEW regular ntfy user and give it read-only access to exactly one
 * topic. POST /v1/users is add-only (409 if the name exists), so a name
 * collision can never re-password someone else's login. If the grant fails,
 * the half-made user is removed again.
 */
export async function createNtfyUser(username: string, password: string, topic: string): Promise<void> {
  await adminCall('POST', '/v1/users', { username, password });
  try {
    await grantTopic(username, topic);
  } catch (err) {
    await deleteNtfyUser(username).catch(() => undefined);
    throw err;
  }
}

/** Read-only access to one topic. Idempotent. */
export async function grantTopic(username: string, topic: string): Promise<void> {
  await adminCall('POST', '/v1/users/access', { username, topic, permission: 'read-only' });
}

/** Take one topic's access away from a login. A user already gone counts as done. */
export async function revokeTopic(username: string, topic: string): Promise<void> {
  try {
    await adminCall('DELETE', '/v1/users/access', { username, topic });
  } catch (err) {
    if (err instanceof NtfyError && err.status === 400 && /40031|does not exist|not found/i.test(err.message)) return;
    throw err;
  }
}

/**
 * New password for an existing subscriber login. PUT /v1/users is ntfy's
 * add-or-update (it recreates the user if someone removed it by hand) and
 * refuses to touch an admin user.
 */
export async function setNtfyPassword(username: string, password: string): Promise<void> {
  await adminCall('PUT', '/v1/users', { username, password });
}

/** Delete an ntfy user. A user that is already gone counts as deleted. */
export async function deleteNtfyUser(username: string): Promise<void> {
  try {
    await adminCall('DELETE', '/v1/users', { username });
  } catch (err) {
    if (err instanceof NtfyError && err.status === 400 && /40031|does not exist/.test(err.message)) {
      log.info({ username }, 'ntfy user already gone');
      return;
    }
    throw err;
  }
}

/**
 * Check a subscriber login the way the ntfy app does before it subscribes:
 * GET /<topic>/auth with their username and password. 200 means the app will
 * accept it; 401 is a bad username or password; 403 is a good login without
 * read access to the topic. Returns the HTTP status (0 if ntfy is unreachable).
 */
export async function checkLogin(username: string, password: string, topic: string): Promise<number> {
  try {
    const res = await fetch(`${base()}/${topic}/auth`, {
      method: 'GET',
      headers: { Authorization: `Basic ${Buffer.from(`${username}:${password}`).toString('base64')}` },
    });
    await res.text().catch(() => '');
    return res.status;
  } catch {
    return 0;
  }
}

export function loginProblem(status: number): string | null {
  if (status === 200) return null;
  if (status === 401) return 'ntfy rejected the new username or password';
  if (status === 403) return 'ntfy accepted the login but refused it access to the topic';
  if (status === 0) return 'the backend could not reach ntfy to check the login';
  return `ntfy answered ${status} when the login was checked`;
}

export interface Push {
  title: string;
  body: string;
  priority: 'urgent' | 'high' | 'default' | 'low';
  tags: string[];
  /** Opens the latest matching reception, as an action button. */
  click: string | null;
}

/** ntfy needs ASCII header values; strip to one safe line. */
export function asciiHeader(s: string, max = 250): string {
  return s
    .replace(/[\r\n]+/g, ' ')
    // eslint-disable-next-line no-control-regex
    .replace(/[^\x20-\x7E]/g, '')
    .trim()
    .slice(0, max);
}

/**
 * A URL made safe to stand as one term of an ntfy Actions header. ntfy's
 * simple action format ends a term at every ',' and an action at every ';'
 * (server/actions.go, parseValue), so a bare comma in a URL — a Google Maps
 * "query=lat,lng" — became an extra keyless term, which ntfy refuses with
 * 400 "term '…' unknown", dropping the WHOLE notification. Percent-encoding
 * them leaves the URL meaning the same to every browser.
 */
export function actionUrl(u: string): string {
  return u.replace(/,/g, '%2C').replace(/;/g, '%3B');
}

/**
 * Publish to a topic. `actions` is a ready ntfy Actions header (each action
 * already passed through asciiHeader); when given it replaces the default
 * "Open reception" button.
 */
export async function publish(topic: string, n: Push, actions?: string): Promise<boolean> {
  if (!isNtfyConfigured()) {
    log.warn('ntfy publish skipped: NTFY_BASE_URL / NTFY_TOKEN unset');
    return false;
  }
  const headers: Record<string, string> = {
    Authorization: `Bearer ${config.NTFY_TOKEN}`,
    Title: asciiHeader(n.title),
    Priority: n.priority,
    Tags: n.tags.join(','),
    Markdown: 'yes',
  };
  // No Click header: tapping the notification opens it to read the text.
  // Opening the reception is an explicit action button, which also works on
  // mobile where markdown links in the body don't.
  if (actions) headers['Actions'] = actions;
  else if (n.click) headers['Actions'] = `view, Open reception, ${actionUrl(asciiHeader(n.click, 1000))}`;
  try {
    const res = await fetch(`${base()}/${topic}`, { method: 'POST', headers, body: n.body });
    if (!res.ok) {
      const text = await res.text().catch(() => '');
      log.warn({ status: res.status, body: text.slice(0, 200) }, 'ntfy publish failed');
      return false;
    }
    return true;
  } catch (err) {
    log.warn({ err: (err as Error).message }, 'ntfy publish error');
    return false;
  }
}
