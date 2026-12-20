/**
 * Poll nodes: agents on volunteers' home connections that make ONE request to
 * a free aircraft-data API when asked, and send back what they got.
 *
 * Why: the free ADS-B aggregators limit each IP (adsb.fi: one request a
 * second). The server alone can only refresh each 250 nm circle as fast as
 * that one IP allows. Every poll node is another IP with its own allowance, so
 * sources/adsb.ts deals some of each sweep's circles to them, and the map gets
 * positions between the server's own polls.
 *
 * Who decides what: the SERVER schedules every request. A node is sent
 * `poll { url, timeoutMs }` at the moment its turn comes and answers
 * `pollResult` with the same envelope id. Nodes never poll on their own and
 * never retry, so no clock on the node takes part in scheduling — no time
 * server is needed — and the positions are timed by the upstream's own clock
 * (`seen_pos` in its answer), not the node's.
 *
 * Trust: a node's answer is the RAW body. This module parses it and
 * sources/adsb.ts runs it through the same normaliser as its own fetches, then
 * checks it for plausibility (see validateNodeRecords there). The node agent
 * itself refuses any host not on its compiled-in allowlist and any second
 * request to a host inside ~1 s, so a mistake here cannot push a volunteer's
 * IP past the upstream's published limit.
 *
 * State is in memory only: which poll nodes are connected and switched on.
 * It is rebuilt from hello and config pushes after a restart.
 */
import { randomUUID } from 'node:crypto';
import { hub } from './hub.js';
import { log } from '../../lib/log.js';
import { parseRetryAfter, parseRateLimitReset } from '../../sources/shared/http.js';

/** What a poll node sends back for one request (protocol.PollResult in Go). */
export interface PollReply {
  status: number;
  body?: string;
  retryAfter?: string;
  rateLimitReset?: string;
  fetchMs?: number;
  error?: string;
  refused?: boolean;
}

interface Pending {
  nodeId: string;
  resolve: (r: PollReply) => void;
  timer: ReturnType<typeof setTimeout>;
}

/** Poll nodes that have said hello, and whether their switches are on. */
const _enabled = new Map<string, boolean>();
const _pending = new Map<string, Pending>();

/** Extra time over the request's own timeout for the round trip to the node. */
const REPLY_GRACE_MS = 4_000;

/**
 * Record a poll node's on/off state. Called whenever its config is built
 * (hello, and every push, which is how staff and owner switches propagate).
 */
export function notePollNodeState(nodeId: string, enabled: boolean): void {
  _enabled.set(nodeId, enabled);
}

/** Forget a poll node that disconnected, failing anything still waiting on it. */
export function notePollNodeOffline(nodeId: string): void {
  _enabled.delete(nodeId);
  for (const [id, p] of _pending) {
    if (p.nodeId !== nodeId) continue;
    clearTimeout(p.timer);
    _pending.delete(id);
    p.resolve({ status: 0, error: 'poll node disconnected' });
  }
}

/** Poll nodes that may be asked right now: connected and switched on. Stable
 *  order, so the rotation deals them circles consistently. */
export function pollNodesAvailable(): string[] {
  return Array.from(_enabled.entries())
    .filter(([id, on]) => on && hub.isOnline(id))
    .map(([id]) => id)
    .sort();
}

/** Ask one node for one URL. Always resolves: a failure is a reply with
 *  status 0 and an error, never a rejection. */
/** The account that runs a connected poll node, or null when it isn't
 *  connected. Two nodes only confirm each other's aircraft when different
 *  people run them. */
export function pollNodeOwner(nodeId: string): string | null {
  return hub.agentList().find((a) => a.nodeId === nodeId)?.userId ?? null;
}

export function requestPoll(nodeId: string, url: string, timeoutMs: number): Promise<PollReply> {
  return new Promise((resolve) => {
    const id = `poll-${randomUUID()}`;
    const timer = setTimeout(() => {
      _pending.delete(id);
      resolve({ status: 0, error: `no answer from the poll node within ${timeoutMs + REPLY_GRACE_MS} ms` });
    }, timeoutMs + REPLY_GRACE_MS);
    timer.unref?.();
    _pending.set(id, { nodeId, resolve, timer });
    if (!hub.sendToAgent(nodeId, 'poll', { url, timeoutMs }, id)) {
      clearTimeout(timer);
      _pending.delete(id);
      resolve({ status: 0, error: 'poll node not connected' });
    }
  });
}

/**
 * A `pollResult` frame from an agent. Only the node that was asked may answer:
 * an id belonging to another node's request is ignored, so one node cannot
 * answer (or poison) another's poll.
 */
export function resolvePoll(fromNodeId: string, id: string | undefined, data: unknown): void {
  if (!id) return;
  const p = _pending.get(id);
  if (!p) return; // late (already timed out) or unknown
  if (p.nodeId !== fromNodeId) {
    log.warn({ fromNodeId, askedNodeId: p.nodeId }, 'pollResult from a node that was not asked; ignored');
    return;
  }
  clearTimeout(p.timer);
  _pending.delete(id);
  p.resolve(sanitizeReply(data));
}

function sanitizeReply(data: unknown): PollReply {
  const d = (data && typeof data === 'object' ? data : {}) as Record<string, unknown>;
  const str = (v: unknown, max: number): string | undefined =>
    typeof v === 'string' ? v.slice(0, max) : undefined;
  const r: PollReply = {
    status: typeof d['status'] === 'number' && Number.isFinite(d['status']) ? d['status'] : 0,
  };
  // The agent caps a body at 480 KB so its reply fits the 1 MB agent frame
  // limit (node-ws.ts MAX_PAYLOAD); a frame past that never gets here.
  if (typeof d['body'] === 'string' && d['body'].length <= 1024 * 1024) r.body = d['body'];
  const ra = str(d['retryAfter'], 64);
  if (ra !== undefined) r.retryAfter = ra;
  const rr = str(d['rateLimitReset'], 64);
  if (rr !== undefined) r.rateLimitReset = rr;
  if (typeof d['fetchMs'] === 'number') r.fetchMs = d['fetchMs'];
  const err = str(d['error'], 300);
  if (err !== undefined) r.error = err;
  if (d['refused'] === true) r.refused = true;
  return r;
}

/** An answer's `now` (readsb: epoch seconds, adsb.fi: epoch ms) may be this
 *  far from our clock before the answer is treated as stale or replayed. */
const MAX_NOW_SKEW_MS = 30_000;

/**
 * Fetch JSON through a poll node, with the same failure shape as
 * sources/shared/http.ts fetchJson: throws an Error carrying `status` and
 * `retryAfterMs` for an HTTP refusal, so the upstream-health logic in
 * sources/adsb.ts pauses that node exactly as it would the server's own IP.
 */
export async function pollNodeFetchJson<T>(nodeId: string, url: string, timeoutMs: number): Promise<T> {
  const r = await requestPoll(nodeId, url, timeoutMs);
  if (r.refused) throw new Error(`poll node refused: ${r.error ?? 'no reason given'}`);
  if (r.status === 0) throw new Error(r.error ?? 'poll node failed');
  if (r.status < 200 || r.status > 299) {
    const retryAfterMs =
      parseRetryAfter(r.retryAfter, Date.now()) ??
      (r.status === 429 ? parseRateLimitReset(r.rateLimitReset) : null);
    throw Object.assign(new Error(`HTTP ${r.status} via poll node`), { status: r.status, retryAfterMs });
  }
  let body: unknown;
  try {
    body = JSON.parse(r.body ?? '');
  } catch {
    throw new Error('poll node returned a body that is not JSON');
  }
  const now = (body as { now?: unknown } | null)?.now;
  // Both point APIs a node may ask always send `now`. An answer without one
  // could be a replay of any old answer, so it is not used.
  if (typeof now !== 'number' || !Number.isFinite(now)) {
    throw new Error('poll node answer has no `now`; discarded');
  }
  {
    const nowMs = now > 1e12 ? now : now * 1000;
    if (Math.abs(nowMs - Date.now()) > MAX_NOW_SKEW_MS) {
      throw new Error(`poll node answer is ${Math.round((Date.now() - nowMs) / 1000)} s off our clock; discarded`);
    }
  }
  return body as T;
}

/** TEST-ONLY. */
export function _resetPollNodesForTests(): void {
  for (const p of _pending.values()) clearTimeout(p.timer);
  _pending.clear();
  _enabled.clear();
}
