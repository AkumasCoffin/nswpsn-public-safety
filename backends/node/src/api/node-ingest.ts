/**
 * Feeder-node call relay (Phase 2).
 *
 * A remote "node agent" (Go) receives radio calls from its LOCAL rdio-scanner
 * and relays each one to this backend, which forwards it into the CENTRAL
 * rdio-scanner. The node authenticates with its own feeder token (X-Node-Token
 * + X-Node-Install) — NOT the site NSWPSN_API_KEY — and we swap the incoming
 * `key` field for the one server-held RDIO_INTERNAL_API_KEY before forwarding.
 * That means there is exactly ONE key in the central instance and toggling a
 * node's `enabled` flag in the staff panel is what cuts its calls (no juggling
 * rdio keys). See config.ts (RDIO_INTERNAL_URL / RDIO_INTERNAL_API_KEY).
 *
 * The prefix '/api/node-ingest/' is exempted from the global NSWPSN_API_KEY
 * gate (see services/auth/apiKey.ts) because the handler does its own feeder
 * token auth.
 *
 *   POST /api/node-ingest/call-upload   — relay one call into central rdio
 *   POST /api/node-ingest/activity      — vce activity event batches (radio
 *                                         Data-tab row source, migration 044)
 *   POST /api/node-ingest/pager-upload  — relay one page into central Pagermon
 *   GET  /api/node-ingest/capabilities  — downstream probe target
 */
import { Hono } from 'hono';
import type { BodyData } from 'hono/utils/body';
import { z } from 'zod';
import { config } from '../config.js';
import { BLOCKED_CAPCODES, isPagerTimeCode, pagerNoiseReason } from '../services/pagerFilter.js';
import { log } from '../lib/log.js';
import { describeRelayError } from '../lib/relayError.js';
import { resolveNodeToken } from '../services/auth/nodeToken.js';
import { clientIp } from '../services/auth/clientIp.js';
import { ingestSurveyResults } from '../services/siteSurvey.js';
import { bumpNodeCallStat, getNode, touchNodeSeenThrottled, type NodeRow } from '../services/nodes/registry.js';
import { pagerTestingOf } from '../services/nodes/configMerge.js';
import { pushConfigToNode } from '../services/nodes/configPush.js';
import {
  rawLogUploadAllowed,
  rawLoggingActive,
  rawLoggingUntilOf,
  saveRawLog,
  RAW_LOG_MAX_FILE_BYTES,
} from '../services/nodes/rawLogs.js';
import { getPagerIngest } from '../services/nodes/globalConfig.js';
import { hub } from '../services/nodes/hub.js';
import { markNodeSeen } from '../services/nodes/nodeUptime.js';
import {
  recordNodeAdsbSnapshot,
  recordNodeAdsbReception,
  snapshotRangeKm,
  accumulateAdsbDaily,
  adsbNodeSourceId,
  distanceKm,
  recordAdsbAuthFailure,
} from '../services/nodes/adsbNodeStore.js';
import { foldCoverage } from '../services/nodes/adsbCoverage.js';
import { foldLightcone } from '../services/nodes/adsbLightcone.js';
import { maybeFlushNodeTracks } from '../services/nodes/nodeTrackArchive.js';
import { normalizeNodeUploadWithTrails, ingestNodeTrailPoints } from '../sources/adsb.js';
import {
  recordActivityEvents,
  mergeAutomaticPatch,
  recordPagerEvent,
  upsertSiteSnapshots,
  safeInt,
} from '../services/nodeEvents.js';

export const nodeIngestRouter = new Hono();

/** Per-node rolling-window rate limiter (in-memory, ephemeral — same
 *  lifetime model as hub upload signals). Returns an `ok(nodeId)` check
 *  allowing at most `max` hits per `windowMs`. */
function makeNodeRateLimiter(max: number, windowMs: number): (nodeId: string) => boolean {
  const hits = new Map<string, number[]>();
  return (nodeId: string): boolean => {
    const now = Date.now();
    const cutoff = now - windowMs;
    const arr = (hits.get(nodeId) ?? []).filter((t) => t >= cutoff);
    if (arr.length >= max) {
      hits.set(nodeId, arr);
      return false;
    }
    arr.push(now);
    hits.set(nodeId, arr);
    return true;
  };
}

// Hard cap on a relayed call body. Calls are small (~100KB MP3s); anything
// over this is almost certainly a bug or abuse, so reject before buffering.
// We check Content-Length manually rather than using hono's bodyLimit
// middleware, which fully buffers chunked (no Content-Length) bodies in RAM.
const MAX_CALL_BYTES = 20 * 1024 * 1024;

/**
 * The `patches` field on an audio upload: the talkgroups the decoder observed
 * carrying this one transmission, as an AUTOMATIC patch.
 *
 * Sent as a JSON array of ids. Anything else — absent, empty, unparseable — is
 * "not patched", which is overwhelmingly the common case and must stay silent.
 */
function parsePatchMembers(raw: string | null): number[] {
  const text = (raw ?? '').trim();
  if (!text || text === '[]') return [];
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    return [];
  }
  if (!Array.isArray(parsed)) return [];
  const out: number[] = [];
  for (const entry of parsed) {
    // Tolerate both a bare id and an object carrying one, since the decoder's
    // shape here is not something we control.
    const raw2 =
      entry !== null && typeof entry === 'object'
        ? (entry as Record<string, unknown>)['id'] ?? (entry as Record<string, unknown>)['talkgroup']
        : entry;
    const n = Number(raw2);
    if (Number.isInteger(n) && n > 0 && !out.includes(n)) out.push(n);
  }
  return out;
}

/**
 * Every talkgroup a patched upload went out on: the reported `patches` plus the
 * call's own. rdio takes the call's own talkgroup out of `patches`, so a patch
 * of two arrives naming one, and one is too few for mergeAutomaticPatch.
 * Empty when the upload reports no patch.
 */
export function uploadPatchMembers(patches: string | null, talkgroup: number | null): number[] {
  const members = parsePatchMembers(patches);
  if (members.length === 0 || talkgroup === null || talkgroup <= 0) return members;
  return members.includes(talkgroup) ? members : [talkgroup, ...members];
}

/**
 * NSW Police Force talkgroups, inclusive ranges. Their calls are never relayed
 * into central rdio.
 *
 * The force is encrypted end to end, so there is never audio to hear. Its
 * agency is configured encrypted, which pushes no rdio system or talkgroups to
 * the nodes (globalConfig.ts), yet a node still uploads one now and then — a
 * call whose encryption the decoder missed, recorded as noise (about 50 a day
 * on 12502 alone, October 2026). Central rdio has none of these talkgroups
 * either, so it answered each upload 200 and threw the call away. The relay is the one
 * place every node's uploads pass through, so they stop here.
 */
const NSWPF_TALKGROUP_RANGES: ReadonlyArray<readonly [number, number]> = [
  [10450, 10485],
  [11701, 11708],
  [12001, 12275],
  [12501, 12515],
];

export function isNswPfTalkgroup(talkgroup: number | null): boolean {
  if (talkgroup === null) return false;
  return NSWPF_TALKGROUP_RANGES.some(([lo, hi]) => talkgroup >= lo && talkgroup <= hi);
}

/** First STRING value of a multipart field parsed with { all: true }
 *  (repeated keys arrive as arrays; files are skipped). */
function formFirstString(form: BodyData<{ all: true }>, name: string): string | null {
  const v = form[name];
  const first = Array.isArray(v) ? v.find((x) => typeof x === 'string') : v;
  return typeof first === 'string' ? first : null;
}

/**
 * The multipart fields a radio node's upload may carry to central rdio —
 * exactly what a local rdio downstream sends, minus every label. Anything
 * else is dropped: label fields (systemLabel, talkgroupLabel/Name/Tag/Group)
 * so labels only ever come from central's own config, and rdio's field
 * aliases (systemId, talkgroupId, patched_talkgroups) and duplicate values,
 * which rdio resolves differently from the relay's own checks (rdio keeps the
 * LAST value of a field, the PF filter read the first). One value per field.
 */
const CALL_UPLOAD_FIELDS: ReadonlySet<string> = new Set([
  'audio', 'audioName', 'audioType', 'dateTime', 'frequency', 'frequencies',
  'patches', 'source', 'sources', 'system', 'talkgroup',
]);

/** A call's dateTime may be this far from the server clock, either way. */
const CALL_MAX_SKEW_MS = 48 * 60 * 60_000;

/** rdio's dateTime: unix seconds (digits) or RFC 3339. Null when neither. */
export function parseCallDateTime(raw: string | null): Date | null {
  if (raw === null) return null;
  const s = raw.trim();
  if (/^\d+$/.test(s)) {
    const d = new Date(Number(s) * 1000);
    return Number.isFinite(d.getTime()) ? d : null;
  }
  const t = Date.parse(s);
  return Number.isFinite(t) ? new Date(t) : null;
}

/** Per-node call upload limit. A busy radio node is a few calls a minute per
 *  talkgroup; 120/min leaves room for a backlog drain and still bounds a
 *  hostile node. Answered 429, which the agent retries — never an ack. */
const callUploadRateOk = makeNodeRateLimiter(120, 60_000);

// Shared auth-failure response. Centralises the status + X-Node-Reason header
// mapping so every ingest endpoint reports the same reason the WS handshake
// does. Agents that recognise the header self-disable on terminal reasons
// ('unknown' / 'role_lost'); others just see the status as before.
type ResolveFailReason = 'invalid_token' | 'unknown_node' | 'no_role' | 'unavailable';
function authFailureResponse(
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  c: any,
  reason: ResolveFailReason,
): Response {
  const status =
    reason === 'no_role' ? 403 : reason === 'unavailable' ? 503 : 401;
  const body =
    reason === 'no_role'
      ? { error: 'contributor role removed' }
      : reason === 'unavailable'
        ? { error: 'node registry unavailable' }
        : { error: 'unauthorized' };
  const header =
    reason === 'unknown_node' ? 'unknown' : reason === 'no_role' ? 'role_lost' : undefined;
  if (header) c.header('X-Node-Reason', header);
  return c.json(body, status);
}
function installMismatchResponse(c: any): Response { // eslint-disable-line @typescript-eslint/no-explicit-any
  c.header('X-Node-Reason', 'install_mismatch');
  return c.json({ error: 'install mismatch' }, 401);
}

// ---------------------------------------------------------------------------
// POST /api/node-ingest/call-upload
// ---------------------------------------------------------------------------
nodeIngestRouter.post('/api/node-ingest/call-upload', async (c) => {
  // 1. Relay must be configured. Capture into locals so the string narrowing
  //    survives the awaits below (property narrowing on `config` would not).
  const internalUrl = config.RDIO_INTERNAL_URL;
  const internalKey = config.RDIO_INTERNAL_API_KEY;
  if (!internalUrl || !internalKey) {
    return c.json({ error: 'relay not configured' }, 503);
  }

  // 2. Node credentials.
  const token = c.req.header('X-Node-Token');
  const installId = c.req.header('X-Node-Install');
  if (!token || !installId) {
    return c.json({ error: 'missing node credentials' }, 401);
  }

  // 3. Resolve the per-node token → the node it belongs to (role gated).
  const r = await resolveNodeToken(token, clientIp(c));
  if (!r.ok) return authFailureResponse(c, r.reason);
  // TOFU: the token is bound to one machine; a different install is rejected.
  if (r.installId && r.installId !== installId) {
    return installMismatchResponse(c);
  }
  // Calls come from radio nodes only. Every other radio route checks the
  // kind; this one did not, so a pager or ADS-B node with its feed on could
  // post calls into any central rdio system under the internal key.
  if (r.kind !== 'radio') {
    return c.json({ error: 'not a radio node' }, 403);
  }
  const node = { id: r.nodeId, feed_enabled: r.feedEnabled };
  // NOTE: `enabled` (capture on/off) is NOT gated here — with capture off the
  // agent isn't decoding so no calls arrive; feed_enabled is the upload control.

  if (!callUploadRateOk(node.id)) {
    log.warn(`node relay: RATE-LIMITED node=${node.id.slice(0, 8)}`);
    return c.json({ error: 'rate limited' }, 429);
  }

  // 5. Size guard (manual — see MAX_CALL_BYTES comment). Legit uploads (the
  //    agent's Go sender, which posts a fixed []byte) always carry a
  //    Content-Length, so REQUIRE it and cap on it. This also closes the
  //    Transfer-Encoding: chunked bypass: without this, a chunked body has no
  //    Content-Length, `len` reads as 0, sails past the cap, and parseBody then
  //    buffers the whole (unbounded) body into RAM.
  const lenHeader = c.req.header('content-length');
  const len = Number(lenHeader ?? '');
  if (lenHeader === undefined || !Number.isFinite(len)) {
    return c.json({ error: 'length required' }, 411);
  }
  if (len > MAX_CALL_BYTES) {
    return c.json({ error: 'call too large' }, 413);
  }

  // 6. Parse the multipart body.
  let form: BodyData<{ all: true }>;
  try {
    form = await c.req.parseBody({ all: true });
  } catch {
    return c.json({ error: 'bad body' }, 400);
  }

  // 6a. Automatic-patch merge. Deferred to the DELIVERED paths below
  //     (feed-off, and a successful forward) rather than run here, so a 502
  //     and the agent's re-POST of the same body do the work once, on the
  //     attempt that lands.
  const mergeUploadPatch = async (): Promise<void> => {
    if (r.kind !== 'radio') return;
    try {
      // The call's OWN start time, not arrival time, so a late delivery still
      // finds the calls it belongs to.
      // rdio downstreams send RFC 3339, older senders unix seconds; reading
      // only the numeric form put every forwarded call at "now".
      const startedAt = parseCallDateTime(formFirstString(form, 'dateTime')) ?? new Date();
      // AUTOMATIC patches. vce sends the talkgroups it saw carrying this
      // transmission as `patches` (RdioScannerBroadcaster), and this upload is
      // the ONLY place that reaches us — the activity feed the grouping runs on
      // carries no patch field at all (ControlActivityLookup emits a fixed
      // column set). By now each member has usually opened its own logical
      // call, so this folds them back into one. Configured patches are handled
      // earlier, at grouping time, from rdio's own patch table.
      //
      // System is deliberately NOT passed. The upload's `system` field is the
      // node's own rdio config number, while node_radio_events.system holds
      // the P25 systemId the activity feed decodes (migration 044) — handing
      // one to the other would scope the merge by a number that means nothing
      // in that column. Null widens the merge to any system, which is correct
      // here because this deployment decodes exactly one; a multi-system
      // deployment must resolve the real systemId and pass it.
      await mergeAutomaticPatch(
        node.id,
        uploadPatchMembers(
          formFirstString(form, 'patches'),
          safeInt(formFirstString(form, 'talkgroup')),
        ),
        startedAt,
        safeInt(formFirstString(form, 'source')),
      );
    } catch (err) {
      log.warn({ err, node: node.id.slice(0, 8) }, 'node relay: patch merge failed');
    }
  };

  // 6b. NSW PF talkgroups never reach central rdio (see isNswPfTalkgroup).
  //     Acked, so the agent's queue drains instead of retrying a call that can
  //     never be delivered. Not counted and not merged: no audio went
  //     anywhere.
  const talkgroup = safeInt(formFirstString(form, 'talkgroup'));
  if (isNswPfTalkgroup(talkgroup)) {
    log.info(`node relay: NSW PF talkgroup ${talkgroup}, not forwarded node=${node.id.slice(0, 8)}`);
    return c.json({ ok: true, fed: false, dropped: 'nswpf talkgroup' });
  }

  // 6c. Feed gate. A node is enabled (decoding, streaming spectrum/status) but
  //     its feed to the central rdio is a separate switch that starts OFF. When
  //     the feed is off, accept + COUNT the call (so reception shows in the
  //     node's per-node stats) but do NOT forward it, and ack so the agent's
  //     queue drains instead of retrying.
  if (!node.feed_enabled) {
    let bytes = 0;
    const audio = form['audio'];
    const af = Array.isArray(audio) ? audio.find((x) => x instanceof File) : audio;
    if (af instanceof File) bytes = af.size;
    try {
      await bumpNodeCallStat(node.id, bytes);
    } catch (err) {
      log.warn({ err, node: node.id.slice(0, 8) }, 'node relay: stat bump failed (feed off)');
    }
    // Delivered as far as it will ever go: the feed is off by policy, not by
    // failure, so the merge belongs here.
    await mergeUploadPatch();
    log.info(`node relay: feed off, not forwarded node=${node.id.slice(0, 8)} bytes=${bytes}`);
    return c.json({ ok: true, fed: false });
  }

  // 7. Rebuild a FormData from CALL_UPLOAD_FIELDS only, ONE value each (the
  //    first — the same one the PF filter above read). `key` is never copied:
  //    the internal key is force-set below so the node can never inject an
  //    alternate central-rdio key. Files keep their filename + we grab the
  //    audio file's size for the per-node byte rollup.
  const fd = new FormData();
  let bytes = 0;
  for (const [name, value] of Object.entries(form)) {
    if (!CALL_UPLOAD_FIELDS.has(name)) continue;
    const v = Array.isArray(value) ? value[0] : value;
    if (v === undefined) continue;
    if (name === 'audio') {
      if (!(v instanceof File)) continue;
      fd.append(name, v, v.name);
      bytes = v.size;
    } else if (typeof v === 'string') {
      fd.append(name, v);
    }
  }
  // dateTime from the node's clock: kept when within ±48h of ours, else the
  // receipt time (a node clock that far out would file the call days away
  // and could make rdio's duplicate check drop a real call).
  {
    const dt = parseCallDateTime(formFirstString(form, 'dateTime'));
    if (!dt || Math.abs(dt.getTime() - Date.now()) > CALL_MAX_SKEW_MS) {
      fd.set('dateTime', new Date().toISOString().replace(/\.\d{3}Z$/, 'Z'));
    }
  }
  // set() (not append()) guarantees exactly one `key`, present even if the
  // incoming body carried none.
  fd.set('key', internalKey);

  // 8. Forward to the central rdio-scanner. fetch derives the multipart
  //    boundary from the FormData automatically.
  const target = `${internalUrl.replace(/\/$/, '')}/api/call-upload`;
  let resp: Response;
  const relayStartedAt = Date.now();
  try {
    resp = await fetch(target, {
      method: 'POST',
      body: fd,
      signal: AbortSignal.timeout(config.RELAY_TIMEOUT_MS),
    });
  } catch (err) {
    log.warn(
      {
        cause: describeRelayError(err),
        ms: Date.now() - relayStartedAt,
        node: node.id.slice(0, 8),
      },
      'node relay: fetch failed',
    );
    return c.json({ error: 'relay failed' }, 502);
  }

  // 9. Success → best-effort stats bump + ok. Otherwise surface upstream.
  if (resp.ok) {
    hub.recordUpload(node.id); // rolling 10-min "calls forwarded" signal
    try {
      await bumpNodeCallStat(node.id, bytes);
    } catch (err) {
      log.warn({ err, node: node.id.slice(0, 8) }, 'node relay: stat bump failed');
    }
    // Only here: a 502 below leaves the calls unmerged and the agent's retry
    // merges them once, on the attempt that actually lands.
    await mergeUploadPatch();
    log.info(`node relay ok node=${node.id.slice(0, 8)} bytes=${bytes}`);
    return c.json({ ok: true });
  }

  // 10. Upstream rejected — log status + a short body snippet.
  const snippet = (await resp.text().catch(() => '')).slice(0, 200);
  log.warn(
    `node relay: upstream ${resp.status} node=${node.id.slice(0, 8)} ${snippet}`,
  );
  // A 4xx from central about THIS call (incomplete, unknown system or
  // talkgroup) can't be fixed by retrying: 422 tells the agent to drop it
  // instead of blocking its queue behind it for 5 minutes. 401/403 (our
  // internal key refused) and 429 are relay-side problems, so they stay 502
  // and the call waits for the fix like any outage.
  if (resp.status >= 400 && resp.status < 500 && ![401, 403, 408, 429].includes(resp.status)) {
    return c.json({ error: 'upstream rejected', status: resp.status }, 422);
  }
  return c.json({ error: 'upstream rejected', status: resp.status }, 502);
});

// ---------------------------------------------------------------------------
// POST /api/node-ingest/activity
//
// Batches of vce ACTIVITY events from a RADIO node's agent. These are the
// ONLY source of node_radio_events rows (migration 044): they carry the real
// P25 identity (wacn/systemId) + per-event site/action/encryption that rdio
// call uploads don't. Nothing is forwarded anywhere — this is pure capture,
// so neither the relay config nor the feed gate applies. Re-sent batches
// dedupe on (node, streamId, event id) and are NOT errors: `accepted` counts
// newly-inserted events only.
// ---------------------------------------------------------------------------

// JSON body cap. 500 events × ~200 bytes is well under this; anything bigger
// is a bug or abuse. Manual Content-Length guard like the other routes (NEVER
// hono bodyLimit — it fully buffers chunked bodies in RAM).
const MAX_ACTIVITY_BYTES = 256 * 1024;

// Per-node rate limit: the agent batches (≤500 events/post), so even a busy
// network needs a handful of posts per minute. 30/min bounds a hostile node.
const activityRateOk = makeNodeRateLimiter(30, 60_000);

/** Events (not posts) one node may add per minute. 30 posts of 500 allowed
 *  15,000 rows a minute, ~21M a day kept 30 days, and the node picks its own
 *  streamId so replays don't dedupe. A busy P25 control channel is a few
 *  thousand events a minute. Over budget answers 429: the agent keeps the
 *  batch and re-sends it, so nothing real is lost. */
const ACTIVITY_EVENTS_PER_MIN = 6_000;
const activityBudget = new Map<string, { startMs: number; events: number }>();
function activityEventsOk(nodeId: string, n: number, nowMs = Date.now()): boolean {
  const b = activityBudget.get(nodeId);
  if (!b || nowMs - b.startMs >= 60_000) {
    activityBudget.set(nodeId, { startMs: nowMs, events: n });
    return n <= ACTIVITY_EVENTS_PER_MIN;
  }
  if (b.events + n > ACTIVITY_EVENTS_PER_MIN) return false;
  b.events += n;
  return true;
}

const ActivityEventSchema = z.object({
  // Agent-side event id, unique per stream (dedupe key with streamId).
  id: z.number().int().min(0),
  // Event time, unix milliseconds (server clamps to now±48h).
  atMs: z.number().int(),
  action: z.string().min(1).max(32),
  eventType: z.string().min(1).max(48),
  source: z.number().int().nullish(),
  target: z.number().int().nullish(),
  frequencyHz: z.number().int().nullish(),
  timeslot: z.number().int().nullish(),
  encrypted: z.boolean().default(false),
  rfss: z.number().int().nullish(),
  site: z.number().int().nullish(),
  nac: z.number().int().nullish(),
  wacn: z.number().int().nullish(),
  systemId: z.number().int().nullish(),
  // Validated but not stored — labels resolve from the global agencies
  // config at read time (see services/nodeEvents.ts).
  channelName: z.string().max(128).nullish(),
  // Friendly P25 system name (e.g. "NSWPSN") → node_radio_events.system_label.
  // Talker/OTA alias for the source radio → node_radio_events.source_alias.
  // Both optional/nullable so older agents (which omit them) still validate.
  systemName: z.string().max(128).nullish(),
  sourceAlias: z.string().max(128).nullish(),
  // The talkgroups patched into this call. A patched transmission carries the
  // PATCH GROUP as its `target` — a supergroup nobody scans — so without these
  // the real channels carrying the conversation are unknowable. Omitted by the
  // agent when empty and absent entirely from control servers older than the
  // change that added it, hence nullish. Capped well above any real patch.
  patchMembers: z.array(z.number().int().positive()).max(64).nullish(),
});

const ActivityBodySchema = z.object({
  // The agent's decoder-session id: event ids restart per stream, so the
  // pair (streamId, id) is the idempotency key.
  streamId: z.string().min(8).max(64),
  events: z.array(ActivityEventSchema).max(500),
});

nodeIngestRouter.post('/api/node-ingest/activity', async (c) => {
  // 1-2. Node credentials + per-node token resolve (role gated), TOFU install
  //      match — identical to call-upload.
  const token = c.req.header('X-Node-Token');
  const installId = c.req.header('X-Node-Install');
  if (!token || !installId) {
    return c.json({ error: 'missing node credentials' }, 401);
  }
  const r = await resolveNodeToken(token, clientIp(c));
  if (!r.ok) return authFailureResponse(c, r.reason);
  if (r.installId && r.installId !== installId) {
    return installMismatchResponse(c);
  }
  // Only radio-kind nodes decode P25 activity. Hard-reject the rest.
  if (r.kind !== 'radio') {
    return c.json({ error: 'not a radio node' }, 403);
  }
  const node = { id: r.nodeId };

  // 3. Per-node rate limit. Must be a NON-2xx: the shipper advances its cursor
  //    on any 2xx, so an ack here would silently lose the batch. 429 keeps the
  //    cursor in place and the agent retries the same events next tick.
  if (!activityRateOk(node.id)) {
    log.warn(`activity ingest: RATE-LIMITED node=${node.id.slice(0, 8)}`);
    return c.json({ ok: false, error: 'rate limit' }, 429);
  }

  // 4. Size guard — require Content-Length and cap it (closes the
  //    chunked-body bypass, same rationale as the other routes).
  const lenHeader = c.req.header('content-length');
  const len = Number(lenHeader ?? '');
  if (lenHeader === undefined || !Number.isFinite(len)) {
    return c.json({ error: 'length required' }, 411);
  }
  if (len > MAX_ACTIVITY_BYTES) {
    return c.json({ error: 'batch too large' }, 413);
  }

  // 5. Parse + validate.
  let parsed: z.infer<typeof ActivityBodySchema>;
  try {
    parsed = ActivityBodySchema.parse(await c.req.json());
  } catch {
    return c.json({ error: 'bad body' }, 400);
  }
  if (!activityEventsOk(node.id, parsed.events.length)) {
    log.warn(`activity ingest: EVENT BUDGET node=${node.id.slice(0, 8)} events=${parsed.events.length}`);
    return c.json({ ok: false, error: 'rate limit' }, 429);
  }

  // 6. Record. Fire-safe by contract (never throws); returns how many events
  //    were NEWLY inserted — deduped re-sends yield a smaller `accepted` and
  //    that is success, not an error. `failed` is different: those events
  //    rolled back and exist nowhere.
  const { accepted, failed } = await recordActivityEvents(
    node.id,
    parsed.streamId,
    parsed.events.map((ev) => ({
      id: ev.id,
      atMs: ev.atMs,
      action: ev.action,
      eventType: ev.eventType,
      source: ev.source ?? null,
      target: ev.target ?? null,
      frequencyHz: ev.frequencyHz ?? null,
      timeslot: ev.timeslot ?? null,
      encrypted: ev.encrypted,
      rfss: ev.rfss ?? null,
      site: ev.site ?? null,
      nac: ev.nac ?? null,
      wacn: ev.wacn ?? null,
      systemId: ev.systemId ?? null,
      channelName: ev.channelName ?? null,
      systemName: ev.systemName ?? null,
      sourceAlias: ev.sourceAlias ?? null,
      patchMembers: ev.patchMembers ?? null,
    })),
  );
  log.info(
    `activity ingest node=${node.id.slice(0, 8)} stream=${parsed.streamId.slice(0, 12)} events=${parsed.events.length} accepted=${accepted}${failed ? ` FAILED=${failed}` : ''}`,
  );
  // Any failure refuses the whole ack. The agent advances its cursor on any
  // 2xx, so acking a partial batch made the failed events cease to exist —
  // they rolled back here and the agent never offered them again. A 503 makes
  // it re-send the batch, and the (node_id, stream_id, source_event_id)
  // unique index absorbs the events that DID land, so a retry can only fill
  // the gap, never double-count.
  if (failed > 0) {
    return c.json({ ok: false, accepted, failed }, 503);
  }
  return c.json({ ok: true, accepted });
});

// ---------------------------------------------------------------------------
// POST /api/node-ingest/site-snapshots
//
// Deep P25 site metadata (migration 047) from a RADIO node's agent — the
// sdrtrunk-vce GET /site/snapshots feed (control channel, channel plan,
// neighbors, frequency bands, decode quality). Pure capture like /activity:
// nothing forwarded, no relay config / feed gate. Idempotent — re-POSTing a
// batch UPSERTs on (node, system, rfss, site), never duplicates. Same node
// auth + guards as /activity.
// ---------------------------------------------------------------------------

// JSON body cap. Manual Content-Length guard (NEVER hono bodyLimit — it
// buffers chunked bodies).
//
// The original 512KB was sized for "a node monitors a handful of sites". That
// is wrong: a node reports every site it has OBSERVED, and a live node was
// posting 116 of them, each carrying nested channels, neighbours, bands and
// patch groups. It outgrew the cap and began returning 413, which silently
// stopped ALL site metadata updating — the site drill-downs just went stale,
// with the rejection visible only in the API log.
//
// 4MB is a stopgap. The real fix is upstream: the node's /site/snapshots has
// no LIMIT and no time filter, so this payload grows without bound as the node
// observes more site generations. Until that is bounded, this cap must sit
// above whatever a real node produces, because exceeding it loses the data.
const MAX_SITE_BYTES = 4 * 1024 * 1024;

// Per-node rate limit. Sites change rarely; the agent re-posts its full set
// on a slow cadence, so a few posts/min is plenty. 20/min bounds abuse.
const siteRateOk = makeNodeRateLimiter(20, 60_000);

// Nested facts are stored verbatim as JSONB (read whole, never queried
// column-wise), so they are passthrough-validated as arrays/records rather
// than field-by-field — keeps the ingest tolerant of vce contract additions.
const SiteChannelSchema = z.record(z.string(), z.unknown());
const SiteSnapshotSchema = z.object({
  systemId: z.number().int().nullish(),
  rfss: z.number().int().nullish(),
  siteId: z.number().int().nullish(),
  guid: z.string().max(128).nullish(),
  systemName: z.string().max(128).nullish(),
  wacn: z.number().int().nullish(),
  nac: z.number().int().nullish(),
  lra: z.number().int().nullish(),
  channelName: z.string().max(128).nullish(),
  controlFrequencyMhz: z.number().nullish(),
  controlLcn: z.string().max(32).nullish(),
  affiliatedRadioCount: z.number().int().nullish(),
  observationCount: z.number().int().nullish(),
  firstSeenMs: z.number().int().nullish(),
  lastSeenMs: z.number().int().nullish(),
  status: z.record(z.string(), z.unknown()).nullish(),
  channels: z.array(SiteChannelSchema).max(512).nullish(),
  neighbors: z.array(SiteChannelSchema).max(512).nullish(),
  bands: z.array(SiteChannelSchema).max(64).nullish(),
  // Active patch groups: {patchGroup, version, confirmedAtMs, talkgroups[]}.
  // Loose element shape (like the sibling lists) so a runtime that adds a field
  // doesn't 400 the whole batch; capped because a patch merges a handful of
  // talkgroups, never hundreds.
  patches: z.array(z.record(z.string(), z.unknown())).max(256).nullish(),
  quality: z.record(z.string(), z.unknown()).nullish(),
});

// The vce endpoint returns {sites:[...]}; the agent may forward either that
// wrapper or the bare array. Accept both, nullish-tolerant.
const SiteBodySchema = z.union([
  z.array(SiteSnapshotSchema).max(256),
  z.object({ sites: z.array(SiteSnapshotSchema).max(256) }),
]);

// ---------------------------------------------------------------------------
// POST /api/node-ingest/raw-log?name=<file> — a RADIO node's agent uploads one
// finished, gzipped SDR-Trunk decoded-message log while staff have a raw
// message capture running on it (services/nodes/rawLogs.ts). The body is the
// gzip file itself, streamed to disk; nothing is parsed or stored in the
// database. Auth mirrors /site-snapshots.
//
// 409 means "no capture is running and none just ended": the agent discards
// the file instead of retrying it forever.
// ---------------------------------------------------------------------------
const rawLogRateOk = makeNodeRateLimiter(120, 60_000);
/** Captures whose "turn logging off" push has been sent since this process
 *  started, keyed node:until. An upload after the end is what triggers the
 *  push when the timer that should have did not survive a restart. */
const rawLogOffPushed = new Set<string>();

nodeIngestRouter.post('/api/node-ingest/raw-log', async (c) => {
  const token = c.req.header('X-Node-Token');
  const installId = c.req.header('X-Node-Install');
  if (!token || !installId) {
    return c.json({ error: 'missing node credentials' }, 401);
  }
  const r = await resolveNodeToken(token, clientIp(c));
  if (!r.ok) return authFailureResponse(c, r.reason);
  if (r.installId && r.installId !== installId) {
    return installMismatchResponse(c);
  }
  if (r.kind !== 'radio') {
    return c.json({ error: 'not a radio node' }, 403);
  }
  if (!rawLogRateOk(r.nodeId)) {
    return c.json({ ok: false, error: 'rate limit' }, 429);
  }
  const node = await getNode(r.nodeId);
  if (!node) return c.json({ error: 'node registry unavailable' }, 503);
  if (!rawLogUploadAllowed(node)) {
    return c.json({ ok: false, error: 'no capture running' }, 409);
  }
  // The capture is over but the node is still logging: its config was never
  // told. Push the one that turns it off, once per capture.
  if (!rawLoggingActive(node)) {
    const key = `${r.nodeId}:${rawLoggingUntilOf(node)}`;
    if (!rawLogOffPushed.has(key)) {
      rawLogOffPushed.add(key);
      void pushConfigToNode(r.nodeId).catch(() => {});
    }
  }
  const lenHeader = c.req.header('content-length');
  const len = Number(lenHeader ?? '');
  if (lenHeader === undefined || !Number.isFinite(len)) {
    return c.json({ error: 'length required' }, 411);
  }
  if (len > RAW_LOG_MAX_FILE_BYTES) {
    return c.json({ error: 'file too large' }, 413);
  }
  const saved = await saveRawLog(r.nodeId, c.req.query('name') ?? '', c.req.raw.body);
  if (!saved.ok) {
    if (saved.reason === 'bad_name') return c.json({ error: 'bad name' }, 400);
    if (saved.reason === 'too_large') return c.json({ error: 'file too large' }, 413);
    return c.json({ error: 'could not store the file' }, 500);
  }
  log.info({ nodeId: r.nodeId, name: saved.name, bytes: saved.bytes }, 'raw message log stored');
  return c.json({ ok: true, name: saved.name, bytes: saved.bytes });
});

// ---------------------------------------------------------------------------
// POST /api/node-ingest/site-survey — the agent reports a finished (or
// aborted) RF site survey: raw medians per candidate, no threshold applied
// (the backend owns the pass bar). Auth/limits mirror /site-snapshots.
// ---------------------------------------------------------------------------
const surveyRateOk = makeNodeRateLimiter(6, 60_000);
const MAX_SURVEY_BYTES = 256 * 1024;

const SurveyResultSchema = z.object({
  grnKey: z.string().max(120).nullable().optional(),
  siteName: z.string().min(1).max(120),
  // Bounded to the band the dataset itself is bounded to (parseControlMhz
  // refuses anything outside 100-1000 MHz). A passing result is written into
  // the node's channel list, so this is the one field a node reports that
  // becomes configuration — it does not get to name an arbitrary frequency.
  freqHz: z.number().int().min(100_000_000).max(1_000_000_000),
  altFreqHz: z.number().int().min(100_000_000).max(1_000_000_000).nullable().optional(),
  outcome: z.enum(['measured', 'noLock', 'unmeasured']),
  medianPct: z.number().min(0).max(100).nullable().optional(),
  samples: z.number().int().min(0).max(1000).default(0),
  // Signal level is informational, not a verdict — accept whatever the
  // receiver reports (a clipping front end can read at or above 0 dBFS)
  // rather than rejecting a whole survey over one odd number.
  signalDbfs: z.number().min(-200).max(50).nullable().optional(),
  isAlt: z.boolean().default(false),
});
const SurveyBodySchema = z.object({
  surveyId: z.number().int().positive(),
  aborted: z.boolean().default(false),
  note: z.string().max(500).nullable().optional(),
  results: z.array(SurveyResultSchema).max(400),
});

nodeIngestRouter.post('/api/node-ingest/site-survey', async (c) => {
  const token = c.req.header('X-Node-Token');
  const installId = c.req.header('X-Node-Install');
  if (!token || !installId) {
    return c.json({ error: 'missing node credentials' }, 401);
  }
  const r = await resolveNodeToken(token, clientIp(c));
  if (!r.ok) return authFailureResponse(c, r.reason);
  if (r.installId && r.installId !== installId) {
    return installMismatchResponse(c);
  }
  if (r.kind !== 'radio') {
    return c.json({ error: 'not a radio node' }, 403);
  }
  if (!surveyRateOk(r.nodeId)) {
    return c.json({ ok: false, error: 'rate limit' }, 429);
  }
  const lenHeader = c.req.header('content-length');
  const len = Number(lenHeader ?? '');
  if (lenHeader === undefined || !Number.isFinite(len)) {
    return c.json({ error: 'length required' }, 411);
  }
  if (len > MAX_SURVEY_BYTES) {
    return c.json({ error: 'report too large' }, 413);
  }
  let parsed: z.infer<typeof SurveyBodySchema>;
  try {
    parsed = SurveyBodySchema.parse(await c.req.json());
  } catch {
    return c.json({ error: 'bad body' }, 400);
  }
  const out = await ingestSurveyResults(
    r.nodeId,
    parsed.surveyId,
    parsed.results.map((x) => ({
      grnKey: x.grnKey ?? null,
      siteName: x.siteName,
      freqHz: x.freqHz,
      altFreqHz: x.altFreqHz ?? null,
      outcome: x.outcome,
      medianPct: x.medianPct ?? null,
      samples: x.samples,
      signalDbfs: x.signalDbfs ?? null,
      isAlt: x.isAlt,
    })),
    parsed.note ?? null,
    parsed.aborted,
  );
  if (!out.ok) return c.json({ error: out.error }, 409);
  return c.json({ ok: true, added: out.added ?? 0 });
});

nodeIngestRouter.post('/api/node-ingest/site-snapshots', async (c) => {
  // 1-2. Node credentials + per-node token resolve (role gated), TOFU install
  //      match — identical to /activity.
  const token = c.req.header('X-Node-Token');
  const installId = c.req.header('X-Node-Install');
  if (!token || !installId) {
    return c.json({ error: 'missing node credentials' }, 401);
  }
  const r = await resolveNodeToken(token, clientIp(c));
  if (!r.ok) return authFailureResponse(c, r.reason);
  if (r.installId && r.installId !== installId) {
    return installMismatchResponse(c);
  }
  // Only radio-kind nodes decode P25 sites. Hard-reject the rest.
  if (r.kind !== 'radio') {
    return c.json({ error: 'not a radio node' }, 403);
  }
  const node = { id: r.nodeId };

  // 3. Per-node rate limit. NON-2xx so the agent retries the same set next
  //    tick (a 2xx would advance its cursor and lose the batch).
  if (!siteRateOk(node.id)) {
    log.warn(`site ingest: RATE-LIMITED node=${node.id.slice(0, 8)}`);
    return c.json({ ok: false, error: 'rate limit' }, 429);
  }

  // 4. Size guard — require Content-Length and cap it (closes the
  //    chunked-body bypass, same rationale as the other routes).
  const lenHeader = c.req.header('content-length');
  const len = Number(lenHeader ?? '');
  if (lenHeader === undefined || !Number.isFinite(len)) {
    return c.json({ error: 'length required' }, 411);
  }
  if (len > MAX_SITE_BYTES) {
    return c.json({ error: 'batch too large' }, 413);
  }

  // 5. Parse + validate.
  let parsed: z.infer<typeof SiteBodySchema>;
  try {
    parsed = SiteBodySchema.parse(await c.req.json());
  } catch {
    return c.json({ error: 'bad body' }, 400);
  }
  const sites = Array.isArray(parsed) ? parsed : parsed.sites;

  // 6. Upsert. Fire-safe by contract (never throws); returns rows written.
  const written = await upsertSiteSnapshots(
    node.id,
    sites.map((s) => ({
      systemId: s.systemId ?? null,
      rfss: s.rfss ?? null,
      siteId: s.siteId ?? null,
      guid: s.guid ?? null,
      systemName: s.systemName ?? null,
      wacn: s.wacn ?? null,
      nac: s.nac ?? null,
      lra: s.lra ?? null,
      channelName: s.channelName ?? null,
      controlFrequencyMhz: s.controlFrequencyMhz ?? null,
      controlLcn: s.controlLcn ?? null,
      affiliatedRadioCount: s.affiliatedRadioCount ?? null,
      observationCount: s.observationCount ?? null,
      firstSeenMs: s.firstSeenMs ?? null,
      // Never in the future: a future lastSeenMs kept a site marked
      // "monitored" on the public map long after the node stopped hearing it.
      lastSeenMs: s.lastSeenMs == null ? null : Math.min(s.lastSeenMs, Date.now()),
      status: s.status ?? null,
      channels: s.channels ?? [],
      neighbors: s.neighbors ?? [],
      bands: s.bands ?? [],
      patches: s.patches ?? [],
      quality: s.quality ?? null,
    })),
  );
  log.info(
    `site ingest node=${node.id.slice(0, 8)} sites=${sites.length} written=${written}`,
  );
  return c.json({ ok: true, written });
});

// ---------------------------------------------------------------------------
// POST /api/node-ingest/pager-upload
//
// A PAGER feeder node decodes POCSAG locally (rtl_fm | multimon-ng) and relays
// each decoded message here. We forward it into the central Pagermon for the
// NODE'S STATE (one per state — see globalConfig.getPagerIngest /
// config.PAGERMON_INGEST_*) with the server-held apikey, so the Pagermon keys
// stay server-side and the node's feed toggle cuts the feed — the SAME relay
// model as call-upload. Body is JSON (messages are tiny), NOT multipart.
// ---------------------------------------------------------------------------

// A pager message is small — a few hundred bytes — and a batch carries at
// most PAGER_BATCH_MAX of them, each zod-capped at 4000 chars of text. 256KB
// bounds the worst legitimate batch with headroom while still keeping a
// hostile/buggy node from streaming a giant body into RAM.
const MAX_PAGER_BYTES = 256 * 1024;
// Batch ceiling. Chosen against the rx limiter (1800/min): one batch is a
// second of budget, so a drain stays smooth rather than gulping the minute.
const PAGER_BATCH_MAX = 25;

// What gets filtered (blocked capcodes, empty/garbage bodies, FRNSW clock
// ticks) lives in services/pagerFilter.ts, because the staff Data tab splits
// stored pages by the same rules.

// Two rate limits, because one was conflating two different things and the
// conflation lost real traffic. A node draining a large disk backlog (seen at
// 3,699 after a poison-message wedge) bursts far past any live paging rate;
// the old single 120/min limiter both CHARGED the cheap paths (blocked
// capcodes, noise — local acks that never touch Pagermon) and answered the
// excess with an ACK-AND-DROP, which the agent dequeues on. So the drain
// burned its whole budget on junk in ~20 seconds and then every message —
// including the real pages the queue had faithfully kept through the outage —
// was deleted with a 200.
//
//   - rx limiter: generous (30/s) — protects the DB event capture from a
//     genuinely hostile flood while letting a backlog drain run hot.
//   - forward limiter: 120/min — protects central Pagermon, checked only for
//     messages that actually reach the forward.
//
// BOTH answer 429, never an ack: the agent advances its queue on any 2xx, so
// an ack here is deletion. 429 keeps the item and it retries — same rule the
// activity ingest documents at its own limiter.
const pagerRxRateOk = makeNodeRateLimiter(1800, 60_000);
const pagerForwardRateOk = makeNodeRateLimiter(120, 60_000);

/** POCSAG / FLEX capcode: 1-10 digits. */
const PAGER_ADDRESS_RE = /^\d{1,10}$/;
/** How far ahead of the server clock a node's page time may be. */
const PAGER_MAX_FUTURE_MS = 60_000;
/** Oldest page time accepted from an agent that does not send its own clock
 *  (before pager-agent 0.1.30): an older one may be a broken clock. */
const PAGER_MAX_PAST_MS = 24 * 60 * 60_000;
/** Oldest accepted when the agent does send its clock, so a page's age is
 *  known: a queue held through a long outage. Pagermon keeps 30 days. */
const PAGER_MAX_BACKLOG_MS = 30 * 24 * 60 * 60_000;
/** A node clock this close to ours is right; the gap is network delay. */
const PAGER_CLOCK_SLACK_MS = 60_000;

/**
 * The page time to store and forward: the node's own time when it is within
 * [now - 24h, now + 60s], else the server's receipt time. Always returns an
 * ISO string.
 *
 * `agentNowMs` is the node's clock as it sent the request (X-Node-Time). With
 * it, a clock that is out is corrected by the difference, and a page up to 30
 * days old keeps its time: without it, a backlog over a day old was stamped
 * with the time it arrived and passed for new pages.
 */
export function clampPagerTimestamp(ts: string | undefined, nowMs: number, agentNowMs?: number): string {
  let t = ts ? new Date(ts).getTime() : NaN;
  const clockKnown = agentNowMs !== undefined && Number.isFinite(agentNowMs);
  if (clockKnown && Math.abs(nowMs - agentNowMs) > PAGER_CLOCK_SLACK_MS) t += nowMs - agentNowMs;
  const maxPast = clockKnown ? PAGER_MAX_BACKLOG_MS : PAGER_MAX_PAST_MS;
  if (!Number.isFinite(t) || t > nowMs + PAGER_MAX_FUTURE_MS || t < nowMs - maxPast) {
    return new Date(nowMs).toISOString();
  }
  return new Date(t).toISOString();
}

const PagerMsgSchema = z.object({
  // POCSAG capcode / address (digits). Kept as a string — Pagermon treats it as text.
  address: z.string().min(1).max(32),
  // Decoder function bits 0-3 (optional).
  function: z.union([z.number().int().min(0).max(3), z.string().max(2)]).optional(),
  // The decoded message text.
  message: z.string().max(4000).default(''),
  // ISO-8601 timestamp from the agent; we default to now() if absent/garbage.
  timestamp: z.string().max(40).optional(),
  // A short label of the source reader (e.g. "NSWRFS" / "FRNSW").
  source: z.string().max(64).default('pager'),
  // The frequency in MHz the message was heard on (optional, informational).
  freqMhz: z.number().optional(),
});

/** What happened to ONE pager message, decided by the shared pipeline.
 *  'acked' covers everything the agent should DELETE from its queue —
 *  forwarded, feed-off, or filtered/permanently-rejected (dropped names why).
 *  'retry' covers everything it should KEEP — rate limits, relay/upstream
 *  faults — because an ack under failure is deletion (the rule the rate-limit
 *  fix established; see the limiter comments above). */
type PagerRelayOutcome =
  | { acked: true; fed?: false; dropped?: string }
  | { acked: false; why: 'rate limit' | 'relay failed' | 'upstream'; status?: number };

async function relayOnePagerMessage(
  node: { id: string; feed_enabled: boolean },
  nodeRow: NodeRow | null,
  ingest: { url: string; apiKey: string },
  parsed: z.infer<typeof PagerMsgSchema>,
  agentNowMs?: number,
): Promise<PagerRelayOutcome> {
  // Reception rate limit — charged per MESSAGE, batch or not, so a batch is
  // not a way around it.
  if (!pagerRxRateOk(node.id)) {
    log.warn(`pager relay: RATE-LIMITED rx node=${node.id.slice(0, 8)}`);
    return { acked: false, why: 'rate limit' };
  }

  // A POCSAG/FLEX address is digits only. The agent only ever emits digits,
  // so anything else came from a hand-made request; it is never forwarded
  // (Pagermon has built SQL from the address) and is acked as dropped so a
  // queue holding one can't wedge on it.
  parsed.address = parsed.address.trim();
  if (!PAGER_ADDRESS_RE.test(parsed.address)) {
    log.warn(`pager relay: BAD ADDRESS ${JSON.stringify(parsed.address.slice(0, 32))} dropped node=${node.id.slice(0, 8)}`);
    return { acked: true, dropped: 'bad address' };
  }
  // The node's clock is not trusted: a future time would pin the page to the
  // top of Pagermon's newest-first list (and out of the 30-day prune), a stale
  // one (a Pi booted without an RTC) would hide it from Discord and fleet jobs.
  parsed.timestamp = clampPagerTimestamp(parsed.timestamp, Date.now(), agentNowMs);

  const rawMessage = parsed.message;
  parsed.message = sanitizePagerText(parsed.message);
  if (/<[A-Za-z]{2,3}>|[\u0000-\u001f\u007f]/.test(parsed.message)) {
    log.warn(
      `pager msg not fully cleaned: raw=${JSON.stringify(rawMessage)} clean=${JSON.stringify(parsed.message)}`,
    );
  }

  log.info(`pager rx node=${node.id.slice(0, 8)} addr=${parsed.address} src=${parsed.source} freq=${parsed.freqMhz ?? '?'}`);

  // Testing mode: the node is on hand-programmed frequencies, so its pages are
  // shown in the staff drawer only — never forwarded to Pagermon and never
  // stored, which keeps them out of the map, /logs and the pager stats. Acked
  // like Feed off so the agent deletes them from its queue.
  if (pagerTestingOf(nodeRow)) {
    hub.recordPagerMessage(node.id, {
      address: parsed.address,
      message: parsed.message,
      source: parsed.source,
      freqMhz: typeof parsed.freqMhz === 'number' ? parsed.freqMhz : null,
      at: Date.now(),
      testing: true,
    });
    log.info(`pager relay: TESTING, not forwarded addr=${parsed.address} node=${node.id.slice(0, 8)}`);
    return { acked: true, fed: false };
  }

  try {
    const tsMs = parsed.timestamp ? new Date(parsed.timestamp).getTime() : NaN;
    await recordPagerEvent({
      nodeId: node.id,
      receivedAt: Number.isFinite(tsMs) ? new Date(tsMs) : new Date(),
      capcode: parsed.address,
      function: safeInt(parsed.function),
      freqMhz: typeof parsed.freqMhz === 'number' ? parsed.freqMhz : null,
      message: parsed.message,
    });
  } catch (err) {
    log.warn({ err, node: node.id.slice(0, 8) }, 'pager relay: event capture failed');
  }

  const view = {
    address: parsed.address,
    message: parsed.message,
    source: parsed.source,
    freqMhz: typeof parsed.freqMhz === 'number' ? parsed.freqMhz : null,
    at: Date.now(),
  };

  if (BLOCKED_CAPCODES.has(parsed.address)) {
    hub.recordPagerMessage(node.id, { ...view, filtered: 'blocked capcode' });
    log.info(`pager relay: BLOCKED capcode ${parsed.address} (buffered as filtered, not forwarded) node=${node.id.slice(0, 8)}`);
    return { acked: true, dropped: 'blocked capcode' };
  }

  const noise = pagerNoiseReason(parsed.message);
  if (noise) {
    const reason = noise === 'empty' ? 'empty message' : 'noise';
    hub.recordPagerMessage(node.id, { ...view, filtered: reason });
    log.info(`pager relay: ${noise.toUpperCase()} body ${parsed.address} (buffered as filtered, not forwarded) node=${node.id.slice(0, 8)}`);
    return { acked: true, dropped: reason };
  }

  if (isPagerTimeCode(parsed.message)) {
    hub.recordPagerMessage(node.id, { ...view, filtered: 'time code' });
    log.info(`pager relay: TIME CODE ${parsed.address} "${parsed.message}" (buffered as filtered, not forwarded) node=${node.id.slice(0, 8)}`);
    return { acked: true, dropped: 'time code' };
  }

  hub.recordPagerMessage(node.id, view);

  if (!node.feed_enabled) {
    try {
      await bumpNodeCallStat(node.id, 0);
    } catch (err) {
      log.warn({ err, node: node.id.slice(0, 8) }, 'pager relay: stat bump failed (feed off)');
    }
    log.info(`pager relay: FEED OFF, not forwarded addr=${parsed.address} node=${node.id.slice(0, 8)}`);
    return { acked: true, fed: false };
  }

  if (!pagerForwardRateOk(node.id)) {
    log.warn(`pager relay: RATE-LIMITED forward node=${node.id.slice(0, 8)}`);
    return { acked: false, why: 'rate limit' };
  }

  const source = nodeRow?.name || parsed.source;
  const datetime = normalisePagerDatetime(parsed.timestamp);
  const body = new URLSearchParams({
    address: parsed.address,
    message: parsed.message,
    datetime,
    source,
    apikey: ingest.apiKey,
  });
  const target = `${ingest.url.replace(/\/$/, '')}/api/messages`;
  let resp: Response;
  const relayStartedAt = Date.now();
  try {
    resp = await fetch(target, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/x-www-form-urlencoded',
        Authorization: ingest.apiKey,
      },
      body,
      signal: AbortSignal.timeout(config.RELAY_TIMEOUT_MS),
    });
  } catch (err) {
    log.warn(
      {
        cause: describeRelayError(err),
        ms: Date.now() - relayStartedAt,
        node: node.id.slice(0, 8),
      },
      'pager relay: fetch failed',
    );
    return { acked: false, why: 'relay failed' };
  }

  if (resp.ok) {
    hub.recordUpload(node.id);
    try {
      await bumpNodeCallStat(node.id, 0);
    } catch (err) {
      log.warn({ err, node: node.id.slice(0, 8) }, 'pager relay: stat bump failed');
    }
    log.info(`pager relay ok node=${node.id.slice(0, 8)} addr=${parsed.address} src=${source}`);
    return { acked: true };
  }

  const snippet = (await resp.text().catch(() => '')).slice(0, 200);
  if (/address or message missing/i.test(snippet)) {
    hub.recordPagerMessage(node.id, { ...view, filtered: 'rejected by pagermon' });
    log.warn(`pager relay: PERMANENT upstream rejection, acking as dropped node=${node.id.slice(0, 8)} ${snippet}`);
    return { acked: true, dropped: 'rejected by pagermon' };
  }
  log.warn(`pager relay: upstream ${resp.status} node=${node.id.slice(0, 8)} ${snippet}`);
  return { acked: false, why: 'upstream', status: resp.status };
}

nodeIngestRouter.post('/api/node-ingest/pager-upload', async (c) => {
  // 1-2. Node credentials + per-node token resolve (role gated), TOFU install
  //      match — identical to call-upload. Auth comes FIRST: the forward
  //      target depends on which STATE this node is in, so it can only be
  //      resolved after the node is known.
  const token = c.req.header('X-Node-Token');
  const installId = c.req.header('X-Node-Install');
  if (!token || !installId) {
    return c.json({ error: 'missing node credentials' }, 401);
  }
  const r = await resolveNodeToken(token, clientIp(c));
  if (!r.ok) return authFailureResponse(c, r.reason);
  if (r.installId && r.installId !== installId) {
    return installMismatchResponse(c);
  }
  // Only pager-kind nodes may use this route — a radio node has no reason to,
  // and its agent never posts here. Hard-reject rather than warn.
  if (r.kind !== 'pager') {
    return c.json({ error: 'not a pager node' }, 403);
  }
  const node = { id: r.nodeId, feed_enabled: r.feedEnabled };

  // 3. Resolve the forward target for THIS node's state (NSW: DB row → legacy
  //    env; other states: their env pair). The row is also the source name for
  //    the forward below. A state without a configured Pagermon 503s loudly —
  //    never cross-feed another state's server — and the agent's queue holds
  //    the messages until it's configured.
  const nodeRow = await getNode(node.id).catch(() => null);
  const ingestRaw = await getPagerIngest(nodeRow?.state);
  if (!ingestRaw.url || !ingestRaw.apiKey) {
    return c.json({ error: `pagermon ingest not configured for state ${nodeRow?.state ?? 'NSW'}` }, 503);
  }
  // Narrowed re-binding: the guard above proves both non-null, but that
  // doesn't survive into the pipeline call's parameter type on its own.
  const ingest = { url: ingestRaw.url, apiKey: ingestRaw.apiKey };

  // 4. Size guard — require Content-Length and cap it (same rationale as the
  //    radio route: closes the chunked-body bypass).
  const lenHeader = c.req.header('content-length');
  const len = Number(lenHeader ?? '');
  if (lenHeader === undefined || !Number.isFinite(len)) {
    return c.json({ error: 'length required' }, 411);
  }
  if (len > MAX_PAGER_BYTES) {
    return c.json({ error: 'message too large' }, 413);
  }

  // The node's clock as it sent this (pager-agent 0.1.30+), to date its pages.
  const agentNowMs = Date.parse(c.req.header('X-Node-Time') ?? '');

  // 5. Parse. Two body shapes share one pipeline:
  //    - the original single message object (agents <= 0.1.19), whose
  //      response semantics are preserved EXACTLY — deployed agents map
  //      those status codes to keep/delete decisions on their disk queue;
  //    - { messages: [...] } (agents >= 0.1.20), answered 200 with per-item
  //      results so a backlog drains in round trips of PAGER_BATCH_MAX
  //      instead of one.
  let raw: unknown;
  try {
    raw = await c.req.json();
  } catch {
    return c.json({ error: 'bad body' }, 400);
  }

  const batch = (raw && typeof raw === 'object' && Array.isArray((raw as Record<string, unknown>)['messages']))
    ? ((raw as Record<string, unknown>)['messages'] as unknown[])
    : null;

  if (batch) {
    if (batch.length === 0 || batch.length > PAGER_BATCH_MAX) {
      return c.json({ error: `batch must hold 1..${PAGER_BATCH_MAX} messages` }, 400);
    }
    const results: Array<Record<string, unknown>> = [];
    for (const item of batch) {
      const parsed = PagerMsgSchema.safeParse(item);
      if (!parsed.success) {
        // Malformed forever — the agent can't repair it, so an ack (delete)
        // is the only answer that doesn't wedge the queue.
        log.warn(`pager relay: bad batch item acked as dropped node=${node.id.slice(0, 8)}`);
        results.push({ ok: true, dropped: 'bad message' });
        continue;
      }
      const out = await relayOnePagerMessage(node, nodeRow, ingest, parsed.data, agentNowMs);
      results.push(out.acked
        ? { ok: true, ...(out.fed === false ? { fed: false } : {}), ...(out.dropped ? { dropped: out.dropped } : {}) }
        : { ok: false, retry: true });
    }
    return c.json({ ok: true, results });
  }

  let parsed: z.infer<typeof PagerMsgSchema>;
  try {
    parsed = PagerMsgSchema.parse(raw);
  } catch {
    return c.json({ error: 'bad body' }, 400);
  }

  const out = await relayOnePagerMessage(node, nodeRow, ingest, parsed, agentNowMs);
  if (out.acked) {
    if (out.fed === false) return c.json({ ok: true, fed: false });
    if (out.dropped) return c.json({ ok: true, dropped: out.dropped });
    return c.json({ ok: true });
  }
  if (out.why === 'rate limit') return c.json({ ok: false, error: 'rate limit' }, 429);
  if (out.why === 'upstream') return c.json({ error: 'upstream rejected', status: out.status }, 502);
  return c.json({ error: 'relay failed' }, 502);
});

/** multimon-ng renders unprintable POCSAG control codes as BRACKETED mnemonics —
 *  "<EOT>", "<NUL>", "<STX>", 2-letter "<CR>"/"<LF>", … — never real content.
 *  Same class Pagermon's own reader.js strips (with /<[A-Za-z]{3}>/g); widened to
 *  {2,3} for the 2-letter controls. */
const BRACKET_MNEMONIC = /<[A-Za-z]{2,3}>/g;

/** Strip a decoded POCSAG page's framing/padding artifacts, mirroring both the
 *  node agent's cleanText and Pagermon's reference reader: (1) raw control bytes
 *  (< 0x20, DEL 0x7F) → space, (2) remove bracketed control mnemonics, (3) map
 *  Ä/Ü to [ ] (POCSAG national chars), (4) collapse whitespace + trim. Kept
 *  server-side too so pages stay clean even from a node on an older/other agent.
 *  Unbracketed words (e.g. "CAN") are never touched. */
function sanitizePagerText(s: string): string {
  let out = '';
  for (const ch of s) {
    const c = ch.codePointAt(0) ?? 0;
    out += c < 0x20 || c === 0x7f ? ' ' : ch;
  }
  out = out.replace(BRACKET_MNEMONIC, '').replace(/Ä/g, '[').replace(/Ü/g, ']');
  return out.split(/\s+/).filter(Boolean).join(' ');
}

/** Pagermon's /api/messages expects `datetime` as a UNIX timestamp in SECONDS
 *  (its DB + our read path in sources/pager.ts both treat the column as unix
 *  seconds). Sending an ISO string made Pagermon store an unparseable value and
 *  render "Invalid date". We derive the seconds from the agent's timestamp,
 *  which is stamped at DECODE/RECEIVE time on the node and preserved through the
 *  upload queue — so the page carries when it was heard, not when it reached the
 *  backend. Fall back to now() only if the agent sent nothing parseable. */
function normalisePagerDatetime(ts: string | undefined): string {
  let ms = NaN;
  if (ts) ms = new Date(ts).getTime();
  if (Number.isNaN(ms)) ms = Date.now();
  return String(Math.floor(ms / 1000));
}

// ---------------------------------------------------------------------------
// POST /api/node-ingest/adsb-upload
//
// One aircraft snapshot from an ADS-B feeder node: everything its decoder can
// currently see, plus that decoder's own statistics. Sent every ~2s, so each
// upload SUPERSEDES the last — nothing here is a durable record of individual
// positions, and nothing needs to be. What is durable is the per-node daily
// aggregate powering the staff Data tab.
// ---------------------------------------------------------------------------

// A busy site tracks a few hundred aircraft. With the detail fields (agent
// 0.1.17 on) a fully equipped airliner is about 550 bytes, so the 500-aircraft
// limit is about 275 KB plus the carried positions (~70 KB at their own cap):
// this sits clear of that worst case, where 256 KB would have refused it.
const MAX_ADSB_BYTES = 512 * 1024;

// Per-node rate limit. Snapshots are every 2s = 30/min (agent 0.1.16 on;
// earlier agents send every 5s); 45 leaves room for a queue draining after a
// network blip without letting a compromised node hammer the merge. Excess is ACK'd and dropped, never 429'd: a stale snapshot
// is superseded by the next one, so making the agent retry it would waste both
// ends' effort on data that is already worthless.
const adsbRateOk = makeNodeRateLimiter(45, 60_000);

const AdsbAircraftSchema = z.object({
  // Lowercase ICAO hex; readsb/dump1090 prefix non-ICAO TIS-B ids with '~'.
  hex: z.string().regex(/^~?[0-9a-fA-F]{3,8}$/),
  flight: z.string().max(12).nullish(),
  lat: z.number().min(-90).max(90),
  lon: z.number().min(-180).max(180),
  // 'ground' is dump1090's sentinel for a surface position.
  alt_baro: z.union([z.number(), z.literal('ground')]).nullish(),
  gs: z.number().nullish(),
  track: z.number().nullish(),
  squawk: z.string().max(4).nullish(),
  emergency: z.string().max(16).nullish(),
  category: z.string().max(3).nullish(),
  // Seconds since this position was received, relative to the snapshot's `at`.
  seen_pos: z.number().min(0).max(3600),
  // Detail, from agent 0.1.17 on (see AdsbDetail in sources/adsb.ts). All
  // optional and only loosely typed here: detailOf range-checks each one and
  // drops what is out of range, so a decoder quirk costs a field, not the
  // whole upload.
  alt_geom: z.number().nullish(),
  baro_rate: z.number().nullish(),
  geom_rate: z.number().nullish(),
  ias: z.number().nullish(),
  tas: z.number().nullish(),
  mach: z.number().nullish(),
  true_heading: z.number().nullish(),
  mag_heading: z.number().nullish(),
  roll: z.number().nullish(),
  nav_altitude_mcp: z.number().nullish(),
  nav_altitude_fms: z.number().nullish(),
  nav_heading: z.number().nullish(),
  nav_qnh: z.number().nullish(),
  nav_modes: z.array(z.string().max(12)).max(8).nullish(),
  // How the position was obtained, in readsb's words (adsb_icao, mlat, tisb_icao…).
  type: z.string().max(16).nullish(),
  nic: z.number().nullish(),
  nac_p: z.number().nullish(),
  sil: z.number().nullish(),
  rc: z.number().nullish(),
  version: z.number().nullish(),
  rssi: z.number().nullish(),
  messages: z.number().nullish(),
  // Positions seen between uploads, oldest first, as
  // [secondsBeforeAt, lat, lon, altFt]. Sent from agent 0.1.8 on: the decoder
  // has them at about 2 Hz, but aircraft.json only holds the current one, so
  // before this the map could never be denser than the poll that read it.
  // Ages are relative to `at` like seen_pos, so the node clock correction
  // covers them too.
  positions: z
    .array(z.tuple([
      z.number().min(0).max(3600),
      z.number().min(-90).max(90),
      z.number().min(-180).max(180),
      z.number().nullish(),
    ]))
    .max(32)
    .nullish(),
});

/**
 * No receiver hears this far. Line of sight to an airliner at cruise is about
 * 450 km; ducting stretches it now and then, which is what the slack is for.
 * A position beyond it is a bad decode or an invented one, and either way it
 * must not reach a public map under a real aircraft's address.
 */
const ADSB_MAX_KM_FROM_PIN = 800;

/** Values outside what an aircraft can report become "not reported". */
function inRange(v: number | null | undefined, min: number, max: number): number | null {
  return typeof v === 'number' && Number.isFinite(v) && v >= min && v <= max ? v : null;
}

/**
 * The aircraft worth keeping from one upload, and how many were not.
 *
 * Each is checked on its own. Validating the array as a whole meant one
 * malformed aircraft rejected all five hundred, and the agent then retried
 * the same snapshot, with the same aircraft in it, until it expired.
 */
export function acceptAdsbAircraft(
  raw: readonly unknown[],
  pin: { lat: number; lon: number } | null,
): { aircraft: Array<z.infer<typeof AdsbAircraftSchema>>; invalid: number; tooFar: number } {
  const aircraft: Array<z.infer<typeof AdsbAircraftSchema>> = [];
  let invalid = 0;
  let tooFar = 0;
  for (const item of raw) {
    const r = AdsbAircraftSchema.safeParse(item);
    if (!r.success) {
      invalid += 1;
      continue;
    }
    const a = r.data;
    if (pin && distanceKm(pin.lat, pin.lon, a.lat, a.lon) > ADSB_MAX_KM_FROM_PIN) {
      tooFar += 1;
      continue;
    }
    if (typeof a.alt_baro === 'number') a.alt_baro = inRange(a.alt_baro, -2_000, 100_000);
    a.gs = inRange(a.gs, 0, 1_500);
    a.track = inRange(a.track, 0, 360);
    if (a.positions) {
      a.positions = a.positions
        .filter((p) => !pin || distanceKm(pin.lat, pin.lon, p[1], p[2]) <= ADSB_MAX_KM_FROM_PIN)
        .map((p) => [p[0], p[1], p[2], inRange(p[3], -2_000, 100_000)]);
    }
    aircraft.push(a);
  }
  return { aircraft, invalid, tooFar };
}

/** nodeId -> when a dropped-aircraft warning was last logged. */
const _adsbDropLoggedAt = new Map<string, number>();

const AdsbUploadSchema = z.object({
  at: z.string().max(40),
  // Checked one by one in acceptAdsbAircraft, not here.
  aircraft: z.array(z.unknown()).max(500),
  stats: z
    .object({
      // Bounded: these land in integer/real columns of the node's daily and
      // hourly rows, and an out-of-range value made that upsert fail. A bad value
      // becomes null rather than failing the whole upload.
      msgRate: z.number().min(0).max(100_000).nullish().catch(null),
      aircraftTotal: z.number().int().min(0).max(100_000).nullish().catch(null),
      aircraftWithPos: z.number().int().min(0).max(100_000).nullish().catch(null),
      tracksAll: z.number().int().min(0).max(10_000_000).nullish().catch(null),
      maxRangeKm: z.number().min(0).max(1_000).nullish().catch(null),
      // dBFS, always negative. Sent only by agents from 0.1.6 on, so these
      // stay absent on an un-updated receiver rather than arriving as zero.
      signalDbfs: z.number().min(-100).max(10).nullish().catch(null),
      signalPeakDbfs: z.number().min(-100).max(10).nullish().catch(null),
    })
    .nullish(),
});

nodeIngestRouter.post('/api/node-ingest/adsb-upload', async (c) => {
  // 1-2. Node credentials, per-node token resolve (role gated), TOFU install
  //      match — identical to the other ingest routes.
  const token = c.req.header('X-Node-Token');
  const installId = c.req.header('X-Node-Install');
  if (!token || !installId) {
    return c.json({ error: 'missing node credentials' }, 401);
  }
  const r = await resolveNodeToken(token, clientIp(c));
  if (!r.ok) {
    // Not attributed to a node — the token did not resolve, so there is no node
    // to attribute it to. Goes to the fleet-wide ring instead.
    if (r.reason !== 'unavailable') recordAdsbAuthFailure(installId, r.reason);
    return authFailureResponse(c, r.reason);
  }
  if (r.installId && r.installId !== installId) {
    return installMismatchResponse(c);
  }
  // Only adsb-kind nodes may use this route.
  if (r.kind !== 'adsb') {
    return c.json({ error: 'not an adsb node' }, 403);
  }

  // Ack-and-drop is CORRECT here, unlike the pager route (which answers 429 so
  // nothing is lost): a position snapshot is superseded by the next one within
  // a second, and the agent expires anything older than 90s anyway — making it
  // retry a stale position would preserve nothing worth having.
  if (!adsbRateOk(r.nodeId)) {
    log.warn(`adsb ingest: RATE-LIMITED (dropped) node=${r.nodeId.slice(0, 8)}`);
    return c.json({ ok: true, dropped: 'rate limit' });
  }

  // 3. Size guard — require Content-Length and cap it (same rationale as the
  //    other routes: closes the chunked-body bypass).
  const lenHeader = c.req.header('content-length');
  const len = Number(lenHeader ?? '');
  if (lenHeader === undefined || !Number.isFinite(len)) {
    return c.json({ error: 'length required' }, 411);
  }
  if (len > MAX_ADSB_BYTES) {
    log.warn(
      `adsb ingest: snapshot too large node=${r.nodeId.slice(0, 8)} ${len} > ${MAX_ADSB_BYTES}`,
    );
    return c.json({ error: 'snapshot too large' }, 413);
  }

  // 4. Parse + validate.
  let envelope: z.infer<typeof AdsbUploadSchema>;
  try {
    envelope = AdsbUploadSchema.parse(await c.req.json());
  } catch (err) {
    log.warn(
      { err, node: r.nodeId.slice(0, 8) },
      'adsb ingest: malformed snapshot rejected',
    );
    return c.json({ error: 'bad body' }, 400);
  }

  // 5. Count the upload and fold it into the day's aggregate BEFORE the feed
  //    gate. Reception is the node's own performance record: a receiver with
  //    its feed paused is still working, and its Data tab should say so.
  //
  //    The node row is read here rather than after the gate because the
  //    antenna pin is what the range is measured FROM, and range belongs to
  //    that same performance record.
  const nodeRow = await getNode(r.nodeId).catch(() => null);
  const pin = typeof nodeRow?.lat === 'number' && typeof nodeRow?.lon === 'number'
    ? { lat: nodeRow.lat, lon: nodeRow.lon }
    : null;
  const kept = acceptAdsbAircraft(envelope.aircraft, pin);
  if (kept.invalid + kept.tooFar > 0
      && Date.now() - (_adsbDropLoggedAt.get(r.nodeId) ?? 0) > 60_000) {
    _adsbDropLoggedAt.set(r.nodeId, Date.now());
    log.warn(
      { node: r.nodeId.slice(0, 8), invalid: kept.invalid, tooFar: kept.tooFar, kept: kept.aircraft.length },
      'adsb ingest: aircraft dropped from an upload',
    );
  }
  const parsed = { ...envelope, aircraft: kept.aircraft };
  const positioned = parsed.aircraft;
  //    One walk over the aircraft does both jobs: the furthest one (the range
  //    figure) and its bearing (the coverage envelope). Neither costs more
  //    than the trig on a loop that has to run anyway.
  //    The positions carried between uploads count too. The tracks are drawn
  //    from them, so an envelope built from the two-second snapshots alone sat
  //    just inside its own tracks wherever an aircraft was heading outbound.
  const everyFix = positioned.flatMap((a) => [
    { lat: a.lat, lon: a.lon },
    ...(a.positions ?? []).map((p) => ({ lat: p[1], lon: p[2] })),
  ]);
  const rangeKm = foldCoverage(r.nodeId, nodeRow?.lat, nodeRow?.lon, everyFix);
  //    Nearest as well as furthest: on its own, "range" moves whenever the
  //    furthest aircraft leaves, so it described the traffic as much as the
  //    receiver. The pair describes the slice of sky actually in view.
  const range = snapshotRangeKm(nodeRow?.lat, nodeRow?.lon, positioned);
  hub.recordUpload(r.nodeId);
  accumulateAdsbDaily(r.nodeId, parsed.aircraft.length, parsed.stats ?? null, rangeKm);
  //    An ADS-B node that uploads over HTTP but whose WebSocket has dropped
  //    bumped nothing durable, so a receiver working perfectly could read as
  //    last seen hours ago. Rate-limited, because this runs on every upload.
  void touchNodeSeenThrottled(r.nodeId);
  markNodeSeen(r.nodeId);

  //    Traces, recent aircraft and range-now are recorded here too, BEFORE the
  //    gate: they are the receiver's own record, not something it publishes.
  //    Recording them after the gate left a paused node showing a coverage
  //    envelope with no tracks inside it.
  const { records, trails } = normalizeNodeUploadWithTrails(
    parsed, adsbNodeSourceId(r.nodeId, nodeRow?.name ?? null), Date.now(), r.nodeId);
  recordNodeAdsbReception(r.nodeId, records, range);
  //    The 3D coverage cells: every airborne position, by altitude, plus the
  //    "reported recently" set the missed-aircraft count compares against.
  foldLightcone(r.nodeId, nodeRow?.lat, nodeRow?.lon, nodeRow?.antenna_height_m, records, trails);
  // Persist the traces so the eight-hour map survives a restart. Rate-limits
  // itself to a minute, and is driven from here so it can only ever read
  // traces this upload has finished writing.
  maybeFlushNodeTracks();

  // 6. Feed gate — when off the node stays connected and counted, and its own
  //    Data tab stays complete, but nothing it hears reaches the live map.
  if (!r.feedEnabled) {
    return c.json({ ok: true, fed: false });
  }

  const accepted = recordNodeAdsbSnapshot(r.nodeId, nodeRow?.name ?? null, records);
  // Behind the gate with the snapshot, not beside the traces above: these
  // points are drawn on the PUBLIC map, so a paused feed must not add to them.
  const nowMs = Date.now();
  for (const [hex, pts] of trails) ingestNodeTrailPoints(hex, pts, nowMs);
  return c.json({ ok: true, accepted });
});

// ---------------------------------------------------------------------------
// GET /api/node-ingest/capabilities
// Lets the LOCAL rdio's downstream probe succeed while signalling no
// transcript-forward (transcription is central).
// ---------------------------------------------------------------------------
nodeIngestRouter.get('/api/node-ingest/capabilities', (c) => {
  return c.json({ features: [] });
});
