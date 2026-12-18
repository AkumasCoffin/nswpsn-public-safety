/**
 * AI-checked alerts: keyword matches become incidents, a local model checks
 * them, and only confirmed ones are sent. Used by the alert loop
 * (transcriptAlerts.ts) when ALERTS_AI_URL is set; without it the loop pushes
 * matches straight away as before.
 *
 *   keyword match ──► incident (open) ──► AI check queue ──► confirmed? ──► push / fleet job
 *                         ▲                    │                            │
 *     later receptions on │ the same talkgroup │ or radio id                │
 *     re-check pending ones, and update confirmed ones quietly ◄───────────┘
 *
 * One incident serves everyone whose keyword matched it: the model runs once
 * per incident, with every matched keyword in the same call, so its load grows
 * with how busy the radio is, not with how many people sign up.
 *
 * Linking: a match joins an open incident on the same talkgroup whose last
 * keyword match or key reception was under LINK_GAP_SECS ago; otherwise it
 * starts a new one. Radio ids are NOT used to link: a dispatcher's RID is on
 * every job. After a check, a second incident with the same "<name> Control"
 * (RFS) as an open one doesn't alert the same people again. An incident
 * closes ALERTS_INCIDENT_OPEN_MIN after its last match or key reception;
 * ordinary chatter on a busy talkgroup doesn't keep it open.
 *
 * Sending: a person (or a fleet preset) gets one alert per incident, when one
 * of THEIR keywords is confirmed, then (fleet jobs only) at most MAX_UPDATES job updates.
 * Reported / possible stay pending and are re-checked as receptions arrive,
 * and are sent the moment one confirms. Nothing is ever sent unchecked: if the
 * model can't be reached, matches wait (and are dropped when the incident
 * closes). nox, Dec 18: only verified alerts go out.
 *
 * Context: receptions on the same talkgroup, plus receptions from the same
 * RIDs on other talkgroups within RID_CONTEXT_SECS of a keyword match (a unit
 * keeps talking about other jobs afterwards), from an in-memory buffer the
 * loop fills from its normal read. No extra rdio queries.
 *
 * Model failures: a check that fails is retried at most once a minute with
 * the same kind and doesn't move the "already checked" mark, so old receptions
 * never look new to an update. The model being unreachable doesn't count
 * against MAX_RECHECKS (an outage can't strand an incident); an unreadable
 * answer does.
 */
import { config } from '../../config.js';
import { log } from '../../lib/log.js';
import { talkgroupCatalog } from '../talkgroupCatalog.js';
import {
  filterLocation,
  isAiConfigured,
  locationText,
  runAiCheck,
  saidControlName,
  type AiLocation,
  type AiReception,
  type AiResult,
  type AiStatus,
  type AiVerdict,
} from './aiCheck.js';
import * as store from './aiStore.js';
import { addJobNote, createJob, hashToken, newToken } from './fleets.js';
import { actionUrl, publish, type Push } from './ntfy.js';
import { markSent } from './store.js';

/** One transcribed reception, as the loop reads it. */
export interface Rx {
  id: number;
  ts: number;
  talkgroup: number;
  rid: number | null;
  transcript: string;
}

/** What planPushes decided for one subscriber on one talkgroup. */
export interface Match {
  userId: string;
  topic: string;
  fleet?: { fleetId: number; presetId: number; name: string };
  talkgroup: number;
  labels: string[];
  hits: Rx[];
  /** Wants quiet follow-ups (default true). */
  updates?: boolean;
}

interface Recipient {
  key: string;
  userId: string;
  topic: string;
  fleet?: Match['fleet'];
  labels: Set<string>;
  state: 'waiting' | 'sent' | 'dropped';
  since: number;
  deliveryId: number | null;
  jobId: number | null;
  reportHash: string | null;
  updates: number;
  wantsUpdates: boolean;
}

export interface Incident {
  dbId: number | null;
  talkgroup: number;
  tgName: string;
  rids: Set<number>;
  hitIds: Set<number>;
  labels: Set<string>;
  status: Map<string, AiStatus>;
  state: 'pending' | 'confirmed' | 'rejected' | 'unverified';
  recipients: Map<string, Recipient>;
  result: AiResult | null;
  location: AiLocation | null;
  controlName: string;
  /** Reception ids the model marked relevant, and every context id sent. */
  keyIds: Set<number>;
  contextIds: number[];
  createdMs: number;
  lastRelatedTs: number;
  lastCheckMs: number;
  lastCheckedMaxId: number;
  checks: number;
  okChecks: number;
  /** New keyword labels since the last check. */
  needsCheck: boolean;
  queued: 'new' | 'recheck' | 'update' | null;
  updatesSent: number;
  /** What the updates so far said (new information only). */
  updateTexts: string[];
  /** The overview the first alert carried. */
  alertOverview: string;
  /** When each keyword match was heard (bounds RID-linked context). */
  hitTimes: number[];
  /** Receptions this incident used, kept past the shared buffer's eviction so
   *  the stored record, pushes and jobs keep the triggering transcript. */
  rxKept: Map<number, Rx>;
  /** The kind of a check that failed, to retry once the gap has passed. */
  retry: 'new' | 'recheck' | 'update' | null;
  closed: boolean;
}

const MAX_RECHECKS = 12;
const RECHECK_GAP_MS = 60_000;
const UPDATE_GAP_MS = 180_000;
const MAX_UPDATES = 3;
const BUFFER_KEEP_SECS = 75 * 60;
const BUFFER_MAX = 30_000;
const QUEUE_BUSY = 3;
/** A match this long after an incident's last match / key reception starts a new incident. */
const LINK_GAP_SECS = 10 * 60;
/** A matched RID's receptions on OTHER talkgroups count as context only this close to a match. */
const RID_CONTEXT_SECS = 5 * 60;
/** Receptions an incident keeps for itself (hits and key receptions always stay). */
const RX_KEPT_MAX = 400;

// ---------------------------------------------------------------------------
// State (one API process runs the loop).
// ---------------------------------------------------------------------------

const buffer = new Map<number, Rx>();
const open: Incident[] = [];
const queue: Incident[] = [];
let draining: Promise<void> | null = null;
/** When the model was last unreachable, and when it last answered. */
let downSince: number | null = null;
let lastOkAt: number | null = null;
let lastError = '';
let startedUp = false;
let lastPrune = 0;
let vocabNow: string[][] = [];
let contextNow = 10;

export function _resetIncidentsForTests(): void {
  buffer.clear();
  open.length = 0;
  queue.length = 0;
  draining = null;
  downSince = null;
  lastOkAt = null;
  lastError = '';
  startedUp = true;
  lastPrune = Date.now();
}

export function _openIncidentsForTests(): Incident[] {
  return open;
}

export function aiStatus(): {
  configured: boolean;
  queue: number;
  open: number;
  down_since: string | null;
  last_ok_at: string | null;
  last_error: string;
  model: string;
} {
  return {
    configured: isAiConfigured(),
    queue: queue.length,
    open: open.length,
    down_since: downSince ? new Date(downSince).toISOString() : null,
    last_ok_at: lastOkAt ? new Date(lastOkAt).toISOString() : null,
    last_error: lastError,
    model: config.ALERTS_AI_MODEL,
  };
}

// ---------------------------------------------------------------------------
// Buffer.
// ---------------------------------------------------------------------------

export function rememberReceptions(rows: Rx[], nowSecs: number): void {
  for (const r of rows) buffer.set(r.id, r);
  const cutoff = nowSecs - BUFFER_KEEP_SECS;
  for (const [id, r] of buffer) if (r.ts < cutoff) buffer.delete(id);
  if (buffer.size > BUFFER_MAX) {
    const ids = [...buffer.keys()].sort((a, b) => a - b);
    for (const id of ids.slice(0, buffer.size - BUFFER_MAX)) buffer.delete(id);
  }
}

function nearAHit(inc: Incident, ts: number): boolean {
  for (const t of inc.hitTimes) if (Math.abs(ts - t) <= RID_CONTEXT_SECS) return true;
  return false;
}

function related(inc: Incident): Rx[] {
  const out: Rx[] = [];
  for (const r of buffer.values()) {
    if (r.talkgroup === inc.talkgroup || inc.hitIds.has(r.id)) out.push(r);
    else if (r.rid != null && inc.rids.has(r.rid) && nearAHit(inc, r.ts)) out.push(r);
  }
  return out.sort((a, b) => a.id - b.id);
}

/** A reception by id: the shared buffer, else the incident's own copy. */
function rxOf(inc: Incident, id: number): Rx | undefined {
  return buffer.get(id) ?? inc.rxKept.get(id);
}

function keep(inc: Incident, r: Rx): void {
  inc.rxKept.set(r.id, r);
  if (inc.rxKept.size <= RX_KEPT_MAX) return;
  for (const id of [...inc.rxKept.keys()].sort((a, b) => a - b)) {
    if (inc.rxKept.size <= RX_KEPT_MAX) break;
    if (!inc.hitIds.has(id) && !inc.keyIds.has(id)) inc.rxKept.delete(id);
  }
}

/**
 * The receptions sent to the model: `n` either side of the first match for a
 * new incident, or the latest 2n for a re-check / update, always with every
 * match in. Junk-free filtering already happened in the matcher for hits;
 * context is sent as heard.
 */
export function pickContext(all: Rx[], hitIds: Set<number>, n: number, latest: boolean): Rx[] {
  if (all.length === 0) return [];
  let picked: Rx[];
  if (latest) {
    picked = all.slice(-2 * n);
  } else {
    const first = all.findIndex((r) => hitIds.has(r.id));
    const at = first < 0 ? all.length - 1 : first;
    picked = all.slice(Math.max(0, at - n), at + n + 1);
  }
  const ids = new Set(picked.map((r) => r.id));
  for (const r of all) if (hitIds.has(r.id) && !ids.has(r.id)) picked.push(r);
  return picked.sort((a, b) => a.id - b.id);
}

// ---------------------------------------------------------------------------
// Matches in.
// ---------------------------------------------------------------------------

function findOpen(talkgroup: number, firstTs: number): Incident | null {
  let best: Incident | null = null;
  for (const inc of open) {
    if (inc.closed || inc.talkgroup !== talkgroup) continue;
    if (firstTs - inc.lastRelatedTs > LINK_GAP_SECS) continue;
    if (!best || inc.lastRelatedTs > best.lastRelatedTs) best = inc;
  }
  return best;
}

function newIncident(talkgroup: number, nowMs: number): Incident {
  return {
    dbId: null,
    talkgroup,
    tgName: `TG ${talkgroup}`,
    rids: new Set(),
    hitIds: new Set(),
    labels: new Set(),
    status: new Map(),
    state: 'pending',
    recipients: new Map(),
    result: null,
    location: null,
    controlName: '',
    keyIds: new Set(),
    contextIds: [],
    createdMs: nowMs,
    lastRelatedTs: nowMs / 1000,
    lastCheckMs: 0,
    lastCheckedMaxId: 0,
    checks: 0,
    okChecks: 0,
    needsCheck: true,
    queued: null,
    updatesSent: 0,
    updateTexts: [],
    alertOverview: '',
    hitTimes: [],
    rxKept: new Map(),
    retry: null,
    closed: false,
  };
}

function enqueue(inc: Incident, kind: 'new' | 'recheck' | 'update'): void {
  if (inc.queued) {
    // A keyword check outranks a plain update.
    if (inc.queued === 'update' && kind !== 'update') inc.queued = kind;
    return;
  }
  inc.queued = kind;
  queue.push(inc);
}

/** Take this tick's matches (already past cooldown and caps). */
export function ingestMatches(matches: Match[], nowMs: number): void {
  for (const m of matches) {
    if (m.hits.length === 0) continue;
    const firstTs = Math.min(...m.hits.map((h) => h.ts));
    let inc = findOpen(m.talkgroup, firstTs);
    if (!inc) {
      inc = newIncident(m.talkgroup, nowMs);
      inc.lastRelatedTs = firstTs;
      open.push(inc);
    }
    for (const h of m.hits) {
      if (!inc.hitIds.has(h.id)) inc.hitTimes.push(h.ts);
      inc.hitIds.add(h.id);
      if (h.rid != null) inc.rids.add(h.rid);
      buffer.set(h.id, h);
      keep(inc, h);
      inc.lastRelatedTs = Math.max(inc.lastRelatedTs, h.ts);
    }
    const key = m.fleet ? `fleet:${m.fleet.presetId}` : m.userId;
    const rec = inc.recipients.get(key) ?? {
      key,
      userId: m.userId,
      topic: m.topic,
      fleet: m.fleet,
      labels: new Set<string>(),
      state: 'waiting' as const,
      since: nowMs,
      deliveryId: null,
      jobId: null,
      reportHash: null,
      updates: 0,
      wantsUpdates: wantsUpdatesFor(m),
    };
    rec.wantsUpdates = wantsUpdatesFor(m);
    for (const l of m.labels) {
      rec.labels.add(l);
      if (!inc.labels.has(l)) {
        inc.labels.add(l);
        inc.needsCheck = true;
      }
    }
    inc.recipients.set(key, rec);
    // A new hit on a rejected incident is worth another look (not more than
    // once a minute, and within the re-check limit).
    if (inc.state === 'rejected' && Date.now() - inc.lastCheckMs >= RECHECK_GAP_MS && inc.checks < MAX_RECHECKS) {
      inc.state = 'pending';
      inc.needsCheck = true;
    }
    if (inc.needsCheck) enqueue(inc, inc.checks === 0 ? 'new' : 'recheck');
    // Joining an incident that is already confirmed for this person's keyword:
    // nothing would re-check it, so send now.
    if (inc.state === 'confirmed' && rec.state === 'waiting' && [...rec.labels].some((l) => inc!.status.get(l) === 'confirmed')) {
      const target = inc;
      void deliverWaiting(target).catch((err) => log.warn({ err: (err as Error).message }, 'alert incidents: late delivery failed'));
    }
  }
}

// ---------------------------------------------------------------------------
// Each tick: close, re-check, update, offline fallback; then run the queue.
// ---------------------------------------------------------------------------

export interface TickOptions {
  vocab: string[][];
  contextEitherSide: number;
}

export async function tickIncidents(nowMs: number, opts: TickOptions): Promise<void> {
  vocabNow = opts.vocab;
  contextNow = Math.min(30, Math.max(5, opts.contextEitherSide));
  if (!startedUp) {
    startedUp = true;
    await store.closeAllOpenIncidents().catch(() => undefined);
  }
  if (nowMs - lastPrune > 3600_000) {
    lastPrune = nowMs;
    await store.pruneOld().catch((err) => log.warn({ err: (err as Error).message }, 'alert incidents: prune failed'));
  }
  const openSecs = config.ALERTS_INCIDENT_OPEN_MIN * 60;
  for (const inc of [...open]) {
    const rel = related(inc);
    const newest = rel.length ? rel[rel.length - 1]! : null;
    if (nowMs / 1000 - inc.lastRelatedTs > openSecs && !inc.queued) {
      await closeOne(inc);
      continue;
    }
    if (inc.retry && nowMs - inc.lastCheckMs >= RECHECK_GAP_MS) {
      enqueue(inc, inc.retry);
      continue;
    }
    const fresh = newest != null && newest.id > inc.lastCheckedMaxId && inc.lastCheckMs > 0;
    if (inc.state === 'pending' && fresh && nowMs - inc.lastCheckMs >= RECHECK_GAP_MS && inc.checks < MAX_RECHECKS) {
      enqueue(inc, 'recheck');
    } else if (
      inc.state === 'confirmed' &&
      fresh &&
      wantsUpdate(inc) &&
      nowMs - inc.lastCheckMs >= UPDATE_GAP_MS &&
      inc.updatesSent < MAX_UPDATES
    ) {
      enqueue(inc, 'update');
    }
  }
  void drain();
}

/**
 * Only fleet jobs get follow-up checks (nox, Dec 18): personal alerts are the
 * first alert only, which saves the model a check per incident. A fleet can
 * still turn them off.
 */
function wantsUpdatesFor(m: Match): boolean {
  return !!m.fleet && m.updates !== false;
}

/** Someone who got this incident still wants follow-ups (switch on, not reported, under the cap). */
function wantsUpdate(inc: Incident): boolean {
  for (const r of inc.recipients.values()) {
    if (r.state !== 'sent' || !r.wantsUpdates || r.updates >= MAX_UPDATES) continue;
    if (r.deliveryId && reportedIds.has(r.deliveryId)) continue;
    return true;
  }
  return false;
}

async function closeOne(inc: Incident): Promise<void> {
  inc.closed = true;
  const i = open.indexOf(inc);
  if (i >= 0) open.splice(i, 1);
  for (const r of inc.recipients.values()) if (r.state === 'waiting') r.state = 'dropped';
  if (inc.dbId) await store.closeIncident(inc.dbId).catch(() => undefined);
}

// ---------------------------------------------------------------------------
// The queue: one check at a time, oldest first.
// ---------------------------------------------------------------------------

/** Runs the queue; a second call while it runs gets the same promise. */
export function drain(): Promise<void> {
  if (draining) return draining;
  draining = (async () => {
    try {
      while (queue.length > 0) {
        const inc = queue.shift()!;
        const kind = inc.queued ?? 'recheck';
        inc.queued = null;
        if (inc.closed) continue;
        // Model known down: don't hammer it; retry at most once a minute.
        if (downSince !== null && Date.now() - inc.lastCheckMs < RECHECK_GAP_MS && inc.lastCheckMs > 0) {
          inc.queued = kind;
          queue.push(inc);
          break;
        }
        await checkOne(inc, kind, queue.length >= QUEUE_BUSY ? Math.min(10, contextNow) : contextNow);
      }
    } catch (err) {
      log.error({ err: (err as Error).message }, 'alert incidents: queue failed');
    }
  })().finally(() => {
    draining = null;
  });
  return draining;
}

async function tgNames(ids: number[]): Promise<Map<number, string>> {
  const out = new Map<number, string>();
  try {
    const cat = await talkgroupCatalog();
    for (const id of ids) {
      const long = cat.labels.get(id);
      const short = cat.shortLabels.get(id);
      out.set(id, long && short && short !== long ? `${long} (${short})` : long || short || `TG ${id}`);
    }
  } catch {
    for (const id of ids) out.set(id, `TG ${id}`);
  }
  return out;
}

async function ensureDbRow(inc: Incident): Promise<void> {
  if (inc.dbId) return;
  inc.tgName = (await tgNames([inc.talkgroup])).get(inc.talkgroup) ?? inc.tgName;
  inc.dbId = await store.insertIncident(inc.talkgroup, inc.tgName, [...inc.labels]).catch((err) => {
    log.warn({ err: (err as Error).message }, 'alert incidents: insert failed');
    return null;
  });
}

let lastContext: Rx[] = [];

async function checkOne(inc: Incident, kind: 'new' | 'recheck' | 'update', n: number): Promise<void> {
  await ensureDbRow(inc);
  const ctx = pickContext(related(inc), inc.hitIds, n, kind !== 'new');
  lastContext = ctx;
  const names = await tgNames([...new Set(ctx.map((r) => r.talkgroup))]);
  const rx: AiReception[] = ctx.map((r, i) => ({
    n: i + 1,
    id: r.id,
    ts: r.ts,
    tgName: names.get(r.talkgroup) ?? `TG ${r.talkgroup}`,
    rid: r.rid,
    text: r.transcript,
    matched: inc.hitIds.has(r.id),
  }));
  const keywords = [...inc.labels];
  inc.needsCheck = false;
  inc.retry = null;
  inc.lastCheckMs = Date.now();
  const checkedBefore = inc.lastCheckedMaxId;
  const firstNew = rx.find((r) => r.id > checkedBefore)?.n;
  const firstKey = [...inc.hitIds].sort((a, b) => a - b).map((id) => rxOf(inc, id)).find((r): r is Rx => !!r);
  const out = await runAiCheck({
    keywords,
    receptions: rx,
    vocab: vocabNow,
    // Everything already sent: the alert's overview plus earlier updates.
    previousOverview: kind === 'update' ? [inc.alertOverview || inc.result?.overview || '', ...inc.updateTexts].filter(Boolean).join(' ') : undefined,
    incidentAddress: kind === 'update' && inc.location ? locationText(inc.location) : undefined,
    firstReport: kind === 'update' ? firstKey?.transcript : undefined,
    newFrom: kind === 'update' ? firstNew : undefined,
  });
  await store
    .recordCheck({
      incidentId: inc.dbId,
      kind,
      ok: out.ok,
      verdicts: out.result?.verdicts ?? [],
      error: out.error,
      receptions: rx.length,
      latencyMs: out.latencyMs,
      model: config.ALERTS_AI_MODEL,
    })
    .catch(() => undefined);
  if (!out.ok || !out.result) {
    lastError = out.error;
    if (out.unreachable) downSince = downSince ?? Date.now();
    log.warn({ incident: inc.dbId, kind, error: out.error, ms: out.latencyMs }, 'alert AI check failed');
    // Retried on a later tick (at most once a minute) with the same kind.
    // Nothing is sent unchecked. lastCheckedMaxId doesn't move, so the retry
    // still sees these receptions as new. The model being unreachable doesn't
    // count as a check, so an outage can't use up the incident's checks; any
    // other failure (an answer it can't read) does, so one bad incident stops
    // after MAX_RECHECKS.
    if (!out.unreachable) inc.checks += 1;
    if (inc.checks < MAX_RECHECKS) inc.retry = kind;
    return;
  }
  inc.checks += 1;
  inc.lastCheckedMaxId = ctx.reduce((m, r) => Math.max(m, r.id), inc.lastCheckedMaxId);
  for (const r of ctx) keep(inc, r);
  downSince = null;
  lastOkAt = Date.now();
  lastError = '';
  inc.okChecks += 1;
  log.info(
    { incident: inc.dbId, kind, ms: out.latencyMs, receptions: rx.length, verdicts: out.result.verdicts.map((v) => `${v.keyword}:${v.status}`) },
    'alert AI check',
  );
  await apply(inc, kind, out.result, rx, checkedBefore);
}

async function apply(
  inc: Incident,
  kind: 'new' | 'recheck' | 'update',
  res: AiResult,
  rx: AiReception[],
  checkedBefore = 0,
): Promise<void> {
  if (kind === 'update') return applyUpdate(inc, res, rx, checkedBefore);
  const byN = new Map(rx.map((r) => [r.n, r]));
  const relevant = res.relevant.map((n) => byN.get(n)).filter((r): r is AiReception => !!r);
  const keyRx = relevant.length ? relevant : rx.filter((r) => r.matched);
  const allTexts = rx.map((r) => r.text);
  const control = saidControlName(res.control_name, allTexts);
  if (control) inc.controlName = control;
  const loc = filterLocation(res.location, keyRx.map((r) => r.text), allTexts, inc.controlName);
  // Keep a good address once we have one; a later check may not repeat it.
  if (locationText(loc) || !inc.location) inc.location = loc;
  for (const r of keyRx) {
    inc.keyIds.add(r.id);
    // The model says this reception is about the incident: it is still going.
    if (r.ts > inc.lastRelatedTs && r.ts <= Date.now() / 1000 + 60) inc.lastRelatedTs = r.ts;
  }
  for (const r of rx) if (!inc.contextIds.includes(r.id)) inc.contextIds.push(r.id);

  const previous = inc.result;
  const verdicts: AiVerdict[] = res.verdicts;
  for (const v of verdicts) inc.status.set(v.keyword, v.status);
  inc.result = {
    ...res,
    overview: res.overview || previous?.overview || '',
    incident_type: res.incident_type || previous?.incident_type || '',
    headline: res.headline || previous?.headline || '',
  };

  const confirmed = new Set([...inc.status].filter(([, s]) => s === 'confirmed').map(([k]) => k));
  if (confirmed.size > 0) inc.state = 'confirmed';
  else if ([...inc.status.values()].length > 0 && [...inc.status.values()].every((s) => s === 'not_incident')) {
    if (inc.state === 'pending') inc.state = 'rejected';
  }

  // Merge by "<name> Control": the same incident heard on another talkgroup.
  const twin = inc.controlName ? open.find((o) => o !== inc && !o.closed && o.controlName === inc.controlName) : undefined;
  if (twin) {
    for (const id of inc.rids) twin.rids.add(id);
    for (const id of inc.hitIds) {
      twin.hitIds.add(id);
      const r = rxOf(inc, id);
      if (r) {
        twin.hitTimes.push(r.ts);
        keep(twin, r);
      }
    }
  }

  await persist(inc);
  await deliverWaiting(inc);
}

/**
 * Alerts for waiting recipients whose keyword is confirmed. Whoever already
 * got the "<name> Control" twin isn't alerted about it a second time.
 */
async function deliverWaiting(inc: Incident): Promise<void> {
  if (inc.closed) return;
  const twin = inc.controlName ? open.find((o) => o !== inc && !o.closed && o.controlName === inc.controlName) : undefined;
  for (const r of inc.recipients.values()) {
    if (r.state !== 'waiting') continue;
    if (twin?.recipients.get(r.key)?.state === 'sent') {
      r.state = 'dropped';
      continue;
    }
    if ([...r.labels].some((l) => inc.status.get(l) === 'confirmed')) await deliver(inc, r);
  }
}

/**
 * An update check (fleet jobs only). It never changes what the incident is,
 * where it is or which receptions belong to it: a busy channel carries other
 * jobs, and those leaked into jobs (nox, Dec 18). It only adds an update when
 * the model gives new information AND cites new receptions for it; an update
 * that restates what was sent is dropped.
 */
async function applyUpdate(inc: Incident, res: AiResult, rx: AiReception[], checkedBefore: number): Promise<void> {
  const byN = new Map(rx.map((r) => [r.n, r]));
  const from = res.update_from.map((n) => byN.get(n)).filter((r): r is AiReception => !!r);
  const fresh = from.filter((r) => r.id > checkedBefore);
  const sentSoFar = [inc.alertOverview || inc.result?.overview || '', ...inc.updateTexts].join(' ');
  const ok =
    res.update_worthy &&
    !!res.update_text &&
    fresh.length > 0 &&
    fresh.length === from.length &&
    !restates(res.update_text, sentSoFar);
  if (!ok) return;
  for (const r of fresh) {
    inc.keyIds.add(r.id);
    if (r.ts > inc.lastRelatedTs && r.ts <= Date.now() / 1000 + 60) inc.lastRelatedTs = r.ts;
  }
  inc.updatesSent += 1;
  inc.updateTexts.push(res.update_text);
  await persist(inc);
  for (const r of inc.recipients.values()) if (r.state === 'sent') await sendUpdate(inc, r);
}

function storedReceptions(inc: Incident): store.StoredReception[] {
  const ids = [...new Set([...inc.contextIds, ...inc.hitIds])].sort((a, b) => a - b);
  const out: store.StoredReception[] = [];
  for (const id of ids) {
    const r = rxOf(inc, id);
    if (!r) continue;
    out.push({
      id,
      ts: r.ts,
      tg: r.talkgroup,
      tg_name: '',
      rid: r.rid,
      text: r.transcript.slice(0, 1000),
      key: inc.keyIds.has(id),
      matched: inc.hitIds.has(id),
    });
  }
  return out.slice(-120);
}

async function persist(inc: Incident): Promise<void> {
  if (!inc.dbId) return;
  const rx = storedReceptions(inc);
  const names = await tgNames([...new Set(rx.map((r) => r.tg))]);
  for (const r of rx) r.tg_name = names.get(r.tg) ?? '';
  await store
    .updateIncident(inc.dbId, {
      status: inc.state,
      rids: [...inc.rids],
      incident_type: inc.result?.incident_type ?? '',
      headline: inc.result?.headline ?? '',
      overview: inc.result?.overview ?? '',
      control_name: inc.controlName,
      location: inc.location ?? {},
      labels: [...inc.labels],
      receptions: rx,
      lastAtSecs: inc.lastRelatedTs,
    })
    .catch((err) => log.warn({ err: (err as Error).message }, 'alert incidents: update failed'));
}

// ---------------------------------------------------------------------------
// Sending.
// ---------------------------------------------------------------------------

function siteBase(): string {
  return (process.env['DASHBOARD_FRONTEND_URL'] || 'https://ausaware.forcequit.xyz').replace(/\/+$/, '');
}
function apiBase(): string {
  return (config.PUBLIC_BASE_URL || 'https://api.forcequit.xyz').replace(/\/+$/, '');
}

export function mdEscape(s: string): string {
  return s.replace(/[\\`*_[\]()<>#|~]/g, (ch) => `\\${ch}`);
}

function hhmmss(ts: number): string {
  try {
    return new Intl.DateTimeFormat('en-AU', {
      timeZone: config.SUMMARY_TZ,
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      hour12: false,
    }).format(new Date(ts * 1000));
  } catch {
    return new Date(ts * 1000).toISOString().slice(11, 19);
  }
}

const TYPE_LABEL: Record<string, string> = {
  MVA: 'MVA',
  rescue: 'Rescue',
  'structure fire': 'Structure fire',
  'bush/grass fire': 'Bush/grass fire',
  'vehicle fire': 'Vehicle fire',
  alarm: 'Alarm',
  medical: 'Medical',
  hazmat: 'Hazmat',
  police: 'Police',
  other: 'Incident',
};
export function typeLabel(t: string): string {
  return TYPE_LABEL[t] ?? 'Incident';
}

/** Bold the matched keywords inside an (already escaped) transcript. */
export function boldTerms(escaped: string, terms: string[]): string {
  let out = escaped;
  for (const t of [...terms].sort((a, b) => b.length - a.length)) {
    const clean = t.trim();
    if (clean.length < 2) continue;
    const re = new RegExp(`(^|[^A-Za-z0-9*])(${clean.replace(/[.*+?^${}()|[\]\\]/g, '\\$&').replace(/\s+/g, '\\s+')})(?=[^A-Za-z0-9]|$)`, 'i');
    if (re.test(out)) return out.replace(re, (_m, pre: string, word: string) => `${pre}**${word}**`);
  }
  return out;
}

function mapsUrl(loc: AiLocation | null): string | null {
  const text = loc ? locationText(loc) : '';
  return text ? `https://www.google.com/maps/search/?api=1&query=${encodeURIComponent(text)}` : null;
}

export interface PushParts {
  title: string;
  body: string;
}

/**
 * Option B, as approved: title = type + place; then incident type, detected
 * possible address, overview, one key reception with the keyword in bold, and
 * a pointer to the rest on AusAware. No score: the model's yes is the reason
 * it was sent.
 */
export function alertPush(inc: Incident, labels: string[]): PushParts {
  const res = inc.result;
  const loc = inc.location ? locationText(inc.location) : '';
  const place = loc || inc.tgName;
  const keyList = [...inc.keyIds].map((id) => rxOf(inc, id)).filter((r): r is Rx => !!r);
  const hits = [...inc.hitIds].map((id) => rxOf(inc, id)).filter((r): r is Rx => !!r).sort((a, b) => a.id - b.id);
  const key = hits.find((h) => inc.keyIds.has(h.id)) ?? hits[hits.length - 1] ?? keyList[0];
  const type = typeLabel(res?.incident_type ?? '');
  let body = `**Incident type:** ${mdEscape(type)}\n`;
  if (loc) body += `**Detected possible address:** ${mdEscape(loc)}\n`;
  if (res?.overview) body += `**Overview:** ${mdEscape(res.overview)}\n`;
  if (key) {
    body += `\n**Key reception · ${hhmmss(key.ts)} · ${mdEscape(inc.tgName)}:**\n"${boldTerms(mdEscape(key.transcript.trim().slice(0, 600)), labels)}"\n`;
  }
  const moreKey = Math.max(0, keyList.length - (key && inc.keyIds.has(key.id) ? 1 : 0));
  const ctx = Math.max(0, inc.contextIds.length - keyList.length);
  if (moreKey + ctx > 0) {
    const parts = [];
    if (moreKey) parts.push(`${moreKey} more key reception${moreKey === 1 ? '' : 's'}`);
    if (ctx) parts.push(`${ctx} context reception${ctx === 1 ? '' : 's'}`);
    body += `\n+${parts.join(' and ')} on AusAware\n`;
  }
  body += `\n_Keyword: ${mdEscape(labels.join(', '))} · Talkgroup: ${mdEscape(inc.tgName)} (TG ${inc.talkgroup})_`;
  return { title: `${type} · ${place}`, body: body.slice(0, 3800) };
}

const STOP = new Set('the a an and or of on in at to is are was were has have with for from near by be been it its this that one'.split(' '));
const words = (s: string) => s.toLowerCase().replace(/[^a-z0-9 ]+/g, ' ').split(/\s+/).filter((w) => w.length > 2 && !STOP.has(w));

/** True when most of `text`'s words were already said in `before`. */
export function restates(text: string, before: string): boolean {
  const w = words(text);
  if (w.length === 0) return true;
  const seen = new Set(words(before));
  return w.filter((x) => seen.has(x)).length / w.length >= 0.75;
}

export function updatePush(inc: Incident): PushParts {
  const loc = inc.location ? locationText(inc.location) : '';
  const type = typeLabel(inc.result?.incident_type ?? '');
  const latest = [...inc.keyIds].map((id) => rxOf(inc, id)).filter((r): r is Rx => !!r).sort((a, b) => b.id - a.id)[0];
  let body = `${mdEscape(inc.updateTexts[inc.updateTexts.length - 1] ?? '')}\n`;
  if (latest) body += `\n**${hhmmss(latest.ts)}:** "${mdEscape(latest.transcript.trim().slice(0, 500))}"\n`;
  return { title: `Update: ${type} · ${loc || inc.tgName}`, body: body.slice(0, 3800) };
}

async function deliver(inc: Incident, r: Recipient): Promise<void> {
  // Only ever called once the model has confirmed: nothing goes out unchecked.
  const kind = 'alert' as const;
  if (!inc.alertOverview) inc.alertOverview = inc.result?.overview ?? '';
  r.state = 'sent';
  await ensureDbRow(inc);
  const labels = [...r.labels];
  const confirmedLabels = labels.filter((l) => inc.status.get(l) === 'confirmed');
  const shown = confirmedLabels.length ? confirmedLabels : labels;
  if (r.fleet) {
    const keyRx = [...new Set([...inc.keyIds, ...inc.hitIds])]
      .map((id) => rxOf(inc, id))
      .filter((x): x is Rx => !!x)
      .sort((a, b) => a.id - b.id)
      .slice(-12);
    const loc = inc.location ? locationText(inc.location) : '';
    const jobId = await createJob({
      fleetId: r.fleet.fleetId,
      presetId: r.fleet.presetId,
      presetName: r.fleet.name,
      talkgroup: inc.talkgroup,
      talkgroupName: inc.tgName,
      labels: shown,
      receptions: keyRx.map((h) => ({ id: h.id, ts: h.ts, text: h.transcript.trim() })),
      location: loc ? { lat: null, lng: null, address: loc } : null,
      ai: inc.result
        ? { type: typeLabel(inc.result.incident_type), overview: inc.result.overview, incidentId: inc.dbId }
        : { type: '', overview: '', incidentId: inc.dbId },
    }).catch((err) => {
      log.error({ err: (err as Error).message, fleet: r.fleet }, 'fleet job create failed');
      return 0;
    });
    r.jobId = jobId || null;
    if (inc.dbId) {
      r.deliveryId = await store
        .insertDelivery({ incidentId: inc.dbId, fleetId: r.fleet.fleetId, presetId: r.fleet.presetId, jobId: r.jobId, labels: shown, kind, reportHash: null })
        .catch(() => null);
    }
    log.info({ incident: inc.dbId, fleet: r.fleet, jobId, kind }, 'AI alert: fleet job');
    return;
  }
  const token = newToken();
  r.reportHash = hashToken(token);
  if (inc.dbId) {
    r.deliveryId = await store
      .insertDelivery({ incidentId: inc.dbId, userId: r.userId, labels: shown, kind, reportHash: r.reportHash })
      .catch((err) => {
        log.warn({ err: (err as Error).message }, 'alert delivery insert failed');
        return null;
      });
  }
  const parts = alertPush(inc, shown);
  const actions: string[] = [];
  if (inc.dbId) actions.push(`view, View incident, ${actionUrl(`${siteBase()}/alerts?alert=${inc.dbId}`)}`);
  if (r.deliveryId) {
    actions.push(`http, Report false detection, ${actionUrl(`${apiBase()}/api/alerts/report?t=${encodeURIComponent(token)}`)}, method=POST, clear=true`);
  }
  const maps = mapsUrl(inc.location);
  if (maps && actions.length < 3) actions.push(`view, Map, ${actionUrl(maps)}`);
  const push: Push = { title: parts.title, body: parts.body, priority: 'high', tags: ['rotating_light'], click: null };
  const ok = await publish(r.topic, push, actions.length ? actions.join('; ') : undefined);
  if (ok) await markSent(r.userId).catch(() => undefined);
  log.info({ incident: inc.dbId, userId: r.userId, labels: shown, kind, ok }, 'AI alert');
}

async function sendUpdate(inc: Incident, r: Recipient): Promise<void> {
  if (r.updates >= MAX_UPDATES || !r.wantsUpdates) return;
  // Reported as a false detection: no more about this one.
  if (r.deliveryId && (await isReported(r.deliveryId))) return;
  r.updates += 1;
  if (r.deliveryId) await store.bumpDeliveryUpdates(r.deliveryId).catch(() => undefined);
  if (r.fleet) {
    if (r.jobId) {
      await addJobNote(r.jobId, r.fleet.fleetId, null, `Update: ${inc.updateTexts[inc.updateTexts.length - 1] ?? ''}`).catch(() => undefined);
    }
    return;
  }
  const parts = updatePush(inc);
  const actions = inc.dbId ? `view, View incident, ${actionUrl(`${siteBase()}/alerts?alert=${inc.dbId}`)}` : undefined;
  await publish(r.topic, { title: parts.title, body: parts.body, priority: 'low', tags: ['memo'], click: null }, actions);
}

const reportedIds = new Set<number>();
/** Set by the report endpoint so the loop needn't ask the database. */
export function noteReported(deliveryId: number): void {
  reportedIds.add(deliveryId);
  if (reportedIds.size > 5000) reportedIds.clear();
}
async function isReported(deliveryId: number): Promise<boolean> {
  return reportedIds.has(deliveryId);
}

export function _lastContextForTests(): Rx[] {
  return lastContext;
}
