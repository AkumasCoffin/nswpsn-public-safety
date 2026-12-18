/**
 * Per-user transcript alerts: rdio transcripts → keyword match → ntfy push.
 *
 * Every ALERTS_POLL_SECS the loop reads the transcribed receptions of the last
 * ALERTS_WINDOW_MIN minutes from the rdio database (read-only, one bounded
 * query, the same shape the burst notifier it replaced ran), and matches each
 * one against every subscriber's rules in memory. Nothing is searched in SQL:
 * a text search over the rdio database is what took transcript search down.
 *
 * A subscriber gets a push when, on one of their talkgroups (or any, if they
 * picked none), a reception matches one of their keywords or presets:
 *   - mode 'any'       : straight away.
 *   - mode 'spike'     : only while that talkgroup is busier than usual (see
 *                        isSpiking): at least the floor of receptions in the
 *                        last ALERTS_SPIKE_WINDOW_MIN minutes and at least
 *                        ALERTS_SPIKE_RATIO times its normal rate, learnt in
 *                        memory over ALERTS_SPIKE_BASELINE_MIN minutes.
 *
 * Hits on one talkgroup are batched into one push. After a push, each keyword
 * that matched waits ALERTS_COOLDOWN_MIN on that talkgroup before it can push
 * that user again; its hits in the meantime are held and arrive together. A
 * different keyword on the same talkgroup is not held. A user gets at most
 * ALERTS_MAX_PER_MIN pushes a minute; extra hits wait for the next tick. The
 * goal is a push within a minute of the transcript landing.
 *
 * Fleet presets (fleets.ts) ride the same loop as pseudo-subscribers keyed
 * `fleet:<presetId>`, so they share the baselines, cooldown and caps; a match
 * becomes a fleet job (routed to the coordinator or the drivers) instead of a
 * push. The loop also times out open fleet jobs every tick, and runs the
 * fleet pager presets (pagerJobs.ts) off the in-memory pager feed.
 *
 * Start-up: receptions already in the window when the process starts are
 * never pushed, and neither are receptions from before a subscriber first
 * appears, so a restart or a new signup doesn't replay the last ten minutes.
 */
import type { Pool } from 'pg';
import { config } from '../../config.js';
import { log } from '../../lib/log.js';
import { hasRole } from '../auth/roles.js';
import { getRdioPool, isRdioConfigured, RDIO_CALLS_FROM, RDIO_TRANSCRIPT } from '../rdio.js';
import { talkgroupCatalog } from '../talkgroupCatalog.js';
import {
  compileSettings,
  keywordRule,
  PreparedTranscript,
  presetRule,
  Vocab,
  type MatcherSettings,
  type Rule,
} from './matcher.js';
import { createJob, sweepExpiredJobs } from './fleets.js';
import { isAiConfigured } from './aiCheck.js';
import { ingestMatches, rememberReceptions, tickIncidents, type Match } from './incidents.js';
import { runPagerJobsOnce } from './pagerJobs.js';
import { isNtfyConfigured, publish, type Push } from './ntfy.js';
import { loadAlertConfig, markSent, type AlertConfig } from './store.js';

export const ALERT_ROLES = ['owner', 'alerts:ntfy'] as const;
/** ntfy's default message limit is 4096 bytes; leave room for the header. */
const MAX_BODY_CHARS = 3800;

export interface Reception {
  id: number;
  system: number;
  talkgroup: number;
  /** Epoch seconds (UTC). */
  ts: number;
  transcript: string;
  /** Radio id (RID) that transmitted, when the system reports one. */
  rid?: number | null;
}

export interface CompiledSubscriber {
  userId: string;
  topic: string;
  mode: 'any' | 'spike';
  /** null = every talkgroup. */
  talkgroups: Set<number> | null;
  rules: Rule[];
  /** Changes whenever what they alert on changes. */
  sig: string;
  /** Set for a fleet preset (userId is then `fleet:<presetId>`). */
  fleet?: { fleetId: number; presetId: number; name: string };
  /** Wants quiet follow-ups on AI-checked incidents (default true). */
  updates?: boolean;
}

export interface CompiledIndex {
  settings: MatcherSettings;
  subscribers: CompiledSubscriber[];
}

/** Compile the stored config into matchable rules. Disabled subscribers and
 *  subscribers with nothing to match are left out. */
export function compileIndex(cfg: AlertConfig): CompiledIndex {
  const vocab = new Vocab(cfg.vocab);
  const settings = compileSettings(cfg.settings ?? undefined);
  const presetRules = new Map<string, Rule>();
  for (const p of cfg.presets) {
    if (!p.enabled) continue;
    const r = presetRule(p.label, p.phrases, vocab);
    if (r) presetRules.set(p.key, r);
  }
  const rulesFor = (presets: string[], keywords: Array<{ keyword: string; exact: boolean }>): Rule[] => {
    const rules: Rule[] = [];
    for (const key of presets) {
      const r = presetRules.get(key);
      if (r) rules.push(r);
    }
    for (const k of keywords) {
      const r = keywordRule(k.keyword, k.exact, vocab);
      if (r) rules.push(r);
    }
    return rules;
  };
  const subscribers: CompiledSubscriber[] = [];
  for (const s of cfg.subscribers) {
    if (!s.enabled) continue;
    const rules = rulesFor(s.presets, s.keywords);
    if (rules.length === 0) continue;
    subscribers.push({
      userId: s.user_id,
      topic: s.topic,
      mode: s.mode,
      talkgroups: s.talkgroups.length > 0 ? new Set(s.talkgroups) : null,
      rules,
      sig: JSON.stringify([s.mode, s.presets, s.talkgroups, s.keywords]),
      updates: s.updates !== false,
    });
  }
  for (const f of cfg.fleetPresets ?? []) {
    // Nobody on duty to take a job: don't match it at all (see FleetPresetMatchRow.active).
    if (f.active === false) continue;
    const rules = rulesFor(f.presets, f.keywords ?? []);
    if (rules.length === 0) continue;
    subscribers.push({
      userId: `fleet:${f.id}`,
      topic: '',
      mode: f.mode,
      talkgroups: f.talkgroups.length > 0 ? new Set(f.talkgroups) : null,
      rules,
      sig: JSON.stringify([f.mode, f.presets, f.talkgroups, f.keywords]),
      fleet: { fleetId: f.fleet_id, presetId: f.id, name: f.name },
      updates: f.updates !== false,
    });
  }
  return { settings, subscribers };
}

// ---------------------------------------------------------------------------
// Loop state. One process runs the loop (single API host).
// ---------------------------------------------------------------------------

let timer: NodeJS.Timeout | null = null;
let sweepTimer: NodeJS.Timeout | null = null;
let running = false;
/** Highest reception id seen on the first tick; nothing at or below it is pushed. */
let globalBaseline: number | null = null;
/** Per subscriber: the highest id seen when they first appeared, or last
 *  changed what they alert on (so a new keyword doesn't replay the window). */
const userBaseline = new Map<string, number>();
const userSig = new Map<string, string>();
/** `${userId}|${receptionId}` already pushed. Pruned with the window. */
const alerted = new Map<string, number>();
/** `${userId}|${talkgroup}|${label}` → epoch ms of the last push for that keyword. */
const lastPush = new Map<string, number>();
/** userId → epoch ms of pushes in the last minute. */
const recentPushes = new Map<string, number[]>();
/** Prepared transcripts by reception id, so each is normalised once. */
const prepared = new Map<number, { prep: PreparedTranscript; settings: MatcherSettings }>();
/** Every transcribed reception seen, for the spike baseline: id → [talkgroup, ts secs]. */
const seenRx = new Map<number, [number, number]>();
/** Epoch secs from which seenRx is complete (first tick minus the read window). */
let observedSince: number | null = null;
let indexFor: { cfg: AlertConfig; index: CompiledIndex } | null = null;

export function _resetTranscriptAlertsForTests(): void {
  globalBaseline = null;
  userBaseline.clear();
  userSig.clear();
  alerted.clear();
  lastPush.clear();
  recentPushes.clear();
  prepared.clear();
  seenRx.clear();
  observedSince = null;
  indexFor = null;
  running = false;
}

export async function fetchRecentReceptions(rdio: Pool, windowMin: number): Promise<Reception[]> {
  const res = await rdio.query<{
    id: number;
    system: number;
    talkgroup: number;
    ts: number;
    transcript: string;
    rid: string | null;
  }>(
    `SELECT "rdioScannerCalls"."id"::int AS id,
            "system"::int AS system,
            "talkgroup"::int AS talkgroup,
            EXTRACT(EPOCH FROM "dateTime")::float8 AS ts,
            ${RDIO_TRANSCRIPT} AS transcript,
            "rdioScannerCalls"."source"::text AS rid
       FROM ${RDIO_CALLS_FROM}
      WHERE "dateTime" > (now() AT TIME ZONE 'UTC') - ($1 || ' minutes')::interval
        AND ${RDIO_TRANSCRIPT} IS NOT NULL
        AND ${RDIO_TRANSCRIPT} <> ''
        AND "talkgroup" IS NOT NULL
      ORDER BY "rdioScannerCalls"."id"
      LIMIT 5000`,
    [String(windowMin)],
  );
  return res.rows.map((r) => ({
    id: Number(r.id),
    system: Number(r.system),
    talkgroup: Number(r.talkgroup),
    ts: Number(r.ts),
    transcript: r.transcript ?? '',
    rid: r.rid && /^\d{1,10}$/.test(r.rid) && Number(r.rid) > 0 ? Number(r.rid) : null,
  }));
}

function prep(r: Reception, settings: MatcherSettings): PreparedTranscript {
  const hit = prepared.get(r.id);
  if (hit && hit.settings === settings) return hit.prep;
  const p = new PreparedTranscript(r.transcript, settings);
  prepared.set(r.id, { prep: p, settings });
  return p;
}

function fmtTime(epochSecs: number): string {
  const d = new Date(epochSecs * 1000);
  try {
    return new Intl.DateTimeFormat('en-AU', {
      timeZone: config.SUMMARY_TZ,
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      hour12: false,
    }).format(d);
  } catch {
    return d.toISOString().slice(11, 19);
  }
}

/** Transcripts are untrusted text inside a markdown body: neutralise the
 *  characters that would make links, emphasis or code out of them. */
export function mdEscape(s: string): string {
  return s.replace(/[\\`*_[\]()<>#|~]/g, (ch) => `\\${ch}`);
}

function receptionUrl(id: number): string | null {
  return config.RDIO_CALL_URL_BASE ? `${config.RDIO_CALL_URL_BASE}${id}` : null;
}

export function buildPush(
  tgName: string,
  talkgroup: number,
  labels: string[],
  hits: Reception[],
): Push {
  const latest = hits[hits.length - 1]!;
  const title = `${labels.join(', ')} - ${tgName}`;
  const header =
    `**Matched:** ${mdEscape(labels.join(', '))}\n` +
    `**Talkgroup:** ${mdEscape(tgName)} (TG ${talkgroup})\n`;
  let lines = '';
  let shown = 0;
  // Newest first: the newest reception is the one a reader acts on.
  for (const h of [...hits].reverse()) {
    const url = receptionUrl(h.id);
    const entry = `\n**[${fmtTime(h.ts)}]** ${mdEscape(h.transcript.trim())}${url ? `\n[Open reception](${url})` : ''}\n`;
    if (header.length + lines.length + entry.length > MAX_BODY_CHARS) break;
    lines += entry;
    shown += 1;
  }
  const omitted = hits.length - shown;
  const tail = omitted > 0 ? `\n+${omitted} more reception${omitted === 1 ? '' : 's'}` : '';
  return {
    title,
    body: header + lines + tail,
    priority: 'high',
    tags: ['rotating_light'],
    click: receptionUrl(latest.id),
  };
}

async function talkgroupName(talkgroup: number): Promise<string> {
  try {
    const cat = await talkgroupCatalog();
    const short = cat.shortLabels.get(talkgroup);
    const long = cat.labels.get(talkgroup);
    if (long && short && short !== long) return `${long} (${short})`;
    return long || short || `TG ${talkgroup}`;
  } catch {
    return `TG ${talkgroup}`;
  }
}

function underRateCap(userId: string, now: number): boolean {
  const list = (recentPushes.get(userId) ?? []).filter((t) => now - t < 60_000);
  recentPushes.set(userId, list);
  return list.length < config.ALERTS_MAX_PER_MIN;
}

function prune(now: number, oldestKeptId: number): void {
  for (const id of prepared.keys()) if (id < oldestKeptId) prepared.delete(id);
  const cutoff = now - (config.ALERTS_WINDOW_MIN + 5) * 60_000;
  for (const [k, at] of alerted) if (at < cutoff) alerted.delete(k);
  for (const [k, at] of lastPush) if (at < cutoff) lastPush.delete(k);
}

export interface SpikeParams {
  windowMin: number;
  min: number;
  ratio: number;
  baselineMin: number;
  warmupMin: number;
}

/** Minutes a keyword waits on a talkgroup after it pushed: staff override, else env. */
export function cooldownMin(cfg: AlertConfig | null): number {
  return cfg?.settings?.cooldown_min ?? config.ALERTS_COOLDOWN_MIN;
}

export function spikeParams(cfg: AlertConfig | null): SpikeParams {
  return {
    windowMin: config.ALERTS_SPIKE_WINDOW_MIN,
    min: cfg?.settings?.spike_min ?? config.ALERTS_SPIKE_MIN,
    ratio: cfg?.settings?.spike_ratio ?? config.ALERTS_SPIKE_RATIO,
    baselineMin: config.ALERTS_SPIKE_BASELINE_MIN,
    warmupMin: config.ALERTS_SPIKE_WARMUP_MIN,
  };
}

/** Remember receptions for the spike baseline and forget ones too old to matter. */
export function recordReceptions(receptions: Reception[], nowSecs: number, p: SpikeParams): void {
  for (const r of receptions) seenRx.set(r.id, [r.talkgroup, r.ts]);
  const cutoff = nowSecs - (p.baselineMin + p.windowMin + 5) * 60;
  for (const [id, [, ts]] of seenRx) if (ts < cutoff) seenRx.delete(id);
}

/**
 * Talkgroups that are spiking now. A talkgroup spikes when its receptions in
 * the last windowMin minutes reach the floor AND are at least `ratio` times
 * what that window usually holds, judged from the baselineMin minutes before
 * it. A talkgroup that is normally silent only needs the floor. Until
 * warmupMin minutes of history have been seen (after a restart) there is no
 * fair baseline, so only the floor applies.
 */
export function spikingTalkgroups(nowSecs: number, p: SpikeParams): Set<number> {
  const recentFrom = nowSecs - p.windowMin * 60;
  const baseFrom = Math.max(recentFrom - p.baselineMin * 60, observedSince ?? recentFrom);
  const baseSpanMin = (recentFrom - baseFrom) / 60;
  const warm = baseSpanMin >= p.warmupMin;
  const recent = new Map<number, number>();
  const base = new Map<number, number>();
  for (const [tg, ts] of seenRx.values()) {
    if (ts >= recentFrom) recent.set(tg, (recent.get(tg) ?? 0) + 1);
    else if (ts >= baseFrom) base.set(tg, (base.get(tg) ?? 0) + 1);
  }
  const out = new Set<number>();
  for (const [tg, n] of recent) {
    if (n < p.min) continue;
    if (warm) {
      const usual = ((base.get(tg) ?? 0) * p.windowMin) / baseSpanMin;
      if (n < p.ratio * usual) continue;
    }
    out.add(tg);
  }
  return out;
}

export function _setObservedSinceForTests(secs: number | null): void {
  observedSince = secs;
}

export interface PlannedPush {
  userId: string;
  topic: string;
  fleet?: CompiledSubscriber['fleet'];
  talkgroup: number;
  labels: string[];
  hits: Reception[];
}

/**
 * Decide what to push this tick. Pure apart from the loop state it reads
 * (baselines, cooldowns, already-alerted set); it changes none of it.
 */
export function planPushes(
  index: CompiledIndex,
  receptions: Reception[],
  allowed: ReadonlySet<string>,
  nowMs: number,
  spiking: ReadonlySet<number> = new Set(),
  cooldownMs: number = config.ALERTS_COOLDOWN_MIN * 60_000,
): PlannedPush[] {
  const out: PlannedPush[] = [];
  for (const sub of index.subscribers) {
    if (!allowed.has(sub.userId)) continue;
    const base = Math.max(globalBaseline ?? 0, userBaseline.get(sub.userId) ?? 0);
    const groups = new Map<number, Array<{ r: Reception; labels: string[] }>>();
    for (const r of receptions) {
      if (r.id <= base) continue;
      if (sub.talkgroups && !sub.talkgroups.has(r.talkgroup)) continue;
      if (alerted.has(`${sub.userId}|${r.id}`)) continue;
      const labels = prep(r, index.settings).matchRules(sub.rules);
      if (labels.length === 0) continue;
      const g = groups.get(r.talkgroup) ?? [];
      g.push({ r, labels });
      groups.set(r.talkgroup, g);
    }
    for (const [tg, g] of groups) {
      if (sub.mode === 'spike' && !spiking.has(tg)) continue;
      // Cooldown is per talkgroup AND per keyword: a keyword that pushed on
      // this talkgroup recently waits; a different keyword on it does not.
      const fresh = new Set<string>();
      for (const h of g) {
        for (const l of h.labels) {
          const last = lastPush.get(`${sub.userId}|${tg}|${l}`);
          if (last === undefined || nowMs - last >= cooldownMs) fresh.add(l);
        }
      }
      // Receptions that only matched cooling keywords are the same job still
      // being talked about: absorb them, so they don't come out as a fresh
      // alert the moment the cooldown ends.
      for (const h of g) {
        if (!h.labels.some((l) => fresh.has(l))) alerted.set(`${sub.userId}|${h.r.id}`, nowMs);
      }
      if (fresh.size === 0) continue;
      const hits = g.filter((h) => h.labels.some((l) => fresh.has(l))).map((h) => h.r);
      out.push({ userId: sub.userId, topic: sub.topic, fleet: sub.fleet, talkgroup: tg, labels: [...fresh], hits });
    }
  }
  return out;
}

export async function runTranscriptAlertsOnce(): Promise<void> {
  if (running) return;
  running = true;
  try {
    await sweepExpiredJobs().catch((err) =>
      log.warn({ err: (err as Error).message }, 'fleet job sweep failed'),
    );
    // Fleet pager presets read the pager feed, not rdio.
    await runPagerJobsOnce();
    const rdio = await getRdioPool();
    if (!rdio) return;
    const cfg = await loadAlertConfig();
    if (!indexFor || indexFor.cfg !== cfg) indexFor = { cfg, index: compileIndex(cfg) };
    const index = indexFor.index;

    const receptions = await fetchRecentReceptions(rdio, config.ALERTS_WINDOW_MIN);
    const maxId = receptions.reduce((m, r) => Math.max(m, r.id), 0);
    const now = Date.now();
    const spike = spikeParams(cfg);
    if (observedSince === null) observedSince = now / 1000 - config.ALERTS_WINDOW_MIN * 60;
    recordReceptions(receptions, now / 1000, spike);

    if (globalBaseline === null) {
      // First tick after start: everything already here counts as old.
      globalBaseline = maxId;
      for (const s of index.subscribers) {
        userBaseline.set(s.userId, maxId);
        userSig.set(s.userId, s.sig);
      }
      log.info({ baseline: maxId }, 'transcript alerts: baseline set (no push)');
      return;
    }
    // Forget anyone switched off or removed, so switching back on starts fresh
    // instead of replaying what they missed.
    const present = new Set(index.subscribers.map((s) => s.userId));
    for (const id of userSig.keys()) {
      if (!present.has(id)) {
        userSig.delete(id);
        userBaseline.delete(id);
      }
    }
    for (const s of index.subscribers) {
      if (userSig.get(s.userId) !== s.sig) {
        userBaseline.set(s.userId, Math.max(userBaseline.get(s.userId) ?? 0, maxId));
        userSig.set(s.userId, s.sig);
      }
    }
    if (receptions.length > 0) prune(now, receptions[0]!.id);
    const ai = isAiConfigured();
    const aiTick = (): Promise<void> =>
      ai
        ? tickIncidents(now, {
            vocab: cfg.vocab,
            contextEitherSide: cfg.settings?.ai_context ?? config.ALERTS_CONTEXT_EITHER_SIDE,
          }).catch((err) => log.error({ err: (err as Error).message }, 'alert incidents: tick failed'))
        : Promise.resolve();
    if (ai) {
      rememberReceptions(
        receptions.map((r) => ({ id: r.id, ts: r.ts, talkgroup: r.talkgroup, rid: r.rid ?? null, transcript: r.transcript })),
        now / 1000,
      );
    }
    if (index.subscribers.length === 0 || receptions.length === 0) {
      await aiTick();
      return;
    }

    const allowed = new Set<string>();
    for (const s of index.subscribers) {
      // Fleet presets are already limited to approved fleets by the query.
      if (s.fleet) allowed.add(s.userId);
      else if (await hasRole(s.userId, ALERT_ROLES).catch(() => false)) allowed.add(s.userId);
    }

    const spiking = index.subscribers.some((s) => s.mode === 'spike')
      ? spikingTalkgroups(now / 1000, spike)
      : new Set<number>();
    // With the AI check, repeat matches must still reach the incident step (a
    // keyword turned down once can be a real job ten minutes later); it sends
    // each person one alert per incident, which does the cooldown's job.
    const planned = planPushes(index, receptions, allowed, now, spiking, ai ? 0 : cooldownMin(cfg) * 60_000);
    let sent = 0;
    const toCheck: Match[] = [];
    const wantsUpdates = new Map(index.subscribers.map((x) => [x.userId, x.updates !== false]));
    for (const p of planned) {
      if (sent >= config.ALERTS_MAX_PER_TICK) {
        log.warn({ planned: planned.length, sent }, 'transcript alerts: per-tick cap reached');
        break;
      }
      if (!underRateCap(p.userId, now)) {
        log.info({ userId: p.userId }, 'transcript alerts: user at per-minute cap, holding');
        continue;
      }
      // Mark before sending, so a slow or failed publish can't double-send.
      for (const l of p.labels) lastPush.set(`${p.userId}|${p.talkgroup}|${l}`, now);
      for (const h of p.hits) alerted.set(`${p.userId}|${h.id}`, now);
      recentPushes.get(p.userId)!.push(now);
      sent += 1;
      if (ai) {
        // AI check first: the incident step sends it once the model confirms it.
        toCheck.push({
          userId: p.userId,
          topic: p.topic,
          fleet: p.fleet,
          talkgroup: p.talkgroup,
          labels: p.labels,
          updates: wantsUpdates.get(p.userId) ?? true,
          hits: p.hits.map((h) => ({ id: h.id, ts: h.ts, talkgroup: h.talkgroup, rid: h.rid ?? null, transcript: h.transcript })),
        });
        continue;
      }
      if (p.fleet) {
        const tgName = await talkgroupName(p.talkgroup);
        const jobId = await createJob({
          fleetId: p.fleet.fleetId,
          presetId: p.fleet.presetId,
          presetName: p.fleet.name,
          talkgroup: p.talkgroup,
          talkgroupName: tgName,
          labels: p.labels,
          receptions: p.hits.map((h) => ({ id: h.id, ts: h.ts, text: h.transcript.trim() })),
        }).catch((err) => {
          log.error({ err: (err as Error).message, fleet: p.fleet }, 'fleet job create failed');
          return 0;
        });
        log.info({ fleet: p.fleet, talkgroup: p.talkgroup, labels: p.labels, jobId }, 'fleet job');
        continue;
      }
      const push = buildPush(await talkgroupName(p.talkgroup), p.talkgroup, p.labels, p.hits);
      const ok = await publish(p.topic, push);
      if (ok) await markSent(p.userId).catch(() => undefined);
      log.info(
        { userId: p.userId, talkgroup: p.talkgroup, labels: p.labels, receptions: p.hits.length, ok },
        'transcript alert',
      );
    }
    if (ai) {
      ingestMatches(toCheck, now);
      await aiTick();
    }
  } catch (err) {
    log.error({ err: (err as Error).message }, 'transcript alerts: tick failed');
  } finally {
    running = false;
  }
}

/** Start the loop. Idempotent; a no-op (with a log line) unless configured. */
export function startTranscriptAlertLoop(): void {
  if (timer) return;
  if (!config.TRANSCRIPT_ALERTS_ENABLED) {
    log.info('transcript alerts: disabled (TRANSCRIPT_ALERTS_ENABLED!=true)');
    return;
  }
  if (!isRdioConfigured()) {
    log.warn('transcript alerts: RDIO_DATABASE_URL unset, not starting');
    return;
  }
  if (!isNtfyConfigured()) {
    log.warn('transcript alerts: NTFY_BASE_URL / NTFY_TOKEN unset, not starting');
    return;
  }
  const secs = Math.max(5, config.ALERTS_POLL_SECS);
  setTimeout(() => void runTranscriptAlertsOnce(), 5_000).unref?.();
  timer = setInterval(() => void runTranscriptAlertsOnce(), secs * 1000);
  timer.unref?.();
  // Job timers: a job whose accept window ran out moves on within ~5 s, not
  // at the next (slower) alert tick.
  sweepTimer = setInterval(() => {
    void sweepExpiredJobs().catch((err) => log.warn({ err: (err as Error).message }, 'fleet job sweep failed'));
  }, 5_000);
  sweepTimer.unref?.();
  log.info(
    {
      secs,
      window_min: config.ALERTS_WINDOW_MIN,
      cooldown_min: config.ALERTS_COOLDOWN_MIN,
      max_per_min: config.ALERTS_MAX_PER_MIN,
    },
    'transcript alert loop started',
  );
}

export function stopTranscriptAlertLoop(): void {
  if (timer) {
    clearInterval(timer);
    timer = null;
  }
  if (sweepTimer) {
    clearInterval(sweepTimer);
    sweepTimer = null;
  }
}
