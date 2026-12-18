/**
 * Per-user transcript keyword alerts (services/alerts/*).
 *
 * Subscriber routes, role alerts:ntfy (or owner), or an active member of an
 * approved fleet. Fleet members without the role only get the ntfy login
 * (their fleet jobs arrive on it); personal keywords need the role:
 *   GET    /api/alerts/me           — their setup, keywords, presets, talkgroups
 *   GET    /api/alerts/options      — presets, abbreviation groups, talkgroups, limits
 *   POST   /api/alerts/me/setup     — create their ntfy login + topic; password shown once
 *   POST   /api/alerts/me/password  — new ntfy password, shown once
 *   PUT    /api/alerts/me           — save enabled / mode / presets / talkgroups / keywords
 *   POST   /api/alerts/me/test      — send a test push
 *   POST   /api/alerts/me/preview   — run a sample sentence through their rules
 *   DELETE /api/alerts/me           — remove their ntfy login and settings
 *   GET    /api/alerts/me/alerts    — their AI-checked alerts, last 30 days
 *   GET    /api/alerts/me/alerts/:id — one alert (incident), only if it was sent to them
 *   POST   /api/alerts/me/alerts/:id/report — report a false detection
 *   GET    /api/alerts/me/keyword-hints — their keywords the AI mostly rejects
 *
 * Public (the token is the credential):
 *   POST   /api/alerts/report?t=    — ntfy "Report false detection" button
 *
 * Staff routes, owner|staff:
 *   GET    /api/alerts/admin                       — vocab, presets, settings, subscribers
 *   PUT    /api/alerts/admin/vocab                 — replace the abbreviation groups
 *   PUT    /api/alerts/admin/presets               — replace the presets
 *   PUT    /api/alerts/admin/settings              — negators, window, cancel phrases, spike, cooldown
 *   POST   /api/alerts/admin/preview               — sentence → what matches
 *   GET    /api/alerts/admin/subscribers/:userId   — someone's settings and recent alerts
 *   PUT    /api/alerts/admin/subscribers/:userId   — change someone's settings
 *   DELETE /api/alerts/admin/subscribers/:userId   — revoke someone's alerts
 *   GET    /api/alerts/admin/ai                    — AI checker status, recent decisions, keyword stats
 */
import { Hono } from 'hono';
import { z } from 'zod';
import { config } from '../config.js';
import { log } from '../lib/log.js';
import { canManageUsers, canUseAlerts, requireRole } from '../services/auth/roles.js';
import { clearJobsTopics, isActiveFleetMember } from '../services/alerts/fleets.js';
import { talkgroupCatalog } from '../services/talkgroupCatalog.js';
import {
  compileSettings,
  keywordRule,
  normalizeText,
  PreparedTranscript,
  presetRule,
  Vocab,
  type Rule,
} from '../services/alerts/matcher.js';
import {
  deleteNtfyUser,
  isNtfyConfigured,
  newNtfyUsername,
  newPassword,
  newTopicName,
  ntfyPublicUrl,
  checkLogin,
  createNtfyUser,
  loginProblem,
  grantTopic,
  publish,
  setNtfyPassword,
} from '../services/alerts/ntfy.js';
import {
  deleteSubscriber,
  getSubscriber,
  insertSubscriber,
  listSubscribersForStaff,
  loadAlertConfig,
  putSettings,
  replacePresets,
  replaceVocab,
  updateSubscriber,
  type AlertConfig,
} from '../services/alerts/store.js';
import * as aiStore from '../services/alerts/aiStore.js';
import { aiStatus, noteReported, typeLabel } from '../services/alerts/incidents.js';
import { isAiConfigured, locationText, type AiLocation } from '../services/alerts/aiCheck.js';
import { hashToken } from '../services/alerts/fleets.js';

export const alertsRouter = new Hono();

/** Personal alerts need the role; fleet members may still set up ntfy. */
async function canUseAlertsOrFleet(userId: string): Promise<boolean> {
  return (await canUseAlerts(userId)) || (await isActiveFleetMember(userId).catch(() => false));
}
const userGate = requireRole(canUseAlertsOrFleet);
const staffGate = requireRole(canManageUsers);

// ---------------------------------------------------------------------------
// Small in-memory throttle for the routes that touch ntfy.
// ---------------------------------------------------------------------------
const throttles = new Map<string, number[]>();
/**
 * Keys include per-IP ones from the PUBLIC /api/fleet-jobs/respond, so the map
 * is swept: keys idle past the longest window any caller uses (1 hour) go,
 * at most once a minute, and it never holds more than MAX_THROTTLE_KEYS
 * (oldest-inserted dropped first).
 */
const THROTTLE_IDLE_MS = 60 * 60_000;
const MAX_THROTTLE_KEYS = 20_000;
let lastThrottleSweep = 0;
function sweepThrottles(now: number): void {
  if (now - lastThrottleSweep < 60_000 && throttles.size < MAX_THROTTLE_KEYS) return;
  lastThrottleSweep = now;
  for (const [k, list] of throttles) {
    if (list.length === 0 || now - list[list.length - 1]! > THROTTLE_IDLE_MS) throttles.delete(k);
  }
  for (const k of throttles.keys()) {
    if (throttles.size < MAX_THROTTLE_KEYS) break;
    throttles.delete(k);
  }
}
/** True if `key` has had fewer than `max` hits in the last `windowMs`; records this one. */
export function allowHit(key: string, max: number, windowMs: number, now = Date.now()): boolean {
  sweepThrottles(now);
  const list = (throttles.get(key) ?? []).filter((t) => now - t < windowMs);
  if (list.length >= max) {
    throttles.set(key, list);
    return false;
  }
  list.push(now);
  throttles.set(key, list);
  return true;
}
export function _alertThrottleKeys(): number {
  return throttles.size;
}
export function _resetAlertThrottles(): void {
  throttles.clear();
  lastThrottleSweep = 0;
}

// Single words too common on air to be a useful alert on their own.
const TOO_COMMON: ReadonlySet<string> = new Set([
  'the', 'and', 'for', 'you', 'are', 'was', 'with', 'that', 'this', 'have',
  'copy', 'unit', 'over', 'yes', 'roger', 'received', 'thanks', 'thank',
  'okay', 'can', 'get', 'got', 'all', 'job', 'car', 'road',
  'street', 'fire', 'police', 'ambulance', 'station', 'crew', 'responding',
]);

export interface KeywordInput {
  keyword: string;
  exact: boolean;
}

/** Validate and de-duplicate keywords. Returns an error string or the clean list. */
export function cleanKeywords(input: KeywordInput[], max: number): { error: string } | { keywords: KeywordInput[] } {
  const seen = new Set<string>();
  const out: KeywordInput[] = [];
  for (const k of input) {
    const keyword = k.keyword.trim().replace(/\s+/g, ' ');
    const norm = normalizeText(keyword);
    if (!norm) continue;
    // Road names like "M5" are short but specific; plain short words are not.
    const minLen = /\d/.test(norm) ? 2 : 3;
    if (norm.length < minLen) return { error: `"${keyword}" is too short (3 characters minimum, 2 with a number)` };
    if (!norm.includes(' ') && TOO_COMMON.has(norm)) {
      return { error: `"${keyword}" is too common on air to alert on by itself; try a phrase` };
    }
    if (seen.has(norm)) continue;
    seen.add(norm);
    out.push({ keyword, exact: k.exact });
  }
  if (out.length > max) return { error: `at most ${max} keywords` };
  return { keywords: out };
}

const updateSchema = z.object({
  enabled: z.boolean(),
  mode: z.enum(['any', 'spike']),
  presets: z.array(z.string().max(64)).max(100),
  talkgroups: z.array(z.number().int().min(1).max(2_147_483_647)).max(1000),
  keywords: z
    .array(z.object({ keyword: z.string().min(1).max(60), exact: z.boolean().default(false) }))
    .max(200),
  /** "Incident updates": quiet follow-ups after an AI-checked alert. Optional; unchanged when left out. */
  updates: z.boolean().optional(),
});

interface TalkgroupOption {
  id: number;
  label: string;
  short: string;
  agency: string;
}

export async function talkgroupOptions(): Promise<TalkgroupOption[]> {
  const cat = await talkgroupCatalog();
  const ids = new Set<number>([...cat.configuredTalkgroups, ...cat.labels.keys()]);
  const out: TalkgroupOption[] = [];
  for (const id of ids) {
    // Encrypted talkgroups never get a transcript, so they can't alert.
    if (cat.encrypted.has(id)) continue;
    out.push({
      id,
      label: cat.labels.get(id) ?? '',
      short: cat.shortLabels.get(id) ?? '',
      agency: cat.agencies.get(id) ?? '',
    });
  }
  out.sort((a, b) => a.agency.localeCompare(b.agency) || a.label.localeCompare(b.label) || a.id - b.id);
  return out;
}

function vocabFor(cfg: AlertConfig): Vocab {
  return new Vocab(cfg.vocab);
}

async function subscriberView(userId: string): Promise<Record<string, unknown>> {
  const [s, cfg, personal] = await Promise.all([getSubscriber(userId), loadAlertConfig(), canUseAlerts(userId)]);
  const vocab = vocabFor(cfg);
  if (!s) {
    return { subscribed: false, personal, ntfy_configured: isNtfyConfigured(), live: config.TRANSCRIPT_ALERTS_ENABLED };
  }
  return {
    subscribed: true,
    // false: a fleet member without the alerts role; only fleet jobs come through.
    personal,
    ntfy_configured: isNtfyConfigured(),
    live: config.TRANSCRIPT_ALERTS_ENABLED,
    ntfy: { server: ntfyPublicUrl(), username: s.ntfy_user, topic: s.topic },
    enabled: s.enabled,
    mode: s.mode,
    presets: s.presets,
    talkgroups: s.talkgroups,
    updates: s.updates,
    ai: isAiConfigured(),
    keywords: s.keywords.map((k) => ({
      keyword: k.keyword,
      exact: k.exact,
      // What it also matches, so the page can show "AFA (also: automatic fire alarm)".
      also: k.exact ? [] : vocab.expand(k.keyword).filter((t) => t !== normalizeText(k.keyword)),
    })),
    last_sent_at: s.last_sent_at,
  };
}

alertsRouter.get('/api/alerts/me', userGate, async (c) => {
  try {
    return c.json(await subscriberView(c.get('userId') as string));
  } catch (err) {
    log.error({ err }, 'alerts: load failed');
    return c.json({ error: 'failed to load alerts' }, 500);
  }
});

alertsRouter.get('/api/alerts/options', userGate, async (c) => {
  try {
    const cfg = await loadAlertConfig();
    return c.json({
      presets: cfg.presets
        .filter((p) => p.enabled)
        .map((p) => ({ key: p.key, label: p.label, description: p.description, phrases: p.phrases })),
      vocab: cfg.vocab,
      talkgroups: await talkgroupOptions(),
      limits: {
        max_keywords: config.ALERTS_MAX_KEYWORDS,
        cooldown_min: cfg.settings?.cooldown_min ?? config.ALERTS_COOLDOWN_MIN,
        max_per_min: config.ALERTS_MAX_PER_MIN,
        spike_min: cfg.settings?.spike_min ?? config.ALERTS_SPIKE_MIN,
        spike_ratio: cfg.settings?.spike_ratio ?? config.ALERTS_SPIKE_RATIO,
        spike_window_min: config.ALERTS_SPIKE_WINDOW_MIN,
        spike_baseline_min: config.ALERTS_SPIKE_BASELINE_MIN,
      },
    });
  } catch (err) {
    log.error({ err }, 'alerts: options failed');
    return c.json({ error: 'failed to load options' }, 500);
  }
});

alertsRouter.post('/api/alerts/me/setup', userGate, async (c) => {
  const userId = c.get('userId') as string;
  if (!isNtfyConfigured()) return c.json({ error: 'alerts are not configured on this server yet' }, 503);
  if (!allowHit(`setup:${userId}`, 5, 10 * 60_000)) return c.json({ error: 'too many attempts, try again later' }, 429);
  try {
    if (await getSubscriber(userId)) return c.json({ error: 'already set up' }, 409);
    const username = newNtfyUsername();
    const topic = newTopicName();
    const password = newPassword();
    await createNtfyUser(username, password, topic);
    try {
      await insertSubscriber(userId, username, topic);
    } catch (err) {
      await deleteNtfyUser(username).catch(() => undefined);
      throw err;
    }
    // Prove the login works the way the app will use it, so a broken grant
    // shows up here rather than as "not authorized" on someone's phone.
    const status = await checkLogin(username, password, topic);
    const problem = loginProblem(status);
    if (problem) log.warn({ userId, ntfyUser: username, status }, 'alerts: new login failed its check');
    log.info({ userId, ntfyUser: username }, 'alerts: subscriber set up');
    return c.json({ ...(await subscriberView(userId)), password, login_problem: problem });
  } catch (err) {
    log.error({ err: (err as Error).message, userId }, 'alerts: setup failed');
    return c.json({ error: 'setup failed' }, 502);
  }
});

alertsRouter.post('/api/alerts/me/password', userGate, async (c) => {
  const userId = c.get('userId') as string;
  if (!allowHit(`password:${userId}`, 5, 10 * 60_000)) return c.json({ error: 'too many attempts, try again later' }, 429);
  try {
    const s = await getSubscriber(userId);
    if (!s) return c.json({ error: 'not set up' }, 404);
    const password = newPassword();
    await setNtfyPassword(s.ntfy_user, password);
    // From here the old password is gone, so the new one must reach the user
    // whatever happens next; a failure below is reported alongside it rather
    // than as an error that would leave them locked out with nothing to use.
    let problem: string | null = null;
    try {
      // Re-grant too, in case the ntfy user was removed and recreated by hand.
      await grantTopic(s.ntfy_user, s.topic);
    } catch (err) {
      log.error({ err: (err as Error).message, userId, ntfyUser: s.ntfy_user }, 'alerts: re-grant after password reset failed');
      problem = 'ntfy did not confirm access to your topic';
    }
    const status = await checkLogin(s.ntfy_user, password, s.topic);
    problem = loginProblem(status) ?? problem;
    if (problem) log.warn({ userId, ntfyUser: s.ntfy_user, status }, 'alerts: reset login failed its check');
    return c.json({ username: s.ntfy_user, password, login_problem: problem });
  } catch (err) {
    log.error({ err: (err as Error).message, userId }, 'alerts: password reset failed');
    return c.json({ error: 'could not set a new password; your current one still works' }, 502);
  }
});

/** Validate and store someone's settings; shared by the user's own page and staff. */
async function saveSettings(userId: string, body: z.infer<typeof updateSchema>): Promise<{ error: string } | null> {
  const kw = cleanKeywords(body.keywords, config.ALERTS_MAX_KEYWORDS);
  if ('error' in kw) return { error: kw.error };
  const cfg = await loadAlertConfig();
  const presetKeys = new Set(cfg.presets.filter((p) => p.enabled).map((p) => p.key));
  const presets = [...new Set(body.presets)].filter((k) => presetKeys.has(k));
  const known = new Set((await talkgroupOptions()).map((t) => t.id));
  // An empty catalog means "can't tell"; keep what was sent rather than wipe it.
  const talkgroups = [...new Set(body.talkgroups)].filter((t) => known.size === 0 || known.has(t));
  await updateSubscriber(userId, {
    enabled: body.enabled,
    mode: body.mode,
    presets,
    talkgroups,
    keywords: kw.keywords,
    updates: body.updates,
  });
  return null;
}

alertsRouter.put('/api/alerts/me', userGate, async (c) => {
  const userId = c.get('userId') as string;
  if (!(await canUseAlerts(userId))) return c.json({ error: 'personal alerts need the alerts role' }, 403);
  const parsed = updateSchema.safeParse(await c.req.json().catch(() => null));
  if (!parsed.success) return c.json({ error: 'invalid body', issues: parsed.error.issues }, 400);
  try {
    const s = await getSubscriber(userId);
    if (!s) return c.json({ error: 'not set up' }, 404);
    const bad = await saveSettings(userId, parsed.data);
    if (bad) return c.json(bad, 400);
    return c.json(await subscriberView(userId));
  } catch (err) {
    log.error({ err: (err as Error).message, userId }, 'alerts: save failed');
    return c.json({ error: 'save failed' }, 500);
  }
});

alertsRouter.post('/api/alerts/me/test', userGate, async (c) => {
  const userId = c.get('userId') as string;
  if (!allowHit(`test:${userId}`, 1, 30_000)) return c.json({ error: 'wait 30 seconds between tests' }, 429);
  try {
    const s = await getSubscriber(userId);
    if (!s) return c.json({ error: 'not set up' }, 404);
    const ok = await publish(s.topic, {
      title: 'AusAware test alert',
      body: 'Your transcript alerts are set up. Real alerts look like this, with the matching receptions underneath.',
      priority: 'default',
      tags: ['white_check_mark'],
      click: null,
    });
    return ok ? c.json({ ok: true }) : c.json({ error: 'ntfy did not accept the push' }, 502);
  } catch (err) {
    log.error({ err: (err as Error).message, userId }, 'alerts: test failed');
    return c.json({ error: 'test failed' }, 500);
  }
});

const previewSchema = z.object({ text: z.string().min(1).max(2000) });

function preview(cfg: AlertConfig, text: string, rules: Rule[]): Record<string, unknown> {
  const t = new PreparedTranscript(text, compileSettings(cfg.settings ?? undefined));
  return {
    normalized: t.normalized,
    junk: t.junk,
    cancelled: t.cancelled,
    matched: t.matchRules(rules),
  };
}

alertsRouter.post('/api/alerts/me/preview', userGate, async (c) => {
  const userId = c.get('userId') as string;
  const parsed = previewSchema.safeParse(await c.req.json().catch(() => null));
  if (!parsed.success) return c.json({ error: 'invalid body' }, 400);
  try {
    const [s, cfg] = await Promise.all([getSubscriber(userId), loadAlertConfig()]);
    if (!s) return c.json({ error: 'not set up' }, 404);
    const vocab = vocabFor(cfg);
    const rules: Rule[] = [];
    for (const p of cfg.presets) {
      if (!p.enabled || !s.presets.includes(p.key)) continue;
      const r = presetRule(p.label, p.phrases, vocab);
      if (r) rules.push(r);
    }
    for (const k of s.keywords) {
      const r = keywordRule(k.keyword, k.exact, vocab);
      if (r) rules.push(r);
    }
    return c.json(preview(cfg, parsed.data.text, rules));
  } catch (err) {
    log.error({ err: (err as Error).message, userId }, 'alerts: preview failed');
    return c.json({ error: 'preview failed' }, 500);
  }
});

alertsRouter.delete('/api/alerts/me', userGate, async (c) => {
  const userId = c.get('userId') as string;
  try {
    const s = await getSubscriber(userId);
    if (!s) return c.json({ ok: true });
    await deleteNtfyUser(s.ntfy_user);
    await deleteSubscriber(userId);
    // The login is gone, so their fleet jobs topics are too (re-made on setup).
    await clearJobsTopics(userId);
    log.info({ userId }, 'alerts: subscriber removed');
    return c.json({ ok: true });
  } catch (err) {
    log.error({ err: (err as Error).message, userId }, 'alerts: remove failed');
    return c.json({ error: 'remove failed' }, 502);
  }
});

// ---------------------------------------------------------------------------
// Staff
// ---------------------------------------------------------------------------

alertsRouter.get('/api/alerts/admin', staffGate, async (c) => {
  try {
    const cfg = await loadAlertConfig(true);
    return c.json({
      vocab: cfg.vocab,
      presets: cfg.presets,
      settings: cfg.settings,
      spike_defaults: { ratio: config.ALERTS_SPIKE_RATIO, min: config.ALERTS_SPIKE_MIN },
      cooldown_default: config.ALERTS_COOLDOWN_MIN,
      ai_context_default: config.ALERTS_CONTEXT_EITHER_SIDE,
      ai_configured: Boolean(config.ALERTS_AI_URL),
      subscribers: await listSubscribersForStaff(),
      ntfy_configured: isNtfyConfigured(),
      live: config.TRANSCRIPT_ALERTS_ENABLED,
    });
  } catch (err) {
    log.error({ err }, 'alerts admin: load failed');
    return c.json({ error: 'failed to load' }, 500);
  }
});

const termSchema = z.string().trim().min(1).max(60);

const vocabSchema = z.object({
  groups: z.array(z.array(termSchema).min(2).max(30)).max(500),
});

alertsRouter.put('/api/alerts/admin/vocab', staffGate, async (c) => {
  const parsed = vocabSchema.safeParse(await c.req.json().catch(() => null));
  if (!parsed.success) return c.json({ error: 'each group needs 2 to 30 terms', issues: parsed.error.issues }, 400);
  const groups = parsed.data.groups
    .map((g) => [...new Set(g.map((t) => t.toLowerCase().replace(/\s+/g, ' ')))])
    .filter((g) => g.length >= 2);
  try {
    await replaceVocab(groups, c.get('userId') as string);
    return c.json({ ok: true, groups: groups.length });
  } catch (err) {
    log.error({ err }, 'alerts admin: vocab save failed');
    return c.json({ error: 'save failed' }, 500);
  }
});

const presetsSchema = z.object({
  presets: z
    .array(
      z.object({
        key: z.string().regex(/^[a-z0-9_]{1,40}$/),
        label: z.string().trim().min(1).max(60),
        description: z.string().trim().max(200).default(''),
        phrases: z.array(termSchema).min(1).max(100),
        sort: z.number().int().default(0),
        enabled: z.boolean().default(true),
      }),
    )
    .max(100),
});

alertsRouter.put('/api/alerts/admin/presets', staffGate, async (c) => {
  const parsed = presetsSchema.safeParse(await c.req.json().catch(() => null));
  if (!parsed.success) return c.json({ error: 'invalid presets', issues: parsed.error.issues }, 400);
  const keys = new Set<string>();
  for (const p of parsed.data.presets) {
    if (keys.has(p.key)) return c.json({ error: `duplicate preset key "${p.key}"` }, 400);
    keys.add(p.key);
  }
  try {
    await replacePresets(parsed.data.presets, c.get('userId') as string);
    return c.json({ ok: true, presets: parsed.data.presets.length });
  } catch (err) {
    log.error({ err }, 'alerts admin: presets save failed');
    return c.json({ error: 'save failed' }, 500);
  }
});

const settingsSchema = z.object({
  negators: z.array(termSchema).max(100),
  negation_window: z.number().int().min(0).max(6),
  cancel_phrases: z.array(termSchema).max(100),
  spike_ratio: z.number().min(1).max(20).optional(),
  spike_min: z.number().int().min(1).max(50).optional(),
  cooldown_min: z.number().int().min(1).max(240).optional(),
  ai_context: z.number().int().min(10).max(30).optional(),
});

alertsRouter.put('/api/alerts/admin/settings', staffGate, async (c) => {
  const parsed = settingsSchema.safeParse(await c.req.json().catch(() => null));
  if (!parsed.success) return c.json({ error: 'invalid settings', issues: parsed.error.issues }, 400);
  try {
    await putSettings(parsed.data, c.get('userId') as string);
    return c.json({ ok: true });
  } catch (err) {
    log.error({ err }, 'alerts admin: settings save failed');
    return c.json({ error: 'save failed' }, 500);
  }
});

alertsRouter.post('/api/alerts/admin/preview', staffGate, async (c) => {
  const parsed = previewSchema.safeParse(await c.req.json().catch(() => null));
  if (!parsed.success) return c.json({ error: 'invalid body' }, 400);
  try {
    const cfg = await loadAlertConfig();
    const vocab = vocabFor(cfg);
    const rules = cfg.presets
      .map((p) => presetRule(p.label, p.phrases, vocab))
      .filter((r): r is Rule => r !== null);
    return c.json(preview(cfg, parsed.data.text, rules));
  } catch (err) {
    log.error({ err }, 'alerts admin: preview failed');
    return c.json({ error: 'preview failed' }, 500);
  }
});

// Staff: one person's settings and recent alerts, and editing them.
alertsRouter.get('/api/alerts/admin/subscribers/:userId', staffGate, async (c) => {
  const userId = c.req.param('userId');
  try {
    const s = await getSubscriber(userId);
    if (!s) return c.json({ error: 'not found' }, 404);
    const [view, alerts] = await Promise.all([subscriberView(userId), aiStore.listMyAlerts(userId, 20)]);
    // Never the ntfy login: staff don't need it to manage settings.
    const { ntfy: _ntfy, ...rest } = view as Record<string, unknown>;
    return c.json({
      ...rest,
      user_id: userId,
      alerts: alerts.map((r) => ({ ...r, ...display(r.incident_type, r.location) })),
    });
  } catch (err) {
    log.error({ err: (err as Error).message, userId }, 'alerts admin: subscriber load failed');
    return c.json({ error: 'failed to load' }, 500);
  }
});

alertsRouter.put('/api/alerts/admin/subscribers/:userId', staffGate, async (c) => {
  const userId = c.req.param('userId');
  const parsed = updateSchema.safeParse(await c.req.json().catch(() => null));
  if (!parsed.success) return c.json({ error: 'invalid body', issues: parsed.error.issues }, 400);
  try {
    const s = await getSubscriber(userId);
    if (!s) return c.json({ error: 'not found' }, 404);
    const bad = await saveSettings(userId, parsed.data);
    if (bad) return c.json(bad, 400);
    log.info({ userId, by: c.get('userId') }, 'alerts admin: subscriber settings changed');
    return c.json({ ok: true });
  } catch (err) {
    log.error({ err: (err as Error).message, userId }, 'alerts admin: subscriber save failed');
    return c.json({ error: 'save failed' }, 500);
  }
});

alertsRouter.delete('/api/alerts/admin/subscribers/:userId', staffGate, async (c) => {
  const userId = c.req.param('userId');
  try {
    const s = await getSubscriber(userId);
    if (!s) return c.json({ error: 'not found' }, 404);
    await deleteNtfyUser(s.ntfy_user);
    await deleteSubscriber(userId);
    // The login is gone, so their fleet jobs topics are too (re-made on setup).
    await clearJobsTopics(userId);
    log.info({ userId, by: c.get('userId') }, 'alerts admin: subscriber revoked');
    return c.json({ ok: true });
  } catch (err) {
    log.error({ err: (err as Error).message, userId }, 'alerts admin: revoke failed');
    return c.json({ error: 'revoke failed' }, 502);
  }
});

// ---------------------------------------------------------------------------
// AI-checked alerts (services/alerts/incidents.ts)
// ---------------------------------------------------------------------------

/** Labels the page shows as-is: the type name and the detected possible address. */
function display(type: string, loc: Partial<AiLocation> | null): { type_label: string; location_text: string } {
  return {
    type_label: type ? typeLabel(type) : '',
    location_text: loc ? locationText({ street: '', cross_street: '', suburb: '', landmark: '', ...loc }) : '',
  };
}

alertsRouter.get('/api/alerts/me/alerts', userGate, async (c) => {
  try {
    const rows = await aiStore.listMyAlerts(c.get('userId') as string);
    return c.json({ alerts: rows.map((r) => ({ ...r, ...display(r.incident_type, r.location) })) });
  } catch (err) {
    log.error({ err: (err as Error).message }, 'alerts: list failed');
    return c.json({ error: 'failed to load' }, 500);
  }
});

alertsRouter.get('/api/alerts/me/alerts/:id', userGate, async (c) => {
  const id = Number.parseInt(c.req.param('id'), 10);
  if (!Number.isInteger(id) || id <= 0) return c.json({ error: 'not found' }, 404);
  try {
    const a = await aiStore.getMyAlert(c.get('userId') as string, id);
    if (!a) return c.json({ error: 'not found' }, 404);
    // labels: only this person's keywords, not everyone's who matched the incident.
    return c.json({
      alert: { ...a, labels: a.my_labels, control_name: undefined, ...display(a.incident_type, a.location) },
      rdio_call_url_base: config.RDIO_CALL_URL_BASE ?? null,
    });
  } catch (err) {
    log.error({ err: (err as Error).message }, 'alerts: detail failed');
    return c.json({ error: 'failed to load' }, 500);
  }
});

alertsRouter.post('/api/alerts/me/alerts/:id/report', userGate, async (c) => {
  const id = Number.parseInt(c.req.param('id'), 10);
  const userId = c.get('userId') as string;
  if (!Number.isInteger(id) || id <= 0) return c.json({ error: 'not found' }, 404);
  if (!allowHit(`report:${userId}`, 30, 60 * 60_000)) return c.json({ error: 'too many reports, try again later' }, 429);
  try {
    const ids = await aiStore.reportByUser(id, userId);
    if (ids.length === 0) return c.json({ error: 'not found' }, 404);
    for (const d of ids) noteReported(d);
    log.info({ incident: id, userId }, 'alert reported as false detection');
    return c.json({ ok: true });
  } catch (err) {
    log.error({ err: (err as Error).message }, 'alerts: report failed');
    return c.json({ error: 'report failed' }, 500);
  }
});

alertsRouter.post('/api/alerts/report', async (c) => {
  const token = c.req.query('t') ?? '';
  if (token.length < 20 || token.length > 100) return c.json({ error: 'invalid request' }, 400);
  const ip = c.req.header('cf-connecting-ip') || c.req.header('x-forwarded-for')?.split(',')[0]?.trim() || 'unknown';
  if (!allowHit(`alert-report:${ip}`, 60, 60_000)) return c.json({ error: 'too many requests' }, 429);
  try {
    const d = await aiStore.reportByToken(hashToken(token));
    if (!d) return c.json({ error: 'not found' }, 404);
    noteReported(d.id);
    log.info({ incident: d.incident_id, userId: d.user_id }, 'alert reported as false detection (ntfy)');
    return c.json({ ok: true, message: 'Thanks. Reported as a false detection.' });
  } catch (err) {
    log.error({ err: (err as Error).message }, 'alerts: token report failed');
    return c.json({ error: 'report failed' }, 500);
  }
});

/** A keyword the model mostly turns down, or that people often report, is "noisy". */
export function isNoisy(s: aiStore.KeywordStatRow): boolean {
  if (s.checks >= 5 && s.rejected / s.checks >= 0.7) return true;
  if (s.sent >= 4 && s.reported / s.sent >= 0.5) return true;
  return false;
}

alertsRouter.get('/api/alerts/me/keyword-hints', userGate, async (c) => {
  try {
    const sub = await getSubscriber(c.get('userId') as string);
    if (!sub) return c.json({ hints: [] });
    const mine = new Set(sub.keywords.map((k) => k.keyword.toLowerCase()));
    const stats = await aiStore.keywordStats();
    const hints = stats
      .filter((s) => mine.has(s.keyword) && isNoisy(s))
      .map((s) => ({ keyword: s.keyword, checks: s.checks, rejected: s.rejected, sent: s.sent, reported: s.reported }));
    return c.json({ hints });
  } catch (err) {
    log.error({ err: (err as Error).message }, 'alerts: keyword hints failed');
    return c.json({ hints: [] });
  }
});

alertsRouter.get('/api/alerts/admin/ai', staffGate, async (c) => {
  try {
    const [checks, stats] = await Promise.all([aiStore.staffRecentChecks(200), aiStore.keywordStats()]);
    return c.json({ status: aiStatus(), checks, keywords: stats.map((s) => ({ ...s, noisy: isNoisy(s) })) });
  } catch (err) {
    log.error({ err: (err as Error).message }, 'alerts admin: ai load failed');
    return c.json({ error: 'failed to load' }, 500);
  }
});
