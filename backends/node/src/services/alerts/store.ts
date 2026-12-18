/**
 * Postgres access for transcript alerts (tables from migration 144).
 *
 * Everything the alert loop needs is read in one go by loadAlertConfig() and
 * cached until a write through this module invalidates it, or for
 * CONFIG_TTL_MS at most (in case a row is changed by hand).
 */
import type { Pool, PoolClient } from 'pg';
import { getPool } from '../../db/pool.js';

export interface SubscriberRow {
  user_id: string;
  ntfy_user: string;
  topic: string;
  enabled: boolean;
  mode: 'any' | 'spike';
  presets: string[];
  talkgroups: number[];
  /** Quiet follow-ups on AI-checked incidents (migration 157). */
  updates: boolean;
  created_at: string;
  last_sent_at: string | null;
}

export interface KeywordRow {
  keyword: string;
  exact: boolean;
}

export interface PresetRow {
  key: string;
  label: string;
  description: string;
  phrases: string[];
  sort: number;
  enabled: boolean;
}

export interface MatcherSettingsRow {
  negators: string[];
  negation_window: number;
  cancel_phrases: string[];
  /** Spike mode overrides; the ALERTS_SPIKE_* env values apply when unset. */
  spike_ratio?: number;
  spike_min?: number;
  /** Per user + talkgroup + keyword cooldown override; ALERTS_COOLDOWN_MIN when unset. */
  cooldown_min?: number;
  /** AI check: receptions either side sent as context; ALERTS_CONTEXT_EITHER_SIDE when unset. */
  ai_context?: number;
}

/** An enabled preset of an approved fleet (migration 145). */
export interface FleetPresetMatchRow {
  id: number;
  fleet_id: number;
  name: string;
  mode: 'any' | 'spike';
  presets: string[];
  keywords: KeywordRow[];
  talkgroups: number[];
  /** The fleet's "Incident updates" switch (migration 157); optional for test fixtures. */
  updates?: boolean;
  /**
   * Someone would get a job from it right now: a driver on this preset is
   * Available, or (coordinator mode) a coordinator is on duty. While false the
   * preset is left out of matching altogether, so nothing reaches the AI and
   * no job is made only to be marked missed. Optional for test fixtures.
   */
  active?: boolean;
}

export interface AlertConfig {
  subscribers: Array<SubscriberRow & { keywords: KeywordRow[] }>;
  /** Optional so older callers and test fixtures can leave it out. */
  fleetPresets?: FleetPresetMatchRow[];
  vocab: string[][];
  presets: PresetRow[];
  settings: MatcherSettingsRow | null;
}

const CONFIG_TTL_MS = 60_000;
let cache: { at: number; cfg: AlertConfig } | null = null;

export function invalidateAlertConfig(): void {
  cache = null;
}

async function pool(): Promise<Pool> {
  const p = await getPool();
  if (!p) throw new Error('database unavailable');
  return p;
}

export async function loadAlertConfig(force = false): Promise<AlertConfig> {
  if (!force && cache && Date.now() - cache.at < CONFIG_TTL_MS) return cache.cfg;
  const p = await pool();
  const [subs, kws, vocab, presets, settings, fleetPresets] = await Promise.all([
    p.query<SubscriberRow>(
      `SELECT user_id, ntfy_user, topic, enabled, mode, presets, talkgroups, updates,
              created_at, last_sent_at
         FROM alert_subscribers`,
    ),
    p.query<KeywordRow & { user_id: string }>(
      'SELECT user_id, keyword, exact FROM alert_keywords ORDER BY created_at',
    ),
    p.query<{ terms: string[] }>('SELECT terms FROM alert_vocab ORDER BY id'),
    p.query<PresetRow>(
      'SELECT key, label, description, phrases, sort, enabled FROM alert_presets ORDER BY sort, key',
    ),
    p.query<{ value: MatcherSettingsRow }>("SELECT value FROM alert_settings WHERE key = 'matcher'"),
    p.query<FleetPresetMatchRow>(
      `SELECT fp.id, fp.fleet_id, fp.name, fp.mode, fp.presets, fp.keywords, fp.talkgroups, f.updates,
              (EXISTS (SELECT 1 FROM fleet_members m
                         JOIN fleet_preset_drivers d ON d.user_id = m.user_id AND d.preset_id = fp.id
                        WHERE m.fleet_id = fp.fleet_id AND m.status = 'active' AND m.is_driver
                          AND m.duty = 'on' AND m.jobs_topic IS NOT NULL)
               OR (f.assign_mode <> 'self' AND EXISTS (
                     SELECT 1 FROM fleet_members m
                      WHERE m.fleet_id = fp.fleet_id AND m.status = 'active' AND m.is_coordinator
                        AND m.duty = 'on' AND m.jobs_topic IS NOT NULL))) AS active
         FROM fleet_presets fp JOIN fleets f ON f.id = fp.fleet_id
        WHERE fp.enabled AND f.status = 'approved' AND fp.kind = 'radio'
        ORDER BY fp.id`,
    ),
  ]);
  const byUser = new Map<string, KeywordRow[]>();
  for (const k of kws.rows) {
    const list = byUser.get(k.user_id) ?? [];
    list.push({ keyword: k.keyword, exact: k.exact });
    byUser.set(k.user_id, list);
  }
  const cfg: AlertConfig = {
    subscribers: subs.rows.map((s) => ({ ...s, keywords: byUser.get(s.user_id) ?? [] })),
    vocab: vocab.rows.map((r) => r.terms),
    presets: presets.rows,
    settings: settings.rows[0]?.value ?? null,
    fleetPresets: fleetPresets.rows,
  };
  cache = { at: Date.now(), cfg };
  return cfg;
}

export async function getSubscriber(
  userId: string,
): Promise<(SubscriberRow & { keywords: KeywordRow[] }) | null> {
  const p = await pool();
  const s = await p.query<SubscriberRow>(
    `SELECT user_id, ntfy_user, topic, enabled, mode, presets, talkgroups, updates,
            created_at, last_sent_at
       FROM alert_subscribers WHERE user_id = $1`,
    [userId],
  );
  const row = s.rows[0];
  if (!row) return null;
  const k = await p.query<KeywordRow>(
    'SELECT keyword, exact FROM alert_keywords WHERE user_id = $1 ORDER BY created_at',
    [userId],
  );
  return { ...row, keywords: k.rows };
}

export async function insertSubscriber(userId: string, ntfyUser: string, topic: string): Promise<void> {
  const p = await pool();
  await p.query(
    `INSERT INTO alert_subscribers (user_id, ntfy_user, topic) VALUES ($1, $2, $3)`,
    [userId, ntfyUser, topic],
  );
  invalidateAlertConfig();
}

export async function deleteSubscriber(userId: string): Promise<void> {
  const p = await pool();
  await p.query('DELETE FROM alert_subscribers WHERE user_id = $1', [userId]);
  invalidateAlertConfig();
}

export interface SubscriberUpdate {
  enabled: boolean;
  mode: 'any' | 'spike';
  presets: string[];
  talkgroups: number[];
  keywords: KeywordRow[];
  /** Left as it is when not given. */
  updates?: boolean;
}

async function inTx<T>(fn: (c: PoolClient) => Promise<T>): Promise<T> {
  const c = await (await pool()).connect();
  try {
    await c.query('BEGIN');
    const r = await fn(c);
    await c.query('COMMIT');
    return r;
  } catch (err) {
    await c.query('ROLLBACK').catch(() => undefined);
    throw err;
  } finally {
    c.release();
  }
}

export async function updateSubscriber(userId: string, u: SubscriberUpdate): Promise<void> {
  await inTx(async (c) => {
    await c.query(
      `UPDATE alert_subscribers
          SET enabled = $2, mode = $3, presets = $4, talkgroups = $5,
              updates = COALESCE($6, updates), updated_at = now()
        WHERE user_id = $1`,
      [userId, u.enabled, u.mode, u.presets, u.talkgroups, u.updates ?? null],
    );
    await c.query('DELETE FROM alert_keywords WHERE user_id = $1', [userId]);
    for (const k of u.keywords) {
      await c.query(
        `INSERT INTO alert_keywords (user_id, keyword, exact) VALUES ($1, $2, $3)
         ON CONFLICT (user_id, keyword) DO UPDATE SET exact = EXCLUDED.exact`,
        [userId, k.keyword, k.exact],
      );
    }
  });
  invalidateAlertConfig();
}

export async function markSent(userId: string): Promise<void> {
  const p = await pool();
  await p.query('UPDATE alert_subscribers SET last_sent_at = now() WHERE user_id = $1', [userId]);
}

// --- staff-curated data --------------------------------------------------

export async function replaceVocab(groups: string[][], by: string): Promise<void> {
  await inTx(async (c) => {
    await c.query('DELETE FROM alert_vocab');
    for (const terms of groups) {
      await c.query('INSERT INTO alert_vocab (terms, updated_by) VALUES ($1, $2)', [terms, by]);
    }
  });
  invalidateAlertConfig();
}

export async function replacePresets(presets: PresetRow[], by: string): Promise<void> {
  await inTx(async (c) => {
    await c.query('DELETE FROM alert_presets');
    for (const pr of presets) {
      await c.query(
        `INSERT INTO alert_presets (key, label, description, phrases, sort, enabled, updated_by)
         VALUES ($1, $2, $3, $4, $5, $6, $7)`,
        [pr.key, pr.label, pr.description, pr.phrases, pr.sort, pr.enabled, by],
      );
    }
  });
  invalidateAlertConfig();
}

export async function putSettings(value: MatcherSettingsRow, by: string): Promise<void> {
  const p = await pool();
  await p.query(
    `INSERT INTO alert_settings (key, value, updated_by) VALUES ('matcher', $1, $2)
     ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now(), updated_by = EXCLUDED.updated_by`,
    [JSON.stringify(value), by],
  );
  invalidateAlertConfig();
}

export interface AdminSubscriberRow {
  user_id: string;
  display_name: string | null;
  enabled: boolean;
  mode: string;
  presets: string[];
  talkgroups: number;
  keywords: number;
  updates: boolean;
  created_at: string;
  last_sent_at: string | null;
  /** AI-checked alerts sent in the last 7 days, and how many they reported as false. */
  alerts_7d: number;
  reported_7d: number;
}

export async function listSubscribersForStaff(): Promise<AdminSubscriberRow[]> {
  const p = await pool();
  const r = await p.query<AdminSubscriberRow>(
    `SELECT s.user_id, up.display_name, s.enabled, s.mode, s.presets,
            cardinality(s.talkgroups)::int AS talkgroups,
            (SELECT COUNT(*)::int FROM alert_keywords k WHERE k.user_id = s.user_id) AS keywords,
            s.updates, s.created_at, s.last_sent_at,
            (SELECT COUNT(*)::int FROM alert_deliveries d WHERE d.user_id = s.user_id AND d.sent_at > now() - interval '7 days') AS alerts_7d,
            (SELECT COUNT(*)::int FROM alert_deliveries d WHERE d.user_id = s.user_id AND d.sent_at > now() - interval '7 days' AND d.reported_at IS NOT NULL) AS reported_7d
       FROM alert_subscribers s
       LEFT JOIN user_profiles up ON up.user_id = s.user_id
      ORDER BY s.created_at`,
  );
  return r.rows;
}
