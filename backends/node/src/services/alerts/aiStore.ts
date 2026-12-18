/**
 * Postgres access for AI-checked alerts (tables from migration 156):
 * incidents, who got them, every model check, and false-detection reports.
 * Writes come from the alert loop (incidents.ts); reads from api/alerts.ts.
 */
import type { Pool } from 'pg';
import { getPool } from '../../db/pool.js';
import type { AiLocation, AiVerdict } from './aiCheck.js';

async function pool(): Promise<Pool> {
  const p = await getPool();
  if (!p) throw new Error('database unavailable');
  return p;
}

export interface StoredReception {
  id: number;
  ts: number;
  tg: number;
  tg_name: string;
  rid: number | null;
  text: string;
  /** The model marked it as describing the incident. */
  key: boolean;
  /** A keyword matched it. */
  matched: boolean;
}

export interface IncidentRow {
  id: number;
  talkgroup: number;
  talkgroup_name: string;
  rids: number[];
  status: 'pending' | 'confirmed' | 'rejected' | 'unverified';
  incident_type: string;
  headline: string;
  overview: string;
  control_name: string;
  location: Partial<AiLocation>;
  labels: string[];
  receptions: StoredReception[];
  first_at: string;
  last_at: string;
  confirmed_at: string | null;
  closed_at: string | null;
}

const INCIDENT_COLS = `id::int, talkgroup, talkgroup_name, rids, status, incident_type, headline, overview,
  control_name, location, labels, receptions, first_at, last_at, confirmed_at, closed_at`;

export async function insertIncident(talkgroup: number, talkgroupName: string, labels: string[]): Promise<number> {
  const p = await pool();
  const r = await p.query<{ id: number }>(
    `INSERT INTO alert_incidents (talkgroup, talkgroup_name, labels) VALUES ($1, $2, $3) RETURNING id::int`,
    [talkgroup, talkgroupName, labels],
  );
  return r.rows[0]!.id;
}

export interface IncidentUpdate {
  status: IncidentRow['status'];
  rids: number[];
  incident_type: string;
  headline: string;
  overview: string;
  control_name: string;
  location: AiLocation | Record<string, never>;
  labels: string[];
  receptions: StoredReception[];
  lastAtSecs: number;
}

export async function updateIncident(id: number, u: IncidentUpdate): Promise<void> {
  const p = await pool();
  await p.query(
    `UPDATE alert_incidents
        SET status = $2, rids = $3, incident_type = $4, headline = $5, overview = $6, control_name = $7,
            location = $8, labels = $9, receptions = $10, last_at = to_timestamp($11),
            confirmed_at = CASE WHEN $2 IN ('confirmed', 'unverified') THEN COALESCE(confirmed_at, now()) ELSE confirmed_at END
      WHERE id = $1`,
    [id, u.status, u.rids, u.incident_type, u.headline, u.overview, u.control_name, JSON.stringify(u.location), u.labels,
      JSON.stringify(u.receptions), u.lastAtSecs],
  );
}

export async function closeIncident(id: number): Promise<void> {
  const p = await pool();
  await p.query('UPDATE alert_incidents SET closed_at = now() WHERE id = $1 AND closed_at IS NULL', [id]);
}

/** After a restart nothing in memory still tracks them. */
export async function closeAllOpenIncidents(): Promise<void> {
  const p = await pool();
  await p.query('UPDATE alert_incidents SET closed_at = now() WHERE closed_at IS NULL');
}

export async function recordCheck(c: {
  incidentId: number | null;
  kind: 'new' | 'recheck' | 'update';
  ok: boolean;
  verdicts: AiVerdict[];
  error: string;
  receptions: number;
  latencyMs: number;
  model: string;
}): Promise<void> {
  const p = await pool();
  await p.query(
    `INSERT INTO alert_ai_checks (incident_id, kind, ok, verdicts, error, receptions, latency_ms, model)
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
    [c.incidentId, c.kind, c.ok, JSON.stringify(c.verdicts), c.error.slice(0, 300), c.receptions, c.latencyMs, c.model],
  );
}

export async function insertDelivery(d: {
  incidentId: number;
  userId?: string | null;
  fleetId?: number | null;
  presetId?: number | null;
  jobId?: number | null;
  labels: string[];
  kind: 'alert' | 'unverified';
  reportHash: string | null;
}): Promise<number> {
  const p = await pool();
  const r = await p.query<{ id: number }>(
    `INSERT INTO alert_deliveries (incident_id, user_id, fleet_id, preset_id, job_id, labels, kind, report_hash)
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING id::int`,
    [d.incidentId, d.userId ?? null, d.fleetId ?? null, d.presetId ?? null, d.jobId ?? null, d.labels, d.kind, d.reportHash],
  );
  return r.rows[0]!.id;
}

export async function bumpDeliveryUpdates(id: number): Promise<void> {
  const p = await pool();
  await p.query('UPDATE alert_deliveries SET updates = updates + 1 WHERE id = $1', [id]);
}

/** The ntfy "Report false detection" button. Returns the delivery it marked, or null. */
export async function reportByToken(hash: string): Promise<{ id: number; incident_id: number; user_id: string | null } | null> {
  const p = await pool();
  const r = await p.query<{ id: number; incident_id: number; user_id: string | null }>(
    `UPDATE alert_deliveries SET reported_at = COALESCE(reported_at, now())
      WHERE report_hash = $1 RETURNING id::int, incident_id::int, user_id`,
    [hash],
  );
  return r.rows[0] ?? null;
}

/** The same, from the signed-in alert page. */
export async function reportByUser(incidentId: number, userId: string): Promise<number[]> {
  const p = await pool();
  const r = await p.query<{ id: number }>(
    `UPDATE alert_deliveries SET reported_at = COALESCE(reported_at, now())
      WHERE incident_id = $1 AND user_id = $2 RETURNING id::int`,
    [incidentId, userId],
  );
  return r.rows.map((x) => x.id);
}

export interface MyAlertRow {
  incident_id: number;
  kind: 'alert' | 'unverified';
  labels: string[];
  sent_at: string;
  updates: number;
  reported: boolean;
  talkgroup: number;
  talkgroup_name: string;
  incident_type: string;
  headline: string;
  location: Partial<AiLocation>;
}

/** A person's alerts of the last 30 days, newest first. Only their own. */
export async function listMyAlerts(userId: string, limit = 50): Promise<MyAlertRow[]> {
  const p = await pool();
  const r = await p.query<MyAlertRow>(
    `SELECT d.incident_id::int, d.kind, d.labels, d.sent_at, d.updates, (d.reported_at IS NOT NULL) AS reported,
            i.talkgroup, i.talkgroup_name, i.incident_type, i.headline, i.location
       FROM alert_deliveries d JOIN alert_incidents i ON i.id = d.incident_id
      WHERE d.user_id = $1 AND d.sent_at > now() - interval '30 days'
      ORDER BY d.sent_at DESC LIMIT $2`,
    [userId, limit],
  );
  return r.rows;
}

/** One incident, only if this person was sent it. */
export async function getMyAlert(
  userId: string,
  incidentId: number,
): Promise<(IncidentRow & { my_labels: string[]; kind: string; sent_at: string; reported: boolean }) | null> {
  const p = await pool();
  const r = await p.query<IncidentRow & { my_labels: string[]; kind: string; sent_at: string; reported: boolean }>(
    `SELECT ${INCIDENT_COLS.split(',').map((c) => `i.${c.trim()}`).join(', ')},
            d.labels AS my_labels, d.kind, d.sent_at, (d.reported_at IS NOT NULL) AS reported
       FROM alert_deliveries d JOIN alert_incidents i ON i.id = d.incident_id
      WHERE d.user_id = $1 AND d.incident_id = $2
      ORDER BY d.sent_at LIMIT 1`,
    [userId, incidentId],
  );
  return r.rows[0] ?? null;
}

export interface StaffCheckRow {
  id: number;
  incident_id: number | null;
  kind: string;
  ok: boolean;
  verdicts: AiVerdict[];
  error: string;
  receptions: number;
  latency_ms: number;
  created_at: string;
  talkgroup_name: string | null;
  incident_type: string | null;
  headline: string | null;
  status: string | null;
}

export async function staffRecentChecks(limit = 200): Promise<StaffCheckRow[]> {
  const p = await pool();
  const r = await p.query<StaffCheckRow>(
    `SELECT c.id::int, c.incident_id::int, c.kind, c.ok, c.verdicts, c.error, c.receptions, c.latency_ms, c.created_at,
            i.talkgroup_name, i.incident_type, i.headline, i.status
       FROM alert_ai_checks c LEFT JOIN alert_incidents i ON i.id = c.incident_id
      ORDER BY c.created_at DESC LIMIT $1`,
    [limit],
  );
  return r.rows;
}

export interface KeywordStatRow {
  keyword: string;
  checks: number;
  confirmed: number;
  rejected: number;
  sent: number;
  reported: number;
}

/**
 * Per keyword over the last 14 days: how often the model confirmed or
 * rejected it, and how many alerts with it were reported as false. Keywords
 * are compared case-insensitively.
 */
export async function keywordStats(days = 14): Promise<KeywordStatRow[]> {
  const p = await pool();
  const r = await p.query<KeywordStatRow>(
    `WITH v AS (
       SELECT lower(x->>'keyword') AS keyword, x->>'status' AS status
         FROM alert_ai_checks c, jsonb_array_elements(c.verdicts) x
        WHERE c.ok AND c.kind <> 'update' AND c.created_at > now() - make_interval(days => $1)
     ), d AS (
       SELECT lower(l) AS keyword, count(*)::int AS sent, count(*) FILTER (WHERE reported_at IS NOT NULL)::int AS reported
         FROM alert_deliveries, unnest(labels) l
        WHERE sent_at > now() - make_interval(days => $1)
        GROUP BY 1
     )
     SELECT COALESCE(v.keyword, d.keyword) AS keyword,
            COALESCE(count(v.status), 0)::int AS checks,
            COALESCE(count(*) FILTER (WHERE v.status = 'confirmed'), 0)::int AS confirmed,
            COALESCE(count(*) FILTER (WHERE v.status = 'not_incident'), 0)::int AS rejected,
            COALESCE(max(d.sent), 0)::int AS sent,
            COALESCE(max(d.reported), 0)::int AS reported
       FROM v FULL JOIN d ON d.keyword = v.keyword
      GROUP BY 1
      ORDER BY 2 DESC, 1
      LIMIT 200`,
    [days],
  );
  return r.rows;
}

/** Drop everything older than 30 days (deliveries and checks go with their incident). */
export async function pruneOld(): Promise<void> {
  const p = await pool();
  await p.query(`DELETE FROM alert_incidents WHERE created_at < now() - interval '30 days'`);
  await p.query(`DELETE FROM alert_ai_checks WHERE incident_id IS NULL AND created_at < now() - interval '30 days'`);
}
