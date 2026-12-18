-- 156_alert_ai_incidents.sql
--
-- AI-checked transcript alerts (services/alerts/aiCheck.ts, incidents.ts).
-- When ALERTS_AI_URL is set, a keyword match is no longer pushed straight
-- away: the receptions around it go to a local model (Ollama on our own LXC),
-- and only incidents it confirms are pushed. These tables are the record of
-- that, for the Alerts page ("Recent alerts" and the alert page), fleet job
-- cards and the staff AI view. Rows older than 30 days are pruned by the
-- alert loop.
--
-- All of this is in the MAIN database. The rdio database stays read-only.

-- One row per incident the alert loop opened from a keyword match. An
-- incident stays open until 30 minutes after its last related reception
-- (ALERTS_INCIDENT_OPEN_MIN); later receptions on its talkgroup or from its
-- radio ids update it instead of starting a new one.
CREATE TABLE IF NOT EXISTS alert_incidents (
  id             BIGSERIAL PRIMARY KEY,
  talkgroup      INTEGER NOT NULL,
  talkgroup_name TEXT NOT NULL DEFAULT '',
  -- Radio ids (RIDs) heard on the incident.
  rids           INTEGER[] NOT NULL DEFAULT '{}',
  -- pending: checked, nothing confirmed yet; confirmed: sent;
  -- rejected: the model said it isn't an incident; unverified: sent unchecked
  -- because the model was down.
  status         TEXT NOT NULL DEFAULT 'pending'
                 CHECK (status IN ('pending', 'confirmed', 'rejected', 'unverified')),
  incident_type  TEXT NOT NULL DEFAULT '',
  headline       TEXT NOT NULL DEFAULT '',
  overview       TEXT NOT NULL DEFAULT '',
  -- Only "<name> Control" as actually said on air (RFS). Used for grouping,
  -- never shown as the incident's name.
  control_name   TEXT NOT NULL DEFAULT '',
  -- Detected possible address: {street, cross_street, suburb, landmark}.
  location       JSONB NOT NULL DEFAULT '{}'::jsonb,
  labels         TEXT[] NOT NULL DEFAULT '{}',
  -- [{id, ts, tg, tg_name, rid, text, key, matched}] in time order.
  receptions     JSONB NOT NULL DEFAULT '[]'::jsonb,
  first_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  last_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
  confirmed_at   TIMESTAMPTZ,
  closed_at      TIMESTAMPTZ,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS alert_incidents_created_idx ON alert_incidents (created_at DESC);

-- Who got what. A person or a fleet preset gets at most one alert per
-- incident, then quiet updates.
CREATE TABLE IF NOT EXISTS alert_deliveries (
  id          BIGSERIAL PRIMARY KEY,
  incident_id BIGINT NOT NULL REFERENCES alert_incidents (id) ON DELETE CASCADE,
  -- Personal alerts.
  user_id     TEXT,
  -- Fleet jobs (the job itself is in fleet_jobs).
  fleet_id    BIGINT,
  preset_id   BIGINT,
  job_id      BIGINT,
  labels      TEXT[] NOT NULL DEFAULT '{}',
  kind        TEXT NOT NULL DEFAULT 'alert' CHECK (kind IN ('alert', 'unverified')),
  updates     INTEGER NOT NULL DEFAULT 0,
  -- "Report false detection" button: the token is the credential (it works
  -- from the ntfy app without signing in), only its hash is kept.
  report_hash TEXT,
  reported_at TIMESTAMPTZ,
  sent_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK (user_id IS NOT NULL OR preset_id IS NOT NULL)
);
CREATE INDEX IF NOT EXISTS alert_deliveries_user_idx ON alert_deliveries (user_id, sent_at DESC) WHERE user_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS alert_deliveries_incident_idx ON alert_deliveries (incident_id);
CREATE UNIQUE INDEX IF NOT EXISTS alert_deliveries_report_idx ON alert_deliveries (report_hash) WHERE report_hash IS NOT NULL;

-- Every model check, for the staff AI view and per-keyword stats.
CREATE TABLE IF NOT EXISTS alert_ai_checks (
  id          BIGSERIAL PRIMARY KEY,
  incident_id BIGINT REFERENCES alert_incidents (id) ON DELETE CASCADE,
  kind        TEXT NOT NULL CHECK (kind IN ('new', 'recheck', 'update')),
  ok          BOOLEAN NOT NULL,
  -- [{keyword, status, reason}]; status confirmed|reported|possible|not_incident
  verdicts    JSONB NOT NULL DEFAULT '[]'::jsonb,
  error       TEXT NOT NULL DEFAULT '',
  receptions  INTEGER NOT NULL DEFAULT 0,
  latency_ms  INTEGER NOT NULL DEFAULT 0,
  model       TEXT NOT NULL DEFAULT '',
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS alert_ai_checks_created_idx ON alert_ai_checks (created_at DESC);

-- Fleet jobs made from a confirmed incident carry the model's type and overview.
ALTER TABLE fleet_jobs ADD COLUMN IF NOT EXISTS ai_type TEXT NOT NULL DEFAULT '';
ALTER TABLE fleet_jobs ADD COLUMN IF NOT EXISTS ai_overview TEXT NOT NULL DEFAULT '';
ALTER TABLE fleet_jobs ADD COLUMN IF NOT EXISTS alert_incident_id BIGINT;
