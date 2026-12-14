-- 145_fleets.sql
--
-- Fleet accounts for transcript alerts (api/fleetAccounts.ts, services/alerts/fleets.ts). Not the Wire's fleet vehicles (api/fleet.ts).
--
-- A fleet is a company. Its owner applies, staff approve it, the owner then
-- invites coordinators and drivers with single-use links, and staff approve
-- each new member. A fleet has several fleet presets (one per area it
-- covers), each with its own keywords, talkgroups and assigned drivers.
--
-- When a transcript matches a fleet preset a JOB is created. With a fleet
-- coordinator (FC) on duty it goes to the FC to assign; otherwise it is
-- offered to every on-duty driver on that preset and the first to accept gets
-- it. Unanswered jobs are marked missed after the fleet's timeout.
--
-- Also: alert mode 'sustained' (N receptions in 5 minutes) is replaced by
-- 'spike' (busier than the talkgroup's usual rate), which false-triggered less.
-- Existing 'sustained' subscribers move to 'spike'.

ALTER TABLE alert_subscribers DROP CONSTRAINT IF EXISTS alert_subscribers_mode_check;
UPDATE alert_subscribers SET mode = 'spike' WHERE mode = 'sustained';
ALTER TABLE alert_subscribers ADD CONSTRAINT alert_subscribers_mode_check CHECK (mode IN ('any', 'spike'));

CREATE TABLE IF NOT EXISTS fleets (
  id              SERIAL PRIMARY KEY,
  name            TEXT NOT NULL,
  owner_user_id   TEXT NOT NULL,
  status          TEXT NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'approved', 'rejected', 'suspended')),
  job_timeout_min INTEGER NOT NULL DEFAULT 5 CHECK (job_timeout_min BETWEEN 1 AND 120),
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  decided_at      TIMESTAMPTZ,
  decided_by      TEXT
);

-- A person can belong to several fleets and hold several roles in one.
CREATE TABLE IF NOT EXISTS fleet_members (
  fleet_id       INTEGER NOT NULL REFERENCES fleets (id) ON DELETE CASCADE,
  user_id        TEXT NOT NULL,
  is_owner       BOOLEAN NOT NULL DEFAULT false,
  is_coordinator BOOLEAN NOT NULL DEFAULT false,
  is_driver      BOOLEAN NOT NULL DEFAULT false,
  -- pending: waiting for staff. active: in. rejected: staff said no.
  status         TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'active', 'rejected')),
  -- Drivers: off / on (available) / busy. Coordinators: off / on.
  duty           TEXT NOT NULL DEFAULT 'off' CHECK (duty IN ('off', 'on', 'busy')),
  invited_by     TEXT,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  decided_at     TIMESTAMPTZ,
  decided_by     TEXT,
  PRIMARY KEY (fleet_id, user_id)
);
CREATE INDEX IF NOT EXISTS fleet_members_user_idx ON fleet_members (user_id);

-- Single-use invite links. Only a hash of the code is stored.
CREATE TABLE IF NOT EXISTS fleet_invites (
  code_hash      TEXT PRIMARY KEY,
  fleet_id       INTEGER NOT NULL REFERENCES fleets (id) ON DELETE CASCADE,
  is_coordinator BOOLEAN NOT NULL DEFAULT false,
  is_driver      BOOLEAN NOT NULL DEFAULT true,
  note           TEXT NOT NULL DEFAULT '',
  created_by     TEXT NOT NULL,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  expires_at     TIMESTAMPTZ NOT NULL,
  used_by        TEXT,
  used_at        TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS fleet_presets (
  id         SERIAL PRIMARY KEY,
  fleet_id   INTEGER NOT NULL REFERENCES fleets (id) ON DELETE CASCADE,
  name       TEXT NOT NULL,
  enabled    BOOLEAN NOT NULL DEFAULT true,
  mode       TEXT NOT NULL DEFAULT 'any' CHECK (mode IN ('any', 'spike')),
  -- Staff preset keys (alert_presets.key).
  presets    TEXT[] NOT NULL DEFAULT '{}',
  -- [{ "keyword": "...", "exact": false }]
  keywords   JSONB NOT NULL DEFAULT '[]',
  -- TGIDs; empty = every talkgroup.
  talkgroups INTEGER[] NOT NULL DEFAULT '{}',
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS fleet_presets_fleet_idx ON fleet_presets (fleet_id);

CREATE TABLE IF NOT EXISTS fleet_preset_drivers (
  preset_id INTEGER NOT NULL REFERENCES fleet_presets (id) ON DELETE CASCADE,
  user_id   TEXT NOT NULL,
  PRIMARY KEY (preset_id, user_id)
);

CREATE TABLE IF NOT EXISTS fleet_jobs (
  id            BIGSERIAL PRIMARY KEY,
  fleet_id      INTEGER NOT NULL REFERENCES fleets (id) ON DELETE CASCADE,
  preset_id     INTEGER REFERENCES fleet_presets (id) ON DELETE SET NULL,
  preset_name   TEXT NOT NULL,
  talkgroup     INTEGER NOT NULL,
  talkgroup_name TEXT NOT NULL DEFAULT '',
  labels        TEXT[] NOT NULL DEFAULT '{}',
  -- [{ "id": 123, "ts": 1765000000, "text": "..." }]
  receptions    JSONB NOT NULL DEFAULT '[]',
  -- awaiting_fc: waiting for a coordinator to assign it
  -- offered    : offered to one or more drivers
  -- accepted   : a driver took it
  -- missed     : nobody took it in time
  -- cancelled  : an owner or coordinator closed it
  -- done       : the driver finished it
  status        TEXT NOT NULL CHECK (status IN ('awaiting_fc', 'offered', 'accepted', 'missed', 'cancelled', 'done')),
  driver_user_id TEXT,
  -- broadcast: offered to every on-duty driver on the preset
  -- fc       : a coordinator picked the driver
  via           TEXT NOT NULL DEFAULT 'broadcast' CHECK (via IN ('broadcast', 'fc')),
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  expires_at    TIMESTAMPTZ,
  closed_at     TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS fleet_jobs_fleet_idx ON fleet_jobs (fleet_id, created_at DESC);
CREATE INDEX IF NOT EXISTS fleet_jobs_open_idx ON fleet_jobs (expires_at) WHERE status IN ('awaiting_fc', 'offered');

-- One row per driver a job was offered to. The token lets the ntfy Accept /
-- Decline buttons answer without a login; only its hash is stored.
CREATE TABLE IF NOT EXISTS fleet_job_offers (
  job_id       BIGINT NOT NULL REFERENCES fleet_jobs (id) ON DELETE CASCADE,
  user_id      TEXT NOT NULL,
  token_hash   TEXT NOT NULL UNIQUE,
  status       TEXT NOT NULL DEFAULT 'sent' CHECK (status IN ('sent', 'accepted', 'declined', 'withdrawn')),
  sent_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  responded_at TIMESTAMPTZ,
  PRIMARY KEY (job_id, user_id)
);
CREATE INDEX IF NOT EXISTS fleet_job_offers_user_idx ON fleet_job_offers (user_id, sent_at DESC);

CREATE TABLE IF NOT EXISTS fleet_job_events (
  id      BIGSERIAL PRIMARY KEY,
  job_id  BIGINT NOT NULL REFERENCES fleet_jobs (id) ON DELETE CASCADE,
  at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  actor   TEXT,
  kind    TEXT NOT NULL,
  detail  TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS fleet_job_events_job_idx ON fleet_job_events (job_id, at);
