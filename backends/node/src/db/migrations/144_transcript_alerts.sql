-- 144_transcript_alerts.sql
--
-- Per-user transcript keyword alerts, pushed through the self-hosted ntfy
-- server (services/alerts/*, api/alerts.ts). Replaces the single-topic burst
-- notifier (services/rdioIncidentAlerts.ts, removed).
--
-- Gate: role `alerts:ntfy` (or owner). Staff curate the abbreviation list,
-- the presets and the negation settings; each subscriber picks presets, adds
-- their own keywords and limits alerts to the talkgroups for their area.
--
-- All of this is in the MAIN database. The rdio database stays read-only.

-- One row per subscriber. Their ntfy login reads exactly one topic.
-- The ntfy password is never stored here: it is shown once, then reset.
CREATE TABLE IF NOT EXISTS alert_subscribers (
  user_id      TEXT PRIMARY KEY,
  ntfy_user    TEXT NOT NULL UNIQUE,
  topic        TEXT NOT NULL UNIQUE,
  enabled      BOOLEAN NOT NULL DEFAULT true,
  -- any       : first matching reception sends a push
  -- sustained : a match AND a run of receptions on that talkgroup
  mode         TEXT NOT NULL DEFAULT 'any' CHECK (mode IN ('any', 'sustained')),
  presets      TEXT[] NOT NULL DEFAULT '{}',
  -- Talkgroup ids (TGIDs). Empty = every talkgroup.
  talkgroups   INTEGER[] NOT NULL DEFAULT '{}',
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  last_sent_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS alert_keywords (
  user_id    TEXT NOT NULL REFERENCES alert_subscribers (user_id) ON DELETE CASCADE,
  keyword    TEXT NOT NULL,
  -- true: match only this term, without the abbreviation list's equivalents
  exact      BOOLEAN NOT NULL DEFAULT false,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (user_id, keyword)
);

-- Abbreviation / synonym groups: every term in a group matches every other.
CREATE TABLE IF NOT EXISTS alert_vocab (
  id         SERIAL PRIMARY KEY,
  terms      TEXT[] NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_by TEXT
);

CREATE TABLE IF NOT EXISTS alert_presets (
  key         TEXT PRIMARY KEY,
  label       TEXT NOT NULL,
  description TEXT NOT NULL DEFAULT '',
  phrases     TEXT[] NOT NULL,
  sort        INTEGER NOT NULL DEFAULT 0,
  enabled     BOOLEAN NOT NULL DEFAULT true,
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_by  TEXT
);

-- Matcher settings (negators, negation window, cancel phrases) as one JSON row.
CREATE TABLE IF NOT EXISTS alert_settings (
  key        TEXT PRIMARY KEY,
  value      JSONB NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_by TEXT
);

-- ---------------------------------------------------------------------------
-- Starting data. Seeded only into empty tables, so re-running this migration
-- never overwrites what staff have edited since.
-- ---------------------------------------------------------------------------

INSERT INTO alert_vocab (terms, updated_by)
SELECT t.terms, 'migration-144' FROM (VALUES
  (ARRAY['afa', 'automatic fire alarm']),
  (ARRAY['mva', 'mvc', 'motor vehicle accident', 'motor vehicle crash', 'motor vehicle collision', 'car accident', 'car crash', 'vehicle accident', 'vehicle crash', 'road traffic accident']),
  (ARRAY['persons trapped', 'person trapped', 'people trapped', 'entrapment', 'entrapped', 'trapped in vehicle']),
  (ARRAY['vehicle fire', 'car fire', 'car alight', 'vehicle alight', 'car on fire', 'vehicle on fire']),
  (ARRAY['rollover', 'roll over', 'rolled over', 'overturned', 'on its roof']),
  (ARRAY['heavy vehicle', 'semi trailer', 'semitrailer', 'prime mover', 'b double']),
  (ARRAY['pedestrian struck', 'ped struck', 'pedestrian versus car', 'ped versus car', 'pedestrian hit']),
  (ARRAY['tow truck', 'tilt tray', 'tilt tray truck', 'tow operator', 'towie']),
  (ARRAY['road closed', 'road closure', 'road is closed']),
  (ARRAY['gsw', 'gunshot wound']),
  (ARRAY['cpr', 'cardiopulmonary resuscitation']),
  (ARRAY['hazmat', 'hazardous materials', 'hazardous material']),
  (ARRAY['tmc', 'transport management centre', 'transport management center'])
) AS t(terms)
WHERE NOT EXISTS (SELECT 1 FROM alert_vocab);

INSERT INTO alert_presets (key, label, description, phrases, sort, updated_by)
SELECT p.key, p.label, p.description, p.phrases, p.sort, 'migration-144' FROM (VALUES
  ('crash', 'Crash / MVA', 'Vehicle crashes of any kind',
    ARRAY['mva', 'crash', 'collision', 'versus pole', 'versus tree', 'into a pole', 'into a tree', 'off the road', 'left the road', 'head on', 'rear end', 'multi vehicle', 'single vehicle', '2 vehicle', '3 vehicle'], 10),
  ('trapped', 'Persons trapped', 'Someone trapped in a vehicle; recovery usually follows',
    ARRAY['persons trapped', 'extrication', 'extricate', 'extricated', 'heavy rescue'], 20),
  ('vehicle_fire', 'Vehicle fire', 'Car, truck or bus fires',
    ARRAY['vehicle fire', 'truck fire', 'bus fire'], 30),
  ('rollover', 'Rollover', 'A vehicle on its side or roof',
    ARRAY['rollover'], 40),
  ('heavy', 'Heavy vehicle / truck / bus', 'Crashes and incidents involving trucks and buses',
    ARRAY['heavy vehicle', 'truck crash', 'truck rollover', 'bus crash', 'jackknife', 'jackknifed', 'jack knifed', 'lost load', 'load shift'], 50),
  ('tow', 'Tow requested', 'A tow or recovery asked for on air',
    ARRAY['tow truck', 'tow required', 'tow requested', 'need a tow', 'needs a tow', 'vehicle recovery', 'recovery vehicle'], 60),
  ('road_closed', 'Road closed / lanes blocked', 'Closures and blocked lanes',
    ARRAY['road closed', 'lanes closed', 'lane closed', 'lanes blocked', 'lane blocked', 'blocking lanes', 'all lanes', 'traffic control'], 70),
  ('breakdown', 'Breakdown', 'Broken-down or disabled vehicles',
    ARRAY['breakdown', 'broken down', 'broke down', 'disabled vehicle', 'stalled vehicle', 'stationary vehicle'], 80),
  ('pedestrian', 'Pedestrian struck', 'A pedestrian hit by a vehicle',
    ARRAY['pedestrian struck'], 90),
  ('structure_fire', 'Structure fire', 'House and building fires',
    ARRAY['structure fire', 'house fire', 'building fire', 'fully involved', 'well alight'], 100),
  ('afa', 'Automatic fire alarm', 'AFA call-outs',
    ARRAY['afa'], 110)
) AS p(key, label, description, phrases, sort)
WHERE NOT EXISTS (SELECT 1 FROM alert_presets);

INSERT INTO alert_settings (key, value, updated_by)
VALUES (
  'matcher',
  '{"negators": ["no", "not", "nil", "negative", "without", "nothing", "none", "neg", "isnt", "wasnt", "arent", "werent", "dont", "doesnt", "didnt", "never"],
    "negation_window": 3,
    "cancel_phrases": ["false alarm", "disregard", "cancel that", "no longer required", "nothing found", "nothing showing", "no trace"]}'::jsonb,
  'migration-144'
)
ON CONFLICT (key) DO NOTHING;
