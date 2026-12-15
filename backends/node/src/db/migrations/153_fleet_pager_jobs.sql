-- 153_fleet_pager_jobs.sql
--
-- Fleet jobs from pager messages as well as radio transcripts.
--
-- Fleet presets now come in two kinds (nox chose separate pager presets):
--   radio: keywords + talkgroups, matched against transcripts (as before)
--   pager: capcodes (normalised, no leading zeros) and incident types
--          (upper-case, single-spaced, as pagerTypeKey makes them). Any of the
--          picked values matches within a filter; when both are set a page
--          must match both.
-- Both kinds have their own drivers and feed the same jobs and routing.
--
-- A pager job is one incident for one preset: every page of the same
-- incident (pager incident id) joins that job instead of making another.

ALTER TABLE fleet_presets ADD COLUMN IF NOT EXISTS kind TEXT NOT NULL DEFAULT 'radio';
ALTER TABLE fleet_presets DROP CONSTRAINT IF EXISTS fleet_presets_kind_check;
ALTER TABLE fleet_presets ADD CONSTRAINT fleet_presets_kind_check CHECK (kind IN ('radio', 'pager'));
ALTER TABLE fleet_presets ADD COLUMN IF NOT EXISTS pager_capcodes TEXT[] NOT NULL DEFAULT '{}';
ALTER TABLE fleet_presets ADD COLUMN IF NOT EXISTS pager_types TEXT[] NOT NULL DEFAULT '{}';

ALTER TABLE fleet_jobs ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'radio';
ALTER TABLE fleet_jobs DROP CONSTRAINT IF EXISTS fleet_jobs_source_check;
ALTER TABLE fleet_jobs ADD CONSTRAINT fleet_jobs_source_check CHECK (source IN ('radio', 'pager'));
ALTER TABLE fleet_jobs ADD COLUMN IF NOT EXISTS incident_key TEXT;
ALTER TABLE fleet_jobs ADD COLUMN IF NOT EXISTS pager_type TEXT NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS fleet_jobs_incident_idx ON fleet_jobs (preset_id, incident_key) WHERE incident_key IS NOT NULL;
