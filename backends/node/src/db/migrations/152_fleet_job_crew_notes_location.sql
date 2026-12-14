-- 152_fleet_job_crew_notes_location.sql
--
-- Coordinator tools for fleet jobs:
--  * assign_kind: when a coordinator assigns a job to several drivers, either
--    'first' (the first of them to accept takes it) or 'all' (every one who
--    accepts is on the job, e.g. several trucks). Broadcast jobs stay 'first'.
--  * a location (pin and/or address) a coordinator can set on a job.
--  * job notes, pushed to the job's drivers and shown on their dashboard.
--  * an offer can be 'done': one driver finished their part of an 'all' job
--    while others are still on it.

ALTER TABLE fleet_jobs ADD COLUMN IF NOT EXISTS assign_kind TEXT NOT NULL DEFAULT 'first';
ALTER TABLE fleet_jobs DROP CONSTRAINT IF EXISTS fleet_jobs_assign_kind_check;
ALTER TABLE fleet_jobs ADD CONSTRAINT fleet_jobs_assign_kind_check CHECK (assign_kind IN ('first', 'all'));
ALTER TABLE fleet_jobs ADD COLUMN IF NOT EXISTS location_lat DOUBLE PRECISION;
ALTER TABLE fleet_jobs ADD COLUMN IF NOT EXISTS location_lng DOUBLE PRECISION;
ALTER TABLE fleet_jobs ADD COLUMN IF NOT EXISTS location_address TEXT NOT NULL DEFAULT '';

ALTER TABLE fleet_job_offers DROP CONSTRAINT IF EXISTS fleet_job_offers_status_check;
ALTER TABLE fleet_job_offers ADD CONSTRAINT fleet_job_offers_status_check
  CHECK (status IN ('sent', 'accepted', 'declined', 'withdrawn', 'done'));

CREATE TABLE IF NOT EXISTS fleet_job_notes (
  id         BIGSERIAL PRIMARY KEY,
  job_id     BIGINT NOT NULL REFERENCES fleet_jobs (id) ON DELETE CASCADE,
  author     TEXT,
  text       TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS fleet_job_notes_job_idx ON fleet_job_notes (job_id, created_at);
