-- 147_fleet_assign_mode.sql
--
-- How a fleet's new jobs are routed. 'fc' (the old behaviour): an on-duty
-- coordinator assigns each job, and with none on duty it goes to the preset's
-- on-duty drivers. 'self': every job goes straight to the preset's on-duty
-- drivers and the first to accept takes it, even while a coordinator is on
-- duty. Owners and coordinators switch it on the fleet page.

ALTER TABLE fleets ADD COLUMN IF NOT EXISTS assign_mode TEXT NOT NULL DEFAULT 'fc';
ALTER TABLE fleets DROP CONSTRAINT IF EXISTS fleets_assign_mode_check;
ALTER TABLE fleets ADD CONSTRAINT fleets_assign_mode_check CHECK (assign_mode IN ('fc', 'self'));
