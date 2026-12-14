-- 149_fleet_duty_states.sql
--
-- Driver status gets four states: off (Off duty), on (Available), at_job
-- (At job: set when they accept a job, cleared when it is done or
-- cancelled) and busy (Busy: on shift but not taking jobs, set by hand).
-- Only 'on' is offered jobs. Old 'busy' rows were the automatic "on a job"
-- state, so they become 'at_job'.

ALTER TABLE fleet_members DROP CONSTRAINT IF EXISTS fleet_members_duty_check;
UPDATE fleet_members SET duty = 'at_job' WHERE duty = 'busy';
ALTER TABLE fleet_members ADD CONSTRAINT fleet_members_duty_check CHECK (duty IN ('off', 'on', 'at_job', 'busy'));
