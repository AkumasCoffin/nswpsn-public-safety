-- 151_fleet_notify_missed.sql
--
-- "Missed job" pushes are opt-in per member (owner or coordinator), off by
-- default. Missed jobs always show on the fleet's job board.

ALTER TABLE fleet_members ADD COLUMN IF NOT EXISTS notify_missed BOOLEAN NOT NULL DEFAULT false;
