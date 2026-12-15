-- 154_staff_notices_fleet.sql
--
-- Staff notices to fleet members (Moderation > Notify users > Fleet members):
-- owners, coordinators and/or drivers, of every approved fleet or of one.
-- Only active members are reached. The record keeps which groups and which
-- fleet (NULL = all fleets); like a role send, the membership itself is not
-- kept because it moves.
ALTER TABLE staff_notices DROP CONSTRAINT IF EXISTS staff_notices_audience_check;
ALTER TABLE staff_notices ADD CONSTRAINT staff_notices_audience_check
  CHECK (audience IN ('user', 'users', 'role', 'all', 'fleet'));
ALTER TABLE staff_notices ADD COLUMN IF NOT EXISTS target_fleet_id INTEGER;
ALTER TABLE staff_notices ADD COLUMN IF NOT EXISTS target_fleet_roles TEXT[];
