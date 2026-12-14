-- 150_fleet_members_no_staff_approval.sql
--
-- Only the fleet itself needs staff approval now; people the owner invites
-- join straight away. Anyone still waiting from before is let in.

UPDATE fleet_members SET status = 'active', decided_at = now(), decided_by = invited_by
 WHERE status = 'pending';
