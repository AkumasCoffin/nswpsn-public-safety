-- 148_fleet_jobs_topic.sql
--
-- Fleet jobs get their own ntfy topic per membership, separate from the
-- person's private alerts topic, so personal presets and fleet jobs never
-- share a channel. It is readable with the person's existing ntfy login (the
-- ntfy Android app holds one login per server, so a second login would knock
-- out the first). Created when the member first opens the fleet page with an
-- ntfy login; cleared when they leave or remove their login. Until a member
-- has one they are not offered jobs.

ALTER TABLE fleet_members ADD COLUMN IF NOT EXISTS jobs_topic TEXT UNIQUE;
