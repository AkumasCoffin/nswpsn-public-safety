-- 157_alert_updates_toggle.sql
--
-- "Incident updates" switches for AI-checked alerts (services/alerts/incidents.ts).
-- With it off, a person (or a fleet) gets the first alert only, no quiet
-- follow-ups, and the model isn't asked for updates nobody wants.
ALTER TABLE alert_subscribers ADD COLUMN IF NOT EXISTS updates BOOLEAN NOT NULL DEFAULT true;
ALTER TABLE fleets ADD COLUMN IF NOT EXISTS updates BOOLEAN NOT NULL DEFAULT true;
