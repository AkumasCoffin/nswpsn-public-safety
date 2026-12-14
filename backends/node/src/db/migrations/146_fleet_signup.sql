-- 146_fleet_signup.sql
--
-- Fleet applications come from the signup page ("Register a Fleet") and say
-- how big the company is and where it works, so staff can judge them. The
-- vehicle count is also the starting point for fleet tracking later.

ALTER TABLE fleets ADD COLUMN IF NOT EXISTS vehicle_count INTEGER CHECK (vehicle_count BETWEEN 1 AND 1000);
ALTER TABLE fleets ADD COLUMN IF NOT EXISTS driver_count  INTEGER CHECK (driver_count BETWEEN 1 AND 1000);
ALTER TABLE fleets ADD COLUMN IF NOT EXISTS service_area  TEXT NOT NULL DEFAULT '';
