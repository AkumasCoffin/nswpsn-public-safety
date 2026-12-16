-- 155_rf_node_role.sql
--
-- One RF Node role for every receiver kind. feeder:radio, feeder:pager and
-- feeder:adsb become feeder:rf, so an accepted operator can add a radio (PSN),
-- pager or ADS-B node without another approval. Poll nodes (no radio) get
-- their own role, feeder:poller; they were gated on feeder:adsb until now, so
-- every feeder:adsb holder gets it too and nobody loses a node they run.
--
-- Pre-059 names (radio_contributor, pager_contributor) are folded in as well,
-- in case a row was never rewritten. The old rows are then removed. The
-- backend still reads the old names (MERGED_ROLES in services/auth/roles.ts),
-- so access holds between deploy and this migration.

INSERT INTO user_roles (user_id, role, granted_by)
  SELECT DISTINCT user_id, 'feeder:rf', 'migration-155'
    FROM user_roles
   WHERE role IN ('feeder:radio', 'feeder:pager', 'feeder:adsb',
                  'radio_contributor', 'pager_contributor')
ON CONFLICT (user_id, role) DO NOTHING;

INSERT INTO user_roles (user_id, role, granted_by)
  SELECT DISTINCT user_id, 'feeder:poller', 'migration-155'
    FROM user_roles
   WHERE role = 'feeder:adsb'
ON CONFLICT (user_id, role) DO NOTHING;

DELETE FROM user_roles
 WHERE role IN ('feeder:radio', 'feeder:pager', 'feeder:adsb',
                'radio_contributor', 'pager_contributor');
