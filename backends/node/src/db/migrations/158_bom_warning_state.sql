-- 158_bom_warning_state.sql
--
-- BOM warnings now come from each state's own feeds and are stored with their
-- state. Every one stored before that came from the NSW feed, so say so, or
-- the logs' State filter would hide them.
UPDATE archive_misc_latest
   SET state = 'NSW'
 WHERE source IN ('bom_land', 'bom_marine', 'bom_warning')
   AND state IS NULL;
