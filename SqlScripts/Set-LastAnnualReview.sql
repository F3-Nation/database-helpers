-- ============================================================
-- Set-LastAnnualReview.sql
--
-- Help / Usage
--
-- This script finds every org, location, and event that has no
-- last_annual_review and sets it to the date the record was
-- created. Rows that already have a review date are not touched.
-- Inactive records are included.
--
-- Dry run is the default: it makes the updates, shows the results,
-- then rolls everything back.
--
-- Examples:
--
--    Dry run (rolls back changes):
--    psql service=staging -f SqlScripts/Set-LastAnnualReview.sql
--
--    Commit changes:
--    psql service=staging -f SqlScripts/Set-LastAnnualReview.sql -v commit=true
--
-- Side effects of existing database triggers (commit runs):
--
--    - `updated` is set to the current time on every changed row.
--    - Each changed row gets an audit history entry, with
--      changed_via = 'Set-LastAnnualReview.sql'.
--
-- ============================================================

\set ON_ERROR_STOP on
\set QUIET on
\pset footer off
\pset pager off

------------------------------------------------------------
-- Set execution mode
------------------------------------------------------------
\if :{?commit}
\else
  \set commit false
\endif

SELECT current_database() AS database
\gset

\echo
\echo 'Database: ':database
\if :commit
  \echo 'Execution mode: COMMIT (changes will be permanent)'
\else
  \echo 'Execution mode: DRY RUN (ROLLBACK only)'
\endif

------------------------------------------------------------
-- Start transaction
------------------------------------------------------------
BEGIN;

-- Give up rather than wait behind another session's lock
SET LOCAL lock_timeout = '5s';

-- Label these changes in the audit history
SELECT set_config('app.source', 'Set-LastAnnualReview.sql', true) AS _source
\gset

------------------------------------------------------------
-- Preview
------------------------------------------------------------
\echo
\echo 'BEFORE: records with no last_annual_review'

SELECT 'orgs' AS table_name,
       COUNT(*) AS missing,
       COUNT(*) FILTER (WHERE is_active) AS missing_active,
       MIN(created)::date AS earliest_created,
       MAX(created)::date AS latest_created
FROM public.orgs WHERE last_annual_review IS NULL
UNION ALL
SELECT 'locations', COUNT(*), COUNT(*) FILTER (WHERE is_active),
       MIN(created)::date, MAX(created)::date
FROM public.locations WHERE last_annual_review IS NULL
UNION ALL
SELECT 'events', COUNT(*), COUNT(*) FILTER (WHERE is_active),
       MIN(created)::date, MAX(created)::date
FROM public.events WHERE last_annual_review IS NULL;

------------------------------------------------------------
-- Apply updates
------------------------------------------------------------
UPDATE public.orgs
SET last_annual_review = created::date
WHERE last_annual_review IS NULL;
\set orgs_updated :ROW_COUNT

UPDATE public.locations
SET last_annual_review = created::date
WHERE last_annual_review IS NULL;
\set locations_updated :ROW_COUNT

UPDATE public.events
SET last_annual_review = created::date
WHERE last_annual_review IS NULL;
\set events_updated :ROW_COUNT

------------------------------------------------------------
-- Verify
------------------------------------------------------------
\echo 'AFTER: rows updated, and records still missing a date (should be 0)'

SELECT 'orgs' AS table_name,
       :orgs_updated AS updated,
       (SELECT COUNT(*) FROM public.orgs WHERE last_annual_review IS NULL) AS still_missing
UNION ALL
SELECT 'locations', :locations_updated,
       (SELECT COUNT(*) FROM public.locations WHERE last_annual_review IS NULL)
UNION ALL
SELECT 'events', :events_updated,
       (SELECT COUNT(*) FROM public.events WHERE last_annual_review IS NULL);

------------------------------------------------------------
-- Commit or rollback
------------------------------------------------------------
\if :commit
  COMMIT;
  \echo 'Changes have been committed.'
\else
  ROLLBACK;
  \echo 'Dry run complete. All changes rolled back.'
  \echo 'To commit, rerun the script with: -v commit=true'
\endif
