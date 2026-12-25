-- ============================================================
-- Get-AnnualReviewEmails.sql
--
-- Returns a Gmail-ready, comma-separated list of email addresses
-- for users associated with regions that have records needing an
-- annual review.
--
-- Usage:
--
--    psql service=prod -f SqlScripts/Get-AnnualReviewEmails.sql \
--      -v scope=leadership
--
--    psql service=prod -f SqlScripts/Get-AnnualReviewEmails.sql \
--      -v scope=leadership -v not_reviewed_since=2026-01-01
--
--    psql service=prod -f SqlScripts/Get-AnnualReviewEmails.sql \
--      -v scope=all -v not_reviewed_since=2026-01-01
--
--    psql service=prod -f SqlScripts/Get-AnnualReviewEmails.sql \
--      -v position_name='Nant’an' -v not_reviewed_since=2026-01-01
--
-- scope=leadership (default):
--   Users with a position or role on the region or one of its AOs.
--
-- scope=all:
--   Leadership users plus users whose home_region_id is the region.
--
-- position_name:
--   Optional. When set, return only users holding that position.
--   This overrides scope. Matching ignores case and punctuation.
--
-- If not_reviewed_since is omitted or empty, every matching region
-- is included. Otherwise, a region is included when its region,
-- descendant AO, event, or location has last_annual_review before
-- the date or has no last_annual_review.
--
-- Output is written to SqlScripts/temp/annual-review-emails.txt and is
-- printed only as a final summary line.
-- ============================================================

\set ON_ERROR_STOP on

\if :{?scope}
\else
  \set scope leadership
\endif

\if :{?position_name}
\else
  \set position_name ''
\endif

\if :{?not_reviewed_since}
\else
  \set not_reviewed_since ''
\endif

\o /dev/null

SELECT CASE
  WHEN lower(:'scope') NOT IN ('leadership', 'all')
  THEN 1 / 0
  ELSE 1
END AS valid_scope;

SELECT CASE
  WHEN NULLIF(:'not_reviewed_since', '') IS NOT NULL
       AND :'not_reviewed_since' !~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'
  THEN 1 / 0
  ELSE 1
END AS valid_review_cutoff;

CREATE TEMP TABLE annual_review_recipients (
  email text PRIMARY KEY
);

WITH RECURSIVE
region_tree(region_id, org_id) AS (
  SELECT id, id
  FROM public.orgs
  WHERE org_type::text = 'region'

  UNION

  SELECT rt.region_id, child.id
  FROM region_tree rt
  JOIN public.orgs child ON child.parent_id = rt.org_id
),
matching_regions AS (
  SELECT DISTINCT rt.region_id
  FROM region_tree rt
  WHERE
    (
      NULLIF(:'not_reviewed_since', '') IS NULL
      OR EXISTS (
        SELECT 1
        FROM public.orgs o
        WHERE o.id = rt.org_id
          AND (
            o.last_annual_review IS NULL
            OR o.last_annual_review < to_date(:'not_reviewed_since', 'YYYY-MM-DD')
          )
      )
      OR EXISTS (
        SELECT 1
        FROM public.locations l
        WHERE l.org_id = rt.org_id
          AND (
            l.last_annual_review IS NULL
            OR l.last_annual_review < to_date(:'not_reviewed_since', 'YYYY-MM-DD')
          )
      )
      OR EXISTS (
        SELECT 1
        FROM public.events e
        WHERE e.org_id = rt.org_id
          AND (
            e.last_annual_review IS NULL
            OR e.last_annual_review < to_date(:'not_reviewed_since', 'YYYY-MM-DD')
          )
      )
    )
),
position_grants AS (
  SELECT DISTINCT pou.user_id, rt.region_id
  FROM public.positions_x_orgs_x_users pou
  JOIN public.positions p ON p.id = pou.position_id
  JOIN region_tree rt ON rt.org_id = pou.org_id
  WHERE p.is_active
),
role_grants AS (
  SELECT DISTINCT ruo.user_id, rt.region_id
  FROM public.roles_x_users_x_org ruo
  JOIN region_tree rt ON rt.org_id = ruo.org_id
)
INSERT INTO annual_review_recipients (email)
SELECT DISTINCT lower(trim(u.email::text))
FROM public.users u
JOIN matching_regions mr
  ON
    (
      NULLIF(:'position_name', '') IS NOT NULL
      AND EXISTS (
        SELECT 1
        FROM public.positions_x_orgs_x_users pou
        JOIN public.positions p ON p.id = pou.position_id
        JOIN region_tree rt ON rt.org_id = pou.org_id
        WHERE pou.user_id = u.id
          AND rt.region_id = mr.region_id
          AND p.is_active
          AND regexp_replace(lower(p.name), '[^[:alnum:]]', '', 'g')
            = regexp_replace(lower(:'position_name'), '[^[:alnum:]]', '', 'g')
      )
    )
    OR (
      NULLIF(:'position_name', '') IS NULL
      AND (
        EXISTS (
          SELECT 1
          FROM position_grants pg
          WHERE pg.user_id = u.id
            AND pg.region_id = mr.region_id
        )
        OR EXISTS (
          SELECT 1
          FROM role_grants rg
          WHERE rg.user_id = u.id
            AND rg.region_id = mr.region_id
        )
        OR (
          lower(:'scope') = 'all'
          AND u.home_region_id = mr.region_id
        )
      )
    )
WHERE u.email IS NOT NULL
  AND btrim(u.email::text) <> ''
  AND u.email::text LIKE '%@%';

SELECT count(*) AS email_count
FROM annual_review_recipients
\gset

\copy (SELECT string_agg(email, ', ' ORDER BY email) FROM annual_review_recipients) TO 'SqlScripts/temp/annual-review-emails.txt' WITH (FORMAT text, HEADER false)
\o
\echo Wrote :email_count emails to SqlScripts/temp/annual-review-emails.txt
