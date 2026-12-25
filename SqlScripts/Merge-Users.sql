-- ============================================================
-- Merge-Users.sql
--
-- Help / Usage
--
-- This script consolidates user records by taking one or more
-- `old_emails` and a single `new_email`, then remaps/deletes
-- related rows (slack_users, roles, permissions, etc.) to the
-- `new_email` user.
--
-- Examples:
--
--    Pass a comma-separated list of emails. The script will
--    convert it into an array and use `= ANY(array)` in queries.
--
--    psql service=staging -f SqlScripts/Merge-Users.sql \
--      -v new_email='bob@gmail.com' \
--      -v old_emails='bob@yahoo.com,bob@msn.com'
--
--    psql service=staging -f SqlScripts/Merge-Users.sql \
--      -v new_email='bob@gmail.com' \
--      -v old_emails='bob@yahoo.com'
--
-- Output:
--
--    A MERGE SUMMARY is always printed before any changes are
--    made. For every category (profile, attendance, roles,
--    positions, achievements, API keys, Slack links, sign-ins,
--    expansions) it lists what the kept account already has,
--    what moves over from the old account(s), and what is left
--    behind and deleted, then flags anything that will be lost
--    or will make the merge fail. It is plain text meant to be
--    copied and sent to the user for confirmation.
--
--    Dry runs show only the summary plus a final validation line.
--    Add -v verbose=true to also see the detailed per-table output.
--    Commit runs (-v commit=true) always show the detailed output.
--
-- ============================================================

\set ON_ERROR_STOP on
\set QUIET on
\pset footer off
\pset pager off

------------------------------------------------------------
-- Check for required inputs
------------------------------------------------------------
\set _missing false

\if :{?old_emails}
\else
  \echo 'ERROR: Missing required variable old_emails'
  \set _missing true
\endif

\if :{?new_email}
\else
  \echo 'ERROR: Missing required variable new_email'
  \set _missing true
\endif

\if :_missing
  \echo
  \echo 'Usage:'
  \echo '  psql ... -v old_emails=''a@x.com,b@y.com'' -v new_email=''c@z.com'''
  \quit
\endif

------------------------------------------------------------
-- Set execution mode
------------------------------------------------------------
\if :{?commit}
\else
  \set commit false
\endif

-- Detailed output: always on for commit runs, opt-in for dry runs
\if :commit
  \set verbose true
\elif :{?verbose}
\else
  \set verbose false
\endif

\echo 'Execution mode:'
\if :commit
  \echo ' COMMIT (changes will be permanent)'
\else
  \echo ' DRY RUN (ROLLBACK only)'
  \echo
  \echo 'To commit, use: psql ... -v commit=true'
  \if :verbose
  \else
    \echo 'For detailed output, use: psql ... -v verbose=true'
  \endif
\endif

------------------------------------------------------------
-- Echo inputs and environment
------------------------------------------------------------
\if :verbose
\echo
\echo '==================================================='
\echo 'Inputs:'

SELECT
    current_database()          AS database,
    :'old_emails'          AS old_emails,
    :'new_email'                AS new_email;
\endif

------------------------------------------------------------
-- Fetch User records for old emails
------------------------------------------------------------

SELECT ARRAY(
  SELECT lower(trim(email_text))
  FROM unnest(string_to_array(:'old_emails', ',')) AS email_text
) AS normalized_old_email_array
\gset

SELECT lower(trim(:'new_email')) AS normalized_new_email
\gset

SELECT array_length(string_to_array(:'old_emails', ','), 1) AS old_email_input_count
\gset

SELECT COUNT(*) AS old_user_match_count
FROM users
WHERE lower(email) = ANY (:'normalized_old_email_array')
\gset

SELECT
  (array_length(string_to_array(:'old_emails', ','), 1)
   = COUNT(*)) AS email_match_ok
FROM users
WHERE lower(email) = ANY (:'normalized_old_email_array')
\gset

\if :email_match_ok
\else
  \echo 'ERROR: Mismatch between old emails input and users found.'
  \echo '  Old emails input : ':old_email_input_count
  \echo '  Users found count  : ':old_user_match_count
  \quit
\endif

SELECT array_agg(id) AS old_user_ids
FROM users
WHERE lower(email) = ANY (:'normalized_old_email_array')
\gset

SELECT array_agg(email ORDER BY id) AS matched_old_emails
FROM users
WHERE lower(email) = ANY (:'normalized_old_email_array')
\gset

------------------------------------------------------------
-- Fetch User record for new email (must be exactly one row)
------------------------------------------------------------

SELECT COUNT(*)=1 AS one_new_user_found
FROM users
WHERE lower(email) = :'normalized_new_email'
\gset

SELECT COUNT(*) AS new_user_count
FROM users
WHERE lower(email) = :'normalized_new_email'
\gset

\if :one_new_user_found
\else
  \echo 'ERROR: Expected exactly 1 user for new_email = ' :new_email
  \echo '       Found ' :new_user_count
  \quit
\endif

SELECT id AS new_user_id
FROM users
WHERE lower(email) = :'normalized_new_email'
\gset

SELECT email AS matched_new_email
FROM users
WHERE lower(email) = :'normalized_new_email'
\gset

-- The kept account must not also be one of the old accounts (emails match
-- case-insensitively, so 'Bob@x.com' and 'bob@x.com' are the same account)
SELECT :new_user_id = ANY (:'old_user_ids'::int[]) AS new_user_in_old_list
\gset

\if :new_user_in_old_list
  \echo 'ERROR: new_email ':matched_new_email' is also in old_emails (emails match case-insensitively).'
  \echo '       Remove it from old_emails and rerun. Nothing was changed.'
  \quit
\endif

\if :verbose
\echo 'Matched old emails: ':matched_old_emails

\echo 'Matched new email: ':matched_new_email

\echo 'Found user IDs to merge: ':old_user_ids' -> ':new_user_id
\endif

------------------------------------------------------------
-- Merge summary (READ-ONLY, computed before any changes)
--
-- For every category this shows:
--   * what the kept account ALREADY has (unchanged)
--   * what is MOVING over from the old account(s)
--   * what is LEFT BEHIND on the old account(s) and DELETED
--
-- It mirrors the match rules used by the changes below so it can
-- be sent to the user for confirmation. The expected counts
-- captured here are compared against the actual results at the end.
--
-- The _merge_* temp tables/views only snapshot existing data; they
-- live for this psql session and are dropped when it ends.
------------------------------------------------------------

------------------------------------------------------------
-- Summary snapshots
------------------------------------------------------------

-- Org label: "Region > AO" for AOs, "Name (type)" for everything else
CREATE TEMP VIEW _merge_org AS
SELECT o.id,
       CASE WHEN o.org_type::text = 'ao' AND p.name IS NOT NULL
            THEN p.name || ' > ' || o.name
            ELSE COALESCE(o.name, '?') || ' (' || COALESCE(o.org_type::text, '?') || ')'
       END AS label
FROM orgs o
LEFT JOIN orgs p ON p.id = o.parent_id;

-- "[from old@email]" tag, only needed when merging more than one old account
CREATE TEMP VIEW _merge_src AS
SELECT u.id AS user_id,
       CASE WHEN :old_user_match_count > 1 THEN '  [from ' || u.email || ']' ELSE '' END AS tag
FROM users u
WHERE u.id = ANY (:'old_user_ids'::int[]);

-- Profile fields, one row per field per account
CREATE TEMP VIEW _merge_profile AS
SELECT u.id AS user_id, f.ord, f.field, f.val, f.lossable
FROM users u
LEFT JOIN orgs r ON r.id = u.home_region_id
CROSS JOIN LATERAL (VALUES
  ( 1, 'User ID',           u.id::text,                              false),
  ( 2, 'Email',             u.email::text,                           false),
  ( 3, 'F3 name',           NULLIF(trim(u.f3_name), ''),             true),
  ( 4, 'First name',        NULLIF(trim(u.first_name), ''),          true),
  ( 5, 'Last name',         NULLIF(trim(u.last_name), ''),           true),
  ( 6, 'Phone',             NULLIF(trim(u.phone), ''),               true),
  ( 7, 'Home region',       r.name || ' (org ' || r.id || ')',       true),
  ( 8, 'Status',            u.status::text,                          false),
  ( 9, 'Avatar',            NULLIF(trim(u.avatar_url), ''),          true),
  (10, 'Emergency contact', NULLIF(trim(u.emergency_contact), ''),   true),
  (11, 'Emergency phone',   NULLIF(trim(u.emergency_phone), ''),     true),
  (12, 'Emergency notes',   NULLIF(trim(u.emergency_notes), ''),     true),
  (13, 'Email verified',    to_char(u.email_verified, 'YYYY-MM-DD'), false),
  (14, 'Created',           to_char(u.created, 'YYYY-MM-DD'),        false),
  (15, 'Last updated',      to_char(u.updated, 'YYYY-MM-DD'),        false)
) f(ord, field, val, lossable)
WHERE u.id = :new_user_id OR u.id = ANY (:'old_user_ids'::int[]);

-- Attendance plan (LIVE view: the summary snapshots it, and the attendance
-- step below re-reads it inside the transaction so both use the same rules).
--
-- A "slot" is one event + planned/attended flag (attendance is unique on
-- user_id, is_planned, event_instance_id). Credit rank: Q 2 > Co-Q 1 > PAX 0,
-- taken from attendance.attendance_type. Per slot:
--   kept    = the kept account's record. upgrade = an old record in the same
--             slot has higher credit, which is copied onto this record.
--   moving  = the kept account has no record in the slot: the old record with
--             the most credit moves over (ties: lowest id).
--   deleted = every other old record. Its credit is already on the kept
--             account, is copied onto it (upgrade), or moves with another
--             old account's record - nothing is lost.
CREATE TEMP VIEW _merge_att_live AS
SELECT y.*,
       CASE WHEN y.on_kept                                 THEN 'kept'
            WHEN y.slot_kept_id IS NULL AND y.id = y.best_id THEN 'moving'
            ELSE 'deleted' END                                        AS fate,
       (y.on_kept AND COALESCE(y.best_old_rank > y.type_rank, false)) AS upgrade
FROM (
  SELECT x.*,
         MAX(x.id)        FILTER (WHERE x.on_kept)     OVER slot AS slot_kept_id,
         MAX(x.type_rank) FILTER (WHERE x.on_kept)     OVER slot AS slot_kept_rank,
         MAX(x.type_rank) FILTER (WHERE NOT x.on_kept) OVER slot AS best_old_rank,
         first_value(x.id) OVER (PARTITION BY x.event_instance_id, x.is_planned, x.on_kept
                                 ORDER BY x.type_rank DESC, x.id)  AS best_id
  FROM (
    SELECT a.id, a.user_id, (a.user_id = :new_user_id) AS on_kept,
           a.event_instance_id, a.is_planned,
           CASE a.attendance_type::text WHEN 'q' THEN 2 WHEN 'co_q' THEN 1 ELSE 0 END AS type_rank
    FROM attendance a
    WHERE a.user_id = :new_user_id OR a.user_id = ANY (:'old_user_ids'::int[])
  ) x
  WINDOW slot AS (PARTITION BY x.event_instance_id, x.is_planned)
) y;

-- Snapshot of the plan, with event details, taken before any changes
CREATE TEMP TABLE _merge_att AS
SELECT l.*,
       CASE l.type_rank     WHEN 2 THEN 'Q' WHEN 1 THEN 'Co-Q' ELSE 'PAX' END AS att_type,
       CASE l.best_old_rank WHEN 2 THEN 'Q' WHEN 1 THEN 'Co-Q' ELSE 'PAX' END AS upgrade_type,
       CASE WHEN l.fate <> 'deleted'                   THEN NULL
            WHEN l.slot_kept_id IS NULL                THEN 'another old account''s record for the event moves over'
            WHEN l.type_rank > l.slot_kept_rank        THEN 'its Q/Co-Q credit is copied onto the kept account''s record'
            ELSE 'the kept account already has the same or more credit' END    AS reason,
       ei.start_date,
       ei.org_id,
       NULLIF(trim(ei.name), '') AS event_name
FROM _merge_att_live l
LEFT JOIN event_instances ei ON ei.id = l.event_instance_id;

-- Attendance totals per fate, and per fate + AO (+ source account)
CREATE TEMP VIEW _merge_att_sum AS
SELECT r.fate, r.is_total, r.n,
       COALESCE(g.label, '(unknown AO)') || COALESCE(s.tag, '') AS label,
       r.n || ' record(s): ' || r.n_att || ' attended'
       || COALESCE(' (' || NULLIF(concat_ws(', ',
              CASE WHEN r.n_q   > 0 THEN r.n_q   || ' as Q'    END,
              CASE WHEN r.n_coq > 0 THEN r.n_coq || ' as Co-Q' END), '') || ')', '')
       || ', ' || r.n_plan || ' planned'
       || COALESCE(' (' || NULLIF(concat_ws(', ',
              CASE WHEN r.n_pq   > 0 THEN r.n_pq   || ' as Q'    END,
              CASE WHEN r.n_pcoq > 0 THEN r.n_pcoq || ' as Co-Q' END), '') || ')', '')
       || ' | ' || COALESCE(r.d1::text, '?')
       || CASE WHEN r.d2 IS DISTINCT FROM r.d1 THEN ' to ' || COALESCE(r.d2::text, '?') ELSE '' END AS descr
FROM (
  SELECT fate, org_id, user_id,
         GROUPING(org_id, user_id) = 3                                  AS is_total,
         COUNT(*)                                                       AS n,
         COUNT(*) FILTER (WHERE NOT is_planned)                         AS n_att,
         COUNT(*) FILTER (WHERE NOT is_planned AND att_type = 'Q')      AS n_q,
         COUNT(*) FILTER (WHERE NOT is_planned AND att_type = 'Co-Q')   AS n_coq,
         COUNT(*) FILTER (WHERE is_planned)                             AS n_plan,
         COUNT(*) FILTER (WHERE is_planned AND att_type = 'Q')          AS n_pq,
         COUNT(*) FILTER (WHERE is_planned AND att_type = 'Co-Q')       AS n_pcoq,
         MIN(start_date)                                                AS d1,
         MAX(start_date)                                                AS d2
  FROM _merge_att
  GROUP BY GROUPING SETS ((fate), (fate, org_id, user_id))
) r
LEFT JOIN _merge_org g ON g.id = r.org_id
LEFT JOIN _merge_src s ON s.user_id = r.user_id;

-- Kept records that get Q/Co-Q credit copied over from an old record
CREATE TEMP VIEW _merge_att_upgrade AS
SELECT k.start_date,
       '      - ' || COALESCE(k.start_date::text, '?') || '  ' || COALESCE(g.label, '(unknown AO)')
       || COALESCE(' "' || k.event_name || '"', '')
       || E'\n          kept: ' || CASE WHEN k.is_planned THEN 'planned as ' ELSE 'attended as ' END || k.att_type
       || '  ->  ' || CASE WHEN k.is_planned THEN 'planned as ' ELSE 'attended as ' END || k.upgrade_type
       || COALESCE(src.tag, '') AS line
FROM _merge_att k
LEFT JOIN _merge_org g ON g.id = k.org_id
LEFT JOIN LATERAL (
  SELECT s.tag
  FROM _merge_att o
  JOIN _merge_src s ON s.user_id = o.user_id
  WHERE NOT o.on_kept
    AND o.event_instance_id = k.event_instance_id
    AND o.is_planned = k.is_planned
    AND o.type_rank = k.best_old_rank
  ORDER BY o.id
  LIMIT 1
) src ON true
WHERE k.upgrade;

-- List-style categories (sections 3+), with what the merge does to each
CREATE TEMP TABLE _merge_cats (cat int, name text, moving_none text, deleted_none text);
INSERT INTO _merge_cats VALUES
  (3, 'Roles',                   'none', 'none'),
  (4, 'Positions',               'none', 'none'),
  (5, 'Achievements',            'none', 'none'),
  (6, 'API keys',                'none', 'nothing - every API key on the old account(s) moves over'),
  (7, 'Slack links',             'nothing - Slack links are never moved, the old account''s links are removed', 'none'),
  (8, 'Sign-in & connected apps','nothing - sign-ins are never moved; sign in with ' || :'matched_new_email' || ' going forward', 'none'),
  (9, 'Expansion requests',      'nothing - expansion requests are not migrated by this script', 'none');

-- rule: dedupe = moves unless the kept account already has the same match_key (then deleted).
--                If several old accounts have the same match_key, only one copy moves
--                (ordered by label, so the earliest-awarded achievement; then lowest user id)
--                and the other copies are deleted.
--       move   = always moves
--       delete = never moves, the old account's rows are deleted
-- blocker = not cleared by this script and its FK blocks deleting the old account
CREATE TEMP TABLE _merge_items AS
WITH raw (cat, user_id, match_key, rule, label, n, blocker) AS (
  -- Roles
  SELECT 3, ruo.user_id, concat_ws(':', ruo.role_id, ruo.org_id)::text, 'dedupe'::text,
         COALESCE(g.label, '?') || ': ' || COALESCE(r.name::text, '?'), 1::bigint, false
  FROM roles_x_users_x_org ruo
  LEFT JOIN _merge_org g ON g.id = ruo.org_id
  LEFT JOIN roles r ON r.id = ruo.role_id
  WHERE ruo.user_id = :new_user_id OR ruo.user_id = ANY (:'old_user_ids'::int[])
  UNION ALL
  -- Positions
  SELECT 4, pou.user_id, concat_ws(':', pou.position_id, pou.org_id), 'dedupe',
         COALESCE(g.label, '?') || ': ' || COALESCE(p.name::text, '?'), 1, false
  FROM positions_x_orgs_x_users pou
  LEFT JOIN _merge_org g ON g.id = pou.org_id
  LEFT JOIN positions p ON p.id = pou.position_id
  WHERE pou.user_id = :new_user_id OR pou.user_id = ANY (:'old_user_ids'::int[])
  UNION ALL
  -- Achievements
  -- match_key = name + zero-padded year/period + id: unique per award and also sorts naturally
  SELECT 5, axu.user_id,
         concat_ws(':', COALESCE(a.name::text, '?'), lpad((axu.award_year + 1)::text, 5, '0'),
                   lpad((axu.award_period + 1)::text, 4, '0'), axu.achievement_id), 'dedupe',
         COALESCE(a.name::text, '?')
         || CASE WHEN axu.award_year = -1 THEN ''
                 ELSE ' ' || axu.award_year
                      || CASE WHEN axu.award_period = -1 THEN '' ELSE ' period ' || axu.award_period END
            END
         || COALESCE(' - awarded ' || to_char(axu.date_awarded, 'YYYY-MM-DD'), ''), 1, false
  FROM achievements_x_users axu
  LEFT JOIN achievements a ON a.id = axu.achievement_id
  WHERE axu.user_id = :new_user_id OR axu.user_id = ANY (:'old_user_ids'::int[])
  UNION ALL
  -- API keys
  SELECT 6, k.owner_id, NULL, 'move',
         COALESCE(NULLIF(trim(k.name), ''), '(unnamed)')
         || ' - ' || CASE WHEN k.revoked_at IS NOT NULL THEN 'revoked ' || to_char(k.revoked_at, 'YYYY-MM-DD')
                          WHEN k.expires_at < now()   THEN 'expired ' || to_char(k.expires_at, 'YYYY-MM-DD')
                          ELSE 'active' END
         || ', created ' || COALESCE(to_char(k.created, 'YYYY-MM-DD'), '?')
         || ', last used ' || COALESCE(to_char(k.last_used_at, 'YYYY-MM-DD'), 'never'), 1, false
  FROM api_keys k
  WHERE k.owner_id = :new_user_id OR k.owner_id = ANY (:'old_user_ids'::int[])
  UNION ALL
  -- Slack links (match_key = workspace, to spot workspaces only the old account is linked in)
  SELECT 7, su.user_id, su.slack_team_id, 'delete',
         COALESCE(su.user_name::text, '?') || ' in ' || COALESCE(ss.workspace_name::text, su.slack_team_id::text, '?')
         || ' (Slack ID ' || COALESCE(su.slack_id::text, '?')
         || COALESCE(', ' || NULLIF(trim(su.email::text), ''), '')
         || CASE WHEN su.is_admin THEN ', workspace admin' ELSE '' END
         || CASE WHEN su.strava_athlete_id IS NOT NULL THEN ', Strava linked' ELSE '' END
         || ')', 1, false
  FROM slack_users su
  LEFT JOIN slack_spaces ss ON ss.team_id = su.slack_team_id
  WHERE su.user_id = :new_user_id OR su.user_id = ANY (:'old_user_ids'::int[])
  UNION ALL
  -- Sign-in & connected apps
  SELECT 8, user_id, NULL, 'delete', COUNT(*) || ' OAuth authorization code(s)', COUNT(*), false
  FROM auth.oauth_authorization_codes
  WHERE user_id = :new_user_id OR user_id = ANY (:'old_user_ids'::int[]) GROUP BY user_id
  UNION ALL
  SELECT 8, user_id, NULL, 'delete', COUNT(*) || ' OAuth access token(s)', COUNT(*), false
  FROM auth.oauth_access_tokens
  WHERE user_id = :new_user_id OR user_id = ANY (:'old_user_ids'::int[]) GROUP BY user_id
  UNION ALL
  SELECT 8, user_id, NULL, 'delete', COUNT(*) || ' OAuth refresh token(s)', COUNT(*), false
  FROM auth.oauth_refresh_tokens
  WHERE user_id = :new_user_id OR user_id = ANY (:'old_user_ids'::int[]) GROUP BY user_id
  UNION ALL
  SELECT 8, user_id, NULL, 'delete', COUNT(*) || ' app session(s)', COUNT(*), false
  FROM auth_sessions
  WHERE user_id = :new_user_id OR user_id = ANY (:'old_user_ids'::int[]) GROUP BY user_id
  UNION ALL
  SELECT 8, b.f3_user_id, NULL, 'delete',
         'sign-in account ' || COALESCE(b.email, '?')
         || ' (created ' || COALESCE(to_char(b.created_at, 'YYYY-MM-DD'), '?')
         || ', ' || (SELECT COUNT(*) FROM auth.better_auth_session bs WHERE bs.user_id = b.id) || ' session(s))', 1, false
  FROM auth.better_auth_user b
  WHERE b.f3_user_id = :new_user_id OR b.f3_user_id = ANY (:'old_user_ids'::int[])
  UNION ALL
  SELECT 8, user_id, NULL, 'delete',
         COUNT(*) || ' legacy login account(s) (' || string_agg(DISTINCT COALESCE(provider::text, '?'), ', ') || ')', COUNT(*), true
  FROM auth_accounts
  WHERE user_id = :new_user_id OR user_id = ANY (:'old_user_ids'::int[]) GROUP BY user_id
  UNION ALL
  SELECT 8, user_id, NULL, 'delete', 'Strava connection (athlete ' || COALESCE(athlete_id::text, '?') || ')', 1, false
  FROM user_strava_credentials
  WHERE user_id = :new_user_id OR user_id = ANY (:'old_user_ids'::int[])
  UNION ALL
  -- Expansion requests
  SELECT 9, x.user_id, NULL, 'delete',
         COALESCE(e.area::text, '?') || ' - requested ' || COALESCE(to_char(x.request_date, 'YYYY-MM-DD'), '?')
         || COALESCE(' - "' || NULLIF(trim(x.notes), '') || '"', ''), 1, true
  FROM expansions_x_users x
  LEFT JOIN expansions e ON e.id = x.expansion_id
  WHERE x.user_id = :new_user_id OR x.user_id = ANY (:'old_user_ids'::int[])
),
fated AS (
  SELECT r.*,
         r.user_id = :new_user_id                                                 AS on_kept,
         COALESCE(bool_or(r.user_id = :new_user_id) OVER (PARTITION BY r.cat, r.match_key), false) AS kept_has_key,
         row_number() OVER (PARTITION BY r.cat, r.match_key, r.user_id = :new_user_id
                            ORDER BY r.label, r.user_id)                          AS copy_no
  FROM raw r
)
SELECT f.cat, f.user_id, f.label, f.n,
       CASE WHEN f.cat = 5 THEN f.match_key ELSE f.label END                AS sort_key,
       CASE WHEN f.on_kept                              THEN 'kept'
            WHEN f.rule = 'move'                        THEN 'moving'
            WHEN f.rule = 'dedupe' AND NOT f.kept_has_key AND f.copy_no = 1 THEN 'moving'
            ELSE 'deleted' END                                                AS fate,
       (NOT f.on_kept AND f.blocker)                                          AS blocks,
       CASE WHEN f.on_kept THEN '' ELSE COALESCE(s.tag, '') END
       || CASE WHEN f.on_kept THEN ''
               WHEN f.rule = 'dedupe' AND f.kept_has_key
                 THEN '  (kept account already has this - nothing lost)'
               WHEN f.rule = 'dedupe' AND f.copy_no > 1
                 THEN '  (another old account''s copy moves over - nothing lost)'
               WHEN f.blocker
                 THEN '  !! not cleared by this script - deleting the old account will FAIL while this exists'
               WHEN f.cat = 7 AND NOT f.kept_has_key
                 THEN '  (kept account has no Slack link in this workspace)'
               ELSE '' END                                                    AS note
FROM fated f
LEFT JOIN _merge_src s ON s.user_id = f.user_id;

-- Expected results, compared against the actual changes at the end
SELECT
  (SELECT COUNT(*) FROM _merge_att WHERE fate = 'deleted')                  AS exp_att_dup,
  (SELECT COUNT(*) FROM _merge_att WHERE fate = 'moving')                   AS exp_att_move,
  (SELECT COUNT(*) FROM _merge_att WHERE upgrade)                           AS exp_att_upgrade,
  (SELECT COUNT(*) FROM _merge_att WHERE fate = 'kept')                     AS exp_new_attendance_base,
  (SELECT COUNT(*) FROM _merge_items WHERE cat = 3 AND fate IN ('kept', 'moving')) AS exp_new_roles,
  (SELECT COUNT(*) FROM _merge_items WHERE cat = 4 AND fate IN ('kept', 'moving')) AS exp_new_positions,
  (SELECT COUNT(*) FROM _merge_items WHERE cat = 5 AND fate IN ('kept', 'moving')) AS exp_new_achievements,
  (SELECT COUNT(*) FROM _merge_items WHERE cat = 6 AND fate IN ('kept', 'moving')) AS exp_new_api_keys
\gset

------------------------------------------------------------
-- Print the summary
------------------------------------------------------------
\pset format unaligned
\pset tuples_only on

\echo
\echo '==================================================='
\echo 'MERGE SUMMARY  (database: ':DBNAME')'
\echo '==================================================='

\echo 'Account being KEPT:'
SELECT '  - ' || COALESCE(u.f3_name, '(no F3 name)') || ' <' || u.email || '>'
       || ' | name: ' || COALESCE(NULLIF(trim(concat_ws(' ', u.first_name, u.last_name)), ''), '-')
       || ' | home region: ' || COALESCE(r.name, '-')
       || ' | phone: ' || COALESCE(NULLIF(u.phone, ''), '-')
FROM users u
LEFT JOIN orgs r ON r.id = u.home_region_id
WHERE u.id = :new_user_id;

\echo 'Account(s) being merged in, then DELETED:'
SELECT '  - ' || COALESCE(u.f3_name, '(no F3 name)') || ' <' || u.email || '>'
       || ' | name: ' || COALESCE(NULLIF(trim(concat_ws(' ', u.first_name, u.last_name)), ''), '-')
       || ' | home region: ' || COALESCE(r.name, '-')
       || ' | phone: ' || COALESCE(NULLIF(u.phone, ''), '-')
FROM users u
LEFT JOIN orgs r ON r.id = u.home_region_id
WHERE u.id = ANY (:'old_user_ids'::int[])
ORDER BY u.id;

\echo
\echo 'AT A GLANCE'
\echo '  Kept has = already on the kept account (unchanged)'
\echo '  Moving   = moves from the old account(s) to the kept account'
\echo '  Deleted  = left behind on the old account(s) and deleted'
\echo
SELECT string_agg('  ' || rpad(cat, 30) || lpad(k, 10) || lpad(m, 10) || lpad(d, 10), E'\n' ORDER BY ord)
FROM (
  SELECT 0 AS ord, 'Category' AS cat, 'Kept has' AS k, 'Moving' AS m, 'Deleted' AS d
  UNION ALL
  SELECT 1, '1. Profile', '1', '0', :old_user_match_count::text
  UNION ALL
  SELECT 2, '2. Attendance',
         COUNT(*) FILTER (WHERE fate = 'kept')::text,
         COUNT(*) FILTER (WHERE fate = 'moving')::text,
         COUNT(*) FILTER (WHERE fate = 'deleted')::text
  FROM _merge_att
  UNION ALL
  SELECT c.cat, c.cat || '. ' || c.name,
         COALESCE(SUM(i.n) FILTER (WHERE i.fate = 'kept'),    0)::text,
         COALESCE(SUM(i.n) FILTER (WHERE i.fate = 'moving'),  0)::text,
         COALESCE(SUM(i.n) FILTER (WHERE i.fate = 'deleted'), 0)::text
  FROM _merge_cats c
  LEFT JOIN _merge_items i ON i.cat = c.cat
  GROUP BY c.cat, c.name
) t;

-- 1. Profile -----------------------------------------------
\echo
\echo '---------------------------------------------------'
\echo '1. PROFILE'
\echo '---------------------------------------------------'
SELECT '  Already on the kept account (unchanged):' || E'\n'
       || string_agg('    ' || rpad(field || ' ', 20, '.') || ' ' || COALESCE(val, '-'), E'\n' ORDER BY ord)
FROM _merge_profile
WHERE user_id = :new_user_id;

\echo '  Moving over from the old account(s):'
\echo '    nothing - profile fields are never copied; the kept account''s profile stays exactly as shown above'

SELECT '  Left behind and DELETED:' || E'\n' || string_agg(blk, E'\n\n' ORDER BY user_id)
FROM (
  SELECT o.user_id,
         string_agg('    ' || rpad(o.field || ' ', 20, '.') || ' ' || COALESCE(o.val, '-')
                    || CASE WHEN NOT o.lossable OR o.val IS NULL THEN ''
                            WHEN k.val IS NULL THEN '   !! kept account has none - LOST unless copied over by hand'
                            WHEN lower(o.val) IS DISTINCT FROM lower(k.val) THEN '   (differs from kept)'
                            ELSE '' END,
                    E'\n' ORDER BY o.ord) AS blk
  FROM _merge_profile o
  JOIN _merge_profile k ON k.user_id = :new_user_id AND k.ord = o.ord
  WHERE o.user_id <> :new_user_id
  GROUP BY o.user_id
) b;

-- 2. Attendance --------------------------------------------
\echo
\echo '---------------------------------------------------'
\echo '2. ATTENDANCE'
\echo '---------------------------------------------------'
SELECT '  Already on the kept account:' || E'\n'
       || COALESCE((SELECT '    ' || descr FROM _merge_att_sum WHERE fate = 'kept' AND is_total)
                   || E'\n    By AO:\n'
                   || (SELECT string_agg('      - ' || label || ': ' || descr, E'\n' ORDER BY n DESC, label)
                       FROM _merge_att_sum WHERE fate = 'kept' AND NOT is_total),
                   '    none');

SELECT '  Moving over from the old account(s) (no matching kept record: a different event, or attended where' || E'\n'
       || '  the kept account was only planned, or the reverse):' || E'\n'
       || COALESCE((SELECT '    ' || descr FROM _merge_att_sum WHERE fate = 'moving' AND is_total)
                   || E'\n    By AO:\n'
                   || (SELECT string_agg('      - ' || label || ': ' || descr, E'\n' ORDER BY n DESC, label)
                       FROM _merge_att_sum WHERE fate = 'moving' AND NOT is_total),
                   '    none');

SELECT '  Q/Co-Q credit copied onto the kept account''s existing record (old record had more credit):' || E'\n'
       || COALESCE((SELECT '    ' || COUNT(*) || ' record(s)' || E'\n'
                           || string_agg(line, E'\n' ORDER BY start_date, line)
                    FROM _merge_att_upgrade
                    HAVING COUNT(*) > 0),
                   '    none');

SELECT '  Left behind and DELETED (nothing lost - each record''s attendance and Q/Co-Q credit ends up on' || E'\n'
       || '  the kept account):' || E'\n'
       || COALESCE((SELECT '    ' || t.total || ' record(s):'
                           || string_agg(E'\n      ' || r.n || ' - ' || r.reason, '' ORDER BY r.n DESC)
                    FROM (SELECT reason, COUNT(*) AS n FROM _merge_att WHERE fate = 'deleted' GROUP BY reason) r
                    CROSS JOIN (SELECT COUNT(*) FROM _merge_att WHERE fate = 'deleted') t(total)
                    GROUP BY t.total
                    HAVING t.total > 0)
                   || E'\n    By AO:\n'
                   || (SELECT string_agg('      - ' || label || ': ' || descr, E'\n' ORDER BY n DESC, label)
                       FROM _merge_att_sum WHERE fate = 'deleted' AND NOT is_total),
                   '    none');

-- 3+. List-style categories --------------------------------
SELECT string_agg(
         E'\n---------------------------------------------------\n'
         || c.cat || '. ' || upper(c.name) || E'\n'
         || E'---------------------------------------------------\n'
         || E'  Already on the kept account (unchanged):\n'
         || COALESCE(l.kept, '    none') || E'\n'
         || E'  Moving over from the old account(s):\n'
         || COALESCE(l.moving, '    ' || c.moving_none) || E'\n'
         || E'  Left behind and DELETED:\n'
         || COALESCE(l.deleted, '    ' || c.deleted_none),
         E'\n' ORDER BY c.cat)
FROM _merge_cats c
LEFT JOIN LATERAL (
  SELECT string_agg('    - ' || i.label || i.note, E'\n' ORDER BY i.sort_key) FILTER (WHERE i.fate = 'kept')    AS kept,
         string_agg('    - ' || i.label || i.note, E'\n' ORDER BY i.sort_key) FILTER (WHERE i.fate = 'moving')  AS moving,
         string_agg('    - ' || i.label || i.note, E'\n' ORDER BY i.sort_key) FILTER (WHERE i.fate = 'deleted') AS deleted
  FROM _merge_items i
  WHERE i.cat = c.cat
) l ON true;

-- Needs attention ------------------------------------------
\echo
\echo '---------------------------------------------------'
\echo 'NEEDS ATTENTION'
\echo '---------------------------------------------------'
SELECT COALESCE(string_agg('  !! ' || msg, E'\n' ORDER BY ord),
                '  nothing - no data is lost and nothing should block the merge')
FROM (
  SELECT 1 AS ord,
         COUNT(*) || ' profile field(s) exist only on the old account(s) and will be LOST unless copied over by hand (see 1. PROFILE)' AS msg
  FROM _merge_profile o
  JOIN _merge_profile k ON k.user_id = :new_user_id AND k.ord = o.ord
  WHERE o.user_id <> :new_user_id AND o.lossable AND o.val IS NOT NULL AND k.val IS NULL
  HAVING COUNT(*) > 0
  UNION ALL
  SELECT 2 + c.cat, c.name || ': ' || COUNT(*) || ' item(s) will make the merge FAIL (see ' || c.cat || '. ' || upper(c.name) || ')'
  FROM _merge_items i
  JOIN _merge_cats c ON c.cat = i.cat
  WHERE i.blocks
  GROUP BY c.cat, c.name
) x;

\echo '==================================================='
\echo 'END MERGE SUMMARY'
\echo '==================================================='

\pset format aligned
\pset tuples_only off

------------------------------------------------------------
-- Start Transaction
------------------------------------------------------------
\if :verbose
\echo
\echo '==================================================='
\echo 'Starting Transaction'
\endif
BEGIN;

------------------------------------------------------------
-- Delete old slack user
------------------------------------------------------------
\if :verbose
\echo
\echo '==================================================='
\echo 'Deleteing slack users for old user IDs'

SELECT su.user_id, su.user_name, ss.workspace_name
FROM slack_users su
left join slack_spaces ss on su.slack_team_id = ss.team_id
WHERE su.user_id = ANY (:'old_user_ids');
\endif

DELETE FROM slack_users
WHERE user_id = ANY (:'old_user_ids');

SELECT COUNT(*) AS deleted_slack_users
FROM slack_users
WHERE user_id = ANY (:'old_user_ids')
\gset
\if :verbose
\echo 'Deleted slack users count (should be 0): ':deleted_slack_users
\endif

------------------------------------------------------------
-- Update role mappings
------------------------------------------------------------
\if :verbose
\echo
\echo '==================================================='
\echo 'Updating role mappings to new user ID'
\echo

\echo 'Old users(s) role mappings:'
select u.f3_name, o."name" as org, o."org_type" , r."name"
from roles_x_users_x_org ruo
left join orgs o on ruo.org_id = o.id
left join users u on ruo.user_id = u.id
left join roles r on ruo.role_id = r.id
WHERE ruo.user_id = ANY (:'old_user_ids');

\echo 'New user role mappings:'
select u.f3_name, o."name" as org, o."org_type" , r."name"
from roles_x_users_x_org ruo
left join orgs o on ruo.org_id = o.id
left join users u on ruo.user_id = u.id
left join roles r on ruo.role_id = r.id
WHERE ruo.user_id = :'new_user_id';

\echo 'Deleting roles for old users that the new user already has'
\endif
DELETE FROM roles_x_users_x_org ruo_old
WHERE ruo_old.user_id = ANY (:'old_user_ids')
  AND EXISTS (
      SELECT 1
      FROM roles_x_users_x_org ruo_new
      WHERE ruo_new.user_id = :'new_user_id'
        AND ruo_new.role_id = ruo_old.role_id
        AND ruo_new.org_id  = ruo_old.org_id
  );

\if :verbose
\echo 'Deleting roles held by more than one old user (one copy moves)'
\endif
DELETE FROM roles_x_users_x_org d
WHERE d.user_id = ANY (:'old_user_ids'::int[])
  AND EXISTS (
      SELECT 1
      FROM roles_x_users_x_org o
      WHERE o.user_id = ANY (:'old_user_ids'::int[])
        AND o.role_id = d.role_id
        AND o.org_id = d.org_id
        AND o.user_id < d.user_id
  );

\if :verbose
\echo 'Updating remaining roles'
\endif
UPDATE roles_x_users_x_org
SET user_id = :'new_user_id'
WHERE user_id = ANY (:'old_user_ids');

SELECT COUNT(*) AS remaining_old_role_mappings
FROM roles_x_users_x_org
WHERE user_id = ANY (:'old_user_ids')
\gset
\if :verbose
\echo 'Remaining role mappings for old user IDs (should be 0): ':remaining_old_role_mappings
\endif

------------------------------------------------------------
-- Update position mappings
------------------------------------------------------------
\if :verbose
\echo
\echo '==================================================='
\echo 'Updating position mappings to new user ID'

select u.f3_name, o."name" as org, o."org_type" , p."name"
from positions_x_orgs_x_users pou
left join orgs o on pou.org_id = o.id
left join users u on pou.user_id = u.id
left join positions p on pou.position_id = p.id
WHERE pou.user_id = ANY (:'old_user_ids');

\echo 'New user position mappings:'
select u.f3_name, o."name" as org, o."org_type" , p."name"
from positions_x_orgs_x_users pou
left join orgs o on pou.org_id = o.id
left join users u on pou.user_id = u.id
left join positions p on pou.position_id = p.id
WHERE pou.user_id = :'new_user_id';

\echo 'Deleting positions for old users that the new user already has'
\endif
DELETE FROM positions_x_orgs_x_users pou_old
WHERE pou_old.user_id = ANY (:'old_user_ids')
  AND EXISTS (
      SELECT 1
      FROM positions_x_orgs_x_users pou_new
      WHERE pou_new.user_id = :'new_user_id'
        AND pou_new.position_id = pou_old.position_id
        AND pou_new.org_id      = pou_old.org_id
  );

\if :verbose
\echo 'Deleting positions held by more than one old user (one copy moves)'
\endif
DELETE FROM positions_x_orgs_x_users d
WHERE d.user_id = ANY (:'old_user_ids'::int[])
  AND EXISTS (
      SELECT 1
      FROM positions_x_orgs_x_users o
      WHERE o.user_id = ANY (:'old_user_ids'::int[])
        AND o.position_id = d.position_id
        AND o.org_id = d.org_id
        AND o.user_id < d.user_id
  );

\if :verbose
\echo 'Updating remaining positions'
\endif
UPDATE positions_x_orgs_x_users
SET user_id = :'new_user_id'
WHERE user_id = ANY (:'old_user_ids');

SELECT COUNT(*) AS remaining_old_position_mappings
FROM positions_x_orgs_x_users
WHERE user_id = ANY (:'old_user_ids')
\gset
\if :verbose
\echo 'Remaining position mappings for old user IDs (should be 0): ':remaining_old_position_mappings
\endif

------------------------------------------------------------
-- Update achievements
------------------------------------------------------------
\if :verbose
\echo
\echo '==================================================='
\echo 'Updating achievement mappings to new user ID'

\echo 'Old user(s) achievement mappings:'
SELECT u.f3_name, a.name, axu.award_year, axu.award_period, axu.date_awarded
FROM achievements_x_users axu
LEFT JOIN users u ON axu.user_id = u.id
LEFT JOIN achievements a ON axu.achievement_id = a.id
WHERE axu.user_id = ANY (:'old_user_ids');

\echo 'New user achievement mappings:'
SELECT u.f3_name, a.name, axu.award_year, axu.award_period, axu.date_awarded
FROM achievements_x_users axu
LEFT JOIN users u ON axu.user_id = u.id
LEFT JOIN achievements a ON axu.achievement_id = a.id
WHERE axu.user_id = :'new_user_id';

\echo 'Deleting achievements for old users that the new user already has'
\endif
DELETE FROM achievements_x_users axu_old
WHERE axu_old.user_id = ANY (:'old_user_ids')
  AND EXISTS (
      SELECT 1
      FROM achievements_x_users axu_new
      WHERE axu_new.user_id = :'new_user_id'
        AND axu_new.achievement_id = axu_old.achievement_id
        AND axu_new.award_year    = axu_old.award_year
        AND axu_new.award_period  = axu_old.award_period
  );

\if :verbose
\echo 'Deleting achievements (earliest award moves) held by more than one old user (one copy moves)'
\endif
DELETE FROM achievements_x_users d
WHERE d.user_id = ANY (:'old_user_ids'::int[])
  AND EXISTS (
      SELECT 1
      FROM achievements_x_users o
      WHERE o.user_id = ANY (:'old_user_ids'::int[])
        AND o.achievement_id = d.achievement_id
        AND o.award_year = d.award_year
        AND o.award_period = d.award_period
        AND (COALESCE(o.date_awarded::date, '-infinity'::date), o.user_id) < (COALESCE(d.date_awarded::date, '-infinity'::date), d.user_id)
  );

\if :verbose
\echo 'Updating remaining achievements'
\endif
UPDATE achievements_x_users
SET user_id = :'new_user_id'
WHERE user_id = ANY (:'old_user_ids');

SELECT COUNT(*) AS remaining_old_achievement_mappings
FROM achievements_x_users
WHERE user_id = ANY (:'old_user_ids')
\gset
\if :verbose
\echo 'Remaining achievement mappings for old user IDs (should be 0): ':remaining_old_achievement_mappings
\endif

------------------------------------------------------------
-- Update API Keys
------------------------------------------------------------
\if :verbose
\echo
\echo '==================================================='
\echo 'Updating API Keys to new user ID'

select u.f3_name, k."name"
from api_keys k
left join users u on k.owner_id = u.id
WHERE k.owner_id = ANY (:'old_user_ids');
\endif

UPDATE api_keys
SET owner_id = :'new_user_id'
WHERE owner_id = ANY (:'old_user_ids');

SELECT COUNT(*) AS remaining_old_api_keys
FROM api_keys
WHERE owner_id = ANY (:'old_user_ids')
\gset
\if :verbose
\echo 'Remaining API Key mappings for old user IDs (should be 0): ':remaining_old_api_keys
\endif

------------------------------------------------------------
-- Update expansion
------------------------------------------------------------
\if :verbose
\echo
\echo '==================================================='
\echo 'Expansion remapping is not currently implemented. We''re not currently using it.'
\endif

------------------------------------------------------------
-- Update attendance
------------------------------------------------------------
\if :verbose
\echo
\echo '==================================================='
\echo 'Updating attendance to new user ID'
\endif

-- Plan every row with the same rules as the summary (see _merge_att_live)
CREATE TEMP TABLE _merge_att_plan AS
SELECT id, fate, upgrade, best_old_rank FROM _merge_att_live;

-- 1. Delete old records whose attendance/credit is now on the kept account.
--    Done before the upgrade so an old planned Q doesn't collide with the kept
--    record becoming planned Q (attendance_planned_q_event_instance_id_key).
WITH deleted AS (
    DELETE FROM attendance
    WHERE id IN (SELECT id FROM _merge_att_plan WHERE fate = 'deleted')
    RETURNING 1
)
SELECT COUNT(*) AS attendance_deleted
FROM deleted
\gset
\if :verbose
\echo 'Deleted ':attendance_deleted' old attendance record(s) already covered by the kept account.'
\endif

-- 2. Copy better Q/Co-Q credit from an old record onto the kept record in the
--    same slot (attendance.attendance_type holds the type).
WITH upgraded AS (
    UPDATE attendance a
    SET attendance_type = (CASE p.best_old_rank WHEN 2 THEN 'q' ELSE 'co_q' END)::attendance_type
    FROM _merge_att_plan p
    WHERE p.upgrade AND a.id = p.id
    RETURNING 1
)
SELECT COUNT(*) AS attendance_upgraded
FROM upgraded
\gset
\if :verbose
\echo 'Copied Q/Co-Q credit onto ':attendance_upgraded' kept attendance record(s).'
\endif

-- 3. Move the rest
WITH updated AS (
    UPDATE attendance
    SET user_id = :new_user_id
    WHERE id IN (SELECT id FROM _merge_att_plan WHERE fate = 'moving')
    RETURNING 1
)
SELECT COUNT(*) AS attendance_updated
FROM updated
\gset
\if :verbose
\echo 'Updated ':attendance_updated' attendance records to new user ID.'
\endif

-- Every slot (event + planned/attended) any account had must now be on the kept
-- account with at least the best credit any account had there
SELECT COUNT(*) AS attendance_credit_lost
FROM (SELECT event_instance_id, is_planned, MAX(type_rank) AS r
      FROM _merge_att GROUP BY event_instance_id, is_planned) b
LEFT JOIN (SELECT event_instance_id, is_planned, MAX(type_rank) AS r
           FROM _merge_att_live WHERE on_kept GROUP BY event_instance_id, is_planned) k
       USING (event_instance_id, is_planned)
WHERE k.r IS NULL OR k.r < b.r
\gset
\if :verbose
\echo 'Attendance slots missing or with less Q/Co-Q credit on the kept account (should be 0): ':attendance_credit_lost
\endif

SELECT COUNT(*) AS remaining_old_attendance
FROM attendance
WHERE user_id = ANY (:'old_user_ids'::int[])
\gset
\if :verbose
\echo 'Remaining attendance records for old user IDs (should be 0): ':remaining_old_attendance
\endif

------------------------------------------------------------
-- Delete auth schema records for old users
------------------------------------------------------------
\if :verbose
\echo
\echo '==================================================='
\echo 'Deleting auth schema records for old user IDs'

\echo 'Old user(s) auth.oauth_authorization_codes:'
SELECT u.f3_name, c.user_id, c.created_at
FROM auth.oauth_authorization_codes c
LEFT JOIN users u ON c.user_id = u.id
WHERE c.user_id = ANY (:'old_user_ids'::int[]);
\endif

DELETE FROM auth.oauth_authorization_codes
WHERE user_id = ANY (:'old_user_ids'::int[]);

SELECT COUNT(*) AS remaining_oauth_auth_codes
FROM auth.oauth_authorization_codes
WHERE user_id = ANY (:'old_user_ids'::int[])
\gset
\if :verbose
\echo 'Remaining auth.oauth_authorization_codes for old user IDs (should be 0): ':remaining_oauth_auth_codes

\echo 'Old user(s) auth.oauth_access_tokens:'
SELECT u.f3_name, t.user_id, t.created_at
FROM auth.oauth_access_tokens t
LEFT JOIN users u ON t.user_id = u.id
WHERE t.user_id = ANY (:'old_user_ids'::int[]);
\endif

DELETE FROM auth.oauth_access_tokens
WHERE user_id = ANY (:'old_user_ids'::int[]);

SELECT COUNT(*) AS remaining_oauth_access_tokens
FROM auth.oauth_access_tokens
WHERE user_id = ANY (:'old_user_ids'::int[])
\gset
\if :verbose
\echo 'Remaining auth.oauth_access_tokens for old user IDs (should be 0): ':remaining_oauth_access_tokens

\echo 'Old user(s) auth.oauth_refresh_tokens:'
SELECT u.f3_name, t.user_id, t.created_at
FROM auth.oauth_refresh_tokens t
LEFT JOIN users u ON t.user_id = u.id
WHERE t.user_id = ANY (:'old_user_ids'::int[]);
\endif

DELETE FROM auth.oauth_refresh_tokens
WHERE user_id = ANY (:'old_user_ids'::int[]);

SELECT COUNT(*) AS remaining_oauth_refresh_tokens
FROM auth.oauth_refresh_tokens
WHERE user_id = ANY (:'old_user_ids'::int[])
\gset
\if :verbose
\echo 'Remaining auth.oauth_refresh_tokens for old user IDs (should be 0): ':remaining_oauth_refresh_tokens
\endif

------------------------------------------------------------
-- Compare actual changes against the merge summary (READ-ONLY)
------------------------------------------------------------
SELECT
  (:attendance_deleted = :exp_att_dup
   AND :attendance_updated = :exp_att_move
   AND :attendance_upgraded = :exp_att_upgrade
   AND (SELECT COUNT(*) FROM attendance WHERE user_id = :new_user_id)
       = :exp_new_attendance_base + :exp_att_move
   AND (SELECT COUNT(*) FROM roles_x_users_x_org      WHERE user_id = :new_user_id) = :exp_new_roles
   AND (SELECT COUNT(*) FROM positions_x_orgs_x_users WHERE user_id = :new_user_id) = :exp_new_positions
   AND (SELECT COUNT(*) FROM achievements_x_users     WHERE user_id = :new_user_id) = :exp_new_achievements
   AND (SELECT COUNT(*) FROM api_keys                 WHERE owner_id = :new_user_id) = :exp_new_api_keys
  ) AS summary_matches,
  (:deleted_slack_users + :remaining_old_role_mappings + :remaining_old_position_mappings
   + :remaining_old_achievement_mappings + :remaining_old_attendance
   + :remaining_oauth_auth_codes + :remaining_oauth_access_tokens + :remaining_oauth_refresh_tokens
   + (SELECT COUNT(*) FROM api_keys WHERE owner_id = ANY (:'old_user_ids'::int[]))
  ) = 0 AS old_refs_cleared,
  (:attendance_credit_lost = 0) AS attendance_credit_kept
\gset

------------------------------------------------------------
-- Delete old users (same transaction as the merge above)
------------------------------------------------------------
\if :verbose
\echo
\echo '==================================================='
\echo 'Deleting old users'
\endif

SELECT COUNT(*) AS all_users
FROM users
\gset

DELETE FROM users
WHERE id = ANY (:'old_user_ids');

SELECT COUNT(*) AS remaining_old_users
FROM users
WHERE id = ANY (:'old_user_ids')
\gset

SELECT COUNT(*) AS remaining_all_users
FROM users
\gset

SELECT :remaining_old_users = 0 AS old_users_deleted
\gset

\if :verbose
\echo
\echo 'Total users before deletion: ':all_users
\echo 'Total users after deletion: ':remaining_all_users
\echo 'Remaining old users (should be 0): ':remaining_old_users
\echo
\endif

------------------------------------------------------------
-- Validation (READ-ONLY, nothing is committed yet)
------------------------------------------------------------
\echo
\if :commit
  \echo 'Validation:'
\else
  \echo 'Validation (dry run):'
\endif
\if :summary_matches
  \echo '  OK   Actual changes matched the MERGE SUMMARY'
\else
  \echo '  FAIL Actual changes did NOT match the MERGE SUMMARY - rerun with -v verbose=true'
\endif
\if :attendance_credit_kept
  \echo '  OK   All attendance and Q/Co-Q credit from every account ended up on the kept account'
\else
  \echo '  FAIL ':attendance_credit_lost' attendance slot(s) lost attendance or Q/Co-Q credit - rerun with -v verbose=true'
\endif
\if :old_refs_cleared
  \echo '  OK   No references to the old user(s) remained after the merge'
\else
  \echo '  FAIL References to the old user(s) remained - rerun with -v verbose=true'
\endif
\if :old_users_deleted
  \echo '  OK   Old user(s) deleted cleanly (':all_users' -> ':remaining_all_users' users)'
\else
  \echo '  FAIL Old user(s) still present after delete - rerun with -v verbose=true'
\endif
\echo

------------------------------------------------------------
-- Single confirmation: commit everything or roll everything back
------------------------------------------------------------
\if :commit
  \echo '==================================================='
  \echo 'Everything below is in ONE transaction and has NOT been committed yet:'
  \echo '  - Delete slack users listed above'
  \echo '  - Move roles, positions, achievements and API keys listed above'
  \echo '  - Move attendance, copy Q/Co-Q credit onto kept records, and delete old records already covered'
  \echo '  - Delete auth schema records (oauth_authorization_codes, oauth_access_tokens, oauth_refresh_tokens) listed above'
  \echo '  - Delete the old user(s): ':matched_old_emails
  \echo '  (Expansion remapping is NOT implemented)'
  \echo
  \echo 'Review the validation lines above. Any FAIL means you should NOT commit.'
  \echo 'Press ENTER to COMMIT everything, or Ctrl+C to ROLLBACK everything and exit.'
  \prompt confirm
  \echo 'Committing changes.'
  COMMIT;
  \echo 'Merge committed.'
\else
  ROLLBACK;
  \echo 'Dry run complete. All changes rolled back.'
  \echo 'To commit, rerun the script with -v commit=true'
\endif
