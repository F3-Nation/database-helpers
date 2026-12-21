-- Requires the installed public.review_activity function and permission to run it.
-- Edit settings, then run the whole statement. NULL root = nationwide.
with recursive settings as (
    select null::integer as root_id, true as include_descendants,
           date '2026-01-01' as threshold,
           timestamptz '2026-12-19 04:39:19Z' as campaign_start,
           statement_timestamp() as as_of
),
-- Walk upward from each active org. Even a direct-only selection must
-- exclude orgs under an inactive parent. Match the dashboard's 20-edge cap.
ancestors as (
    select id as org_id, id, parent_id, is_active, array[id] as path
    from public.orgs
    where is_active

    union all

    select a.org_id, p.id, p.parent_id, p.is_active, a.path || p.id
    from ancestors a
    join public.orgs p on p.id = a.parent_id
    where cardinality(a.path) <= 20 and not p.id = any(a.path)
),
eligible as (
    select a.org_id
    from ancestors a cross join settings s
    group by a.org_id, s.root_id, s.include_descendants
    having bool_and(a.is_active)
       and (s.root_id is null or a.org_id = s.root_id
            or (s.include_descendants and bool_or(a.id = s.root_id)))
),
activity as (
    select s.as_of, s.campaign_start, a.*
    from settings s
    cross join lateral public.review_activity(
        array(select org_id from eligible), s.threshold, s.campaign_start, s.as_of
    ) a
)
-- A partial baseline is not a six-week average. Keep missing weeks NULL.
select as_of, campaign_start, qualifying as campaign_reviews, with_edits,
       round(100.0 * with_edits / nullif(qualifying, 0), 2) as with_edits_pct,
       email_added, logistics, weeks[7] as last_7_days,
       weeks[1:6] as previous_six_oldest_first,
       (select case when count(n) = 6 then round(avg(n), 2) end
        from unnest(weeks[1:6]) as prior(n)) as previous_six_mean,
       capture_missing
from activity;
