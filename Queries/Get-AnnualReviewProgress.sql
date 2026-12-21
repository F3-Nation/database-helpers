-- Edit settings, then run the whole statement. NULL root = nationwide.
-- Stored review dates already include creation credits, not proof of manual review.
with recursive settings as (
    select null::integer as root_id, true as include_descendants,
           date '2026-01-01' as threshold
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
records as (
    select case when o.org_type in ('ao', 'region') then o.org_type::text
                else 'other' end as kind, o.last_annual_review
    from public.orgs o join eligible e on e.org_id = o.id
    union all
    select 'location', l.last_annual_review
    from public.locations l join eligible e using (org_id)
    where l.is_active
    union all
    select 'event', ev.last_annual_review
    from public.events ev join eligible e using (org_id)
    where ev.is_active
),
counts as (
    select coalesce(kind, 'overall') as kind, count(*) as active,
           count(*) filter (where last_annual_review >= s.threshold) as qualifying
    from records cross join settings s
    group by grouping sets ((), (kind))
)
select statement_timestamp() as as_of, kind, active, qualifying,
       active - qualifying as due,
       round(100.0 * qualifying / nullif(active, 0), 2) as completion_pct
from counts
order by kind <> 'overall', kind;
