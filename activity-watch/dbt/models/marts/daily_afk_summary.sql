{{ config(materialized='table') }}

select
    activity_date,
    hostname,
    afk_status,
    count(*) as event_count,
    sum(coalesce(duration_seconds, 0.0)) as total_duration_seconds
from {{ ref('stg_activity') }}
where source like 'aw-watcher-afk%'
group by activity_date, hostname, afk_status
