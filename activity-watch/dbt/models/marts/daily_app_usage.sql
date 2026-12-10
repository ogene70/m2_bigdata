{{ config(materialized='table') }}

select
    activity_date,
    hostname,
    app,
    count(*) as event_count,
    count(distinct title_hash) as distinct_window_count,
    sum(coalesce(duration_seconds, 0.0)) as total_duration_seconds,
    max(timestamp) as last_seen_at
from {{ ref('stg_activity') }}
where source like 'aw-watcher-window%'
  and app is not null
group by activity_date, hostname, app
