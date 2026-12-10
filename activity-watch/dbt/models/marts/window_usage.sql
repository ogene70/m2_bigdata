{{ config(materialized='table') }}

select
    hostname,
    app,
    title_hash,
    title_preview,
    count(*) as event_count,
    sum(coalesce(duration_seconds, 0.0)) as total_duration_seconds,
    min(timestamp) as first_seen_at,
    max(timestamp) as last_seen_at
from {{ ref('stg_activity') }}
where source like 'aw-watcher-window%'
  and app is not null
group by hostname, app, title_hash, title_preview
