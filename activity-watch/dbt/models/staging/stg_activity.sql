with source as (
    select * from {{ source('activity', 'activity') }}
),

normalized as (
    select
        cast(timestamp as timestamp) as timestamp,
        cast(timestamp as date) as activity_date,
        cast(hostname as string) as hostname,
        cast(source as string) as source,
        cast(event_id as int) as event_id,
        cast(duration as double) as duration_seconds,
        cast(app as string) as app,
        cast(title_hash as string) as title_hash,
        cast(title_preview as string) as title_preview,
        cast(afk_status as string) as afk_status
    from source
)

select * from normalized
