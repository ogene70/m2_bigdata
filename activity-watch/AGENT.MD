# Project description

Activity-watcher is a data project (Dashboard) which track all activity on the current computer based on Python language.

## Specifications

This project must:

- Read only the Gold Iceberg tables `analytics.daily_app_usage`,
  `analytics.window_usage`, and `analytics.daily_afk_summary`.
- Display the top five software applications and windows from Gold.
- Display the daily application-usage and AFK summaries from Gold.
- Keep Silver events, MinIO Parquet files, and raw ActivityWatch archives out of
  the dashboard.

## Documentation

- documentation path: `../docs/activity-watch`

## Architecture

```mermaid
flowchart LR
    AW["ActivityWatch API"] --> PRODUCER["Producer"]
    subgraph bronze["Bronze"]
        RP["Redpanda topic activity"]
    end
    subgraph silver["Silver"]
        CONNECT["Redpanda Connect<br/>removes full title"]
        PARQUET["MinIO activity Parquet"]
        SPARK["Spark ingest + dedupe"]
        ACTIVITY[("Iceberg analytics.activity")]
        STG["dbt stg_activity"]
        RP --> CONNECT --> PARQUET --> SPARK --> ACTIVITY --> STG
    end
    PRODUCER --> RP
    subgraph gold["Gold"]
        APPS[("daily_app_usage")]
        WINDOWS[("window_usage")]
        AFK[("daily_afk_summary")]
        STG --> APPS
        STG --> WINDOWS
        STG --> AFK
    end
    APPS --> DASH["Streamlit dashboard"]
    WINDOWS --> DASH
    AFK --> DASH
```

## Rules

**code**

- Always document the project after an update on
- always document the code, each function , to be begginner friendly allways  
- use functionnal programmation
- use external modules or libs as less as possible
- respect thoes paradigms : DRY, SOLID
- allways write test and run them before each push
- never push something without user validation
- allways dockerize
- ask for clarifications when user didn't provide enough data.
