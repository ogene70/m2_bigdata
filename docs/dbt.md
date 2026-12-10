# dbt transformations

The ActivityWatch dbt project transforms Iceberg table `analytics.activity`.

```text
iceberg.analytics.activity
        |
        v
stg_activity
        |
        +--> daily_app_usage
        +--> window_usage
        +--> daily_afk_summary
```

## Project and services

The project lives in `activity-watch/dbt/`. The `dbt` Compose service builds
this project and connects to Spark Thrift on port `10000`. Spark Thrift uses
local mode so dbt queries do not compete with the streaming jobs for worker
cores.

The Dev Container in `.devcontainer/` installs Power User for dbt and the
Python extension into the `dbt` service. In VS Code, open the repository and
run **Dev Containers: Reopen in Container**. The project is mounted at
`/usr/app`; dbt uses `/usr/app/profiles`.

The Dev Container keeps `dbt` alive after the initial build. Regular
`docker compose up -d` retains its one-shot dbt build behavior.

## Models

| Model | Materialization | Purpose |
|---|---|---|
| `stg_activity` | view | Normalizes the `analytics.activity` source |
| `daily_app_usage` | table | Daily duration and event counts by app |
| `window_usage` | table | Aggregates time by app and redacted window title |
| `daily_afk_summary` | table | Daily durations by AFK status |

## Commands

Run the complete build:

```bash
./activity-watch/dbt/run.sh
```

Inspect the project and Spark connection:

```bash
docker compose run --rm dbt dbt debug --profiles-dir /usr/app/profiles
```

Run only transformations:

```bash
docker compose run --rm dbt dbt run --profiles-dir /usr/app/profiles
```

Run only data-quality tests:

```bash
docker compose run --rm dbt dbt test --profiles-dir /usr/app/profiles
```
