# Activity Watch

Dashboard skeuomorphique (style Power Rangers) qui suit l'activite du PC
via [ActivityWatch](https://activitywatch.net/) et la propage dans le lakehouse
(MinIO + Iceberg/Nessie + Spark).

## Architecture

```
PC (ActivityWatch)
  -> producer (poll /api/0)
    -> Redpanda topic "activity"
      -> Redpanda Connect (filtre PII: titre masque)
        -> MinIO bucket "activity" (Parquet)
          -> Spark iceberg-ingest-activity
            -> Iceberg analytics.activity
              -> Streamlit dashboard-activity (:4002)
```

Les evenements bruts sont aussi archives dans les buckets MinIO
`aw-watcher-window_NenouX` et `aw-watcher-afk_NenouX`.

## Buckets MinIO

| Bucket | Role |
|---|---|
| `aw-watcher-window_NenouX` | Archive brute des evenements de fenetre |
| `aw-watcher-afk_NenouX` | Archive brute des evenements AFK |
| `activity` | Lakehouse (Parquet) consomme par Spark |

## Table Iceberg

`analytics.activity` :
| Colonne | Type |
|---|---|
| timestamp | timestamp |
| hostname | string |
| source | string |
| event_id | int |
| duration | double |
| app | string |
| title_hash | string (SHA-256, PII masquee) |
| title_preview | string (tronque) |
| afk_status | string |

## Lancement

```bash
docker compose up -d
```

Dashboard : http://localhost:4002

## Transformations dbt

Le projet dbt dédié est dans `activity-watch/dbt/`. Il lit `analytics.activity`
et produit les modèles `daily_app_usage`, `window_usage` et `daily_afk_summary`.
L'extension VS Code Power User for dbt est configurée pour ouvrir ce projet dans
le service Docker `dbt` via **Dev Containers: Reopen in Container**.

## Tests

```bash
cd activity-watch
python -m pytest tests/
```
