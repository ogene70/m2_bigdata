# Activity Watch

Dashboard skeuomorphique (style Power Rangers) qui suit l'activite du PC
via [ActivityWatch](https://activitywatch.net/) et la propage dans le lakehouse
(MinIO + Iceberg/Nessie + Spark).

## Architecture

```mermaid
flowchart LR
    AW["ActivityWatch API"] --> PRODUCER["producer"]
    subgraph bronze["Bronze · arrivée"]
        RP["Redpanda · activity"]
    end
    subgraph silver["Silver · événements nettoyés"]
        CONNECT["Connect · retire le titre"]
        PARQUET["MinIO activity · Parquet"]
        SPARK["Spark · ingestion + déduplication"]
        ACTIVITY[("Iceberg analytics.activity")]
        STG["dbt stg_activity · VIEW"]
        RP --> CONNECT --> PARQUET --> SPARK --> ACTIVITY
        ACTIVITY --> STG
    end
    PRODUCER --> RP
    subgraph gold["Gold · agrégats dbt"]
        APPS[("daily_app_usage")]
        WINDOWS[("window_usage")]
        AFK[("daily_afk_summary")]
        STG --> APPS
        STG --> WINDOWS
        STG --> AFK
    end
    DASH["Dashboard · :4002"]
    APPS --> DASH
    WINDOWS --> DASH
    AFK --> DASH
```

Les couches sont logiques : les tables Iceberg Silver et Gold partagent le
schéma `analytics`. Le dashboard lit uniquement les trois tables Gold; il ne
consulte pas `analytics.activity` ni les fichiers Parquet. Le titre complet
transite dans Redpanda, puis est retiré par Redpanda Connect avant l'écriture
dans MinIO.
L'archivage brut MinIO du producer est désactivé : les noms prévus pour les
buckets `aw-watcher-*` ne respectent pas les règles S3.

## Buckets MinIO

| Bucket | Role |
|---|---|
| `aw-watcher-window_NenouX` | Archive brute prévue, actuellement inactive (nom invalide pour S3) |
| `aw-watcher-afk_NenouX` | Archive brute prévue, actuellement inactive (nom invalide pour S3) |
| `activity` | Zone Silver : Parquet filtré, consommé par Spark |

## Couche Silver : table Iceberg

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

Le dashboard démarre après un `dbt build` réussi et lit uniquement les tables
Gold. Dashboard : http://localhost:4002

## Transformations dbt

Le projet dbt dédié est dans `activity-watch/dbt/`. Il lit la source Silver
`analytics.activity`, la normalise dans `stg_activity`, puis produit les tables
Gold `analytics.daily_app_usage`, `analytics.window_usage` et
`analytics.daily_afk_summary`.
L'extension VS Code Power User for dbt est configurée pour ouvrir ce projet dans
le service Docker `dbt` via **Dev Containers: Reopen in Container**.
Le [flux dbt détaillé](../dbt.md) montre comment ces modèles sont construits.

L'archivage des événements bruts vers les buckets MinIO `aw-watcher-*` est
actuellement désactivé, car ces noms ne sont pas valides selon les règles S3.

## Tests

```bash
cd activity-watch
python -m pytest tests/
```
