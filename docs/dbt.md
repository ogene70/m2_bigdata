# dbt avec ActivityWatch

dbt organise les transformations entre la table d'événements Iceberg et les
tables analytiques du dashboard. L'architecture distingue trois couches
logiques : **Bronze**, **Silver** et **Gold**.

## Les couches et le flux complet

```mermaid
flowchart LR
    AW["ActivityWatch<br/>API locale"] --> PRODUCER["producer"]

    subgraph bronze["Bronze · flux d'arrivée"]
        RP["Redpanda<br/>topic activity"]
    end
    PRODUCER --> RP

    subgraph silver["Silver · événements filtrés et normalisés"]
        CONNECT["Redpanda Connect<br/>retire le titre complet"]
        PARQUET["MinIO · activity<br/>Parquet"]
        INGEST["Spark<br/>ingestion + déduplication"]
        SOURCE[("Iceberg / Nessie<br/>analytics.activity")]
        STG["stg_activity<br/>VIEW typée"]
        RP --> CONNECT --> PARQUET --> INGEST --> SOURCE
    end

    DBT["Service dbt<br/>dbt build"]
    THRIFT["Spark Thrift<br/>port 10000"]
    SOURCE -->|"source lue"| THRIFT
    DBT -->|"envoie le SQL"| THRIFT
    THRIFT -->|"normalise les types"| STG

    subgraph gold["Gold · modèles analytiques dbt"]
        APPS[("analytics.daily_app_usage")]
        WINDOWS[("analytics.window_usage")]
        AFK[("analytics.daily_afk_summary")]

        STG --> APPS
        STG --> WINDOWS
        STG --> AFK
    end

    DASH["Dashboard ActivityWatch<br/>lit uniquement Gold"]
    APPS --> DASH
    WINDOWS --> DASH
    AFK --> DASH
```

| Couche | Contenu du projet | Rôle |
|---|---|---|
| **Bronze** | Topic Redpanda `activity` | Zone d'arrivée du flux. Le message normalisé contient encore le titre complet. |
| **Silver** | Parquet dans MinIO `activity`, Iceberg `analytics.activity`, vue dbt `stg_activity` | Redpanda Connect retire le titre complet avant l'écriture Parquet; Spark déduplique la table Iceberg et `stg_activity` normalise les types. |
| **Gold** | `analytics.daily_app_usage`, `analytics.window_usage`, `analytics.daily_afk_summary` | Agrégats dbt testés, prêts pour l'analyse et consommés par le dashboard. |

Ce sont des **couches logiques**, pas des schémas Iceberg distincts : les tables
Silver et Gold sont actuellement dans le schéma `analytics`. L'archivage brut
MinIO vers les buckets `aw-watcher-*` est désactivé : leurs noms ne respectent
pas les règles de nommage S3. Il n'existe donc pas d'archive Bronze brute
persistante dans MinIO.

**Règle du dashboard :** il lit exclusivement les trois tables Gold
`analytics.daily_app_usage`, `analytics.window_usage` et
`analytics.daily_afk_summary`. Il ne lit ni `analytics.activity`, ni les
fichiers Parquet, ni les archives brutes.

## Ce que chaque modèle fait

| Modèle | Type | Transformation |
|---|---|---|
| `stg_activity` | Vue (`VIEW`) | Harmonise les types, dérive `activity_date` et renomme `duration` en `duration_seconds`. |
| `daily_app_usage` | Table Iceberg | Additionne la durée et compte les événements par jour, hôte et application. |
| `window_usage` | Table Iceberg | Regroupe les durées par hôte, application et titre de fenêtre masqué. |
| `daily_afk_summary` | Table Iceberg | Additionne les durées par jour, hôte et statut AFK. |

Les modèles sont définis dans `activity-watch/dbt/`. La source est déclarée
dans `models/sources.yml`; les transformations SQL sont dans `models/staging/`
et `models/marts/`.

### Comment dbt connaît l'ordre ?

Dans le SQL, `source('activity', 'activity')` désigne la table d'entrée
`analytics.activity`, tandis que `ref('stg_activity')` désigne un autre modèle
dbt. Ces références forment automatiquement le graphe de dépendances :

```text
source analytics.activity
          |
          v
    stg_activity
       /  |  \
      v   v   v
 daily  window  daily AFK
  apps  usage   summary
```

## Que fait `dbt build` ?

```mermaid
flowchart LR
    READY["Spark Thrift répond<br/>sur :10000"] --> DEPS["dbt deps<br/>installe les packages"]
    DEPS --> BUILD["dbt build"]
    BUILD --> MODELS["Construit les modèles<br/>dans l'ordre des dépendances"]
    MODELS --> TEST["Exécute les tests<br/>de chaque modèle"]
    TEST --> RESULT["Termine : code 0 si tout passe"]
```

Le projet n'a pas de `packages.yml` pour le moment : l'avertissement de
`dbt deps` indiquant qu'aucun package n'a été trouvé est normal. `dbt build`
exécute les modèles dans l'ordre puis leurs tests (par exemple, vérifier que
les identifiants et dates ne sont pas nuls). Les résultats sont écrits dans le
catalogue Iceberg/Nessie, schéma `analytics`.

## Comment les requêtes sont exécutées

Il y a deux chemins distincts : **dbt envoie du SQL à Spark pour construire les
tables Gold**, puis **le dashboard lit ces tables avec PyIceberg**.

### 1. dbt envoie le SQL à Spark

Le profil dbt configure `dbt-spark` avec `method: thrift`, `host:
spark-thrift` et le port `10000`. Pour chaque modèle, dbt remplace les macros
Jinja comme `{{ source(...) }}` et `{{ ref(...) }}`, puis envoie le SQL compilé
au serveur Spark Thrift. Spark exécute la requête et lit ou écrit les tables
Iceberg via le catalogue Nessie.

Par exemple, `models/marts/daily_app_usage.sql` demande à Spark d'agréger les
événements Silver par jour, hôte et application :

```sql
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
```

`ref('stg_activity')` n'est pas envoyé tel quel à Spark : dbt le remplace par
la relation du modèle de staging, `analytics.stg_activity`. Les autres SQL
définissent les agrégations Gold `window_usage` et `daily_afk_summary`.

Pour voir la requête générée :

```bash
docker compose run --rm dbt dbt compile --select daily_app_usage --profiles-dir /usr/app/profiles
```

Le fichier compilé apparaît dans
`activity-watch/dbt/target/compiled/activity_watch/models/marts/daily_app_usage.sql`.
`dbt compile` montre le SQL final; `dbt build` l'exécute et lance ensuite les
tests dbt.

### 2. Le dashboard lit les tables Gold

Le dashboard ne passe **pas** par Spark Thrift et n'envoie pas de requêtes SQL.
`dashboard-activity/gold.py` charge les trois tables avec l'API PyIceberg :

```python
catalog.load_table("analytics.daily_app_usage").scan().to_arrow().to_pandas()
```

Dans les grandes lignes :

1. `load_catalog(...)` contacte Nessie, qui fournit les métadonnées et le
   snapshot Iceberg de la table.
2. `scan()` lit les fichiers de données Parquet correspondant à la table dans
   MinIO, au moyen de PyIceberg et `s3fs`.
3. `to_arrow().to_pandas()` convertit les lignes en tables Arrow puis en
   DataFrames pandas.
4. Streamlit calcule les graphiques et applique les filtres à ces DataFrames.

Actuellement, le dashboard charge **toutes les lignes** des trois tables Gold;
les filtres d'hôte et de date sont appliqués ensuite en mémoire, dans pandas.
Le filtre de date concerne `daily_app_usage` et `daily_afk_summary`.
`window_usage` ne contient pas de date : son top 5 porte donc sur toute la
période disponible. Le catalogue Nessie est mis en cache et les données sont
mises en cache pendant `DASHBOARD_REFRESH_SECONDS` (5 secondes par défaut).

### Deux façons de le lancer

**Lancement habituel avec Docker Compose**

```bash
docker compose up -d
```

Le service `dbt` attend Spark Thrift, lance `dbt deps` puis `dbt build`, et
s'arrête avec un code de sortie indiquant le résultat. Pour le relancer à la
demande :

```bash
./activity-watch/dbt/run.sh
```

Le service `dashboard-activity` attend que le service `dbt` ait réussi : le
dashboard ne démarre donc pas si les tables Gold n'ont pas été construites.

**Développement dans VS Code**

1. Ouvrir le dépôt dans VS Code.
2. Lancer **Dev Containers: Reopen in Container**.
3. Le projet ActivityWatch est monté dans le conteneur `dbt` sous `/usr/app`.
4. L'extension Power User for dbt et l'extension Python sont installées dans
   ce contexte. Le profil utilise `/usr/app/profiles/profiles.yml`.
5. Le conteneur reste actif après son build initial afin que l'extension puisse
   lancer des commandes dbt.

Le Dev Container ajoute cet environnement de développement sans changer le
comportement normal, ponctuel, du service `dbt` avec `docker compose up`.

## Commandes utiles

```bash
# Vérifier le profil et la connexion Spark
docker compose run --rm dbt dbt debug --profiles-dir /usr/app/profiles

# Construire les modèles et exécuter leurs tests
docker compose run --rm dbt dbt build --profiles-dir /usr/app/profiles

# Exécuter uniquement les transformations
docker compose run --rm dbt dbt run --profiles-dir /usr/app/profiles

# Exécuter uniquement les tests
docker compose run --rm dbt dbt test --profiles-dir /usr/app/profiles
```

Pour voir la sortie du lancement automatique : `docker compose logs dbt`.

## Confidentialité

Le titre complet transite dans le topic Redpanda `activity`, puis Redpanda
Connect le retire avant l'écriture des Parquet Silver. Les modèles Gold
n'exposent que `title_hash` et `title_preview` tronqué. Le dashboard ne lit que
ces modèles agrégés.
