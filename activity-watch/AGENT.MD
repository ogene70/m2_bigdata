# Project description

Activity-watcher is a data project (Dashboard) which track all activity on the current computer based on Python language.

## Specifications

This project must:

- Display a list off all datas available in the lakehouse
- Display the top five of software in terms of usage
- Display  the top five of windows opened in term of usage

## Documentation

- documentation path: `../docs/activity-watch`

## Architecture

```mermaid
flowchart TB
Producer((PC)) -.provide data.-> 
App["ActivityWatch(app)"]-..->
StorageSource[(S3:aw-watcher-window_NenouX,aw-watcher-afk_NenouX)] -.push event.-> 
Streaming[Kafka] --> PreFiltering[Redpenda connect] -.filter PII data and store in s3 lakeHouse.-> StorageLakehouse[(s3:parquet)] --> Catalog[Nessie:iceberg format] --> ComputeRequest[Spark] -.push data.->
Visualisation[Streamlit]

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
