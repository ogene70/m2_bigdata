# m2_bigdata Glossary

Canonical language for the course defending the m2_bigdata streaming lakehouse project. Terms are promoted here only when the user demonstrates understanding of them.

## Terms

*(none yet — promote from Candidates below once the user explains them in their own words.)*

## Candidates (not yet promoted)

- **Topic**: Named append-only stream in Redpanda/Kafka; this project has one, `sessions`.
- **Partition**: Unit of parallelism inside a topic; records with the same key go to the same partition.
- **Offset**: Monotonically increasing index of a record within a partition.
- **Consumer group**: Set of consumers sharing a topic; the broker assigns partitions so each is read by one member.
- **Object store / bucket / key**: MinIO's S3 model — a flat namespace of objects, grouped by bucket, addressed by a key path.
- **Parquet**: Columnar on-disk format: column chunks, pages, statistics, compression.
- **Snapshot**: Iceberg's immutable set of files that represents a table version.
- **Hidden partitioning**: Iceberg partition spec applied at write time without a partition column in the data.
- **MERGE (upsert)**: Conditional SQL that inserts/updates/deletes rows — how `iceberg-ingest` deduplicates on `(session_id, decision_node_id)`.
- **Small files problem**: Many tiny files per partition degrade query planning and read performance; solved here by Connect batching + Spark compaction.
- **Trigger**: How often a Structured Streaming micro-batch starts (here: 10 seconds).
- **Checkpoint**: Durable state of a streaming query (offsets + state) enabling exactly-once recovery.
