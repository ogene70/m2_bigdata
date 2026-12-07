# Defend the m2_bigdata Project Resources

## Knowledge

- [Apache Kafka: Introduction](https://kafka.apache.org/intro)
  Primary source for topics, partitions, offsets, consumer groups, event streaming. Verified 2026-11. Use for: lesson 0003, any jury question on the `sessions` topic semantics.
- [Redpanda Connect documentation](https://docs.redpanda.com/redpanda-connect/)
  Primary source for the declarative pipeline framework used by `redpanda-connect/s3-archive.yaml`. Verified 2026-11. Use for: how a YAML config becomes a working source→sink pipeline without code.
- [Apache Parquet documentation](https://parquet.apache.org/docs/)
  Primary source for columnar format, pages, column chunks, encodings, compression. Verified 2026-11. Use for: lesson 0004, "why Parquet not CSV/JSON" answers.
- [Apache Iceberg documentation](https://iceberg.apache.org/docs/latest/)
  Primary source for tables, snapshots, hidden partitioning, MERGE, time travel. Verified 2026-11. Use for: lesson 0005, the `analytics.sessions` table design.
- [Project Nessie](https://projectnessie.org/)
  Primary source for the Git-like transactional catalog backing Iceberg here. Verified 2026-11. Use for: "why Nessie" — commits, branches, cross-table transactions.
- [Spark Structured Streaming Programming Guide](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html)
  Primary source for triggers, watermarking, output modes, exactly-once with checkpointing. Verified 2026-11 (note: Spark 4.x splits the guide into smaller pages). Use for: lesson 0006, the `iceberg-ingest` job.
- [Arroyo documentation](https://doc.arroyo.dev/)
  Primary source for the Rust streaming-SQL engine behind the real-time dashboard pipeline. Verified 2026-11 — note the domain is `doc.arroyo.dev`, not `docs.arroyo.dev`. Use for: lesson 0001 live path, "why Arroyo for SQL over streams".
- [MinIO (AIStor) container documentation](https://min.io/docs/minio/container/index.html)
  Primary source for the S3-compatible object store deployed here. Verified 2026-11. Use for: buckets/objects/keys, S3 API basics (lesson 0002).

## In-repository sources (ground truth for examples)

- `AGENTS.md` — stack facts: ports, credentials, workflow, gotchas.
- `docs/architecture.md` — full architecture diagram and data flows.
- `docs/performance.md` — measured before/after tuning numbers (lesson 0006 evidence).
- `redpanda-connect/s3-archive.yaml` — the Connect pipeline config (lessons 0001, 0004).
- `arroyo/pipeline.sql` — the streaming SQL pipeline (lessons 0001, 0003).
- `spark/jobs/ingest-sessions.py` — the structured streaming MERGE job (lessons 0005, 0006).
- `.opencode/plugins/session-archive.js`, `.opencode/lib/session-archive.mjs` — the producer side (lesson 0001).

## Wisdom (Communities)

- [Apache Kafka users mailing list / Slack](https://kafka.apache.org/contact)
  Use for: semantics questions (delivery guarantees, consumer group rebalancing).
- [Apache Iceberg community (Slack)](https://apache.iceberg.slack.com/join/signup)
  Use for: MERGE/upsert and small-file compaction practice questions.
- [r/apachekafka](https://reddit.com/r/apachekafka)
  Use for: production war stories, interview-style questions on partitions and lag.
- Local: the m2_bigdata repository itself (`docs/`, `AGENTS.md`)
  Use for: authoritative answers about what *this* stack actually does — prefer it over any external doc when they conflict on configuration.
