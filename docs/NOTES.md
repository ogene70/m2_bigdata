# Notes

## Session 0001 — workspace setup (2026-11-13)

- Mission confirmed with the user: **defend the m2_bigdata project at the M2 review**. All lessons must trace back to "will this help at the review?".
- Language: **English** for lessons (user's choice; technical vocabulary of primary sources).
- Production constraint: **single agent** — the user explicitly asked for no subagents. Build everything in this thread.
- Workspace root is `docs/` (the directory `/teach` was run from). This doubles as the docsify site source: after changing anything here, rebuild with `docker compose up -d --build documentation`.
- Primary sources verified by fetching (2026-11-13): Kafka intro, Redpanda Connect, Parquet, Iceberg, Nessie, Spark Structured Streaming, Arroyo (`doc.arroyo.dev` — the `docs.arroyo.dev` domain fails), MinIO container docs. All noted in RESOURCES.md.
- Course arc planned: 6 lessons following one message end-to-end, ending on the performance/small-files material most likely to be probed by the jury.
- GLOSSARY.md starts empty (Terms) with a Candidates section — terms are promoted only once the user demonstrates understanding.



