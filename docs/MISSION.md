# Mission: Defend the m2_bigdata Project

## Why
The user must present and defend the `m2_bigdata` project at their M2 review. A jury will ask "why this technology?" and "how does data flow end-to-end?" — the user needs to answer those questions clearly, from memory, with the project's own concrete numbers as evidence.

## Success looks like
- Explain the full journey of one message (plugin → Redpanda → Connect → Parquet → Iceberg → dashboard) in under 2 minutes, without notes.
- Justify each stack choice against its alternative ("why Iceberg on Nessie and not plain Parquet files? Why Arroyo for the live path and not Spark?").
- Quote real measured numbers from the project (batching 2000 rows/15 s, 528 → 1 objects per 15 s, trigger 10 s, ≤25 s end-to-end latency) as evidence, not adjectives.
- Answer the three predictable jury questions: small files, exactly-once/merge semantics, and why two query paths (Streamlit + HTML) exist.

## Constraints
- Lessons in English (technical vocabulary of the sources).
- Single-agent production: no subagents; one continuous teaching thread.
- Each lesson must ground concepts in this repository's actual files and commands.
- Time budget: short sessions, printable reference material for quick revision before the review.

## Out of scope
- Generic big-data theory not exercised by this project (e.g. MapReduce internals, HDFS).
- Rebuilding or migrating the stack; the goal is to defend what exists, not change it.
- Operations outside the review scope (cloud deployment, Kubernetes).
