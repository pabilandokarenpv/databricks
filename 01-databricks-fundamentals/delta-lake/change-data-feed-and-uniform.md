# Change Data Feed (CDF), UniForm & Apache Iceberg on Databricks

> **Appears in:** [Professional](../../certifications/data-engineer-professional/README.md) Sections 5.4 (Change Data Feed), 2.1–2.2 (Iceberg sources/targets), 9.1 (Delta/Iceberg layouts) · [Associate](../../certifications/data-engineer-associate/README.md) (awareness)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Change Data Feed (CDF)** | A Delta feature that records row-level inserts, updates and deletes for each table version. | Lets downstream jobs process only what changed instead of the whole table. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Parquet** | A columnar file format (stores data column by column, compressed). | Fast analytics — queries read only the columns they need. Delta tables are made of Parquet files. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **CDC** | Change data capture — capturing inserts, updates and deletes from a source as a stream of change events. | Keeping a copy in sync without reloading everything. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **AUTO CDC / APPLY CHANGES** | Pipeline API that applies a CDC feed to a target table in the correct order (`SEQUENCE BY`). | Builds SCD Type 1 or Type 2 tables without hand-written MERGE logic. |
| **MERGE** | SQL upsert: update matching rows, insert new ones (and optionally delete) in one atomic command. | Applying changes or deduplicating into a target table. |
| **Audit log** | Records of who did what and when (`system.access.audit`). | Security investigations and compliance. |
| **System tables** | Read-only tables in the `system` catalog with Databricks' own operational data: billing, audit, lineage, job runs, queries. | Cost analysis, monitoring and auditing with plain SQL. |
<!-- terms:end -->

## Definition

- **Change Data Feed (CDF)** makes a Delta table record **row-level changes** — inserts, updates
  (pre- and post-image), and deletes — per commit, so downstream jobs can read *only what
  changed* instead of the whole table.
- **UniForm** (Universal Format) writes **Apache Iceberg** (and historically Hudi) metadata
  alongside a Delta table's log, so Iceberg clients can read the same Parquet files.
- **Managed Iceberg tables** are Iceberg-format tables managed by Unity Catalog; **foreign Iceberg
  tables** are registered from other catalogs.

## Plain-English Analogy

CDF is a **"changes since last time" report** your bank prints instead of a full statement — you
reconcile only the new lines. UniForm is a **bilingual label** on the same box: Delta readers read
the English label, Iceberg readers read the French one, but there's one box of contents.

## Purpose

- Without CDF, propagating changes from silver to gold means re-reading full tables or comparing
  snapshots. CDF gives an efficient, ordered change stream — the Delta-native form of CDC.
- Without UniForm, sharing with Iceberg-based engines (Snowflake, Trino, BigQuery, Athena) means
  copying data.

## How It Works — CDF

```mermaid
sequenceDiagram
    participant W as Writers
    participant T as silver.customers (CDF on)
    participant R as Downstream job
    W->>T: v5 INSERT id=1 (Ana, PH)
    W->>T: v6 UPDATE id=1 country=SG
    W->>T: v7 DELETE id=1
    R->>T: table_changes('silver.customers', 5)
    T-->>R: id=1 insert @v5
    T-->>R: id=1 update_preimage (PH) @v6
    T-->>R: id=1 update_postimage (SG) @v6
    T-->>R: id=1 delete @v7
```

Each change row carries metadata columns:

| Column | Values |
|---|---|
| `_change_type` | `insert`, `update_preimage`, `update_postimage`, `delete` |
| `_commit_version` | Delta version of the change |
| `_commit_timestamp` | Commit time |

```sql
ALTER TABLE silver.customers SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
-- or for all new tables in a session: SET spark.databricks.delta.properties.defaults.enableChangeDataFeed = true;

-- Batch read of changes between versions (or timestamps)
SELECT * FROM table_changes('silver.customers', 5, 10);
SELECT * FROM table_changes('silver.customers', '2026-12-01');
```

```python
# Streaming read of changes (incremental downstream processing)
changes = (spark.readStream
    .option("readChangeFeed", "true")
    .option("startingVersion", 5)          # optional
    .table("silver.customers"))
```

Important properties:

- CDF records changes **only from when it was enabled** forward.
- Change data is stored in `_change_data/` files (for updates/deletes) and is subject to
  **`VACUUM` retention** like other files.
- Overhead is small: inserts and full-file deletes reuse data files; only updates/MERGEs write
  extra change files.

### CDF vs streaming a Delta table without CDF

| Reading pattern | Sees inserts | Sees updates/deletes |
|---|---|---|
| `spark.readStream.table(t)` (no CDF) | ✅ appends | ❌ fails on updates/deletes unless `skipChangeCommits` (then ignores them) |
| `readStream` with `readChangeFeed` | ✅ | ✅ as change rows |

So: **append-only source → plain stream; source with updates/deletes → CDF** (or declarative
pipelines' AUTO CDC from the change feed).

### A typical CDF downstream pattern

```mermaid
flowchart LR
    S[(silver.orders<br/>CDF enabled)] -->|"readChangeFeed<br/>since last checkpoint"| FB["foreachBatch:<br/>dedupe latest per key<br/>MERGE into gold"]
    FB --> G[(gold.order_status)]
```

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Reference flow — streaming and change data capture (CDC)

![Spark Structured Streaming architecture on Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-streaming-cdc-05188366dc97a320f5318faacfaf0b1c.png)

*Source: [Databricks docs — lakehouse-architecture/reference#streaming-and-change-data-capture-cdc](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#streaming-and-change-data-capture-cdc)*

**How to read it, step by step**

1. **Left: message queues/streams** — Apache Kafka (or Amazon MSK) and Amazon Kinesis carry events (clicks, IoT readings) and database change events (CDC).
2. **Structured Streaming** (the streaming engine inside Spark, used by both notebooks and Lakeflow pipelines) reads the stream continuously or in micro-batches.
3. **CDC data** flows into **AUTO CDC** (formerly APPLY CHANGES) in a pipeline, which applies inserts/updates/deletes in the right order to a target table (SCD type 1 or 2).
4. **Delta tables in Unity Catalog** are the sink; they are immediately queryable by SQL/BI and can themselves be read as a stream by the next layer.

**What it means for you:** Streaming on Databricks is "the same tables, updated continuously". A Delta table can be both a streaming *sink* and a streaming *source*, which is how bronze → silver → gold stays incremental.

**Exam angle:** Professional §2–3: Kafka/Kinesis → Structured Streaming; ordered upserts from a change feed → AUTO CDC (`SEQUENCE BY`), SCD Type 2 → `STORED AS SCD TYPE 2`.

### Figure 2 — Recommended: delete in source and target, read with skipChangeCommits

![Record deletion method that uses skipChangeCommits](https://docs.databricks.com/aws/en/assets/images/gdpr-get-started-streaming-update-76972933f9b61e77e8c1ce96c8974caf.png)

*Source: [Databricks docs — security/privacy/gdpr-delta](https://docs.databricks.com/aws/en/security/privacy/gdpr-delta)*

**How to read it, step by step**

1. Delete the user's rows from the **source** table and from the **streaming target** table directly.
2. Set `skipChangeCommits = true` on the streaming read so the stream ignores commits that only update/delete existing rows.
3. Order matters: delete downstream copies too, otherwise the target still holds the person's data.
4. After deleting, run **VACUUM** on each table so the old data files containing the rows are physically removed.

**What it means for you:** The stream keeps running uninterrupted; deletes are applied explicitly on both sides — the recommended approach when you can't afford to reprocess everything.

**Exam angle:** Professional §6: **skipChangeCommits** ignores non-append commits in a streaming source.

### Figure 3 — The Data Intelligence Platform — layers at a glance

![Databricks Data Intelligence Platform](https://docs.databricks.com/aws/en/assets/images/data_intelligence_engine-5293849e711ddffe8e6e86418e36ae31.png)

*Source: [Databricks docs — introduction](https://docs.databricks.com/aws/en/introduction/)*

**How to read it, step by step**

1. **Bottom layer:** your cloud account's storage and security — Databricks runs on top of *your* AWS, it doesn't own your data.
2. **Open storage format:** Delta Lake (with UniForm/Iceberg compatibility) keeps data readable by any engine.
3. **Governance:** Unity Catalog — one place for access control, lineage, quality, discovery.
4. **Data Intelligence Engine:** AI that understands *your* data's semantics — powers predictive optimization, the Assistant, Genie natural-language querying, smart search.
5. **Top: workloads** — ETL & pipelines, orchestration, data warehousing, real-time, data science & AI.

**What it means for you:** "Data Intelligence" = the platform uses AI on its own metadata (usage, lineage, comments) to tune and explain your data. For a data engineer this shows up as features you *don't* have to do manually (auto-optimization, auto-tuned warehouses, AI-generated comments).

**Exam angle:** Associate §1.1: recognise the layers and that the platform integrates with the customer's cloud storage and security.
<!-- visuals:end -->

## How It Works — UniForm & Iceberg

```mermaid
flowchart TB
    subgraph One["One set of Parquet data files"]
        P[(part-*.parquet)]
    end
    DL["_delta_log/ (Delta metadata)"] --> P
    IM["metadata/ (Iceberg metadata,<br/>generated async by UniForm)"] --> P
    DBX[Databricks / Delta readers] --> DL
    ICE["Iceberg clients via<br/>UC Iceberg REST catalog<br/>(Snowflake, Trino, Spark, …)"] --> IM
```

```sql
CREATE TABLE main.share.orders (...)
TBLPROPERTIES ('delta.universalFormat.enabledFormats' = 'iceberg',
               'delta.enableIcebergCompatV2' = 'true');
```

| Option | What it is | When |
|---|---|---|
| **Delta + UniForm** | Delta table readable as Iceberg | Databricks writes, external engines read |
| **Managed Iceberg table** (UC) | Native Iceberg table managed by UC (`USING ICEBERG`) | Iceberg is your standard; external engines also write via the Iceberg REST catalog |
| **Foreign Iceberg table** | Iceberg table governed by another catalog, federated into UC | Read data owned by Glue/Snowflake/etc. |

Professional 2.2 mentions **CDC pipelines with Delta or Iceberg target tables** — Lakeflow
pipelines can write to Iceberg-compatible targets (e.g., managed Iceberg / UniForm-enabled
tables) so downstream Iceberg engines see the changes.

## Use Cases

- Propagate silver → gold changes incrementally (CDF + MERGE).
- Audit "what changed in this table yesterday" (`table_changes` by timestamp).
- Feed a downstream system (search index, cache) only with changed rows.
- Let a partner's Snowflake read your Delta table without a copy (UniForm).

## When NOT to use

- **Append-only** tables don't need CDF — a plain stream of the table works.
- CDF is not a long-term audit log — it is vacuumed with the table; use system tables or archive.
- Don't enable UniForm where no Iceberg reader exists (small metadata overhead).

## Why It's Important

- **Exam:** Professional 5.4 states "apply Change Data Feed to expose row-level updates and
  deletes for incremental downstream processing". Expect `_change_type` values, `readChangeFeed`,
  and "CDF only captures changes after enabling" traps.

## Hands-on Lab

Enable CDF on a table, perform insert/update/delete, query `table_changes`, then stream the change
feed into a gold table with `foreachBatch` + `MERGE`. See
[Professional Domain 5 labs](../../certifications/data-engineer-professional/domain-5-cost-and-performance-optimization/labs.md).

## Exam Tips

- Updates appear as **two** rows: `update_preimage` + `update_postimage`.
- CDF captures changes **only after** `delta.enableChangeDataFeed = true`.
- Streaming a table that has updates/deletes **without** CDF fails (or skips them with
  `skipChangeCommits`).
- "Iceberg clients must read our Delta tables" → **UniForm** (or managed Iceberg).

## Related Terms

[Delta core](delta-lake-core.md) · [Structured Streaming](../streaming/structured-streaming.md) ·
[AUTO CDC](../pipelines/auto-cdc-and-scd.md) · [Batch/streaming/CDC concepts](../../00-foundations/08-batch-streaming-and-cdc.md)
