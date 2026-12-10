# Change Data Feed (CDF), UniForm & Apache Iceberg on Databricks

> **Appears in:** [Professional](../../certifications/data-engineer-professional/README.md) Sections 5.4 (Change Data Feed), 2.1–2.2 (Iceberg sources/targets), 9.1 (Delta/Iceberg layouts) · [Associate](../../certifications/data-engineer-associate/README.md) (awareness)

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
