# AUTO CDC (formerly APPLY CHANGES) — CDC Processing, SCD Type 1 & Type 2, Out-of-Order Events, Snapshots

> **Appears in:** [Professional](../../certifications/data-engineer-professional/README.md) Sections 1.7 (AUTO CDC APIs, SCD Type 1 and 2), 2.2 (incremental CDC with Delta or Iceberg targets) · [Associate](../../certifications/data-engineer-associate/README.md) (awareness)
> *Formerly known as: `APPLY CHANGES INTO` / `dlt.apply_changes()`; now `AUTO CDC` / `dp.create_auto_cdc_flow()`.*

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **AUTO CDC / APPLY CHANGES** | Pipeline API that applies a CDC feed to a target table in the correct order (`SEQUENCE BY`). | Builds SCD Type 1 or Type 2 tables without hand-written MERGE logic. |
| **CDC** | Change data capture — capturing inserts, updates and deletes from a source as a stream of change events. | Keeping a copy in sync without reloading everything. |
| **SCD Type 1 / Type 2** | Slowly changing dimension: Type 1 overwrites old values; Type 2 keeps history with start/end dates per version. | Type 1 for "current state"; Type 2 when you must know what a value was at a past time. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Streaming table** | A Delta table fed by a stream; each run processes only new input rows. | Incremental ingestion (append-only or CDC) with exactly-once guarantees. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Managed table** | A table whose files Unity Catalog stores and manages; dropping it deletes the data. | Simplest option; gets predictive optimization and other automatic features. |
| **Change Data Feed (CDF)** | A Delta feature that records row-level inserts, updates and deletes for each table version. | Lets downstream jobs process only what changed instead of the whole table. |
| **Materialized view** | A table that stores the result of a query and is refreshed (incrementally when possible) as sources change. | Pre-computed joins/aggregates that stay correct, even after upstream updates or deletes. |
| **MERGE** | SQL upsert: update matching rows, insert new ones (and optionally delete) in one atomic command. | Applying changes or deduplicating into a target table. |
| **Lakeflow Connect** | Managed connectors that ingest from SaaS apps (Salesforce, Workday…) and databases (SQL Server, Postgres…). | No-code/low-code ingestion with incremental loads handled for you. |
<!-- terms:end -->

## Definition

**AUTO CDC** is a declarative pipeline API that applies a stream of change events (inserts,
updates, deletes) to a target **streaming table**, maintaining it as **SCD Type 1** (current state
only) or **SCD Type 2** (full history with validity ranges), correctly ordering events with a
**sequence** column — even when events arrive out of order.

## Plain-English Analogy

A **court stenographer's transcript** (CDC feed) arrives in scrambled pages. AUTO CDC re-sorts the
pages by line number (`SEQUENCE BY`), then either keeps only the **latest statement** per witness
(SCD1) or keeps **every statement with its time range** (SCD2).

## Purpose

Hand-writing CDC `MERGE` logic is error-prone: out-of-order events, duplicate events, deletes
arriving before inserts, SCD2 window maintenance, late updates for already-closed rows. AUTO CDC
encapsulates all of it.

## How It Works

```mermaid
flowchart LR
    SRC["CDC source stream<br/>(Lakeflow Connect, Kafka Debezium,<br/>CDF, files)"] --> F["AUTO CDC flow<br/>KEYS (id)<br/>SEQUENCE BY seq<br/>APPLY AS DELETE WHEN op='D'"]
    F -->|"SCD TYPE 1"| T1[(target: latest row per key)]
    F -->|"SCD TYPE 2"| T2[(target: history rows with<br/>__START_AT / __END_AT)]
```

Worked example — events for customer `C1` (arriving out of order):

| arrival | seq | op | segment |
|---|---|---|---|
| 1 | 1 | INSERT | Silver |
| 2 | 3 | UPDATE | Platinum |
| 3 | 2 | UPDATE | Gold |
| 4 | 4 | DELETE | — |

**SCD Type 1 result** (after all events): row deleted (seq 4 is last). Before the delete: segment =
**Platinum** (seq 3 wins even though seq 2 arrived later).

**SCD Type 2 result** (with `APPLY AS DELETE`): 

| id | segment | __START_AT | __END_AT |
|---|---|---|---|
| C1 | Silver | 1 | 2 |
| C1 | Gold | 2 | 3 |
| C1 | Platinum | 3 | 4 |

(The late seq-2 event is slotted into the correct place in history.)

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

### Figure 2 — Lakeflow Spark Declarative Pipelines — core concepts

![How the core concepts of pipelines relate to each other](https://docs.databricks.com/aws/en/assets/images/dlt-core-concepts-6bc9894d3682035cadac19f3980875ae.png)

*Source: [Databricks docs — ldp/concepts](https://docs.databricks.com/aws/en/ldp/concepts)*

**How to read it, step by step**

1. A **pipeline** is the unit you deploy and run; it contains source code files (SQL/Python).
2. Inside, **flows** move data from **sources** to **targets**.
3. Targets are **streaming tables** (incremental, append/CDC), **materialized views** (results kept up to date, recomputed incrementally when possible) and **sinks** (Kafka, external Delta).
4. The engine builds a **dependency graph (DAG)** from your definitions and runs everything in the right order.

**What it means for you:** You declare *what* each dataset is; the pipeline works out *order, incrementality, retries and infrastructure*.

**Exam angle:** Associate §3 / Professional §2–3: streaming table for append-only/CDC ingest; materialized view for aggregates/joins over changing data.
<!-- visuals:end -->

## Code You Should Recognize

```sql
-- Target must be a streaming table
CREATE OR REFRESH STREAMING TABLE dim_customer;

CREATE FLOW customer_cdc AS AUTO CDC INTO dim_customer
FROM STREAM(bronze_customer_changes)
KEYS (customer_id)
APPLY AS DELETE WHEN operation = 'DELETE'
APPLY AS TRUNCATE WHEN operation = 'TRUNCATE'     -- SCD1 only
SEQUENCE BY change_seq                            -- or STRUCT(ts, seq) for tie-breaks
COLUMNS * EXCEPT (operation, change_seq, _rescued_data)
STORED AS SCD TYPE 2
TRACK HISTORY ON * EXCEPT (last_login_ts);        -- changes only to these cols don't create new versions
```

```python
from pyspark import pipelines as dp
from pyspark.sql.functions import col, expr

dp.create_streaming_table("dim_customer")

dp.create_auto_cdc_flow(
    target="dim_customer",
    source="bronze_customer_changes",
    keys=["customer_id"],
    sequence_by=col("change_seq"),
    apply_as_deletes=expr("operation = 'DELETE'"),
    except_column_list=["operation", "change_seq"],
    stored_as_scd_type=2,                 # or 1
    track_history_except_column_list=["last_login_ts"],
)
```

| Clause | Meaning |
|---|---|
| `KEYS` | Business key(s) identifying a row |
| `SEQUENCE BY` | Ordering column (timestamp/LSN); **must be sortable**; ties broken by struct of columns |
| `APPLY AS DELETE WHEN` | Condition marking delete events |
| `APPLY AS TRUNCATE WHEN` | Truncate events (SCD1 only) |
| `COLUMNS` / `EXCEPT` | Which source columns to keep |
| `STORED AS SCD TYPE 1 / 2` | Default 1 |
| `TRACK HISTORY ON` | SCD2: which column changes create new history rows |
| `IGNORE NULL UPDATES` | Updates with NULL keep existing values (partial updates) |

SCD2 targets get `__START_AT` and `__END_AT` columns (type of the sequence column); the current row
has `__END_AT IS NULL`.

### Snapshot-based CDC (AUTO CDC FROM SNAPSHOT)

When the source gives **full snapshots** (daily dump of a table) rather than change events:

```python
dp.create_auto_cdc_from_snapshot_flow(
    target="dim_product",
    source="product_snapshots",           # or a function returning (df, version) for historical snapshots
    keys=["sku"],
    stored_as_scd_type=2)
```

The pipeline diffs consecutive snapshots to derive inserts/updates/deletes.

### Tombstones & late deletes

Deletes are kept as tombstones for a period so late-arriving older events for a deleted key are
handled correctly: `pipelines.cdc.tombstoneGCThresholdInSeconds` (default ~2 days).

### Delta or Iceberg targets (Professional 2.2)

AUTO CDC targets are streaming tables (Delta); for Iceberg consumers, enable Iceberg reads
(UniForm / Iceberg-compatible managed tables) so external Iceberg engines see the CDC result.

### Reading downstream from an AUTO CDC target

The target has updates/deletes → downstream streaming reads need **CDF** (`readChangeFeed`) or use
a **materialized view** downstream. A plain `STREAM(dim_customer)` would fail on non-append
changes.

## AUTO CDC vs hand-written MERGE

| | AUTO CDC | MERGE in foreachBatch |
|---|---|---|
| Out-of-order handling | ✅ built-in via sequence | Manual |
| SCD2 history maintenance | ✅ built-in | Complex manual logic |
| Duplicate events in a batch | ✅ handled | Must dedupe or MERGE fails |
| Flexibility | Pipeline-bound | Any logic/sink |

## Use Cases

- Mirror Postgres `orders` (SCD1) from Lakeflow Connect.
- Customer dimension with history for point-in-time reporting (SCD2).
- Daily full snapshot from a legacy system → SCD2 via snapshot CDC.

## When NOT to

- Pure append-only events (clicks) → simple streaming table.
- Need custom side effects per change → foreachBatch.

## Why It's Important

- **Exam:** Professional 1.7 directly; expect choosing SCD type, reading `__START_AT/__END_AT`,
  sequence ordering, delete handling, and "formerly APPLY CHANGES".

## Hands-on Lab

Create a small change table with out-of-order sequence numbers and deletes; run AUTO CDC as SCD1 and
SCD2 in a pipeline; compare results. See
[Professional Domain 1 labs](../../certifications/data-engineer-professional/domain-1-code-development-python-sql/labs.md).

## Exam Tips

- History needed → `STORED AS SCD TYPE 2`; current only → SCD TYPE 1 (default).
- Out-of-order events → `SEQUENCE BY` decides, not arrival order.
- Current SCD2 row → `__END_AT IS NULL`.
- Source provides full dumps, not changes → **AUTO CDC FROM SNAPSHOT**.
- Downstream streaming from a CDC target → use **CDF** or an MV.

## Related Terms

[Declarative pipelines](lakeflow-declarative-pipelines.md) · [Data modeling (SCD)](../../00-foundations/04-data-modeling.md) ·
[Lakeflow Connect CDC](../ingestion/lakeflow-connect.md) · [Change Data Feed](../delta-lake/change-data-feed-and-uniform.md)
