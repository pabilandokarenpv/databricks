# Section 2: Data Ingestion & Acquisition (12%)

~7 questions. It asks: **"Can you acquire data from any source — files of any format, message
buses, operational databases via CDC, other organizations via sharing, and external databases via
federation — with the right incremental, governed mechanism?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **CDC** | Change data capture — capturing inserts, updates and deletes from a source as a stream of change events. | Keeping a copy in sync without reloading everything. |
| **Federation** | Querying data that lives in another system (Postgres, Snowflake, Glue) through Unity Catalog without copying it. | Quick access and governance over external data, no pipeline needed. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Checkpoint** | A folder where a stream records which data it has processed and its state. | Lets a stream restart exactly where it stopped, without duplicates or gaps. |
| **OpenSharing (Delta Sharing)** | An open protocol for sharing live tables with other organizations without copying them. | Partners read current data directly; you can revoke access any time. |
| **Clean room** | A secure space where organizations run approved analysis on combined data without seeing each other's raw rows. | Privacy-safe collaboration (e.g. ad measurement). |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **Parquet** | A columnar file format (stores data column by column, compressed). | Fast analytics — queries read only the columns they need. Delta tables are made of Parquet files. |
| **Auto Loader** | Databricks' incremental file ingester (`cloudFiles` source): finds and loads only new files from cloud storage. | Ingesting landing-zone files reliably at any scale, with schema inference and evolution. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Change Data Feed (CDF)** | A Delta feature that records row-level inserts, updates and deletes for each table version. | Lets downstream jobs process only what changed instead of the whole table. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Kafka / Kinesis** | Message streaming services that carry real-time events. | Common streaming sources for Structured Streaming. |
| **Secret** | A securely stored value (password, token) read in code with `dbutils.secrets.get`. | Keeps credentials out of code and logs. |
<!-- terms:end -->

## Why this section is shaped the way it is

At Professional level ingestion is about **acquisition strategy**: copy vs share vs federate;
snapshot vs CDC; Delta vs Iceberg targets; per-source prerequisites (binlog, logical replication,
CDC tables); and governance of credentials. Distractors are usually workable-but-wrong strategies:
JDBC full reloads instead of CDC, copying data a partner could share live, federating a source that
needs heavy repeated analytics.

## Plain-English analogies

- **Message bus** = a conveyor belt that keeps moving whether you're watching or not — you track your
  position (offsets) in a notebook (checkpoint).
- **CDC connector** = reading the bank's transaction journal instead of re-counting the vault.
- **OpenSharing** = giving a partner a live window, not photocopies. **D2D** = window between two
  Databricks houses; **D2O** = window anyone can look through with a key.
- **Federation** = a universal remote for other people's TVs. **Clean room** = a sealed kitchen.

Docs: [`lakeflow-connect.md`](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) ·
[`auto-loader.md`](../../../01-databricks-fundamentals/ingestion/auto-loader.md) ·
[`structured-streaming.md`](../../../01-databricks-fundamentals/streaming/structured-streaming.md) ·
[`auto-cdc-and-scd.md`](../../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) ·
[`change-data-feed-and-uniform.md`](../../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md) ·
[`sharing-federation-and-clean-rooms.md`](../../../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md)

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

### Figure 2 — Lakeflow Connect — how a database connector runs (gateway + pipeline)

![Pipeline orchestration diagram for database connectors](https://docs.databricks.com/aws/en/assets/images/database-connector-orchestration-d6d9fba6b1a6b61da413e0d800334d40.png)

*Source: [Databricks docs — ingestion/lakeflow-connect](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/)*

**How to read it, step by step**

1. An **ingestion gateway** runs **continuously** as its own task on classic compute near the database; it reads the change log (CDC) and snapshots.
2. It stages changes in a Unity Catalog **volume**.
3. A separate **ingestion pipeline** (scheduled, serverless) applies the staged changes to destination **streaming tables**.

**What it means for you:** Two parts because the database must be read continuously (so no changes are lost from its log) while applying changes can be batched to save cost.

**Exam angle:** Associate §2 / Professional §2: database connectors need a **gateway** (always-on) + **ingestion pipeline**; the source must have CDC/change tracking enabled.

### Figure 3 — Programming model — input table → query → result table → sink, each trigger

![Structured Streaming programming model](https://spark.apache.org/docs/latest/img/structured-streaming-model.png)

*Source: [Apache Spark docs — getting-started.html](https://spark.apache.org/docs/latest/streaming/getting-started.html)*

**How to read it, step by step**

1. Time runs left → right in **triggers** (1, 2, 3…).
2. At each trigger, new rows enter the **input table**; the **query** updates the **result table**.
3. The **output mode** decides what is written to the sink: **append** (only new result rows), **update** (changed rows), **complete** (whole result).
4. A **checkpoint** location stores progress so a restarted query continues from the last processed offset.

**What it means for you:** Triggers + output modes are the two dials of every streaming write, and the checkpoint is what makes it fault-tolerant (exactly-once to Delta).

**Exam angle:** Associate §2 / Professional §2: `trigger(availableNow=True)` = process everything available then stop (incremental batch); append mode is required for most file/Delta sinks without aggregation.
<!-- visuals:end -->

## 2.1 — Many formats, message buses, cloud storage

| Source | Mechanism | Notes |
|---|---|---|
| Files: JSON/CSV/Parquet/Avro/ORC/XML/text/**binaryFile** | Auto Loader (`cloudFiles.format`) / `read_files` | Binary → `path, modificationTime, length, content` |
| Delta tables | `readStream.table()` / CDF (`readChangeFeed`) | Updates/deletes need CDF or `skipChangeCommits` |
| **Iceberg** tables | UC managed/foreign Iceberg; read like tables | Federation of Iceberg catalogs |
| **Kafka** | `format("kafka")`, `subscribe`, `startingOffsets` | `value` binary → cast + `from_json`/Avro |
| **Kinesis** | `format("kinesis")`, `streamName`, `initialPosition` | `data` binary |
| **Pub/Sub** | `format("pubsub")`, subscription/topic/project | Credentials via secrets/service credentials |
| Event Hubs | Kafka-compatible endpoint | — |

```mermaid
flowchart LR
    K[[Kafka topic]] -->|"offsets in checkpoint"| B1[("bronze_kafka<br/>key, value (binary), topic,<br/>partition, offset, timestamp")]
    B1 -->|"from_json(CAST(value AS STRING), schema)"| S1[(silver_events)]
    F[[S3: *.parquet, *.json, *.pdf]] -->|"Auto Loader per format"| B2[(bronze tables)]
```

## 2.2 — Incremental CDC pipelines with Delta or Iceberg targets

```mermaid
flowchart LR
    CDCsrc["CDC feed:<br/>Lakeflow Connect staging /<br/>Debezium on Kafka /<br/>Delta CDF"] --> AC["AUTO CDC flow<br/>KEYS · SEQUENCE BY ·<br/>APPLY AS DELETE"]
    AC --> T[("target streaming table<br/>SCD1 or SCD2")]
    T -->|"UniForm / Iceberg-compatible"| ICE["Iceberg readers<br/>(Snowflake, Trino, …)"]
```

- Debezium-style envelopes: extract `op` (`c`,`u`,`d`), `after` fields, `ts_ms`/LSN as sequence.
- Delta CDF from an upstream table: `_change_type`, `_commit_version` as sequence.
- Iceberg consumers: enable UniForm/Iceberg compatibility on targets or use managed Iceberg tables.

## 2.3 — CDC from SQL Server, MySQL, PostgreSQL via Lakeflow Connect

| Database | Prerequisite on source | Connector components |
|---|---|---|
| **SQL Server** | Enable **CDC** (or **change tracking**) on database & tables | UC **connection** → **ingestion gateway** (continuous extraction, staging volume) → **ingestion pipeline** (applies to streaming tables on schedule) |
| **MySQL** | **binlog** on, `binlog_format=ROW`, `binlog_row_image=FULL`, retention long enough | same |
| **PostgreSQL** | `wal_level=logical`, **publication** + **replication slot**, REPLICA IDENTITY (FULL for some tables) | same |

Design points: gateway runs continuously near the source network; pipeline frequency sets freshness
vs cost; targets SCD1 (default) or SCD2 history; schema changes propagate; initial snapshot then
incremental; binlog/WAL retention must exceed gateway downtime or a full re-snapshot is needed.

## 2.4 — OpenSharing (D2D & Databricks-to-Open) and Clean Rooms

| Need | Choose |
|---|---|
| Recipient on Databricks; share tables, views, volumes, notebooks, models | **D2D** (recipient metastore ID → catalog from share) |
| Recipient uses pandas/Power BI/Tableau/Spark/Iceberg client, not Databricks | **D2O** (bearer token credential file or OIDC federation) |
| Recipient wants to stream / read CDF of shared table | Share `WITH HISTORY` |
| Share only one region's rows | Partition filter on share / share a view |
| Joint analysis without exposing raw data | **Clean Room** (approved notebooks, output tables) |

## 2.5 — Lakehouse Federation with governance

- `CREATE CONNECTION` (type, host, credentials via `secret()`), `CREATE FOREIGN CATALOG … USING
  CONNECTION`; grant `USE CATALOG/USE SCHEMA/SELECT` on the foreign catalog; restrict `USE CONNECTION`.
- Credentials live at the **connection level** — users never see them; queries push down filters.
- Lineage & audit apply. Use for ad hoc/POC/low-volume or migration; ingest for heavy production.

## Worked scenarios

1. **Orders in MySQL must be mirrored with deletes every 15 minutes, minimal ops.** → Lakeflow Connect
   managed MySQL connector (binlog ROW), pipeline scheduled every 15 min, SCD1 target.
2. **Postgres connector fails after a 3-day gateway outage: "requested WAL segment removed".** → WAL
   retention shorter than outage → full re-snapshot; increase retention / slot monitoring.
3. **Partner on Snowflake needs live read access to a Delta table.** → **D2O** (or Iceberg via
   UniForm/IRC) — not CSV exports.
4. **Subsidiary on Databricks needs tables + a notebook + a model.** → **D2D**.
5. **Recipient must incrementally stream changes from your shared table.** → share **WITH HISTORY**.
6. **Analysts occasionally need to join a SQL Server reference table, governed, no pipeline.** →
   **Lakehouse Federation** foreign catalog.
7. **Kafka JSON payloads appear as binary.** → `CAST(value AS STRING)` + `from_json`.
8. **Debezium events must produce an SCD2 dimension, events may be out of order.** → AUTO CDC SCD2,
   `SEQUENCE BY` source LSN/`ts_ms`, `APPLY AS DELETE WHEN op = 'd'`.

## Common traps

| Trap | Reality |
|---|---|
| D2O can share notebooks/volumes | D2O is tables (and Iceberg via IRC); notebooks/volumes/models are D2D |
| Federation = copy | Queries data **in place** |
| CDC from Postgres needs only a JDBC user | Needs logical replication slot + publication |
| Streaming a shared table always works | Provider must share **WITH HISTORY** |

## Must-know checklist

- [ ] Reader options for Kafka/Kinesis/Pub/Sub, binary formats
- [ ] DB CDC prerequisites per engine; gateway vs pipeline roles
- [ ] AUTO CDC from Debezium/CDF feeds; Iceberg consumers
- [ ] D2D vs D2O; WITH HISTORY; partition filters; Clean Rooms
- [ ] Federation objects and grants

Labs: [`labs.md`](labs.md) · Practice: [`../practice-questions/domain-2-questions.md`](../practice-questions/domain-2-questions.md)
