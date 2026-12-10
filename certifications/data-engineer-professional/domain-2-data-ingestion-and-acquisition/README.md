# Section 2: Data Ingestion & Acquisition (12%)

~7 questions. It asks: **"Can you acquire data from any source — files of any format, message
buses, operational databases via CDC, other organizations via sharing, and external databases via
federation — with the right incremental, governed mechanism?"**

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
