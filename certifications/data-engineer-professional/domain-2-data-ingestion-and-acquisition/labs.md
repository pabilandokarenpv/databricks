# Section 2 Labs — Ingestion & Acquisition

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **Auto Loader** | Databricks' incremental file ingester (`cloudFiles` source): finds and loads only new files from cloud storage. | Ingesting landing-zone files reliably at any scale, with schema inference and evolution. |
| **Kafka / Kinesis** | Message streaming services that carry real-time events. | Common streaming sources for Structured Streaming. |
| **CDC** | Change data capture — capturing inserts, updates and deletes from a source as a stream of change events. | Keeping a copy in sync without reloading everything. |
| **AUTO CDC / APPLY CHANGES** | Pipeline API that applies a CDC feed to a target table in the correct order (`SEQUENCE BY`). | Builds SCD Type 1 or Type 2 tables without hand-written MERGE logic. |
| **Lakeflow Connect** | Managed connectors that ingest from SaaS apps (Salesforce, Workday…) and databases (SQL Server, Postgres…). | No-code/low-code ingestion with incremental loads handled for you. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **OpenSharing (Delta Sharing)** | An open protocol for sharing live tables with other organizations without copying them. | Partners read current data directly; you can revoke access any time. |
| **Lakehouse** | Data-lake storage + warehouse reliability (via Delta Lake) + one governance layer (Unity Catalog). | One copy of data serving BI, data engineering and AI together. |
| **Federation** | Querying data that lives in another system (Postgres, Snowflake, Glue) through Unity Catalog without copying it. | Quick access and governance over external data, no pipeline needed. |
<!-- terms:end -->

## Lab 2.1 — Many formats with Auto Loader / read_files

```python
base = "/Volumes/lab/pro/files/multi"
spark.range(100).write.mode("overwrite").parquet(f"{base}/parquet")
spark.range(100).selectExpr("id", "cast(id as string) s").write.mode("overwrite").json(f"{base}/json")
spark.range(100).write.mode("overwrite").option("header", True).csv(f"{base}/csv")
dbutils.fs.put(f"{base}/bin/hello.txt", "hello binary", True)
```

```sql
SELECT * FROM read_files('/Volumes/lab/pro/files/multi/parquet', format => 'parquet') LIMIT 5;
SELECT * FROM read_files('/Volumes/lab/pro/files/multi/csv', format => 'csv', header => true) LIMIT 5;
SELECT path, length FROM read_files('/Volumes/lab/pro/files/multi/bin', format => 'binaryFile');
```

## Lab 2.2 — Kafka-style payload parsing (simulated)

```python
from pyspark.sql import functions as F
kafka_like = spark.createDataFrame([(b'k1', b'{"order_id":"o1","amount":12.5,"op":"c","ts_ms":1}')],
                                   "key binary, value binary")
schema = "order_id string, amount double, op string, ts_ms long"
display(kafka_like.select(F.from_json(F.col("value").cast("string"), schema).alias("e")).select("e.*"))
```

Real Kafka code is in [`lakeflow-connect.md`](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md).

## Lab 2.3 — Debezium-like CDC → AUTO CDC

Create a table of Debezium envelopes (`op` in c/u/d, `after` struct, `ts_ms`) and write an AUTO CDC
flow with `SEQUENCE BY ts_ms`, `APPLY AS DELETE WHEN op = 'd'`, `COLUMNS after.*`. Compare SCD1/SCD2.

## Lab 2.4 — Lakeflow Connect database CDC *(workspace trial)*

Follow the managed connector setup for PostgreSQL: enable `wal_level=logical`, create publication &
replication slot, create a UC connection, an ingestion gateway, and an ingestion pipeline to
`lab.pro_cdc`. Observe initial snapshot then incremental changes after `UPDATE`/`DELETE` at the source.

## Lab 2.5 — OpenSharing *(workspace with sharing enabled)*

```sql
CREATE SHARE lab_share;
ALTER SHARE lab_share ADD TABLE lab.pro.rate_agg WITH HISTORY;
CREATE RECIPIENT lab_open_recipient;                 -- D2O: download credential file from the activation link
GRANT SELECT ON SHARE lab_share TO RECIPIENT lab_open_recipient;
```

On your laptop: `pip install delta-sharing`; `delta_sharing.load_as_pandas("<profile>#lab_share.pro.rate_agg")`.

## Lab 2.6 — Lakehouse Federation *(needs a reachable DB)*

```sql
CREATE CONNECTION pg_demo TYPE postgresql
  OPTIONS (host '<host>', port '5432', user secret('lab','pg_user'), password secret('lab','pg_pw'));
CREATE FOREIGN CATALOG pg_cat USING CONNECTION pg_demo OPTIONS (database 'postgres');
GRANT USE CATALOG, USE SCHEMA, SELECT ON CATALOG pg_cat TO `account users`;
SELECT * FROM pg_cat.public.some_table LIMIT 10;
```

**Self-check:** When D2D vs D2O? Why `WITH HISTORY`? What breaks if Postgres WAL retention is shorter
than gateway downtime?

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Structured Streaming's core idea — a stream is a table that keeps growing

![Stream as an unbounded table](https://spark.apache.org/docs/latest/img/structured-streaming-stream-as-a-table.png)

*Source: [Apache Spark docs — getting-started.html](https://spark.apache.org/docs/latest/streaming/getting-started.html)*

**How to read it, step by step**

1. Left: the **data stream** — events arriving over time.
2. Right: the **unbounded input table** — each new event is a new row appended at the bottom.
3. The query you write runs against this table as if it were static; Spark figures out how to process only the new rows each trigger.

**What it means for you:** You write a normal DataFrame/SQL query and Spark runs it incrementally on the new rows — the same code shape for batch and streaming.

**Exam angle:** Associate §2 / Professional §2.

### Figure 2 — Layers of the ingestion/ETL stack — from fully managed to fully custom

![ETL stack diagram](https://docs.databricks.com/aws/en/assets/images/etl-stack-2654dc0593041b5291eb7434683080c6.png)

*Source: [Databricks docs — ingestion](https://docs.databricks.com/aws/en/ingestion/)*

**How to read it, step by step**

1. **Top (most managed):** Lakeflow Connect managed connectors — point-and-click, Databricks runs it.
2. **Middle:** declarative pipelines (Lakeflow Spark Declarative Pipelines) with Auto Loader / streaming tables — you write the *what*, the engine handles the *how*.
3. **Bottom (most control):** Structured Streaming and Spark code in jobs — you manage checkpoints, retries, scaling.

**What it means for you:** Pick the highest layer that does the job: less code, fewer failure modes, less ops. Drop down a layer only for custom logic the higher one cannot express.

**Exam angle:** Associate §2 / Professional §2: *"minimal operational overhead"* points up the stack; *"custom sink / foreachBatch / fine control"* points down.
<!-- visuals:end -->
