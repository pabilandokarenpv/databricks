# Lakeflow Connect — Managed & Standard Connectors, Database CDC (SQL Server, MySQL, PostgreSQL), SaaS, JDBC/REST, Message Buses

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 2.1, 2.4, 2.5, 2.6, 2.7 · [Professional](../../certifications/data-engineer-professional/README.md) Sections 2.1 (Kafka/Kinesis/Pub/Sub), 2.3 (CDC from SQL Server, MySQL, PostgreSQL)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Lakeflow Connect** | Managed connectors that ingest from SaaS apps (Salesforce, Workday…) and databases (SQL Server, Postgres…). | No-code/low-code ingestion with incremental loads handled for you. |
| **CDC** | Change data capture — capturing inserts, updates and deletes from a source as a stream of change events. | Keeping a copy in sync without reloading everything. |
| **Kafka / Kinesis** | Message streaming services that carry real-time events. | Common streaming sources for Structured Streaming. |
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Streaming table** | A Delta table fed by a stream; each run processes only new input rows. | Incremental ingestion (append-only or CDC) with exactly-once guarantees. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Schema evolution** | Allowing a table's columns to change (e.g. new columns) when new data arrives. | Ingestion keeps working when sources add fields. |
| **Auto Loader** | Databricks' incremental file ingester (`cloudFiles` source): finds and loads only new files from cloud storage. | Ingesting landing-zone files reliably at any scale, with schema inference and evolution. |
| **Privilege / GRANT** | A permission (e.g. `SELECT`, `MODIFY`, `USE CATALOG`) given to a user, group or service principal with `GRANT`. | Controls who can see or change which data. |
| **SCD Type 1 / Type 2** | Slowly changing dimension: Type 1 overwrites old values; Type 2 keeps history with start/end dates per version. | Type 1 for "current state"; Type 2 when you must know what a value was at a past time. |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **Checkpoint** | A folder where a stream records which data it has processed and its state. | Lets a stream restart exactly where it stopped, without duplicates or gaps. |
<!-- terms:end -->

## Definition

**Lakeflow Connect** is Databricks' family of ingestion connectors that bring data from
enterprise sources into **Unity Catalog tables**:

- **Managed connectors** — fully managed, UI/API-configured ingestion from **SaaS apps**
  (Salesforce, Workday, ServiceNow, Google Analytics, SharePoint, …) and **databases** (SQL
  Server, MySQL, PostgreSQL, Oracle…) including **CDC**; they create and run an ingestion
  **pipeline** that lands streaming tables, handling incremental reads, schema evolution, retries.
- **Standard connectors** — source connectors you use in your own code/pipelines: **Auto Loader**
  and cloud storage, **Kafka**, **Kinesis**, **Pub/Sub**, Event Hubs, **SFTP**, **JDBC**, etc.
- Plus **file upload** and **Partner Connect** integrations (Fivetran etc.).

## Plain-English Analogy

Managed connectors are a **courier subscription** — you say "pick up from Salesforce daily, deliver
to my warehouse" and the courier handles the route, schedule, and lost-package retries. Standard
connectors are **renting a van** — you control the route in your own code.

## Purpose

Hand-written extraction (API pagination, rate limits, auth refresh, CDC log reading, schema drift)
is a huge maintenance burden. Managed connectors move that burden to Databricks; standard
connectors give flexibility where needed.

## How It Works

```mermaid
flowchart LR
    subgraph Sources
        SF[Salesforce / Workday<br/>ServiceNow / GA4]
        DB[(SQL Server / MySQL /<br/>PostgreSQL)]
        MQ[[Kafka / Kinesis /<br/>Pub/Sub / Event Hubs]]
        FS[[S3 / ADLS / GCS /<br/>volumes / SFTP]]
        API[REST APIs / JDBC]
    end
    subgraph Managed["Managed connectors (UI/API, no code)"]
        GW["Ingestion gateway<br/>(DB sources: reads CDC/<br/>change tracking, stages changes)"]
        IP["Ingestion pipeline<br/>(serverless) → streaming tables"]
    end
    subgraph Standard["Standard connectors (your code)"]
        ALo[Auto Loader]
        SS[Structured Streaming<br/>Kafka/Kinesis sources]
        NB[Notebook: JDBC / requests<br/>→ volume or table]
    end
    SF --> IP
    DB --> GW --> IP
    MQ --> SS
    FS --> ALo
    API --> NB
    IP & ALo & SS & NB --> UC[(Unity Catalog<br/>Delta tables)]
```

### Database CDC with managed connectors (Professional 2.3)

```mermaid
sequenceDiagram
    participant DB as SQL Server / MySQL / Postgres
    participant GW as Ingestion gateway (classic/serverless compute, near source network)
    participant STG as Staging (UC volume)
    participant PL as Ingestion pipeline (serverless)
    participant T as Target streaming tables (SCD1/SCD2)
    Note over DB: Prereqs: SQL Server CDC or change tracking enabled<br/>MySQL binlog (ROW format), Postgres logical replication slot + publication
    GW->>DB: initial snapshot + continuous change capture
    GW->>STG: write change batches
    PL->>STG: read staged changes on schedule
    PL->>T: apply changes (upsert/delete, optional SCD Type 2 history)
```

Key setup points:

| Source | Change capture prerequisite |
|---|---|
| **SQL Server** | Enable **CDC** or **change tracking** on DB/tables; user with required permissions |
| **MySQL** | **Binary log** enabled, `binlog_format=ROW`, `binlog_row_image=FULL`; replication privileges |
| **PostgreSQL** | **Logical replication** (`wal_level=logical`), **replication slot** + **publication**; REPLICA IDENTITY for updates/deletes |
| All | **Connection** object in UC with credentials; network path from the gateway to the DB |

Components: a **UC connection** (credentials), an **ingestion gateway** (continuously extracts
snapshot + changes, stages them), and an **ingestion pipeline** (applies changes to target
streaming tables on a schedule). Targets can keep **SCD Type 1** (current state) or **SCD Type 2**
(history).

### SaaS managed connectors

Configure in UI (**Data ingestion → connector**) or API/bundles: pick a connection (OAuth), choose
objects/tables, destination catalog/schema, schedule. Incremental reads use the source's cursors
(e.g. `SystemModstamp`). Schema changes are handled automatically (new columns added).

### Message buses (Professional 2.1)

```python
kafka_df = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "broker1:9092")
    .option("subscribe", "orders")
    .option("startingOffsets", "latest")
    .load()
    .selectExpr("CAST(key AS STRING) k", "CAST(value AS STRING) v", "topic", "partition", "offset", "timestamp"))

parsed = kafka_df.select(F.from_json("v", order_schema).alias("o")).select("o.*")

kinesis_df = (spark.readStream.format("kinesis")
    .option("streamName", "clicks").option("region", "us-east-1")
    .option("initialPosition", "latest").load())          # data column is binary → cast/parse

# Pub/Sub: format("pubsub") with subscriptionId/topicId/projectId options
```

Kafka value is **binary** → `CAST(value AS STRING)` then `from_json` (or Avro decode with schema
registry). Offsets are tracked in the **checkpoint**.

### JDBC / ODBC / REST in notebooks (Associate 2.5)

```python
jdbc_df = (spark.read.format("jdbc")
    .option("url", "jdbc:postgresql://erp:5432/erp")
    .option("dbtable", "public.invoices")             # or .option("query", "SELECT ...")
    .option("user", dbutils.secrets.get("erp", "user"))
    .option("password", dbutils.secrets.get("erp", "pw"))
    .option("partitionColumn", "invoice_id").option("lowerBound", 1)
    .option("upperBound", 10_000_000).option("numPartitions", 16)   # parallel reads
    .load())
jdbc_df.write.mode("overwrite").saveAsTable("main.bronze.invoices")

import requests, json
resp = requests.get("https://api.example.com/v1/rates", headers={"Authorization": f"Bearer {dbutils.secrets.get('api','token')}"})
dbutils.fs.put(f"/Volumes/main/raw/landing/rates/{run_date}.json", json.dumps(resp.json()), overwrite=True)
# ...then Auto Loader / COPY INTO picks the file up; orchestrate both steps in Lakeflow Jobs
```

Without `partitionColumn/lowerBound/upperBound/numPartitions`, a JDBC read uses **one** connection
— slow for big tables.

### Choosing an ingestion method (Associate 2.6)

| Source & need | Best choice |
|---|---|
| SaaS app (Salesforce, Workday) with no code, governed | **Lakeflow Connect managed connector** |
| Operational DB with inserts/updates/deletes, near-real-time | **Managed DB connector (CDC)** |
| Files landing continuously in object storage | **Auto Loader** (standard) |
| Occasional SQL-based file loads | **COPY INTO** |
| Kafka/Kinesis/Pub/Sub events | **Structured Streaming** source (or pipelines) |
| Niche API with no connector | **Notebook + REST/JDBC**, orchestrated by Lakeflow Jobs |
| Source supported only by a partner tool already licensed | **Partner connector** (Fivetran, etc.) |
| Query in place, no copy | **Lakehouse Federation** (not ingestion) |
| Small local reference file | **Upload UI** |

Decision factors named by the guide: **volume, frequency, data types, governance needs**.

### Semi-structured & unstructured (Associate 2.7)

- JSON/nested data from SaaS/managed connectors lands as Delta with `STRUCT`/`ARRAY` or `VARIANT`
  columns; flatten in silver (explode, dot notation, `from_json`).
- Unstructured (PDFs, images) → volumes, `binaryFile` reader, AI functions (`ai_parse_document`)
  for extraction.

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Reference flow — built-in ingestion with Lakeflow Connect

![Ingestion with Lakeflow Connect on Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-lakeflow-56b0ca399d2f5024cc9348ea21dc21b8.png)

*Source: [Databricks docs — lakehouse-architecture/reference#built-in-ingestion-from-saas-apps-and-databases-with-lakeflow-connect](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#built-in-ingestion-from-saas-apps-and-databases-with-lakeflow-connect)*

**How to read it, step by step**

1. **Left: the sources** — enterprise SaaS applications (e.g. Salesforce, Workday, ServiceNow) and operational databases (e.g. SQL Server, PostgreSQL, MySQL).
2. **The Lakeflow Connect box** is the managed connector. For SaaS sources it calls the vendor's API; for databases it reads the change log through an **ingestion gateway** (CDC = change data capture, i.e. "send me only the rows that changed").
3. **Arrow into Delta tables governed by Unity Catalog.** The connector writes *streaming tables* — the landing (bronze) layer — and every table is registered in Unity Catalog, so permissions and lineage exist from the first row.
4. **Downstream** the same tables feed the usual pipeline → SQL/BI → AI path; nothing about the rest of the stack changes because the data came from a connector.

**What it means for you:** Lakeflow Connect replaces "write your own API-polling script" for common sources. You configure a connection and pick objects; Databricks runs and monitors the pipeline, handles incremental loads and schema changes, and you are billed as serverless pipeline compute.

**Exam angle:** Associate §2 / Professional §2: *"ingest from Salesforce/SQL Server with minimal code"* → **Lakeflow Connect** (managed connector), not Auto Loader (files) and not JDBC in a notebook.

### Figure 2 — Lakeflow Connect — how a SaaS connector pipeline runs

![Pipeline orchestration diagram for SaaS connectors](https://docs.databricks.com/aws/en/assets/images/saas-connector-orchestration-18ab6ef96dab616bb8d5bfb122f33bd9.png)

*Source: [Databricks docs — ingestion/lakeflow-connect](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/)*

**How to read it, step by step**

1. A **connection** in Unity Catalog stores the SaaS credentials (OAuth).
2. An **ingestion pipeline** calls the SaaS API and writes **streaming tables** in a destination catalog/schema.
3. A **job** (schedule) triggers the pipeline; each run pulls only new/changed records.

**What it means for you:** For SaaS sources there is no gateway — the pipeline talks to the vendor API directly on serverless compute.

**Exam angle:** Associate §2: SaaS connector = connection + ingestion pipeline (+ schedule).

### Figure 3 — Lakeflow Connect — how a database connector runs (gateway + pipeline)

![Pipeline orchestration diagram for database connectors](https://docs.databricks.com/aws/en/assets/images/database-connector-orchestration-d6d9fba6b1a6b61da413e0d800334d40.png)

*Source: [Databricks docs — ingestion/lakeflow-connect](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/)*

**How to read it, step by step**

1. An **ingestion gateway** runs **continuously** as its own task on classic compute near the database; it reads the change log (CDC) and snapshots.
2. It stages changes in a Unity Catalog **volume**.
3. A separate **ingestion pipeline** (scheduled, serverless) applies the staged changes to destination **streaming tables**.

**What it means for you:** Two parts because the database must be read continuously (so no changes are lost from its log) while applying changes can be batched to save cost.

**Exam angle:** Associate §2 / Professional §2: database connectors need a **gateway** (always-on) + **ingestion pipeline**; the source must have CDC/change tracking enabled.

### Figure 4 — Layers of the ingestion/ETL stack — from fully managed to fully custom

![ETL stack diagram](https://docs.databricks.com/aws/en/assets/images/etl-stack-2654dc0593041b5291eb7434683080c6.png)

*Source: [Databricks docs — ingestion](https://docs.databricks.com/aws/en/ingestion/)*

**How to read it, step by step**

1. **Top (most managed):** Lakeflow Connect managed connectors — point-and-click, Databricks runs it.
2. **Middle:** declarative pipelines (Lakeflow Spark Declarative Pipelines) with Auto Loader / streaming tables — you write the *what*, the engine handles the *how*.
3. **Bottom (most control):** Structured Streaming and Spark code in jobs — you manage checkpoints, retries, scaling.

**What it means for you:** Pick the highest layer that does the job: less code, fewer failure modes, less ops. Drop down a layer only for custom logic the higher one cannot express.

**Exam angle:** Associate §2 / Professional §2: *"minimal operational overhead"* points up the stack; *"custom sink / foreachBatch / fine control"* points down.
<!-- visuals:end -->

## Use Cases

- Salesforce Accounts/Opportunities every 30 min into `bronze_crm` → managed connector.
- Orders DB in PostgreSQL mirrored with deletes → managed CDC connector, SCD1 target.
- Clickstream from Kafka → streaming table.

## When NOT to use

- Managed connector for a source it doesn't support → standard connectors/partners.
- JDBC full-table re-reads of 500M-row tables daily → CDC connector instead.

## Why It's Important

- **Exam:** Associate Section 2 is **21%**; Professional 2.3 names exact DBs.

## Hands-on Lab

Free Edition may not include all managed connectors; practise standard connectors: a REST call →
volume → Auto Loader, and a JDBC read of a public dataset if reachable. See
[Associate Domain 2 labs](../../certifications/data-engineer-associate/domain-2-data-ingestion-and-loading/labs.md).

## Exam Tips

- "No-code, managed, SaaS/DB source, incremental, schema evolution" → **managed connector**.
- DB CDC prerequisites: SQL Server **CDC/change tracking**; MySQL **binlog ROW**; Postgres
  **logical replication slot + publication**.
- Kafka `value` is **binary** — cast/parse.
- JDBC parallelism → `partitionColumn/lowerBound/upperBound/numPartitions`.
- Secrets via `dbutils.secrets.get`, never hard-coded.

## Related Terms

[Auto Loader](auto-loader.md) · [COPY INTO](copy-into-and-file-ingestion.md) ·
[Structured Streaming](../streaming/structured-streaming.md) · [AUTO CDC](../pipelines/auto-cdc-and-scd.md) ·
[Federation](../unity-catalog/sharing-federation-and-clean-rooms.md)
