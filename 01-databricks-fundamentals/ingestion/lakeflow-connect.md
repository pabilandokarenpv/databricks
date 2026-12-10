# Lakeflow Connect — Managed & Standard Connectors, Database CDC (SQL Server, MySQL, PostgreSQL), SaaS, JDBC/REST, Message Buses

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 2.1, 2.4, 2.5, 2.6, 2.7 · [Professional](../../certifications/data-engineer-professional/README.md) Sections 2.1 (Kafka/Kinesis/Pub/Sub), 2.3 (CDC from SQL Server, MySQL, PostgreSQL)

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
    Note over DB: Prereqs: SQL Server CDC or change tracking enabled;<br/>MySQL binlog (ROW format); Postgres logical replication slot + publication
    GW->>DB: initial snapshot + continuous change capture
    GW->>STG: write change batches
    PL->>STG: read staged changes on schedule
    PL->>T: apply changes (upsert/delete; optional SCD Type 2 history)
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
