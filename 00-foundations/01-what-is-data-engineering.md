# What Is Data Engineering? — The Job, the Pipeline, and the Vocabulary

> **Appears in:** Foundation for both [Associate](../certifications/data-engineer-associate/README.md) and [Professional](../certifications/data-engineer-professional/README.md) — every exam question assumes this vocabulary.

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **Worker / executor** | The "worker" machines/processes that actually process chunks of data in parallel. | More workers = more data processed at the same time. |
| **Kafka / Kinesis** | Message streaming services that carry real-time events. | Common streaming sources for Structured Streaming. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Cloud object storage** | Cheap, unlimited file storage in the cloud (Amazon S3 on AWS). | Where all your table data physically lives, in your own cloud account. |
| **Parquet** | A columnar file format (stores data column by column, compressed). | Fast analytics — queries read only the columns they need. Delta tables are made of Parquet files. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **ETL / ELT** | Extract, Transform, Load — get data, clean/reshape it, store it (ELT = load first, transform inside the platform). | Turning raw data into usable tables. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
| **Lineage** | An automatic record of which tables, columns, jobs and notebooks data flowed through. | Impact analysis, debugging bad data, compliance audits. |
| **PII** | Personally identifiable information (names, emails, IDs). | Must be protected and deletable on request (GDPR/CCPA). |
<!-- terms:end -->

## Definition

**Data engineering** is the work of moving data from where it is produced (apps, databases,
devices, SaaS tools, files) to where it is useful (reports, dashboards, ML models, AI agents,
other applications) — reliably, on time, at scale, securely, and in a shape people can trust.
A **data engineer** builds and runs the **pipelines** that do this moving and reshaping.

## Plain-English Analogy

Think of a city's **water system**. Rain falls everywhere (data is produced everywhere). A water
utility collects it from reservoirs and rivers (**ingestion**), filters and treats it in stages —
remove rocks, remove sediment, disinfect (**transformation / cleaning**), stores it in tanks
(**storage**), and pipes it to homes on demand (**serving**). Meters track usage (**monitoring**),
inspectors test quality (**data quality**), and only authorised workers can open the valves
(**governance / security**). Nobody drinks from the river directly — and nobody should run a
CEO dashboard on raw, unfiltered application logs either.

## Purpose — why this job exists

Every company now produces far more data than any person can read, in many incompatible
formats, spread across dozens of systems. Analysts, data scientists, and AI applications all need
that data **combined, cleaned, de-duplicated, historically tracked, and governed** before it is
useful. Doing that by hand (exporting CSVs, pasting into spreadsheets) does not scale, is not
repeatable, and is not auditable. Data engineering turns that one-off manual effort into
**automated, tested, monitored software**.

## How It Works — the data lifecycle

```mermaid
flowchart LR
    subgraph Sources["1. Sources"]
        A1[(OLTP databases<br/>MySQL, Postgres, SQL Server)]
        A2[SaaS apps<br/>Salesforce, Workday]
        A3[Event streams<br/>Kafka, Kinesis]
        A4[Files<br/>CSV, JSON, Parquet]
    end
    subgraph Ingest["2. Ingestion"]
        B[Batch / incremental / streaming<br/>connectors, file loaders]
    end
    subgraph Store["3. Storage"]
        C[(Object storage<br/>open table format)]
    end
    subgraph Transform["4. Transformation"]
        D[Clean → conform → aggregate<br/>SQL / Python / Spark]
    end
    subgraph Serve["5. Serving"]
        E1[BI dashboards]
        E2[ML / AI]
        E3[Apps / APIs / sharing]
    end
    Sources --> Ingest --> Store --> Transform --> Serve
    G[Orchestration · Monitoring · Governance · CI/CD · Security] -.-> Ingest
    G -.-> Transform
    G -.-> Serve
```

Walking through it:

1. **Sources** — data is born in operational systems: a checkout service writes an order row
   into Postgres, a mobile app emits click events to Kafka, HR lives in Workday, a partner drops
   CSV files in a bucket every night. Each source has its own format, schema, and rate.
2. **Ingestion** — getting the data out of the source and into your platform. Three patterns:
   **batch** (copy everything or a slice on a schedule), **incremental** (copy only what is new
   or changed since last time), and **streaming** (process each record continuously within
   seconds). Choosing the right pattern for the right source is *the* core Associate-exam skill
   (see [`08-batch-streaming-and-cdc.md`](08-batch-streaming-and-cdc.md)).
3. **Storage** — data lands in cheap, durable **object storage** (S3, ADLS, GCS), stored in
   **columnar files** (Parquet) wrapped by an **open table format** (Delta Lake / Iceberg) that
   adds database features like transactions and history. See
   [`02-data-storage-and-file-formats.md`](02-data-storage-and-file-formats.md) and
   [`03-warehouse-lake-lakehouse.md`](03-warehouse-lake-lakehouse.md).
4. **Transformation** — raw data is cleaned (fix types, handle nulls, de-duplicate), conformed
   (join customers from three systems into one customer record), and aggregated (daily revenue
   per region). Usually done in layers — on Databricks, the **medallion architecture** (bronze →
   silver → gold).
5. **Serving** — the finished data is consumed: dashboards, ML feature tables, AI agents,
   reverse-ETL back into apps, or shared with partners.
6. **The cross-cutting concerns** (the dotted line) are what separate a hobby script from
   production engineering: **orchestration** (run things in the right order on the right
   trigger), **monitoring/alerting**, **governance and security** (who can see what, lineage,
   PII), **testing and CI/CD** (code goes through review and automated deployment), and **cost
   control**.

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — The whole platform on one page — Data Intelligence Platform reference architecture (AWS)

![Databricks Data Intelligence Platform reference architecture on AWS: sources, ingest, transform, query/process, serve, analyse, integrate](../diagrams/assets/databricks-reference-architecture-aws.png)

*Source: [Databricks docs — Reference architecture (AWS)](https://docs.databricks.com/aws/en/lakehouse-architecture/reference). Local copy in this repo: [`diagrams/assets/databricks-reference-architecture-aws.png`](../diagrams/assets/databricks-reference-architecture-aws.png); official image: [link](https://docs.databricks.com/aws/en/assets/images/ref-arch-overview-aws-ac9ab19c5534d2f74eea7e38734be4cb.png).*

**How to read it, step by step**

1. **Read the grey header strip left → right.** It is the life of data: **Sources → Ingest → Transform → Query/Process → Serve → Analyse**, plus an **Integrate** column on the far right for things outside Databricks (identity provider, enterprise catalog, AI services, external orchestrator). Every box sits under the stage it serves.
2. **Left edge — Sources.** Files/logs (semi-structured), sensors and IoT (unstructured), RDBMS/data warehouses (structured), business apps (SaaS such as Salesforce/Workday), and media. The three left-side labels tell you *how* data arrives: **ETL** (copied in), **Federation** (queried where it lives — AWS Glue, Amazon Redshift) and **Sharing** (Marketplace listings and data shares received from others).
3. **The big dark box is the Data Intelligence Platform** (green-outlined boxes = Databricks products; grey/outlined = third-party or AWS). Top band: **Orchestration, CI/CD, MLOps and DataOps** — Lakeflow Jobs, MLflow, Asset Bundles (now *Declarative Automation Bundles*), SDKs, Terraform provider. This is the "how work is scheduled and deployed" layer (Associate §4–5, Professional §8).
4. **Batch and Streaming ingest** sits inside the platform: **Lakeflow Connect** (managed connectors for SaaS apps and databases) and **Auto Loader** (incremental file ingestion from cloud storage). Just below, *outside* the platform, are AWS-native ingest tools (Amazon AppFlow, AWS DMS, AWS IoT Core, Amazon Kinesis) that land data in S3 or a stream for Databricks to pick up.
5. **Middle row — processing engines.** *Data Engineering and Processing* = **Pipelines** (Lakeflow Spark Declarative Pipelines) and **Spark / Photon**. *Data Warehousing* = **Databricks SQL**, **AI Functions** (call LLMs from SQL), and connectors/APIs. *Data Science/AI* (Mosaic AI) = feature engineering, traditional ML, Agent Bricks, vector search, model serving, AI Gateway.
6. **Data Intelligence** row: the AI **Assistant**, **Predictive Optimization** (Databricks automatically runs OPTIMIZE/VACUUM/ANALYZE on Unity Catalog managed tables) and **Predictive I/O** (smarter reads/writes in Photon). **Operational DB = Lakebase** (managed Postgres for apps). **Applications = Databricks Apps**.
7. **Governance band — Unity Catalog** stretches under everything: Federation, Access Control, Catalog and Lineage, Data and AI Assets, Business Semantics (metric views), Quality Monitoring. Because it is *under* every engine, one set of permissions and one lineage graph applies whether you use SQL, Python, pipelines or ML.
8. **Data Management** at the bottom: data is stored as **Delta Lake** (or **Iceberg**) tables organized as **bronze → silver → gold** (medallion), physically in **Amazon S3** (the *Storage* label). **Collaboration** = Delta Sharing (now **OpenSharing**), Marketplace, Clean Rooms.
9. **Right side — Serve/Analyse.** AI/BI **Dashboards** and **Genie** (ask questions in natural language) inside Databricks; outside it, operational DBs (Amazon RDS, DynamoDB), BI tools (Amazon QuickSight), business/AI apps, and **sharing partners** (a data consumer receiving an OpenSharing share — the little sharing icon on the arrow).

**What it means for you:** Databricks is not one tool — it is a stack where **every workload (ETL, streaming, SQL, BI, ML, apps) reads and writes the same open-format tables in your own S3**, governed by **one** catalog (Unity Catalog). That is the meaning of *lakehouse*: no copy of the data into a separate warehouse, no separate permission system per tool. When the exam asks which product fits a need, find the need's column in this picture and pick the Databricks box in it.

**Exam angle:** Associate §1.1 (core components, Delta Lake, Unity Catalog) and nearly every "which tool" question: Lakeflow Connect = SaaS/DB connectors; Auto Loader = files in cloud storage; Pipelines = declarative ETL; Jobs = orchestration; DABs = CI/CD; Unity Catalog = governance; OpenSharing = sharing across orgs; Federation = query external systems without copying.

### Figure 2 — Reference flow — batch ingestion and ETL

![Batch ETL reference architecture on Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-batch-e6006665ff04c22ec9c4a4248da33805.png)

*Source: [Databricks docs — lakehouse-architecture/reference#batch-ingestion-and-etl](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#batch-ingestion-and-etl)*

**How to read it, step by step**

1. **Source adapters** (AWS tools, partner tools, or app exports) copy files into **cloud object storage** (an S3 bucket / Unity Catalog volume). This is the *landing zone*.
2. **Auto Loader** watches that location and ingests **only new files** each run (it remembers which files it has already processed in a *checkpoint*).
3. **Lakeflow Spark Declarative Pipelines** transform the data through the medallion layers — bronze (raw copy) → silver (cleaned, de-duplicated, joined) → gold (business aggregates) — with **expectations** (data-quality rules) on the way.
4. **Lakeflow Jobs** schedules and orchestrates the whole thing (run every hour, retry on failure, alert on error).
5. **Unity Catalog** governs every table produced; results are served to Databricks SQL, dashboards, or ML.

**What it means for you:** This is the default "files arrive → clean tables come out" design that most exam scenarios describe. Each product has one job: Auto Loader = *find new files*, Pipelines = *transform declaratively*, Jobs = *when and in what order*.

**Exam angle:** Associate §2.1–2.3, §3, §4: match each verb in the question to the box — *incrementally ingest new files* → Auto Loader; *declarative transformations with quality checks* → Pipelines; *schedule / dependencies / retries* → Lakeflow Jobs.
<!-- visuals:end -->

## Key Concepts / Vocabulary

| Term | Plain meaning |
|---|---|
| **Pipeline** | An automated sequence of steps that moves/reshapes data from A to B. |
| **ETL** (Extract → Transform → Load) | Transform *before* loading into the target. Classic warehouse pattern when storage/compute in the warehouse was expensive. |
| **ELT** (Extract → Load → Transform) | Load raw data first, transform *inside* the platform. The lakehouse default — raw data is kept, so you can re-transform later. |
| **Batch** | Process a bounded chunk of data (yesterday's orders) at once, on a schedule. |
| **Streaming** | Process an unbounded, never-ending flow of records continuously. |
| **Incremental processing** | Process only new/changed data since the last run, instead of everything. The single biggest cost lever in data engineering. |
| **Idempotent** | Running the same job twice produces the same result as running it once (no duplicates). Required for safe retries. |
| **Schema** | The column names and data types of a dataset. |
| **Schema drift / evolution** | The source adds/renames/changes columns over time; the pipeline must detect and handle it. |
| **Data lineage** | The record of where each dataset came from and what consumed it. |
| **SLA / freshness** | How old the data is allowed to be when someone reads it ("dashboard updated by 7am", "under 5 minutes"). |
| **Backfill** | Re-processing historical data (e.g., after a bug fix or a new column). |
| **Orchestration** | Scheduling and ordering tasks with dependencies, retries, and alerts. |
| **Upstream / downstream** | Upstream = sources and earlier steps feeding you; downstream = consumers depending on you. |
| **OLTP vs OLAP** | Online *Transaction* Processing (many tiny reads/writes — an app database) vs Online *Analytical* Processing (few huge scans/aggregations — a warehouse). Different storage layouts suit each. |

### ETL vs ELT — side by side

```mermaid
flowchart TB
    subgraph ETL["ETL (traditional warehouse)"]
        direction LR
        S1[Source] --> T1[Transform on a<br/>separate ETL server] --> W1[(Warehouse<br/>only clean data)]
    end
    subgraph ELT["ELT (lakehouse)"]
        direction LR
        S2[Source] --> L2[(Raw / bronze<br/>kept forever)] --> T2[Transform inside<br/>the platform] --> W2[(Silver / Gold)]
    end
```

In ETL, if the transformation had a bug, the raw data may already be gone — you must re-extract
from the source (which may not keep history). In ELT, the raw copy is retained in cheap storage,
so you fix the logic and **replay**. That replay-ability is a big reason the lakehouse and the
medallion architecture keep a **bronze** layer.

## The roles around a data engineer

| Role | What they need from you |
|---|---|
| **Data analyst** | Clean, well-named, documented gold tables; fast SQL; dashboards that refresh on time. |
| **Data scientist / ML engineer** | Feature tables with full history, point-in-time correctness, reproducibility. |
| **Analytics engineer** | Reliable silver tables to model on top of. |
| **Platform/infra engineer** | Pipelines that don't waste compute, are deployed via CI/CD, and are observable. |
| **Security / compliance** | PII masked, access least-privileged, deletions honoured (GDPR), everything auditable. |
| **AI application developer** | Governed, fresh data and documents to ground agents and RAG systems. |

## Use Cases — what data engineers actually build

1. **Nightly sales reporting** — ingest yesterday's orders from Postgres, join to products and
   stores, write a gold "daily revenue by region" table that a dashboard reads at 7am.
2. **Real-time fraud signals** — stream card transactions from Kafka, compute per-card rolling
   counts in 5-minute windows, flag anomalies within seconds.
3. **Customer 360** — merge customer records from CRM, billing, and support into one
   de-duplicated profile with full change history (an SCD Type 2 dimension).
4. **IoT telemetry** — land millions of JSON sensor readings per hour, explode nested arrays,
   aggregate per device per minute.
5. **Regulatory reporting / GDPR** — guarantee a deleted customer disappears from every table and
   every file within 30 days, with proof.
6. **Data sharing with partners** — publish a governed, live dataset to a supplier without
   copying files around.

## When NOT to build a pipeline (alternatives)

- **A one-off question** — just query the source (or a federated connection) directly; don't
  build a nightly job for something asked once.
- **Tiny data that fits in one spreadsheet** — distributed engines add overhead; a SQL view may be
  all you need.
- **Data you're not allowed to copy** — use federation or sharing rather than duplicating
  regulated data into a new system.

## Why It's Important

- **Real world:** every downstream use — finance reports, ML models, AI agents — is only as
  trustworthy as the pipeline feeding it. "Garbage in, garbage out" is a data-engineering problem.
- **Exam:** Both Databricks DE exams are scenario questions phrased in this vocabulary
  ("incremental", "idempotent", "freshness", "schema evolution", "upstream task"). If a word in
  this table is fuzzy for you, the question becomes a guess.

## Hands-on Lab (no Databricks needed yet)

Sketch, on paper, a pipeline for something you use daily (e.g., your bank app's spending
summary): list the sources, the ingestion pattern for each (batch/incremental/streaming), the
transformations, and the final consumers. Then mark which steps must be idempotent and why. You
will redo this exact exercise in Databricks terms after reading
[`../01-databricks-fundamentals/`](../01-databricks-fundamentals/README.md).

## Exam Tips

- "Process only new files/records since the last run" → **incremental** (Auto Loader,
  `COPY INTO`, streaming tables, Change Data Feed).
- "Re-run the job safely after a failure without creating duplicates" → **idempotency**
  (checkpoints, `MERGE`, `COPY INTO`'s file tracking).
- "Keep the raw data so logic can be fixed and replayed" → the **bronze** layer / ELT.
- Both exams favour the **managed, declarative, least-operational-overhead** answer when two
  options technically work.

## Related Terms

[Medallion architecture](../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) ·
[Batch vs streaming vs CDC](08-batch-streaming-and-cdc.md) ·
[Lakehouse](03-warehouse-lake-lakehouse.md) ·
[Lakeflow Jobs](../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) ·
[Glossary](../glossary/README.md)
