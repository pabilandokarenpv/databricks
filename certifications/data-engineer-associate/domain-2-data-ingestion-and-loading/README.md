# Section 2: Data Ingestion and Loading (21%)

The second-largest section (~9 questions). It asks: **"Given a source (files, database, SaaS app,
API, stream), its volume and frequency, and governance needs — which Databricks ingestion method
should land it in a Unity Catalog table, and how do you configure it?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Lakeflow Connect** | Managed connectors that ingest from SaaS apps (Salesforce, Workday…) and databases (SQL Server, Postgres…). | No-code/low-code ingestion with incremental loads handled for you. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Auto Loader** | Databricks' incremental file ingester (`cloudFiles` source): finds and loads only new files from cloud storage. | Ingesting landing-zone files reliably at any scale, with schema inference and evolution. |
| **COPY INTO** | A SQL command that loads files from a location into a table, skipping files already loaded. | Simple, idempotent batch file loads (thousands of files) without streaming. |
| **Schema evolution** | Allowing a table's columns to change (e.g. new columns) when new data arrives. | Ingestion keeps working when sources add fields. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **VARIANT** | A column type that stores semi-structured JSON efficiently. | Ingest JSON with changing shape without breaking the schema; query fields with `:` paths. |
| **Idempotent** | Safe to run more than once with the same result (no duplicates). | Retries and re-runs don't corrupt data. |
<!-- terms:end -->

## Why this section is shaped the way it is

Ingestion is where most pipeline cost and fragility comes from: re-reading data you already loaded,
silently losing records on schema drift, or hand-coding connectors you'll maintain forever.
Databricks offers a ladder from fully managed (Lakeflow Connect managed connectors) to code you
write (JDBC/REST in notebooks). Wrong answers usually: (a) re-read everything when only new data is
needed, (b) choose code where a managed connector exists, (c) mix up Auto Loader and COPY INTO
behaviours, or (d) mishandle schema evolution.

## Plain-English analogies

- **Auto Loader** = a mailroom clerk with a logbook — opens only new envelopes, never twice.
- **COPY INTO** = a receiving dock's stamped-delivery list — re-run it and nothing is unloaded twice.
- **Lakeflow Connect managed connector** = a courier subscription — you name pickup and drop-off; they
  handle routes, retries, and schedule.
- **JDBC/REST in a notebook** = driving your own van — full control, full responsibility.
- **Schema evolution** = adding a new column to the filing cabinet when forms gain a field;
  **rescued data** = the "couldn't file this" tray.

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Reference flow — batch ingestion and ETL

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

### Figure 2 — Layers of the ingestion/ETL stack — from fully managed to fully custom

![ETL stack diagram](https://docs.databricks.com/aws/en/assets/images/etl-stack-2654dc0593041b5291eb7434683080c6.png)

*Source: [Databricks docs — ingestion](https://docs.databricks.com/aws/en/ingestion/)*

**How to read it, step by step**

1. **Top (most managed):** Lakeflow Connect managed connectors — point-and-click, Databricks runs it.
2. **Middle:** declarative pipelines (Lakeflow Spark Declarative Pipelines) with Auto Loader / streaming tables — you write the *what*, the engine handles the *how*.
3. **Bottom (most control):** Structured Streaming and Spark code in jobs — you manage checkpoints, retries, scaling.

**What it means for you:** Pick the highest layer that does the job: less code, fewer failure modes, less ops. Drop down a layer only for custom logic the higher one cannot express.

**Exam angle:** Associate §2 / Professional §2: *"minimal operational overhead"* points up the stack; *"custom sink / foreachBatch / fine control"* points down.

### Figure 3 — Reference flow — built-in ingestion with Lakeflow Connect

![Ingestion with Lakeflow Connect on Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-lakeflow-56b0ca399d2f5024cc9348ea21dc21b8.png)

*Source: [Databricks docs — lakehouse-architecture/reference#built-in-ingestion-from-saas-apps-and-databases-with-lakeflow-connect](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#built-in-ingestion-from-saas-apps-and-databases-with-lakeflow-connect)*

**How to read it, step by step**

1. **Left: the sources** — enterprise SaaS applications (e.g. Salesforce, Workday, ServiceNow) and operational databases (e.g. SQL Server, PostgreSQL, MySQL).
2. **The Lakeflow Connect box** is the managed connector. For SaaS sources it calls the vendor's API; for databases it reads the change log through an **ingestion gateway** (CDC = change data capture, i.e. "send me only the rows that changed").
3. **Arrow into Delta tables governed by Unity Catalog.** The connector writes *streaming tables* — the landing (bronze) layer — and every table is registered in Unity Catalog, so permissions and lineage exist from the first row.
4. **Downstream** the same tables feed the usual pipeline → SQL/BI → AI path; nothing about the rest of the stack changes because the data came from a connector.

**What it means for you:** Lakeflow Connect replaces "write your own API-polling script" for common sources. You configure a connection and pick objects; Databricks runs and monitors the pipeline, handles incremental loads and schema changes, and you are billed as serverless pipeline compute.

**Exam angle:** Associate §2 / Professional §2: *"ingest from Salesforce/SQL Server with minimal code"* → **Lakeflow Connect** (managed connector), not Auto Loader (files) and not JDBC in a notebook.
<!-- visuals:end -->

## Objective map

| Obj | Concept | Doc |
|---|---|---|
| 2.1 | Batch vs incremental vs streaming (concepts) | [`08-batch-streaming-and-cdc.md`](../../../00-foundations/08-batch-streaming-and-cdc.md) |
| 2.1 | Local file upload, volumes | [`workspace-notebooks-and-volumes.md`](../../../01-databricks-fundamentals/platform/workspace-notebooks-and-volumes.md) |
| 2.2 | COPY INTO | [`copy-into-and-file-ingestion.md`](../../../01-databricks-fundamentals/ingestion/copy-into-and-file-ingestion.md) |
| 2.3 | Auto Loader modes, schema evolution, availableNow | [`auto-loader.md`](../../../01-databricks-fundamentals/ingestion/auto-loader.md) |
| 2.4, 2.6, 2.7 | Lakeflow Connect managed/standard, choosing methods, semi-structured | [`lakeflow-connect.md`](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) |
| 2.5 | JDBC/ODBC/REST in notebooks + Jobs | [`lakeflow-connect.md`](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md#jdbc--odbc--rest-in-notebooks-associate-25) · [`lakeflow-jobs.md`](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) |
| 2.7 | Nested JSON, VARIANT, explode | [`semi-structured-variant-and-ai-functions.md`](../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) |

## 2.1 — Ingestion patterns

```mermaid
flowchart LR
    subgraph Pattern
        B["Batch (full)<br/>read everything"]
        I["Incremental batch<br/>new since bookmark,<br/>then stop (availableNow)"]
        S["Streaming<br/>continuous micro-batches"]
    end
    subgraph Sources
        L["Local file"] -->|Upload UI / volume| B
        F["Cloud files"] -->|Auto Loader / COPY INTO| I
        F -->|Auto Loader continuous| S
        DB[("Database")] -->|"Managed connector (CDC)"| I
        SA["SaaS"] -->|Managed connector| I
        K[["Kafka/Kinesis"]] -->|Structured Streaming| S
    end
```

Key idea: on Databricks, **incremental batch and streaming are the same engine** — Auto Loader with
`trigger(availableNow=True)` is "streaming code run as a scheduled batch". Exam phrase "Auto Loader
in batch mode" means this.

## 2.2 — COPY INTO

- SQL command, **idempotent**: tracks loaded files in the target table's metadata; re-runs skip them.
- `FORMAT_OPTIONS` for reader options; `COPY_OPTIONS ('mergeSchema'='true')` for evolution;
  `('force'='true')` to reload.
- Good for thousands of files, SQL-centric teams, scheduled SQL tasks.

```sql
COPY INTO main.bronze.sales FROM '/Volumes/main/raw/landing/sales/'
FILEFORMAT = CSV FORMAT_OPTIONS ('header'='true','inferSchema'='true')
COPY_OPTIONS ('mergeSchema'='true');
```

## 2.3 — Auto Loader (batch modes, schema enforcement & evolution)

| You need… | Setting |
|---|---|
| Discover files cheaply at small scale | Directory listing (default) |
| Millions of files / avoid listing | File notification (`cloudFiles.useNotifications`) or managed file events |
| Run on a schedule then stop | `trigger(availableNow=True)` |
| Infer & persist schema | `cloudFiles.schemaLocation` (outside pipelines) |
| Real types for JSON/CSV | `cloudFiles.inferColumnTypes=true` or `schemaHints` |
| New columns added automatically | `schemaEvolutionMode = addNewColumns` (fails once, evolves on restart) |
| Never fail, keep unexpected data | `rescue` → `_rescued_data` |
| Strict contract | `failOnNewColumns` |
| Ignore extra columns | `none` |
| Exactly-once progress | `checkpointLocation` |

```mermaid
sequenceDiagram
    participant Job as Scheduled job (availableNow)
    participant AL as Auto Loader
    participant T as bronze table
    Job->>AL: run 1: files a,b
    AL->>T: load a,b (schema v1 saved)
    Job->>AL: run 2: new file c has extra column 'coupon'
    AL-->>Job: fails: UnknownFieldException (addNewColumns) — schema v2 saved
    Job->>AL: automatic retry
    AL->>T: load c with 'coupon' column ✅ (sink needs mergeSchema)
```

## 2.4 / 2.6 — Lakeflow Connect and choosing a method

| Source / need | Pick | Why |
|---|---|---|
| Salesforce, Workday, ServiceNow, GA4 — no code, governed, incremental | **Managed connector** | Handles auth, pagination, incremental cursors, schema changes |
| SQL Server/MySQL/Postgres with updates & deletes | **Managed DB connector (CDC)** | Gateway reads change logs; applies to UC tables |
| Files arriving in S3/ADLS/GCS/volume | **Auto Loader** (standard connector) | Scales, exactly-once, schema evolution |
| SQL team, periodic small file batches | **COPY INTO** | Simple, idempotent SQL |
| Source only supported by a partner tool you already use | **Partner connector** (Fivetran etc. via Partner Connect) | Avoid custom code |
| Proprietary REST API | **Notebook + REST** → volume → Auto Loader, orchestrated by Jobs | No connector exists |
| Kafka/Kinesis events | **Structured Streaming** source | Message bus |
| Tiny reference CSV from laptop | **Upload UI** | One-off |

Decision factors named by the guide: **volume, frequency, data types, governance needs**.

## 2.5 — JDBC/ODBC/REST in notebooks

- JDBC read with `partitionColumn`, `lowerBound`, `upperBound`, `numPartitions` for parallelism;
  credentials via `dbutils.secrets.get`.
- REST: `requests` → write JSON to a **volume** (landing) → Auto Loader/COPY INTO to Delta; or create a
  DataFrame directly and `saveAsTable`.
- Orchestrate as job tasks (e.g., task 1 API extract → task 2 pipeline update).

## 2.7 — Semi-structured & unstructured

- JSON with nested structs/arrays: keep raw in bronze (STRUCT/ARRAY or VARIANT), flatten in silver
  using dot notation, `explode`, `from_json`, `:` path syntax.
- Managed connectors land nested SaaS objects as structured/VARIANT columns.
- Unstructured (PDF/images) → volumes; `binaryFile` reader; AI parsing.

## Worked scenarios

1. **Partner drops ~50k JSON files/day into S3; ingest only new ones, cheaply, every 30 minutes.** →
   Auto Loader with file notification/managed file events, `availableNow` in a job scheduled every
   30 minutes (or file-arrival trigger).
2. **Finance analysts (SQL-only) load ~20 CSVs nightly; re-runs must not duplicate.** → `COPY INTO`.
3. **New column `coupon_code` appears; pipeline must pick it up automatically.** → Auto Loader
   `addNewColumns` (expect one failure + restart; jobs retry) with sink `mergeSchema`.
4. **Data contract: unexpected columns must not be loaded, but don't lose them.** → `rescue` mode;
   monitor `_rescued_data`.
5. **Mirror a PostgreSQL orders table including deletes, near-real-time, minimal code.** → Lakeflow
   Connect managed PostgreSQL connector (logical replication).
6. **Ingest Salesforce Opportunities into UC with no code.** → Managed Salesforce connector.
7. **Daily FX rates from a REST API with no connector.** → Notebook task calling API (token from
   secrets) → volume/table; orchestrated by Lakeflow Jobs.
8. **Upload a 2 MB product-mapping CSV once.** → Upload UI → managed table.
9. **Reading a 300M-row table over JDBC takes hours on one connection.** → set `partitionColumn`,
   bounds, `numPartitions` (or use CDC connector for incremental).

## Common traps

| Trap | Reality |
|---|---|
| "COPY INTO reloads all files each run" | It skips already loaded files (unless `force`) |
| "Auto Loader needs streaming 24/7" | `availableNow` runs as scheduled batch |
| "addNewColumns never fails" | It **fails once**, updates schema, succeeds on restart |
| "Auto Loader infers JSON numbers as numbers" | Defaults to **strings** for JSON/CSV unless `inferColumnTypes`/hints |
| "Use JDBC full reload daily for a huge OLTP table" | Use CDC connector (incremental) |
| "Store files in DBFS root" | Use UC **volumes** |

## Must-know checklist

- [ ] Auto Loader vs COPY INTO: scale, tracking, schema handling
- [ ] Four schema evolution modes and their behaviour
- [ ] `availableNow` meaning
- [ ] Directory listing vs file notification
- [ ] When managed connector vs standard connector vs partner vs custom code
- [ ] JDBC parallel read options & secrets
- [ ] Flatten nested JSON (explode, dot, from_json, VARIANT)

Labs: [`labs.md`](labs.md) · Practice: [`../practice-questions/domain-2-questions.md`](../practice-questions/domain-2-questions.md)
