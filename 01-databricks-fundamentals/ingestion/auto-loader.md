# Auto Loader (`cloudFiles`) — Incremental File Ingestion, Detection Modes, Schema Inference & Evolution, Rescued Data

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 2.3 (Auto Loader in batch modes with schema enforcement/evolution), 2.6 (choose ingestion method) · [Professional](../../certifications/data-engineer-professional/README.md) Sections 1.4 (production streaming with Lakeflow Pipelines and Auto Loader), 2.1 (many formats from cloud storage)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Auto Loader** | Databricks' incremental file ingester (`cloudFiles` source): finds and loads only new files from cloud storage. | Ingesting landing-zone files reliably at any scale, with schema inference and evolution. |
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **Checkpoint** | A folder where a stream records which data it has processed and its state. | Lets a stream restart exactly where it stopped, without duplicates or gaps. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Schema evolution** | Allowing a table's columns to change (e.g. new columns) when new data arrives. | Ingestion keeps working when sources add fields. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
| **Cloud object storage** | Cheap, unlimited file storage in the cloud (Amazon S3 on AWS). | Where all your table data physically lives, in your own cloud account. |
| **External location** | A Unity Catalog object pairing a cloud storage path with a storage credential. | Controls who may read/write files or create tables at that path. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
<!-- terms:end -->

## Definition

**Auto Loader** incrementally and efficiently processes **new files** as they arrive in cloud
storage or UC volumes. It is a Structured Streaming source named **`cloudFiles`** that remembers
which files it has already ingested (in a RocksDB store inside the **checkpoint**), so each file is
processed **exactly once** — whether you run it continuously or as a scheduled batch with
`availableNow`.

## Plain-English Analogy

A **mailroom clerk** with a logbook. Every time mail arrives in the inbox, the clerk logs each
envelope's ID, opens only envelopes not already in the logbook, and files their contents. If new
forms appear with an extra field, the clerk can add a column to the filing system (schema
evolution) — and anything unreadable goes into a "rescued" tray instead of the bin.

## Purpose

Listing a bucket with millions of files on every run and re-reading old files is slow and costly;
hand-tracking "which files did I load?" is error-prone. Auto Loader solves discovery, exactly-once
tracking, schema inference, and schema drift for file sources.

## How It Works

```mermaid
flowchart LR
    subgraph Src["Cloud storage / volume"]
        F1[day1/a.json]
        F2[day1/b.json]
        F3["day2/c.json (new)"]
    end
    subgraph AL["Auto Loader (cloudFiles)"]
        D{"Discovery:<br/>directory listing OR<br/>file notification / file events"}
        CK[("Checkpoint:<br/>RocksDB of seen files<br/>+ stream offsets")]
        SL[("schemaLocation:<br/>inferred schema versions")]
    end
    F3 --> D
    D -->|"only unseen files"| P[Parse + apply schema<br/>+ _rescued_data] --> T[(Delta table: bronze)]
    D <--> CK
    P <--> SL
```

1. **Discovery** finds candidate files: either by **directory listing** (default) or by consuming
   **file events** (file notification mode / managed file events), which avoids listing.
2. The **checkpoint** records which files have been processed → new runs pick up only new files;
   restarts are exactly-once.
3. The first run **infers a schema** from a sample of files and stores it at **`schemaLocation`**;
   later runs reuse it.
4. Files are parsed; values that don't fit the schema go into the **rescued data column**
   (`_rescued_data`) instead of being silently lost.
5. Records are written to a Delta table (usually bronze), with schema evolution behaviour set by
   `cloudFiles.schemaEvolutionMode`.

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

### Figure 3 — Where volumes sit in Unity Catalog

![Unity Catalog object model diagram, focused on volume](https://docs.databricks.com/aws/en/assets/images/object-model-volume-d472dba24dca8002ff629cde896d4753.png)

*Source: [Databricks docs — volumes](https://docs.databricks.com/aws/en/volumes/)*

**How to read it, step by step**

1. Top: **metastore** → **catalog** → **schema** (the same three-level namespace as tables).
2. Inside a schema, a **volume** sits next to tables, views, functions and models.
3. A volume governs **files** (CSV, JSON, images, PDFs, wheels) rather than rows; its path is `/Volumes/<catalog>/<schema>/<volume>/...`.
4. Volumes are *managed* (storage handled by Unity Catalog) or *external* (pointing at an external location you control).

**What it means for you:** Volumes replace DBFS mounts: file access gets the same GRANT-based permissions and auditing as tables. Auto Loader and COPY INTO commonly read landing files from a volume.

**Exam angle:** Associate §1/§2/§7: non-tabular files → **volume**; privileges are `READ VOLUME` / `WRITE VOLUME`; path format `/Volumes/c/s/v/`.
<!-- visuals:end -->

## Key Concepts

### File detection modes

| Mode | How | Pros | Cons | When |
|---|---|---|---|---|
| **Directory listing** (default) | Lists the input path each micro-batch (optimized incremental listing) | No setup, no extra permissions | Listing cost grows with file count | Few files, POCs, low volume |
| **File notification** | Cloud notifications (S3 → SNS/SQS, Event Grid → Queue, Pub/Sub) consumed by Auto Loader; `cloudFiles.useNotifications = true` | Scales to millions of files; no full listing | Needs cloud permissions to create notification resources | High volume, many files, long-lived streams |
| **Managed file events** (newer) | UC external location tracks file events centrally; `cloudFiles.useManagedFileEvents = true` | Notification-like scalability without per-stream queues | Requires file events enabled on the external location | Recommended for UC external locations |

### Schema inference & evolution

| Option | Purpose |
|---|---|
| `cloudFiles.format` | `json`, `csv`, `parquet`, `avro`, `orc`, `text`, `binaryFile`, `xml` |
| `cloudFiles.schemaLocation` | Where inferred schema (and its evolution history) is stored — **required for inference** outside pipelines |
| `cloudFiles.inferColumnTypes` | For JSON/CSV infer real types (default: everything as **STRING** for these text formats) |
| `cloudFiles.schemaHints` | Override specific inferred types: `"amount DECIMAL(10,2), ts TIMESTAMP"` |
| `schema(...)` | Provide full schema explicitly (no inference) |
| `cloudFiles.schemaEvolutionMode` | What to do when new columns appear (below) |
| `rescuedDataColumn` | Name of the rescued column (default `_rescued_data`) |

**Schema evolution modes:**

| Mode | New column appears → | Use when |
|---|---|---|
| **`addNewColumns`** (default when no schema provided) | Stream **fails** with `UnknownFieldException`, updates the schema at `schemaLocation`; **on restart** the new column is included | You want new columns automatically, with a restart (jobs auto-retry handles it) |
| **`rescue`** | Schema never evolves; unexpected columns go into `_rescued_data`; stream doesn't fail | Fixed contract, but don't lose data |
| **`failOnNewColumns`** | Stream fails; schema **not** updated until you change it manually | Strict contract; humans must approve |
| **`none`** (default when a schema is provided) | New columns **ignored** (not rescued unless `rescuedDataColumn` set) | Only listed columns matter |

```mermaid
flowchart TD
    N["File arrives with new column 'coupon'"] --> M{"schemaEvolutionMode"}
    M -->|addNewColumns| A["Fail once → schema updated → restart → column added ✅"]
    M -->|rescue| R["No failure; 'coupon' JSON goes to _rescued_data"]
    M -->|failOnNewColumns| F["Fail; manual schema update needed"]
    M -->|none| X["Ignored silently"]
```

**Rescued data column** also captures values with **type mismatches** (e.g. `"abc"` in an INT
column) and **case-mismatched** column names — so bad data is visible, not dropped.

### Triggers: streaming vs "batch mode" (Associate 2.3)

| Trigger | Behaviour |
|---|---|
| `trigger(availableNow=True)` | Process **all files available now** (in multiple batches, respecting rate limits), then **stop** → incremental batch on a schedule |
| `trigger(processingTime="1 minute")` | Run continuously, micro-batch every minute |
| default (no trigger) | Continuous micro-batches ASAP |

"Auto Loader in batch mode" on the exam = scheduled job with **`availableNow`** (the old
`trigger(once=True)` is deprecated).

### Rate limiting

`cloudFiles.maxFilesPerTrigger` (default 1000), `cloudFiles.maxBytesPerTrigger` — cap each batch.

### Other useful options

| Option | Use |
|---|---|
| `cloudFiles.includeExistingFiles` | Default true — process files already in the path at first start |
| `cloudFiles.allowOverwrites` | Re-process files overwritten in place |
| `pathGlobFilter` / glob in path | Only matching files |
| `cloudFiles.cleanSource` | Move/delete source files after processing (retention) |
| `header`, `sep`, `multiLine` | Format options (CSV/JSON) |
| `_metadata` column | `_metadata.file_path`, `file_name`, `file_modification_time` for lineage |

## Code You Should Recognize

```python
(spark.readStream
   .format("cloudFiles")
   .option("cloudFiles.format", "json")
   .option("cloudFiles.schemaLocation", "/Volumes/main/bronze/_schemas/orders")
   .option("cloudFiles.inferColumnTypes", "true")
   .option("cloudFiles.schemaHints", "amount DECIMAL(12,2)")
   .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
   .load("/Volumes/main/raw/landing/orders/")
   .select("*", "_metadata.file_path")
 .writeStream
   .option("checkpointLocation", "/Volumes/main/bronze/_checkpoints/orders")
   .option("mergeSchema", "true")                 # let the Delta sink accept new columns
   .trigger(availableNow=True)
   .toTable("main.bronze.orders"))
```

In a **Lakeflow Spark Declarative Pipeline**, checkpoints and schema locations are managed for you:

```sql
CREATE OR REFRESH STREAMING TABLE bronze_orders
AS SELECT *, _metadata.file_path AS source_file
FROM STREAM read_files('/Volumes/main/raw/landing/orders/', format => 'json',
                        schemaHints => 'amount DECIMAL(12,2)');
```

```python
from pyspark import pipelines as dp

@dp.table(comment="Raw orders")
def bronze_orders():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .load("/Volumes/main/raw/landing/orders/"))
```

## Auto Loader vs COPY INTO vs plain file stream

| | **Auto Loader** | **COPY INTO** | `readStream.format("json")` (plain) |
|---|---|---|---|
| Interface | Streaming (`cloudFiles`) | SQL command | Streaming |
| Scale (files) | Millions+ (notifications) | Thousands | Lists every batch, poor at scale |
| Exactly-once tracking | Checkpoint (RocksDB) | Table-level load history | Checkpoint |
| Schema inference/evolution | ✅ rich, rescue | Basic (`mergeSchema`) | Manual |
| Run style | Continuous or availableNow | Re-runnable batch, idempotent | Streaming |
| Best for | **Default for file ingestion**, growing directories, pipelines | Simple SQL-only ad hoc/scheduled loads, smaller volumes | — |

## Use Cases

- Partner drops thousands of JSON files per hour into S3 → Auto Loader with file events,
  `availableNow` every 15 minutes.
- IoT CSVs with occasional new columns → `addNewColumns` + `_rescued_data` monitoring.
- Production bronze ingestion inside a declarative pipeline.

## When NOT to use

- Database tables or SaaS sources → Lakeflow Connect / JDBC, not file ingestion.
- One-off load of a few files → `COPY INTO`, `read_files`, or upload UI.
- Kafka/Kinesis → Structured Streaming Kafka/Kinesis sources.

## Why It's Important

- **Exam:** Associate 2.3 and 2.6; Professional 1.4. Expect: modes, `schemaLocation`,
  `availableNow`, `_rescued_data`, evolution mode behaviours, Auto Loader vs COPY INTO.

## Pricing

Compute used by the stream/job; file notification mode reduces cloud listing API costs.

## Hands-on Lab

Drop 2 JSON files into a volume, run the Auto Loader code with `availableNow`, add a third file with a
new column, re-run (observe the failure + schema update with `addNewColumns`), re-run again (column
appears). See [Associate Domain 2 labs](../../certifications/data-engineer-associate/domain-2-data-ingestion-and-loading/labs.md).

## Exam Tips

- "Incrementally ingest **new files**, millions of files, exactly-once" → **Auto Loader**.
- "Run on a schedule, process what's there, then stop" → **`trigger(availableNow=True)`**.
- `addNewColumns` → **fails then evolves on restart**. `rescue` → never fails, extras in
  `_rescued_data`. `failOnNewColumns` → fails, manual fix. `none` → ignore.
- JSON/CSV inferred as **strings** unless `inferColumnTypes` or hints.
- Need **schemaLocation** for inference (outside pipelines) and **checkpointLocation** for progress.

## Related Terms

[COPY INTO & file ingestion](copy-into-and-file-ingestion.md) · [Structured Streaming](../streaming/structured-streaming.md) ·
[Declarative pipelines](../pipelines/lakeflow-declarative-pipelines.md) · [Volumes](../platform/workspace-notebooks-and-volumes.md)
