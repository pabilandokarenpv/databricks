# Auto Loader (`cloudFiles`) — Incremental File Ingestion, Detection Modes, Schema Inference & Evolution, Rescued Data

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 2.3 (Auto Loader in batch modes with schema enforcement/evolution), 2.6 (choose ingestion method) · [Professional](../../certifications/data-engineer-professional/README.md) Sections 1.4 (production streaming with Lakeflow Pipelines and Auto Loader), 2.1 (many formats from cloud storage)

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
