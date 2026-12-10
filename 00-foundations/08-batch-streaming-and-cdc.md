# Batch, Incremental, Streaming & Change Data Capture (CDC) — Concepts Before Tools

> **Appears in:** Foundation for [Associate](../certifications/data-engineer-associate/README.md) Section 2.1 (batch, streaming, incremental patterns) and [Professional](../certifications/data-engineer-professional/README.md) Sections 1.4, 1.7, 1.8, 1.12 (streaming semantics, CDC/SCD) and 2.2–2.3 (CDC ingestion).

## Definition

- **Batch** processing handles a **bounded** dataset at once ("all of yesterday's orders").
- **Incremental** processing handles **only what's new or changed** since the last run — can be
  run as a batch on a schedule or as a stream.
- **Streaming** processes an **unbounded**, continuously arriving dataset, record by record or in
  small micro-batches, with low latency.
- **Change Data Capture (CDC)** is capturing every insert, update, and delete made in a source
  database as a stream of change events, so a target can be kept in sync without re-copying the
  whole table.

## Plain-English Analogy

Keeping a library catalog up to date:

- **Full batch reload** — every night, throw away the catalog and re-type every book. Simple,
  wasteful.
- **Incremental** — every night, only add the books returned or bought today (you remember a
  "last processed" bookmark).
- **Streaming** — a librarian updates the catalog the moment each book crosses the desk.
- **CDC** — instead of re-reading shelves, you subscribe to the front desk's logbook: "10:02
  book X checked out, 10:05 book Y re-shelved, 10:07 book Z discarded" and replay it.

## Purpose

Full reloads become impossibly slow and expensive as data grows. Incremental and streaming
patterns process each record roughly once. CDC lets you mirror operational databases (orders,
accounts) into the lakehouse with deletes and updates applied correctly.

## How It Works

### The three ingestion patterns compared

```mermaid
flowchart TB
    subgraph B["Full batch"]
        b1[(Source: 100M rows)] -->|"every run reads ALL"| b2[(Target overwritten)]
    end
    subgraph I["Incremental batch"]
        i1[(Source)] -->|"only rows/files after<br/>the last bookmark"| i2[(Target appended/merged)]
        i3["State: checkpoint /<br/>file log / watermark column"] -.-> i1
    end
    subgraph S["Streaming"]
        s1[[Unbounded source<br/>Kafka / files arriving]] -->|"continuous micro-batches"| s2[(Target updated<br/>within seconds)]
        s3["Checkpoint: offsets + state"] -.-> s1
    end
```

The key insight for Databricks: **incremental and streaming are the same engine**. A Structured
Streaming query run with `trigger(availableNow=True)` processes all new data since the last
checkpoint and then **stops** — an *incremental batch*. Run with a processing-time trigger, the
same query keeps running — *streaming*. So "streaming" on the exam often means "incremental with
checkpoints", not necessarily "sub-second".

| | Full batch | Incremental (scheduled) | Continuous streaming |
|---|---|---|---|
| Latency | Hours | Minutes–hours | Seconds |
| Cost | Highest per run | Low | Always-on compute |
| Complexity | Lowest | Medium (needs state) | Highest |
| Typical tool on Databricks | CTAS / `INSERT OVERWRITE` | Auto Loader `availableNow`, `COPY INTO`, triggered pipelines | Continuous pipelines, Structured Streaming |

### How "what's new" is tracked

| Technique | How it works | Weakness |
|---|---|---|
| **High-water mark column** | `WHERE updated_at > last_max` | Misses deletes; relies on reliable timestamps |
| **File tracking** | Remember which files were already loaded (Auto Loader, `COPY INTO`) | Only for file sources |
| **Offsets** | Remember position in a log (Kafka offsets) | Retention: data may expire before you read it |
| **CDC log** | Read the database's transaction log (binlog, WAL, SQL Server CDC) | Needs connector + permissions |
| **Change Data Feed** | Read row-level changes recorded by a Delta table | Must be enabled on the table |

### Change Data Capture

```mermaid
sequenceDiagram
    participant App as Application
    participant DB as Source DB (Postgres)
    participant Log as Transaction log (WAL)
    participant C as CDC connector
    participant T as Lakehouse target
    App->>DB: INSERT order 7 (status=new)
    DB->>Log: +I order 7
    App->>DB: UPDATE order 7 status=shipped
    DB->>Log: +U order 7
    App->>DB: DELETE order 3
    DB->>Log: -D order 3
    C->>Log: read changes since last LSN
    C->>T: change events: (7,I),(7,U),(3,D) with sequence numbers
    Note over T: apply in sequence order: upsert 7, delete 3<br/>(SCD1 = overwrite, SCD2 = keep history)
```

A CDC event typically carries: the **key**, the **operation** (insert/update/delete), the **new
values** (and sometimes old values), and a **sequence number or timestamp** (log sequence
number, LSN). The sequence number matters because events can arrive **out of order** — the target
must apply them by sequence, not by arrival. On Databricks:

- **Lakeflow Connect** managed connectors read CDC from SQL Server, MySQL, PostgreSQL, Salesforce,
  etc. (Professional 2.3).
- **AUTO CDC** in declarative pipelines applies change events to a target as SCD Type 1 or 2,
  handling ordering via `SEQUENCE BY` (Professional 1.7, 2.2).

### Streaming concepts you must know cold

| Concept | Meaning |
|---|---|
| **Event time** | When the event *happened* (timestamp in the record). |
| **Processing time** | When the system *processed* it. |
| **Late data** | Events that arrive after later-timestamped events (network delays, offline phones). |
| **Window** | A time bucket for aggregation: **tumbling** (fixed, non-overlapping, e.g. every 5 min), **sliding** (overlapping, e.g. 10-min window every 5 min), **session** (closes after a gap of inactivity). |
| **Watermark** | "I'll wait this long for late data, then finalize." E.g. `withWatermark("event_time", "10 minutes")` — the engine tracks max event time seen minus 10 minutes; older windows can be finalized and their **state dropped**; even later data is ignored. |
| **State** | What a streaming query must remember between micro-batches (running counts, open windows, dedupe keys). Without a watermark, state grows forever. |
| **Checkpoint** | Durable record of progress (offsets) and state, so a restarted query resumes exactly where it left off. |
| **Output mode** | **Append** (only new final rows), **Update** (rows that changed this batch), **Complete** (whole result each time). |
| **Delivery guarantees** | At-most-once (may lose), at-least-once (may duplicate), **exactly-once** (each record affects the result once — achieved by replayable source + checkpoint + idempotent sink). |
| **Backpressure / rate limiting** | Capping how much is read per batch (`maxFilesPerTrigger`, `maxOffsetsPerTrigger`). |

![Structured Streaming watermark: late data within the watermark threshold updates its window; data later than the watermark is dropped](https://spark.apache.org/docs/latest/img/structured-streaming-watermark-update-mode.png)

*Source: [Spark Structured Streaming Programming Guide](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html). Read the chart left to right: the dashed line is the **watermark** (max event time seen so far minus the 10-minute threshold). A late event whose event time is still **above** the watermark is accepted and updates its window's count; an event whose time is **below** the watermark is too late — it is dropped, because that window's state has already been finalized and cleaned up. This is exactly the tradeoff the Professional exam tests: a longer watermark tolerates more lateness but keeps more state in memory.*

### Lambda vs Kappa (awareness)

- **Lambda**: separate batch and streaming code paths, merged at serving — double the code.
- **Kappa**: one streaming path, replay the log for reprocessing. Databricks' unified batch/stream
  engine plus Delta make a Kappa-style design natural.

## Use Cases

| Need | Pattern |
|---|---|
| Finance month-end report | Batch |
| New files land hourly in S3 | Incremental (Auto Loader, availableNow) |
| Fraud detection within seconds | Continuous streaming |
| Mirror the orders table from MySQL incl. deletes | CDC → AUTO CDC SCD1 |
| Keep history of customer attribute changes | CDC → AUTO CDC SCD2 |

## When NOT to stream

- When the business only looks once a day — a scheduled incremental run costs far less than an
  always-on cluster.
- When the source is a small static table — just read it.

## Why It's Important

- **Real world:** choosing incremental instead of full reload often cuts compute cost 10–100×.
- **Exam:** pattern selection is Associate 2.1/2.6; streaming semantics (watermarks, output modes,
  foreachBatch, checkpoints) are Professional 1.12; CDC is Professional 1.7 and 2.2–2.3.

## Hands-on Lab

Run the same Auto Loader stream twice: once with `trigger(availableNow=True)` (observe it stops)
and once with `trigger(processingTime="30 seconds")` (observe it keeps running). Drop a new file
between runs and watch only that file get processed. See Associate
[Domain 2 labs](../certifications/data-engineer-associate/domain-2-data-ingestion-and-loading/labs.md).

## Exam Tips

- "Only process new data since last run, then shut down to save cost" → **`availableNow`
  trigger** / triggered pipeline.
- "Late events up to 10 minutes must still count; limit state size" → **watermark**.
- "Exactly-once after a failure/restart" → **checkpoint** + replayable source + idempotent sink.
- "Deletes in the source must be reflected" → **CDC**, not a timestamp high-water mark.
- "Events can arrive out of order" → apply by **sequence** column (`SEQUENCE BY`).

## Related Terms

[Structured Streaming](../01-databricks-fundamentals/streaming/structured-streaming.md) ·
[Auto Loader](../01-databricks-fundamentals/ingestion/auto-loader.md) ·
[AUTO CDC & SCD](../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) ·
[Lakeflow Connect](../01-databricks-fundamentals/ingestion/lakeflow-connect.md) ·
[Change Data Feed](../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md)
