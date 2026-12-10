# Spark Structured Streaming on Databricks — Triggers, Output Modes, Checkpoints, Watermarks, Stateful Ops, foreachBatch, Joins

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Section 2.1 (streaming/incremental patterns) · [Professional](../../certifications/data-engineer-professional/README.md) Sections 1.4, 1.8, **1.12** (watermarks, output modes, foreachBatch, checkpoints, exactly-once), 2.1 (Kafka/Kinesis/Pub/Sub)
> *Concepts first: [`../../00-foundations/08-batch-streaming-and-cdc.md`](../../00-foundations/08-batch-streaming-and-cdc.md).*

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
| **Output mode** | What a streaming query writes each batch: append (new rows), update (changed rows), complete (everything). | Must match the query type and sink. |
| **Checkpoint** | A folder where a stream records which data it has processed and its state. | Lets a stream restart exactly where it stopped, without duplicates or gaps. |
| **Watermark** | A moving cut-off (latest event time minus a delay) after which late data is ignored. | Bounds the memory streaming aggregations and joins need. |
| **State / stateful** | Information a stream must remember between batches (running counts, open windows, dedup keys). | Enables aggregations and joins on streams; must be bounded with watermarks. |
| **Kafka / Kinesis** | Message streaming services that carry real-time events. | Common streaming sources for Structured Streaming. |
| **DataFrame** | A table-like object in code (rows and named columns) that Spark processes in parallel. | The main way to transform data in Python/Scala; same engine as SQL. |
| **Idempotent** | Safe to run more than once with the same result (no duplicates). | Retries and re-runs don't corrupt data. |
| **MERGE** | SQL upsert: update matching rows, insert new ones (and optionally delete) in one atomic command. | Applying changes or deduplicating into a target table. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
<!-- terms:end -->

## Definition

**Structured Streaming** is Spark's stream-processing engine: you write the **same DataFrame/SQL
code** as batch, and Spark runs it **incrementally** over an unbounded input, treating the stream as
a table that grows forever. Progress and state are persisted in a **checkpoint** so the query can
restart with **exactly-once** results.

## Plain-English Analogy

A **conveyor-belt sushi bar's ledger**. Plates (records) keep arriving; the bookkeeper processes
them in small batches, updates totals, and writes a bookmark (checkpoint) after each batch. If the
bookkeeper faints, the replacement reads the bookmark and continues — no plate counted twice.

## How It Works

![Structured Streaming programming model: the data stream is treated as an unbounded input table; each trigger, new rows are appended to the input table and the query updates the result table](https://spark.apache.org/docs/latest/img/structured-streaming-stream-as-a-table.png)

*Source: [Spark Structured Streaming Programming Guide](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html). The picture says: every new record in the stream is like a new row appended to an ever-growing input table. Your query is defined on that table as if it were static; each **trigger**, Spark computes only what the new rows change, updates the **result table**, and writes the changed part to the sink according to the **output mode**.*

```mermaid
sequenceDiagram
    participant Src as Source (Kafka / Delta / Auto Loader)
    participant Q as Streaming query
    participant CK as Checkpoint (offsets + commits + state)
    participant Sink as Sink (Delta table)
    loop each trigger (micro-batch N)
        Q->>CK: read last committed offsets
        Q->>Src: fetch records after offsets (bounded by maxFiles/maxOffsets)
        Q->>CK: write offsets for batch N (write-ahead log)
        Q->>Q: process (stateful ops update state store)
        Q->>Sink: write batch N (idempotent per batch id)
        Q->>CK: write commit for batch N
    end
```

Exactly-once = **replayable source** (offsets) + **checkpoint WAL** + **idempotent sink** (Delta
records `txnAppId/txnVersion` per batch so a replayed batch isn't written twice).

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Programming model — input table → query → result table → sink, each trigger

![Structured Streaming programming model](https://spark.apache.org/docs/latest/img/structured-streaming-model.png)

*Source: [Apache Spark docs — getting-started.html](https://spark.apache.org/docs/latest/streaming/getting-started.html)*

**How to read it, step by step**

1. Time runs left → right in **triggers** (1, 2, 3…).
2. At each trigger, new rows enter the **input table**; the **query** updates the **result table**.
3. The **output mode** decides what is written to the sink: **append** (only new result rows), **update** (changed rows), **complete** (whole result).
4. A **checkpoint** location stores progress so a restarted query continues from the last processed offset.

**What it means for you:** Triggers + output modes are the two dials of every streaming write, and the checkpoint is what makes it fault-tolerant (exactly-once to Delta).

**Exam angle:** Associate §2 / Professional §2: `trigger(availableNow=True)` = process everything available then stop (incremental batch); append mode is required for most file/Delta sinks without aggregation.

### Figure 2 — Worked example — running word counts across triggers

![Word count streaming example](https://spark.apache.org/docs/latest/img/structured-streaming-example-model.png)

*Source: [Apache Spark docs — getting-started.html](https://spark.apache.org/docs/latest/streaming/getting-started.html)*

**How to read it, step by step**

1. Each trigger's new lines are counted and **merged with the previous counts** (state).
2. In complete mode the full updated count table is output each time.
3. Trigger 1 counts "cat dog" → cat 1, dog 1; trigger 2 adds "dog owl" → dog 2, owl 1 (state carried over).

**What it means for you:** Aggregations need **state** carried between micro-batches, stored with the **checkpoint**. Changing the query in ways that alter the state schema can make the old checkpoint unusable.

**Exam angle:** Professional §2: stateful queries require a checkpoint; changing the query can invalidate it.

### Figure 3 — Event-time windows — counts per 10-minute window sliding every 5 minutes

![Window operations](https://spark.apache.org/docs/latest/img/structured-streaming-window.png)

*Source: [Apache Spark docs — apis-on-dataframes-and-datasets.html](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)*

**How to read it, step by step**

1. Each event is assigned to every window its **event time** falls into (sliding windows overlap).
2. Counts are kept per window × key.
3. With 10-min windows sliding every 5 min, an event at 12:07 falls in both 12:00–12:10 and 12:05–12:15.
4. Result rows are keyed by (window, word).

**What it means for you:** Group by *when the event happened* (event time), not when it arrived (processing time) — so late-arriving events still count in the right window.

**Exam angle:** Professional §3: `window(col, '10 minutes', '5 minutes')`.

### Figure 4 — Late data — an old event updates an old window

![Handling late data](https://spark.apache.org/docs/latest/img/structured-streaming-late-data.png)

*Source: [Apache Spark docs — apis-on-dataframes-and-datasets.html](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)*

**How to read it, step by step**

1. An event generated at 12:04 arrives at 12:11; Spark still updates the 12:00–12:10 window because it keeps that window's **state**.
2. Without limits the engine would keep every old window's state forever in case more late data arrives.
3. Watermarks (next figures) tell Spark when it may safely drop old state.

**What it means for you:** Late data handling is a trade-off: keep state longer (more correct, more memory) or drop it sooner (less memory, late events ignored).

**Exam angle:** Professional §3.

### Figure 5 — Watermark in append mode

![Watermarking in append mode](https://spark.apache.org/docs/latest/img/structured-streaming-watermark-append-mode.png)

*Source: [Apache Spark docs — apis-on-dataframes-and-datasets.html](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)*

**How to read it, step by step**

1. A window's count is written **once**, only after the watermark passes the window's end (it can no longer change).
2. Each window appears in the output exactly once, with its final count.
3. Latency = window length + watermark delay, because Spark waits until late data can no longer change the result.

**What it means for you:** Append mode = final results only, at the cost of output latency — required for sinks that can't update rows (files, append-only Delta).

**Exam angle:** Professional §3: windowed aggregation to a Delta table in append mode requires a watermark.

### Figure 6 — Tumbling vs sliding vs session windows

![Types of time windows](https://spark.apache.org/docs/latest/img/structured-streaming-time-window-types.jpg)

*Source: [Apache Spark docs — apis-on-dataframes-and-datasets.html](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)*

**How to read it, step by step**

1. **Tumbling:** fixed size, no overlap (each event in exactly one window).
2. **Sliding:** fixed size, overlapping (an event can be in several).
3. **Session:** dynamic size — a window stays open while events keep arriving within a gap.

**What it means for you:** Pick by question: hourly totals → tumbling; moving average → sliding; user visits → session.

**Exam angle:** Professional §3: `window()` vs `session_window()`.

### Figure 7 — Spark UI — Structured Streaming query statistics

![Structured Streaming query statistics](https://spark.apache.org/docs/latest/img/webui-structured-streaming-detail.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. Charts: **input rate** (rows/s arriving), **process rate** (rows/s processed), **batch duration**, input rows per batch.
2. If input rate stays above process rate, the query **falls behind** (growing backlog).
3. **Batch duration** close to or above the trigger interval means each micro-batch takes longer than the time between batches — the stream will lag.
4. **State rows / memory** charts (for stateful queries) show whether state is bounded by a watermark or growing forever.

**What it means for you:** The health check for a stream: process rate must keep up with input rate, and state must stay bounded.

**Exam angle:** Professional §4: monitor streaming lag (also via `StreamingQueryListener` / pipeline event log).

### Figure 8 — Reference flow — streaming and change data capture (CDC)

![Spark Structured Streaming architecture on Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-streaming-cdc-05188366dc97a320f5318faacfaf0b1c.png)

*Source: [Databricks docs — lakehouse-architecture/reference#streaming-and-change-data-capture-cdc](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#streaming-and-change-data-capture-cdc)*

**How to read it, step by step**

1. **Left: message queues/streams** — Apache Kafka (or Amazon MSK) and Amazon Kinesis carry events (clicks, IoT readings) and database change events (CDC).
2. **Structured Streaming** (the streaming engine inside Spark, used by both notebooks and Lakeflow pipelines) reads the stream continuously or in micro-batches.
3. **CDC data** flows into **AUTO CDC** (formerly APPLY CHANGES) in a pipeline, which applies inserts/updates/deletes in the right order to a target table (SCD type 1 or 2).
4. **Delta tables in Unity Catalog** are the sink; they are immediately queryable by SQL/BI and can themselves be read as a stream by the next layer.

**What it means for you:** Streaming on Databricks is "the same tables, updated continuously". A Delta table can be both a streaming *sink* and a streaming *source*, which is how bronze → silver → gold stays incremental.

**Exam angle:** Professional §2–3: Kafka/Kinesis → Structured Streaming; ordered upserts from a change feed → AUTO CDC (`SEQUENCE BY`), SCD Type 2 → `STORED AS SCD TYPE 2`.
<!-- visuals:end -->

## Key Concepts & Code

### Anatomy of a query

```python
from pyspark.sql import functions as F

q = (spark.readStream
       .table("main.bronze.events")                       # Delta source (append-only)
     .withWatermark("event_time", "10 minutes")
     .groupBy(F.window("event_time", "5 minutes"), "device_id")
     .agg(F.count("*").alias("n"), F.avg("temp").alias("avg_temp"))
     .writeStream
       .outputMode("append")                              # with watermark: emit finalized windows
       .option("checkpointLocation", "/Volumes/main/silver/_chk/device_5min")
       .trigger(processingTime="1 minute")
       .toTable("main.silver.device_5min"))
```

### Triggers

| Trigger | Behaviour | Use |
|---|---|---|
| default (unspecified) | Next micro-batch as soon as previous finishes | Low latency |
| `processingTime="1 minute"` | Fixed interval micro-batches | Steady near-real-time |
| `availableNow=True` | Process all available data in batches, then **stop** | Scheduled incremental batch (cost-efficient) |
| `once=True` | (deprecated) single batch | Use availableNow |
| `continuous="1 second"` | Experimental continuous processing | Rare |
| **Real-time mode** (Databricks) | Sub-second latency for supported queries | Ultra-low-latency use cases |

### Output modes

| Mode | Emits | Allowed with |
|---|---|---|
| **Append** (default) | Only new rows that will **never change** | Stateless queries; aggregations **only with a watermark** (emit window when finalized) |
| **Update** | Rows changed in this batch | Aggregations (state updates) — sink must support upserts (use `foreachBatch` + MERGE for Delta) |
| **Complete** | Entire result table every batch | Aggregations only; small results (state grows) |

### Watermarks & late data

- `withWatermark("event_time", "10 minutes")`: watermark = max(event_time seen) − 10 min.
- Windows whose end < watermark are **finalized** (emitted in append mode) and their **state
  dropped**.
- Records older than the watermark are **dropped** (may be ignored).
- Longer threshold = more tolerance to lateness, **more state & latency**; shorter = less state,
  more dropped data.

![Windowed aggregation with watermark in update mode: late data within the threshold updates older windows; data older than the watermark is ignored](https://spark.apache.org/docs/latest/img/structured-streaming-watermark-update-mode.png)

*Source: [Spark Structured Streaming Programming Guide — Handling late data and watermarking](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html#handling-late-data-and-watermarking). Follow the dashed watermark line rising as event time advances: a late event that lands above the line updates its (older) window; one below the line is dropped because that window's state has been cleaned up.*

### Windows

```python
F.window("event_time", "10 minutes")                       # tumbling
F.window("event_time", "10 minutes", "5 minutes")          # sliding (10-min windows every 5 min)
F.session_window("event_time", "30 minutes")               # session (gap-based)
```

### Stateful operations

| Operation | State | Bound it with |
|---|---|---|
| Windowed aggregation | Per window × key | Watermark |
| `dropDuplicates(["id"])` streaming | All seen ids | `withWatermark` + `dropDuplicatesWithinWatermark(["id"])` or include event time in keys |
| Stream-stream join | Buffered rows from both sides | Watermarks on both + time-range join condition |
| `transformWithState` / `applyInPandasWithState` | Custom | Timeouts/TTL |

State lives in a **state store** (RocksDB recommended on Databricks:
`spark.sql.streaming.stateStore.providerClass` → RocksDB) inside the checkpoint.

### Joins

| Join | Notes |
|---|---|
| **Stream–static** | Each micro-batch joins to the **latest version** of the static Delta table at that batch; no state; static table updates aren't retroactively applied to past results |
| **Stream–stream** | Needs watermarks + time constraints to bound state; inner/outer (outer needs watermark) |

### foreachBatch (Professional 1.12)

Runs arbitrary **batch** code on each micro-batch DataFrame — the way to **MERGE/upsert** into Delta,
write to multiple sinks, or call non-streaming APIs.

```python
def upsert_to_gold(batch_df, batch_id):
    latest = (batch_df.withColumn("rn", F.row_number().over(
                 Window.partitionBy("id").orderBy(F.col("ts").desc()))).filter("rn = 1").drop("rn"))
    (DeltaTable.forName(spark, "main.gold.status").alias("t")
        .merge(latest.alias("s"), "t.id = s.id")
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())

(spark.readStream.option("readChangeFeed", "true").table("main.silver.status_events")
   .writeStream.foreachBatch(upsert_to_gold)
   .option("checkpointLocation", "/Volumes/main/gold/_chk/status")
   .trigger(availableNow=True).start())
```

Idempotency note: foreachBatch gives **at-least-once** for arbitrary sinks; make writes idempotent
(MERGE on keys, or Delta `txnAppId`/`txnVersion` options keyed by `batch_id`) for exactly-once.

### Checkpoints — rules

- **One checkpoint per query**, never shared; store in a UC volume or cloud path.
- Deleting/changing the checkpoint = the query **starts over** (reprocess or skip data depending on
  starting position).
- Some query changes are incompatible with an existing checkpoint (changing aggregation keys,
  stateful ops, number of shuffle partitions for stateful queries) → new checkpoint/full refresh.
- Changing **filters/projections** of stateless queries is generally allowed.

### Reading Delta tables as streams

| Option | Purpose |
|---|---|
| `readStream.table(t)` | Append-only source; fails on update/delete commits |
| `skipChangeCommits=true` | Ignore update/delete commits |
| `readChangeFeed=true` | Consume CDF (inserts/updates/deletes) |
| `startingVersion` / `startingTimestamp` | Where to begin |
| `maxFilesPerTrigger` / `maxBytesPerTrigger` | Rate limits |

### Monitoring

`q.status`, `q.lastProgress`, `q.recentProgress` (inputRowsPerSecond vs processedRowsPerSecond,
batch duration, state rows), Spark UI **Structured Streaming** tab, `StreamingQueryListener`, and
for pipelines the event log. **Backlog growing** (input rate > processing rate) → scale or
optimize.

## Use Cases

- 5-minute device aggregations with 10-minute lateness tolerance.
- Kafka → bronze → silver with dedupe within watermark.
- CDF-driven gold upserts with foreachBatch.

## When NOT to

- Standard medallion with no custom sinks → declarative pipelines (less to manage).
- Huge `complete` mode results → state/memory blow-up.

## Why It's Important

- **Exam:** Professional 1.12 is a dense objective; Associate expects streaming vs batch vs
  incremental literacy.

## Hands-on Lab

Write a windowed aggregation with a watermark using `rate` source or files; try append vs update
output; kill and restart the query to observe checkpoint recovery. See
[Professional Domain 1 labs](../../certifications/data-engineer-professional/domain-1-code-development-python-sql/labs.md).

## Exam Tips

- Aggregation + **append** mode requires a **watermark**.
- **Update** mode to Delta needs **foreachBatch + MERGE**.
- **Complete** mode rewrites full result — only for small aggregates.
- Exactly-once = checkpoint + replayable source + idempotent sink.
- `availableNow` = incremental batch then stop.
- Stream-static join uses the **current** static snapshot each batch.
- Each stream must have its **own checkpoint**.

## Related Terms

[Auto Loader](../ingestion/auto-loader.md) · [Declarative pipelines](../pipelines/lakeflow-declarative-pipelines.md) ·
[CDF](../delta-lake/change-data-feed-and-uniform.md) · [Lakeflow Connect message buses](../ingestion/lakeflow-connect.md)
