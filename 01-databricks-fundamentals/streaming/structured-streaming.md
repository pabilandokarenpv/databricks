# Spark Structured Streaming on Databricks — Triggers, Output Modes, Checkpoints, Watermarks, Stateful Ops, foreachBatch, Joins

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Section 2.1 (streaming/incremental patterns) · [Professional](../../certifications/data-engineer-professional/README.md) Sections 1.4, 1.8, **1.12** (watermarks, output modes, foreachBatch, checkpoints, exactly-once), 2.1 (Kafka/Kinesis/Pub/Sub)
> *Concepts first: [`../../00-foundations/08-batch-streaming-and-cdc.md`](../../00-foundations/08-batch-streaming-and-cdc.md).*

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
