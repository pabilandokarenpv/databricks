# Performance Tuning, Spark UI & Query Profile — Skew, Shuffle, Spill, Joins, Caching, OOM, Diagnostics

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 3.5 (tuning parameters, re-measure), 6.3 (skew/shuffle/spill from stage metrics), 6.5 (OOM) · [Professional](../../certifications/data-engineer-professional/README.md) Sections 5.3, 5.5 (query profile: skipping gaps, join strategies, shuffles), 8.1 (Spark UI, cluster logs, system tables, query profiles)

## Definition

Performance tuning is finding **where** a workload spends time (I/O, shuffle, compute, waiting)
and changing data layout, query shape, or configuration to remove that bottleneck. The **Spark
UI** (classic compute) and the **query profile** (serverless, SQL warehouses) are the diagnostic
tools; **cluster logs** and **system tables** add history and errors.

## Plain-English Analogy

A **traffic engineer** doesn't widen every road; they find the one intersection where cars pile
up. Skew is one lane carrying all the trucks; a shuffle is everyone changing highways at once;
spill is a parking lot so full cars circle the block.

## How It Works — the tuning loop (Associate 3.5: "apply ... and re-measure")

```mermaid
flowchart LR
    M["1 Measure<br/>run duration, Spark UI,<br/>query profile"] --> D["2 Diagnose<br/>bottleneck type"]
    D --> C["3 Change ONE thing<br/>(layout, query, config)"]
    C --> R["4 Re-measure<br/>same data, same compute"]
    R -->|"better?"| K[Keep & document]
    R -->|"worse/same"| U[Revert] --> D
```

## Key Concepts

### Spark UI map (classic compute)

| Tab | Use it to |
|---|---|
| **Jobs** | See jobs per action, duration, failed jobs |
| **Stages** | Per-stage: duration, input/output, **shuffle read/write**, **spill (memory/disk)**; **task metrics summary (min/25th/median/75th/max)** |
| **SQL / DataFrame** | Visual physical plan per query: scans (files read, pruned), joins (type), exchanges, rows per operator |
| **Executors** | Memory/disk use, GC time, failed tasks, logs (stdout/stderr) |
| **Storage** | Cached DataFrames |
| **Structured Streaming** | Input rate vs processing rate, batch duration, state size |
| **Environment** | Effective Spark configs |

### Reading stage task metrics

```mermaid
flowchart TB
    subgraph Healthy
        h["Duration: min 4s · median 5s · max 7s<br/>Spill: 0"]
    end
    subgraph Skewed
        s["Duration: min 3s · median 5s · max 14 min ⚠️<br/>Shuffle read: median 120 MB · max 38 GB ⚠️"]
    end
    subgraph Spilling
        p["Spill (memory) 220 GB · Spill (disk) 61 GB ⚠️<br/>task durations uniformly long"]
    end
```

| Symptom (stage metrics) | Diagnosis | Fixes |
|---|---|---|
| **Max task duration ≫ median**; one task's shuffle read huge | **Data skew** (hot key) | AQE skew join (on by default); salting the key; broadcast the other side; filter/handle hot keys separately; liquid clustering for skewed writes |
| Huge **shuffle read/write** sizes | Expensive **shuffle** | Broadcast small side; filter/aggregate before join; select fewer columns; avoid unnecessary `repartition`/`distinct`/`orderBy` |
| **Spill (memory/disk) > 0** | Partitions too big for executor memory | More shuffle partitions (or AQE auto); memory-optimized instances; reduce data per task; avoid huge `collect_list` |
| Many tasks of a few ms | Too many tiny partitions/files | Coalesce partitions (AQE); compact small files (`OPTIMIZE`) |
| Long time before tasks start / driver busy | Driver bottleneck: listing millions of files, big `collect` | Compact files; avoid collect; bigger driver |
| Scan reads all files despite selective filter | **No data skipping** | Liquid clustering / ZORDER on filter columns; ensure stats on those columns |
| High GC time | Memory pressure | Fewer cached objects, larger/memory-optimized workers |

### Joins (strategy selection)

| Strategy | Trigger | Notes |
|---|---|---|
| Broadcast hash join | Small side < `spark.sql.autoBroadcastJoinThreshold` or `broadcast()` hint / `/*+ BROADCAST(d) */` | No shuffle of big side; small side must fit in executor & driver memory |
| Sort-merge join | Large ⋈ large | Shuffles & sorts both sides |
| Shuffle hash join | Medium; AQE may choose | — |

```sql
SELECT /*+ BROADCAST(s) */ o.*, s.region
FROM silver.orders o JOIN silver.stores s ON o.store_id = s.store_id;
```

### Configuration knobs (classic compute; many managed automatically on serverless)

| Config | Default (typical) | Lever |
|---|---|---|
| `spark.sql.shuffle.partitions` | 200 (`auto` with AQE on Databricks) | Higher for big shuffles, lower for small data |
| `spark.sql.autoBroadcastJoinThreshold` | 10 MB (`-1` disables) | Raise to broadcast medium dimension |
| `spark.sql.adaptive.enabled` | true | Keep on |
| `spark.sql.adaptive.skewJoin.enabled` | true | Keep on |
| `spark.sql.files.maxPartitionBytes` | 128 MB | Input split size |
| `spark.executor.memory`, `spark.driver.memory` | Instance-based | Usually change **instance type**, not raw configs |
| `spark.default.parallelism` | total cores | RDD ops |

### Partition operations

| Operation | Shuffle? | Use |
|---|---|---|
| `repartition(n)` / `repartition(n, col)` | ✅ full | Increase parallelism, co-locate by key before heavy ops |
| `coalesce(n)` | ❌ (merges) | Reduce number of output files cheaply |
| AQE coalescing | automatic | Right-size post-shuffle partitions |

### Caching

| Cache | Behaviour | Use when |
|---|---|---|
| `df.cache()` / `persist()` | Stores DataFrame in executor memory (lazy until action) | Same DataFrame reused many times in one session |
| **Disk cache** (Delta cache) | Automatic SSD cache of remote files | Repeated reads of same tables (BI, iterative) |
| **Query result cache** (SQL warehouses) | Same query + unchanged data → instant | Dashboards |

Don't cache everything — it competes with execution memory and must be unpersisted.

### Out-of-memory (Associate 6.5)

```mermaid
flowchart TD
    OOM["OutOfMemoryError"] --> W{"Where?"}
    W -->|Driver| D1["collect()/toPandas() on big data<br/>broadcast of a big table<br/>too many files to list/plan"]
    D1 --> D2["Write results to a table instead of collecting;<br/>lower broadcast threshold; compact files;<br/>larger driver / high-memory serverless"]
    W -->|Executor| E1["Huge partitions, skew,<br/>wide aggregations, big explode,<br/>Python UDF memory"]
    E1 --> E2["More partitions; fix skew;<br/>memory-optimized workers;<br/>pandas UDF batch size (maxRecordsPerBatch)"]
```

### Query profile (serverless & SQL warehouses) — Professional 5.5

Key fields per operator: **time spent**, **rows**, **bytes read**, **files read vs pruned**, **spill**,
**join type**, **peak memory**. Top-level: total time split into scheduling, execution, I/O;
**"Bytes read from cache"** (disk cache hit). Look for: scans with low pruning, exchanges with huge
bytes, `SortMergeJoin` with a tiny side, operators with spill.

### Diagnostics map (Professional 8.1)

| Question | Where to look |
|---|---|
| Why did this **task/stage** fail or run long? | **Spark UI** (stages, tasks, executors logs) |
| Full error stack trace, library install errors, init script failures | **Cluster/driver logs** (stdout, stderr, log4j), init script logs |
| Which operator in this SQL query is slow? | **Query profile** |
| How long did this job take historically? Which jobs cost most? | **System tables** (`system.lakeflow.job_run_timeline`, `system.billing.usage`) + Jobs UI run history |
| Pipeline data-quality failures, flow progress | **Pipeline event log** |
| Who changed permissions / accessed a table? | `system.access.audit` |

## Use Cases

- Daily join job got 4× slower after a marketing campaign → skew on `campaign_id`.
- Dashboard query scans 2 TB for one day of data → add clustering on `event_date`.
- Notebook crashes on `toPandas()` → write to table, or sample.

## When NOT to

- Don't add workers to fix skew (one task is still the bottleneck).
- Don't hand-tune shuffle partitions on serverless or with AQE without measuring.
- Don't `cache()` a DataFrame used once.

## Why It's Important

- **Exam:** Associate 6.3 is literally "identify bottlenecks such as data skew, shuffling, and disk
  spill from stage-level metrics in the Spark UI". Professional 5.5 and 8.1 extend it.

## Hands-on Lab

Create skew (`withColumn("k", when(rand()<0.6, lit(1)).otherwise((rand()*1000).cast("int")))`),
join to a dimension, inspect stage task-duration percentiles; then enable/verify AQE skew handling
or broadcast and re-measure. See
[Associate Domain 6 labs](../../certifications/data-engineer-associate/domain-6-troubleshooting-monitoring-optimization/labs.md).

## Exam Tips

- Max ≫ median task time → **skew**. Spill > 0 → **memory pressure**. Large shuffle → **wide ops**;
  broadcast/filter earlier.
- Driver OOM → `collect`/`toPandas`/broadcast; executor OOM → partition size/skew.
- Low "files pruned" in query profile → **data skipping gap** → clustering.
- Change one thing and **re-measure**.

## Related Terms

[Distributed computing foundations](../../00-foundations/07-distributed-computing-and-spark.md) ·
[Table layout](../delta-lake/table-layout-and-optimization.md) · [Compute](../platform/compute-options.md) ·
[System tables](../observability/system-tables.md)
