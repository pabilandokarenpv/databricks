# Performance Tuning, Spark UI & Query Profile — Skew, Shuffle, Spill, Joins, Caching, OOM, Diagnostics

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 3.5 (tuning parameters, re-measure), 6.3 (skew/shuffle/spill from stage metrics), 6.5 (OOM) · [Professional](../../certifications/data-engineer-professional/README.md) Sections 5.3, 5.5 (query profile: skipping gaps, join strategies, shuffles), 8.1 (Spark UI, cluster logs, system tables, query profiles)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Spark UI** | The web pages showing what Spark did: jobs, stages, tasks, memory, shuffles. | Diagnosing slow or failing jobs (skew, spill, OOM). |
| **Query profile** | A visual breakdown of how a SQL query ran: operators, time, rows, spill. | Finding why a SQL query is slow. |
| **Skew** | When one key/partition has far more data than the others, so one task runs much longer. | Explains "99% done, one task still running". Fixed with AQE skew handling, salting or broadcasting. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Spill** | When data doesn't fit in memory and Spark writes it temporarily to disk. | A sign of too-large partitions or skew; slows queries down. |
| **OOM** | Out of memory — a machine needed more RAM than it had and the process failed. | A common failure; fix by processing less data per machine, avoiding `collect()`, or bigger machines. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **System tables** | Read-only tables in the `system` catalog with Databricks' own operational data: billing, audit, lineage, job runs, queries. | Cost analysis, monitoring and auditing with plain SQL. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **SQL warehouse** | Compute built specifically for SQL queries and BI dashboards. | Serving analysts and BI tools fast and cheaply, with automatic scaling for many users. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **DataFrame** | A table-like object in code (rows and named columns) that Spark processes in parallel. | The main way to transform data in Python/Scala; same engine as SQL. |
| **Worker / executor** | The "worker" machines/processes that actually process chunks of data in parallel. | More workers = more data processed at the same time. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
<!-- terms:end -->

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

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Opening the Spark UI from a Databricks compute resource

![Spark UI](https://docs.databricks.com/aws/en/assets/images/spark-ui-1effb898029c011d46288302118e96ce.png)

*Source: [Databricks docs — compute/troubleshooting/debugging-spark-ui](https://docs.databricks.com/aws/en/compute/troubleshooting/debugging-spark-ui)*

**How to read it, step by step**

1. Go to **Compute → your cluster → Spark UI** tab (for a job run, open the run → *Spark UI*).
2. Tabs across the top: **Jobs, Stages, Storage, Environment, Executors, SQL/DataFrame, Structured Streaming**.
3. Start at **Jobs/SQL** to find the slow query, then drill into its **stages** and **tasks**.

**What it means for you:** The Spark UI is where you *see* what your code did: how many tasks ran, how long each took, how much data was shuffled or spilled.

**Exam angle:** Associate §6 / Professional §4–5, §8: the Spark UI is available for classic compute; serverless shows query profiles instead.

### Figure 2 — Spark UI — Stages tab

![Spark UI stages tab](https://spark.apache.org/docs/latest/img/AllStagesPage.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. All stages grouped by status (active, pending, completed, failed, skipped).
2. Columns for input, output, **shuffle read**, **shuffle write** — large values point to the costly stages.
3. Click a stage to open its detail page with task-level metrics.
4. The *Failure reason* column on failed stages often shows the root error (e.g. OOM, fetch failure).

**What it means for you:** Sort by duration or shuffle read to find the costly stage; a *skipped* stage means its result was reused (cached or already shuffled) — good.

**Exam angle:** Professional §5.

### Figure 3 — Spark UI — stage detail and task metrics (finding skew and spill)

![Spark UI stage detail](https://spark.apache.org/docs/latest/img/StagePage.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. **Summary metrics** table shows min / 25th / median / 75th / max for task duration, GC time, shuffle read size, **spill (memory/disk)**.
2. If **max ≫ median** for duration or shuffle read → **data skew** (one key much bigger than others).
3. Non-zero **spill** → partitions too big for memory.
4. Task list at the bottom shows each task's executor, locality and errors.
5. **Event timeline** (expand it) shows each task as a bar: one bar much longer than the rest is skew made visible.
6. Compare **Shuffle Read Size / Records** min vs max — a max many times the median confirms the skewed key.

**What it means for you:** This page is how you *prove* skew or spill instead of guessing. Skew → one task holds the job hostage; spill → partitions bigger than executor memory.

**Exam angle:** Professional §5 (heavily tested): skew → AQE skew join / salting / broadcast; spill → more/larger memory, more partitions, fix skew.

### Figure 4 — Spark UI — Storage tab (cached data)

![Spark UI storage tab](https://spark.apache.org/docs/latest/img/webui-storage-tab.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. Lists persisted DataFrames/RDDs: storage level, fraction cached, size in memory and on disk.
2. Click an entry to see each partition's size and which executor holds it.
3. "Fraction cached" below 100% means not everything fit in memory.

**What it means for you:** Check whether a `cache()` actually materialized (it only fills after an action) and how much memory it uses — and remember to `unpersist()` when done.

**Exam angle:** Professional §5: cache only data reused many times; serverless doesn't support `cache()` on DataFrames the same way.

### Figure 5 — Spark UI — Executors tab

![Spark UI executors tab](https://spark.apache.org/docs/latest/img/webui-exe-tab.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. One row per executor (and the driver): memory used, disk used, cores, active/failed tasks, **GC time**, shuffle totals.
2. High GC time or failed tasks on one executor → memory pressure there.
3. The **driver** row matters too: high memory there means results are being pulled back to the driver.
4. Click *Thread dump* or *stderr/stdout* logs for a stuck or failing executor.

**What it means for you:** Resource health at a glance: high GC time = memory pressure; failed tasks concentrated on one executor = bad node or skewed partitions landing there.

**Exam angle:** Associate §6 / Professional §5: high GC → memory pressure.

### Figure 6 — Spark UI — Environment tab

![Spark UI environment tab](https://spark.apache.org/docs/latest/img/webui-env-tab.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. Shows runtime versions and every Spark property in effect.
2. Sections: Runtime information, **Spark properties**, Hadoop properties, system properties, classpath.
3. Search the page for the property you set (e.g. `spark.sql.shuffle.partitions`) to confirm its effective value.

**What it means for you:** Verify a config actually applied — a common debugging step when a setting in code or cluster config seems to have no effect.

**Exam angle:** Professional §8: debugging config issues.

### Figure 7 — The query profile — operator-level details

![Query profile details](https://docs.databricks.com/aws/en/assets/images/query-profile-details-432767aba97d9a4a5fb7d5d7c8a396f4.png)

*Source: [Databricks docs — sql/user/queries/query-profile](https://docs.databricks.com/aws/en/sql/user/queries/query-profile)*

**How to read it, step by step**

1. **See query profile** opens a graph (tree) of **operators**: scans, filters, joins, aggregations, exchanges (shuffles).
2. Each node shows **time spent, rows in/out, memory, spill**; the most expensive nodes are highlighted.
3. Click a **scan** node to see files read vs pruned; click a **join** to see the strategy (broadcast vs shuffle hash/sort-merge).

**What it means for you:** This is the SQL-warehouse equivalent of the Spark UI's SQL tab. Look for the fattest node: a full scan (add clustering / filters), a huge shuffle (skew or missing broadcast), or spill to disk (more memory / fix skew).

**Exam angle:** Professional §4–5: identify **spill, skew, exploding joins, missing pruning** from the query profile.
<!-- visuals:end -->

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
