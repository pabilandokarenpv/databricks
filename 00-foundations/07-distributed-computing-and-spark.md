# Distributed Computing & Apache Spark Fundamentals — Partitions, Shuffles, Lazy Evaluation, Jobs/Stages/Tasks

> **Appears in:** Foundation for [Associate](../certifications/data-engineer-associate/README.md) Sections 3.5 (tuning parameters) and 6.3 (skew, shuffle, spill) and [Professional](../certifications/data-engineer-professional/README.md) Sections 5.5 (query profile) and 8.1 (Spark UI diagnostics).

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Lazy evaluation / action** | Spark only builds a plan for transformations; real work happens when an *action* (`count`, `write`, `collect`) asks for a result. | Lets Spark optimize the whole plan before running it. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Skew** | When one key/partition has far more data than the others, so one task runs much longer. | Explains "99% done, one task still running". Fixed with AQE skew handling, salting or broadcasting. |
| **Spill** | When data doesn't fit in memory and Spark writes it temporarily to disk. | A sign of too-large partitions or skew; slows queries down. |
| **Query profile** | A visual breakdown of how a SQL query ran: operators, time, rows, spill. | Finding why a SQL query is slow. |
| **Spark UI** | The web pages showing what Spark did: jobs, stages, tasks, memory, shuffles. | Diagnosing slow or failing jobs (skew, spill, OOM). |
| **Worker / executor** | The "worker" machines/processes that actually process chunks of data in parallel. | More workers = more data processed at the same time. |
| **Driver** | The "manager" machine in a cluster: runs your program and splits the work into tasks. | Coordinates the workers. If you pull too much data back to it (e.g. `collect()`), it runs out of memory. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Photon** | Databricks' fast query engine written in C++ that runs SQL and DataFrame work. | Makes queries several times faster; usually lowers total cost even though its DBU rate is higher. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Node** | One machine (virtual server) in a cluster. | Cluster size is counted in nodes; bigger or more nodes = more power and more cost. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
<!-- terms:end -->

## Definition

**Distributed computing** splits one big job across many machines that work in parallel.
**Apache Spark** is the open-source engine Databricks is built on: it splits data into
**partitions**, sends **tasks** to **executor** machines to process those partitions in parallel,
and coordinates everything from a **driver**.

## Plain-English Analogy

You need to count every word in a 10,000-page book.

- **One person** (single machine) takes days.
- **100 people each take 100 pages** (partitions → tasks) and count words on their pages — that
  part needs no talking to each other (**narrow** work).
- Then everyone must send their counts for each word to whoever is responsible for that word
  ("all words starting with A go to Ana") so totals can be added — that **regrouping across
  people is the shuffle** (**wide** work). It's the slow, noisy, expensive part.
- If one person gets 5,000 pages of the word "the" while others get 10 pages — that's **skew**;
  everyone waits for that one person.
- If someone's desk is too small to hold their pile, they have to keep stacking papers on the
  floor and picking them back up — that's **spill** to disk.

## Purpose

Data outgrew single machines. Spark keeps intermediate data in memory where possible, optimizes
whole query plans, and offers the same API for batch, streaming, SQL, and ML — which is why
Databricks (founded by Spark's creators) uses it as its engine, accelerated by **Photon**, a
vectorized C++ engine.

## How It Works

![Spark cluster overview: a driver program with a SparkContext talks to a cluster manager, which allocates executors on worker nodes; executors run tasks and hold cached data](https://spark.apache.org/docs/latest/img/cluster-overview.png)

*Source: [Apache Spark docs — Cluster Mode Overview](https://spark.apache.org/docs/latest/cluster-overview.html). The **driver** runs your program and plans work; the **cluster manager** (on Databricks, the platform itself) provisions machines; each **worker node** runs an **executor** process that executes **tasks** and caches data. On Databricks you never configure the cluster manager — you pick a compute type and size.*

### From code to tasks

```mermaid
flowchart TB
    Code["df.groupBy('country').sum('amount').write..."] --> LP["Logical plan"]
    LP --> Opt["Catalyst optimizer<br/>(predicate pushdown, column pruning, join choice)"]
    Opt --> PP["Physical plan (+ Photon where supported)"]
    PP --> Job["JOB (one per action)"]
    Job --> S1["STAGE 1: read + filter + partial agg<br/>(narrow, no shuffle)"]
    S1 -->|"SHUFFLE boundary<br/>(exchange by country)"| S2["STAGE 2: final agg + write"]
    S1 --> T1["Task p1"] & T2["Task p2"] & T3["Task pN"]
    S2 --> U1["Task"] & U2["Task"]
```

1. Your code (SQL or PySpark) becomes a **logical plan**.
2. The **Catalyst optimizer** rewrites it: push filters down to the file scan, read only needed
   columns, choose join strategies.
3. A **physical plan** is chosen; on Databricks, **Photon** executes supported operators.
4. Each **action** (`write`, `count`, `display`) triggers a **job**.
5. A job is cut into **stages** at every **shuffle boundary**.
6. Each stage runs **one task per partition**, in parallel across executor cores.

### Key vocabulary

| Term | Meaning |
|---|---|
| **Driver** | Plans the job, schedules tasks, collects results. One per cluster. |
| **Executor** | JVM process on a worker; runs tasks using its cores and memory. |
| **Core / slot** | One task runs per core at a time → total cores = max parallel tasks. |
| **Partition** | A chunk of the data processed by one task. |
| **Task** | Unit of work: one partition through one stage. |
| **Stage** | Group of tasks with no shuffle between them. |
| **Job** | Everything triggered by one action. |
| **Transformation** | Lazy operation that defines a new DataFrame (`select`, `filter`, `join`). |
| **Action** | Triggers execution (`count`, `collect`, `write`, `display`, `show`). |
| **Lazy evaluation** | Nothing runs until an action — lets Spark optimize the whole chain. |
| **Narrow transformation** | Each output partition depends on one input partition (`filter`, `select`, `withColumn`). No shuffle. |
| **Wide transformation** | Output partitions need data from many input partitions (`groupBy`, `join`, `distinct`, `orderBy`, `repartition`). **Causes a shuffle.** |
| **Shuffle** | Redistributing rows across the network by key; written to disk and read by the next stage. Expensive. |
| **Skew** | Some keys have far more rows than others → a few tasks run much longer. |
| **Spill** | A task's data doesn't fit in memory, so it writes temporarily to disk — slow. |

### Narrow vs wide

```mermaid
flowchart LR
    subgraph Narrow["Narrow: filter / select"]
        a1[P1] --> b1[P1']
        a2[P2] --> b2[P2']
        a3[P3] --> b3[P3']
    end
    subgraph Wide["Wide: groupBy / join (shuffle)"]
        c1[P1] --> d1[K: A–H]
        c1 --> d2[K: I–Q]
        c2[P2] --> d1
        c2 --> d3[K: R–Z]
        c3[P3] --> d2
        c3 --> d3
    end
```

### Joins strategies (how Spark physically joins)

| Strategy | When | Shuffle? |
|---|---|---|
| **Broadcast hash join** | One side small (below `spark.sql.autoBroadcastJoinThreshold`, default 10 MB on OSS Spark; Databricks/AQE may broadcast larger) | ❌ the small table is copied to every executor |
| **Shuffle hash join** | Medium sizes | ✅ |
| **Sort-merge join** | Both sides large (default for big joins) | ✅ both sides shuffled and sorted |

```python
from pyspark.sql.functions import broadcast
big.join(broadcast(small_dim), "product_id")     # force a broadcast join
```

### Adaptive Query Execution (AQE)

AQE (on by default) re-optimizes **during** execution using real runtime statistics:

- **Coalesces** many small shuffle partitions into fewer, right-sized ones.
- **Switches** a sort-merge join to a broadcast join when one side turns out small.
- **Splits skewed partitions** in joins automatically.

### The tuning parameters the Associate exam names (Section 3.5)

| Parameter | What it controls | Typical lever |
|---|---|---|
| `spark.sql.shuffle.partitions` | Number of partitions after a shuffle (default 200; AQE can auto-tune) | Raise for huge shuffles (avoid spill), lower for small data (avoid tiny tasks) |
| `spark.default.parallelism` | Default partitions for RDD operations | Rarely changed for DataFrames |
| `spark.executor.memory` / `spark.driver.memory` | JVM heap per executor / for the driver | More executor memory reduces spill; more driver memory for big `collect`/broadcast (usually better: don't collect) |
| `spark.sql.autoBroadcastJoinThreshold` | Max table size auto-broadcast in joins (`-1` disables) | Raise to broadcast a moderately sized dimension |
| `spark.sql.adaptive.enabled` | AQE on/off | Leave on |

On **serverless compute**, most of these are managed for you and many can't be set — another
reason exam answers favour serverless for "least tuning effort".

### Caching

- `df.cache()` / `persist()` keeps a DataFrame in executor memory for reuse in the *same*
  session — useful in iterative work, wasteful otherwise.
- Databricks also has an automatic **disk cache** (formerly "Delta cache") that keeps copies of
  remote Parquet data on local SSDs for repeated reads — see
  [`performance-tuning-and-spark-ui.md`](../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md).

### Diagnosing the big three — skew, shuffle, spill

```mermaid
flowchart TD
    Q["Stage is slow in Spark UI"] --> A{"Task durations:<br/>max ≫ median?"}
    A -->|yes| SK["SKEW → AQE skew join, salting,<br/>broadcast, filter hot keys"]
    A -->|no| B{"Shuffle read/write<br/>very large?"}
    B -->|yes| SH["SHUFFLE → broadcast small side,<br/>filter/aggregate earlier, cluster data"]
    B -->|no| C{"Spill (memory/disk) > 0?"}
    C -->|yes| SP["SPILL → more partitions,<br/>bigger-memory workers, less data per task"]
    C -->|no| D["Look at I/O: small files,<br/>missing data skipping"]
```

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Spark UI — Jobs tab

![Spark UI All Jobs page](https://spark.apache.org/docs/latest/img/AllJobsPage.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. Each **job** corresponds to an *action* (`count`, `write`, `collect`).
2. The event timeline shows executors added/removed and jobs over time; the table shows status, duration, stages and task progress.
3. Click a job's description to open its detail page (stages, DAG).
4. Failed jobs are listed separately with the failure reason.

**What it means for you:** Start here to find which **action** was slow — each action (`count`, `write`, `display`) becomes one Spark job.

**Exam angle:** Associate §6 / Professional §5: action → job → stages → tasks.

### Figure 2 — Spark UI — stage detail and task metrics (finding skew and spill)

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
<!-- visuals:end -->

## Code You Should Recognize

```python
spark.conf.set("spark.sql.shuffle.partitions", 400)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 50 * 1024 * 1024)   # 50 MB

df.rdd.getNumPartitions()        # how many partitions now
df.repartition(64, "country")    # full shuffle into 64 partitions by key
df.coalesce(8)                   # reduce partitions WITHOUT a full shuffle (merge)
df.explain(True)                 # show logical/physical plans
```

## Use Cases

- A join of a 2 TB fact with a 30 MB dimension → broadcast join.
- One customer has 40% of events → skew handling.
- A daily aggregation spills → more shuffle partitions or memory-optimized workers.

## When NOT to use Spark

- Tiny data (a few MB) — a SQL warehouse query or pandas is simpler.
- Transactional single-row lookups — use an OLTP database.

## Why It's Important

- **Exam:** Associate 6.3 literally names "data skew, shuffling, disk spilling from stage-level
  metrics in the Spark UI"; 3.5 names the tuning parameters; Professional 5.5 and 8.1 extend to
  query profiles and logs.

## Hands-on Lab

Run a `groupBy` on `samples.tpch.lineitem`, open the Spark UI (classic compute) or the **query
profile** (serverless/SQL warehouse), find the shuffle boundary, compare task duration
min/median/max, and re-run with a broadcast hint on a small join. Steps in Associate
[Domain 6 labs](../certifications/data-engineer-associate/domain-6-troubleshooting-monitoring-optimization/labs.md).

## Exam Tips

- `groupBy`, `join`, `distinct`, `orderBy`, `repartition` → **shuffle** (wide).
- `coalesce` reduces partitions **without** a full shuffle; `repartition` always shuffles.
- Max task time ≫ median → **skew**. "Spill (disk)" metric > 0 → **memory pressure**.
- Small dimension + big fact → **broadcast join**.
- Nothing executes until an **action**.

## Related Terms

[Spark architecture on Databricks](../01-databricks-fundamentals/spark/spark-architecture.md) ·
[Performance tuning & Spark UI](../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) ·
[Compute options](../01-databricks-fundamentals/platform/compute-options.md)
