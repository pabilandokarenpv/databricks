# Spark Architecture on Databricks — Driver, Executors, Jobs/Stages/Tasks, Catalyst, AQE, Photon

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 3.5, 6.3 · [Professional](../../certifications/data-engineer-professional/README.md) Sections 5.5, 8.1
> *Vendor-neutral concepts are in [`../../00-foundations/07-distributed-computing-and-spark.md`](../../00-foundations/07-distributed-computing-and-spark.md) — read that first; this page covers what's Databricks-specific.*

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Driver** | The "manager" machine in a cluster: runs your program and splits the work into tasks. | Coordinates the workers. If you pull too much data back to it (e.g. `collect()`), it runs out of memory. |
| **Worker / executor** | The "worker" machines/processes that actually process chunks of data in parallel. | More workers = more data processed at the same time. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **AQE** | Adaptive Query Execution — Spark re-plans a query while it runs, using real data sizes. | Automatically fixes skewed joins, merges tiny partitions and switches to broadcast joins. |
| **Photon** | Databricks' fast query engine written in C++ that runs SQL and DataFrame work. | Makes queries several times faster; usually lowers total cost even though its DBU rate is higher. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Data skipping** | Using min/max statistics per file to avoid reading files that can't contain matching rows. | Makes filtered queries read far less data. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Broadcast join** | Sending a small table to every worker so a join needs no shuffle of the big table. | Makes joins of big-with-small tables much faster. |
| **Skew** | When one key/partition has far more data than the others, so one task runs much longer. | Explains "99% done, one task still running". Fixed with AQE skew handling, salting or broadcasting. |
| **SQL warehouse** | Compute built specifically for SQL queries and BI dashboards. | Serving analysts and BI tools fast and cheaply, with automatic scaling for many users. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
<!-- terms:end -->

## Definition

On Databricks, every notebook, job, and pipeline runs on **Apache Spark** inside the Databricks
Runtime (or serverless equivalent), optionally accelerated by **Photon**. The driver plans work;
executors run tasks on partitions; the optimizer (Catalyst + Adaptive Query Execution) picks the
physical plan.

## Plain-English Analogy

The driver is a **head chef** who reads the order, plans the prep, and assigns stations; executors
are **line cooks**; Photon is giving the line cooks **industrial food processors** instead of knives
for the jobs the processors can handle.

## How It Works

```mermaid
flowchart TB
    subgraph Driver
        SP[SparkSession `spark`]
        CAT[Catalyst optimizer]
        AQE[Adaptive Query Execution]
        SCH[DAG & task scheduler]
    end
    subgraph W1["Worker 1"]
        E1["Executor: cores 1..4<br/>memory · local SSD (disk cache)"]
    end
    subgraph W2["Worker 2"]
        E2["Executor"]
    end
    SP --> CAT --> SCH
    SCH --> E1 & E2
    E1 & E2 -->|"runtime stats"| AQE --> SCH
    E1 & E2 <--> ST[(Cloud storage)]
    PH["Photon (vectorized C++) executes<br/>supported operators inside executors"] -.-> E1 & E2
```

1. Your code calls the **SparkSession** (`spark`), pre-created in notebooks.
2. **Catalyst** turns it into an optimized plan: predicate pushdown into the Delta scan (using
   stats for data skipping), column pruning, constant folding, join reordering.
3. The scheduler splits the job into stages at shuffle boundaries and sends tasks to executors.
4. **AQE** re-plans between stages using actual sizes: coalesce shuffle partitions, switch to
   broadcast, split skewed partitions.
5. **Photon** runs supported operators (scans, filters, joins, aggregations, writes) in
   vectorized native code; unsupported ones fall back to the JVM transparently.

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

### Figure 2 — Spark UI — a job's detail page

![Spark UI job detail page](https://spark.apache.org/docs/latest/img/JobPage.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. Lists the job's **stages** (split at shuffle boundaries) with duration, input/output, shuffle read/write.
2. The **DAG visualization** shows how stages connect.
3. The **event timeline** shows when each stage ran and on which executors.
4. Skipped stages mean Spark reused shuffle output or cached data.

**What it means for you:** More stages = more shuffles; shuffles move data over the network and are the expensive part. A job with one enormous stage is usually where to look.

**Exam angle:** Professional §5: reduce shuffles (broadcast joins, pre-partitioning, clustering).

### Figure 3 — Spark UI — Executors tab

![Spark UI executors tab](https://spark.apache.org/docs/latest/img/webui-exe-tab.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. One row per executor (and the driver): memory used, disk used, cores, active/failed tasks, **GC time**, shuffle totals.
2. High GC time or failed tasks on one executor → memory pressure there.
3. The **driver** row matters too: high memory there means results are being pulled back to the driver.
4. Click *Thread dump* or *stderr/stdout* logs for a stuck or failing executor.

**What it means for you:** Resource health at a glance: high GC time = memory pressure; failed tasks concentrated on one executor = bad node or skewed partitions landing there.

**Exam angle:** Associate §6 / Professional §5: high GC → memory pressure.
<!-- visuals:end -->

## Key Concepts

| Concept | Databricks specifics |
|---|---|
| SparkSession | `spark` available in notebooks; `spark.conf.set()` for session configs (limited on serverless) |
| Partitions on read | Files split into ~128 MB input partitions (`spark.sql.files.maxPartitionBytes`) |
| Shuffle partitions | Default 200; **AQE auto-optimizes** (`spark.sql.shuffle.partitions=auto` supported on Databricks) |
| Photon | On by default for SQL warehouses and serverless; option on classic clusters; best for SQL/DataFrame workloads, not for RDD/Python UDF-heavy code |
| Spark UI | Jobs → Stages → Tasks; SQL/DataFrame tab shows query plans; Storage; Executors; Structured Streaming tab |
| Query profile | Serverless & SQL warehouses' visual plan view; also available for notebooks on serverless |
| Cluster logs | Driver logs (stdout/stderr/log4j), event logs, init script logs; deliverable to storage |
| Lazy evaluation | Transformations build plan; actions run it — `display()` is an action |

### Explaining plans

```python
df = spark.table("samples.tpch.orders").filter("o_orderstatus = 'O'").groupBy("o_orderpriority").count()
df.explain(mode="formatted")     # physical plan with operators, Exchange (shuffle) nodes, Photon markers
```

Look for: `Exchange` (shuffle), `BroadcastHashJoin` vs `SortMergeJoin`, `PhotonScan`/`Photon*`
operators, `PushedFilters` in the scan, `PartitionFilters`.

## Use Cases

- Understanding why `display(df)` triggered three jobs (each action/sample = a job).
- Why a Python UDF made the query lose Photon acceleration.

## When NOT to

- Don't tune Spark configs on serverless — most aren't settable; choose performance mode instead.
- Don't use RDD APIs for DataFrame work — no Catalyst/Photon optimization (and not available on
  standard access mode/serverless).

## Why It's Important

Architecture vocabulary underpins every performance and troubleshooting question.

## Hands-on Lab

Run `explain("formatted")` on a join + aggregation; find the Exchange; enable/disable broadcast via
`spark.sql.autoBroadcastJoinThreshold` on classic compute and compare plans.

## Exam Tips

- Stage boundary = shuffle. Tasks per stage = partitions.
- Photon accelerates SQL/DataFrame ops; Python UDFs and RDDs don't benefit.
- AQE: coalesce partitions, dynamic broadcast switch, skew-join splitting.

## Related Terms

[Performance tuning & Spark UI](performance-tuning-and-spark-ui.md) · [DataFrame API](dataframe-api-and-spark-sql.md) ·
[Compute](../platform/compute-options.md)
