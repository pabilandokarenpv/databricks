# Section 6: Troubleshooting, Monitoring, and Optimization (10%)

~4–5 questions. It asks: **"When a pipeline is slow or failing, can you read the Jobs UI and Spark
UI to find why — and do you know the platform features (liquid clustering, predictive optimization)
that prevent problems?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Liquid clustering** | Delta's way of physically grouping rows with similar key values, adjustable at any time. | Lets queries skip files that can't match a filter — replaces partitioning and Z-ORDER for most tables. |
| **Predictive optimization** | Databricks automatically running OPTIMIZE, VACUUM and statistics collection on Unity Catalog managed tables. | No maintenance jobs to schedule; tables stay fast and cheap. |
| **Skew** | When one key/partition has far more data than the others, so one task runs much longer. | Explains "99% done, one task still running". Fixed with AQE skew handling, salting or broadcasting. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Spill** | When data doesn't fit in memory and Spark writes it temporarily to disk. | A sign of too-large partitions or skew; slows queries down. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **OOM** | Out of memory — a machine needed more RAM than it had and the process failed. | A common failure; fix by processing less data per machine, avoiding `collect()`, or bigger machines. |
| **Worker / executor** | The "worker" machines/processes that actually process chunks of data in parallel. | More workers = more data processed at the same time. |
| **Driver** | The "manager" machine in a cluster: runs your program and splits the work into tasks. | Coordinates the workers. If you pull too much data back to it (e.g. `collect()`), it runs out of memory. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **Spark UI** | The web pages showing what Spark did: jobs, stages, tasks, memory, shuffles. | Diagnosing slow or failing jobs (skew, spill, OOM). |
| **AQE** | Adaptive Query Execution — Spark re-plans a query while it runs, using real data sizes. | Automatically fixes skewed joins, merges tiny partitions and switches to broadcast joins. |
| **Broadcast join** | Sending a small table to every worker so a join needs no shuffle of the big table. | Makes joins of big-with-small tables much faster. |
<!-- terms:end -->

## Why this section is shaped the way it is

The exam names exact symptoms: run-time trends versus baselines, job statuses and upstream
blockers in the task graph, **data skew, shuffling, disk spill** from stage metrics, cluster
startup failures, library conflicts, out-of-memory errors. Wrong answers typically "throw hardware
at it" (more workers for skew), or confuse driver vs executor problems.

## Plain-English analogies

- **Baseline** = your normal commute time; a run taking 3× longer is a traffic jam worth
  investigating.
- **Upstream blocker** = the first domino that fell; everything after shows "upstream failed".
- **Skew** = one checkout lane with all the shoppers; **shuffle** = everyone changing lanes;
  **spill** = a shopping cart so full items go on the floor.
- **Liquid clustering** = a librarian continuously re-shelving by your chosen keys;
  **predictive optimization** = the facilities manager who schedules the librarian.

Reference docs: [`monitoring-alerts-and-event-logs.md`](../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) ·
[`performance-tuning-and-spark-ui.md`](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) ·
[`table-layout-and-optimization.md`](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) ·
[`compute-options.md`](../../../01-databricks-fundamentals/platform/compute-options.md) ·
[`testing-and-dependencies.md`](../../../01-databricks-fundamentals/devops/testing-and-dependencies.md)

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

### Figure 3 — The query profile — operator-level details

![Query profile details](https://docs.databricks.com/aws/en/assets/images/query-profile-details-432767aba97d9a4a5fb7d5d7c8a396f4.png)

*Source: [Databricks docs — sql/user/queries/query-profile](https://docs.databricks.com/aws/en/sql/user/queries/query-profile)*

**How to read it, step by step**

1. **See query profile** opens a graph (tree) of **operators**: scans, filters, joins, aggregations, exchanges (shuffles).
2. Each node shows **time spent, rows in/out, memory, spill**; the most expensive nodes are highlighted.
3. Click a **scan** node to see files read vs pruned; click a **join** to see the strategy (broadcast vs shuffle hash/sort-merge).

**What it means for you:** This is the SQL-warehouse equivalent of the Spark UI's SQL tab. Look for the fattest node: a full scan (add clustering / filters), a huge shuffle (skew or missing broadcast), or spill to disk (more memory / fix skew).

**Exam angle:** Professional §4–5: identify **spill, skew, exploding joins, missing pruning** from the query profile.

### Figure 4 — System tables — how they join together

![Entity relationship diagram of the Databricks system tables](https://docs.databricks.com/aws/en/assets/images/system-tables-erd-690b80220d077015a023f90d59ff7560.svg)

*Source: [Databricks docs — admin/system-tables](https://docs.databricks.com/aws/en/admin/system-tables/)*

**How to read it, step by step**

1. Each box is a system table in the `system` catalog, grouped by schema: `billing`, `access`, `compute`, `lakeflow`, `query`, `storage`…
2. Lines show the **keys** you join on — e.g. `billing.usage.usage_metadata.job_id` → `lakeflow.jobs.job_id`, `cluster_id` → `compute.clusters`, `warehouse_id` → `compute.warehouses`.
3. Primary/foreign keys tell you the grain of each table (one row per usage record, per job run, per query…).

**What it means for you:** System tables are Databricks' own operational data as Delta tables. The ERD is your map for answering *"which job cost the most last month?"* (billing.usage ⨝ list_prices ⨝ lakeflow.jobs).

**Exam angle:** Associate §6 / Professional §4–5: cost → `system.billing.usage` + `list_prices`; audit → `system.access.audit`; lineage → `system.access.*_lineage`; job runs → `system.lakeflow.*`.
<!-- visuals:end -->

## 6.1 — Performance trends vs baselines

- Jobs UI **run list / duration chart** and **matrix view**: compare the current run's duration to
  recent runs (baseline). A sudden jump → data volume change, skew, new code, cluster change.
- At scale: `system.lakeflow.job_run_timeline` for p50/p90 durations by job.

## 6.2 — Monitoring pipeline health in the Jobs UI

```mermaid
flowchart LR
    A["ingest ✅ 4m"] --> B["clean ❌ Failed<br/>(error: schema mismatch)"]
    B --> C["aggregate ⏭ Upstream failed"]
    B --> D["publish ⏭ Upstream failed"]
    A --> E["audit ✅"]
```

Read the graph: the **first red task (Failed)** is the blocker; downstream tasks show **Upstream
failed**. Use **Timeline** to see which task dominates duration and **matrix view** for failure
rates and patterns across runs. Statuses: Pending, Queued, Running, Succeeded, Failed, Timed out,
Canceled, Skipped, Upstream failed.

## 6.3 — Spark UI bottlenecks (stage-level metrics)

| Symptom in Stages tab | Bottleneck | Fix |
|---|---|---|
| Task duration **max ≫ median**; one task with huge shuffle read | **Data skew** | AQE skew join, salting, broadcast the other side, handle hot keys separately |
| Very large **Shuffle Read/Write** | **Shuffling** | Broadcast small tables, filter/aggregate earlier, fewer wide ops |
| **Spill (Memory)/(Disk)** > 0 | **Disk spill** (memory pressure) | More shuffle partitions, larger/memory-optimized workers, less data per task |
| Thousands of ~ms tasks | Too many small partitions/files | AQE coalesce, `OPTIMIZE` |

```mermaid
flowchart TD
    S["Slow stage"] --> Q1{"max task time ≫ median?"}
    Q1 -->|yes| SK[Skew]
    Q1 -->|no| Q2{"Spill > 0?"}
    Q2 -->|yes| SP[Spill]
    Q2 -->|no| Q3{"Huge shuffle bytes?"}
    Q3 -->|yes| SH[Shuffle]
    Q3 -->|no| IO["I/O: small files / no data skipping"]
```

## 6.4 — Liquid clustering and predictive optimization

| Liquid clustering | Predictive optimization |
|---|---|
| `CLUSTER BY (c1..c4)` or `CLUSTER BY AUTO` | Automatic maintenance for **UC managed tables** |
| Incremental clustering on write/`OPTIMIZE` | Runs `OPTIMIZE`, `VACUUM`, `ANALYZE` when beneficial |
| Change keys anytime without rewriting | No schedules to manage; history in system table |
| Replaces partitioning & ZORDER (not combinable) | Enables `CLUSTER BY AUTO` key selection |
| Handles high-cardinality & skewed keys | Enabled at account/catalog/schema level |

## 6.5 — Cluster startup failures, library conflicts, OOM

| Problem | Typical cause | Fix |
|---|---|---|
| Cluster won't start: instance capacity/quota | Cloud capacity or quota | Other instance type/AZ, pools, quota increase, serverless |
| Start fails: init script | Script error / unreachable package repo | Check init script logs |
| `ModuleNotFoundError` / version conflict | Missing/clashing library versions | Pin compatible versions; notebook-scoped `%pip`; serverless environment spec |
| **Driver OOM** | `collect()`/`toPandas()`, huge broadcast | Write to table instead; reduce broadcast; bigger driver |
| **Executor OOM** | Huge partitions, skew | More partitions, fix skew, memory-optimized workers |

## Worked scenarios

1. **A job that normally takes 20 min took 75 min today.** → Compare with run history baseline; open
   the slow task's Spark UI for skew/spill; check input volume.
2. **Graph view: task C failed, D and E show "Upstream failed".** → Investigate **C** (the blocker).
3. **Stage: median task 8s, max task 19 min.** → **Skew**.
4. **Stage shows Spill (Disk) 80 GB.** → Memory pressure → more shuffle partitions / memory-optimized
   instances.
5. **Table filtered by `customer_id` and `event_date` is slow; partitions by `customer_id` produced
   millions of tiny files.** → Re-create with **liquid clustering** on `(customer_id, event_date)`.
6. **Team forgets to run OPTIMIZE/VACUUM on hundreds of managed tables.** → **Predictive
   optimization**.
7. **Notebook crashes with driver OOM after `df.toPandas()` on 300M rows.** → Don't collect; write to
   a table / aggregate first.

## Common traps

| Trap | Reality |
|---|---|
| Add workers to fix skew | One task still has the hot key |
| Predictive optimization works on external tables | **Managed** tables |
| Liquid clustering + PARTITIONED BY | Not compatible |
| Driver OOM fixed by bigger executors | Driver is separate — stop collecting / bigger driver |

## Must-know checklist

- [ ] Baseline comparison in run history
- [ ] Graph/matrix/timeline views; statuses; upstream blocker
- [ ] Skew vs shuffle vs spill signatures in stage metrics
- [ ] Liquid clustering & predictive optimization features
- [ ] Startup failure, library conflict, driver vs executor OOM causes

Labs: [`labs.md`](labs.md) · Practice: [`../practice-questions/domain-6-questions.md`](../practice-questions/domain-6-questions.md)
