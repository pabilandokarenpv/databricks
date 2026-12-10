# Associate — Section 6: Troubleshooting, Monitoring, and Optimization — Practice Questions (4)

Covers [Section 6 (10%)](../domain-6-troubleshooting-monitoring-optimization/README.md). Each question is followed immediately by the correct answer, why it's right, and why every other option is wrong. Work them right after studying the section; a miss means re-read the linked doc.

---

## Question 1

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

In the Spark UI, a join stage shows a median task duration of 9 seconds but a maximum of 22 minutes, and one task's shuffle read is 40 GB while others read about 150 MB. What is the most likely cause?

A) Too few executors in the cluster
B) Insufficient driver memory
C) Small files in the source table
D) Data skew on the join key

**Correct Answer: D**

**Why correct:** One task processing far more data and running far longer than the median is the classic signature of skew — a hot key concentrated in one partition.

**Why the others are wrong:**
- **A** — More executors don't help when a single task holds most of the data.
- **B** — Driver memory problems cause driver errors, not one slow executor task.
- **C** — Small files cause many tiny tasks and listing overhead, not one giant task.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 6 guide](../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 2

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

A nine-task job failed overnight. In the Graph view, task `normalize` is red with status Failed, and the four tasks after it show 'Upstream failed'. Where should the engineer start troubleshooting?

A) The `normalize` task's error output and logs
B) The last task in the DAG
C) The first task in the DAG, since it ran earliest
D) The job's notification settings

**Correct Answer: A**

**Why correct:** The first Failed task is the blocker; downstream tasks were skipped because of it ('Upstream failed').

**Why the others are wrong:**
- **B** — Downstream tasks didn't run; they have no error to investigate.
- **C** — The earliest task succeeded; the failure occurred later.
- **D** — Notifications report failures but don't explain them.

Reference: [monitoring-alerts-and-event-logs.md](../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Section 6 guide](../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 3

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

A UC managed table is filtered heavily by `customer_id` (millions of distinct values) and `event_date`. It's currently partitioned by `customer_id`, resulting in millions of tiny files. What should the team do?

A) Disable statistics collection to speed up writes
B) Recreate the table with liquid clustering on `customer_id` and `event_date`
C) Add more partitions by also partitioning on `event_date`
D) Run `OPTIMIZE ... ZORDER BY (customer_id)` on each partition

**Correct Answer: B**

**Why correct:** Liquid clustering handles high-cardinality keys without folder-per-value layouts, incrementally clusters data for skipping, and avoids the small-file explosion.

**Why the others are wrong:**
- **A** — Without stats, data skipping stops working and reads get slower.
- **C** — Adding a second partition column multiplies the number of tiny partitions.
- **D** — Z-ordering inside millions of partitions doesn't fix the root cause: over-partitioning.

Reference: [table-layout-and-optimization.md](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 6 guide](../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 4

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

A notebook fails with an out-of-memory error on the driver immediately after running `pdf = spark.table('sales.transactions').toPandas()` on a 600-million-row table. What is the best fix?

A) Enable Photon
B) Increase `spark.sql.shuffle.partitions`
C) Add more worker nodes to the cluster
D) Avoid collecting the full table to the driver — aggregate or filter in Spark and write results to a table

**Correct Answer: D**

**Why correct:** `toPandas()` pulls every row into driver memory; the fix is to keep work distributed and bring back only small results.

**Why the others are wrong:**
- **A** — Photon speeds execution but doesn't change the amount of data collected to the driver.
- **B** — Shuffle partitions don't affect the driver collecting the full table.
- **C** — Workers don't add driver memory; the driver still receives all rows.

Reference: [compute-options.md](../../../01-databricks-fundamentals/platform/compute-options.md) · [Section 6 guide](../domain-6-troubleshooting-monitoring-optimization/README.md)

---

<!-- visuals:start -->
---

## Visual review — official images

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
<!-- visuals:end -->

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Spark UI** | The web pages showing what Spark did: jobs, stages, tasks, memory, shuffles. | Diagnosing slow or failing jobs (skew, spill, OOM). |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Worker / executor** | The "worker" machines/processes that actually process chunks of data in parallel. | More workers = more data processed at the same time. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Driver** | The "manager" machine in a cluster: runs your program and splits the work into tasks. | Coordinates the workers. If you pull too much data back to it (e.g. `collect()`), it runs out of memory. |
| **Skew** | When one key/partition has far more data than the others, so one task runs much longer. | Explains "99% done, one task still running". Fixed with AQE skew handling, salting or broadcasting. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **DAG** | Directed acyclic graph — boxes connected by one-way arrows with no loops. | Represents task dependencies in jobs, pipelines and Spark plans. |
<!-- terms:end -->
