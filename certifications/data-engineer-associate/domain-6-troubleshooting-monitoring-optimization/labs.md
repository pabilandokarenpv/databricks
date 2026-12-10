# Section 6 Labs — Troubleshooting, Monitoring & Optimization

Setup: [`../../../labs/README.md`](../../../labs/README.md). Serverless shows the **query profile**
instead of the full Spark UI; where a step needs the Spark UI, read the explanation if you only
have Free Edition.

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **Query profile** | A visual breakdown of how a SQL query ran: operators, time, rows, spill. | Finding why a SQL query is slow. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Spark UI** | The web pages showing what Spark did: jobs, stages, tasks, memory, shuffles. | Diagnosing slow or failing jobs (skew, spill, OOM). |
| **Skew** | When one key/partition has far more data than the others, so one task runs much longer. | Explains "99% done, one task still running". Fixed with AQE skew handling, salting or broadcasting. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Spill** | When data doesn't fit in memory and Spark writes it temporarily to disk. | A sign of too-large partitions or skew; slows queries down. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Liquid clustering** | Delta's way of physically grouping rows with similar key values, adjustable at any time. | Lets queries skip files that can't match a filter — replaces partitioning and Z-ORDER for most tables. |
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Driver** | The "manager" machine in a cluster: runs your program and splits the work into tasks. | Coordinates the workers. If you pull too much data back to it (e.g. `collect()`), it runs out of memory. |
| **OOM** | Out of memory — a machine needed more RAM than it had and the process failed. | A common failure; fix by processing less data per machine, avoiding `collect()`, or bigger machines. |
| **OPTIMIZE** | A command that compacts many small files into fewer large ones (and applies clustering). | Faster reads; fixes the "small files problem". |
<!-- terms:end -->

## Lab 6.1 — Create skew and see it

```python
from pyspark.sql import functions as F
big = (spark.range(0, 20_000_000)
         .withColumn("k", F.when(F.rand() < 0.6, F.lit(1)).otherwise((F.rand()*10000).cast("int"))))
dim = spark.range(0, 10000).withColumnRenamed("id", "k").withColumn("label", F.concat(F.lit("L"), "k"))
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)       # classic only: force shuffle join
res = big.join(dim, "k").groupBy("label").count()
res.write.mode("overwrite").saveAsTable("lab.ingest.skew_demo")
```

Open the query profile / Spark UI → the join stage: compare **median vs max** task duration and
shuffle read per task. Then re-run with `F.broadcast(dim)` and compare.

## Lab 6.2 — Spill

On classic compute, `spark.conf.set("spark.sql.shuffle.partitions", 4)` and aggregate a large table;
look for **Spill (Memory/Disk)** in the stage; set partitions to 400 (or `auto`) and compare.

## Lab 6.3 — Liquid clustering vs none

```sql
CREATE OR REPLACE TABLE lab.ingest.li_plain AS SELECT * FROM samples.tpch.lineitem;
CREATE OR REPLACE TABLE lab.ingest.li_clustered CLUSTER BY (l_shipdate) AS SELECT * FROM samples.tpch.lineitem;
OPTIMIZE lab.ingest.li_clustered;
SELECT count(*) FROM lab.ingest.li_plain     WHERE l_shipdate = '1995-03-15';
SELECT count(*) FROM lab.ingest.li_clustered WHERE l_shipdate = '1995-03-15';
```

Compare **files read / pruned** in each query profile. Then: `ALTER TABLE lab.ingest.li_clustered
CLUSTER BY AUTO;` and `DESCRIBE DETAIL` (clustering columns).

## Lab 6.4 — Jobs UI health

Run the Section 4 job 5 times with the SG failure toggled on/off. Open **matrix view**: identify the
failing task pattern and the run-duration trend. Query (if available):

```sql
SELECT job_id, result_state, period_start_time, period_end_time
FROM system.lakeflow.job_run_timeline ORDER BY period_start_time DESC LIMIT 20;
```

## Lab 6.5 — Library conflict & driver OOM (thought + small repro)

```python
%pip install "pandas==1.3.5"          # likely conflicts with runtime pyarrow/numpy → observe the error/warnings
```

Restart Python (`dbutils.library.restartPython()`), then fix by pinning a compatible version.
Explain why `spark.table("samples.tpch.lineitem").toPandas()` is dangerous on the driver.

**Self-check:** Which metric proves skew? Which proves spill? Which feature would remove the need to
schedule OPTIMIZE/VACUUM on managed tables?

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Query history — the query summary panel

![Query execution summary simple view](https://docs.databricks.com/aws/en/assets/images/query-profile-summary-4e219e1124680c6f61b9a3bc426072c9.png)

*Source: [Databricks docs — sql/user/queries/query-profile](https://docs.databricks.com/aws/en/sql/user/queries/query-profile)*

**How to read it, step by step**

1. Open **Query History**, click a query: the panel shows **status, duration, rows returned, bytes read**, and which **warehouse/compute** ran it.
2. The time breakdown splits **scheduling / waiting for compute**, **optimizing**, and **executing** — tells you whether the problem is the query or a queue.
3. Metrics such as *bytes read from cache* and *files/partitions pruned* show whether data skipping worked.

**What it means for you:** First stop when "the dashboard is slow": is time spent queuing (scale the warehouse) or executing (fix the query/table layout)?

**Exam angle:** Associate §6 / Professional §4–5: use **query history + query profile** to diagnose slow SQL; long queue time → increase warehouse size/max clusters.

### Figure 2 — Spark UI — Executors tab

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
