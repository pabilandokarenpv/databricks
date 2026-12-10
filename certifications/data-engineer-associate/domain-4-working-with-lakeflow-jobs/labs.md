# Section 4 Labs — Lakeflow Jobs (Databricks Free Edition)

Prereqs: Section 2–3 labs. Setup: [`../../../labs/README.md`](../../../labs/README.md).

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Lakeflow Jobs** | Databricks' orchestrator (formerly Workflows): runs tasks on a schedule or trigger, in dependency order, with retries and alerts. | Automating production pipelines. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
| **Repair run** | Re-running only the failed tasks of a job run (and their dependents). | Recover quickly without redoing successful work. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
<!-- terms:end -->

## Lab 4.1 — Multi-task job with task values and If/Else

Create notebook `extract` :

```python
n = spark.table("lab.ingest.orders_al").count()
dbutils.jobs.taskValues.set(key="rows", value=n)
print("rows", n)
```

Create notebook `build_region` :

```python
dbutils.widgets.text("region", "PH")
r = dbutils.widgets.get("region")
(spark.table("lab.ingest.orders_silver").where(f"country = '{r}'")
   .write.mode("overwrite").saveAsTable(f"lab.ingest.gold_{r.lower()}"))
```

Job graph (Jobs & Pipelines → Create job):

| Task | Type | Depends on | Settings |
|---|---|---|---|
| `extract` | Notebook | — | retries 2, min interval 1 min |
| `has_rows` | If/else | extract | `{{tasks.extract.values.rows}}` `>` `0` |
| `per_region` | For each | has_rows (true) | inputs `["PH","SG"]`, concurrency 2, nested notebook `build_region` with param `region = {{input}}` |
| `refresh_pipeline` | Pipeline | per_region | your Section 3 pipeline |
| `cleanup` | Notebook (prints "done") | refresh_pipeline | **Run if: All done** |

Run it; open **Graph**, **Timeline**, and each For each iteration.

## Lab 4.2 — Triggers

1. **File arrival**: Job → Add trigger → File arrival → path `/Volumes/lab/ingest/landing/orders/`.
   Write a new file (Section 2 `write_batch("day4", 10)`) and watch a run start within ~1 minute.
2. **Table update**: second job triggered when `lab.ingest.orders_silver` is updated.
3. **Scheduled**: cron `0 0 7 * * ?` timezone `Asia/Manila` — then pause it.

## Lab 4.3 — Repair a failed run

Edit `build_region` to raise an exception when `r == "SG"`. Run the job → SG iteration fails,
downstream **Upstream failed**. Fix the notebook, click **Repair run** → only failed/skipped tasks
rerun.

## Lab 4.4 — SQL and dashboard tasks

Create a SQL query `SELECT count(*) AS n FROM lab.ingest.orders_silver` as a **SQL task** and an AI/BI
dashboard on `gold_revenue_by_country` as a **Dashboard task** downstream.

**Self-check:** Which trigger avoids empty runs when files arrive irregularly? What run-if condition
makes `cleanup` always run? How does `has_rows` read the value from `extract`?

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — How Run-if conditions play out

![Task dependencies example flow](https://docs.databricks.com/aws/en/assets/images/task-dependencies-flow-34b60644858ce1f6493cad3ebcbade71.png)

*Source: [Databricks docs — jobs/run-if](https://docs.databricks.com/aws/en/jobs/run-if)*

**How to read it, step by step**

1. The flow shows which tasks run or are **skipped/excluded** given each upstream outcome.
2. A cleanup/notification task with *All done* runs even if upstream failed.
3. *Upstream failed* tasks show as skipped when their Run-if is the default **All succeeded**.
4. The job run's final status reflects the outcome of its leaf tasks.

**What it means for you:** Run-if lets you express "always clean up", "send an alert only on failure" or "continue if at least one source loaded" without extra code or a second job.

**Exam angle:** Associate §4: pick **All done** for cleanup, **At least one failed** for failure handlers.

### Figure 2 — A Lakeflow job in the UI

![Example Lakeflow job in the UI with tasks and a trigger](https://docs.databricks.com/aws/en/assets/images/example-job-overview-3afc40004602e65c871bd67edfa87f9b.png)

*Source: [Databricks docs — jobs](https://docs.databricks.com/aws/en/jobs/)*

**How to read it, step by step**

1. The task graph (middle) shows tasks and dependency arrows.
2. The side panel holds job details: **trigger/schedule**, **compute**, **notifications**, **parameters**, permissions.
3. The **Runs** tab lists past runs; **Tasks** tab shows the graph; settings include max concurrent runs, timeouts and retries per task.

**What it means for you:** Everything about *when* and *how* a pipeline runs (schedule, compute, retries, alerts, parameters) is configured on the job, separate from the code it runs — so the same notebook can run in many jobs.

**Exam angle:** Associate §4: tasks, dependencies, triggers (scheduled, file arrival, table update, continuous), retries, notifications.
<!-- visuals:end -->
