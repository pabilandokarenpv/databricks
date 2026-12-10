# Associate — Section 4: Working with Lakeflow Jobs — Practice Questions (7)

Covers [Section 4 (16%)](../domain-4-working-with-lakeflow-jobs/README.md). Each question is followed immediately by the correct answer, why it's right, and why every other option is wrong. Work them right after studying the section; a miss means re-read the linked doc.

---

## Question 1

*(Section 4: Working with Lakeflow Jobs (16%))*

A supplier uploads files to a UC volume at unpredictable times, between zero and four times per day. Downstream processing should start within a few minutes of each upload and never run when nothing new has arrived. Which trigger should the job use?

A) A table update trigger on the bronze table
B) A scheduled trigger every minute
C) File arrival trigger on the volume path
D) A continuous trigger

**Correct Answer: C**

**Why correct:** File arrival triggers start a run when new files land in a monitored UC volume or external location path — data-driven, prompt, and no empty runs.

**Why the others are wrong:**
- **A** — The bronze table only updates after ingestion runs, so it can't be what starts ingestion.
- **B** — Running every minute wastes compute on empty runs and can race with partially uploaded files.
- **D** — Continuous jobs keep running back-to-back regardless of new data.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 2

*(Section 4: Working with Lakeflow Jobs (16%))*

The marketing team's job must run whenever the finance team's `finance.gold.fx_rates` table is refreshed. Finance's refresh time varies from day to day and is owned by another team. Which trigger should marketing configure?

A) A file arrival trigger on finance's landing folder
B) A table update trigger on `finance.gold.fx_rates`
C) A Run Job task inside finance's job
D) A scheduled trigger at the latest possible refresh time

**Correct Answer: B**

**Why correct:** Table update triggers start a job when specified Unity Catalog tables are updated — a data-driven dependency across teams without coordinating schedules.

**Why the others are wrong:**
- **A** — Files landing doesn't mean the gold table has been refreshed yet.
- **C** — Editing another team's job couples ownership and requires their changes.
- **D** — A late fixed schedule wastes freshness and still breaks on unusually late days.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 3

*(Section 4: Working with Lakeflow Jobs (16%))*

An ingestion task calls a partner API that fails transiently about 5% of the time. The pipeline should recover automatically without manual intervention. What should be configured on the task?

A) A longer task timeout
B) A For each task wrapping the ingestion
C) A run-if condition of ALL_DONE on the task
D) Task retries with a minimum retry interval

**Correct Answer: D**

**Why correct:** Retries automatically re-execute a task after a failure; adding a minimum interval gives the transient issue time to clear.

**Why the others are wrong:**
- **A** — A longer timeout doesn't help when the call fails quickly with an error.
- **B** — For each loops over inputs; it doesn't retry a failing call.
- **C** — Run-if conditions control when a task starts relative to upstream results; they don't retry failures.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 4

*(Section 4: Working with Lakeflow Jobs (16%))*

A job must run the same notebook for 14 country codes, with up to 5 countries processed in parallel, and each country's run visible and repairable individually. What is the best way to build this?

A) A For each task over the list of country codes with concurrency set to 5, passing `{{input}}` to the notebook
B) An If/else task that checks the country code
C) 14 separate jobs, one per country
D) A Python loop inside one notebook that iterates over the countries

**Correct Answer: A**

**Why correct:** The For each task runs a nested task once per input item, with configurable concurrency and per-iteration status, logs, and repair.

**Why the others are wrong:**
- **B** — If/else branches on a condition; it doesn't loop.
- **C** — Fourteen jobs duplicate configuration and are hard to maintain.
- **D** — A loop inside one notebook gives a single task — no per-country visibility, parallelism control, or individual repair.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 5

*(Section 4: Working with Lakeflow Jobs (16%))*

In a job, task `load` should only refresh a dashboard if task `extract` actually ingested rows. `extract` knows its row count at the end of its run. How can the job implement this?

A) Have `extract` raise an exception when no rows are loaded so the dashboard task is skipped
B) Set the dashboard task's run-if condition to AT_LEAST_ONE_SUCCESS
C) Use a widget in the dashboard to check the count
D) In `extract`, call `dbutils.jobs.taskValues.set('rows', n)`; add an If/else task comparing `{{tasks.extract.values.rows}} > 0` that leads to the dashboard task on the true branch

**Correct Answer: D**

**Why correct:** Task values pass small results between tasks, and an If/else condition task can compare them to branch the DAG.

**Why the others are wrong:**
- **A** — Failing the task when there's no data marks the run as failed and triggers failure alerts for a normal situation.
- **B** — Run-if conditions look at upstream success/failure, not at the number of rows ingested.
- **C** — Dashboards don't control whether a job task runs.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 6

*(Section 4: Working with Lakeflow Jobs (16%))*

A job has tasks `ingest`, `transform`, and `publish` in sequence, plus a `cleanup` task that deletes temporary files. `cleanup` must run after the others finish whether they succeed or fail. Which configuration achieves this?

A) Put `cleanup` first in the job
B) Make `cleanup` depend on `publish` with the default run-if ALL_SUCCESS
C) Set `cleanup`'s run-if to AT_LEAST_ONE_FAILED
D) Make `cleanup` depend on `publish` (and other relevant tasks) with run-if set to ALL_DONE

**Correct Answer: D**

**Why correct:** ALL_DONE runs the task once all its dependencies have finished, regardless of outcome — the standard pattern for cleanup.

**Why the others are wrong:**
- **A** — Running first means it would delete files before they're used.
- **B** — With ALL_SUCCESS, `cleanup` would be skipped whenever an upstream task fails.
- **C** — AT_LEAST_ONE_FAILED would skip cleanup on fully successful runs.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 7

*(Section 4: Working with Lakeflow Jobs (16%))*

A data engineer needs a job with three steps: refresh a Lakeflow Spark Declarative Pipeline, then run a SQL data-quality query on a SQL warehouse, then refresh an AI/BI dashboard. Which task types should be used?

A) A single SQL task that runs all three steps
B) A Run Job task for each step
C) Three notebook tasks that call the pipeline, query, and dashboard APIs
D) Pipeline task → SQL task → Dashboard task, connected by dependencies

**Correct Answer: D**

**Why correct:** Lakeflow Jobs has native task types for pipelines, SQL (queries/files/alerts on warehouses), and dashboards; chaining them with dependencies forms the DAG.

**Why the others are wrong:**
- **A** — SQL tasks can't refresh pipelines or dashboards directly.
- **B** — Run Job tasks trigger other jobs — unnecessary indirection here.
- **C** — Calling APIs from notebooks works but adds code and loses native task semantics.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

<!-- visuals:start -->
---

## Visual review — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Task dependencies — a four-task example job

![Task dependencies example diagram](https://docs.databricks.com/aws/en/assets/images/task-dependencies-diagram-7330f125a5f294e862dd5223baed4453.png)

*Source: [Databricks docs — jobs/run-if](https://docs.databricks.com/aws/en/jobs/run-if)*

**How to read it, step by step**

1. **Task 1** is the root; **Tasks 2 and 3** depend on it and can run in parallel.
2. **Task 4** depends on both 2 and 3.
3. Each dependent task has a **Run if** condition deciding whether it runs given its parents' outcomes.
4. Tasks without a dependency between them (2 and 3) start at the same time if compute allows — that is free parallelism.
5. A task can depend on several parents; it waits for all of them to finish before its Run-if condition is evaluated.

**What it means for you:** Jobs are DAGs (directed acyclic graphs — arrows only point forward, no loops): dependencies define both the **order** and the **parallelism** of a run. Designing the graph well shortens total run time.

**Exam angle:** Associate §4: run-if options — **All succeeded** (default), **At least one succeeded**, **None failed**, **All done**, **At least one failed**, **All failed**.

### Figure 2 — Graph view — a run's task DAG

![Jobs graph view](https://docs.databricks.com/aws/en/assets/images/jobs-graph-view-b5531192581a05630243feaa9c52178b.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. Tasks as boxes with arrows for dependencies, coloured by status.
2. Click a failed task to see its error and output; use **Repair run** to rerun only failed tasks and their dependents.
3. Hover a task to see its duration and compute; click it to open output, logs and the Spark UI/query profile.
4. After fixing the cause, **Repair run** lets you choose which failed tasks to rerun; their downstream tasks rerun too, successful tasks keep their results.

**What it means for you:** Repair saves time and money — successful tasks are not rerun, and the repaired run keeps the same run ID with a new attempt number.

**Exam angle:** Associate §4: **Repair run** reruns failed + downstream tasks only.
<!-- visuals:end -->

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Lakeflow Jobs** | Databricks' orchestrator (formerly Workflows): runs tasks on a schedule or trigger, in dependency order, with retries and alerts. | Automating production pipelines. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **External location** | A Unity Catalog object pairing a cloud storage path with a storage credential. | Controls who may read/write files or create tables at that path. |
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
<!-- terms:end -->
