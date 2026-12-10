# Section 4: Working with Lakeflow Jobs (16%)

~7 questions. It asks: **"Can you orchestrate a multi-step pipeline — right task types, correct
dependencies, retries and conditional branches/loops, and the right trigger (time-based or
data-driven)?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Lakeflow Jobs** | Databricks' orchestrator (formerly Workflows): runs tasks on a schedule or trigger, in dependency order, with retries and alerts. | Automating production pipelines. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
| **DAG** | Directed acyclic graph — boxes connected by one-way arrows with no loops. | Represents task dependencies in jobs, pipelines and Spark plans. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **Idempotent** | Safe to run more than once with the same result (no duplicates). | Retries and re-runs don't corrupt data. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **SQL warehouse** | Compute built specifically for SQL queries and BI dashboards. | Serving analysts and BI tools fast and cheaply, with automatic scaling for many users. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **External location** | A Unity Catalog object pairing a cloud storage path with a storage credential. | Controls who may read/write files or create tables at that path. |
<!-- terms:end -->

## Why this section is shaped the way it is

A correct transformation that runs at the wrong time, in the wrong order, or not at all after a
transient failure is still a broken pipeline. Lakeflow Jobs (formerly Workflows) is the native
orchestrator; the exam tests its building blocks precisely: task types, DAG dependencies and run-if
conditions, retries, If/else and For each tasks, and the trigger types — especially choosing
**file arrival** or **table update** over a cron schedule when data arrival is unpredictable.

## Plain-English analogies

- **Job** = a flight schedule; **task** = a flight; **dependency** = connecting flight that waits for
  the inbound; **retry** = rebooking after a cancellation; **If/else** = weather diversion; **For each**
  = the same route flown to several cities.
- **Scheduled trigger** = the bus leaves at 8:00 whether passengers are there or not; **file arrival**
  = the taxi leaves when the passenger arrives; **table update** = the relay runner starts when the
  previous runner hands over the baton.

Reference doc: [`lakeflow-jobs.md`](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md)
(+ [`databricks-sql.md`](../../../01-databricks-fundamentals/platform/databricks-sql.md) for SQL/dashboard tasks,
[`lakeflow-declarative-pipelines.md`](../../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) for pipeline tasks).

<!-- visuals:start -->
## What it looks like in Databricks — official images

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

### Figure 3 — Matrix view — one job's history, task by task

![Jobs matrix view](https://docs.databricks.com/aws/en/assets/images/jobs-matrix-view-65c38b6a00bc5962ad2ed9548bb9458a.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. Columns = runs (newest on the left), rows = the job total plus each task.
2. Bar colour = status, bar height = duration.
3. Hover a cell to see that task's start time, duration and status for that run.
4. A task that is red in a few columns but green in others is **flaky** — look for timeouts, external dependencies or race conditions.
5. A bar growing taller run after run shows a task slowly degrading (growing data, missing OPTIMIZE).

**What it means for you:** The matrix shows *which task* fails intermittently or is getting slower over time — patterns you can't see by opening one run at a time.

**Exam angle:** Associate §4/§6: diagnose flaky tasks; then repair run.
<!-- visuals:end -->

## 4.1 — Control flow: retries, conditional tasks (branching, looping)

```mermaid
flowchart LR
    A["extract_api<br/>(notebook, retries=3,<br/>min interval 2 min)"] -->|sets task value rows| B{"If/else:<br/>{{tasks.extract_api.values.rows}} > 0"}
    B -->|true| C["For each region in<br/>['PH','SG','ID'] (concurrency 3)<br/>→ notebook load_region({{input}})"]
    B -->|false| D["SQL alert: no data"]
    C --> E["cleanup (run if: ALL_DONE)"]
```

| Feature | Detail |
|---|---|
| **Retries** | Per task: max retries, minimum interval between attempts, retry on timeout; serverless tasks may auto-retry (disable for non-idempotent work) |
| **Timeout** | Per task/job; fails the run if exceeded |
| **If/else condition task** | Compare two operands (`==`, `!=`, `>`, `>=`, `<`, `<=`) — literals, job parameters, task values — route to `true`/`false` branches |
| **For each task** | Runs a nested task once per item in a list (literal JSON array or task value), with configurable concurrency; item available as `{{input}}` |
| **Run-if conditions** | `ALL_SUCCESS` (default), `AT_LEAST_ONE_SUCCESS`, `NONE_FAILED`, `ALL_DONE`, `AT_LEAST_ONE_FAILED`, `ALL_FAILED` |
| **Task values** | `dbutils.jobs.taskValues.set(key, value)` → downstream `{{tasks.<task>.values.<key>}}` |
| **Run Job task** | Call another job (modular orchestration) |

## 4.2 — Task types and DAG dependencies

| Task type | Use for |
|---|---|
| Notebook | PySpark/SQL notebook logic (parameters via widgets) |
| **SQL** (query / file / alert) | SQL on a SQL warehouse; alerts as tasks |
| **Dashboard** | Refresh AI/BI dashboard, send snapshots to subscribers |
| **Pipeline** | Run a declarative pipeline update (option: full refresh) |
| Python script / wheel | Packaged code |
| dbt, JAR, Spark Submit | Other runtimes |
| Run Job | Another job |
| If/else, For each | Control flow |

Dependencies form a **DAG** (no cycles). Tasks without mutual dependencies run **in parallel**. A
failed upstream under `ALL_SUCCESS` marks dependents **Upstream failed** (skipped).

## 4.3 — Schedules and trigger types

| Trigger | Fires when | Config notes |
|---|---|---|
| **Scheduled** | Cron/interval time | Quartz cron + timezone; pause/unpause |
| **File arrival** | New files in a **UC volume or external location** path | Requires UC; checks roughly every minute; optional min time between triggers & wait-after-last-change |
| **Table update** | One or more UC tables updated (any/all) | Good for cross-team dependencies |
| **Continuous** | Always; new run when the previous ends | Streaming workloads |
| Manual / API | On demand | `run-now` |

## 4.4 — Time-based vs data-driven

```mermaid
flowchart TD
    Q["Choose a trigger"] --> A{"Does data arrive at a<br/>predictable time AND the SLA<br/>is clock-based (report by 7am)?"}
    A -->|yes| S["Scheduled"]
    A -->|no| B{"What signals readiness?"}
    B -->|"files land in storage/volume"| F["File arrival"]
    B -->|"another table is refreshed"| T["Table update"]
    B -->|"continuous stream"| C["Continuous"]
```

Data-driven triggers prevent **empty runs** (wasted compute) and **premature runs** (schedule fires
before data lands → incomplete output).

## Worked scenarios

1. **Supplier uploads files at random times 0–3 times per day; process within minutes of arrival.**
   → **File arrival trigger** on the volume/external location path.
2. **Marketing's gold job must run after Finance's `fx_rates` table refreshes (owned by another
   team, unpredictable time).** → **Table update trigger** on that table.
3. **Executive report must be ready by 07:00 Manila time; source loads finish by 05:00 reliably.** →
   **Scheduled** trigger (cron, timezone Asia/Manila).
4. **An API call fails ~5% of the time transiently.** → task **retries** with a minimum retry
   interval.
5. **Run the same notebook for 12 countries in parallel without 12 tasks.** → **For each** task with
   the country list, concurrency set.
6. **Only refresh the dashboard if the ingest task loaded > 0 rows.** → ingest sets a **task value**;
   **If/else** task checks it; dashboard task on the true branch.
7. **A cleanup task must always run, even if previous tasks fail.** → run-if **ALL_DONE**.
8. **A job's ingestion runs in a pipeline, then a SQL quality query, then a dashboard refresh.** →
   pipeline task → SQL task → dashboard task with dependencies.

## Common traps

| Trap | Reality |
|---|---|
| "Use a frequent schedule (every minute) to catch irregular files" | Wasteful/racy — use **file arrival** |
| "Retries fix logic bugs" | Retries fix **transient** failures; bugs fail every attempt |
| "For each = loop in Python inside one notebook" | The **For each task** gives per-iteration runs, retries, and parallelism in the UI |
| "File arrival works on any DBFS path" | Needs a **UC volume or external location** |
| "Dependents run after a failed upstream" | Under default `ALL_SUCCESS`, they're **upstream failed** |

## Must-know checklist

- [ ] Task types: notebook, SQL (query/alert), dashboard, pipeline, Python wheel, Run Job
- [ ] Run-if options, especially ALL_DONE / AT_LEAST_ONE_FAILED
- [ ] Retries, timeouts
- [ ] If/else and For each configuration; `{{input}}`; task values
- [ ] Scheduled vs file arrival vs table update vs continuous; when to choose each

Labs: [`labs.md`](labs.md) · Practice: [`../practice-questions/domain-4-questions.md`](../practice-questions/domain-4-questions.md)
