# Lakeflow Jobs — Tasks, Task Types, DAG Dependencies, Triggers, Control Flow (If/Else, For Each), Parameters, Retries, Repair Runs, Notifications, Monitoring

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) **Section 4 (16%)** and 6.1–6.2 · [Professional](../../certifications/data-engineer-professional/README.md) Sections 1.5 (UI/API/CLI), 1.9 (If/Else, For Each), 1.10, 4.2, 4.5, 8.2 (repairs, parameter overrides)
> *Formerly known as: **Databricks Workflows** / Databricks Jobs.*

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Lakeflow Jobs** | Databricks' orchestrator (formerly Workflows): runs tasks on a schedule or trigger, in dependency order, with retries and alerts. | Automating production pipelines. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **DAG** | Directed acyclic graph — boxes connected by one-way arrows with no loops. | Represents task dependencies in jobs, pipelines and Spark plans. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
| **Repair run** | Re-running only the failed tasks of a job run (and their dependents). | Recover quickly without redoing successful work. |
| **CLI / SDK / REST API** | Ways to control Databricks from code: command line tool, language libraries, HTTP endpoints. | Automation and integration with other systems. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **SQL warehouse** | Compute built specifically for SQL queries and BI dashboards. | Serving analysts and BI tools fast and cheaply, with automatic scaling for many users. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Lakeflow Connect** | Managed connectors that ingest from SaaS apps (Salesforce, Workday…) and databases (SQL Server, Postgres…). | No-code/low-code ingestion with incremental loads handled for you. |
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
<!-- terms:end -->

## Definition

**Lakeflow Jobs** is Databricks' orchestrator: a **job** is a set of **tasks** (notebooks, Python
scripts/wheels, SQL, pipelines, dashboards, dbt, other jobs, …) arranged as a **DAG** of
dependencies, started by a **trigger** (schedule, file arrival, table update, continuous, manual/API),
with **parameters**, **retries**, **timeouts**, **notifications**, **control flow** (If/Else, For
Each, Run Job), and per-task **compute**.

## Plain-English Analogy

An **airport departure board + ground crew**: each flight (task) can't board until its inbound
connections land (dependencies); departures are scheduled (cron) or triggered by events (cargo
arrived); if a flight is cancelled, you rebook **only the affected passengers** (repair run) instead
of re-flying everyone.

## How It Works

![Example Lakeflow job in the UI with four tasks and a daily trigger](https://docs.databricks.com/aws/en/assets/images/example-job-overview-3afc40004602e65c871bd67edfa87f9b.png)

*Source: [Databricks docs — Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/). The Graph view shows tasks as boxes connected by dependency arrows (the DAG); the right panel shows job-level settings — trigger (daily schedule), compute, parameters, notifications. Tasks without dependencies between them run in parallel.*

```mermaid
flowchart LR
    T0(["Trigger: file arrival on<br/>/Volumes/main/raw/orders/"]) --> A
    A["ingest (pipeline task:<br/>bronze/silver)"] --> B{"check_rows<br/>(If/Else: {{tasks.ingest.values.rows}} > 0)"}
    B -->|true| C["For Each country in<br/>[PH, SG, MY]<br/>→ notebook build_gold(country)"]
    B -->|false| N["notify_no_data (SQL alert)"]
    C --> D["refresh_dashboard<br/>(dashboard task)"]
    C --> E["quality_checks (SQL task)"]
    E -. "Run if: AT_LEAST_ONE_FAILED" .-> F["page_oncall (webhook)"]
```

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

### Figure 2 — How Run-if conditions play out

![Task dependencies example flow](https://docs.databricks.com/aws/en/assets/images/task-dependencies-flow-34b60644858ce1f6493cad3ebcbade71.png)

*Source: [Databricks docs — jobs/run-if](https://docs.databricks.com/aws/en/jobs/run-if)*

**How to read it, step by step**

1. The flow shows which tasks run or are **skipped/excluded** given each upstream outcome.
2. A cleanup/notification task with *All done* runs even if upstream failed.
3. *Upstream failed* tasks show as skipped when their Run-if is the default **All succeeded**.
4. The job run's final status reflects the outcome of its leaf tasks.

**What it means for you:** Run-if lets you express "always clean up", "send an alert only on failure" or "continue if at least one source loaded" without extra code or a second job.

**Exam angle:** Associate §4: pick **All done** for cleanup, **At least one failed** for failure handlers.

### Figure 3 — Jobs & Pipelines list

![Jobs list view with callouts](https://docs.databricks.com/aws/en/assets/images/jobs-list-screenshot-9bda7e63ad2514aac69cdc485a2ca54f.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. The **Jobs & pipelines** page lists every job and pipeline you can see.
2. Numbered callouts mark filters: owner, type (job/pipeline/ingestion), tags, favorites, search.
3. Columns show each job's name, last runs (coloured dots), trigger/schedule, owner and tags.
4. Click a job to open its tasks, runs and settings.

**What it means for you:** Your starting screen for monitoring — filter to your team's jobs with tags, and spot recent failures from the run-status dots without opening each job.

**Exam angle:** Associate §4/§6: tag jobs for ownership and cost attribution.

### Figure 4 — Runs tab — job and pipeline runs together

![Unified runs list](https://docs.databricks.com/aws/en/assets/images/runs-list-unified-4936fbdcf5e61b3d11a0055a02d765e6.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. The **Runs** tab combines job runs and pipeline updates.
2. Filters at the top (status, time, job), a graph of runs over time, and the run list below.
3. Each run row links to the run's graph, output and logs.
4. The graph above the list summarises status over the chosen time range.

**What it means for you:** One place to spot failure spikes across everything that is scheduled — both Lakeflow Jobs runs and pipeline updates — instead of checking jobs one by one.

**Exam angle:** Associate §6: monitor runs and identify failures.

### Figure 5 — Matrix view — one job's history, task by task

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

### Figure 6 — Graph view — a run's task DAG

![Jobs graph view](https://docs.databricks.com/aws/en/assets/images/jobs-graph-view-b5531192581a05630243feaa9c52178b.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. Tasks as boxes with arrows for dependencies, coloured by status.
2. Click a failed task to see its error and output; use **Repair run** to rerun only failed tasks and their dependents.
3. Hover a task to see its duration and compute; click it to open output, logs and the Spark UI/query profile.
4. After fixing the cause, **Repair run** lets you choose which failed tasks to rerun; their downstream tasks rerun too, successful tasks keep their results.

**What it means for you:** Repair saves time and money — successful tasks are not rerun, and the repaired run keeps the same run ID with a new attempt number.

**Exam angle:** Associate §4: **Repair run** reruns failed + downstream tasks only.

### Figure 7 — Timeline view — when each task started and ended

![Jobs timeline view](https://docs.databricks.com/aws/en/assets/images/jobs-timeline-view-1d4d752cd20e85134bd9b40e3235f8f7.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. Horizontal bars per task on a time axis (a Gantt chart).
2. Gaps reveal waiting (e.g. compute start-up); long bars reveal the critical path.
3. Compare start times of tasks that depend on each other: a gap between a parent ending and a child starting is usually **compute start-up**.
4. Overlapping bars show parallel tasks.

**What it means for you:** Optimise the **critical path** (the longest chain of dependent tasks); speeding up a parallel task that is not on that path doesn't shorten the run. Shared job compute, pools or serverless remove start-up gaps.

**Exam angle:** Professional §5: reduce wall-clock time — shared job compute/pools/serverless to cut start-up gaps.

### Figure 8 — For each task — iterations table

![Jobs For each task run history](https://docs.databricks.com/aws/en/assets/images/jobs-for-each-task-run-history-43e8013b346eb31d140a0bf392ac5550.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. A **For each** task runs a nested task once per input value (e.g. per table name), with configurable concurrency.
2. The iterations table lists each iteration's status; filter to failed ones.
3. The parent For each task receives an **input list** (static JSON or a task value from an upstream task).
4. **Concurrency** sets how many iterations run at the same time.
5. If iterations fail, repair reruns only the failed ones.

**What it means for you:** For each replaces copy-pasting the same task N times (one per table/region/customer) and keeps one definition to maintain.

**Exam angle:** Associate §4: control flow tasks — **If/else**, **For each**, **Run job**.
<!-- visuals:end -->

## Key Concepts

### Task types (Associate 4.2)

| Task type | Runs |
|---|---|
| **Notebook** | A notebook (workspace or Git source) with parameters |
| **Python script** / **Python wheel** | `.py` file / entry point of a wheel |
| **SQL** | SQL query, SQL file, **alert**, or legacy dashboard on a SQL warehouse |
| **Dashboard** | Refresh an AI/BI dashboard (and optionally send snapshot to subscribers) |
| **Pipeline** | Trigger an update of a Lakeflow Spark Declarative Pipeline (optionally full refresh) |
| **dbt** | dbt Core project commands |
| **JAR / Spark Submit** | JVM workloads |
| **Run Job** | Trigger another job (modular orchestration) |
| **If/else condition** | Branch on a boolean expression |
| **For each** | Loop a nested task over a list of inputs (parallelism configurable) |
| **Power BI**, Lakeflow Connect ingestion, etc. | Integrations |

### Dependencies and run-if conditions

Each task lists `depends_on`. **Run if** determines when it runs relative to upstream outcomes:

| Run if | Runs when upstream tasks… |
|---|---|
| `ALL_SUCCESS` (default) | all succeeded |
| `AT_LEAST_ONE_SUCCESS` | ≥1 succeeded |
| `NONE_FAILED` | none failed (some may be skipped) |
| `ALL_DONE` | all finished regardless of result (cleanup tasks) |
| `AT_LEAST_ONE_FAILED` | ≥1 failed (alerting/compensation) |
| `ALL_FAILED` | all failed |

If an upstream fails under ALL_SUCCESS, downstream tasks are **skipped/upstream failed**.

### Triggers (Associate 4.3–4.4)

| Trigger | Starts the job when | Good for |
|---|---|---|
| **Scheduled** (cron + timezone, or simple interval) | Clock time | Data that lands at known times; SLA reports |
| **File arrival** | New files arrive in a UC **volume** or **external location** path (polled ~every minute; needs file-events/permission) | Irregular partner drops |
| **Table update** | Source UC table(s) are updated (any/all of a set) | Downstream jobs that depend on another team's tables |
| **Continuous** | Always running; new run starts as soon as previous ends | Streaming jobs |
| Manual / API / `Run Job` task | On demand | Ad hoc, external orchestrators |

Time-based vs data-driven:

```mermaid
flowchart TD
    Q["When should the downstream job run?"] --> A{"Data arrival time<br/>predictable & SLA is clock-based?"}
    A -->|yes| S["Scheduled trigger"]
    A -->|no| B{"Depends on files landing?"}
    B -->|yes| F["File arrival trigger"]
    B -->|no| C{"Depends on another team's<br/>UC table being refreshed?"}
    C -->|yes| T["Table update trigger"]
    C -->|"needs constant processing"| K["Continuous"]
```

Data-driven triggers avoid both **wasted runs** (nothing new) and **missed data** (schedule fired
before data arrived).

### Parameters

| Kind | Detail |
|---|---|
| **Job parameters** | Key/values defined on the job, pushed to every task; override at run time ("Run now with different parameters") |
| **Task parameters** | Per-task values (notebook widgets, script args, SQL parameters) |
| **Dynamic value references** | `{{job.id}}`, `{{job.run_id}}`, `{{job.start_time.iso_date}}`, `{{job.parameters.env}}`, `{{tasks.ingest.values.rows}}`, `{{input}}` inside For Each |
| **Task values** | `dbutils.jobs.taskValues.set("rows", 1234)` in one task; read downstream via `{{tasks.<task>.values.<key>}}` or `taskValues.get` |

In a notebook: `dbutils.widgets.get("env")` reads the parameter.

### Control flow (Associate 4.1, Professional 1.9)

- **If/else condition task**: compares operands (`==`, `!=`, `>`, `>=`, `<`, `<=`) using literal or
  dynamic values → `true`/`false` branches.
- **For each task**: iterates a nested task over an input list (JSON array literal or a task value
  like `{{tasks.list_files.values.files}}`), with **concurrency** setting; each iteration gets
  `{{input}}`.
- **Run Job task**: compose jobs.
- **Retries**: per task — max retries, min interval between retries, retry on timeout.
- **Timeouts**: per task/job; **duration warning thresholds** for notifications.
- **Conditional tasks via run-if** (cleanup/alerting).

### Compute for tasks

- **Serverless** jobs compute (default recommendation), optionally performance-optimized.
- **Job clusters** (classic) created for the run; can be **shared across tasks** of the same job
  (one `job_cluster_key`) to avoid repeated startup.
- Existing all-purpose cluster (discouraged for production — cost, isolation).
- SQL tasks use a **SQL warehouse**; pipeline tasks use the pipeline's compute.

### Repair runs & parameter overrides (Professional 8.2)

When a multi-task run fails, **Repair run** re-runs **only the failed tasks and their dependents**,
reusing successful tasks' results — optionally with **changed parameters**. Each repair is recorded
in run history.

```mermaid
flowchart LR
    A[ingest ✅] --> B[transform ❌] --> C[publish ⏭ skipped]
    A --> D[audit ✅]
    R["Repair run (with new param date=2026-12-09)"] -.re-runs.-> B
    R -.re-runs.-> C
```

```bash
databricks jobs repair-run 1234567 --rerun-tasks transform --job-parameters '{"date":"2026-12-09"}'
databricks jobs run-now 98765 --job-parameters '{"env":"prod","date":"2026-12-10"}'
```

### Notifications & monitoring (Associate 6.1–6.2, Professional 4.2, 4.5)

- Notifications on **start, success, failure, duration warning, streaming backlog** to email,
  Slack, Teams, webhooks, PagerDuty.
- **Jobs UI**: runs list (status, duration, trigger), **matrix view** (task status across runs — spot
  recurring failures), **Graph** & **Timeline** (Gantt) views — find the **upstream blocker** and the
  longest task.
- **Run statuses**: `Pending`, `Queued`, `Running`, `Succeeded`, `Failed`, `Timed out`, `Canceled`,
  `Skipped`, `Upstream failed`, `Excluded`, `Succeeded with failures` (job-level when leaf failures
  are allowed).
- **Run history baselines**: compare current duration to previous runs to spot regressions
  (Associate 6.1); system table `system.lakeflow.job_run_timeline` / `job_task_run_timeline` for
  SQL trend analysis.
- **Queueing** and **max concurrent runs** settings control overlapping runs.

### Creating/automating jobs (Professional 1.5)

| Method | Example |
|---|---|
| UI | Jobs & Pipelines → Create job |
| **Bundles** | `resources/jobs/*.yml` → `databricks bundle deploy` (recommended for prod) |
| CLI | `databricks jobs create --json @job.json`, `run-now`, `get-run`, `list-runs` |
| REST API | `POST /api/2.2/jobs/create`, `/jobs/run-now`, `/jobs/runs/get` |
| SDK | `WorkspaceClient().jobs.create(...)` |

```yaml
# resources/daily_sales.job.yml (bundle)
resources:
  jobs:
    daily_sales:
      name: daily_sales_${bundle.target}
      trigger:
        file_arrival: { url: /Volumes/main/raw/orders/ }
      parameters:
        - { name: env, default: ${bundle.target} }
      tasks:
        - task_key: ingest
          pipeline_task: { pipeline_id: ${resources.pipelines.sales_etl.id} }
        - task_key: gold
          depends_on: [{ task_key: ingest }]
          notebook_task: { notebook_path: ../src/build_gold.py }
          max_retries: 2
          min_retry_interval_millis: 60000
      email_notifications:
        on_failure: [oncall@acme.com]
```

## Use Cases

- Nightly: ingest → silver → gold → refresh dashboard → alert.
- Partner drop: file arrival trigger → For Each file group.
- Cross-team: table update trigger when `finance.gold.fx_rates` refreshes.

## When NOT to

- Pipeline-internal dependencies (bronze→silver→gold tables) are better declared **inside** a
  declarative pipeline; the job orchestrates the pipeline as one task plus non-pipeline work.
- Very high-frequency micro-orchestration (seconds) → streaming instead of jobs.

## Why It's Important

- **Exam:** Associate Section 4 = **16%**; Professional 1.5, 1.9, 8.2 and monitoring sections.

## Hands-on Lab

Build a 4-task job with a task value, an If/Else, a For Each over `["PH","SG"]`, a file arrival
trigger on a volume, then force a failure and use **Repair run**. See
[Associate Domain 4 labs](../../certifications/data-engineer-associate/domain-4-working-with-lakeflow-jobs/labs.md).

## Exam Tips

- Re-run only failed tasks → **Repair run** (not "run now").
- Irregular file drops → **file arrival trigger**; depends on another table → **table update trigger**.
- Branching → **If/else task**; looping over a list → **For each task**.
- Pass values between tasks → **task values**.
- Cleanup regardless of outcome → run-if **ALL_DONE**.
- Production compute → **serverless jobs / job clusters**, not all-purpose.

## Related Terms

[Declarative pipelines](../pipelines/lakeflow-declarative-pipelines.md) · [Bundles](../devops/declarative-automation-bundles.md) ·
[CLI/SDK/API](../devops/cli-sdk-rest-api.md) · [Monitoring](../observability/monitoring-alerts-and-event-logs.md)
