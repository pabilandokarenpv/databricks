# Lakeflow Jobs — Tasks, Task Types, DAG Dependencies, Triggers, Control Flow (If/Else, For Each), Parameters, Retries, Repair Runs, Notifications, Monitoring

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) **Section 4 (16%)** and 6.1–6.2 · [Professional](../../certifications/data-engineer-professional/README.md) Sections 1.5 (UI/API/CLI), 1.9 (If/Else, For Each), 1.10, 4.2, 4.5, 8.2 (repairs, parameter overrides)
> *Formerly known as: **Databricks Workflows** / Databricks Jobs.*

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
