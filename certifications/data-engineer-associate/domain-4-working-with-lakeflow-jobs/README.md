# Section 4: Working with Lakeflow Jobs (16%)

~7 questions. It asks: **"Can you orchestrate a multi-step pipeline — right task types, correct
dependencies, retries and conditional branches/loops, and the right trigger (time-based or
data-driven)?"**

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
