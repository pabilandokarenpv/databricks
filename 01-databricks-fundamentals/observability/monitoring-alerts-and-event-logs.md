# Monitoring & Alerting — Jobs UI, Run History, Pipeline Event Logs, Lakehouse/SQL Alerts, Notifications, Data Quality Monitoring

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 6.1 (run history trends vs baselines), 6.2 (Jobs UI: statuses, task graph, upstream blockers, run times, failure rates) · [Professional](../../certifications/data-engineer-professional/README.md) Sections 4.2–4.5 (APIs/CLI/SDK, event logs, lakehouse alerts, Jobs UI/API)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Lakehouse** | Data-lake storage + warehouse reliability (via Delta Lake) + one governance layer (Unity Catalog). | One copy of data serving BI, data engineering and AI together. |
| **CLI / SDK / REST API** | Ways to control Databricks from code: command line tool, language libraries, HTTP endpoints. | Automation and integration with other systems. |
| **System tables** | Read-only tables in the `system` catalog with Databricks' own operational data: billing, audit, lineage, job runs, queries. | Cost analysis, monitoring and auditing with plain SQL. |
| **Repair run** | Re-running only the failed tasks of a job run (and their dependents). | Recover quickly without redoing successful work. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
| **DAG** | Directed acyclic graph — boxes connected by one-way arrows with no loops. | Represents task dependencies in jobs, pipelines and Spark plans. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Spark UI** | The web pages showing what Spark did: jobs, stages, tasks, memory, shuffles. | Diagnosing slow or failing jobs (skew, spill, OOM). |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Expectation** | A data-quality rule on a pipeline dataset (e.g. `id IS NOT NULL`) with an action: warn, drop row, or fail. | Catching bad data automatically and measuring quality every run. |
| **Audit log** | Records of who did what and when (`system.access.audit`). | Security investigations and compliance. |
<!-- terms:end -->

## Definition

**Monitoring** is continuously observing the health of jobs, pipelines, data, and cost;
**alerting** is notifying people (or triggering actions) when something crosses a threshold. On
Databricks the toolkit is: the **Jobs UI** (runs, matrix, graph, timeline), **job notifications**,
the **pipeline event log** and pipeline UI, **SQL/lakehouse alerts**, **data quality monitoring**,
**system tables**, and the **REST API/CLI/SDK**.

## Plain-English Analogy

A **hospital ward**: the Jobs UI is the nurse's station board (who's in, who's critical); the event
log is each patient's chart; alerts are the beeping monitors; system tables are the hospital's
statistics office; repair runs are the targeted treatment rather than re-admitting everyone.

## How It Works

```mermaid
flowchart TB
    subgraph Signals
        J[Job & task runs]
        P[Pipeline updates & event log]
        D[Table data: freshness, nulls, drift]
        C[Cost & usage]
        S[Security/audit events]
    end
    subgraph Tools
        UI["Jobs UI: runs list · matrix · graph · timeline"]
        EL["Pipeline UI + event_log()"]
        DQM["Data quality monitoring<br/>(profiles, anomaly detection)"]
        SYS["System tables"]
        AL["Lakehouse / SQL alerts"]
        NT["Job notifications:<br/>email · Slack · Teams · webhook · PagerDuty"]
    end
    J --> UI & NT & SYS
    P --> EL --> AL
    D --> DQM --> AL
    C --> SYS --> AL
    S --> SYS
    AL --> Out["Notify / trigger job branch"]
```

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Finished runs graph (last 48 hours, by status)

![Jobs finished runs count graph](https://docs.databricks.com/aws/en/assets/images/jobs-finished-runs-count-graph-53227e11e236134ca1af1086afc1d6d5.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. Bars show runs completed per time bucket, colour-coded by result (succeeded, failed, etc.).
2. Hover a bar to see the count per status at that time.
3. Combine with the status filter to list only the failed runs from that spike.

**What it means for you:** A cluster of failures at the same time is usually something systemic (a source outage, an expired credential or token, a quota limit) rather than one bad job — investigate the shared dependency first.

**Exam angle:** Context for monitoring questions.

### Figure 2 — Runs list — 60 days of history

![Runs list](https://docs.databricks.com/aws/en/assets/images/job-runs-list-7b350f76a76766c923946e10233cf42a.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. Each row: start time, job, **trigger** (schedule, file arrival, manual, continuous), duration, status.
2. Click a run to open its details and task outputs.
3. Columns: start time, job/pipeline name, run ID, **trigger type**, duration, status, and who/what launched it.
4. Filter by status = Failed to build a triage list; open a run to see the failing task's error and output.

**What it means for you:** The UI keeps 60 days of run history. For longer-term analysis (SLA trends, average durations), query the `system.lakeflow.job_run_timeline` and `job_task_run_timeline` system tables.

**Exam angle:** Professional §4: long-term run analytics → system tables.

### Figure 3 — List view of a run's tasks

![Jobs list view](https://docs.databricks.com/aws/en/assets/images/jobs-list-view-ba297492289f531b0f4de578675fff74.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. Table of tasks with status, type, resource (compute), duration and dependencies.
2. Sort by duration to find the slowest task in the run.
3. The resource column shows whether each task ran on serverless, job compute or a SQL warehouse.
4. The dependency column lists each task's parents.

**What it means for you:** A quick tabular way to compare task durations and compute choices inside one run — handy when the graph is too big to read.

**Exam angle:** Context.

### Figure 4 — Spark UI — Structured Streaming query statistics

![Structured Streaming query statistics](https://spark.apache.org/docs/latest/img/webui-structured-streaming-detail.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. Charts: **input rate** (rows/s arriving), **process rate** (rows/s processed), **batch duration**, input rows per batch.
2. If input rate stays above process rate, the query **falls behind** (growing backlog).
3. **Batch duration** close to or above the trigger interval means each micro-batch takes longer than the time between batches — the stream will lag.
4. **State rows / memory** charts (for stateful queries) show whether state is bounded by a watermark or growing forever.

**What it means for you:** The health check for a stream: process rate must keep up with input rate, and state must stay bounded.

**Exam angle:** Professional §4: monitor streaming lag (also via `StreamingQueryListener` / pipeline event log).

### Figure 5 — Expectations in the pipeline graph

![Pipeline expectations flow graph](https://docs.databricks.com/aws/en/assets/images/flow-graph-c2f8bac291da88399a8d8d13296b7c38.png)

*Source: [Databricks docs — ldp/expectations](https://docs.databricks.com/aws/en/ldp/expectations)*

**How to read it, step by step**

1. Each dataset node in the pipeline graph shows its **expectations** (data-quality constraints).
2. Selecting a dataset shows **records passed / failed** per expectation in the data quality tab.
3. The **data quality** panel shows, per expectation: name, constraint, action (warn/drop/fail), **records passed**, **records failed**, and % failed.
4. The same numbers are stored in the pipeline **event log** (`flow_progress` events → `details:flow_progress.data_quality.expectations`) so you can chart them over time.

**What it means for you:** Quality rules live next to the transformation and are measured on every update — visible data quality instead of a separate test suite that nobody runs. Because metrics land in the event log, you can alert when the failure rate jumps.

**Exam angle:** Associate §3: `CONSTRAINT name EXPECT (cond)` = warn (keep row, count failure).

### Figure 6 — Query history — the query summary panel

![Query execution summary simple view](https://docs.databricks.com/aws/en/assets/images/query-profile-summary-4e219e1124680c6f61b9a3bc426072c9.png)

*Source: [Databricks docs — sql/user/queries/query-profile](https://docs.databricks.com/aws/en/sql/user/queries/query-profile)*

**How to read it, step by step**

1. Open **Query History**, click a query: the panel shows **status, duration, rows returned, bytes read**, and which **warehouse/compute** ran it.
2. The time breakdown splits **scheduling / waiting for compute**, **optimizing**, and **executing** — tells you whether the problem is the query or a queue.
3. Metrics such as *bytes read from cache* and *files/partitions pruned* show whether data skipping worked.

**What it means for you:** First stop when "the dashboard is slow": is time spent queuing (scale the warehouse) or executing (fix the query/table layout)?

**Exam angle:** Associate §6 / Professional §4–5: use **query history + query profile** to diagnose slow SQL; long queue time → increase warehouse size/max clusters.
<!-- visuals:end -->

## Key Concepts

### Jobs UI (Associate 6.2, Professional 4.5)

| View | Use |
|---|---|
| **Runs list** | Status, start, duration, trigger, run-as per run |
| **Matrix view** | Grid of tasks × recent runs, colored by status — spot a task that fails intermittently or is getting slower |
| **Graph view** | The DAG for a run — failed task in red, downstream **Upstream failed/skipped** → find the **upstream blocker** |
| **Timeline (Gantt)** | Task durations and overlaps — find the critical path / longest task |
| **Run details** | Task output, error message, logs link, Spark UI link, repair button |
| **Duration chart** | Compare run duration to historical runs — **baseline** for regression detection (6.1) |

Interpreting statuses: `Failed` (task error), `Timed out` (exceeded timeout), `Canceled`,
`Skipped` (condition/run-if not met), `Upstream failed` (dependency failed), `Excluded` (excluded by
repair/selection), `Queued` (waiting for capacity/concurrency limit), `Pending` (starting compute).

Failure rate & trend analysis at scale → `system.lakeflow.job_run_timeline`.

### Job notifications

Per job or task: `on_start`, `on_success`, `on_failure`, `on_duration_warning_threshold_exceeded`,
`on_streaming_backlog_exceeded`; destinations email/Slack/Teams/webhook/PagerDuty. Options to mute
skipped/canceled runs.

### Pipeline event log (Professional 4.3)

```sql
-- Latest update status & errors
SELECT timestamp, event_type, level, message
FROM event_log('<pipeline-id>')
WHERE level IN ('ERROR', 'WARN') ORDER BY timestamp DESC;

-- Data quality per dataset/expectation
SELECT origin.flow_name,
       explode(from_json(details:flow_progress:data_quality:expectations,
               'array<struct<name:string,dataset:string,passed_records:int,failed_records:int>>')) AS e
FROM event_log('<pipeline-id>') WHERE event_type = 'flow_progress';

-- Backlog / throughput
SELECT timestamp, details:flow_progress:metrics:num_output_rows, details:flow_progress:metrics:backlog_bytes
FROM event_log(TABLE(main.sales.silver_orders)) WHERE event_type = 'flow_progress';
```

The event log can be published to a UC table (pipeline setting) for dashboards/alerts.

### Lakehouse / SQL alerts (Professional 4.4)

An **alert** runs a query on a schedule and evaluates a condition (`value > threshold`, `!=`, etc.)
on a result column; when triggered it notifies destinations, and can be a **task in a job** —
letting a job **branch** (with If/Else on the alert outcome) or page on-call.

```sql
-- Alert query: freshness check
SELECT timestampdiff(MINUTE, max(event_ts), current_timestamp()) AS minutes_stale
FROM main.silver.events;
-- Condition: minutes_stale > 60 → notify #data-oncall
```

Monitoring targets named by the guide → example alert query source:

| Target | Query on |
|---|---|
| Business metrics | gold tables (revenue drop vs 7-day avg) |
| Data quality | event log expectations / quality-monitor metric tables |
| Anomalies | data quality monitoring anomaly results |
| Usage & cost | `system.billing.usage` |
| Warehouse health | `system.compute.warehouse_events`, `system.query.history` |
| Audit events | `system.access.audit` |
| AI agent quality | agent evaluation/monitoring tables (MLflow) |
| Job branching | alert task result → If/Else in a job |

### Data quality monitoring (formerly Lakehouse Monitoring)

Attach to a UC table: **snapshot**, **time series**, or **inference** profiles; computes metrics
(null %, distinct counts, distribution stats, drift) into **profile metrics** and **drift metrics**
tables plus an auto-generated dashboard; schema/catalog-level **anomaly detection** checks
freshness and completeness automatically. Alerts on those metric tables.

### Monitoring streams

- Spark UI Structured Streaming tab, `query.lastProgress`.
- Job notification **streaming backlog** thresholds.
- Pipeline event log `backlog_bytes`/`backlog_records`.

## Use Cases

- Matrix view shows `gold_refresh` failing every Monday → upstream file arrives late Mondays → switch
  to file arrival trigger.
- Alert when daily cost > ₱X; alert when silver freshness > 60 min.
- Expectation failure counts trending up → upstream data contract break.

## When NOT to

- Don't build custom polling scripts where built-in notifications suffice.
- Don't alert on everything — alert on SLA-relevant signals.

## Why It's Important

- **Exam:** Associate 6.1–6.2; Professional Section 4 (10%) wholly.

## Hands-on Lab

Create a job that fails every other run, observe matrix view, add failure notification, create a SQL
alert on a freshness query, and query a pipeline's event log. See
[Associate Domain 6 labs](../../certifications/data-engineer-associate/domain-6-troubleshooting-monitoring-optimization/labs.md).

## Exam Tips

- Find the root task in a failed DAG → **Graph view**: first **Failed** task; downstream are
  **Upstream failed**.
- Spot intermittent failures/slowdowns across runs → **matrix view** / duration history.
- Pipeline expectation metrics & errors → **event log**.
- Threshold on a query result → **alert** (can be a job task).

## Related Terms

[System tables](system-tables.md) · [Lakeflow Jobs](../orchestration/lakeflow-jobs.md) ·
[Expectations](../pipelines/data-quality-expectations.md) · [CLI/SDK/API](../devops/cli-sdk-rest-api.md)
