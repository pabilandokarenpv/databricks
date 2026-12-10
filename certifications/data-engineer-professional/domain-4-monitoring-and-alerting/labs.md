# Section 4 Labs — Monitoring & Alerting

System tables require an admin to enable schemas; Free Edition availability varies — if a query
fails, study the query and expected output.

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **System tables** | Read-only tables in the `system` catalog with Databricks' own operational data: billing, audit, lineage, job runs, queries. | Cost analysis, monitoring and auditing with plain SQL. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **CLI / SDK / REST API** | Ways to control Databricks from code: command line tool, language libraries, HTTP endpoints. | Automation and integration with other systems. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
<!-- terms:end -->

## Lab 4.1 — System tables

```sql
SELECT usage_date, sku_name, sum(usage_quantity) dbus
FROM system.billing.usage WHERE usage_date >= current_date() - 14 GROUP BY ALL ORDER BY 1;

SELECT job_id, count_if(result_state = 'FAILED') failed, count(*) runs
FROM system.lakeflow.job_run_timeline
WHERE period_start_time >= current_date() - 14 GROUP BY job_id ORDER BY failed DESC;

SELECT event_time, user_identity.email, service_name, action_name
FROM system.access.audit WHERE event_date >= current_date() - 1 ORDER BY event_time DESC LIMIT 50;

SELECT statement_text, total_duration_ms FROM system.query.history ORDER BY start_time DESC LIMIT 20;
```

## Lab 4.2 — SDK monitoring in a notebook

```python
from databricks.sdk import WorkspaceClient
w = WorkspaceClient()
for job in w.jobs.list(limit=10):
    runs = list(w.jobs.list_runs(job_id=job.job_id, limit=5))
    print(job.settings.name, [ (r.state.life_cycle_state, r.state.result_state) for r in runs ])
```

CLI equivalent: `databricks jobs list-runs --job-id <id> --limit 5`.

## Lab 4.3 — Pipeline event log

```sql
SELECT timestamp, event_type, level, message
FROM event_log(TABLE(lab.pipe.silver_orders)) ORDER BY timestamp DESC LIMIT 50;

SELECT details:flow_progress:data_quality:expectations AS dq
FROM event_log(TABLE(lab.pipe.silver_orders)) WHERE event_type = 'flow_progress';
```

## Lab 4.4 — Alert + job branching

1. Create SQL query `SELECT count(*) AS bad FROM lab.pipe.silver_orders WHERE country IS NULL`.
2. Create an **alert**: trigger when `bad > 0`, notify yourself.
3. Add the alert as a **SQL task** in a job; downstream **If/else** on the alert task result (or use a
   notebook task that sets a task value from the same query) to branch to "notify" vs "publish".

## Lab 4.5 — Jobs UI

Run the Associate Section 4 job several times with intermittent failures; use **matrix view** to see
failure patterns and **timeline** to find the critical path.

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Timeline view — when each task started and ended

![Jobs timeline view](https://docs.databricks.com/aws/en/assets/images/jobs-timeline-view-1d4d752cd20e85134bd9b40e3235f8f7.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. Horizontal bars per task on a time axis (a Gantt chart).
2. Gaps reveal waiting (e.g. compute start-up); long bars reveal the critical path.
3. Compare start times of tasks that depend on each other: a gap between a parent ending and a child starting is usually **compute start-up**.
4. Overlapping bars show parallel tasks.

**What it means for you:** Optimise the **critical path** (the longest chain of dependent tasks); speeding up a parallel task that is not on that path doesn't shorten the run. Shared job compute, pools or serverless remove start-up gaps.

**Exam angle:** Professional §5: reduce wall-clock time — shared job compute/pools/serverless to cut start-up gaps.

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
<!-- visuals:end -->
