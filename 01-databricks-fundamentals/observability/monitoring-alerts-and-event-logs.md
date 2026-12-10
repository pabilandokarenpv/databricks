# Monitoring & Alerting — Jobs UI, Run History, Pipeline Event Logs, Lakehouse/SQL Alerts, Notifications, Data Quality Monitoring

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 6.1 (run history trends vs baselines), 6.2 (Jobs UI: statuses, task graph, upstream blockers, run times, failure rates) · [Professional](../../certifications/data-engineer-professional/README.md) Sections 4.2–4.5 (APIs/CLI/SDK, event logs, lakehouse alerts, Jobs UI/API)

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
