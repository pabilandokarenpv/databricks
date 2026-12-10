# Section 4: Monitoring and Alerting (10%)

~6 questions. It asks: **"Can you observe cost, reliability, audit, data quality, and performance of
your workloads — using system tables, APIs/CLI/SDK, pipeline event logs, Lakehouse alerts, and the
Jobs UI/API — and alert the right people automatically?"**

## Why this section is shaped the way it is

Production means someone notices problems before the CEO does. Each objective is one observability
surface. Distractors use the wrong surface for the question: scraping the API for 6 months of cost
trends (use system tables), reading Spark logs for expectation counts (use the event log), building
a custom poller where a notification/alert exists.

## Plain-English analogies

- **System tables** = the building's meter readings and CCTV archive, as spreadsheets.
- **Event log** = each pipeline's medical chart.
- **Lakehouse alert** = a smoke detector you wire to any query.
- **Jobs UI matrix view** = a classroom attendance grid — spot who's always absent.

Docs: [`system-tables.md`](../../../01-databricks-fundamentals/observability/system-tables.md) ·
[`monitoring-alerts-and-event-logs.md`](../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) ·
[`cli-sdk-rest-api.md`](../../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md) ·
[`lakeflow-jobs.md`](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md)

## Which surface answers which question?

```mermaid
flowchart TD
    Q["Monitoring question"] --> A{"Historical, aggregate,<br/>cross-workspace?"}
    A -->|cost| B["system.billing.usage + list_prices"]
    A -->|who did what| C["system.access.audit"]
    A -->|job reliability trends| D["system.lakeflow.job_run_timeline"]
    A -->|cluster/warehouse config| E["system.compute.*"]
    Q --> F{"One pipeline's health / data quality?"} --> G["Pipeline event log"]
    Q --> H{"Programmatic status in CI/scripts?"} --> I["REST API / CLI / SDK"]
    Q --> J{"Notify when a condition holds?"} --> K["Lakehouse/SQL alert (or job notification)"]
    Q --> L{"Why did THIS run fail/slow?"} --> M["Jobs UI: graph, timeline, matrix; run output"]
```

## 4.1 — System tables

| Table | Use |
|---|---|
| `system.billing.usage` (+ `list_prices`) | DBUs & $ by job, warehouse, pipeline, tag, user (`usage_metadata`, `custom_tags`, `identity_metadata`) |
| `system.compute.clusters`, `warehouses`, `warehouse_events` | Config drift, missing auto-termination, warehouse scaling |
| `system.access.audit` | Permission changes, data access, logins, deletes |
| `system.access.table_lineage` / `column_lineage` | Impact analysis |
| `system.lakeflow.jobs`, `job_tasks`, `job_run_timeline`, `job_task_run_timeline`, pipelines tables | Failure rates, durations, SLA misses, trigger types |
| `system.query.history` | Slow/expensive SQL |

## 4.2 — REST API, CLI, SDK

`databricks jobs list-runs --job-id`, `get-run`; `GET /api/2.2/jobs/runs/get` (`life_cycle_state`,
`result_state`); SDK `w.jobs.list_runs(...)`, `w.pipelines.list_pipeline_events(...)`. Use for
**operational automation** (CI gates, chatops, ticket creation), not long-term analytics.

## 4.3 — Pipeline event logs

`event_log('<pipeline-id>')` or `event_log(TABLE(catalog.schema.table))`; event types
`flow_progress` (rows, backlog, **data quality expectations**), `update_progress`, `flow_definition`
(lineage/schema), `user_action`, errors. Publish the event log to a UC table for dashboards/alerts.

## 4.4 — Lakehouse alerts

An alert evaluates a query result on a schedule and notifies (email/Slack/webhook/PagerDuty); can run
as a **job task** whose outcome drives **job branching** (If/else).

| Monitor | Alert query on |
|---|---|
| Business metrics | gold KPIs vs baseline |
| Data quality | event log expectation failures / quality monitoring metric tables |
| Anomalies | data quality monitoring anomaly outputs (freshness/completeness) |
| Usage & cost | `system.billing.usage` |
| SQL warehouse health | `system.query.history`, warehouse events (queueing, errors) |
| Audit/security events | `system.access.audit` (e.g., grants on PII tables) |
| AI agent quality | MLflow/agent monitoring evaluation tables |
| Job branching | alert task result → If/else |

## 4.5 — Lakeflow Jobs UI & Jobs API

Runs list, **matrix view** (task status across runs), **graph** (blockers), **timeline** (critical
path), duration history (baselines), task output & logs; notifications (failure, duration warning,
streaming backlog); API equivalents for automation.

## Worked scenarios

1. **FinOps wants monthly DBU cost per team.** → `system.billing.usage` grouped by `custom_tags`
   (team) joined to `list_prices`.
2. **Security asks who granted SELECT on a PII table last week.** → `system.access.audit`
   (`unityCatalog`, `updatePermissions`).
3. **Silver expectation failure counts must be charted daily.** → Pipeline **event log**
   `flow_progress` data_quality metrics (published to a table) → dashboard/alert.
4. **Page on-call if gold freshness > 60 min.** → **Alert** on `max(event_ts)` freshness query.
5. **GitHub Action must block deploy if the last integration-test run failed.** → Jobs **API/CLI**
   `list-runs` / `get-run` result_state.
6. **Which task in a 12-task job usually takes the longest?** → **Timeline** view / `job_task_run_timeline`.
7. **Find jobs with failure rate > 10% across all workspaces.** → `system.lakeflow.job_run_timeline`.

## Common traps

| Trap | Reality |
|---|---|
| Use the API for 6-month trends | System tables |
| Expectation metrics are in Spark driver logs | Pipeline event log |
| Alerts only notify | They can also drive job branching as tasks |
| System tables are real-time | They lag; use notifications for immediate events |

## Must-know checklist

- [ ] System table names & columns for cost, audit, jobs, lineage, queries
- [ ] API/CLI/SDK run status fields
- [ ] Event log functions & event types
- [ ] Alert targets & job-branching use
- [ ] Jobs UI views

Labs: [`labs.md`](labs.md) · Practice: [`../practice-questions/domain-4-questions.md`](../practice-questions/domain-4-questions.md)
