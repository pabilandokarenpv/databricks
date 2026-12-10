# Section 4: Monitoring and Alerting (10%)

~6 questions. It asks: **"Can you observe cost, reliability, audit, data quality, and performance of
your workloads — using system tables, APIs/CLI/SDK, pipeline event logs, Lakehouse alerts, and the
Jobs UI/API — and alert the right people automatically?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Audit log** | Records of who did what and when (`system.access.audit`). | Security investigations and compliance. |
| **System tables** | Read-only tables in the `system` catalog with Databricks' own operational data: billing, audit, lineage, job runs, queries. | Cost analysis, monitoring and auditing with plain SQL. |
| **CLI / SDK / REST API** | Ways to control Databricks from code: command line tool, language libraries, HTTP endpoints. | Automation and integration with other systems. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Lakehouse** | Data-lake storage + warehouse reliability (via Delta Lake) + one governance layer (Unity Catalog). | One copy of data serving BI, data engineering and AI together. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Expectation** | A data-quality rule on a pipeline dataset (e.g. `id IS NOT NULL`) with an action: warn, drop row, or fail. | Catching bad data automatically and measuring quality every run. |
| **DBU** | Databricks Unit — Databricks' billing unit of processing per hour; each compute type has its own DBU price. | Estimating and comparing cost: total cost = DBUs used × DBU price (+ the cloud VM cost on classic compute). |
| **Auto-termination** | A setting that shuts a cluster down after N idle minutes. | Stops you paying for a cluster nobody is using. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
| **Lineage** | An automatic record of which tables, columns, jobs and notebooks data flowed through. | Impact analysis, debugging bad data, compliance audits. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
<!-- terms:end -->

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

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — System tables — how they join together

![Entity relationship diagram of the Databricks system tables](https://docs.databricks.com/aws/en/assets/images/system-tables-erd-690b80220d077015a023f90d59ff7560.svg)

*Source: [Databricks docs — admin/system-tables](https://docs.databricks.com/aws/en/admin/system-tables/)*

**How to read it, step by step**

1. Each box is a system table in the `system` catalog, grouped by schema: `billing`, `access`, `compute`, `lakeflow`, `query`, `storage`…
2. Lines show the **keys** you join on — e.g. `billing.usage.usage_metadata.job_id` → `lakeflow.jobs.job_id`, `cluster_id` → `compute.clusters`, `warehouse_id` → `compute.warehouses`.
3. Primary/foreign keys tell you the grain of each table (one row per usage record, per job run, per query…).

**What it means for you:** System tables are Databricks' own operational data as Delta tables. The ERD is your map for answering *"which job cost the most last month?"* (billing.usage ⨝ list_prices ⨝ lakeflow.jobs).

**Exam angle:** Associate §6 / Professional §4–5: cost → `system.billing.usage` + `list_prices`; audit → `system.access.audit`; lineage → `system.access.*_lineage`; job runs → `system.lakeflow.*`.

### Figure 2 — Spark UI — Structured Streaming query statistics

![Structured Streaming query statistics](https://spark.apache.org/docs/latest/img/webui-structured-streaming-detail.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. Charts: **input rate** (rows/s arriving), **process rate** (rows/s processed), **batch duration**, input rows per batch.
2. If input rate stays above process rate, the query **falls behind** (growing backlog).
3. **Batch duration** close to or above the trigger interval means each micro-batch takes longer than the time between batches — the stream will lag.
4. **State rows / memory** charts (for stateful queries) show whether state is bounded by a watermark or growing forever.

**What it means for you:** The health check for a stream: process rate must keep up with input rate, and state must stay bounded.

**Exam angle:** Professional §4: monitor streaming lag (also via `StreamingQueryListener` / pipeline event log).

### Figure 3 — Runs tab — job and pipeline runs together

![Unified runs list](https://docs.databricks.com/aws/en/assets/images/runs-list-unified-4936fbdcf5e61b3d11a0055a02d765e6.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. The **Runs** tab combines job runs and pipeline updates.
2. Filters at the top (status, time, job), a graph of runs over time, and the run list below.
3. Each run row links to the run's graph, output and logs.
4. The graph above the list summarises status over the chosen time range.

**What it means for you:** One place to spot failure spikes across everything that is scheduled — both Lakeflow Jobs runs and pipeline updates — instead of checking jobs one by one.

**Exam angle:** Associate §6: monitor runs and identify failures.
<!-- visuals:end -->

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
