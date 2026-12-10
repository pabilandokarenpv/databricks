# Professional — Section 4: Monitoring and Alerting — Practice Questions (6)

Covers [Section 4 (10%)](../domain-4-monitoring-and-alerting/README.md). Each question is followed immediately by the correct answer, why it's right, and why every other option is wrong. Work them right after studying the section; a miss means re-read the linked doc.

---

## Question 1

*(Section 4: Monitoring and Alerting (10%))*

FinOps asks for monthly estimated USD cost per job across all workspaces, attributed via the `cost_center` tag. Which source and approach is correct?

A) Use the pipeline event log
B) Read cluster driver logs
C) Call the Jobs API for each job and sum durations
D) Join `system.billing.usage` (usage_quantity, usage_metadata.job_id, custom_tags) with `system.billing.list_prices` and aggregate by month, job, and tag

**Correct Answer: D**

**Why correct:** Billing system tables provide DBU usage with attribution metadata; list prices convert to estimated cost.

**Why the others are wrong:**
- **A** — Event logs are pipeline-specific.
- **B** — Driver logs don't contain billing.
- **C** — API durations don't equal billed usage across compute types.

Reference: [system-tables.md](../../../01-databricks-fundamentals/observability/system-tables.md) · [Section 4 guide](../domain-4-monitoring-and-alerting/README.md)

---

## Question 2

*(Section 4: Monitoring and Alerting (10%))*

Security needs a report of every permission change on tables tagged as PII during the last quarter, including who made each change. Where should this come from?

A) `system.billing.usage`
B) The Spark UI
C) Pipeline event logs
D) `system.access.audit` filtered to Unity Catalog permission-change actions, joined with tag metadata

**Correct Answer: D**

**Why correct:** Audit system tables record actions such as permission updates with user identity and request parameters.

**Why the others are wrong:**
- **A** — Billing data doesn't include permission changes.
- **B** — Spark UI shows query execution.
- **C** — Event logs cover pipeline execution.

Reference: [system-tables.md](../../../01-databricks-fundamentals/observability/system-tables.md) · [Section 4 guide](../domain-4-monitoring-and-alerting/README.md)

---

## Question 3

*(Section 4: Monitoring and Alerting (10%))*

A GitHub Actions workflow must block a production deploy if the most recent run of the `integration_tests` job failed. Which mechanism is most appropriate?

A) Query `system.billing.usage`
B) Read the dashboard's last refresh time
C) Use the Jobs API/CLI/SDK (e.g., `databricks jobs list-runs --job-id ... --limit 1`) to read the latest run's `result_state` and fail the workflow if it isn't SUCCESS
D) Open the Jobs UI and check manually

**Correct Answer: C**

**Why correct:** Programmatic status checks via the API/CLI/SDK integrate with CI gating.

**Why the others are wrong:**
- **A** — Billing data isn't run status.
- **B** — Dashboard refresh times are unrelated.
- **D** — Manual checks can't gate automated pipelines.

Reference: [cli-sdk-rest-api.md](../../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md) · [Section 4 guide](../domain-4-monitoring-and-alerting/README.md)

---

## Question 4

*(Section 4: Monitoring and Alerting (10%))*

A data quality team wants a daily chart of how many records were dropped by each expectation in a pipeline's silver tables. What is the most direct source?

A) `system.compute.clusters`
B) The pipeline event log's `flow_progress` events containing data quality expectation metrics
C) The Git folder history
D) The cluster's Ganglia/metrics page

**Correct Answer: B**

**Why correct:** Expectation metrics per flow are recorded in the pipeline event log.

**Why the others are wrong:**
- **A** — Cluster configs aren't quality metrics.
- **C** — Git history tracks code.
- **D** — Cluster metrics are about resource usage.

Reference: [monitoring-alerts-and-event-logs.md](../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Section 4 guide](../domain-4-monitoring-and-alerting/README.md)

---

## Question 5

*(Section 4: Monitoring and Alerting (10%))*

Operations wants the nightly job to continue to the publishing branch only if a 'revenue anomaly' check passes; otherwise it should notify finance and stop publishing. Which Databricks feature combination supports this?

A) Cluster event notifications
B) A dashboard subscription
C) OpenSharing
D) A Lakehouse/SQL alert task evaluating the anomaly query, followed by an If/else task branching on the alert outcome

**Correct Answer: D**

**Why correct:** Alerts can run as job tasks and drive job branching, combining monitoring with orchestration.

**Why the others are wrong:**
- **A** — Cluster events aren't data checks.
- **B** — Subscriptions deliver snapshots; they don't branch jobs.
- **C** — Sharing is unrelated.

Reference: [monitoring-alerts-and-event-logs.md](../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Section 4 guide](../domain-4-monitoring-and-alerting/README.md)

---

## Question 6

*(Section 4: Monitoring and Alerting (10%))*

A 15-task job is getting slower over weeks, but no task fails. The team wants to find which task's duration is growing. Which tools are best suited?

A) The Spark UI of today's run only
B) `DESCRIBE HISTORY` of output tables
C) The Jobs UI matrix/duration views and `system.lakeflow.job_task_run_timeline` to trend per-task durations
D) Audit logs

**Correct Answer: C**

**Why correct:** Per-task duration history across runs reveals the regressing task; system tables enable trend analysis.

**Why the others are wrong:**
- **A** — A single run lacks historical context.
- **B** — Table history shows writes, not task durations.
- **D** — Audit logs capture actions, not durations.

Reference: [monitoring-alerts-and-event-logs.md](../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Section 4 guide](../domain-4-monitoring-and-alerting/README.md)

---

<!-- visuals:start -->
---

## Visual review — official images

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
<!-- visuals:end -->

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Driver** | The "manager" machine in a cluster: runs your program and splits the work into tasks. | Coordinates the workers. If you pull too much data back to it (e.g. `collect()`), it runs out of memory. |
| **System tables** | Read-only tables in the `system` catalog with Databricks' own operational data: billing, audit, lineage, job runs, queries. | Cost analysis, monitoring and auditing with plain SQL. |
| **DBU** | Databricks Unit — Databricks' billing unit of processing per hour; each compute type has its own DBU price. | Estimating and comparing cost: total cost = DBUs used × DBU price (+ the cloud VM cost on classic compute). |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **PII** | Personally identifiable information (names, emails, IDs). | Must be protected and deletable on request (GDPR/CCPA). |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
<!-- terms:end -->
