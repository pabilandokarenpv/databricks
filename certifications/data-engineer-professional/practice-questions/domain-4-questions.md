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
