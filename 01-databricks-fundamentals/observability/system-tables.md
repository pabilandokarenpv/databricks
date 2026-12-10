# System Tables — Billing, Compute, Access/Audit, Lineage, Lakeflow (Jobs & Pipelines), Query History, Storage

> **Appears in:** [Professional](../../certifications/data-engineer-professional/README.md) Sections **4.1** (system tables: billing, compute, access, lakeflow for cost, audit, workload monitoring), 8.1 (diagnostics) · [Associate](../../certifications/data-engineer-associate/README.md) Section 6.1 (run-time trends — awareness)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **System tables** | Read-only tables in the `system` catalog with Databricks' own operational data: billing, audit, lineage, job runs, queries. | Cost analysis, monitoring and auditing with plain SQL. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Audit log** | Records of who did what and when (`system.access.audit`). | Security investigations and compliance. |
| **Lineage** | An automatic record of which tables, columns, jobs and notebooks data flowed through. | Impact analysis, debugging bad data, compliance audits. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Predictive optimization** | Databricks automatically running OPTIMIZE, VACUUM and statistics collection on Unity Catalog managed tables. | No maintenance jobs to schedule; tables stay fast and cheap. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Privilege / GRANT** | A permission (e.g. `SELECT`, `MODIFY`, `USE CATALOG`) given to a user, group or service principal with `GRANT`. | Controls who can see or change which data. |
| **DBU** | Databricks Unit — Databricks' billing unit of processing per hour; each compute type has its own DBU price. | Estimating and comparing cost: total cost = DBUs used × DBU price (+ the cloud VM cost on classic compute). |
| **Databricks Runtime (DBR)** | The pre-built software image a cluster boots with: Spark, Delta Lake, Python, libraries, all versioned together. | Guarantees the same versions every run. Pick an LTS (long-term support) version for production. |
| **Auto-termination** | A setting that shuts a cluster down after N idle minutes. | Stops you paying for a cluster nobody is using. |
<!-- terms:end -->

## Definition

**System tables** are Databricks-hosted, read-only Delta tables in the **`system` catalog** that
record your account's operational data — billable usage, prices, clusters and warehouses, audit
events, lineage, job and pipeline runs, query history, predictive optimization operations — queryable
with SQL like any other table (governed by Unity Catalog).

## Plain-English Analogy

The building's **utility meters, security-camera logs, and maintenance records**, delivered as
spreadsheets you can query — instead of asking the landlord for screenshots.

## How It Works

```mermaid
flowchart LR
    Platform["Databricks platform<br/>(all workspaces in the region/account)"] --> SYS[("system catalog")]
    SYS --> B["billing: usage, list_prices"]
    SYS --> C["compute: clusters, node_types, warehouses, warehouse_events"]
    SYS --> A["access: audit, table_lineage, column_lineage"]
    SYS --> L["lakeflow: jobs, job_tasks, job_run_timeline, job_task_run_timeline, pipelines"]
    SYS --> Q["query: history"]
    SYS --> S["storage: predictive_optimization_operations_history"]
    B & C & A & L & Q --> DASH["Cost & ops dashboards, alerts,<br/>chargeback, audits"]
```

Admins enable system schemas and grant access (e.g. `GRANT USE SCHEMA, SELECT ON SCHEMA
system.billing TO finops`). Data typically lands with a delay (minutes to hours) and is retained
for a fixed period (often ~1 year for many tables).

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

### Figure 2 — Predictive optimization in a table's History tab

![Catalog Explorer History tab with run-type dropdown showing automatic runs and a skipped VACUUM](https://docs.databricks.com/aws/en/assets/images/po-skip-reasons-run-type-dropdown-690fd44f570ac1a502d866351e6d611f.png)

*Source: [Databricks docs — optimizations/predictive-optimization](https://docs.databricks.com/aws/en/optimizations/predictive-optimization)*

**How to read it, step by step**

1. In **Catalog Explorer → table → History**, the run-type dropdown filters **All runs / Automatic runs / Manual runs**.
2. *Automatic runs* are operations predictive optimization performed for you (OPTIMIZE, VACUUM, ANALYZE).
3. A row marked **Not applied** in the *Operation* column means predictive optimization evaluated the table but skipped the operation.

**What it means for you:** Predictive optimization removes the chore of scheduling OPTIMIZE/VACUUM jobs on Unity Catalog **managed** tables; the History tab is how you audit what it did.

**Exam angle:** Professional §5: predictive optimization = **managed tables only**, runs on serverless, enabled at account/catalog/schema level; check `system.storage.predictive_optimization_operations_history`.
<!-- visuals:end -->

## Key Concepts — the tables you must know

| Table | What it holds | Typical question it answers |
|---|---|---|
| `system.billing.usage` | One row per billable usage record: `usage_date`, `sku_name`, `usage_quantity` (DBUs), `usage_metadata` (job_id, cluster_id, warehouse_id, pipeline_id…), `custom_tags`, `identity_metadata` (run_as) | Which jobs/teams cost most? |
| `system.billing.list_prices` | List price per SKU over time | Convert DBUs → $ |
| `system.compute.clusters` | Cluster configs over time (owner, size, DBR, policy, tags) | Which clusters lack auto-termination? |
| `system.compute.node_types` | Instance types | — |
| `system.compute.warehouses` / `warehouse_events` | SQL warehouse configs; scale/start/stop events | Is the warehouse thrashing? |
| `system.access.audit` | Audit log: who did what (`action_name`, `service_name`, `user_identity`, `request_params`, `response`) | Who granted access / read this table / deleted a job? |
| `system.access.table_lineage` / `column_lineage` | Read/write lineage events | What depends on this table? |
| `system.lakeflow.jobs` / `job_tasks` | Job & task definitions (SCD-style history) | Which jobs exist, owners |
| `system.lakeflow.job_run_timeline` / `job_task_run_timeline` | Run start/end, `result_state`, trigger type | Failure rates, duration trends, SLA misses |
| `system.lakeflow.pipelines` (and pipeline update timelines where available) | Pipeline metadata/updates | Pipeline inventory/health |
| `system.query.history` | SQL warehouse/serverless query records: duration, rows, bytes, user, statement | Slowest/most expensive queries |
| `system.storage.predictive_optimization_operations_history` | OPTIMIZE/VACUUM/ANALYZE done automatically | Is PO running, what did it cost? |
| `system.information_schema.*` | Metadata across catalogs | Inventory, tags, privileges |

## Code You Should Recognize

```sql
-- Cost per job in the last 30 days (DBUs × list price)
SELECT u.usage_metadata.job_id,
       SUM(u.usage_quantity * p.pricing.default) AS est_cost_usd
FROM system.billing.usage u
JOIN system.billing.list_prices p
  ON u.sku_name = p.sku_name
 AND u.usage_start_time >= p.price_start_time
 AND (p.price_end_time IS NULL OR u.usage_start_time < p.price_end_time)
WHERE u.usage_date >= current_date() - INTERVAL 30 DAYS
  AND u.usage_metadata.job_id IS NOT NULL
GROUP BY 1 ORDER BY est_cost_usd DESC;

-- Chargeback by tag
SELECT custom_tags['cost_center'] AS cost_center, SUM(usage_quantity) AS dbus
FROM system.billing.usage WHERE usage_date >= '2026-11-01' GROUP BY ALL;

-- Job failure rate and p90 duration per job (last 14 days)
SELECT job_id,
       count_if(result_state = 'FAILED') / count(*) AS failure_rate,
       percentile(timestampdiff(SECOND, period_start_time, period_end_time), 0.9) AS p90_seconds
FROM system.lakeflow.job_run_timeline
WHERE period_start_time >= current_date() - INTERVAL 14 DAYS
GROUP BY job_id ORDER BY failure_rate DESC;

-- Who changed permissions on a table?
SELECT event_time, user_identity.email, action_name, request_params
FROM system.access.audit
WHERE service_name = 'unityCatalog' AND action_name IN ('updatePermissions')
  AND request_params.securable_full_name = 'prod.sales.orders'
ORDER BY event_time DESC;

-- Slowest queries yesterday
SELECT statement_id, executed_by, total_duration_ms, read_bytes, statement_text
FROM system.query.history
WHERE start_time >= current_date() - INTERVAL 1 DAY
ORDER BY total_duration_ms DESC LIMIT 20;
```

## Use Cases

- FinOps dashboard: daily DBUs by SKU, team (tags), and job; alert on spikes.
- Security audit: list every `getTable`/`commandSubmit` on PII tables.
- Reliability: SLA report from job run timelines; alert when failure rate > 5%.
- Optimization: verify predictive optimization activity.

## When NOT to

- Real-time alerting within seconds → use job notifications/webhooks (system tables lag).
- Per-row data-quality checks → expectations/quality monitoring.

## Why It's Important

- **Exam:** Professional 4.1 names billing, compute, access, lakeflow explicitly; 8.1 includes system
  tables as a diagnostics source.

## Pricing

Querying system tables uses your compute; data itself is provided by Databricks.

## Hands-on Lab

Query `system.billing.usage` and `system.lakeflow.job_run_timeline` (if enabled in your edition),
build a small AI/BI dashboard, and add an alert on daily DBUs. See
[Professional Domain 4 labs](../../certifications/data-engineer-professional/domain-4-monitoring-and-alerting/labs.md).

## Exam Tips

- Cost → `system.billing.usage` (+ `list_prices` for $); attribution via `usage_metadata` & `custom_tags`.
- Audit "who did what" → `system.access.audit`.
- Job/task run history & durations → `system.lakeflow.job_run_timeline` / `job_task_run_timeline`.
- Lineage → `system.access.table_lineage` / `column_lineage`.
- Slow SQL → `system.query.history` (then query profile).

## Related Terms

[Monitoring & alerts](monitoring-alerts-and-event-logs.md) · [Lineage & tags](../unity-catalog/lineage-tags-and-discovery.md) ·
[Compute & cost](../platform/compute-options.md)
