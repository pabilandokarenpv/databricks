# Hands-on Labs — Databricks Free Edition

Every section folder in both certs has a `labs.md`. They're designed to run on **Databricks Free
Edition** — a free, serverless Databricks workspace (no cloud account, no credit card) — so you can
practice without a bill. A few labs need features that Free Edition doesn't include (external
locations, Lakeflow Connect managed connectors, OpenSharing to external recipients, some system
tables); those are marked *(workspace trial)* and include a read-through walkthrough instead.

## Setup (once)

1. Sign up at <https://www.databricks.com/learn/free-edition> and open your workspace.
2. Create a lab catalog/schema (if `CREATE CATALOG` isn't permitted, use your default workspace
   catalog everywhere the labs say `lab`):
   ```sql
   CREATE CATALOG IF NOT EXISTS lab;
   CREATE SCHEMA IF NOT EXISTS lab.ingest;
   CREATE VOLUME IF NOT EXISTS lab.ingest.landing;
   ```
3. Sample data is available in the `samples` catalog (`samples.tpch.*`, `samples.nyctaxi.trips`).
4. For CI/CD labs install the Databricks CLI on your laptop
   (<https://docs.databricks.com/aws/en/dev-tools/cli/install>) and run `databricks auth login`.
5. For Git labs, a free GitHub account.

## What's available where

| Capability | Free Edition | Full workspace/trial |
|---|---|---|
| Serverless notebooks, jobs, SQL warehouse | ✅ | ✅ |
| Unity Catalog managed tables, volumes, grants syntax | ✅ | ✅ |
| Declarative pipelines (ETL pipeline editor) | ✅ | ✅ |
| Lakeflow Jobs (triggers, If/else, For each, repair) | ✅ (limits apply) | ✅ |
| Git folders, bundles, CLI | ✅ | ✅ |
| Classic clusters, Spark UI, init scripts, pools | ❌ (serverless only — use query profile) | ✅ |
| External locations / external tables | ❌ | ✅ |
| Lakeflow Connect managed connectors | Limited/none | ✅ |
| System tables | Limited | ✅ (admin enables) |
| OpenSharing, Clean Rooms, Federation | Limited | ✅ |
| AI functions / Foundation Model APIs | Limited quotas | ✅ |

## Lab index

| Cert | Section | Labs |
|---|---|---|
| Associate | 1 Platform | [labs](../certifications/data-engineer-associate/domain-1-databricks-intelligence-platform/labs.md) |
| Associate | 2 Ingestion | [labs](../certifications/data-engineer-associate/domain-2-data-ingestion-and-loading/labs.md) |
| Associate | 3 Transformation | [labs](../certifications/data-engineer-associate/domain-3-data-transformation-and-modeling/labs.md) |
| Associate | 4 Lakeflow Jobs | [labs](../certifications/data-engineer-associate/domain-4-working-with-lakeflow-jobs/labs.md) |
| Associate | 5 CI/CD | [labs](../certifications/data-engineer-associate/domain-5-implementing-ci-cd/labs.md) |
| Associate | 6 Troubleshooting | [labs](../certifications/data-engineer-associate/domain-6-troubleshooting-monitoring-optimization/labs.md) |
| Associate | 7 Governance | [labs](../certifications/data-engineer-associate/domain-7-governance-and-security/labs.md) |
| Professional | 1 Code | [labs](../certifications/data-engineer-professional/domain-1-code-development-python-sql/labs.md) |
| Professional | 2 Ingestion | [labs](../certifications/data-engineer-professional/domain-2-data-ingestion-and-acquisition/labs.md) |
| Professional | 3 Manipulation | [labs](../certifications/data-engineer-professional/domain-3-data-manipulation/labs.md) |
| Professional | 4 Monitoring | [labs](../certifications/data-engineer-professional/domain-4-monitoring-and-alerting/labs.md) |
| Professional | 5 Optimization | [labs](../certifications/data-engineer-professional/domain-5-cost-and-performance-optimization/labs.md) |
| Professional | 6 Security | [labs](../certifications/data-engineer-professional/domain-6-data-security-and-compliance/labs.md) |
| Professional | 7 Governance | [labs](../certifications/data-engineer-professional/domain-7-data-governance/labs.md) |
| Professional | 8 Debug & Deploy | [labs](../certifications/data-engineer-professional/domain-8-debugging-and-deploying/labs.md) |
| Professional | 9 Modeling | [labs](../certifications/data-engineer-professional/domain-9-data-modeling/labs.md) |

## Foundation-level mini labs referenced from `00-foundations/`

- **Formats**: upload a small CSV to `lab.ingest.landing`, read it with and without an explicit
  schema, save as a Delta table, `DESCRIBE DETAIL` it (numFiles, sizeInBytes).
- **Delta history**: create a table, insert three times, `DESCRIBE HISTORY`, query `VERSION AS OF 1`.
- **SQL**: using `samples.tpch` — a `LEFT ANTI JOIN` (customers without orders), `ROW_NUMBER` latest
  order per customer, a 7-day moving average, and a `MERGE` from a small updates table.
- **Volumes**: create a managed volume, upload a file, `LIST` it, read it with `read_files`.

## Cost hygiene (when using a paid trial)

- Prefer serverless; set auto-termination on any classic cluster; stop SQL warehouses when done.
- Delete lab catalogs/schemas after finishing (`DROP SCHEMA lab.ingest CASCADE`).
