# Hands-on Labs — Databricks Free Edition

Every section folder in both certs has a `labs.md`. They're designed to run on **Databricks Free
Edition** — a free, serverless Databricks workspace (no cloud account, no credit card) — so you can
practice without a bill. A few labs need features that Free Edition doesn't include (external
locations, Lakeflow Connect managed connectors, OpenSharing to external recipients, some system
tables); those are marked *(workspace trial)* and include a read-through walkthrough instead.

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Lakeflow Connect** | Managed connectors that ingest from SaaS apps (Salesforce, Workday…) and databases (SQL Server, Postgres…). | No-code/low-code ingestion with incremental loads handled for you. |
| **OpenSharing (Delta Sharing)** | An open protocol for sharing live tables with other organizations without copying them. | Partners read current data directly; you can revoke access any time. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
| **CLI / SDK / REST API** | Ways to control Databricks from code: command line tool, language libraries, HTTP endpoints. | Automation and integration with other systems. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **SQL warehouse** | Compute built specifically for SQL queries and BI dashboards. | Serving analysts and BI tools fast and cheaply, with automatic scaling for many users. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Managed table** | A table whose files Unity Catalog stores and manages; dropping it deletes the data. | Simplest option; gets predictive optimization and other automatic features. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
<!-- terms:end -->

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

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Creating classic compute — the simple compute form

![Simple compute form](https://docs.databricks.com/aws/en/assets/images/simple-form-ca9c44423abe9f43bc9df4c75d9cb7c9.png)

*Source: [Databricks docs — compute/configure](https://docs.databricks.com/aws/en/compute/configure)*

**How to read it, step by step**

1. **Name and policy** at the top: a *compute policy* is an admin template that limits what you can pick (instance types, max workers) — a cost-control tool.
2. **Machine learning toggle / Databricks Runtime version:** the runtime is the bundle of Spark + Delta + libraries the machine boots with. Choose an **LTS** (long-term support) version for production.
3. **Photon acceleration:** the vectorized C++ engine — faster SQL/DataFrame work, higher DBU rate.
4. **Worker type & min/max workers (autoscaling):** how big each machine is and how many the cluster may grow/shrink between.
5. **Single node** option: driver only, no workers — fine for small data and learning.
6. **Terminate after N minutes of inactivity (auto-termination):** stops paying for idle machines.
7. **Access mode** (in Advanced): *Standard* (shared, multiple users, Unity Catalog fine-grained security) vs *Dedicated* (single user/group).

**What it means for you:** Every field here is a cost or capability lever. Most exam "why did my cluster cost so much / fail to start / not see Unity Catalog tables" answers live on this form: auto-termination, autoscaling limits, policy, access mode, runtime version.

**Exam angle:** Associate §1.2, §6.5 / Professional §5: auto-termination for idle cost; job compute (not all-purpose) for scheduled jobs; access mode must be Standard or Dedicated for Unity Catalog; pools reduce start time.

### Figure 2 — A Databricks notebook in action (animated)

![Demo of Databricks notebook](https://assets.docs.databricks.com/_static/images/notebooks/notebook-demo.gif)

*Source: [Databricks docs — notebooks](https://docs.databricks.com/aws/en/notebooks/)*

**How to read it, step by step**

1. **Cells** hold code (Python, SQL, Scala, R) or Markdown; each cell runs on the attached compute and shows its result below.
2. **Language magic commands** (`%sql`, `%python`, `%md`, `%run`) let you mix languages in one notebook.
3. **Results** render as tables with built-in charts and download options.
4. The **compute selector** at the top shows what the notebook is attached to (serverless or a cluster).

**What it means for you:** A notebook is your interactive workbench: explore data, build transformations, and later schedule the same notebook as a job task.

**Exam angle:** Associate §1/§3: `%run` includes another notebook; `dbutils.widgets` parameterize notebooks for jobs; notebooks are versioned with Git folders.
<!-- visuals:end -->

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
