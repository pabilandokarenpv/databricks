# Topics Covered in This Exam — Databricks Certified Data Engineer Associate

A checklist of every section, the knowledge-base docs that teach it, and the key terms you must be able to explain. Tick each box only when you can answer the section's practice questions at 80%+. Built from the official exam guide outline and CertSafari's topic/term lists.

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Control plane** | The part of Databricks that runs in Databricks' own cloud account: web UI, job scheduler, notebooks storage, Unity Catalog service. | Manages and coordinates everything; your actual data is not processed here. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Compute plane** | Where the machines that process your data run — in your AWS account (classic) or Databricks' (serverless). | Separates processing (and data) from the management layer for security. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **All-purpose compute** | A cluster you create and keep running for interactive work; many people can attach notebooks to it. | Exploring and developing. Too expensive for scheduled production jobs. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Job compute** | A cluster created for one job run and destroyed when it ends. | Running scheduled production work at a lower price than all-purpose compute. |
| **SQL warehouse** | Compute built specifically for SQL queries and BI dashboards. | Serving analysts and BI tools fast and cheaply, with automatic scaling for many users. |
| **Pool** | A set of idle, pre-started machines kept ready. | Clusters that draw from a pool start much faster. |
| **Photon** | Databricks' fast query engine written in C++ that runs SQL and DataFrame work. | Makes queries several times faster; usually lowers total cost even though its DBU rate is higher. |
| **Access mode** | Cluster setting for who can use it and how it's secured: *Standard* (shared, multi-user) or *Dedicated* (one user/group). | Required for Unity Catalog security; decides which features and languages are allowed. |
| **Databricks SQL** | Databricks' data-warehouse experience: SQL editor, warehouses, dashboards, alerts. | Analytics and BI directly on lakehouse tables. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Genie** | Ask-in-plain-English interface that writes SQL against curated tables. | Self-service answers for non-SQL users. |
| **Query profile** | A visual breakdown of how a SQL query ran: operators, time, rows, spill. | Finding why a SQL query is slow. |
<!-- terms:end -->

## Section 1: Databricks Intelligence Platform (6%)

Guide: [`domain-1-databricks-intelligence-platform/README.md`](domain-1-databricks-intelligence-platform/README.md) · Labs: [`domain-1-databricks-intelligence-platform/labs.md`](domain-1-databricks-intelligence-platform/labs.md) · Practice: [`practice-questions/domain-1-questions.md`](practice-questions/domain-1-questions.md)

**Docs to read:**

- [ ] [The Databricks Data Intelligence Platform — What's in the Box](../../01-databricks-fundamentals/platform/lakehouse-and-data-intelligence-platform.md)
- [ ] [Databricks Architecture — Account, Workspaces, Control Plane, Compute Plane, Storage](../../01-databricks-fundamentals/platform/architecture-control-and-compute-plane.md)
- [ ] [Compute Options — Serverless, All-Purpose, Jobs Compute, SQL Warehouses, Pools, Photon, Access Modes, Cost](../../01-databricks-fundamentals/platform/compute-options.md)
- [ ] [Databricks SQL — Warehouses, Queries, AI/BI Dashboards, Genie, Alerts, Query Profile](../../01-databricks-fundamentals/platform/databricks-sql.md)

**Key terms:** `Data Intelligence Platform` · `control plane` · `compute plane` · `serverless` · `classic compute` · `metastore` · `workspace` · `Delta Lake` · `Unity Catalog` · `Photon` · `all-purpose compute` · `jobs compute` · `SQL warehouse` · `instance pools` · `DBU` · `access modes`

## Section 2: Data Ingestion and Loading (21%)

Guide: [`domain-2-data-ingestion-and-loading/README.md`](domain-2-data-ingestion-and-loading/README.md) · Labs: [`domain-2-data-ingestion-and-loading/labs.md`](domain-2-data-ingestion-and-loading/labs.md) · Practice: [`practice-questions/domain-2-questions.md`](practice-questions/domain-2-questions.md)

**Docs to read:**

- [ ] [Batch, Incremental, Streaming & Change Data Capture (CDC) — Concepts Before Tools](../../00-foundations/08-batch-streaming-and-cdc.md)
- [ ] [Auto Loader (`cloudFiles`) — Incremental File Ingestion, Detection Modes, Schema Inference & Evolution, Rescued Data](../../01-databricks-fundamentals/ingestion/auto-loader.md)
- [ ] [COPY INTO, `read_files`, CTAS from Files, and Upload UI — Batch & Idempotent File Loading](../../01-databricks-fundamentals/ingestion/copy-into-and-file-ingestion.md)
- [ ] [Lakeflow Connect — Managed & Standard Connectors, Database CDC (SQL Server, MySQL, PostgreSQL), SaaS, JDBC/REST, Message Buses](../../01-databricks-fundamentals/ingestion/lakeflow-connect.md)
- [ ] [Workspace, Notebooks, dbutils, Widgets, Secrets & Unity Catalog Volumes](../../01-databricks-fundamentals/platform/workspace-notebooks-and-volumes.md)
- [ ] [Semi-Structured Data (STRUCT/ARRAY/MAP, JSON, VARIANT) & AI Functions (`ai_query`, `ai_classify`, `ai_extract`, `ai_mask`, …)](../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md)

**Key terms:** `batch` · `incremental` · `streaming` · `Auto Loader` · `cloudFiles` · `directory listing` · `file notification` · `schemaLocation` · `schema evolution modes` · `_rescued_data` · `availableNow` · `COPY INTO` · `read_files` · `Lakeflow Connect managed connectors` · `standard connectors` · `partner connectors` · `JDBC/ODBC` · `REST` · `volumes` · `JSON` · `nested data` · `explode`

## Section 3: Data Transformation and Modeling (22%)

Guide: [`domain-3-data-transformation-and-modeling/README.md`](domain-3-data-transformation-and-modeling/README.md) · Labs: [`domain-3-data-transformation-and-modeling/labs.md`](domain-3-data-transformation-and-modeling/labs.md) · Practice: [`practice-questions/domain-3-questions.md`](practice-questions/domain-3-questions.md)

**Docs to read:**

- [ ] [SQL for Data Engineering — Joins, Aggregations, Window Functions, CTEs, MERGE, Nulls](../../00-foundations/05-sql-for-data-engineering.md)
- [ ] [DataFrame API & Spark SQL — Reading, Cleaning, Joining, Reshaping, Deduplicating, Aggregating, Window Functions, Nested Data](../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md)
- [ ] [Delta Lake Core — Transaction Log, ACID, Time Travel, Schema Enforcement & Evolution, DML, MERGE, Clones](../../01-databricks-fundamentals/delta-lake/delta-lake-core.md)
- [ ] [Distributed Computing & Apache Spark Fundamentals — Partitions, Shuffles, Lazy Evaluation, Jobs/Stages/Tasks](../../00-foundations/07-distributed-computing-and-spark.md)
- [ ] [Lakeflow Spark Declarative Pipelines — Streaming Tables, Materialized Views, Views, Flows, Sinks, Modes, Event Log](../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md)
- [ ] [Medallion Architecture & Dimensional Modeling on Databricks — Bronze/Silver/Gold, Gold Objects, Materialized Views, UC Metric Views, Layout by Grain](../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md)
- [ ] [Data Quality — Pipeline Expectations, Quarantine Pattern, Constraints, Validation Rules, Quality Monitoring](../../01-databricks-fundamentals/pipelines/data-quality-expectations.md)

**Key terms:** `inner/left/broadcast/multi-key/cross joins` · `union vs union all` · `unionByName` · `withColumn` · `split` · `explode` · `dropDuplicates` · `row_number` · `approx_count_distinct` · `summary/describe` · `spark.sql.shuffle.partitions` · `spark.default.parallelism` · `executor/driver memory` · `autoBroadcastJoinThreshold` · `materialized view` · `view` · `streaming table` · `expectations` · `CHECK constraints`

## Section 4: Working with Lakeflow Jobs (16%)

Guide: [`domain-4-working-with-lakeflow-jobs/README.md`](domain-4-working-with-lakeflow-jobs/README.md) · Labs: [`domain-4-working-with-lakeflow-jobs/labs.md`](domain-4-working-with-lakeflow-jobs/labs.md) · Practice: [`practice-questions/domain-4-questions.md`](practice-questions/domain-4-questions.md)

**Docs to read:**

- [ ] [Lakeflow Jobs — Tasks, Task Types, DAG Dependencies, Triggers, Control Flow (If/Else, For Each), Parameters, Retries, Repair Runs, Notifications, Monitoring](../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md)

**Key terms:** `task types` · `DAG` · `run-if` · `retries` · `If/else` · `For each` · `task values` · `scheduled trigger` · `file arrival trigger` · `table update trigger` · `continuous` · `time-based vs data-driven`

## Section 5: Implementing CI/CD (10%)

Guide: [`domain-5-implementing-ci-cd/README.md`](domain-5-implementing-ci-cd/README.md) · Labs: [`domain-5-implementing-ci-cd/labs.md`](domain-5-implementing-ci-cd/labs.md) · Practice: [`practice-questions/domain-5-questions.md`](practice-questions/domain-5-questions.md)

**Docs to read:**

- [ ] [DevOps & CI/CD for Data — Git, Branching, Environments, Infrastructure as Code, Testing](../../00-foundations/10-devops-and-cicd-for-data.md)
- [ ] [Databricks Git Folders — Clone, Branch, Commit, Push, Pull, Merge, Pull Requests, Production Deployment](../../01-databricks-fundamentals/devops/git-folders.md)
- [ ] [Declarative Automation Bundles — `databricks.yml`, Resources, Targets, Variables & Overrides, Artifacts, Deploy/Run/Destroy](../../01-databricks-fundamentals/devops/declarative-automation-bundles.md)
- [ ] [Databricks CLI, Python SDK & REST API — Automating and Monitoring Jobs, Pipelines, and Workspace Assets](../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md)

**Key terms:** `Git folders` · `branch` · `commit` · `push` · `pull request` · `databricks.yml` · `targets` · `variables` · `overrides` · `mode development/production` · `run_as` · `bundle validate/deploy/run/destroy` · `service principal` · `OAuth M2M`

## Section 6: Troubleshooting, Monitoring, and Optimization (10%)

Guide: [`domain-6-troubleshooting-monitoring-optimization/README.md`](domain-6-troubleshooting-monitoring-optimization/README.md) · Labs: [`domain-6-troubleshooting-monitoring-optimization/labs.md`](domain-6-troubleshooting-monitoring-optimization/labs.md) · Practice: [`practice-questions/domain-6-questions.md`](practice-questions/domain-6-questions.md)

**Docs to read:**

- [ ] [Monitoring & Alerting — Jobs UI, Run History, Pipeline Event Logs, Lakehouse/SQL Alerts, Notifications, Data Quality Monitoring](../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md)
- [ ] [Performance Tuning, Spark UI & Query Profile — Skew, Shuffle, Spill, Joins, Caching, OOM, Diagnostics](../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md)
- [ ] [Table Layout & Optimization — Partitioning, Z-Order, Liquid Clustering, CLUSTER BY AUTO, OPTIMIZE, VACUUM, Deletion Vectors, Predictive Optimization, Disk Cache](../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md)

**Key terms:** `run history baseline` · `matrix view` · `graph view` · `upstream failed` · `Spark UI` · `skew` · `shuffle` · `spill` · `liquid clustering` · `predictive optimization` · `cluster startup failures` · `library conflicts` · `OOM`

## Section 7: Governance and Security (15%)

Guide: [`domain-7-governance-and-security/README.md`](domain-7-governance-and-security/README.md) · Labs: [`domain-7-governance-and-security/labs.md`](domain-7-governance-and-security/labs.md) · Practice: [`practice-questions/domain-7-questions.md`](practice-questions/domain-7-questions.md)

**Docs to read:**

- [ ] [Unity Catalog Object Model — Metastore, Catalogs, Schemas, Managed vs External Tables, Views, Volumes, Functions, Storage Credentials, External Locations](../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md)
- [ ] [Unity Catalog Privileges & Access Control — GRANT, REVOKE, DENY, Inheritance, Ownership, Principals](../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md)
- [ ] [Row Filters, Column Masks, Dynamic Views & ABAC Policies with Governed Tags](../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md)
- [ ] [Data Quality, Governance & Security Fundamentals — Trust, Access, PII, Privacy Law](../../00-foundations/09-data-quality-governance-security.md)

**Key terms:** `managed table` · `external table` · `UNDROP` · `SET MANAGED` · `storage credential` · `external location` · `GRANT/REVOKE/DENY` · `USE CATALOG` · `USE SCHEMA` · `SELECT` · `MODIFY` · `service principals` · `row filter` · `column mask` · `dynamic views` · `ABAC` · `governed tags`

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — The whole platform on one page — Data Intelligence Platform reference architecture (AWS)

![Databricks Data Intelligence Platform reference architecture on AWS: sources, ingest, transform, query/process, serve, analyse, integrate](../../diagrams/assets/databricks-reference-architecture-aws.png)

*Source: [Databricks docs — Reference architecture (AWS)](https://docs.databricks.com/aws/en/lakehouse-architecture/reference). Local copy in this repo: [`diagrams/assets/databricks-reference-architecture-aws.png`](../../diagrams/assets/databricks-reference-architecture-aws.png); official image: [link](https://docs.databricks.com/aws/en/assets/images/ref-arch-overview-aws-ac9ab19c5534d2f74eea7e38734be4cb.png).*

**How to read it, step by step**

1. **Read the grey header strip left → right.** It is the life of data: **Sources → Ingest → Transform → Query/Process → Serve → Analyse**, plus an **Integrate** column on the far right for things outside Databricks (identity provider, enterprise catalog, AI services, external orchestrator). Every box sits under the stage it serves.
2. **Left edge — Sources.** Files/logs (semi-structured), sensors and IoT (unstructured), RDBMS/data warehouses (structured), business apps (SaaS such as Salesforce/Workday), and media. The three left-side labels tell you *how* data arrives: **ETL** (copied in), **Federation** (queried where it lives — AWS Glue, Amazon Redshift) and **Sharing** (Marketplace listings and data shares received from others).
3. **The big dark box is the Data Intelligence Platform** (green-outlined boxes = Databricks products; grey/outlined = third-party or AWS). Top band: **Orchestration, CI/CD, MLOps and DataOps** — Lakeflow Jobs, MLflow, Asset Bundles (now *Declarative Automation Bundles*), SDKs, Terraform provider. This is the "how work is scheduled and deployed" layer (Associate §4–5, Professional §8).
4. **Batch and Streaming ingest** sits inside the platform: **Lakeflow Connect** (managed connectors for SaaS apps and databases) and **Auto Loader** (incremental file ingestion from cloud storage). Just below, *outside* the platform, are AWS-native ingest tools (Amazon AppFlow, AWS DMS, AWS IoT Core, Amazon Kinesis) that land data in S3 or a stream for Databricks to pick up.
5. **Middle row — processing engines.** *Data Engineering and Processing* = **Pipelines** (Lakeflow Spark Declarative Pipelines) and **Spark / Photon**. *Data Warehousing* = **Databricks SQL**, **AI Functions** (call LLMs from SQL), and connectors/APIs. *Data Science/AI* (Mosaic AI) = feature engineering, traditional ML, Agent Bricks, vector search, model serving, AI Gateway.
6. **Data Intelligence** row: the AI **Assistant**, **Predictive Optimization** (Databricks automatically runs OPTIMIZE/VACUUM/ANALYZE on Unity Catalog managed tables) and **Predictive I/O** (smarter reads/writes in Photon). **Operational DB = Lakebase** (managed Postgres for apps). **Applications = Databricks Apps**.
7. **Governance band — Unity Catalog** stretches under everything: Federation, Access Control, Catalog and Lineage, Data and AI Assets, Business Semantics (metric views), Quality Monitoring. Because it is *under* every engine, one set of permissions and one lineage graph applies whether you use SQL, Python, pipelines or ML.
8. **Data Management** at the bottom: data is stored as **Delta Lake** (or **Iceberg**) tables organized as **bronze → silver → gold** (medallion), physically in **Amazon S3** (the *Storage* label). **Collaboration** = Delta Sharing (now **OpenSharing**), Marketplace, Clean Rooms.
9. **Right side — Serve/Analyse.** AI/BI **Dashboards** and **Genie** (ask questions in natural language) inside Databricks; outside it, operational DBs (Amazon RDS, DynamoDB), BI tools (Amazon QuickSight), business/AI apps, and **sharing partners** (a data consumer receiving an OpenSharing share — the little sharing icon on the arrow).

**What it means for you:** Databricks is not one tool — it is a stack where **every workload (ETL, streaming, SQL, BI, ML, apps) reads and writes the same open-format tables in your own S3**, governed by **one** catalog (Unity Catalog). That is the meaning of *lakehouse*: no copy of the data into a separate warehouse, no separate permission system per tool. When the exam asks which product fits a need, find the need's column in this picture and pick the Databricks box in it.

**Exam angle:** Associate §1.1 (core components, Delta Lake, Unity Catalog) and nearly every "which tool" question: Lakeflow Connect = SaaS/DB connectors; Auto Loader = files in cloud storage; Pipelines = declarative ETL; Jobs = orchestration; DABs = CI/CD; Unity Catalog = governance; OpenSharing = sharing across orgs; Federation = query external systems without copying.
<!-- visuals:end -->
