# Topics Covered in This Exam — Databricks Certified Data Engineer Associate

A checklist of every section, the knowledge-base docs that teach it, and the key terms you must be able to explain. Tick each box only when you can answer the section's practice questions at 80%+. Built from the official exam guide outline and CertSafari's topic/term lists.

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

