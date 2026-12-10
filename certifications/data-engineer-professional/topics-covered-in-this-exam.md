# Topics Covered in This Exam — Databricks Certified Data Engineer Professional

A checklist of every section, the knowledge-base docs that teach it, and the key terms you must be able to explain. Tick each box only when you can answer the section's practice questions at 80%+. Built from the official exam guide outline and CertSafari's topic/term lists.

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Unit test** | Small automated tests of individual functions. | Catch bugs before they reach production. |
| **DataFrame** | A table-like object in code (rows and named columns) that Spark processes in parallel. | The main way to transform data in Python/Scala; same engine as SQL. |
| **UDF** | User-defined function — your own function callable in SQL or DataFrames. | Custom logic Spark doesn't have built in (prefer built-ins when possible — they're faster). |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Streaming table** | A Delta table fed by a stream; each run processes only new input rows. | Incremental ingestion (append-only or CDC) with exactly-once guarantees. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Materialized view** | A table that stores the result of a query and is refreshed (incrementally when possible) as sources change. | Pre-computed joins/aggregates that stay correct, even after upstream updates or deletes. |
| **AUTO CDC / APPLY CHANGES** | Pipeline API that applies a CDC feed to a target table in the correct order (`SEQUENCE BY`). | Builds SCD Type 1 or Type 2 tables without hand-written MERGE logic. |
| **CDC** | Change data capture — capturing inserts, updates and deletes from a source as a stream of change events. | Keeping a copy in sync without reloading everything. |
| **SCD Type 1 / Type 2** | Slowly changing dimension: Type 1 overwrites old values; Type 2 keeps history with start/end dates per version. | Type 1 for "current state"; Type 2 when you must know what a value was at a past time. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
<!-- terms:end -->

## Section 1: Developing Code for Data Processing using Python and SQL (23%)

Guide: [`domain-1-code-development-python-sql/README.md`](domain-1-code-development-python-sql/README.md) · Labs: [`domain-1-code-development-python-sql/labs.md`](domain-1-code-development-python-sql/labs.md) · Practice: [`practice-questions/domain-1-questions.md`](practice-questions/domain-1-questions.md)

**Docs to read:**

- [ ] [Declarative Automation Bundles — `databricks.yml`, Resources, Targets, Variables & Overrides, Artifacts, Deploy/Run/Destroy](../../01-databricks-fundamentals/devops/declarative-automation-bundles.md)
- [ ] [Testing Data Pipelines & Managing Dependencies — pytest, assertDataFrameEqual, assertSchemaEqual, DataFrame.transform, Libraries, Wheels, Environments](../../01-databricks-fundamentals/devops/testing-and-dependencies.md)
- [ ] [UDFs — SQL UDFs, Unity Catalog Functions, Python UDFs, Pandas (Vectorized) UDFs, Batch Python UDFs](../../01-databricks-fundamentals/spark/udfs-and-functions.md)
- [ ] [Lakeflow Spark Declarative Pipelines — Streaming Tables, Materialized Views, Views, Flows, Sinks, Modes, Event Log](../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md)
- [ ] [AUTO CDC (formerly APPLY CHANGES) — CDC Processing, SCD Type 1 & Type 2, Out-of-Order Events, Snapshots](../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md)
- [ ] [Spark Structured Streaming on Databricks — Triggers, Output Modes, Checkpoints, Watermarks, Stateful Ops, foreachBatch, Joins](../../01-databricks-fundamentals/streaming/structured-streaming.md)
- [ ] [Lakeflow Jobs — Tasks, Task Types, DAG Dependencies, Triggers, Control Flow (If/Else, For Each), Parameters, Retries, Repair Runs, Notifications, Monitoring](../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md)
- [ ] [Compute Options — Serverless, All-Purpose, Jobs Compute, SQL Warehouses, Pools, Photon, Access Modes, Cost](../../01-databricks-fundamentals/platform/compute-options.md)
- [ ] [Auto Loader (`cloudFiles`) — Incremental File Ingestion, Detection Modes, Schema Inference & Evolution, Rescued Data](../../01-databricks-fundamentals/ingestion/auto-loader.md)

**Key terms:** `bundle project structure` · `wheels` · `dependency conflicts` · `pandas UDF` · `SQL UDF` · `UC functions` · `streaming table vs MV` · `AUTO CDC` · `SCD Type 1/2` · `Structured Streaming vs SDP` · `If/Else` · `For Each` · `serverless performance mode` · `high-memory` · `disable retries` · `assertDataFrameEqual` · `assertSchemaEqual` · `DataFrame.transform` · `watermarks` · `output modes` · `foreachBatch` · `checkpoints` · `exactly-once`

## Section 2: Data Ingestion & Acquisition (12%)

Guide: [`domain-2-data-ingestion-and-acquisition/README.md`](domain-2-data-ingestion-and-acquisition/README.md) · Labs: [`domain-2-data-ingestion-and-acquisition/labs.md`](domain-2-data-ingestion-and-acquisition/labs.md) · Practice: [`practice-questions/domain-2-questions.md`](practice-questions/domain-2-questions.md)

**Docs to read:**

- [ ] [Lakeflow Connect — Managed & Standard Connectors, Database CDC (SQL Server, MySQL, PostgreSQL), SaaS, JDBC/REST, Message Buses](../../01-databricks-fundamentals/ingestion/lakeflow-connect.md)
- [ ] [Change Data Feed (CDF), UniForm & Apache Iceberg on Databricks](../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md)
- [ ] [OpenSharing (Delta Sharing), Lakehouse Federation & Clean Rooms](../../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md)

**Key terms:** `Kafka` · `Kinesis` · `Pub/Sub` · `binaryFile` · `Iceberg` · `CDC to Delta/Iceberg targets` · `SQL Server CDC/change tracking` · `MySQL binlog` · `PostgreSQL logical replication` · `ingestion gateway` · `OpenSharing D2D/D2O` · `WITH HISTORY` · `Clean Rooms` · `Lakehouse Federation` · `connections` · `foreign catalogs`

## Section 3: Data Manipulation (12%)

Guide: [`domain-3-data-manipulation/README.md`](domain-3-data-manipulation/README.md) · Labs: [`domain-3-data-manipulation/labs.md`](domain-3-data-manipulation/labs.md) · Practice: [`practice-questions/domain-3-questions.md`](practice-questions/domain-3-questions.md)

**Docs to read:**

- [ ] [DataFrame API & Spark SQL — Reading, Cleaning, Joining, Reshaping, Deduplicating, Aggregating, Window Functions, Nested Data](../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md)
- [ ] [Semi-Structured Data (STRUCT/ARRAY/MAP, JSON, VARIANT) & AI Functions (`ai_query`, `ai_classify`, `ai_extract`, `ai_mask`, …)](../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md)
- [ ] [Data Quality — Pipeline Expectations, Quarantine Pattern, Constraints, Validation Rules, Quality Monitoring](../../01-databricks-fundamentals/pipelines/data-quality-expectations.md)

**Key terms:** `window functions` · `QUALIFY` · `joins at scale` · `salting` · `VARIANT` · `parse_json` · `try_parse_json` · `variant_get` · `ai_query` · `ai_classify` · `ai_extract` · `ai_mask` · `expectations` · `quarantine`

## Section 4: Monitoring and Alerting (10%)

Guide: [`domain-4-monitoring-and-alerting/README.md`](domain-4-monitoring-and-alerting/README.md) · Labs: [`domain-4-monitoring-and-alerting/labs.md`](domain-4-monitoring-and-alerting/labs.md) · Practice: [`practice-questions/domain-4-questions.md`](practice-questions/domain-4-questions.md)

**Docs to read:**

- [ ] [System Tables — Billing, Compute, Access/Audit, Lineage, Lakeflow (Jobs & Pipelines), Query History, Storage](../../01-databricks-fundamentals/observability/system-tables.md)
- [ ] [Monitoring & Alerting — Jobs UI, Run History, Pipeline Event Logs, Lakehouse/SQL Alerts, Notifications, Data Quality Monitoring](../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md)
- [ ] [Databricks CLI, Python SDK & REST API — Automating and Monitoring Jobs, Pipelines, and Workspace Assets](../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md)

**Key terms:** `system.billing.usage` · `list_prices` · `system.compute` · `system.access.audit` · `system.lakeflow` · `REST API` · `CLI` · `SDK` · `event_log()` · `flow_progress` · `Lakehouse alerts` · `Jobs UI` · `Jobs API`

## Section 5: Cost & Performance Optimization (15%)

Guide: [`domain-5-cost-and-performance-optimization/README.md`](domain-5-cost-and-performance-optimization/README.md) · Labs: [`domain-5-cost-and-performance-optimization/labs.md`](domain-5-cost-and-performance-optimization/labs.md) · Practice: [`practice-questions/domain-5-questions.md`](practice-questions/domain-5-questions.md)

**Docs to read:**

- [ ] [Table Layout & Optimization — Partitioning, Z-Order, Liquid Clustering, CLUSTER BY AUTO, OPTIMIZE, VACUUM, Deletion Vectors, Predictive Optimization, Disk Cache](../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md)
- [ ] [Change Data Feed (CDF), UniForm & Apache Iceberg on Databricks](../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md)
- [ ] [Performance Tuning, Spark UI & Query Profile — Skew, Shuffle, Spill, Joins, Caching, OOM, Diagnostics](../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md)

**Key terms:** `managed tables` · `predictive optimization` · `liquid clustering` · `deletion vectors` · `CLUSTER BY AUTO` · `disk cache` · `Change Data Feed` · `query profile` · `data skipping` · `join strategies` · `partitioning vs ZORDER`

## Section 6: Ensuring Data Security and Compliance (8%)

Guide: [`domain-6-data-security-and-compliance/README.md`](domain-6-data-security-and-compliance/README.md) · Labs: [`domain-6-data-security-and-compliance/labs.md`](domain-6-data-security-and-compliance/labs.md) · Practice: [`practice-questions/domain-6-questions.md`](practice-questions/domain-6-questions.md)

**Docs to read:**

- [ ] [Unity Catalog Privileges & Access Control — GRANT, REVOKE, DENY, Inheritance, Ownership, Principals](../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md)
- [ ] [Row Filters, Column Masks, Dynamic Views & ABAC Policies with Governed Tags](../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md)
- [ ] [Data Privacy, PII & Compliance on Databricks — Anonymization, Pseudonymization, PII Detection & Masking in Pipelines, GDPR Erasure, Retention & Purging](../../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md)

**Key terms:** `least privilege` · `workspace ACLs` · `ABAC` · `governed tags` · `hashing` · `tokenization` · `suppression` · `generalization` · `PII detection` · `ai_mask` · `GDPR erasure` · `REORG PURGE` · `VACUUM`

## Section 7: Data Governance (5%)

Guide: [`domain-7-data-governance/README.md`](domain-7-data-governance/README.md) · Labs: [`domain-7-data-governance/labs.md`](domain-7-data-governance/labs.md) · Practice: [`practice-questions/domain-7-questions.md`](practice-questions/domain-7-questions.md)

**Docs to read:**

- [ ] [Lineage, Tags, Comments & Discovery in Unity Catalog](../../01-databricks-fundamentals/unity-catalog/lineage-tags-and-discovery.md)

**Key terms:** `comments` · `tags` · `information_schema` · `lineage` · `permission inheritance` · `BROWSE` · `ownership`

## Section 8: Debugging and Deploying (10%)

Guide: [`domain-8-debugging-and-deploying/README.md`](domain-8-debugging-and-deploying/README.md) · Labs: [`domain-8-debugging-and-deploying/labs.md`](domain-8-debugging-and-deploying/labs.md) · Practice: [`practice-questions/domain-8-questions.md`](practice-questions/domain-8-questions.md)

**Docs to read:**

- [ ] [Databricks Git Folders — Clone, Branch, Commit, Push, Pull, Merge, Pull Requests, Production Deployment](../../01-databricks-fundamentals/devops/git-folders.md)

**Key terms:** `Spark UI` · `cluster logs` · `system tables` · `query profile` · `repair runs` · `parameter overrides` · `bundle deploy` · `Git-based CI/CD`

## Section 9: Data Modeling (5%)

Guide: [`domain-9-data-modeling/README.md`](domain-9-data-modeling/README.md) · Labs: [`domain-9-data-modeling/labs.md`](domain-9-data-modeling/labs.md) · Practice: [`practice-questions/domain-9-questions.md`](practice-questions/domain-9-questions.md)

**Docs to read:**

- [ ] [Medallion Architecture & Dimensional Modeling on Databricks — Bronze/Silver/Gold, Gold Objects, Materialized Views, UC Metric Views, Layout by Grain](../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md)
- [ ] [Data Modeling Fundamentals — Normalization, Star Schemas, Facts & Dimensions, Grain, SCDs](../../00-foundations/04-data-modeling.md)

**Key terms:** `grain` · `partition by grain` · `cluster by access pattern` · `compaction` · `Iceberg layout` · `star schema` · `materialized views` · `metric views` · `MEASURE()`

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
