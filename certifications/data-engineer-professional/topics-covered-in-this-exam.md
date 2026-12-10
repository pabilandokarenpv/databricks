# Topics Covered in This Exam — Databricks Certified Data Engineer Professional

A checklist of every section, the knowledge-base docs that teach it, and the key terms you must be able to explain. Tick each box only when you can answer the section's practice questions at 80%+. Built from the official exam guide outline and CertSafari's topic/term lists.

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

