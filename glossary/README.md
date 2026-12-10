# Glossary

Two parts: **(1) Topic docs** — auto-generated from every foundations/knowledge-base doc's own **Definition** section (so it never drifts); **(2) Terms & concepts A–Z** — the individual terms both exams use, each with a one-liner and a link to where it's taught in context.

> 45 topic docs · 91 terms. Regenerate with `python3 cache_gen/gen_docs.py`.

**Jump to:** [Topic docs](#part-1--topic-docs) · [Terms A–Z](#part-2--terms--concepts-az) · [Renamed products](#renamed-products)

## Part 1 — Topic docs

### A

- **AUTO CDC (formerly APPLY CHANGES) — CDC Processing, SCD Type 1 & Type 2, Out-of-Order Events, Snapshots** — **AUTO CDC** is a declarative pipeline API that applies a stream of change events (inserts, updates, deletes) to a target **streaming table**, maintaining it as **SCD Type 1** (current state only) or **SCD Type 2** (full history with validity ranges), correctly ordering events with a **sequence** column — even when events arrive… → [`01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md`](../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md)
- **Auto Loader (`cloudFiles`) — Incremental File Ingestion, Detection Modes, Schema Inference & Evolution, Rescued Data** — **Auto Loader** incrementally and efficiently processes **new files** as they arrive in cloud storage or UC volumes. It is a Structured Streaming source named **`cloudFiles`** that remembers which files it has already ingested (in a RocksDB store inside the **checkpoint**), so each file is processed **exactly once** — whether yo… → [`01-databricks-fundamentals/ingestion/auto-loader.md`](../01-databricks-fundamentals/ingestion/auto-loader.md)
### B

- **Batch, Incremental, Streaming & Change Data Capture (CDC) — Concepts Before Tools** — - **Batch** processing handles a **bounded** dataset at once ("all of yesterday's orders"). - **Incremental** processing handles **only what's new or changed** since the last run — can be run as a batch on a schedule or as a stream. - **Streaming** processes an **unbounded**, continuously arriving dataset, record by record or in… → [`00-foundations/08-batch-streaming-and-cdc.md`](../00-foundations/08-batch-streaming-and-cdc.md)
### C

- **Change Data Feed (CDF), UniForm & Apache Iceberg on Databricks** — - **Change Data Feed (CDF)** makes a Delta table record **row-level changes** — inserts, updates (pre- and post-image), and deletes — per commit, so downstream jobs can read *only what changed* instead of the whole table. - **UniForm** (Universal Format) writes **Apache Iceberg** (and historically Hudi) metadata alongside a Delt… → [`01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md`](../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md)
- **Cloud Fundamentals for Databricks — Object Storage, Identity, Networking, Regions, Cost** — Databricks runs **on top of a public cloud** — AWS, Microsoft Azure, or Google Cloud. The cloud provides the raw building blocks — **object storage** (where your data lives), **virtual machines** (compute), **networks**, and **identity** — and Databricks orchestrates them. Knowing the cloud vocabulary explains why Databricks fea… → [`00-foundations/11-cloud-fundamentals-for-databricks.md`](../00-foundations/11-cloud-fundamentals-for-databricks.md)
- **Compute Options — Serverless, All-Purpose, Jobs Compute, SQL Warehouses, Pools, Photon, Access Modes, Cost** — **Compute** is the set of machines that execute your notebooks, jobs, pipelines, and SQL. Databricks offers several **compute types**, each optimized and priced for a different workload: interactive development, scheduled production jobs, SQL/BI, and declarative pipelines — in **serverless** (Databricks-managed) and **classic** … → [`01-databricks-fundamentals/platform/compute-options.md`](../01-databricks-fundamentals/platform/compute-options.md)
- **COPY INTO, `read_files`, CTAS from Files, and Upload UI — Batch & Idempotent File Loading** — - **`COPY INTO`** is a SQL command that loads files from a cloud/volume path into a Delta table, **skipping files it has already loaded** — so re-running it is safe (idempotent) and loads only new files. - **`read_files`** is a SQL table-valued function that reads files (CSV, JSON, Parquet, Avro, ORC, XML, text, binary) with sch… → [`01-databricks-fundamentals/ingestion/copy-into-and-file-ingestion.md`](../01-databricks-fundamentals/ingestion/copy-into-and-file-ingestion.md)
### D

- **Data Modeling Fundamentals — Normalization, Star Schemas, Facts & Dimensions, Grain, SCDs** — **Data modeling** is deciding how data is split into tables, what each row represents, how tables relate through keys, and how history is kept — so that queries are correct, fast, and easy to write. → [`00-foundations/04-data-modeling.md`](../00-foundations/04-data-modeling.md)
- **Data Privacy, PII & Compliance on Databricks — Anonymization, Pseudonymization, PII Detection & Masking in Pipelines, GDPR Erasure, Retention & Purging** — Privacy engineering on Databricks combines **transformations** that de-identify data (hash, token, generalize, suppress, encrypt), **governance** that restricts access (UC masks/filters/ABAC, classification tags), and **lifecycle operations** that physically delete data to honour retention and erasure requests (Delta `DELETE` → … → [`01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md`](../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md)
- **Data Quality — Pipeline Expectations, Quarantine Pattern, Constraints, Validation Rules, Quality Monitoring** — **Expectations** are named data-quality rules (SQL boolean expressions) declared on pipeline datasets, with an **action on violation**: keep and record (**warn**), **drop** the row, or **fail** the update. Outside pipelines, Delta **constraints** (`CHECK`, `NOT NULL`) enforce rules at write time, and **data quality monitoring** … → [`01-databricks-fundamentals/pipelines/data-quality-expectations.md`](../01-databricks-fundamentals/pipelines/data-quality-expectations.md)
- **Data Quality, Governance & Security Fundamentals — Trust, Access, PII, Privacy Law** — - **Data quality** — how fit data is for its use: accurate, complete, consistent, timely, valid, unique. - **Data governance** — the policies, ownership, metadata, and controls that decide *what* data exists, *who* is responsible for it, *who* may use it, and *how* it may be used. - **Data security** — technical controls enforci… → [`00-foundations/09-data-quality-governance-security.md`](../00-foundations/09-data-quality-governance-security.md)
- **Data Storage & File Formats — Rows vs Columns, Parquet, JSON, CSV, Avro, Compression, Small Files** — A **file format** is the agreed layout of bytes inside a file — how columns, rows, types, and metadata are written to disk. The format you choose decides how fast data can be read, how much it costs to store, whether a schema travels with the data, and whether it can be split across many machines. → [`00-foundations/02-data-storage-and-file-formats.md`](../00-foundations/02-data-storage-and-file-formats.md)
- **Data Warehouse vs Data Lake vs Lakehouse — and Open Table Formats** — - A **data warehouse** is a database built for analytics: data is loaded into proprietary, highly optimized storage with a fixed schema, and queried with SQL. - A **data lake** is cheap object storage holding files of any type (CSV, JSON, Parquet, images) in their raw form, read by many engines, with no transactions. - A **lakeh… → [`00-foundations/03-warehouse-lake-lakehouse.md`](../00-foundations/03-warehouse-lake-lakehouse.md)
- **Databricks Architecture — Account, Workspaces, Control Plane, Compute Plane, Storage** — Databricks splits into a **control plane** — the backend services Databricks runs (web app, APIs, job scheduler, Unity Catalog service, notebook storage) — and a **compute plane** — where your data is actually processed. The compute plane is either **serverless** (in Databricks' cloud account) or **classic** (VMs launched inside… → [`01-databricks-fundamentals/platform/architecture-control-and-compute-plane.md`](../01-databricks-fundamentals/platform/architecture-control-and-compute-plane.md)
- **Databricks CLI, Python SDK & REST API — Automating and Monitoring Jobs, Pipelines, and Workspace Assets** — Three programmatic interfaces to the same platform: - **REST API** — HTTPS endpoints (`/api/2.x/...`) for every resource (jobs, pipelines, clusters, UC, SQL, secrets…). - **Databricks CLI** (`databricks`) — command-line wrapper over the REST API plus **bundle** commands. - **Databricks SDKs** (Python, Java, Go, …) — typed client… → [`01-databricks-fundamentals/devops/cli-sdk-rest-api.md`](../01-databricks-fundamentals/devops/cli-sdk-rest-api.md)
- **Databricks Git Folders — Clone, Branch, Commit, Push, Pull, Merge, Pull Requests, Production Deployment** — A **Git folder** is a workspace folder linked to a remote Git repository (GitHub, GitLab, Azure DevOps, Bitbucket, AWS CodeCommit…). From the workspace UI you can **clone**, **create/switch branches**, **pull**, **commit and push**, **merge/rebase**, and resolve conflicts — while **pull requests** are opened and reviewed in the … → [`01-databricks-fundamentals/devops/git-folders.md`](../01-databricks-fundamentals/devops/git-folders.md)
- **Databricks SQL — Warehouses, Queries, AI/BI Dashboards, Genie, Alerts, Query Profile** — **Databricks SQL (DBSQL)** is the SQL analytics part of the platform: **SQL warehouses** (compute optimized for SQL), a **SQL editor**, saved **queries**, **AI/BI dashboards**, **Genie** (ask questions in natural language), **alerts** (notify when a query result crosses a threshold), and connectivity for BI tools (Power BI, Tabl… → [`01-databricks-fundamentals/platform/databricks-sql.md`](../01-databricks-fundamentals/platform/databricks-sql.md)
- **DataFrame API & Spark SQL — Reading, Cleaning, Joining, Reshaping, Deduplicating, Aggregating, Window Functions, Nested Data** — A **DataFrame** is a distributed table with named, typed columns. You manipulate it with the **PySpark DataFrame API** or **Spark SQL** — they compile to the same plan. This page is the practical cookbook of operations both exams show as code. → [`01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md`](../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md)
- **Declarative Automation Bundles — `databricks.yml`, Resources, Targets, Variables & Overrides, Artifacts, Deploy/Run/Destroy** — A **bundle** is a folder of source code plus YAML (or Python) configuration — rooted at exactly one **`databricks.yml`** — that declares Databricks **resources** (jobs, pipelines, dashboards, alerts, models, apps, schemas, volumes…) and **targets** (environments like dev/staging/prod). The Databricks CLI validates, deploys, runs… → [`01-databricks-fundamentals/devops/declarative-automation-bundles.md`](../01-databricks-fundamentals/devops/declarative-automation-bundles.md)
- **Delta Lake Core — Transaction Log, ACID, Time Travel, Schema Enforcement & Evolution, DML, MERGE, Clones** — **Delta Lake** is the open-source table format that Databricks uses by default for every table. A Delta table is a folder of **Parquet data files** plus a **`_delta_log/` transaction log** that records, commit by commit, which files belong to the table. That log gives plain object storage **ACID transactions, versioning (time tr… → [`01-databricks-fundamentals/delta-lake/delta-lake-core.md`](../01-databricks-fundamentals/delta-lake/delta-lake-core.md)
- **DevOps & CI/CD for Data — Git, Branching, Environments, Infrastructure as Code, Testing** — - **Version control (Git)** records every change to code with who/when/why, and lets people work in parallel on **branches**. - **CI (Continuous Integration)** automatically validates every change — runs tests, linting, config validation — before it's merged. - **CD (Continuous Delivery/Deployment)** automatically promotes valid… → [`00-foundations/10-devops-and-cicd-for-data.md`](../00-foundations/10-devops-and-cicd-for-data.md)
- **Distributed Computing & Apache Spark Fundamentals — Partitions, Shuffles, Lazy Evaluation, Jobs/Stages/Tasks** — **Distributed computing** splits one big job across many machines that work in parallel. **Apache Spark** is the open-source engine Databricks is built on: it splits data into **partitions**, sends **tasks** to **executor** machines to process those partitions in parallel, and coordinates everything from a **driver**. → [`00-foundations/07-distributed-computing-and-spark.md`](../00-foundations/07-distributed-computing-and-spark.md)
### L

- **Lakeflow Connect — Managed & Standard Connectors, Database CDC (SQL Server, MySQL, PostgreSQL), SaaS, JDBC/REST, Message Buses** — **Lakeflow Connect** is Databricks' family of ingestion connectors that bring data from enterprise sources into **Unity Catalog tables**: - **Managed connectors** — fully managed, UI/API-configured ingestion from **SaaS apps** (Salesforce, Workday, ServiceNow, Google Analytics, SharePoint, …) and **databases** (SQL Server, MySQL… → [`01-databricks-fundamentals/ingestion/lakeflow-connect.md`](../01-databricks-fundamentals/ingestion/lakeflow-connect.md)
- **Lakeflow Jobs — Tasks, Task Types, DAG Dependencies, Triggers, Control Flow (If/Else, For Each), Parameters, Retries, Repair Runs, Notifications, Monitoring** — **Lakeflow Jobs** is Databricks' orchestrator: a **job** is a set of **tasks** (notebooks, Python scripts/wheels, SQL, pipelines, dashboards, dbt, other jobs, …) arranged as a **DAG** of dependencies, started by a **trigger** (schedule, file arrival, table update, continuous, manual/API), with **parameters**, **retries**, **time… → [`01-databricks-fundamentals/orchestration/lakeflow-jobs.md`](../01-databricks-fundamentals/orchestration/lakeflow-jobs.md)
- **Lakeflow Spark Declarative Pipelines — Streaming Tables, Materialized Views, Views, Flows, Sinks, Modes, Event Log** — **Lakeflow Spark Declarative Pipelines (SDP)** is a framework where you **declare the datasets** you want (in SQL or Python) and how each is derived, and Databricks works out the dependency graph, orchestration, incremental processing, checkpoints, retries, compute, data-quality enforcement, and monitoring. → [`01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md`](../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md)
- **Lineage, Tags, Comments & Discovery in Unity Catalog** — - **Comments** are human-readable descriptions on catalogs, schemas, tables, and columns. - **Tags** are key/value labels (e.g. `domain=finance`, `pii=email`, `certified=true`) on securable objects and columns; **governed tags** have centrally controlled keys/values and assignment permissions. - **Lineage** is the automatically … → [`01-databricks-fundamentals/unity-catalog/lineage-tags-and-discovery.md`](../01-databricks-fundamentals/unity-catalog/lineage-tags-and-discovery.md)
### M

- **Medallion Architecture & Dimensional Modeling on Databricks — Bronze/Silver/Gold, Gold Objects, Materialized Views, UC Metric Views, Layout by Grain** — The **medallion architecture** organises lakehouse data into layers of increasing quality: **bronze** (raw, as ingested), **silver** (cleaned, conformed, de-duplicated, joined), **gold** (business-level aggregates and dimensional models for consumption). On top of gold, **UC metric views** define governed business metrics once f… → [`01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md`](../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md)
- **Monitoring & Alerting — Jobs UI, Run History, Pipeline Event Logs, Lakehouse/SQL Alerts, Notifications, Data Quality Monitoring** — **Monitoring** is continuously observing the health of jobs, pipelines, data, and cost; **alerting** is notifying people (or triggering actions) when something crosses a threshold. On Databricks the toolkit is: the **Jobs UI** (runs, matrix, graph, timeline), **job notifications**, the **pipeline event log** and pipeline UI, **S… → [`01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md`](../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md)
### O

- **OpenSharing (Delta Sharing), Lakehouse Federation & Clean Rooms** — - **OpenSharing** is the open protocol (Linux Foundation) for sharing **live** data and AI assets — tables, views, volumes, models, notebooks — with other organizations **without copying**. Two flavours: **Databricks-to-Databricks (D2D)** between UC metastores, and **Databricks-to-Open (D2O)** to any client (pandas, Spark, Power… → [`01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md`](../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md)
### P

- **Performance Tuning, Spark UI & Query Profile — Skew, Shuffle, Spill, Joins, Caching, OOM, Diagnostics** — Performance tuning is finding **where** a workload spends time (I/O, shuffle, compute, waiting) and changing data layout, query shape, or configuration to remove that bottleneck. The **Spark UI** (classic compute) and the **query profile** (serverless, SQL warehouses) are the diagnostic tools; **cluster logs** and **system table… → [`01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md`](../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md)
- **Python for Data Engineering — the Subset You Need for PySpark, UDFs, Packaging, and Tests** — Python is the general-purpose language most data engineers use alongside SQL. On Databricks you use it in three ways: **PySpark** (a Python API that *describes* distributed computations Spark executes), **plain Python** (helpers, API calls, config), and **packaging** (organising code into importable modules and wheels that jobs … → [`00-foundations/06-python-for-data-engineering.md`](../00-foundations/06-python-for-data-engineering.md)
### R

- **Row Filters, Column Masks, Dynamic Views & ABAC Policies with Governed Tags** — - A **row filter** is a SQL UDF attached to a table that returns `TRUE` for rows the current user may see; other rows are invisible. - A **column mask** is a SQL UDF attached to a column that returns either the real value or a masked value depending on who is querying. - **ABAC (attribute-based access control) policies** attach … → [`01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md`](../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md)
### S

- **Semi-Structured Data (STRUCT/ARRAY/MAP, JSON, VARIANT) & AI Functions (`ai_query`, `ai_classify`, `ai_extract`, `ai_mask`, …)** — - **Semi-structured data** has structure that varies by record (JSON events with optional/nested fields). Databricks represents it with complex types (**STRUCT**, **ARRAY**, **MAP**), JSON strings, or the **VARIANT** type — a binary-encoded, flexible column that stores any JSON-like value efficiently and lets you query paths wit… → [`01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md`](../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md)
- **Spark Architecture on Databricks — Driver, Executors, Jobs/Stages/Tasks, Catalyst, AQE, Photon** — On Databricks, every notebook, job, and pipeline runs on **Apache Spark** inside the Databricks Runtime (or serverless equivalent), optionally accelerated by **Photon**. The driver plans work; executors run tasks on partitions; the optimizer (Catalyst + Adaptive Query Execution) picks the physical plan. → [`01-databricks-fundamentals/spark/spark-architecture.md`](../01-databricks-fundamentals/spark/spark-architecture.md)
- **Spark Structured Streaming on Databricks — Triggers, Output Modes, Checkpoints, Watermarks, Stateful Ops, foreachBatch, Joins** — **Structured Streaming** is Spark's stream-processing engine: you write the **same DataFrame/SQL code** as batch, and Spark runs it **incrementally** over an unbounded input, treating the stream as a table that grows forever. Progress and state are persisted in a **checkpoint** so the query can restart with **exactly-once** resu… → [`01-databricks-fundamentals/streaming/structured-streaming.md`](../01-databricks-fundamentals/streaming/structured-streaming.md)
- **SQL for Data Engineering — Joins, Aggregations, Window Functions, CTEs, MERGE, Nulls** — **SQL** (Structured Query Language) is the declarative language for asking questions of tabular data: you describe *what* result you want, and the engine decides *how* to compute it. On Databricks, SQL runs on the same engine as PySpark — the two are interchangeable for most transformations. → [`00-foundations/05-sql-for-data-engineering.md`](../00-foundations/05-sql-for-data-engineering.md)
- **System Tables — Billing, Compute, Access/Audit, Lineage, Lakeflow (Jobs & Pipelines), Query History, Storage** — **System tables** are Databricks-hosted, read-only Delta tables in the **`system` catalog** that record your account's operational data — billable usage, prices, clusters and warehouses, audit events, lineage, job and pipeline runs, query history, predictive optimization operations — queryable with SQL like any other table (gove… → [`01-databricks-fundamentals/observability/system-tables.md`](../01-databricks-fundamentals/observability/system-tables.md)
### T

- **Table Layout & Optimization — Partitioning, Z-Order, Liquid Clustering, CLUSTER BY AUTO, OPTIMIZE, VACUUM, Deletion Vectors, Predictive Optimization, Disk Cache** — **Table layout** is how a table's rows are physically arranged into files. Good layout lets the engine **skip** most files for a query and keeps files at healthy sizes. Databricks offers manual tools (partitioning, Z-order, `OPTIMIZE`, `VACUUM`) and modern automatic ones (**liquid clustering**, **`CLUSTER BY AUTO`**, **predictiv… → [`01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md`](../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md)
- **Testing Data Pipelines & Managing Dependencies — pytest, assertDataFrameEqual, assertSchemaEqual, DataFrame.transform, Libraries, Wheels, Environments** — - **Testing** verifies transformation code produces expected outputs (unit tests on small in-memory DataFrames; integration tests on whole pipelines against test tables). - **Dependency management** is controlling which external Python packages (PyPI, local wheels, source archives) and versions each compute environment installs … → [`01-databricks-fundamentals/devops/testing-and-dependencies.md`](../01-databricks-fundamentals/devops/testing-and-dependencies.md)
- **The Databricks Data Intelligence Platform — What's in the Box** — The **Databricks Data Intelligence Platform** is Databricks' name for its whole product: a **lakehouse** (open Delta/Iceberg tables in your cloud storage) governed by **Unity Catalog**, processed by **Spark/Photon-based compute**, with built-in tools for ingestion (**Lakeflow Connect**), pipelines (**Lakeflow Spark Declarative P… → [`01-databricks-fundamentals/platform/lakehouse-and-data-intelligence-platform.md`](../01-databricks-fundamentals/platform/lakehouse-and-data-intelligence-platform.md)
### U

- **UDFs — SQL UDFs, Unity Catalog Functions, Python UDFs, Pandas (Vectorized) UDFs, Batch Python UDFs** — A **user-defined function (UDF)** is custom logic you register and call like a built-in function. Databricks supports **SQL UDFs**, **Python UDFs** (row-at-a-time), **pandas UDFs** (vectorized, on batches via Apache Arrow), and registering them in **Unity Catalog** as governed, reusable functions (`catalog.schema.function`) — in… → [`01-databricks-fundamentals/spark/udfs-and-functions.md`](../01-databricks-fundamentals/spark/udfs-and-functions.md)
- **Unity Catalog Object Model — Metastore, Catalogs, Schemas, Managed vs External Tables, Views, Volumes, Functions, Storage Credentials, External Locations** — **Unity Catalog (UC)** is Databricks' unified governance layer. It registers every data and AI asset under a **three-level namespace** — `catalog.schema.object` — inside a **metastore**, and controls who can access them, records lineage and audit logs, and (for **managed** objects) manages their storage lifecycle. → [`01-databricks-fundamentals/unity-catalog/object-model-and-securables.md`](../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md)
- **Unity Catalog Privileges & Access Control — GRANT, REVOKE, DENY, Inheritance, Ownership, Principals** — Unity Catalog uses **privileges** granted to **principals** (users, groups, service principals) on **securable objects** (catalog, schema, table, volume, function, external location…). Privileges granted on a parent are **inherited** by all current and future children. Object **owners** and admins can grant privileges. → [`01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md`](../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md)
### W

- **What Is Data Engineering? — The Job, the Pipeline, and the Vocabulary** — **Data engineering** is the work of moving data from where it is produced (apps, databases, devices, SaaS tools, files) to where it is useful (reports, dashboards, ML models, AI agents, other applications) — reliably, on time, at scale, securely, and in a shape people can trust. A **data engineer** builds and runs the **pipeline… → [`00-foundations/01-what-is-data-engineering.md`](../00-foundations/01-what-is-data-engineering.md)
- **Workspace, Notebooks, dbutils, Widgets, Secrets & Unity Catalog Volumes** — The **workspace** is the browser-based environment where you organise and run work: **notebooks** (cells of Python/SQL/Scala/R/Markdown), **workspace files** (`.py`, `.yml`, etc.), **Git folders**, queries, dashboards, jobs, and pipelines. **Volumes** are Unity Catalog objects that govern **non-tabular files** (CSV drops, images… → [`01-databricks-fundamentals/platform/workspace-notebooks-and-volumes.md`](../01-databricks-fundamentals/platform/workspace-notebooks-and-volumes.md)

## Part 2 — Terms & concepts (A–Z)

### A 

- **Access mode (Standard / Dedicated)** — Cluster isolation setting for Unity Catalog: Standard (formerly Shared, multi-user) or Dedicated (formerly Single user, one user or group). → [`compute-options.md`](../01-databricks-fundamentals/platform/compute-options.md)
- **ACID** — Atomicity, Consistency, Isolation, Durability — transaction guarantees Delta Lake provides on object storage. → [`delta-lake-core.md`](../01-databricks-fundamentals/delta-lake/delta-lake-core.md)
- **Adaptive Query Execution (AQE)** — Spark feature that re-optimizes plans at runtime: coalesces shuffle partitions, switches join strategies, splits skewed partitions. → [`spark-architecture.md`](../01-databricks-fundamentals/spark/spark-architecture.md)
- **addNewColumns** — Auto Loader schema evolution mode: stream fails on a new column, records the new schema, and includes it after restart. → [`auto-loader.md`](../01-databricks-fundamentals/ingestion/auto-loader.md)
- **ai_classify / ai_extract / ai_mask** — Task-specific AI functions: classify text into given labels, extract named entities, redact entities such as emails/phones. → [`semi-structured-variant-and-ai-functions.md`](../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md)
- **ai_query** — SQL AI function that sends a prompt or features to a model serving endpoint and returns the response; supports structured output. → [`semi-structured-variant-and-ai-functions.md`](../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md)
- **All-purpose compute** — Interactive classic cluster for development; highest DBU rate; use auto-termination. → [`compute-options.md`](../01-databricks-fundamentals/platform/compute-options.md)
- **approx_count_distinct** — HyperLogLog-based approximate distinct count — fast with small error. → [`dataframe-api-and-spark-sql.md`](../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md)
- **AUTO CDC** — Declarative pipeline API (formerly APPLY CHANGES) applying CDC events to a streaming table as SCD Type 1 or 2 using KEYS and SEQUENCE BY. → [`auto-cdc-and-scd.md`](../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md)
- **AUTO CDC FROM SNAPSHOT** — Variant of AUTO CDC that derives changes by diffing consecutive full snapshots. → [`auto-cdc-and-scd.md`](../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md)
- **availableNow trigger** — Structured Streaming trigger that processes all currently available data in batches, then stops — incremental batch. → [`structured-streaming.md`](../01-databricks-fundamentals/streaming/structured-streaming.md)
### B 

- **Broadcast hash join** — Join where the small side is copied to every executor, avoiding a shuffle of the large side. → [`performance-tuning-and-spark-ui.md`](../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md)
- **Bronze / Silver / Gold** — Medallion layers: raw as-ingested; cleaned and conformed; business-level aggregates and models. → [`medallion-and-dimensional-modeling.md`](../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md)
- **BROWSE privilege** — Lets principals see object metadata in Catalog Explorer without reading data. → [`privileges-and-access-control.md`](../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md)
### C 

- **Change Data Capture (CDC)** — Capturing inserts, updates, and deletes from a source's change log to keep a target in sync. → [`08-batch-streaming-and-cdc.md`](../00-foundations/08-batch-streaming-and-cdc.md)
- **Change Data Feed (CDF)** — Delta feature recording row-level changes (`_change_type`, `_commit_version`) for incremental downstream processing. → [`change-data-feed-and-uniform.md`](../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md)
- **Checkpoint (streaming)** — Durable record of a stream's offsets, commits, and state enabling exactly-once recovery; one per query. → [`structured-streaming.md`](../01-databricks-fundamentals/streaming/structured-streaming.md)
- **Clean Rooms** — Privacy-safe environments where parties run approved code on combined data without seeing each other's raw data. → [`sharing-federation-and-clean-rooms.md`](../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md)
- **CLUSTER BY AUTO** — Automatic liquid clustering where Databricks chooses and evolves keys (UC managed tables with predictive optimization). → [`table-layout-and-optimization.md`](../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md)
- **Column mask** — SQL UDF attached to a column that returns real or masked values depending on the querying user. → [`row-filters-column-masks-and-abac.md`](../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md)
- **Connection (UC)** — Securable holding credentials for an external database, used by Lakehouse Federation foreign catalogs. → [`sharing-federation-and-clean-rooms.md`](../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md)
- **COPY INTO** — Idempotent SQL command that loads only new files from a path into a Delta table. → [`copy-into-and-file-ingestion.md`](../01-databricks-fundamentals/ingestion/copy-into-and-file-ingestion.md)
### D 

- **Data skipping** — Using per-file min/max statistics to avoid reading files that can't match a filter. → [`table-layout-and-optimization.md`](../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md)
- **DBU (Databricks Unit)** — Normalized unit of processing billed per second; rates vary by compute type and tier. → [`compute-options.md`](../01-databricks-fundamentals/platform/compute-options.md)
- **Declarative Automation Bundles** — IaC for Databricks (formerly Databricks Asset Bundles): `databricks.yml`, resources, targets, deployed via CLI. → [`declarative-automation-bundles.md`](../01-databricks-fundamentals/devops/declarative-automation-bundles.md)
- **Deletion vectors** — Merge-on-read markers of deleted/updated rows that avoid rewriting whole files on small DML. → [`table-layout-and-optimization.md`](../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md)
- **DENY (SQL)** — Legacy Hive metastore table-ACL statement; in UC access is default-deny and removed with REVOKE (UC adds ABAC DENY policies). → [`privileges-and-access-control.md`](../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md)
- **Disk cache** — Automatic local-SSD cache of remote Parquet/Delta data (formerly Delta cache) speeding repeated reads. → [`table-layout-and-optimization.md`](../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md)
- **Dynamic view** — View using `is_account_group_member()`/`current_user()` logic to filter rows or mask columns; protects only the view. → [`row-filters-column-masks-and-abac.md`](../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md)
### E 

- **Event log (pipelines)** — Per-pipeline log of updates, flow progress, data-quality metrics, lineage, and errors; queried with `event_log()`. → [`monitoring-alerts-and-event-logs.md`](../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md)
- **Exactly-once** — Each record affects results once — replayable source + checkpoint + idempotent sink. → [`structured-streaming.md`](../01-databricks-fundamentals/streaming/structured-streaming.md)
- **Expectations** — Pipeline data-quality rules with actions warn (default), DROP ROW, or FAIL UPDATE. → [`data-quality-expectations.md`](../01-databricks-fundamentals/pipelines/data-quality-expectations.md)
- **External location** — UC object binding a cloud path to a storage credential; authorizes external tables/volumes there. → [`object-model-and-securables.md`](../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md)
- **External table** — UC table whose data lives at a user-specified LOCATION; DROP removes metadata only. → [`object-model-and-securables.md`](../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md)
### F 

- **File arrival trigger** — Lakeflow Jobs trigger that starts a run when new files land in a UC volume or external location. → [`lakeflow-jobs.md`](../01-databricks-fundamentals/orchestration/lakeflow-jobs.md)
- **File notification mode** — Auto Loader discovery using cloud events (or managed file events) instead of directory listing. → [`auto-loader.md`](../01-databricks-fundamentals/ingestion/auto-loader.md)
- **For each task** — Lakeflow Jobs control-flow task running a nested task per input item with concurrency; `{{input}}`. → [`lakeflow-jobs.md`](../01-databricks-fundamentals/orchestration/lakeflow-jobs.md)
- **foreachBatch** — Structured Streaming sink running arbitrary batch code (e.g., MERGE) on each micro-batch. → [`structured-streaming.md`](../01-databricks-fundamentals/streaming/structured-streaming.md)
- **Foreign catalog** — UC catalog mirroring an external database via a connection (Lakehouse Federation). → [`sharing-federation-and-clean-rooms.md`](../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md)
### G 

- **Git folders** — Workspace folders linked to Git (formerly Repos) supporting clone/branch/commit/push/pull/merge. → [`git-folders.md`](../01-databricks-fundamentals/devops/git-folders.md)
- **Governed tags** — Account-level tags with controlled keys/values and assignment permissions; drive ABAC policies. → [`row-filters-column-masks-and-abac.md`](../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md)
### I 

- **Idempotent** — Running an operation multiple times yields the same result as once — essential for safe retries. → [`01-what-is-data-engineering.md`](../00-foundations/01-what-is-data-engineering.md)
- **If/else condition task** — Lakeflow Jobs task that branches on a comparison of literals, parameters, or task values. → [`lakeflow-jobs.md`](../01-databricks-fundamentals/orchestration/lakeflow-jobs.md)
- **Ingestion gateway** — Lakeflow Connect component that continuously extracts DB snapshots and changes and stages them. → [`lakeflow-connect.md`](../01-databricks-fundamentals/ingestion/lakeflow-connect.md)
- **is_account_group_member()** — Function returning whether the querying user belongs to an account-level group; used in masks/filters. → [`row-filters-column-masks-and-abac.md`](../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md)
### J 

- **Jobs compute** — Classic cluster created for a job run and terminated after; lower DBU rate than all-purpose. → [`compute-options.md`](../01-databricks-fundamentals/platform/compute-options.md)
### L 

- **Lakeflow Jobs** — Databricks orchestrator (formerly Workflows): tasks, DAGs, triggers, parameters, retries, repair. → [`lakeflow-jobs.md`](../01-databricks-fundamentals/orchestration/lakeflow-jobs.md)
- **Lakehouse Federation** — Querying external databases in place through UC connections and foreign catalogs. → [`sharing-federation-and-clean-rooms.md`](../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md)
- **Liquid clustering** — Incremental, flexible clustering (`CLUSTER BY`, up to 4 keys) replacing partitioning/ZORDER for new tables. → [`table-layout-and-optimization.md`](../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md)
### M 

- **Managed table** — UC table whose storage lifecycle UC manages; DROP deletes data (UNDROP window); eligible for predictive optimization. → [`object-model-and-securables.md`](../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md)
- **Materialized view** — Persisted query result refreshed (incrementally when possible) to reflect source state. → [`lakeflow-declarative-pipelines.md`](../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md)
- **MERGE** — Upsert statement combining inserts, updates, and deletes against a target by key. → [`delta-lake-core.md`](../01-databricks-fundamentals/delta-lake/delta-lake-core.md)
- **Metric view** — UC object defining governed measures and dimensions in YAML, queried with `MEASURE()`. → [`medallion-and-dimensional-modeling.md`](../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md)
- **MODIFY privilege** — UC privilege to insert, update, delete, and merge data in a table. → [`privileges-and-access-control.md`](../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md)
### O 

- **OpenSharing (D2D / D2O)** — Open protocol (formerly Delta Sharing) for live sharing; Databricks-to-Databricks or Databricks-to-Open recipients. → [`sharing-federation-and-clean-rooms.md`](../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md)
- **OPTIMIZE** — Compacts small files and (with clustering) co-locates data; `FULL` re-clusters all data. → [`table-layout-and-optimization.md`](../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md)
- **Output modes** — Streaming sink semantics: append (final rows), update (changed rows), complete (whole result). → [`structured-streaming.md`](../01-databricks-fundamentals/streaming/structured-streaming.md)
### P 

- **Pandas UDF** — Vectorized UDF exchanging Arrow batches with Python; far faster than row-at-a-time UDFs. → [`udfs-and-functions.md`](../01-databricks-fundamentals/spark/udfs-and-functions.md)
- **Photon** — Databricks' vectorized C++ execution engine for SQL/DataFrame workloads. → [`spark-architecture.md`](../01-databricks-fundamentals/spark/spark-architecture.md)
- **Predictive optimization** — Automatic OPTIMIZE/VACUUM/ANALYZE for UC managed tables based on usage. → [`table-layout-and-optimization.md`](../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md)
- **Pseudonymization** — Replacing identifiers with consistent pseudonyms (salted hash, token); still personal data under GDPR. → [`data-privacy-pii-and-compliance.md`](../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md)
### Q 

- **Query profile** — Visual per-operator execution plan with time, rows, pruning, spill, and join types. → [`performance-tuning-and-spark-ui.md`](../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md)
### R 

- **read_files** — SQL table-valued function reading files with options; `STREAM read_files` for streaming tables. → [`copy-into-and-file-ingestion.md`](../01-databricks-fundamentals/ingestion/copy-into-and-file-ingestion.md)
- **Repair run** — Re-running only failed (and dependent) tasks of a job run, optionally with parameter overrides. → [`lakeflow-jobs.md`](../01-databricks-fundamentals/orchestration/lakeflow-jobs.md)
- **Rescued data column** — `_rescued_data` capturing values/columns that don't match the schema during Auto Loader ingestion. → [`auto-loader.md`](../01-databricks-fundamentals/ingestion/auto-loader.md)
- **Row filter** — SQL UDF attached to a table that decides per row whether the querying user can see it. → [`row-filters-column-masks-and-abac.md`](../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md)
- **Run-if conditions** — Task dependency semantics: ALL_SUCCESS, ALL_DONE, AT_LEAST_ONE_FAILED, NONE_FAILED, etc. → [`lakeflow-jobs.md`](../01-databricks-fundamentals/orchestration/lakeflow-jobs.md)
### S 

- **SCD Type 1 / Type 2** — Overwrite current value vs keep full history with validity ranges (`__START_AT`/`__END_AT`). → [`auto-cdc-and-scd.md`](../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md)
- **Schema enforcement / evolution** — Rejecting mismatched writes by default vs opting in to add new columns (`mergeSchema`). → [`delta-lake-core.md`](../01-databricks-fundamentals/delta-lake/delta-lake-core.md)
- **Serverless compute** — Databricks-managed compute that starts in seconds; billed by usage including infrastructure. → [`compute-options.md`](../01-databricks-fundamentals/platform/compute-options.md)
- **Service principal** — Non-human identity for jobs and CI/CD; use with OAuth M2M and `run_as`. → [`privileges-and-access-control.md`](../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md)
- **Shuffle** — Network redistribution of rows by key between stages; expensive. → [`07-distributed-computing-and-spark.md`](../00-foundations/07-distributed-computing-and-spark.md)
- **Skew** — Uneven key distribution making a few tasks far larger/slower than the median. → [`performance-tuning-and-spark-ui.md`](../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md)
- **Spill** — Data written to disk because it doesn't fit in execution memory. → [`performance-tuning-and-spark-ui.md`](../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md)
- **SQL warehouse** — Compute for SQL/BI; serverless, pro, or classic; sized by T-shirt size and scaled by clusters. → [`databricks-sql.md`](../01-databricks-fundamentals/platform/databricks-sql.md)
- **Storage credential** — UC object wrapping a cloud identity (IAM role / managed identity) used to access storage. → [`object-model-and-securables.md`](../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md)
- **Streaming table** — Pipeline/DBSQL table processed incrementally — each new input row processed once. → [`lakeflow-declarative-pipelines.md`](../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md)
- **System tables** — Databricks-provided tables in the `system` catalog for billing, audit, lineage, jobs, queries, compute. → [`system-tables.md`](../01-databricks-fundamentals/observability/system-tables.md)
### T 

- **Table update trigger** — Lakeflow Jobs trigger starting a run when specified UC tables are updated. → [`lakeflow-jobs.md`](../01-databricks-fundamentals/orchestration/lakeflow-jobs.md)
- **Task values** — Small values passed between job tasks via `dbutils.jobs.taskValues` and `{{tasks.<t>.values.<k>}}`. → [`lakeflow-jobs.md`](../01-databricks-fundamentals/orchestration/lakeflow-jobs.md)
- **Time travel** — Querying earlier table versions with `VERSION AS OF` / `TIMESTAMP AS OF` until VACUUM removes files. → [`delta-lake-core.md`](../01-databricks-fundamentals/delta-lake/delta-lake-core.md)
- **Tokenization** — Replacing values with tokens mapped in a restricted vault; reversible by authorized parties. → [`data-privacy-pii-and-compliance.md`](../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md)
### U 

- **UniForm** — Writes Iceberg metadata for Delta tables so Iceberg clients can read the same files. → [`change-data-feed-and-uniform.md`](../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md)
- **Unity Catalog ABAC** — Attribute-based policies applying row filters/column masks centrally by governed tags. → [`row-filters-column-masks-and-abac.md`](../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md)
- **USE CATALOG / USE SCHEMA** — Traversal privileges required to access anything inside a catalog/schema. → [`privileges-and-access-control.md`](../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md)
### V 

- **VACUUM** — Deletes data files no longer referenced within the retention period (default 7 days). → [`table-layout-and-optimization.md`](../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md)
- **VARIANT** — Binary semi-structured type queried with `v:path::type`, `variant_get`, `parse_json`. → [`semi-structured-variant-and-ai-functions.md`](../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md)
- **Volume** — UC securable for non-tabular files at `/Volumes/catalog/schema/volume/` (managed or external). → [`workspace-notebooks-and-volumes.md`](../01-databricks-fundamentals/platform/workspace-notebooks-and-volumes.md)
### W 

- **Watermark** — Event-time threshold bounding lateness and allowing streaming state to be finalized and dropped. → [`structured-streaming.md`](../01-databricks-fundamentals/streaming/structured-streaming.md)
- **Window function** — Computes a value per row over a related set of rows (PARTITION BY / ORDER BY / frame) without collapsing rows. → [`05-sql-for-data-engineering.md`](../00-foundations/05-sql-for-data-engineering.md)
### Z 

- **ZORDER** — Legacy multi-column co-location via OPTIMIZE; not combinable with liquid clustering. → [`table-layout-and-optimization.md`](../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md)

## Renamed products

| Current name | Formerly |
|---|---|
| Lakeflow Spark Declarative Pipelines | Delta Live Tables (DLT) |
| AUTO CDC | APPLY CHANGES INTO |
| Lakeflow Jobs | Databricks Workflows |
| Git folders | Repos |
| Declarative Automation Bundles | Databricks Asset Bundles (DABs) |
| OpenSharing | Delta Sharing |
| Standard / Dedicated access mode | Shared / Single user |
| Disk cache | Delta cache |
| Data quality monitoring | Lakehouse Monitoring |
| AI/BI dashboards · Genie Agents | Lakeview dashboards · Genie spaces |

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — The whole platform on one page — Data Intelligence Platform reference architecture (AWS)

![Databricks Data Intelligence Platform reference architecture on AWS: sources, ingest, transform, query/process, serve, analyse, integrate](../diagrams/assets/databricks-reference-architecture-aws.png)

*Source: [Databricks docs — Reference architecture (AWS)](https://docs.databricks.com/aws/en/lakehouse-architecture/reference). Local copy in this repo: [`diagrams/assets/databricks-reference-architecture-aws.png`](../diagrams/assets/databricks-reference-architecture-aws.png); official image: [link](https://docs.databricks.com/aws/en/assets/images/ref-arch-overview-aws-ac9ab19c5534d2f74eea7e38734be4cb.png).*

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

### Figure 2 — What a lakehouse is — Delta tables + Unity Catalog on cloud storage

![A diagram of the lakehouse architecture using Unity Catalog and delta tables](https://docs.databricks.com/aws/en/assets/images/lakehouse-diagram-865ba5c041f60df99ff6bee1ebaad26d.png)

*Source: [Databricks docs — lakehouse](https://docs.databricks.com/aws/en/lakehouse/)*

**How to read it, step by step**

1. **Bottom: cloud object storage** — cheap, durable, unlimited (S3). This is the *data lake* part.
2. **Delta Lake tables** on top of the files add warehouse features: ACID transactions, schema enforcement, time travel, MERGE/UPDATE/DELETE.
3. **Unity Catalog** above that governs every table, view, volume, function and model — permissions, lineage, audit, discovery.
4. **Top: workloads** — ETL, streaming, SQL/BI, data science/ML — all reading the *same* tables.

**What it means for you:** A lakehouse = *lake storage* + *warehouse reliability* + *one governance layer*. You stop keeping two copies of data (one in a lake for ML, one in a warehouse for BI).

**Exam angle:** Associate §1.1: the answer to *"benefit of a lakehouse"* is one copy of data in open formats serving BI **and** AI with unified governance.
<!-- visuals:end -->

<!-- plain:start -->
## Part 3 — Plain-English quick definitions (what it is / what it's for)

The same short definitions that appear in the *New words on this page* box at the top of every file.

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **ABAC** | Attribute-based access control — policies driven by tags (e.g. any column tagged `pii`). | Secure many tables at once by tagging instead of writing per-table rules. |
| **Access mode** | Cluster setting for who can use it and how it's secured: *Standard* (shared, multi-user) or *Dedicated* (one user/group). | Required for Unity Catalog security; decides which features and languages are allowed. |
| **Account / account console** | The top-level Databricks entity that owns workspaces, users and metastores. | Central admin: identity, billing, Unity Catalog metastores. |
| **ACID** | Atomic, Consistent, Isolated, Durable — guarantees that a write fully happens or not at all, and readers never see half-written data. | Reliable tables even with many writers and failures. |
| **AI Functions** | SQL functions that call large language models (e.g. `ai_query`, `ai_classify`, `ai_summarize`). | Enriching text data inside pipelines and queries. |
| **All-purpose compute** | A cluster you create and keep running for interactive work; many people can attach notebooks to it. | Exploring and developing. Too expensive for scheduled production jobs. |
| **AQE** | Adaptive Query Execution — Spark re-plans a query while it runs, using real data sizes. | Automatically fixes skewed joins, merges tiny partitions and switches to broadcast joins. |
| **Audit log** | Records of who did what and when (`system.access.audit`). | Security investigations and compliance. |
| **AUTO CDC / APPLY CHANGES** | Pipeline API that applies a CDC feed to a target table in the correct order (`SEQUENCE BY`). | Builds SCD Type 1 or Type 2 tables without hand-written MERGE logic. |
| **Auto Loader** | Databricks' incremental file ingester (`cloudFiles` source): finds and loads only new files from cloud storage. | Ingesting landing-zone files reliably at any scale, with schema inference and evolution. |
| **Auto-termination** | A setting that shuts a cluster down after N idle minutes. | Stops you paying for a cluster nobody is using. |
| **Autoscaling** | Letting compute add or remove workers automatically based on load. | Pay for big compute only when the work needs it. |
| **Broadcast join** | Sending a small table to every worker so a join needs no shuffle of the big table. | Makes joins of big-with-small tables much faster. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **CDC** | Change data capture — capturing inserts, updates and deletes from a source as a stream of change events. | Keeping a copy in sync without reloading everything. |
| **Change Data Feed (CDF)** | A Delta feature that records row-level inserts, updates and deletes for each table version. | Lets downstream jobs process only what changed instead of the whole table. |
| **Checkpoint** | A folder where a stream records which data it has processed and its state. | Lets a stream restart exactly where it stopped, without duplicates or gaps. |
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
| **Clean room** | A secure space where organizations run approved analysis on combined data without seeing each other's raw rows. | Privacy-safe collaboration (e.g. ad measurement). |
| **CLI / SDK / REST API** | Ways to control Databricks from code: command line tool, language libraries, HTTP endpoints. | Automation and integration with other systems. |
| **Cloud object storage** | Cheap, unlimited file storage in the cloud (Amazon S3 on AWS). | Where all your table data physically lives, in your own cloud account. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Compute plane** | Where the machines that process your data run — in your AWS account (classic) or Databricks' (serverless). | Separates processing (and data) from the management layer for security. |
| **Control plane** | The part of Databricks that runs in Databricks' own cloud account: web UI, job scheduler, notebooks storage, Unity Catalog service. | Manages and coordinates everything; your actual data is not processed here. |
| **COPY INTO** | A SQL command that loads files from a location into a table, skipping files already loaded. | Simple, idempotent batch file loads (thousands of files) without streaming. |
| **DAG** | Directed acyclic graph — boxes connected by one-way arrows with no loops. | Represents task dependencies in jobs, pipelines and Spark plans. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Data lake** | A big pile of raw files of any format in object storage. | Cheap storage for everything — but on its own lacks reliability and governance. |
| **Data skipping** | Using min/max statistics per file to avoid reading files that can't contain matching rows. | Makes filtered queries read far less data. |
| **Data warehouse** | A database built for fast analytics on clean, structured data. | Reliable BI reporting — but traditionally a separate, costly copy of the data. |
| **Databricks Runtime (DBR)** | The pre-built software image a cluster boots with: Spark, Delta Lake, Python, libraries, all versioned together. | Guarantees the same versions every run. Pick an LTS (long-term support) version for production. |
| **Databricks SQL** | Databricks' data-warehouse experience: SQL editor, warehouses, dashboards, alerts. | Analytics and BI directly on lakehouse tables. |
| **DataFrame** | A table-like object in code (rows and named columns) that Spark processes in parallel. | The main way to transform data in Python/Scala; same engine as SQL. |
| **DBU** | Databricks Unit — Databricks' billing unit of processing per hour; each compute type has its own DBU price. | Estimating and comparing cost: total cost = DBUs used × DBU price (+ the cloud VM cost on classic compute). |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Driver** | The "manager" machine in a cluster: runs your program and splits the work into tasks. | Coordinates the workers. If you pull too much data back to it (e.g. `collect()`), it runs out of memory. |
| **ETL / ELT** | Extract, Transform, Load — get data, clean/reshape it, store it (ELT = load first, transform inside the platform). | Turning raw data into usable tables. |
| **Expectation** | A data-quality rule on a pipeline dataset (e.g. `id IS NOT NULL`) with an action: warn, drop row, or fail. | Catching bad data automatically and measuring quality every run. |
| **External location** | A Unity Catalog object pairing a cloud storage path with a storage credential. | Controls who may read/write files or create tables at that path. |
| **External table** | A table whose files live at a path you control; dropping it keeps the files. | When data must stay in a specific location or be shared with other tools. |
| **Federation** | Querying data that lives in another system (Postgres, Snowflake, Glue) through Unity Catalog without copying it. | Quick access and governance over external data, no pipeline needed. |
| **Genie** | Ask-in-plain-English interface that writes SQL against curated tables. | Self-service answers for non-SQL users. |
| **Git folder** | A workspace folder linked to a Git repository (formerly Repos). | Version control, branches and pull requests for notebooks and code. |
| **Idempotent** | Safe to run more than once with the same result (no duplicates). | Retries and re-runs don't corrupt data. |
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Job compute** | A cluster created for one job run and destroyed when it ends. | Running scheduled production work at a lower price than all-purpose compute. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **Kafka / Kinesis** | Message streaming services that carry real-time events. | Common streaming sources for Structured Streaming. |
| **Lakeflow Connect** | Managed connectors that ingest from SaaS apps (Salesforce, Workday…) and databases (SQL Server, Postgres…). | No-code/low-code ingestion with incremental loads handled for you. |
| **Lakeflow Jobs** | Databricks' orchestrator (formerly Workflows): runs tasks on a schedule or trigger, in dependency order, with retries and alerts. | Automating production pipelines. |
| **Lakehouse** | Data-lake storage + warehouse reliability (via Delta Lake) + one governance layer (Unity Catalog). | One copy of data serving BI, data engineering and AI together. |
| **Lazy evaluation / action** | Spark only builds a plan for transformations; real work happens when an *action* (`count`, `write`, `collect`) asks for a result. | Lets Spark optimize the whole plan before running it. |
| **Lineage** | An automatic record of which tables, columns, jobs and notebooks data flowed through. | Impact analysis, debugging bad data, compliance audits. |
| **Liquid clustering** | Delta's way of physically grouping rows with similar key values, adjustable at any time. | Lets queries skip files that can't match a filter — replaces partitioning and Z-ORDER for most tables. |
| **Managed table** | A table whose files Unity Catalog stores and manages; dropping it deletes the data. | Simplest option; gets predictive optimization and other automatic features. |
| **Materialized view** | A table that stores the result of a query and is refreshed (incrementally when possible) as sources change. | Pre-computed joins/aggregates that stay correct, even after upstream updates or deletes. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **MERGE** | SQL upsert: update matching rows, insert new ones (and optionally delete) in one atomic command. | Applying changes or deduplicating into a target table. |
| **Metastore** | The top-level Unity Catalog container for one region; holds catalogs. | Workspaces in a region attach to it so they share the same governed data. |
| **Metric view** | A Unity Catalog object defining business metrics (measures and dimensions) once. | Consistent numbers across dashboards, Genie and SQL. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
| **Node** | One machine (virtual server) in a cluster. | Cluster size is counted in nodes; bigger or more nodes = more power and more cost. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **OOM** | Out of memory — a machine needed more RAM than it had and the process failed. | A common failure; fix by processing less data per machine, avoiding `collect()`, or bigger machines. |
| **OpenSharing (Delta Sharing)** | An open protocol for sharing live tables with other organizations without copying them. | Partners read current data directly; you can revoke access any time. |
| **OPTIMIZE** | A command that compacts many small files into fewer large ones (and applies clustering). | Faster reads; fixes the "small files problem". |
| **Output mode** | What a streaming query writes each batch: append (new rows), update (changed rows), complete (everything). | Must match the query type and sink. |
| **Parquet** | A columnar file format (stores data column by column, compressed). | Fast analytics — queries read only the columns they need. Delta tables are made of Parquet files. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Photon** | Databricks' fast query engine written in C++ that runs SQL and DataFrame work. | Makes queries several times faster; usually lowers total cost even though its DBU rate is higher. |
| **PII** | Personally identifiable information (names, emails, IDs). | Must be protected and deletable on request (GDPR/CCPA). |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Pool** | A set of idle, pre-started machines kept ready. | Clusters that draw from a pool start much faster. |
| **Predictive optimization** | Databricks automatically running OPTIMIZE, VACUUM and statistics collection on Unity Catalog managed tables. | No maintenance jobs to schedule; tables stay fast and cheap. |
| **Principal / service principal** | A principal is any identity (user, group, service principal). A service principal is a non-human identity for automation. | Production jobs should run as a service principal, not a person. |
| **Privilege / GRANT** | A permission (e.g. `SELECT`, `MODIFY`, `USE CATALOG`) given to a user, group or service principal with `GRANT`. | Controls who can see or change which data. |
| **Query profile** | A visual breakdown of how a SQL query ran: operators, time, rows, spill. | Finding why a SQL query is slow. |
| **Repair run** | Re-running only the failed tasks of a job run (and their dependents). | Recover quickly without redoing successful work. |
| **Row filter / column mask** | Functions attached to a table that hide rows or mask column values depending on who is querying. | Fine-grained security (e.g. each region sees only its rows; only HR sees salaries). |
| **SCD Type 1 / Type 2** | Slowly changing dimension: Type 1 overwrites old values; Type 2 keeps history with start/end dates per version. | Type 1 for "current state"; Type 2 when you must know what a value was at a past time. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Schema evolution** | Allowing a table's columns to change (e.g. new columns) when new data arrives. | Ingestion keeps working when sources add fields. |
| **Secret** | A securely stored value (password, token) read in code with `dbutils.secrets.get`. | Keeps credentials out of code and logs. |
| **Securable** | Any object you can grant permissions on (catalog, schema, table, volume, function…). | The things access control applies to. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Skew** | When one key/partition has far more data than the others, so one task runs much longer. | Explains "99% done, one task still running". Fixed with AQE skew handling, salting or broadcasting. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Spark UI** | The web pages showing what Spark did: jobs, stages, tasks, memory, shuffles. | Diagnosing slow or failing jobs (skew, spill, OOM). |
| **Spill** | When data doesn't fit in memory and Spark writes it temporarily to disk. | A sign of too-large partitions or skew; slows queries down. |
| **SQL warehouse** | Compute built specifically for SQL queries and BI dashboards. | Serving analysts and BI tools fast and cheaply, with automatic scaling for many users. |
| **State / stateful** | Information a stream must remember between batches (running counts, open windows, dedup keys). | Enables aggregations and joins on streams; must be bounded with watermarks. |
| **Storage credential** | A Unity Catalog object wrapping an AWS IAM role that can access S3. | Lets Databricks reach your storage without users ever seeing cloud keys. |
| **Streaming table** | A Delta table fed by a stream; each run processes only new input rows. | Incremental ingestion (append-only or CDC) with exactly-once guarantees. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **System tables** | Read-only tables in the `system` catalog with Databricks' own operational data: billing, audit, lineage, job runs, queries. | Cost analysis, monitoring and auditing with plain SQL. |
| **Target (bundle)** | A named deployment environment in a bundle (dev, staging, prod) with its own workspace and variables. | Promoting the same code through environments. |
| **Three-level namespace** | Naming every table as `catalog.schema.table`. | Unambiguous references and permission inheritance. |
| **Time travel** | Querying a table as it was at an earlier version or timestamp. | Auditing, reproducing reports, recovering from mistakes (with RESTORE). |
| **Transaction log** | The `_delta_log` folder of JSON/checkpoint files recording every change to a Delta table. | The source of truth for which files make up each table version — enables ACID and time travel. |
| **UDF** | User-defined function — your own function callable in SQL or DataFrames. | Custom logic Spark doesn't have built in (prefer built-ins when possible — they're faster). |
| **Unit test** | Small automated tests of individual functions. | Catch bugs before they reach production. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **VACUUM** | A command that deletes data files no longer referenced by the table (older than the retention period, 7 days by default). | Saves storage cost and physically removes deleted data (privacy) — but limits time travel. |
| **VARIANT** | A column type that stores semi-structured JSON efficiently. | Ingest JSON with changing shape without breaking the schema; query fields with `:` paths. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **Watermark** | A moving cut-off (latest event time minus a delay) after which late data is ignored. | Bounds the memory streaming aggregations and joins need. |
| **Worker / executor** | The "worker" machines/processes that actually process chunks of data in parallel. | More workers = more data processed at the same time. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
<!-- plain:end -->
