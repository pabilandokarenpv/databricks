# Professional Full Mock Exam 2 — Questions (60)

> **Do not open the answer key until you've answered every question.** Time yourself: **120 minutes**, no notes. See [index.md](index.md).

Section mix (matches official weighting):

| Section | Weight | Questions |
|---|---|---|
| [1. Developing Code for Data Processing using Python and SQL](../../domain-1-code-development-python-sql/README.md) | 23% | 14 |
| [2. Data Ingestion & Acquisition](../../domain-2-data-ingestion-and-acquisition/README.md) | 12% | 7 |
| [3. Data Manipulation](../../domain-3-data-manipulation/README.md) | 12% | 7 |
| [4. Monitoring and Alerting](../../domain-4-monitoring-and-alerting/README.md) | 10% | 6 |
| [5. Cost & Performance Optimization](../../domain-5-cost-and-performance-optimization/README.md) | 15% | 9 |
| [6. Ensuring Data Security and Compliance](../../domain-6-data-security-and-compliance/README.md) | 8% | 5 |
| [7. Data Governance](../../domain-7-data-governance/README.md) | 5% | 3 |
| [8. Debugging and Deploying](../../domain-8-debugging-and-deploying/README.md) | 10% | 6 |
| [9. Data Modeling](../../domain-9-data-modeling/README.md) | 5% | 3 |
| **Total** | **100%** | **60** |

Sections are interleaved as on the real exam. Every question has exactly one best answer.

---

## Question 1

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A bundle-based project must deploy the same pipeline to three regions, each with a different catalog and schedule, while code stays identical. Where should region-specific settings live?

A) In `if` statements inside pipeline code
B) In separate branches per region
C) In manual UI edits after deployment
D) In bundle targets (one per region/environment) with variables and resource overrides

---

## Question 2

*(Section 5: Cost & Performance Optimization (15%))*

Which conditions are required to use `CLUSTER BY AUTO`?

A) A partitioned table
B) An external table with ZORDER
C) A Unity Catalog managed table with predictive optimization enabled
D) Any table in hive_metastore

---

## Question 3

*(Section 2: Data Ingestion & Acquisition (12%))*

A Google Cloud team publishes events to Pub/Sub. Which approach ingests them into Delta with Structured Streaming?

A) `spark.readStream.format('pubsub')` with subscription/topic/project options and credentials, writing to Delta with a checkpoint
B) Auto Loader with `cloudFiles.format='pubsub'`
C) COPY INTO from the topic
D) Lakehouse Federation to Pub/Sub

---

## Question 4

*(Section 3: Data Manipulation (12%))*

Which SQL computes a 7-day moving sum of revenue per store using calendar days, correctly handling missing days?

A) `SUM(revenue) GROUP BY store_id`
B) `SUM(revenue) OVER (ORDER BY d)`
C) `SUM(revenue) OVER (PARTITION BY store_id ORDER BY d RANGE BETWEEN INTERVAL 6 DAYS PRECEDING AND CURRENT ROW)` (with d as DATE)
D) `SUM(revenue) OVER (PARTITION BY store_id ORDER BY d ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)`

---

## Question 5

*(Section 4: Monitoring and Alerting (10%))*

Which query source shows the DBU consumption of serverless SQL warehouses by warehouse ID?

A) `system.lakeflow.jobs`
B) `system.access.column_lineage`
C) Notebook revision history
D) `system.billing.usage` filtered on SQL SKUs with `usage_metadata.warehouse_id`

---

## Question 6

*(Section 8: Debugging and Deploying (10%))*

Which tool should be used first to find which operator in a slow serverless notebook SQL cell is consuming the most time?

A) The Git folder dialog
B) Cluster init script logs
C) system.billing.list_prices
D) The query profile for that statement

---

## Question 7

*(Section 6: Ensuring Data Security and Compliance (8%))*

Report consumers should view a production dashboard and its results, but not edit it or run underlying jobs. Which permissions model fits?

A) Workspace admin
B) MODIFY on gold tables
C) CAN MANAGE on the dashboard
D) Grant CAN VIEW on the dashboard (and SELECT only on the gold data it uses, or rely on embedded credentials) — no CAN MANAGE or job run rights

---

## Question 8

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A declarative pipeline fails at startup: `ModuleNotFoundError: No module named 'acme_rules'`. The package is built as a wheel by the bundle. What should be checked first?

A) That the target table is managed
B) That the pipeline is in continuous mode
C) That Photon is enabled
D) That the pipeline's environment dependencies include the built wheel path produced by the bundle artifact

---

## Question 9

*(Section 5: Cost & Performance Optimization (15%))*

After changing liquid clustering keys with `ALTER TABLE ... CLUSTER BY (new_col)`, the team wants existing data re-clustered by the new key now. Which command?

A) `OPTIMIZE table FULL`
B) `REORG TABLE table APPLY (PURGE)`
C) `OPTIMIZE table ZORDER BY (new_col)`
D) `VACUUM table`

---

## Question 10

*(Section 7: Data Governance (5%))*

Which query finds all columns tagged `pii` across catalogs for a governance review?

A) `SHOW TABLES IN system`
B) `SELECT * FROM system.information_schema.column_tags WHERE tag_name = 'pii'`
C) `DESCRIBE HISTORY system.access.audit`
D) `SELECT * FROM system.billing.usage WHERE tag = 'pii'`

---

## Question 11

*(Section 9: Data Modeling (5%))*

A team stores Iceberg tables for multi-engine access and must design a layout for daily-ingested events queried by date and tenant. Which design fits?

A) No partitioning and no compaction
B) Iceberg partition transform on event time (e.g., `days(event_ts)`) plus sort/clustering by tenant, with regular compaction
C) Partition by tenant and event_ts to the second
D) Partition by a random UUID

---

## Question 12

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A team's row-at-a-time Python UDF computing a haversine distance is slow. The formula can be written using built-in math functions. What's the best optimization?

A) Cache the input
B) Increase executors
C) Rewrite using built-in SQL/DataFrame functions (sin, cos, atan2, etc.) or a SQL UDF so it runs in the engine (Photon-capable)
D) Convert it to an iterator pandas UDF that loads a model

---

## Question 13

*(Section 2: Data Ingestion & Acquisition (12%))*

A Debezium Kafka topic contains envelopes with `before`, `after`, `op`, and `source.lsn`. Which mapping to AUTO CDC is correct?

A) Columns from `before.*`, sequence by Kafka offset only
B) Sequence by `current_timestamp()`
C) Columns from `after.*`, keys from the primary key, `SEQUENCE BY source.lsn`, `APPLY AS DELETE WHEN op = 'd'`
D) Ignore `op` and append all events

---

## Question 14

*(Section 3: Data Manipulation (12%))*

A join between `orders` and `customers` duplicates order rows unexpectedly. What's the most likely cause?

A) The join was a left join
B) `customers` has multiple rows per join key (fan-out); de-duplicate or join to the correct grain
C) Broadcast join was used
D) AQE is enabled

---

## Question 15

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A pipeline's bronze streaming table ingests from a source that only retains files for 7 days. An engineer accidentally triggers a full refresh. What risk does this create and how can it be prevented?

A) The table is recomputed from the source, losing data older than 7 days; set `pipelines.reset.allowed = false` on that table
B) Full refresh converts the table to a view
C) Full refresh deletes the source files; use COPY INTO instead
D) No risk — full refresh only recomputes gold

---

## Question 16

*(Section 4: Monitoring and Alerting (10%))*

An incident review requires identifying who deleted a production job last Tuesday. Which source contains this?

A) `system.lakeflow.job_run_timeline`
B) `system.billing.usage`
C) The Spark UI
D) `system.access.audit` (jobs service delete events with user identity)

---

## Question 17

*(Section 8: Debugging and Deploying (10%))*

A job run failed; the engineer fixed the notebook code in Git. With the job using a Git source on `main`, what's the effect of repairing the run?

A) The repaired tasks run using the job's configured Git source (latest main), picking up the fix
B) Repair always reuses the exact code from the original attempt
C) Repair requires a new job
D) Repair runs only SQL tasks

---

## Question 18

*(Section 5: Cost & Performance Optimization (15%))*

Which workload benefits LEAST from deletion vectors?

A) A table with frequent small MERGE updates
B) A table with frequent GDPR row deletes
C) A CDC target receiving updates
D) An append-only table that is never updated or deleted

---

## Question 19

*(Section 6: Ensuring Data Security and Compliance (8%))*

Why is an unsalted SHA-256 hash of phone numbers a weak pseudonymization technique?

A) Hashing changes the number of rows
B) SHA-256 is reversible
C) Phone numbers have low entropy, so attackers can hash all possible numbers and reverse lookups (dictionary attack); adding a secret salt/key mitigates this
D) Hashes can't be used as join keys

---

## Question 20

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

In development, an engineer iterates on a pipeline and wants fast restarts without automatic retries masking errors. Which pipeline setting fits?

A) Continuous mode
B) Production mode
C) Full refresh on every update
D) Development mode

---

## Question 21

*(Section 2: Data Ingestion & Acquisition (12%))*

Which statement about Lakeflow Connect ingestion pipeline schedules is correct?

A) Faster schedules reduce source load
B) The gateway runs only when the pipeline runs
C) Schedules don't apply to managed connectors
D) The pipeline's schedule controls how frequently staged changes are applied to target tables, balancing freshness and cost

---

## Question 22

*(Section 3: Data Manipulation (12%))*

Which function returns the inferred schema of a VARIANT value, useful for exploring evolving payloads?

A) `typeof(v)` only
B) `schema_of_json(v)`
C) `describe(v)`
D) `schema_of_variant(v)`

---

## Question 23

*(Section 5: Cost & Performance Optimization (15%))*

Which statement about predictive optimization's operations history is correct?

A) History is stored in each table's widget
B) It only logs failures to the driver
C) Operations performed automatically (e.g., OPTIMIZE, VACUUM) are recorded in a system table for observability
D) There's no way to see what it did

---

## Question 24

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

An orchestration needs: run a validation; if a task value `mode` equals `full`, run a full reload task; otherwise run an incremental task; afterwards always run a notification task. How should this be modeled?

A) validation → If/else (`{{tasks.validation.values.mode}} == full`) → full_reload (true) / incremental (false) → notify with run-if ALL_DONE depending on both branches
B) A For each over ['full','incremental']
C) A single notebook with try/except
D) Two separate jobs

---

## Question 25

*(Section 4: Monitoring and Alerting (10%))*

Which event types in a pipeline event log are most useful for tracking per-flow row counts, backlog, and data quality?

A) `user_action`
B) `cluster_resources`
C) `create_update`
D) `flow_progress`

---

## Question 26

*(Section 8: Debugging and Deploying (10%))*

Which command shows the resources a bundle deployed to a target and their workspace URLs, useful for verifying a deployment?

A) `databricks fs ls`
B) `databricks bundle destroy -t <target>`
C) `databricks bundle summary -t <target>`
D) `databricks jobs reset`

---

## Question 27

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A For each task iterates over 200 partitions; one iteration fails due to bad data in that partition. What's the recovery path after fixing the data?

A) Delete the For each task
B) Repair the run to re-execute the failed iteration (and dependents) instead of all 200
C) Increase concurrency to 200
D) Re-run the entire job

---

## Question 28

*(Section 2: Data Ingestion & Acquisition (12%))*

A provider shares a table with a Databricks recipient via D2D. The recipient wants to grant access to their own analysts. What do they do?

A) Ask the provider to add each analyst as a recipient
B) Use a token file
C) Copy the data into a new table
D) Create a catalog from the share in their metastore and grant UC privileges on it to their analysts

---

## Question 29

*(Section 3: Data Manipulation (12%))*

A bronze table stores large JSON payloads as STRING, and analysts frequently extract 5 fields. Queries are slow. Which change will help most?

A) Add more `get_json_object` calls
B) Store payloads as CSV
C) Increase driver memory
D) Convert the column to VARIANT (parse once) and/or promote frequently used fields to typed silver columns

---

## Question 30

*(Section 5: Cost & Performance Optimization (15%))*

A gold MERGE using CDF must apply only the latest change per key in each micro-batch, ignoring pre-images. Which processing is correct?

A) MERGE all change rows directly
B) Filter out `update_preimage`, then keep the latest row per key by `_commit_version` (window) before MERGE (deleting on `delete`)
C) Sort by `_change_type` alphabetically
D) Use only `insert` rows

---

## Question 31

*(Section 6: Ensuring Data Security and Compliance (8%))*

Which is the best example of suppression?

A) Masking phone digits at query time
B) Hashing email addresses
C) Removing the `national_id` column entirely from a published dataset
D) Replacing ages with age bands

---

## Question 32

*(Section 7: Data Governance (5%))*

A data owner wants an entire team to manage grants on `prod.marketing` objects without making any individual the owner. What should they do?

A) Share the owner's password
B) Grant ALL PRIVILEGES on the metastore
C) Set the schema owner to the team's group (or grant MANAGE to the group)
D) Make the senior engineer the owner

---

## Question 33

*(Section 9: Data Modeling (5%))*

Which benefit do Unity Catalog metric views provide over defining KPIs separately in each BI tool?

A) They run without compute
B) They store pre-aggregated data for every grain
C) They replace the need for fact tables
D) A single governed definition of measures and dimensions reused consistently by dashboards, SQL (MEASURE()), and Genie

---

## Question 34

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A latency-critical hourly job on serverless must finish within 5 minutes, and startup delays have caused SLA misses. Cost is secondary. Which setting should be chosen?

A) High-memory option
B) Disable retries
C) Performance-optimized mode for serverless jobs
D) Standard mode

---

## Question 35

*(Section 4: Monitoring and Alerting (10%))*

A chat-ops bot must cancel a runaway job run when an engineer types a command. Which API capability is used?

A) `jobs/reset`
B) `pipelines/updates`
C) Jobs API `runs/cancel` (or CLI `databricks jobs cancel-run`)
D) `runs/repair`

---

## Question 36

*(Section 8: Debugging and Deploying (10%))*

A team wants the prod deployment to fail if someone tries to use `--compute-id` to override job clusters with an interactive cluster. Which configuration supports this guard?

A) Adding more variables
B) Disabling Git folders
C) `mode: production` on the prod target, which disallows development-only overrides
D) `mode: development`

---

## Question 37

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

Change events for the same key can share the same timestamp, making ordering ambiguous. How should SEQUENCE BY be configured in AUTO CDC?

A) Omit SEQUENCE BY
B) Use a struct of columns (e.g., `STRUCT(event_ts, lsn)`) so ties are broken deterministically
C) Sequence by ingestion time
D) Use only the timestamp and accept random order

---

## Question 38

*(Section 5: Cost & Performance Optimization (15%))*

A query profile shows most time in 'Scan' with large bytes read, while the query filters on `customer_id`, which is a liquid clustering key. Files pruned are low. What should be checked?

A) Whether Photon is disabled
B) Whether the table has comments
C) Whether the warehouse is serverless
D) Whether the table has been clustered (OPTIMIZE/predictive optimization run) since keys were set — newly written data may still be unclustered

---

## Question 39

*(Section 2: Data Ingestion & Acquisition (12%))*

Which assets can be shared via OpenSharing Databricks-to-Databricks but not via Databricks-to-Open?

A) Partition-filtered tables
B) Table history
C) Notebooks, volumes, and models
D) Delta tables

---

## Question 40

*(Section 3: Data Manipulation (12%))*

An enrichment step must translate product reviews to English inside a pipeline using a built-in AI function. Which is most direct?

A) `ai_translate(text, 'en')`
B) `ai_classify(text, array('en'))`
C) `translate(text, 'abc', 'xyz')`
D) `ai_mask(text, array('language'))`

---

## Question 41

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A downstream pipeline needs to consume incremental changes from an AUTO CDC SCD Type 1 target that receives updates and deletes. What should it read?

A) The source table only
B) The target's Change Data Feed (or use a materialized view downstream), since a plain streaming read fails on non-append changes
C) A plain `STREAM(target)`
D) The event log

---

## Question 42

*(Section 6: Ensuring Data Security and Compliance (8%))*

Data classification has tagged thousands of columns with governed tags. A new table created tomorrow contains a column tagged `pii=email`. With a catalog-level ABAC mask policy for that tag already in place, what happens?

A) The table owner must attach a mask manually
B) The table becomes unreadable
C) The column is dropped
D) The policy automatically applies to the new column; no per-table action is needed

---

## Question 43

*(Section 5: Cost & Performance Optimization (15%))*

Which query profile signal indicates benefit from the disk cache on repeated dashboard queries?

A) A high percentage of bytes read from cache on subsequent runs
B) Many files pruned
C) SortMergeJoin operators
D) Large Exchange sizes

---

## Question 44

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

Which combination guarantees exactly-once results from a Kafka source into a Delta table using Structured Streaming?

A) Replayable source offsets + a checkpoint + Delta's idempotent transactional sink
B) foreachBatch writing to JDBC without keys
C) Complete output mode
D) At-least-once Kafka consumer group commits only

---

## Question 45

*(Section 4: Monitoring and Alerting (10%))*

Which notification should be configured to warn when a job run is taking unusually long, before it fails?

A) On-success notification
B) A Git webhook
C) On-start notification
D) A duration warning threshold notification on the job

---

## Question 46

*(Section 8: Debugging and Deploying (10%))*

A CI workflow must update a production Git folder to the latest commit on main after merge (for jobs that run from that folder). Which command fits?

A) `databricks repos update <repo-path-or-id> --branch main` executed by the CI service principal
B) `git push` from the workspace
C) `databricks bundle destroy`
D) `databricks clusters restart`

---

## Question 47

*(Section 2: Data Ingestion & Acquisition (12%))*

A connection for Lakehouse Federation to SQL Server is created by an admin. Which principle about credentials applies?

A) Credentials are stored with the connection; users query foreign catalogs under UC permissions without seeing the credentials
B) Federation doesn't need credentials
C) Credentials are stored in notebook widgets
D) Each user must enter the SQL Server password in queries

---

## Question 48

*(Section 3: Data Manipulation (12%))*

A pipeline team wants an update to fail if more than zero rows violate `amount >= 0`, but a different rule (`country IS NOT NULL`) should only be monitored. Which declarations are correct?

A) Both warn-only
B) Both with DROP ROW
C) `EXPECT (amount >= 0) ON VIOLATION FAIL UPDATE` and `EXPECT (country IS NOT NULL)`
D) `EXPECT (amount >= 0)` and `EXPECT (country IS NOT NULL) ON VIOLATION FAIL UPDATE`

---

## Question 49

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A stream-static join enriches orders (stream) with a `products` Delta table (static) that's updated daily. Which statement is true?

A) The static table is snapshotted once at stream start forever
B) Stream-static joins aren't supported
C) Each micro-batch joins against the latest version of `products` at that batch; past results aren't retroactively updated
D) The join requires watermarks on both sides

---

## Question 50

*(Section 5: Cost & Performance Optimization (15%))*

A nightly batch has a 6-hour window and the business wants to minimize cost. Which serverless job setting fits?

A) Standard (cost-optimized) performance mode
B) Performance-optimized mode
C) High-memory mode
D) Continuous trigger

---

## Question 51

*(Section 7: Data Governance (5%))*

Which feature automatically captures column-level lineage for queries on Unity Catalog tables across notebooks, jobs, and pipelines?

A) Spark UI Storage tab
B) Unity Catalog lineage (visible in Catalog Explorer and system lineage tables)
C) Bundle summaries
D) Git folders

---

## Question 52

*(Section 9: Data Modeling (5%))*

A dimensional model needs a customer dimension that preserves history of segment changes for point-in-time analysis. Which modeling and implementation choice fits on Databricks?

A) An SCD Type 1 dimension
B) An SCD Type 2 dimension built with AUTO CDC (STORED AS SCD TYPE 2), joined to facts on key and validity range
C) A materialized view with only current values
D) A view over the latest snapshot

---

## Question 53

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

Which output mode should be used to write a streaming aggregation into a Delta table using `toTable` without foreachBatch, emitting only finalized windows?

A) Append mode with a watermark
B) Complete mode with a watermark
C) Update mode
D) No output mode can

---

## Question 54

*(Section 6: Ensuring Data Security and Compliance (8%))*

A customer's data must be erased from a table that is also the source of a shallow clone used by QA and a deep clone used as a backup. What must be considered?

A) Delete in the source table and also in the deep-clone backup (which has its own files); after source VACUUM, the shallow clone (which references source files) no longer exposes the purged files, but QA's clone state should be refreshed
B) Deleting in the source automatically deletes from all clones
C) Clones are unaffected and don't need consideration
D) Only shallow clones need deletes

---

## Question 55

*(Section 4: Monitoring and Alerting (10%))*

A data platform wants alerts when serverless SQL warehouse queries start queueing heavily during business hours. Which data source supports building this alert?

A) Notebook widgets
B) OpenSharing recipient logs
C) Pipeline event logs
D) SQL warehouse system tables/query history (e.g., queued time in `system.query.history`, warehouse events)

---

## Question 56

*(Section 8: Debugging and Deploying (10%))*

Which system table helps correlate a job's slow run with the compute configuration used at the time?

A) `information_schema.views`
B) `system.access.audit` only
C) `system.billing.list_prices`
D) `system.compute.clusters` joined with `system.lakeflow.job_run_timeline` (via compute IDs)

---

## Question 57

*(Section 2: Data Ingestion & Acquisition (12%))*

A team ingests Parquet files written by an upstream Spark job. Occasionally upstream rewrites (overwrites) a file at the same path with corrected content. With default Auto Loader settings, what happens?

A) Overwritten files aren't reprocessed by default; enable `cloudFiles.allowOverwrites` if reprocessing is desired (with duplicate-handling downstream)
B) The stream fails
C) Auto Loader deletes overwritten files
D) Auto Loader always reprocesses overwritten files

---

## Question 58

*(Section 3: Data Manipulation (12%))*

Which approach efficiently computes exact distinct users per day over 30 billion events when exactness is required by audit?

A) collect_set(user_id) per day on the driver
B) approx_count_distinct
C) Pre-aggregate distinct (day, user_id) pairs incrementally (e.g., MV or streaming dedupe per day), then count per day
D) Cross join users and days

---

## Question 59

*(Section 5: Cost & Performance Optimization (15%))*

A large table is partitioned by `country` (12 values) and frequently filtered by `customer_id` within a country. On a legacy runtime where liquid clustering isn't an option, what improves skipping within partitions?

A) `OPTIMIZE ... ZORDER BY (customer_id)`
B) Disable statistics
C) VACUUM
D) Partition additionally by customer_id

---

## Question 60

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

Which practice best enables unit testing of PySpark transformations?

A) Test only by running notebooks on production data
B) Write transformations as pure functions taking and returning DataFrames, chain them with `DataFrame.transform`, and test each with small in-memory inputs
C) Embed reads and writes inside every transformation
D) Use global variables for configuration

---

<!-- visuals:start -->
---

## Visual review — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — The whole platform on one page — Data Intelligence Platform reference architecture (AWS)

![Databricks Data Intelligence Platform reference architecture on AWS: sources, ingest, transform, query/process, serve, analyse, integrate](../../../../diagrams/assets/databricks-reference-architecture-aws.png)

*Source: [Databricks docs — Reference architecture (AWS)](https://docs.databricks.com/aws/en/lakehouse-architecture/reference). Local copy in this repo: [`diagrams/assets/databricks-reference-architecture-aws.png`](../../../../diagrams/assets/databricks-reference-architecture-aws.png); official image: [link](https://docs.databricks.com/aws/en/assets/images/ref-arch-overview-aws-ac9ab19c5534d2f74eea7e38734be4cb.png).*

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

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Target (bundle)** | A named deployment environment in a bundle (dev, staging, prod) with its own workspace and variables. | Promoting the same code through environments. |
| **External table** | A table whose files live at a path you control; dropping it keeps the files. | When data must stay in a specific location or be shared with other tools. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Managed table** | A table whose files Unity Catalog stores and manages; dropping it deletes the data. | Simplest option; gets predictive optimization and other automatic features. |
| **Predictive optimization** | Databricks automatically running OPTIMIZE, VACUUM and statistics collection on Unity Catalog managed tables. | No maintenance jobs to schedule; tables stay fast and cheap. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
<!-- terms:end -->
