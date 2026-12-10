# Professional Full Mock Exam 1 — Questions (60)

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

A bundle project must share one transformation library across a job, a declarative pipeline, and unit tests. Which layout is most aligned with best practices?

A) Separate repositories for the job, pipeline, and tests with copied code
B) Notebooks only, each with duplicated helper cells
C) All code inside `databricks.yml` as inline strings
D) `src/<package>/` with pure functions packaged as a wheel (artifacts), pipelines in `src/pipelines/`, resources in `resources/*.yml`, tests in `tests/`, one `databricks.yml` at the root

---

## Question 2

*(Section 5: Cost & Performance Optimization (15%))*

Which statement explains why UC managed tables reduce maintenance overhead compared with external tables?

A) Managed tables don't store data in files
B) Managed tables are eligible for predictive optimization (automatic OPTIMIZE/VACUUM/ANALYZE) and automatic liquid clustering, removing manual maintenance jobs
C) External tables can't be queried by SQL warehouses
D) Managed tables never need compaction

---

## Question 3

*(Section 2: Data Ingestion & Acquisition (12%))*

Clickstream arrives on Amazon Kinesis. The team needs a bronze Delta table with exactly-once ingestion and the ability to restart from where it stopped. What is required?

A) A managed SaaS connector
B) Lakehouse Federation
C) COPY INTO from Kinesis
D) A Structured Streaming Kinesis source with a dedicated checkpoint location, writing to Delta

---

## Question 4

*(Section 3: Data Manipulation (12%))*

Which SQL returns each customer's three most recent orders, keeping ties at the same timestamp both included?

A) `GROUP BY customer_id LIMIT 3`
B) `QUALIFY dense_rank() OVER (PARTITION BY customer_id ORDER BY order_ts DESC) <= 3`
C) `WHERE rank() <= 3`
D) `QUALIFY row_number() OVER (ORDER BY order_ts DESC) <= 3`

---

## Question 5

*(Section 4: Monitoring and Alerting (10%))*

Which system table answers 'Which jobs had the highest failure rate in the last 30 days across all workspaces?'

A) `system.billing.list_prices`
B) `system.information_schema.tables`
C) `system.compute.node_types`
D) `system.lakeflow.job_run_timeline`

---

## Question 6

*(Section 8: Debugging and Deploying (10%))*

A job fails at cluster startup with `Init script failure: /Volumes/.../install_drivers.sh exited with code 1`. Where is the detailed error output?

A) Spark UI SQL tab
B) Pipeline event log
C) Query profile
D) Init script logs (cluster log delivery / cluster event details)

---

## Question 7

*(Section 6: Ensuring Data Security and Compliance (8%))*

Which set of privileges follows least privilege for an ingestion service principal that reads raw files from external location `loc_raw` and writes bronze tables in `prod.bronze`?

A) MODIFY on the entire `prod` catalog
B) READ FILES on `loc_raw`; USE CATALOG prod; USE SCHEMA, SELECT, MODIFY on `prod.bronze` (plus CREATE TABLE if it creates tables)
C) ALL PRIVILEGES on the metastore
D) Workspace admin

---

## Question 8

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A job that runs on serverless succeeds in dev but fails in prod with `ImportError: cannot import name 'X' from 'libY'`. Dev's environment pins `libY==2.4`; prod's task environment lists `libY` unpinned and resolved to 3.0. What's the root cause and fix?

A) Prod has fewer workers; scale up
B) Prod's catalog is different; change the catalog
C) Unpinned dependency resolved to an incompatible major version; pin `libY==2.4` (identical environment spec across targets via the bundle)
D) Prod lacks Photon; enable it

---

## Question 9

*(Section 5: Cost & Performance Optimization (15%))*

A table receives frequent single-row DELETEs for GDPR requests. Each DELETE currently rewrites large files and conflicts with concurrent writes. Which feature most improves this workload?

A) Hive partitioning by customer_id
B) Deletion vectors (with row-level concurrency where supported)
C) Disabling statistics
D) Larger target file size

---

## Question 10

*(Section 7: Data Governance (5%))*

Which SQL adds a description to the `net_amount` column that will appear in Catalog Explorer and help users understand it?

A) `COMMENT ON SCHEMA prod.sales IS 'net_amount...'`
B) `ALTER TABLE prod.sales.orders ALTER COLUMN net_amount COMMENT 'Amount after discounts and returns, PHP'`
C) `DESCRIBE COLUMN net_amount`
D) `SET TAGS ('net_amount' = 'description')`

---

## Question 11

*(Section 9: Data Modeling (5%))*

A fact table is defined at grain 'one row per order line'. A team proposes partitioning it by `order_id`. What's the issue and better approach?

A) Partitioning by order_id is ideal for joins
B) Partitioning by order_id reduces file counts
C) Delta doesn't support partitioning
D) order_id is high cardinality, creating huge numbers of tiny partitions; instead don't partition (or partition by order_date if very large) and cluster by access columns

---

## Question 12

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A transformation needs a custom string-normalization rule expressible in SQL, applied to 5 billion rows in both batch jobs and SQL warehouse queries, as fast as possible. Which implementation fits best?

A) A pandas UDF
B) A Unity Catalog SQL UDF
C) A JVM UDF loaded via init script
D) A row-at-a-time Python UDF

---

## Question 13

*(Section 2: Data Ingestion & Acquisition (12%))*

A volume receives PDFs and PNGs for a document-AI workflow. Bronze must store file path, size, modification time, and raw bytes incrementally. Which reader fits?

A) Kafka source
B) Auto Loader with `cloudFiles.format = 'binaryFile'`
C) `spark.read.text`
D) COPY INTO with FILEFORMAT = CSV

---

## Question 14

*(Section 3: Data Manipulation (12%))*

A windowed query over 8 billion rows uses `OVER (ORDER BY event_ts)` with no PARTITION BY to compute a running count, and runs for hours on one task. What's the best fix?

A) Use complete output mode
B) Partition the window by a meaningful key (e.g., `account_id`) so work is distributed, or restructure the computation
C) Increase shuffle partitions
D) Increase driver memory

---

## Question 15

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

Per store, the team must fit a small forecasting model using a Python library on each store's history and return forecasts as rows. Which API fits?

A) A scalar pandas UDF over each row
B) `df.groupBy('store_id').applyInPandas(fit_and_forecast, schema)`
C) A SQL UDF
D) `df.mapInPandas` without grouping

---

## Question 16

*(Section 4: Monitoring and Alerting (10%))*

An admin suspects clusters are being created without auto-termination, wasting money. Which system table helps find such clusters?

A) `system.access.table_lineage`
B) `system.query.history`
C) `system.compute.clusters`
D) `system.storage.predictive_optimization_operations_history`

---

## Question 17

*(Section 8: Debugging and Deploying (10%))*

A repaired run re-executes only failed tasks. Which statement is correct?

A) Successful tasks' results are reused, failed and dependent (skipped) tasks re-run, and the repair appears in the run's history
B) Repair creates a new job
C) All tasks re-run with fresh state
D) Repair is available only for single-task jobs

---

## Question 18

*(Section 5: Cost & Performance Optimization (15%))*

A team migrating from a partitioned + ZORDER table to liquid clustering asks what changes. Which is correct?

A) Run ZORDER after enabling liquid clustering
B) Liquid clustering replaces both partitioning and ZORDER for the table; define up to four clustering keys and use OPTIMIZE (or predictive optimization) to cluster incrementally
C) Keep partitioning and add liquid clustering on top
D) Liquid clustering requires daily full rewrites

---

## Question 19

*(Section 6: Ensuring Data Security and Compliance (8%))*

A fraud team needs to occasionally re-identify customers from analytical datasets that otherwise contain only pseudonyms. Analysts must not be able to re-identify. Which technique supports this?

A) Unsalted SHA-256 hashing of emails
B) Suppression of identifiers
C) Generalization of all fields
D) Tokenization with a restricted token vault accessible only to the fraud team

---

## Question 20

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A production streaming pipeline uses Auto Loader on a container receiving 3 million files/day. Directory listing costs and latency are rising. The UC external location supports file events. What change is recommended?

A) Enable managed file events on the external location and configure Auto Loader to use them (`cloudFiles.useManagedFileEvents`)
B) Increase `maxFilesPerTrigger` to 1 million
C) Switch to COPY INTO
D) Use `trigger(once=True)`

---

## Question 21

*(Section 2: Data Ingestion & Acquisition (12%))*

A data platform publishes CDC-processed customer tables that external Trino and Snowflake engines must read in Iceberg format without copying data. What should be configured on the target tables?

A) Convert the tables to CSV
B) Iceberg reads via UniForm (or managed Iceberg tables) so the same files are exposed with Iceberg metadata through Unity Catalog's Iceberg REST catalog
C) Use OpenSharing D2D
D) Export Parquet snapshots nightly to a bucket

---

## Question 22

*(Section 3: Data Manipulation (12%))*

Which expression reads a nested array element from a VARIANT column `v` and casts it to STRING?

A) `get_json_object(v, '$.items[0].sku')`
B) `v.items[0].sku`
C) `v['items'][0]['sku']`
D) `v:items[0].sku::STRING`

---

## Question 23

*(Section 5: Cost & Performance Optimization (15%))*

What is the difference between the disk cache and Spark's `df.cache()`?

A) df.cache() persists across clusters
B) Disk cache automatically stores remote file data on local SSD across queries; `df.cache()` explicitly stores a DataFrame's computed results in memory for the session
C) They are identical
D) Disk cache stores query results only for identical SQL text

---

## Question 24

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

Infrastructure engineers want to create Lakeflow jobs from a Python service at runtime, with typed objects and auth handled automatically. Which tool should they use?

A) The Databricks Python SDK (`WorkspaceClient().jobs.create(...)`)
B) The Spark UI
C) dbutils.notebook.run
D) COPY INTO

---

## Question 25

*(Section 4: Monitoring and Alerting (10%))*

A declarative pipeline is continuous. The team wants an alert when its backlog grows beyond a threshold, indicating processing can't keep up. What data supports this alert?

A) The dashboard's last refresh time
B) Git commit frequency
C) Pipeline event log `flow_progress` backlog metrics (published to a table) queried by a Lakehouse alert
D) system.billing.list_prices

---

## Question 26

*(Section 8: Debugging and Deploying (10%))*

A bundle deploy to prod fails validation because `run_as` is missing while `mode: production` is set. What does this check protect against?

A) Jobs running too fast
B) Production resources running as the deploying user instead of a dedicated service principal
C) Pipelines using Photon
D) Too many notebooks in the bundle

---

## Question 27

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

Which requirement makes a streaming table the better choice than a materialized view?

A) Aggregates must reflect updates and deletes in source tables
B) The result must be recomputed fully each refresh
C) An append-only stream of billions of events must be enriched with low latency at the lowest cost per new record
D) A join with a slowly changing dimension must always reflect the current dimension values for all historical rows

---

## Question 28

*(Section 2: Data Ingestion & Acquisition (12%))*

Which component of a Lakeflow Connect database connector continuously extracts the initial snapshot and ongoing changes near the source network and stages them?

A) The foreign catalog
B) The ingestion pipeline
C) The ingestion gateway
D) The OpenSharing recipient

---

## Question 29

*(Section 3: Data Manipulation (12%))*

Which statement about VARIANT compared to storing JSON as STRING is correct?

A) VARIANT stores parsed, binary-encoded semi-structured data enabling faster path queries without re-parsing JSON text, while remaining schema-flexible
B) VARIANT requires a fixed schema
C) VARIANT can't be stored in Delta
D) STRING JSON is faster for nested queries

---

## Question 30

*(Section 5: Cost & Performance Optimization (15%))*

Which `_change_type` values appear when reading a Delta table's Change Data Feed after an UPDATE?

A) `update_preimage` and `update_postimage`
B) `merge`
C) `insert` and `delete`
D) `update` only

---

## Question 31

*(Section 6: Ensuring Data Security and Compliance (8%))*

To publish a research dataset with reduced re-identification risk, which transformation is an example of generalization?

A) Hashing the patient ID
B) Removing the name column
C) Replacing exact birth dates with birth year and 5-digit ZIP codes with the first 3 digits
D) Encrypting the address with AES

---

## Question 32

*(Section 7: Data Governance (5%))*

A governance lead wants users to discover the existence and metadata of all tables in `prod` for search, without granting data access. Which privilege supports this?

A) MODIFY on the catalog
B) BROWSE on the catalog
C) USE CONNECTION
D) SELECT on the catalog

---

## Question 33

*(Section 9: Data Modeling (5%))*

A metric view defines `Revenue` as `SUM(amount)` and `Orders` as `COUNT(DISTINCT order_id)`. How should a consumer compute average order value by region correctly?

A) Average a precomputed daily AOV column
B) Use a view with AVG(amount)
C) Define `AOV` as a measure `SUM(amount) / COUNT(DISTINCT order_id)` in the metric view and query `MEASURE(AOV)` grouped by region
D) Compute AOV per row then sum

---

## Question 34

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A source provides only daily full snapshots of a product table (no change events). The team needs an SCD Type 2 history in a pipeline. Which API fits?

A) AUTO CDC FROM SNAPSHOT (`create_auto_cdc_from_snapshot_flow`) with stored_as_scd_type=2
B) A streaming table appending each snapshot
C) AUTO CDC with SEQUENCE BY ingestion time on the snapshot rows
D) A materialized view of the latest snapshot

---

## Question 35

*(Section 4: Monitoring and Alerting (10%))*

Which REST response fields indicate whether a job run is finished and whether it succeeded?

A) `cluster_spec` and `libraries`
B) `job_id` and `run_page_url`
C) `state.life_cycle_state` (e.g., TERMINATED) and `state.result_state` (e.g., SUCCESS/FAILED)
D) `run_name` and `creator_user_name`

---

## Question 36

*(Section 8: Debugging and Deploying (10%))*

Production jobs reference a Git folder at `/Workspace/Production/etl`. A developer edited a notebook there directly, causing a bad prod run. How should this be prevented?

A) Disable Git folders
B) Ask developers to be careful
C) Restrict permissions on the production Git folder so only the CI service principal can update it (via `repos update`/bundle deploy), and route changes through PRs
D) Run prod jobs from personal folders

---

## Question 37

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

In an SCD Type 2 target created by AUTO CDC sequenced by `event_ts`, how do you select the current version of each customer?

A) `WHERE __START_AT IS NULL`
B) `WHERE __END_AT IS NULL`
C) `ORDER BY event_ts DESC LIMIT 1`
D) `WHERE is_current = 'Y'` (auto-generated column)

---

## Question 38

*(Section 5: Cost & Performance Optimization (15%))*

A downstream job reads silver's Change Data Feed with Structured Streaming to update gold. How does it avoid reprocessing changes after a restart?

A) The job must pass startingVersion manually every run
B) CDF deletes change rows after reading
C) The stream's checkpoint records the last processed version, so it resumes from there
D) It reprocesses everything by design

---

## Question 39

*(Section 2: Data Ingestion & Acquisition (12%))*

A provider wants to share only APAC rows of a table with an APAC distributor on Databricks, keeping other regions hidden. What's the simplest approach?

A) Share the full table and ask the recipient to filter
B) Use Lakehouse Federation
C) Create a Clean Room
D) Add the table to a share with a partition filter (if partitioned by region) or share a view filtered to APAC

---

## Question 40

*(Section 3: Data Manipulation (12%))*

A pipeline uses `ai_query` against a model serving endpoint inside a streaming table. Occasionally the endpoint returns an error for malformed inputs, failing the whole update. The team wants errors captured per row instead. What should they do?

A) Disable expectations
B) Call `ai_query` with `failOnError => false` and handle the returned error field (e.g., route to quarantine)
C) Switch to a materialized view
D) Wrap the pipeline in a while loop

---

## Question 41

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A streaming aggregation in Update mode must write results into a Delta gold table, upserting changed aggregates each micro-batch. How should the sink be implemented?

A) Use complete mode with overwrite every batch on a huge result
B) Use `foreachBatch` with a Delta MERGE keyed on the aggregate keys
C) Write directly with `.toTable()` in update mode
D) Use append mode without a watermark

---

## Question 42

*(Section 6: Ensuring Data Security and Compliance (8%))*

An ABAC row filter policy should restrict rows to the user's assigned regions for all tables tagged `geo_restricted`, where assignments live in a mapping table. Which implementation pattern fits?

A) Client-side filtering in BI tools
B) Dynamic views with base-table SELECT for everyone
C) A UC SQL function that checks a mapping table using `current_user()` (definer rights), referenced by a schema/catalog-level ABAC row filter policy matching the tag
D) A separate copy of each table per region

---

## Question 43

*(Section 5: Cost & Performance Optimization (15%))*

In a query profile, which observation indicates that a join is spilling and what's a reasonable remedy on a SQL warehouse?

A) Scan shows high files pruned; disable stats
B) Exchange shows zero bytes; add more shuffle
C) Join operator shows spilled bytes; increase warehouse size or reduce data earlier (filters/projection)
D) Result served from cache; disable caching

---

## Question 44

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A streaming dedupe on `event_id` causes state to grow until executors run out of memory. Duplicates only occur within 2 hours of each other. What's the correct fix?

A) Switch to complete output mode
B) Increase executor memory indefinitely
C) Remove the checkpoint
D) Add `withWatermark('event_ts', '2 hours')` and use `dropDuplicatesWithinWatermark(['event_id'])`

---

## Question 45

*(Section 4: Monitoring and Alerting (10%))*

Business wants an alert when daily revenue in the gold table drops more than 30% below its trailing 7-day average. What's the most direct implementation?

A) A SQL/Lakehouse alert on a query computing today's revenue vs the trailing 7-day average, with a threshold condition and notification destination
B) A Git branch protection rule
C) Spark UI event timeline
D) A job failure notification

---

## Question 46

*(Section 8: Debugging and Deploying (10%))*

A notebook task intermittently fails with `Python kernel is unresponsive`. The cluster logs show the driver was under heavy memory pressure while calling `.collect()` on a large DataFrame. What's the fix?

A) Avoid collecting large results to the driver; write to a table or aggregate first (or use a larger driver if truly needed)
B) Increase shuffle partitions
C) Enable deletion vectors
D) Add more workers

---

## Question 47

*(Section 2: Data Ingestion & Acquisition (12%))*

Two hospitals want to compute how many patients overlap between their registries, without either seeing the other's patient-level data. Which Databricks capability fits?

A) Shared Git folders
B) Clean Rooms with an approved notebook producing aggregated output
C) OpenSharing of full tables both ways
D) Lakehouse Federation

---

## Question 48

*(Section 3: Data Manipulation (12%))*

Which Python pipeline code implements a quarantine pattern correctly?

A) One table with `@dp.expect_or_fail` for all rules
B) One table with `@dp.expect_all(rules)`
C) A valid table with `@dp.expect_all_or_drop(rules)` and a separate table selecting `WHERE NOT (rule1 AND rule2 ...)` from the same source
D) A table that writes bad rows to a CSV with `print`

---

## Question 49

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A team changes the grouping keys of a stateful streaming aggregation and restarts it with the same checkpoint. The query fails. What is the correct approach?

A) Start with a new checkpoint location (and plan reprocessing/backfill as needed), since stateful schema changes are incompatible with the existing state
B) Change the output mode to complete to reuse state
C) Increase shuffle partitions
D) Delete random files from the checkpoint

---

## Question 50

*(Section 5: Cost & Performance Optimization (15%))*

A selective query filters `WHERE upper(country) = 'PH'` on a table clustered by `country`, but the profile shows little pruning. Why?

A) The table needs ZORDER in addition
B) Clustering doesn't support strings
C) Pruning only works on partition columns
D) Wrapping the column in a function can prevent data skipping on raw column statistics; filter on the raw value (or store normalized values) instead

---

## Question 51

*(Section 7: Data Governance (5%))*

Which statement about Unity Catalog privilege inheritance is correct?

A) Grants on schemas apply only to existing tables
B) Inheritance flows upward from tables to schemas
C) Inherited privileges can be revoked on individual child objects
D) Privileges granted on a catalog apply to its schemas and their objects, including those created in the future

---

## Question 52

*(Section 9: Data Modeling (5%))*

A Delta table written by many small streaming micro-batches has thousands of 2 MB files, slowing queries. Which design principle addresses this?

A) Disable clustering
B) Partition by minute
C) Compaction for balanced file sizes — auto compaction/optimized writes, OPTIMIZE, or predictive optimization
D) Convert to CSV

---

## Question 53

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A notebook task converts a 25 GB result to pandas for a library that only works in pandas, and it OOMs on serverless. The task can't be rewritten in Spark this sprint. What setting helps most?

A) Increase shuffle partitions
B) Disable Photon
C) Switch the task to standard performance mode
D) Use the serverless high-memory option for that notebook/job task

---

## Question 54

*(Section 6: Ensuring Data Security and Compliance (8%))*

A retention policy requires deleting web logs older than 13 months and ensuring the data is physically gone within 30 days. Which plan meets this?

A) Set log retention to 90 days in the Delta log
B) Archive logs to a second bucket
C) Only stop querying old logs
D) A scheduled job running `DELETE ... WHERE event_date < current_date() - INTERVAL 13 MONTHS`, purging deletion vectors if enabled, with VACUUM retention set so files are removed within the 30-day window

---

## Question 55

*(Section 4: Monitoring and Alerting (10%))*

Which Jobs UI feature helps identify that a specific task in a job fails every Monday?

A) The Run now button
B) The matrix view showing task statuses across many runs
C) The Permissions tab
D) The job's tags

---

## Question 56

*(Section 8: Debugging and Deploying (10%))*

An engineer needs the full list of runs for a job over the last 90 days with durations and results for an incident review. Which is most appropriate?

A) Scroll the Spark UI
B) Query `system.lakeflow.job_run_timeline` filtered by job_id and date
C) Read notebook revision history
D) Check `DESCRIBE HISTORY` of the output table

---

## Question 57

*(Section 2: Data Ingestion & Acquisition (12%))*

A federation connection to PostgreSQL is configured. Analysts can see the foreign catalog but get permission errors on tables. Which grant is likely missing?

A) CREATE EXTERNAL LOCATION
B) USE SCHEMA and SELECT on the foreign catalog's schemas/tables (plus USE CATALOG)
C) USE CONNECTION for analysts
D) MODIFY on the foreign tables

---

## Question 58

*(Section 3: Data Manipulation (12%))*

An aggregation computes `SUM(amount)` per `merchant_id`; one merchant accounts for 40% of rows, and its task dominates runtime. Which technique helps?

A) Increase driver memory
B) Use countDistinct instead
C) Broadcast the fact table
D) Two-stage aggregation with a salt (aggregate by merchant_id + salt, then by merchant_id), or rely on AQE skew optimizations where applicable

---

## Question 59

*(Section 5: Cost & Performance Optimization (15%))*

Which table is the best candidate for traditional Hive-style partitioning rather than liquid clustering?

A) A very large, append-only table (hundreds of TB) where nearly every query filters by `event_date` and each date holds well over 1 GB
B) A table filtered by many different columns unpredictably
C) A 5 GB table filtered by customer_id
D) A small dimension table

---

## Question 60

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

An integration test must verify that a full pipeline run in staging produces exactly one row per `order_id` and no nulls in key columns. Where should this run?

A) In the Git provider's PR description
B) As a test job/task deployed by the bundle to the staging target and executed after the pipeline update in CD
C) As a pytest unit test on a laptop with three rows
D) Manually in production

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
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Unit test** | Small automated tests of individual functions. | Catch bugs before they reach production. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Managed table** | A table whose files Unity Catalog stores and manages; dropping it deletes the data. | Simplest option; gets predictive optimization and other automatic features. |
| **External table** | A table whose files live at a path you control; dropping it keeps the files. | When data must stay in a specific location or be shared with other tools. |
<!-- terms:end -->
