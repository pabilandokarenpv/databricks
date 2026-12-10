# Associate Full Mock Exam 1 — Questions (45)

> **Do not open the answer key until you've answered every question.** Time yourself: **90 minutes**, no notes. See [index.md](index.md).

Section mix (matches official weighting):

| Section | Weight | Questions |
|---|---|---|
| [1. Databricks Intelligence Platform](../../domain-1-databricks-intelligence-platform/README.md) | 6% | 3 |
| [2. Data Ingestion and Loading](../../domain-2-data-ingestion-and-loading/README.md) | 21% | 9 |
| [3. Data Transformation and Modeling](../../domain-3-data-transformation-and-modeling/README.md) | 22% | 10 |
| [4. Working with Lakeflow Jobs](../../domain-4-working-with-lakeflow-jobs/README.md) | 16% | 7 |
| [5. Implementing CI/CD](../../domain-5-implementing-ci-cd/README.md) | 10% | 5 |
| [6. Troubleshooting, Monitoring, and Optimization](../../domain-6-troubleshooting-monitoring-optimization/README.md) | 10% | 4 |
| [7. Governance and Security](../../domain-7-governance-and-security/README.md) | 15% | 7 |
| **Total** | **100%** | **45** |

Sections are interleaved as on the real exam. Every question has exactly one best answer.

---

## Question 1

*(Section 3: Data Transformation and Modeling (22%))*

A data engineer writes `df.select('order_id', F.split('full_name', ' ')[1].alias('last_name'))`. What does this produce for `full_name = 'Maria Clara Santos'`?

A) `Maria`
B) An array `['Maria','Clara','Santos']`
C) `Santos`
D) `Clara`

---

## Question 2

*(Section 2: Data Ingestion and Loading (21%))*

An engineer configures Auto Loader for CSV files without providing a schema and without schema hints. After the first run, every column in the bronze table is of type STRING. Why?

A) For text formats like CSV and JSON, Auto Loader infers columns as strings unless `cloudFiles.inferColumnTypes` is enabled or schema hints are provided
B) The checkpoint location was not specified
C) Delta Lake stores all bronze data as strings
D) Auto Loader cannot read CSV files with headers

---

## Question 3

*(Section 4: Working with Lakeflow Jobs (16%))*

A report must be produced by 07:00 Manila time every day. Upstream data loads complete reliably by 05:00. Which trigger is most appropriate?

A) A table update trigger
B) A continuous trigger
C) A file arrival trigger
D) A scheduled trigger with a cron expression and timezone Asia/Manila

---

## Question 4

*(Section 7: Governance and Security (15%))*

Which command shows whether `prod.sales.orders` is a managed or external table and where its data is stored?

A) `SHOW TABLES IN prod.sales`
B) `DESCRIBE EXTENDED prod.sales.orders`
C) `DESCRIBE HISTORY prod.sales.orders`
D) `SHOW GRANTS ON TABLE prod.sales.orders`

---

## Question 5

*(Section 5: Implementing CI/CD (10%))*

Which operations can a data engineer perform directly from the Databricks Git folder dialog in the workspace?

A) Approve pull requests and configure branch protection
B) Configure GitHub Actions runners
C) Create repositories in the Git provider's organization
D) Create and switch branches, pull, commit and push, and merge

---

## Question 6

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

A job that usually completes in about 25 minutes took 70 minutes today. What is the first, most direct step to confirm and investigate the regression?

A) Disable all notifications
B) Delete the job and recreate it
C) Immediately double the cluster size
D) Compare the run against recent runs in the job's run history and identify which task's duration grew

---

## Question 7

*(Section 3: Data Transformation and Modeling (22%))*

Which PySpark expression removes rows where `customer_id` or `email` is null, while keeping rows that have nulls only in other columns?

A) `df.dropna()`
B) `df.filter(F.col('customer_id').isNull())`
C) `df.fillna('unknown')`
D) `df.dropna(subset=['customer_id', 'email'])`

---

## Question 8

*(Section 1: Databricks Intelligence Platform (6%))*

A security reviewer asks where the virtual machines for serverless compute run, compared with classic compute in a Databricks workspace on AWS. What is the correct description?

A) Serverless compute runs in a compute plane in the Databricks account; classic compute runs in the customer's AWS account and VPC
B) Both serverless and classic compute run in the customer's VPC
C) Classic compute runs in the Databricks account; serverless runs in the customer's account
D) Serverless compute runs inside the control plane alongside the web application

---

## Question 9

*(Section 2: Data Ingestion and Loading (21%))*

Which pair of options is required for an Auto Loader stream (outside a declarative pipeline) to infer and persist a schema and to track which files it has processed?

A) `cloudFiles.schemaLocation` for the schema and `checkpointLocation` on the write for progress
B) `pathGlobFilter` and `recursiveFileLookup`
C) `cloudFiles.maxFilesPerTrigger` and `cloudFiles.format`
D) `mergeSchema` and `overwriteSchema`

---

## Question 10

*(Section 4: Working with Lakeflow Jobs (16%))*

Task C depends on tasks A and B. Task B fails while A succeeds. With default settings, what happens to task C?

A) Task C runs with empty inputs
B) Task C does not run and is marked as upstream failed
C) Task C runs after B is automatically retried indefinitely
D) Task C runs because A succeeded

---

## Question 11

*(Section 7: Governance and Security (15%))*

A team wants an existing external table to become a Unity Catalog managed table so it benefits from predictive optimization, with minimal effort. Which approach is supported?

A) `ALTER TABLE ... SET TBLPROPERTIES ('managed'='true')`
B) Renaming the table into a different schema
C) `ALTER TABLE ... SET MANAGED`
D) Running `VACUUM` on the table

---

## Question 12

*(Section 3: Data Transformation and Modeling (22%))*

A query must return all orders, including those whose `customer_id` doesn't exist in the customers table, with customer columns null where unmatched. Which join should be used (orders as the left side)?

A) Inner join
B) Cross join
C) Left outer join
D) Left anti join

---

## Question 13

*(Section 2: Data Ingestion and Loading (21%))*

After an analyst truncated a table by mistake, the team needs `COPY INTO` to reload all files in the source folder, including ones it already loaded previously. What should they do?

A) Run `COPY INTO` with `COPY_OPTIONS ('force' = 'true')`
B) Add `FORMAT_OPTIONS ('mergeSchema' = 'true')`
C) Delete the `_delta_log` folder of the target table
D) Run `COPY INTO` twice in a row

---

## Question 14

*(Section 5: Implementing CI/CD (10%))*

Which file must exist at the root of every Declarative Automation Bundle?

A) A `setup.py`
B) Exactly one `databricks.yml`
C) One `bundle.json` per target
D) A `requirements.txt`

---

## Question 15

*(Section 3: Data Transformation and Modeling (22%))*

Which code returns the rows of `incoming` whose `id` does not yet exist in `target`, without bringing any of `target`'s columns?

A) `incoming.subtract(target)`
B) `incoming.join(target, 'id', 'left_anti')`
C) `incoming.join(target, 'id', 'left_semi')`
D) `incoming.join(target, 'id', 'left')`

---

## Question 16

*(Section 4: Working with Lakeflow Jobs (16%))*

Which statement about the For each task in Lakeflow Jobs is correct?

A) It only supports SQL tasks
B) It loops over rows of a DataFrame inside a single notebook
C) It runs a nested task once per element of an input list, with configurable concurrency, and each iteration can reference `{{input}}`
D) It requires creating one job per element

---

## Question 17

*(Section 7: Governance and Security (15%))*

A Lakeflow pipeline runs as service principal `etl_sp` and must insert, update, and delete rows in tables in `prod.silver`. Which privilege grants write access to those tables?

A) `CREATE CATALOG`
B) `EXECUTE`
C) `MODIFY` (plus `SELECT`, `USE SCHEMA`, and `USE CATALOG`)
D) `WRITE VOLUME`

---

## Question 18

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

Which Spark UI observation most directly indicates disk spill?

A) High 'Input Size' on a scan stage
B) Many executors listed on the Executors tab
C) Non-zero 'Spill (Memory)' and 'Spill (Disk)' metrics for a stage
D) A large number of completed jobs

---

## Question 19

*(Section 2: Data Ingestion and Loading (21%))*

An operational PostgreSQL database holds an `orders` table with frequent updates and deletes. The analytics team needs a near-real-time mirror in Unity Catalog with deletes reflected, and wants a managed, low-code solution. Which source-side prerequisite must be in place for the Lakeflow Connect managed PostgreSQL connector?

A) A timestamp column `updated_at` on every table
B) Read replicas in another region
C) A nightly `pg_dump` exported to S3
D) Logical replication enabled with a publication and replication slot for the tables

---

## Question 20

*(Section 3: Data Transformation and Modeling (22%))*

Consider `SELECT country, COUNT(*) AS a, COUNT(phone) AS b FROM customers GROUP BY country`. For a country with 10 customers where 3 have a NULL phone, what are `a` and `b`?

A) a = 10, b = 7
B) a = 10, b = 10
C) a = 7, b = 7
D) a = 7, b = 10

---

## Question 21

*(Section 1: Databricks Intelligence Platform (6%))*

Three workspaces in the same cloud region must see the same governed tables with identical permissions, lineage, and audit. How should Unity Catalog be configured?

A) Create a separate metastore per workspace and copy grants between them
B) Attach all three workspaces to the same Unity Catalog metastore for that region
C) Use each workspace's legacy Hive metastore and sync tables nightly
D) Create one catalog per workspace and replicate data into each

---

## Question 22

*(Section 2: Data Ingestion and Loading (21%))*

Which situation best calls for a Lakeflow Connect standard connector (such as Auto Loader or a Kafka source in your own code) rather than a managed connector?

A) A SQL Server database must be mirrored with CDC and no custom code
B) ServiceNow tickets must be synced incrementally with automatic schema evolution
C) Clickstream events arrive on a Kafka topic and must be parsed with custom logic into a streaming table
D) Workday HR data must be ingested on a schedule without writing code

---

## Question 23

*(Section 4: Working with Lakeflow Jobs (16%))*

A job should send an email to the on-call address only when it fails, and a Slack message if a run exceeds 45 minutes. Where are these configured?

A) In Catalog Explorer on the output table
B) In the job's notifications: on-failure email and a duration warning threshold with a Slack destination
C) In the cluster's init script
D) In the notebook using `print` statements

---

## Question 24

*(Section 5: Implementing CI/CD (10%))*

In a bundle, the `prod` target should run the nightly job on a schedule and as a service principal, while `dev` should not run automatically. Where are these differences expressed?

A) In the Git branch name
B) In two different copies of the job YAML
C) In notebook widgets
D) In target-specific settings: `targets.prod` sets `run_as` and schedule overrides; `targets.dev` uses `mode: development`

---

## Question 25

*(Section 7: Governance and Security (15%))*

In Unity Catalog, how do you remove a group's previously granted SELECT privilege on a table?

A) `DROP GRANT SELECT ON prod.sales.orders`
B) `REVOKE SELECT ON TABLE prod.sales.orders FROM analysts`
C) `ALTER TABLE prod.sales.orders REMOVE SELECT analysts`
D) `DENY SELECT ON TABLE prod.sales.orders TO analysts`

---

## Question 26

*(Section 3: Data Transformation and Modeling (22%))*

A small-data job runs 200 shuffle tasks of a few milliseconds each after a `groupBy` over 50 MB of data, with most time spent on scheduling overhead. Which setting change is most appropriate (on classic compute without relying on AQE)?

A) Raise `spark.sql.shuffle.partitions` to 2000
B) Increase `spark.executor.memory`
C) Raise `spark.sql.autoBroadcastJoinThreshold`
D) Lower `spark.sql.shuffle.partitions` to a small number such as 8

---

## Question 27

*(Section 2: Data Ingestion and Loading (21%))*

A data engineer needs to load a 3 MB CSV of product categories from their laptop into a governed Unity Catalog table once, for use as a lookup. What is the simplest method?

A) Write a JDBC reader in a notebook
B) Use the Add data → Upload files UI to create a managed Delta table
C) Build a Lakeflow Connect managed connector
D) Configure Auto Loader with file notification mode

---

## Question 28

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

Which statement about predictive optimization is correct?

A) It automatically runs maintenance such as OPTIMIZE, VACUUM, and ANALYZE on Unity Catalog managed tables when beneficial
B) It only applies to external tables
C) It rewrites queries to use different joins
D) It must be scheduled manually for each table with a cron expression

---

## Question 29

*(Section 4: Working with Lakeflow Jobs (16%))*

A team wants a job that waits for new data in a UC external location and processes it. They configure a file arrival trigger on a DBFS root path `dbfs:/landing/`, but the trigger option is unavailable. Why?

A) File arrival triggers require a Unity Catalog volume or external location path
B) File arrival triggers only work on continuous jobs
C) File arrival triggers only work with SQL tasks
D) DBFS paths must be mounted with credentials first

---

## Question 30

*(Section 7: Governance and Security (15%))*

What does `is_account_group_member('finance')` return when used inside a row filter or column mask function?

A) TRUE if the user executing the query is a member of the account-level group `finance`
B) TRUE if the table owner is in `finance`
C) The number of members in `finance`
D) TRUE if the workspace is named `finance`

---

## Question 31

*(Section 3: Data Transformation and Modeling (22%))*

A view `gold.v_active_customers` performs a light filter on a small silver table and must always reflect the latest data with zero refresh management. Which object type is appropriate?

A) A streaming table
B) A Delta table rebuilt by a weekly job
C) A materialized view refreshed daily
D) A standard view

---

## Question 32

*(Section 5: Implementing CI/CD (10%))*

A CI pipeline needs to deploy a bundle to production without depending on any individual employee's credentials. What authentication approach is recommended?

A) A shared username and password in the repository
B) A service principal using OAuth machine-to-machine credentials stored as CI secrets
C) The team lead's personal access token
D) No authentication — bundles deploy anonymously

---

## Question 33

*(Section 2: Data Ingestion and Loading (21%))*

A JSON column `profile` stored as a STRING contains `{"address": {"city": "Cebu"}}`. Which SQL expression extracts the city without defining a full schema?

A) `profile['address']['city']`
B) `profile.address.city`
C) `explode(profile)`
D) `profile:address.city`

---

## Question 34

*(Section 3: Data Transformation and Modeling (22%))*

Inside a declarative pipeline, the SQL `CREATE OR REFRESH STREAMING TABLE silver AS SELECT * FROM bronze` fails with an error that a streaming table requires a streaming source. What fix is needed?

A) Add `CLUSTER BY AUTO`
B) Use `INSERT OVERWRITE`
C) Read the source incrementally with `STREAM(bronze)`
D) Change `STREAMING TABLE` to `TEMPORARY VIEW`

---

## Question 35

*(Section 4: Working with Lakeflow Jobs (16%))*

A job's first task lists the regions with new data and should feed that list to a downstream For each task. How is the list passed?

A) The list must be hard-coded in the For each task
B) The first task writes the list to a global Python variable
C) The first task sets a task value (e.g., `dbutils.jobs.taskValues.set('regions', [...])`) and the For each input references `{{tasks.list_regions.values.regions}}`
D) The first task returns the list via `print` and the For each reads stdout

---

## Question 36

*(Section 7: Governance and Security (15%))*

A dynamic view `v_employees` masks salaries for non-HR users. However, an auditor finds that non-HR analysts can still see salaries. What is the most likely reason?

A) The analysts also have SELECT on the underlying base table and query it directly
B) Dynamic views only work for SQL warehouses
C) Views cannot contain CASE expressions
D) `is_account_group_member` is case-sensitive

---

## Question 37

*(Section 1: Databricks Intelligence Platform (6%))*

A data science team needs an interactive cluster with a GPU, a custom init script that installs a proprietary driver, and Scala notebooks. Which compute choice satisfies all requirements?

A) A classic all-purpose cluster with dedicated access mode and auto-termination enabled
B) A serverless SQL warehouse
C) A Lakeflow declarative pipeline in development mode
D) Serverless compute for notebooks

---

## Question 38

*(Section 2: Data Ingestion and Loading (21%))*

An Auto Loader job runs every hour with `trigger(availableNow=True)`. At 10:00 it processes 500 new files. At 11:00 there are 20 new files and the 500 older ones. What does the 11:00 run process?

A) All 520 files
B) Nothing, because availableNow only works once
C) Only the 20 new files
D) Only files modified after 10:00 based on timestamps

---

## Question 39

*(Section 3: Data Transformation and Modeling (22%))*

A pipeline expectation is declared as `CONSTRAINT valid_currency EXPECT (currency IN ('PHP','USD','EUR')) ON VIOLATION FAIL UPDATE`. A batch arrives with one row whose currency is 'XYZ'. What happens?

A) The row is moved to a quarantine table automatically
B) The invalid row is kept and counted in metrics
C) Only the invalid row is dropped
D) The update fails and no records from that flow are committed

---

## Question 40

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

A notebook fails with `ImportError` because `%pip install pkgA==2.0` upgraded a shared dependency that conflicts with a version pre-installed in the runtime used by another library. What is the best fix?

A) Delete the runtime's built-in libraries
B) Pin compatible versions of the packages (and restart Python) so all dependencies resolve consistently
C) Add more workers to the cluster
D) Switch the notebook language to SQL

---

## Question 41

*(Section 5: Implementing CI/CD (10%))*

A team deployed a bundle and now wants to execute the bundle's `daily_sales` job from the command line in the dev target. Which command should be used?

A) `databricks bundle run -t dev daily_sales`
B) `databricks jobs create daily_sales`
C) `databricks bundle validate -t dev daily_sales`
D) `databricks bundle deploy -t dev daily_sales`

---

## Question 42

*(Section 4: Working with Lakeflow Jobs (16%))*

Which is the best reason to choose a data-driven trigger (file arrival or table update) over a fixed schedule?

A) Data-driven triggers are always cheaper regardless of workload
B) Data-driven triggers allow more tasks per job
C) Scheduled triggers cannot use serverless compute
D) Data arrival time is unpredictable, and fixed schedules would either run on incomplete data or waste runs when nothing new arrived

---

## Question 43

*(Section 7: Governance and Security (15%))*

Which situation is the best fit for Unity Catalog ABAC policies rather than individually attached column masks?

A) Hundreds of tables have columns tagged `pii=phone`, and all must be masked consistently, including future tables
B) A view needs to rename a column
C) A temporary table is used in one notebook session
D) A single table has one sensitive column

---

## Question 44

*(Section 2: Data Ingestion and Loading (21%))*

An ingestion team must choose a method for each source: (1) 2 TB/day of Parquet files dropped into ADLS continuously, (2) a Salesforce org, (3) a niche on-premises system supported only by a partner tool the company already licenses. Which mapping is best?

A) (1) Lakehouse Federation, (2) Upload UI, (3) Auto Loader
B) (1) COPY INTO, (2) notebook REST code, (3) managed connector
C) (1) Auto Loader, (2) managed Salesforce connector, (3) partner connector
D) (1) Managed connector, (2) Auto Loader, (3) JDBC

---

## Question 45

*(Section 3: Data Transformation and Modeling (22%))*

A gold fact table `fact_sales` must only contain rows whose `product_id` exists in `dim_product`. Which validation query detects violations?

A) `SELECT COUNT(DISTINCT product_id) FROM dim_product`
B) `SELECT COUNT(*) FROM fact_sales WHERE product_id IS NOT NULL`
C) `SELECT COUNT(*) FROM fact_sales f LEFT ANTI JOIN dim_product p ON f.product_id = p.product_id`
D) `SELECT COUNT(*) FROM fact_sales f INNER JOIN dim_product p ON f.product_id = p.product_id`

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
| **Lakeflow Jobs** | Databricks' orchestrator (formerly Workflows): runs tasks on a schedule or trigger, in dependency order, with retries and alerts. | Automating production pipelines. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
| **Auto Loader** | Databricks' incremental file ingester (`cloudFiles` source): finds and loads only new files from cloud storage. | Ingesting landing-zone files reliably at any scale, with schema inference and evolution. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **Checkpoint** | A folder where a stream records which data it has processed and its state. | Lets a stream restart exactly where it stopped, without duplicates or gaps. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
<!-- terms:end -->
