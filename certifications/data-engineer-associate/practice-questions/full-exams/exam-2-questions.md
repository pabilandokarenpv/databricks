# Associate Full Mock Exam 2 — Questions (45)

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

A team rebuilds a silver table daily. They want the operation to be atomic and to keep the table's history so they can time-travel to yesterday's version. Which statement should they use?

A) `TRUNCATE TABLE silver.t` then `INSERT`
B) `CREATE OR REPLACE TABLE silver.t AS SELECT ...`
C) `DROP TABLE silver.t` followed by `CREATE TABLE silver.t AS SELECT ...`
D) `DELETE FROM silver.t` then `INSERT`

---

## Question 2

*(Section 2: Data Ingestion and Loading (21%))*

Before loading, a team wants to check that 200 new CSV files in a volume parse correctly against a table's schema without writing any data. Which option does this?

A) `COPY INTO ... VALIDATE ALL`
B) `OPTIMIZE` the target table
C) `COPY INTO ... COPY_OPTIONS ('force'='true')`
D) `DESCRIBE DETAIL` on the folder

---

## Question 3

*(Section 4: Working with Lakeflow Jobs (16%))*

Which job task type should be used to run a parameterized SQL query stored as a saved query against a SQL warehouse?

A) SQL task
B) Python wheel task
C) dbt task
D) Notebook task on serverless compute

---

## Question 4

*(Section 7: Governance and Security (15%))*

An administrator must allow Unity Catalog to access `s3://acme-raw/` so engineers can create external tables there, without giving users the underlying IAM role. Which objects are needed?

A) A managed volume in the default catalog
B) A secret scope with AWS keys shared with all engineers
C) A storage credential wrapping the IAM role and an external location for the S3 path that references it, with privileges granted on the external location
D) A DBFS mount of the bucket

---

## Question 5

*(Section 5: Implementing CI/CD (10%))*

A data engineer wants to work on a new feature without affecting teammates using `main` in the same repository. What should they do first in their Git folder?

A) Create a new branch from main and switch to it
B) Commit directly to main
C) Clone the repository into a shared folder used by everyone
D) Delete the main branch

---

## Question 6

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

Over the past two weeks, a 10-task job occasionally fails, but the run list only shows the job-level status. Which Jobs UI view best reveals which task fails intermittently?

A) The cluster's Environment tab
B) Catalog Explorer's sample data tab
C) The notebook revision history
D) The matrix view of task status across runs

---

## Question 7

*(Section 3: Data Transformation and Modeling (22%))*

A DataFrame `orders` has columns `order_id`, `cust_id`, and `amt`. Which code renames `amt` to `amount` and drops `cust_id`?

A) `orders.select('order_id', 'amt').alias('amount')`
B) `orders.rename({'amt': 'amount'})`
C) `orders.withColumnRenamed('amt', 'amount').drop('cust_id')`
D) `orders.withColumn('amount').drop('amt')`

---

## Question 8

*(Section 1: Databricks Intelligence Platform (6%))*

Which component of the Databricks platform provides centralized access control, auditing, lineage, and data discovery across all workspaces attached to it?

A) Apache Spark
B) Unity Catalog
C) Databricks Runtime ML
D) Delta Lake

---

## Question 9

*(Section 2: Data Ingestion and Loading (21%))*

In which situation is Auto Loader's default directory listing mode a reasonable choice instead of file notification mode?

A) Files arrive continuously into a directory holding hundreds of millions of objects
B) A bucket receives millions of files per hour
C) A landing folder receives a few hundred files per day and the team lacks permissions to create cloud notification resources
D) Latency must be sub-second for every file

---

## Question 10

*(Section 4: Working with Lakeflow Jobs (16%))*

A streaming job should keep running at all times; if it stops or fails, a new run should start automatically. Which trigger type fits?

A) Scheduled every 5 minutes
B) Manual
C) File arrival
D) Continuous

---

## Question 11

*(Section 7: Governance and Security (15%))*

A team drops a managed volume `prod.raw.landing`. What happens to the files stored in it?

A) The files move to the default volume
B) The files are deleted along with the volume
C) The drop fails if the volume isn't empty
D) The files remain in cloud storage

---

## Question 12

*(Section 3: Data Transformation and Modeling (22%))*

Two daily extracts `a` and `b` can legitimately contain identical rows that must all be kept. Which SQL operation combines them most efficiently?

A) `SELECT * FROM a EXCEPT SELECT * FROM b`
B) `SELECT * FROM a UNION SELECT * FROM b`
C) `SELECT * FROM a UNION ALL SELECT * FROM b`
D) `SELECT * FROM a INTERSECT SELECT * FROM b`

---

## Question 13

*(Section 2: Data Ingestion and Loading (21%))*

An Auto Loader stream with an inferred `amount DOUBLE` column receives a record where `amount` is the string "N/A". The stream has a rescued data column enabled. What happens to that value?

A) The stream fails immediately
B) The entire file is skipped
C) The table's `amount` column type is changed to STRING
D) The value is captured in `_rescued_data` and `amount` is null for that record

---

## Question 14

*(Section 5: Implementing CI/CD (10%))*

A bundle variable `warehouse_id` has a default value, the `prod` target sets a different value, and the CI pipeline exports `BUNDLE_VAR_warehouse_id`. No `--var` flag is used. Which value is applied for `-t prod`?

A) The default value
B) The prod target value
C) Deployment fails due to conflicting values
D) The value from the `BUNDLE_VAR_warehouse_id` environment variable

---

## Question 15

*(Section 3: Data Transformation and Modeling (22%))*

A report needs every combination of the 12 months of 2026 with every one of 300 stores, even where no sales occurred. Which operation produces the 3,600-row scaffold?

A) `months.union(stores)`
B) `months.crossJoin(stores)`
C) `months.join(stores, 'store_id', 'inner')`
D) `months.join(stores, 'month', 'left')`

---

## Question 16

*(Section 4: Working with Lakeflow Jobs (16%))*

A task must page the on-call team via a webhook only if at least one of its upstream tasks failed. Which run-if condition should the alerting task use?

A) NONE_FAILED
B) ALL_SUCCESS
C) AT_LEAST_ONE_FAILED
D) ALL_DONE

---

## Question 17

*(Section 7: Governance and Security (15%))*

Data engineers should be able to create new tables in `prod.staging`, but not in any other schema. Which grant is appropriate (along with USE privileges)?

A) `GRANT MODIFY ON SCHEMA prod.staging TO data_engineers`
B) `GRANT ALL PRIVILEGES ON CATALOG prod TO data_engineers`
C) `GRANT CREATE TABLE ON SCHEMA prod.staging TO data_engineers`
D) `GRANT CREATE TABLE ON CATALOG prod TO data_engineers`

---

## Question 18

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

A classic job cluster fails to start with a cloud provider error indicating insufficient capacity for the requested instance type in the availability zone. Which action is most appropriate?

A) Choose a different instance type or availability zone (or use fleet/pool options), or run on serverless compute
B) Reinstall the notebook's libraries
C) Disable Unity Catalog on the cluster
D) Increase `spark.sql.shuffle.partitions`

---

## Question 19

*(Section 2: Data Ingestion and Loading (21%))*

A first run of Auto Loader on a backlog of 2 million files overwhelms the cluster. The team wants each micro-batch to process a bounded number of files while still eventually ingesting everything with `availableNow`. Which option should they set?

A) `cloudFiles.maxFilesPerTrigger`
B) `mergeSchema = true`
C) `cloudFiles.includeExistingFiles = false`
D) `cloudFiles.useNotifications = true`

---

## Question 20

*(Section 3: Data Transformation and Modeling (22%))*

A 200 MB `products` dimension isn't broadcast automatically in joins with a large fact table, causing an expensive shuffle. Executors have plenty of memory. Which setting change lets Spark broadcast it automatically?

A) Lower `spark.default.parallelism`
B) Increase `spark.sql.shuffle.partitions`
C) Set `spark.sql.autoBroadcastJoinThreshold` to -1
D) Raise `spark.sql.autoBroadcastJoinThreshold` above the dimension's size

---

## Question 21

*(Section 1: Databricks Intelligence Platform (6%))*

Classic job clusters take about six minutes to start, which delays a time-sensitive workflow. The organization's policy currently forbids serverless. Which option reduces startup time?

A) Switch to an all-purpose cluster left running
B) Enable Photon
C) Configure the job clusters to use an instance pool with pre-warmed idle instances
D) Increase `spark.sql.shuffle.partitions`

---

## Question 22

*(Section 2: Data Ingestion and Loading (21%))*

A MySQL source must be ingested with change data capture through Lakeflow Connect. Which MySQL configuration is required?

A) Binary logging enabled with `binlog_format=ROW`
B) Foreign keys on all tables
C) Query logging enabled with `general_log=ON`
D) A view exposing the last 24 hours of rows

---

## Question 23

*(Section 4: Working with Lakeflow Jobs (16%))*

An If/else condition task compares `{{job.parameters.env}}` to the literal `prod`. Which operators can an If/else task use?

A) Only == and !=
B) ==, !=, >, >=, <, <=
C) Arbitrary Python expressions
D) SQL LIKE patterns only

---

## Question 24

*(Section 5: Implementing CI/CD (10%))*

A developer finished testing and wants to remove all jobs, pipelines, and files that their dev-target bundle deployment created. Which command should they run?

A) `databricks bundle validate -t dev`
B) `git push --delete`
C) `databricks bundle destroy -t dev`
D) `databricks workspace delete /`

---

## Question 25

*(Section 7: Governance and Security (15%))*

Who should own production tables in Unity Catalog according to best practice?

A) The metastore admin's personal account
B) No one — ownership should be removed
C) A group (or service principal), so ownership doesn't depend on one person
D) The individual engineer who created the table

---

## Question 26

*(Section 3: Data Transformation and Modeling (22%))*

Executors repeatedly fail with out-of-memory errors during a wide aggregation, even after increasing shuffle partitions. Which configuration lever is most directly relevant next?

A) Decrease the number of shuffle partitions
B) Raise the broadcast threshold
C) Increase `spark.driver.memory` only
D) Increase executor memory (e.g., choose memory-optimized worker instances)

---

## Question 27

*(Section 2: Data Ingestion and Loading (21%))*

A managed connector ingests a SaaS object, and the vendor adds two new fields. What is the expected behaviour of the managed connector?

A) The new fields are written to a separate CSV file
B) Ingestion stops permanently until the pipeline is recreated
C) The destination table is dropped and recreated daily
D) The new fields are detected and added to the destination tables automatically as part of incremental ingestion

---

## Question 28

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

A liquid-clustered table was clustered by `region`, but queries now mostly filter by `customer_id`. What should the team do?

A) Recreate the table partitioned by `customer_id`
B) Drop and reload the table with a new CTAS
C) Run `OPTIMIZE ... ZORDER BY (customer_id)`
D) Run `ALTER TABLE ... CLUSTER BY (customer_id)`; subsequent writes and OPTIMIZE cluster by the new key without recreating the table

---

## Question 29

*(Section 4: Working with Lakeflow Jobs (16%))*

Which statement about retries on a job task is correct?

A) Retries re-run the failed task up to the configured maximum, optionally waiting a minimum interval between attempts
B) Retries re-run the entire job from the first task
C) Retries are unlimited by default
D) Retries fix logic errors in code automatically

---

## Question 30

*(Section 7: Governance and Security (15%))*

Which SQL statement attaches a row filter function `sec.only_ph` to the `country` column of `prod.sales.orders`?

A) `GRANT ROW FILTER sec.only_ph ON prod.sales.orders`
B) `ALTER TABLE prod.sales.orders SET ROW FILTER sec.only_ph ON (country)`
C) `ALTER TABLE prod.sales.orders ALTER COLUMN country SET MASK sec.only_ph`
D) `CREATE VIEW ... WHERE sec.only_ph(country)`

---

## Question 31

*(Section 3: Data Transformation and Modeling (22%))*

Which statement correctly distinguishes a materialized view from a standard view in Unity Catalog?

A) Standard views can only be used in pipelines
B) A materialized view stores precomputed results that are refreshed; a standard view stores only the query and computes results at read time
C) Both store results, but materialized views are faster
D) Materialized views cannot be queried by dashboards

---

## Question 32

*(Section 5: Implementing CI/CD (10%))*

A bundle's job definitions live in `resources/jobs.yml` and pipelines in `resources/pipelines.yml`. How are these files incorporated into the bundle?

A) They must be imported in a notebook
B) Listed via the `include` mapping in `databricks.yml` (e.g., `resources/*.yml`)
C) They're loaded automatically from any folder without configuration
D) They are picked up only if named `databricks.yml`

---

## Question 33

*(Section 2: Data Ingestion and Loading (21%))*

A notebook ingests from an ERP database via JDBC. Where should the database password come from?

A) A comment at the top of the notebook
B) A plain-text widget value
C) A Databricks secret scope via `dbutils.secrets.get(scope, key)`
D) A Python file committed to the Git repository

---

## Question 34

*(Section 3: Data Transformation and Modeling (22%))*

Inside a declarative pipeline, an intermediate dataset is used by two downstream tables but doesn't need to be stored or queried outside the pipeline. Which dataset type is most appropriate?

A) A materialized view
B) A managed table written by a separate job
C) A streaming table
D) A temporary view

---

## Question 35

*(Section 4: Working with Lakeflow Jobs (16%))*

After a nightly refresh, an AI/BI dashboard should update and email a snapshot to stakeholders as part of the same job. Which task type is appropriate for the final step?

A) If/else task
B) Pipeline task
C) Dashboard task
D) Run Job task

---

## Question 36

*(Section 7: Governance and Security (15%))*

An ABAC policy should mask columns tagged `pii=ssn` for all users except members of `compliance`. How is the exception expressed?

A) By removing the tag for compliance users
B) In the policy's principal clause, e.g., `TO all users EXCEPT compliance`
C) By creating a duplicate untagged table for compliance
D) By granting compliance `ALL PRIVILEGES` on the metastore

---

## Question 37

*(Section 1: Databricks Intelligence Platform (6%))*

Which statement correctly compares the cost model of serverless compute with classic compute?

A) Classic compute bills only DBUs; VMs are always free
B) Serverless bills DBUs that include the underlying infrastructure, with no separate cloud VM bill and no idle cluster time; classic bills DBUs plus cloud VM costs for the instances in your account
C) Serverless is free when used for jobs
D) Serverless charges a fixed monthly fee per workspace

---

## Question 38

*(Section 2: Data Ingestion and Loading (21%))*

A bronze table has a JSON string column `body`. The analytics team needs typed columns `order_id STRING` and `total DOUBLE` in silver using a declared schema. Which function should be used?

A) `to_json(body)`
B) `split(body, ',')`
C) `explode(body)`
D) `from_json(body, 'order_id STRING, total DOUBLE')`

---

## Question 39

*(Section 3: Data Transformation and Modeling (22%))*

A team must not lose any invalid rows, but invalid rows also must not reach silver. A data steward will review them. Which design meets this?

A) Use `ON VIOLATION FAIL UPDATE` on silver
B) Write valid rows to silver with expectations that drop invalid rows, and write rows matching the inverse conditions to a separate quarantine table
C) Use `ON VIOLATION DROP ROW` only
D) Use warn-only expectations on silver

---

## Question 40

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

Which built-in Spark feature, enabled by default on Databricks, can automatically split skewed partitions in joins and coalesce small shuffle partitions at runtime?

A) Auto Loader
B) Delta caching
C) Photon
D) Adaptive Query Execution (AQE)

---

## Question 41

*(Section 5: Implementing CI/CD (10%))*

While pulling the latest `main` into their feature branch in a Git folder, an engineer sees that both they and a teammate changed the same lines in `transform.py`. What must happen?

A) The file is deleted
B) Databricks automatically keeps the newest change
C) Resolve the merge conflict by choosing or combining the changes, then commit the resolution
D) The pull is impossible in Git folders

---

## Question 42

*(Section 4: Working with Lakeflow Jobs (16%))*

A file arrival trigger is configured on an external location where a partner uploads large files slowly over several minutes. Runs sometimes start before a multi-file upload completes. Which trigger setting helps?

A) Decrease the task timeout
B) Disable retries
C) Increase the 'wait after last change' setting so the trigger waits until no new files arrive for a period
D) Switch to a continuous trigger

---

## Question 43

*(Section 7: Governance and Security (15%))*

Which tags can drive Unity Catalog ABAC policies?

A) Only tags set by Databricks support
B) Only tags on catalogs
C) Governed tags, whose keys/values and assignment permissions are centrally controlled
D) Any free-form tag added by any user

---

## Question 44

*(Section 2: Data Ingestion and Loading (21%))*

Which statement best describes 'incremental' ingestion on Databricks?

A) Data is always processed record-by-record with sub-second latency
B) Data is ingested only once at table creation
C) Each run processes only data that is new or changed since the previous run, using state such as checkpoints or load history
D) Each run re-reads the entire source and overwrites the target

---

## Question 45

*(Section 3: Data Transformation and Modeling (22%))*

A Delta table has the constraint `CHECK (quantity > 0)`. An INSERT of 1,000 rows contains one row with `quantity = 0`. What is the result?

A) The constraint is automatically removed
B) 999 rows are written and one is dropped
C) All 1,000 rows are written and a warning is logged
D) The entire INSERT fails and no rows are written

---
