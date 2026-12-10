# Associate Exam Bank 2 — Study-Mode Practice Exam (45 Questions)

**Study mode:** every question is followed immediately by its answer, why it's right, why each other option is wrong, and (for many) an explained diagram. For timed blind practice use [`../practice-questions/full-exams/`](../practice-questions/full-exams/index.md).

| Section | Weight | Questions |
|---|---|---|
| [1. Databricks Intelligence Platform](../domain-1-databricks-intelligence-platform/README.md) | 6% | 3 |
| [2. Data Ingestion and Loading](../domain-2-data-ingestion-and-loading/README.md) | 21% | 9 |
| [3. Data Transformation and Modeling](../domain-3-data-transformation-and-modeling/README.md) | 22% | 10 |
| [4. Working with Lakeflow Jobs](../domain-4-working-with-lakeflow-jobs/README.md) | 16% | 7 |
| [5. Implementing CI/CD](../domain-5-implementing-ci-cd/README.md) | 10% | 5 |
| [6. Troubleshooting, Monitoring, and Optimization](../domain-6-troubleshooting-monitoring-optimization/README.md) | 10% | 4 |
| [7. Governance and Security](../domain-7-governance-and-security/README.md) | 15% | 7 |
| **Total** | **100%** | **45** |

Sections are interleaved like the real exam. This bank contains **11 explained diagrams**. All scenarios are distinct from the other banks, the full mock exams, and the domain practice sets.

---

## Question 1

*(Section 3: Data Transformation and Modeling (22%))*

Which code computes total and average order amount per country, naming the outputs `total` and `avg_amount`?

A) `df.withColumn('total', F.sum('amount'))`
B) `df.select(F.sum('amount'), F.avg('amount')).groupBy('country')`
C) `df.groupBy('country').agg(F.sum('amount').alias('total'), F.avg('amount').alias('avg_amount'))`
D) `df.agg('country', 'amount')`

**Correct Answer: C**

**Why correct:** groupBy followed by agg with aliased aggregate expressions produces per-group metrics.

```mermaid
flowchart LR
  R["rows"] --> G["groupBy country"] --> A["agg: sum → total, avg → avg_amount"] --> O["one row per country"]
```

Grouping first defines the buckets; agg then reduces each bucket to the named metrics.

**Why the others are wrong:**
- **A** — Aggregate functions can't be used directly in withColumn without a window.
- **B** — Aggregating before grouping loses the country dimension.
- **D** — Not a valid aggregation call.

Reference: [dataframe-api-and-spark-sql.md](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 2

*(Section 2: Data Ingestion and Loading (21%))*

A team switches Auto Loader from directory listing to file notification mode for an S3 path. What happens in the cloud account (assuming sufficient permissions)?

A) Nothing changes; the option is cosmetic
B) Files are copied to a second bucket
C) The bucket is mounted to DBFS
D) Auto Loader sets up event notifications (e.g., SNS/SQS) so new file events are delivered to the stream instead of listing the directory each batch

**Correct Answer: D**

**Why correct:** File notification mode subscribes to storage events via cloud notification services, avoiding expensive repeated listings.

```mermaid
flowchart LR
  U[New object in S3] --> E[S3 event notification] --> Q[SQS queue]
  Q --> AL[Auto Loader stream] --> T[("bronze")]
```

Instead of listing millions of keys, the stream consumes a queue of 'object created' events, so discovery cost scales with new files, not directory size.

**Why the others are wrong:**
- **A** — Discovery mechanism changes substantively.
- **B** — No data copy is created.
- **C** — Mounts aren't involved.

Reference: [auto-loader.md](../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 3

*(Section 4: Working with Lakeflow Jobs (16%))*

A job must run a notebook against each date in a list produced at run time, but only after a quality check passes. Which combination of tasks should be used?

A) Quality-check task → If/else on its result → For each over the date list
B) A single notebook with nested loops
C) Run Job task alone
D) Two scheduled triggers

**Correct Answer: A**

**Why correct:** Conditional branching (If/else) plus looping (For each) are native control-flow features of Lakeflow Jobs.

```mermaid
flowchart LR
  Q["quality_check<br/>sets passed + dates"] --> C{"If/else: passed == true"}
  C -- true --> F["For each date<br/>→ process_day"]
  C -- false --> N[notify]
```

The check publishes task values; the condition gates the loop; each iteration of For each receives one date via `{{input}}`.

**Why the others are wrong:**
- **B** — Nested loops in one task lose orchestration visibility and per-item retries.
- **C** — Run Job just triggers another job.
- **D** — Triggers start jobs; they don't add control flow.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 4

*(Section 7: Governance and Security (15%))*

An external table `ext.sales.raw` is dropped. A week later the team re-creates a table with the same name and LOCATION. What data will the new table see?

A) No data, because the files were deleted
B) The same files that were at that location, since dropping an external table doesn't delete them
C) Only data written after re-creation
D) A copy restored by UNDROP

**Correct Answer: B**

**Why correct:** External table drops remove metadata only; re-registering the location exposes the existing files.

```mermaid
sequenceDiagram
  participant U as Engineer
  participant UC as Unity Catalog
  participant S as s3://sales/raw
  U->>UC: DROP TABLE ext.sales.raw
  Note over S: files untouched
  U->>UC: CREATE TABLE ext.sales.raw LOCATION 's3://sales/raw'
  UC->>S: register path, read existing files
```

External tables only point at storage; dropping and re-creating the pointer re-exposes the same files.

**Why the others are wrong:**
- **A** — Files aren't deleted for external tables.
- **C** — Existing files are visible.
- **D** — UNDROP isn't involved.

Reference: [object-model-and-securables.md](../../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 5

*(Section 5: Implementing CI/CD (10%))*

Where does a Databricks user configure the Git credential (e.g., a GitHub personal access token or GitHub App) used by Git folders?

A) In a notebook widget
B) In the cluster's Spark config
C) In user settings under Linked accounts / Git integration
D) In the bundle's databricks.yml

**Correct Answer: C**

**Why correct:** Each user links their Git provider credentials in their Databricks settings.

**Why the others are wrong:**
- **A** — Widgets are visible parameters.
- **B** — Spark configs don't hold Git credentials.
- **D** — Bundles don't store personal Git credentials.

Reference: [git-folders.md](../../../01-databricks-fundamentals/devops/git-folders.md) · [Section 5 guide](../domain-5-implementing-ci-cd/README.md)

---

## Question 6

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

A Spark UI stage shows: median shuffle read per task 200 MB, max 210 MB; spill (memory) 150 GB, spill (disk) 45 GB; durations evenly long. Which bottleneck is present?

A) Disk spill from memory pressure
B) Data skew
C) Driver out-of-memory
D) Small files

**Correct Answer: A**

**Why correct:** Even task sizes rule out skew; large spill metrics show data exceeding available execution memory.

**Why the others are wrong:**
- **B** — Skew would show max ≫ median.
- **C** — Driver issues don't appear as executor spill.
- **D** — Small files cause many tiny tasks.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 6 guide](../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 7

*(Section 3: Data Transformation and Modeling (22%))*

A broadcast join causes executor out-of-memory errors because the 'small' table grew to 6 GB. What's the most appropriate change?

A) Collect the table to the driver first
B) Stop broadcasting it (remove the hint or lower/disable the auto-broadcast threshold) so Spark uses a shuffle-based join
C) Increase the broadcast threshold to 10 GB
D) Repartition the small table to 1 partition

**Correct Answer: B**

**Why correct:** Broadcasting requires the table to fit in each executor's memory; a 6 GB table should be joined with a shuffle join instead.

```mermaid
flowchart LR
  S["6 GB table"] -->|"broadcast copies to every executor"| E1["exec 1 OOM"] & E2["exec 2 OOM"]
  S2["shuffle join instead"] --> OK["each executor holds only its partition"]
```

Broadcasting multiplies the table by the number of executors; a shuffle join distributes it instead.

**Why the others are wrong:**
- **A** — Collecting 6 GB to the driver causes driver OOM.
- **C** — That would make the OOM worse.
- **D** — One partition doesn't reduce broadcast size.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 8

*(Section 1: Databricks Intelligence Platform (6%))*

A compliance officer asks where notebooks, query results, and job run outputs are stored, versus where the company's Delta tables are stored, in a classic Databricks workspace. Which description is accurate?

A) Everything, including tables, lives inside notebooks
B) Query results are written into each Delta table's `_delta_log`
C) Tables are stored in the control plane database
D) Workspace assets and system data (notebooks, results, logs) live in workspace storage, separate from Unity Catalog managed/external storage that holds tables and volumes

**Correct Answer: D**

**Why correct:** Databricks separates workspace storage (workspace files and system data like results and revisions) from the cloud storage locations governed by Unity Catalog for tables and volumes.

**Why the others are wrong:**
- **A** — Notebooks contain code and outputs, not table storage.
- **B** — The Delta log tracks table versions, not query results.
- **C** — Table data lives in cloud object storage, not the control plane.

Reference: [architecture-control-and-compute-plane.md](../../../01-databricks-fundamentals/platform/architecture-control-and-compute-plane.md) · [Section 1 guide](../domain-1-databricks-intelligence-platform/README.md)

---

## Question 9

*(Section 2: Data Ingestion and Loading (21%))*

Which statement best compares COPY INTO and Auto Loader?

A) COPY INTO supports streaming triggers; Auto Loader does not
B) Both reload all files on every run
C) Auto Loader can only read Parquet
D) COPY INTO is a re-runnable SQL command suited to thousands of files; Auto Loader is a streaming source that scales to millions of files and offers richer schema evolution

**Correct Answer: D**

**Why correct:** Both are incremental and idempotent, but Auto Loader is designed for very large and continuous file volumes with advanced schema handling.

```mermaid
flowchart LR
  subgraph C["COPY INTO"]
    c1["SQL command"] --> c2["load history in target table"]
  end
  subgraph A["Auto Loader"]
    a1["streaming source cloudFiles"] --> a2["RocksDB file log in checkpoint"]
  end
```

Both skip already-loaded files; they differ in where that memory lives and how far they scale.

**Why the others are wrong:**
- **A** — COPY INTO isn't a streaming source.
- **B** — Both skip previously loaded files.
- **C** — Auto Loader reads many formats.

Reference: [copy-into-and-file-ingestion.md](../../../01-databricks-fundamentals/ingestion/copy-into-and-file-ingestion.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 10

*(Section 4: Working with Lakeflow Jobs (16%))*

A scheduled job is configured with the Quartz cron expression `0 30 6 * * ?` and timezone `Asia/Manila`. When does it run?

A) Every Sunday at 06:30 UTC
B) Every day at 06:30 Manila time
C) On the 30th of each month at 6 AM
D) Every 30 minutes starting at 6 AM

**Correct Answer: B**

**Why correct:** Quartz cron fields are seconds, minutes, hours, day-of-month, month, day-of-week; this is 06:30:00 daily in the configured timezone.

```mermaid
flowchart LR
  C["0 30 6 * * ?"] --> S["sec 0"] --> M["min 30"] --> H["hour 6"] --> D["every day"]
```

Quartz has a seconds field first; reading left to right gives 06:30:00 every day in the configured timezone.

**Why the others are wrong:**
- **A** — The timezone is Manila and day-of-week is `?`.
- **C** — Day-of-month is `*`.
- **D** — That would need a step expression like `0 0/30 6 * * ?`.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 11

*(Section 7: Governance and Security (15%))*

A data steward wants to see all privileges currently granted on schema `prod.finance`. Which command shows this?

A) `LIST prod.finance`
B) `SHOW GRANTS ON SCHEMA prod.finance`
C) `DESCRIBE HISTORY prod.finance`
D) `SHOW TABLES IN prod.finance`

**Correct Answer: B**

**Why correct:** SHOW GRANTS lists principals and privileges on a securable.

**Why the others are wrong:**
- **A** — LIST lists files in a path.
- **C** — DESCRIBE HISTORY applies to tables' versions.
- **D** — SHOW TABLES lists objects.

Reference: [privileges-and-access-control.md](../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 12

*(Section 3: Data Transformation and Modeling (22%))*

A column `items` is an array of structs. A query needs total quantity per order without exploding into multiple rows. Which SQL function helps?

A) `split(items, ',')`
B) `explode(items)`
C) `collect_list(items)`
D) `aggregate(items, 0, (acc, i) -> acc + i.qty)`

**Correct Answer: D**

**Why correct:** Higher-order functions like `aggregate` compute over array elements in place without changing row counts.

**Why the others are wrong:**
- **A** — split works on strings.
- **B** — explode creates multiple rows.
- **C** — collect_list builds arrays from rows (the opposite).

Reference: [dataframe-api-and-spark-sql.md](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 13

*(Section 2: Data Ingestion and Loading (21%))*

Which of the following is a Lakeflow Connect managed connector use case rather than a standard connector use case?

A) Reading files from an SFTP server in custom code
B) Reading a Kafka topic in a Structured Streaming notebook
C) Ingesting Workday reports into UC tables configured through the UI with no code
D) Using Auto Loader on an S3 path

**Correct Answer: C**

**Why correct:** Managed connectors are no-code, fully managed ingestion from SaaS apps and databases.

**Why the others are wrong:**
- **A** — Custom SFTP code is not a managed connector.
- **B** — Kafka is read with a standard source in your code.
- **D** — Auto Loader is a standard connector.

Reference: [lakeflow-connect.md](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 14

*(Section 5: Implementing CI/CD (10%))*

A bundle defines a job once in `resources/job.yml`. In the prod target the job needs 8 workers instead of 2. What's the right way to express this?

A) Copy job.yml to job_prod.yml
B) Create a separate repository for prod
C) Edit the job in the prod UI after deployment
D) Add a target-level `resources.jobs.<job>` override in `targets.prod` (or use a variable for worker count)

**Correct Answer: D**

**Why correct:** Targets can override specific resource fields, keeping a single definition with environment-specific differences.

```mermaid
flowchart LR
  J["resources/job.yml<br/>num_workers: 2"] --> D["deploy -t dev → 2 workers"]
  J --> P["targets.prod override<br/>num_workers: 8"] --> PD["deploy -t prod → 8 workers"]
```

The base resource is merged with target overrides at deploy time, so only the differing field is declared for prod.

**Why the others are wrong:**
- **A** — Duplicated files drift.
- **B** — Separate repos duplicate code.
- **C** — Manual edits are overwritten and untracked.

Reference: [declarative-automation-bundles.md](../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 5 guide](../domain-5-implementing-ci-cd/README.md)

---

## Question 15

*(Section 3: Data Transformation and Modeling (22%))*

In a medallion architecture, where should de-duplication, type casting, and conformance of entities from multiple sources typically occur?

A) Silver
B) Gold
C) Bronze
D) In the source systems

**Correct Answer: A**

**Why correct:** Bronze keeps raw data; silver is cleaned, de-duplicated, typed, and conformed; gold shapes data for consumption.

```mermaid
flowchart LR
  B["Bronze: raw, as-ingested"] --> S["Silver: cleaned, typed, deduped, conformed"] --> G["Gold: aggregates & business models"]
```

Each layer has a distinct responsibility; putting cleansing in silver keeps bronze replayable and gold focused on consumption.

**Why the others are wrong:**
- **B** — Gold builds on clean silver data.
- **C** — Bronze should preserve raw data for replay.
- **D** — Source systems are outside the lakehouse's control.

Reference: [medallion-and-dimensional-modeling.md](../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 16

*(Section 4: Working with Lakeflow Jobs (16%))*

An engineer wants a job task's notebook to read a parameter called `run_date` passed at run time. Which code reads it?

A) `spark.conf.get('run_date')`
B) `dbutils.secrets.get('run_date')`
C) `dbutils.widgets.get('run_date')`
D) `os.environ['run_date']`

**Correct Answer: C**

**Why correct:** Notebook task parameters are exposed as widgets.

**Why the others are wrong:**
- **A** — Spark confs aren't where job parameters are delivered.
- **B** — Secrets store credentials, not parameters.
- **D** — Job parameters aren't set as environment variables for notebooks.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 17

*(Section 7: Governance and Security (15%))*

Which principal type should be used for production pipelines and jobs so they don't depend on a human account?

A) Service principal
B) Individual user
C) Account admin
D) Anonymous principal

**Correct Answer: A**

**Why correct:** Service principals are non-human identities for automation, managed independently of employees.

```mermaid
flowchart LR
  H["human user"] -.->|"leaves company → jobs break"| X["❌"]
  SP["service principal"] --> J["jobs, pipelines, CI/CD"] --> OK["✅ stable identity"]
```

Automation identities outlive employees and can be granted exactly the privileges the workload needs.

**Why the others are wrong:**
- **B** — Users leave or change roles.
- **C** — Admin accounts are over-privileged.
- **D** — No anonymous principal exists for this.

Reference: [privileges-and-access-control.md](../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 18

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

An engineer wants to know the failure rate of a job over the last 30 runs from the UI. Where is this most easily assessed?

A) The cluster's Spark UI Storage tab
B) The job's runs list / matrix view showing status of recent runs
C) The Git folder log
D) The SQL editor's query history

**Correct Answer: B**

**Why correct:** The Jobs UI lists recent runs and statuses; the matrix view shows per-task outcomes across runs.

**Why the others are wrong:**
- **A** — Storage tab shows cached data.
- **C** — Git logs show commits.
- **D** — Query history covers SQL warehouse queries.

Reference: [monitoring-alerts-and-event-logs.md](../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Section 6 guide](../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 19

*(Section 2: Data Ingestion and Loading (21%))*

A REST API returns deeply nested JSON whose structure changes frequently. Bronze must accept new fields without schema errors while keeping queries reasonably fast. Which column type is best suited for the raw payload?

A) BINARY
B) A fixed STRUCT schema
C) STRING with regex parsing
D) VARIANT

**Correct Answer: D**

**Why correct:** VARIANT stores semi-structured data flexibly in an efficient binary form, accepting new fields without schema changes and supporting fast path extraction.

```mermaid
flowchart LR
  J["JSON v1, v2, v3 shapes"] --> V[("bronze VARIANT column")]
  V -->|"v:path::type"| S[("typed silver")]
```

VARIANT accepts every shape without schema errors; silver extracts the stable fields into typed columns.

**Why the others are wrong:**
- **A** — Binary blobs aren't queryable.
- **B** — A fixed STRUCT fails or loses data when the structure changes.
- **C** — Regex parsing is fragile and slow.

Reference: [semi-structured-variant-and-ai-functions.md](../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 20

*(Section 3: Data Transformation and Modeling (22%))*

Which statement about streaming tables vs materialized views in Lakeflow pipelines is correct?

A) Materialized views can only read streaming sources
B) Streaming tables recompute their entire result every update
C) Both are views that store no data
D) Streaming tables process each new source record once (append semantics); materialized views keep results consistent with source state, refreshing incrementally when possible

**Correct Answer: D**

**Why correct:** ST = incremental append processing; MV = maintained query results reflecting the current source state.

**Why the others are wrong:**
- **A** — MVs read batch semantics, not only streams.
- **B** — That describes full recomputation, not STs.
- **C** — Both persist data.

Reference: [lakeflow-declarative-pipelines.md](../../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 21

*(Section 1: Databricks Intelligence Platform (6%))*

Which access mode should an all-purpose cluster use so that multiple users can share it while Unity Catalog enforces per-user permissions and isolation?

A) Dedicated access mode assigned to one user
B) No isolation shared
C) Standard access mode (formerly Shared)
D) Any mode — UC ignores access modes

**Correct Answer: C**

**Why correct:** Standard access mode supports multiple users with UC enforcement and user isolation.

**Why the others are wrong:**
- **A** — Dedicated mode is for a single user or group.
- **B** — No isolation shared is legacy and not Unity Catalog compatible.
- **D** — Access mode determines UC compatibility and isolation.

Reference: [compute-options.md](../../../01-databricks-fundamentals/platform/compute-options.md) · [Section 1 guide](../domain-1-databricks-intelligence-platform/README.md)

---

## Question 22

*(Section 2: Data Ingestion and Loading (21%))*

A data engineer must land raw partner files somewhere governed by Unity Catalog so access is controlled and audited. What should they use instead of the DBFS root?

A) The `/tmp` directory
B) A local driver folder
C) A Unity Catalog volume
D) A notebook attachment

**Correct Answer: C**

**Why correct:** Volumes are UC securables for files, providing governance, permissions, and auditing.

**Why the others are wrong:**
- **A** — /tmp is ephemeral and ungoverned.
- **B** — Driver local storage is ephemeral and ungoverned.
- **D** — Notebook attachments aren't a data storage mechanism.

Reference: [workspace-notebooks-and-volumes.md](../../../01-databricks-fundamentals/platform/workspace-notebooks-and-volumes.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 23

*(Section 4: Working with Lakeflow Jobs (16%))*

A job has three tasks: `bronze` (pipeline), `silver_quality` (SQL), and `report` (dashboard). `report` should run only if `silver_quality` succeeded, while a `notify_failure` task should run if any task failed. Which configuration is correct?

A) `report` depends on `silver_quality` (ALL_SUCCESS); `notify_failure` depends on all tasks with run-if AT_LEAST_ONE_FAILED
B) `notify_failure` uses ALL_SUCCESS
C) `report` uses AT_LEAST_ONE_FAILED
D) Both tasks use ALL_DONE

**Correct Answer: A**

**Why correct:** ALL_SUCCESS gates the report on success; AT_LEAST_ONE_FAILED triggers failure handling.

**Why the others are wrong:**
- **B** — That would notify only on full success.
- **C** — That would run the report only on failure.
- **D** — ALL_DONE would run report even after failures.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 24

*(Section 5: Implementing CI/CD (10%))*

Which tool deploys Declarative Automation Bundles from a CI system?

A) dbutils.fs
B) The Databricks CLI (`databricks bundle ...`)
C) Catalog Explorer
D) The Spark UI

**Correct Answer: B**

**Why correct:** Bundle commands are part of the Databricks CLI, which CI pipelines install and run.

**Why the others are wrong:**
- **A** — dbutils.fs manages files from notebooks.
- **C** — Catalog Explorer manages data objects.
- **D** — Spark UI is for monitoring queries.

Reference: [cli-sdk-rest-api.md](../../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md) · [Section 5 guide](../domain-5-implementing-ci-cd/README.md)

---

## Question 25

*(Section 7: Governance and Security (15%))*

Which statement about row filters is correct?

A) Row filters change column values
B) Row filters only apply to the table owner
C) Row filters physically delete rows from the table
D) A row filter is a SQL UDF returning BOOLEAN that is evaluated for each row; only rows returning TRUE are visible to the querying user

**Correct Answer: D**

**Why correct:** Row filters evaluate per row at query time, using the caller's identity to decide visibility.

**Why the others are wrong:**
- **A** — Column masks change values.
- **B** — They apply to queriers broadly (subject to logic).
- **C** — Data remains intact; visibility is filtered.

Reference: [row-filters-column-masks-and-abac.md](../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 26

*(Section 3: Data Transformation and Modeling (22%))*

Which Python decorator in a declarative pipeline drops rows that violate any of several rules defined in a dictionary?

A) `@dp.expect_all(rules)`
B) `@dp.table(drop=True)`
C) `@dp.expect_or_fail('r', 'cond')`
D) `@dp.expect_all_or_drop(rules)`

**Correct Answer: D**

**Why correct:** `expect_all_or_drop` applies multiple rules and drops rows violating any of them.

**Why the others are wrong:**
- **A** — expect_all only warns.
- **B** — Not a valid parameter.
- **C** — expect_or_fail stops the update on violation.

Reference: [data-quality-expectations.md](../../../01-databricks-fundamentals/pipelines/data-quality-expectations.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 27

*(Section 2: Data Ingestion and Loading (21%))*

A team wants Auto Loader to infer most column types but force `customer_id` to remain a STRING (it has leading zeros) and `amount` to be DECIMAL(12,2). What should they configure?

A) `cloudFiles.schemaHints = 'customer_id STRING, amount DECIMAL(12,2)'`
B) `cloudFiles.format = 'text'`
C) `mergeSchema = 'true'`
D) `cloudFiles.schemaEvolutionMode = 'none'`

**Correct Answer: A**

**Why correct:** Schema hints override inferred types for specific columns while keeping inference for the rest.

**Why the others are wrong:**
- **B** — Reading as text loses structure.
- **C** — mergeSchema controls adding columns at write time.
- **D** — That controls evolution, not types.

Reference: [auto-loader.md](../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 28

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

What does `CLUSTER BY AUTO` do on a Unity Catalog managed table?

A) Clusters the table once at creation and never again
B) Disables clustering
C) Partitions the table by every column
D) Lets Databricks choose and evolve liquid clustering keys based on observed query patterns (with predictive optimization)

**Correct Answer: D**

**Why correct:** Automatic liquid clustering selects keys from workload telemetry and adjusts them over time.

**Why the others are wrong:**
- **A** — It is ongoing and adaptive.
- **B** — It enables clustering.
- **C** — It doesn't partition by every column.

Reference: [table-layout-and-optimization.md](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 6 guide](../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 29

*(Section 4: Working with Lakeflow Jobs (16%))*

Which trigger is the best fit for a job that ingests from a volume where an upstream system drops a file once per hour at an unpredictable minute?

A) Scheduled trigger at minute 0 of every hour
B) File arrival trigger
C) Table update trigger on a downstream gold table
D) Continuous trigger

**Correct Answer: B**

**Why correct:** File arrival starts the run as soon as the file lands, regardless of the exact minute.

**Why the others are wrong:**
- **A** — A fixed minute may fire before the file arrives.
- **C** — Gold updates happen after this job, not before.
- **D** — Continuous is wasteful for hourly files.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 30

*(Section 7: Governance and Security (15%))*

A team needs to mask the `iban` column in a single, highly sensitive table, for all users except `treasury`. No other tables have similar columns. What's the simplest approach?

A) Create a separate copy of the table without iban
B) Create an account-wide ABAC policy with new governed tags
C) Encrypt the whole table
D) Attach a column mask function directly to the `iban` column

**Correct Answer: D**

**Why correct:** For one column on one table, a directly attached mask is simplest; ABAC shines at scale.

**Why the others are wrong:**
- **A** — Copies add maintenance.
- **B** — ABAC works but is heavier than needed for a single column.
- **C** — Encryption doesn't provide role-based display.

Reference: [row-filters-column-masks-and-abac.md](../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 31

*(Section 3: Data Transformation and Modeling (22%))*

A data engineer must replace only the rows for `order_date = '2026-12-09'` in a Delta table with corrected data, atomically, without touching other dates. Which statement fits?

A) `INSERT INTO t REPLACE WHERE order_date = '2026-12-09' SELECT * FROM corrected`
B) `INSERT OVERWRITE t SELECT * FROM corrected`
C) `CREATE OR REPLACE TABLE t AS SELECT * FROM corrected`
D) `DELETE FROM t` then `INSERT`

**Correct Answer: A**

**Why correct:** REPLACE WHERE atomically replaces rows matching the predicate with the query results.

**Why the others are wrong:**
- **B** — INSERT OVERWRITE replaces the entire table.
- **C** — Replacing the table loses other dates.
- **D** — Deleting everything loses other dates.

Reference: [delta-lake-core.md](../../../01-databricks-fundamentals/delta-lake/delta-lake-core.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 32

*(Section 5: Implementing CI/CD (10%))*

A team adopts bundles but already has a production job created manually in the UI. How can they bring it under bundle management without recreating it from scratch?

A) Copy the job's run output into the bundle
B) Use `databricks bundle generate job --existing-job-id <id>` to produce YAML, then bind/deploy it
C) Delete the job and wait for the bundle to recreate it automatically
D) Export the job as HTML

**Correct Answer: B**

**Why correct:** The CLI can generate bundle configuration from existing resources, and bind them so future deploys manage them.

**Why the others are wrong:**
- **A** — Run output isn't job configuration.
- **C** — Deleting loses history and isn't required.
- **D** — HTML exports aren't configuration.

Reference: [declarative-automation-bundles.md](../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 5 guide](../domain-5-implementing-ci-cd/README.md)

---

## Question 33

*(Section 2: Data Ingestion and Loading (21%))*

A team needs to call an internal ODBC-only system and land results in Unity Catalog nightly. No connector exists. Which approach aligns with the exam guide's ingestion options?

A) Use an ODBC/JDBC client in a notebook task to extract data and write to a UC table or volume, orchestrated by Lakeflow Jobs
B) Use OpenSharing
C) Use a managed Salesforce connector
D) Ask analysts to export CSVs manually

**Correct Answer: A**

**Why correct:** The guide explicitly includes JDBC/ODBC or REST clients in notebooks, orchestrated by Lakeflow Jobs, for sources without connectors.

**Why the others are wrong:**
- **B** — Sharing is for data already in a lakehouse.
- **C** — Salesforce connector doesn't apply.
- **D** — Manual exports aren't automated.

Reference: [lakeflow-connect.md](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 34

*(Section 3: Data Transformation and Modeling (22%))*

A notebook reads a large table and then calls `display(df.limit(10))`, `df.count()`, and `df.write.saveAsTable(...)`. How many separate Spark actions are triggered?

A) Ten
B) Zero, because Spark is lazy
C) Three
D) One

**Correct Answer: C**

**Why correct:** Each of display, count, and write is an action that triggers execution; transformations alone are lazy.

**Why the others are wrong:**
- **A** — The limit value isn't the number of actions.
- **B** — Actions force execution.
- **D** — Each action runs separately.

Reference: [dataframe-api-and-spark-sql.md](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 35

*(Section 4: Working with Lakeflow Jobs (16%))*

A data engineer wants a job to run a Python wheel's entry point `main` from package `sales_etl` on serverless compute. Which task type is appropriate?

A) Dashboard task
B) Pipeline task
C) Python wheel task
D) SQL task

**Correct Answer: C**

**Why correct:** Python wheel tasks execute a packaged entry point, with the wheel installed in the task's environment.

**Why the others are wrong:**
- **A** — Dashboard tasks refresh dashboards.
- **B** — Pipeline tasks run declarative pipelines.
- **D** — SQL tasks run SQL.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 36

*(Section 7: Governance and Security (15%))*

Which object binds a cloud storage path to a storage credential so that Unity Catalog can authorize access to that path?

A) Share
B) Volume
C) Connection
D) External location

**Correct Answer: D**

**Why correct:** External locations combine a storage path with a storage credential; privileges on the location govern use of that path.

**Why the others are wrong:**
- **A** — Shares are for OpenSharing.
- **B** — Volumes govern files but sit on top of managed storage or external locations.
- **C** — Connections are for federated databases.

Reference: [object-model-and-securables.md](../../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 37

*(Section 1: Databricks Intelligence Platform (6%))*

Which capability is provided by Photon?

A) Automatic file ingestion from cloud storage
B) Version history of tables
C) Faster execution of SQL and DataFrame workloads using a vectorized native engine
D) Fine-grained access control on tables

**Correct Answer: C**

**Why correct:** Photon is Databricks' vectorized query engine that accelerates SQL/DataFrame operations.

**Why the others are wrong:**
- **A** — That's Auto Loader.
- **B** — That's Delta Lake.
- **D** — That's Unity Catalog.

Reference: [lakehouse-and-data-intelligence-platform.md](../../../01-databricks-fundamentals/platform/lakehouse-and-data-intelligence-platform.md) · [Section 1 guide](../domain-1-databricks-intelligence-platform/README.md)

---

## Question 38

*(Section 2: Data Ingestion and Loading (21%))*

A source system sends a daily full snapshot file of a 2 GB reference table. The table changes slowly. What is a reasonable ingestion choice?

A) Lakehouse Federation
B) A Kafka topic per row
C) A continuous stream with a 1-second trigger
D) Batch-load the snapshot daily (e.g., COPY INTO or a scheduled job writing a new version) — streaming adds little value here

**Correct Answer: D**

**Why correct:** Infrequent full snapshots fit batch loading; continuous processing provides no benefit.

**Why the others are wrong:**
- **A** — Federation queries databases, not snapshot files.
- **B** — Unnecessary infrastructure.
- **C** — Continuous compute is wasteful for one daily file.

Reference: [08-batch-streaming-and-cdc.md](../../../00-foundations/08-batch-streaming-and-cdc.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 39

*(Section 3: Data Transformation and Modeling (22%))*

Which change most directly reduces the amount of data shuffled in a join between a large fact table and a large dimension when the query only needs dimension rows for one country?

A) Add `ORDER BY` before the join
B) Use UNION instead of JOIN
C) Increase executor memory
D) Filter the dimension to that country (and select only needed columns) before the join

**Correct Answer: D**

**Why correct:** Filtering and projecting early reduces rows/columns that must be shuffled (and may allow broadcast).

**Why the others are wrong:**
- **A** — Sorting adds work.
- **B** — UNION doesn't perform a join.
- **C** — More memory doesn't reduce data volume.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 40

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

A Python task fails with `ModuleNotFoundError: No module named 'great_expectations'` when run as a serverless job, although it works in the developer's notebook after `%pip install`. What's the fix?

A) Rerun the job until it works
B) Increase serverless performance mode
C) Install it via a cluster init script
D) Add the library to the job task's serverless environment dependencies

**Correct Answer: D**

**Why correct:** Notebook-scoped installs don't carry into job runs; dependencies must be declared in the task's environment.

**Why the others are wrong:**
- **A** — Reruns won't install the missing package.
- **B** — Performance mode doesn't install libraries.
- **C** — Serverless doesn't support init scripts.

Reference: [compute-options.md](../../../01-databricks-fundamentals/platform/compute-options.md) · [Section 6 guide](../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 41

*(Section 5: Implementing CI/CD (10%))*

Which is a benefit of using Declarative Automation Bundles over clicking jobs together in the UI?

A) Bundles remove the need for Unity Catalog
B) Bundles allow jobs to run without compute
C) Job and pipeline definitions are version-controlled, reviewable, and deployed identically to each environment
D) Bundles make jobs run faster

**Correct Answer: C**

**Why correct:** Bundles treat Databricks resources as code — reviewable, repeatable, environment-aware deployments.

**Why the others are wrong:**
- **A** — Governance is still provided by UC.
- **B** — Jobs always need compute.
- **D** — Performance is unchanged.

Reference: [declarative-automation-bundles.md](../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 5 guide](../domain-5-implementing-ci-cd/README.md)

---

## Question 42

*(Section 4: Working with Lakeflow Jobs (16%))*

What is the effect of setting `max_retries = 2` on a job task that fails three times in a row?

A) Downstream tasks run despite the failure
B) The whole job restarts twice
C) The task runs indefinitely until success
D) The task runs up to three times in total (initial attempt + two retries) and then the task fails

**Correct Answer: D**

**Why correct:** max_retries counts additional attempts after the first; after exhausting them the task is marked failed.

**Why the others are wrong:**
- **A** — With default run-if, downstream tasks won't run.
- **B** — Retries apply to the task, not the whole job.
- **C** — Retries are bounded.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 43

*(Section 7: Governance and Security (15%))*

Which function inside a mask or filter returns the identity (email) of the user running the query?

A) `current_user()`
B) `is_account_group_member()`
C) `current_catalog()`
D) `session_user_group()`

**Correct Answer: A**

**Why correct:** current_user() returns the executing principal; is_account_group_member checks group membership.

**Why the others are wrong:**
- **B** — It returns a boolean membership check.
- **C** — Returns the current catalog name.
- **D** — Not a built-in function.

Reference: [row-filters-column-masks-and-abac.md](../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 44

*(Section 2: Data Ingestion and Loading (21%))*

A data engineer accidentally deletes the checkpoint directory of a running Auto Loader stream and restarts it with `cloudFiles.includeExistingFiles` at its default. What happens?

A) Nothing — progress is stored in the target table
B) The stream treats it as a new stream and re-ingests all files in the path, likely creating duplicates
C) Only files from the last hour are reloaded
D) The stream fails permanently

**Correct Answer: B**

**Why correct:** File tracking lives in the checkpoint; without it, Auto Loader starts fresh and (by default) processes existing files again.

**Why the others are wrong:**
- **A** — Auto Loader doesn't track progress in the target table.
- **C** — There's no time-window behaviour.
- **D** — It starts, but reprocesses everything.

Reference: [auto-loader.md](../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 45

*(Section 3: Data Transformation and Modeling (22%))*

Which gold object is most suitable to give BI users a curated, wide denormalized table rebuilt nightly by a scheduled job with custom MERGE logic?

A) A temporary view
B) A managed Delta table (BI table) maintained by the job
C) A metric view
D) A streaming table

**Correct Answer: B**

**Why correct:** When custom logic (e.g., MERGE) is required in a scheduled job, a regular managed table is appropriate for BI consumption.

**Why the others are wrong:**
- **A** — Temporary views aren't persisted or shareable.
- **C** — Metric views define measures; they don't persist denormalized data.
- **D** — Streaming tables suit incremental append processing in pipelines.

Reference: [medallion-and-dimensional-modeling.md](../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

<!-- visuals:start -->
---

## Visual review — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — The whole platform on one page — Data Intelligence Platform reference architecture (AWS)

![Databricks Data Intelligence Platform reference architecture on AWS: sources, ingest, transform, query/process, serve, analyse, integrate](../../../diagrams/assets/databricks-reference-architecture-aws.png)

*Source: [Databricks docs — Reference architecture (AWS)](https://docs.databricks.com/aws/en/lakehouse-architecture/reference). Local copy in this repo: [`diagrams/assets/databricks-reference-architecture-aws.png`](../../../diagrams/assets/databricks-reference-architecture-aws.png); official image: [link](https://docs.databricks.com/aws/en/assets/images/ref-arch-overview-aws-ac9ab19c5534d2f74eea7e38734be4cb.png).*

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
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **Lakeflow Jobs** | Databricks' orchestrator (formerly Workflows): runs tasks on a schedule or trigger, in dependency order, with retries and alerts. | Automating production pipelines. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
| **DataFrame** | A table-like object in code (rows and named columns) that Spark processes in parallel. | The main way to transform data in Python/Scala; same engine as SQL. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Auto Loader** | Databricks' incremental file ingester (`cloudFiles` source): finds and loads only new files from cloud storage. | Ingesting landing-zone files reliably at any scale, with schema inference and evolution. |
| **Cloud object storage** | Cheap, unlimited file storage in the cloud (Amazon S3 on AWS). | Where all your table data physically lives, in your own cloud account. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
<!-- terms:end -->
