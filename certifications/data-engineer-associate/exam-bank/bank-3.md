# Associate Exam Bank 3 — Study-Mode Practice Exam (45 Questions)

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

Given a DataFrame with a `full_name` column like `Santos, Ana`, which code creates `last_name` and `first_name` columns?

A) `df.withColumnRenamed('full_name', 'last_name')`
B) `df.withColumn('parts', F.split('full_name', ', ')).withColumn('last_name', F.col('parts')[0]).withColumn('first_name', F.col('parts')[1]).drop('parts')`
C) `df.select(F.concat('full_name'))`
D) `df.explode('full_name')`

**Correct Answer: B**

**Why correct:** split creates an array; indexing picks parts; the helper column is dropped.

**Why the others are wrong:**
- **A** — Renaming doesn't split values.
- **C** — concat joins strings rather than splitting.
- **D** — explode needs arrays and isn't a DataFrame method.

Reference: [dataframe-api-and-spark-sql.md](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 2

*(Section 2: Data Ingestion and Loading (21%))*

An Auto Loader stream configured with `failOnNewColumns` stops because the source added a column `promo_id`. The data owner approves adding it. What must the engineer do?

A) Just restart the stream; it will add the column automatically
B) Delete the target table
C) Update the schema (e.g., provide an updated schema/hints or change mode), then restart the stream
D) Switch the format to text

**Correct Answer: C**

**Why correct:** failOnNewColumns doesn't evolve automatically; an engineer must change the schema or configuration before restarting.

```mermaid
flowchart LR
  N["new column promo_id"] --> F["failOnNewColumns:<br/>stream fails"] --> H["human approves &<br/>updates schema/config"] --> R["restart → promo_id ingested"]
```

Unlike addNewColumns, this mode requires an explicit change before the stream can continue, enforcing a manual approval step.

**Why the others are wrong:**
- **A** — That's the addNewColumns behaviour.
- **B** — Deleting the table loses data.
- **D** — Text format discards structure.

Reference: [auto-loader.md](../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 3

*(Section 4: Working with Lakeflow Jobs (16%))*

A team wants job runs to start automatically when the `prod.silver.orders` table is updated by an upstream pipeline but at most once every 15 minutes even if updates are frequent. Which configuration fits?

A) A table update trigger with a minimum time between triggers of 15 minutes
B) A continuous trigger
C) A file arrival trigger on the table's storage path
D) A scheduled trigger every minute

**Correct Answer: A**

**Why correct:** Table update triggers can enforce a minimum interval between runs to avoid excessive triggering.

```mermaid
flowchart LR
  U1["update 10:01"] --> T{"table update trigger<br/>min interval 15 min"}
  U2["update 10:05"] --> T
  U3["update 10:12"] --> T
  T --> R["run at 10:01, next eligible 10:16"]
```

Updates within the cooldown are coalesced into the next eligible run, balancing freshness and cost.

**Why the others are wrong:**
- **B** — Continuous runs regardless of updates.
- **C** — Managed table storage paths aren't meant for file triggers.
- **D** — Frequent schedules waste runs.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 4

*(Section 7: Governance and Security (15%))*

Which statement correctly describes managed and external tables in Unity Catalog?

A) Managed: UC manages governance and storage lifecycle; External: UC manages governance while data lives at a user-specified path
B) Both delete data on DROP
C) Managed tables can't be queried by SQL warehouses
D) External tables are automatically optimized by predictive optimization

**Correct Answer: A**

**Why correct:** Managed tables have UC-controlled storage; external tables reference your paths and keep data on drop.

```mermaid
flowchart LR
  UC{{Unity Catalog}} --> M["Managed: governance + storage lifecycle"]
  UC --> E["External: governance only<br/>(data at your LOCATION)"]
```

UC always governs access; whether it also owns the files is the managed/external distinction.

**Why the others are wrong:**
- **B** — External drops keep data.
- **C** — Managed tables are fully queryable.
- **D** — Predictive optimization targets managed tables.

Reference: [object-model-and-securables.md](../../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 5

*(Section 5: Implementing CI/CD (10%))*

Which practice is recommended for teams using Git folders?

A) Developers commit directly to main to save time
B) Production jobs reference developers' personal folders
C) Each developer uses their own Git folder (working copy) on feature branches; shared production code is deployed by CI/CD
D) All developers edit the same Git folder simultaneously

**Correct Answer: C**

**Why correct:** Personal working copies avoid conflicts; CI/CD deploys reviewed code to production.

**Why the others are wrong:**
- **A** — Bypasses review.
- **B** — Production shouldn't depend on personal folders.
- **D** — Shared working copies create conflicts.

Reference: [git-folders.md](../../../01-databricks-fundamentals/devops/git-folders.md) · [Section 5 guide](../domain-5-implementing-ci-cd/README.md)

---

## Question 6

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

Which pattern in the Spark UI indicates data skew in an aggregation stage?

A) All tasks finish within a second of each other
B) A few tasks take dramatically longer and process far more records than the median task
C) Many idle executors at the end of every stage due to autoscaling
D) Zero shuffle read

**Correct Answer: B**

**Why correct:** Skew shows as outlier tasks with disproportionately large inputs.

```mermaid
flowchart LR
  t1["task 1: 5 s"] --- t2["task 2: 6 s"] --- t3["task 3: 5 s"] --- t4["task 4: 17 min ⚠️ hot key"]
```

Most tasks finish quickly while one processes the hot key's data; the stage waits for that straggler.

**Why the others are wrong:**
- **A** — Uniform durations indicate no skew.
- **C** — Idle executors can be a symptom but not the defining signal.
- **D** — Skew in aggregations involves shuffle.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 6 guide](../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 7

*(Section 3: Data Transformation and Modeling (22%))*

An analyst needs the number of distinct products sold per day, and exact counts are required for finance reconciliation. Which expression is correct?

A) `F.sum('product_id')`
B) `F.approx_count_distinct('product_id')`
C) `F.count('product_id')`
D) `F.countDistinct('product_id')` within `groupBy('day')`

**Correct Answer: D**

**Why correct:** Exact requirements call for countDistinct; approximate functions are for tolerant use cases.

**Why the others are wrong:**
- **A** — Summing IDs is meaningless.
- **B** — Approximate counts may differ slightly — unacceptable for reconciliation.
- **C** — count includes duplicates.

Reference: [dataframe-api-and-spark-sql.md](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 8

*(Section 1: Databricks Intelligence Platform (6%))*

What is the fully qualified name format for a table governed by Unity Catalog?

A) `metastore.table`
B) `workspace.database.table`
C) `schema.table` only
D) `catalog.schema.table`

**Correct Answer: D**

**Why correct:** Unity Catalog uses a three-level namespace: catalog, schema, then object.

**Why the others are wrong:**
- **A** — The metastore isn't referenced in names.
- **B** — Workspaces aren't part of the namespace.
- **C** — Two-level names refer to the default catalog; the full form is three-level.

Reference: [object-model-and-securables.md](../../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md) · [Section 1 guide](../domain-1-databricks-intelligence-platform/README.md)

---

## Question 9

*(Section 2: Data Ingestion and Loading (21%))*

Which SQL loads only `.json` files from a volume folder that also contains `.tmp` files?

A) `COPY INTO t FROM '/Volumes/m/r/in/' FILEFORMAT = JSON PATTERN = '*.json'`
B) `COPY INTO t FROM '/Volumes/m/r/in/*.tmp' FILEFORMAT = JSON`
C) `COPY INTO t FROM '/Volumes/m/r/in/' FILEFORMAT = JSON COPY_OPTIONS ('force'='true')`
D) `COPY INTO t FROM '/Volumes/m/r/in/' FILEFORMAT = TEXT`

**Correct Answer: A**

**Why correct:** PATTERN applies a glob filter so only matching files are loaded.

**Why the others are wrong:**
- **B** — This targets the .tmp files.
- **C** — force reloads files; it doesn't filter.
- **D** — TEXT format won't parse JSON fields.

Reference: [copy-into-and-file-ingestion.md](../../../01-databricks-fundamentals/ingestion/copy-into-and-file-ingestion.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 10

*(Section 4: Working with Lakeflow Jobs (16%))*

A notebook task should process a different country per run, passed as a job parameter `country` with default `PH`. How should the notebook access it?

A) Define/read a widget `country` via `dbutils.widgets.get('country')`; job parameters are pushed to tasks
B) Read `spark.conf.get('job.country')`
C) Parse the job name
D) Hard-code `country = 'PH'`

**Correct Answer: A**

**Why correct:** Job parameters flow to notebook tasks as widget values.

**Why the others are wrong:**
- **B** — Not how parameters are delivered.
- **C** — Fragile and unnecessary.
- **D** — Hard-coding prevents parameterization.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 11

*(Section 7: Governance and Security (15%))*

To allow the `analysts` group to call the UC function `prod.util.normalize_phone` in queries, which privilege is required (besides USE privileges)?

A) MODIFY on the function
B) EXECUTE on the function
C) SELECT on the function
D) CREATE FUNCTION on the schema

**Correct Answer: B**

**Why correct:** EXECUTE allows invoking UC functions.

**Why the others are wrong:**
- **A** — MODIFY applies to table data.
- **C** — SELECT applies to tables/views.
- **D** — CREATE FUNCTION allows creating, not calling.

Reference: [privileges-and-access-control.md](../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 12

*(Section 3: Data Transformation and Modeling (22%))*

A data engineer suspects a slow join is due to Spark not broadcasting a small table. How can they confirm the physical join strategy?

A) Run `DESCRIBE HISTORY` on the small table
B) Run `df.explain()` (or check the SQL tab/query profile) and look for BroadcastHashJoin vs SortMergeJoin
C) Check the notebook's revision history
D) Look at the cluster's event log only

**Correct Answer: B**

**Why correct:** Explain output and the visual plan show which join operator Spark selected.

```mermaid
flowchart LR
  P["df.explain()"] --> A{"Join operator?"}
  A -- BroadcastHashJoin --> OK["small side broadcast ✅"]
  A -- SortMergeJoin --> FIX["consider broadcast hint /<br/>threshold if side is small"]
```

The physical plan names the join operator; a SortMergeJoin with a tiny side indicates a missed broadcast opportunity.

**Why the others are wrong:**
- **A** — Table history shows versions, not query plans.
- **C** — Revision history shows code changes.
- **D** — Cluster events cover lifecycle, not plans.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 13

*(Section 2: Data Ingestion and Loading (21%))*

A team must choose between Lakehouse Federation and Lakeflow Connect for a heavily queried 5 TB operational database that powers hundreds of dashboard queries per hour. Which is better and why?

A) Federation, because it creates Delta copies automatically
B) Federation, because it always outperforms ingestion
C) Neither — use the upload UI
D) Lakeflow Connect ingestion, because copying data into Delta avoids loading the source on every query and scales for heavy analytics

**Correct Answer: D**

**Why correct:** Federation queries the source live (good for ad hoc/light use), while frequent heavy analytics should run on ingested Delta tables.

```mermaid
flowchart TB
  subgraph Fed["Federation"]
    D1[Dashboards] --> SRC1[("Source DB hit every query")]
  end
  subgraph Ing["Ingestion"]
    SRC2[("Source DB")] -->|CDC sync| DT[("Delta tables")]
    D2[Dashboards] --> DT
  end
```

With federation each dashboard query pushes load to the operational database; with ingestion the source is read once per sync and the lakehouse serves the queries.

**Why the others are wrong:**
- **A** — Federation doesn't copy data.
- **B** — Federation is limited by the source system's performance.
- **C** — Uploads are for small one-off files.

Reference: [lakeflow-connect.md](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 14

*(Section 5: Implementing CI/CD (10%))*

Which `databricks.yml` snippet correctly declares a variable with a default and overrides it in prod?

A) `variables: {schema: {default: dev_sales}}` and `targets: {prod: {variables: {schema: prod_sales}}}`
B) `targets: {prod: {schema: ${prod_sales}}}`
C) `env: schema=prod_sales`
D) `variables: [schema, prod_sales]`

**Correct Answer: A**

**Why correct:** Variables are declared under `variables` with defaults and overridden per target under `targets.<name>.variables`.

```mermaid
flowchart LR
  V["variables.schema.default = dev_sales"] --> D["-t dev → dev_sales"]
  O["targets.prod.variables.schema = prod_sales"] --> P["-t prod → prod_sales"]
```

The default applies everywhere unless a target overrides it.

**Why the others are wrong:**
- **B** — Incorrect structure.
- **C** — Not bundle syntax.
- **D** — Variables are a mapping, not a list.

Reference: [declarative-automation-bundles.md](../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 5 guide](../domain-5-implementing-ci-cd/README.md)

---

## Question 15

*(Section 3: Data Transformation and Modeling (22%))*

A data engineer must provide a gold table that's always current and very cheap to compute because it's a simple projection of a small silver table read a few times a day. Which choice is reasonable?

A) A continuous streaming table
B) A daily deep clone
C) A standard view
D) A materialized view refreshed every minute

**Correct Answer: C**

**Why correct:** For cheap, infrequent queries over small data, a view gives always-current results without refresh cost.

**Why the others are wrong:**
- **A** — Streaming adds always-on cost.
- **B** — Clones are copies, not live results.
- **D** — Refreshing every minute is wasteful.

Reference: [medallion-and-dimensional-modeling.md](../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 16

*(Section 4: Working with Lakeflow Jobs (16%))*

Which statement about job clusters (classic jobs compute) shared across tasks is correct?

A) Multiple tasks in the same job can reuse one job cluster definition to avoid repeated cluster startups
B) Job clusters remain running after the job ends
C) Job clusters can be shared across different jobs
D) Each task must always create its own cluster

**Correct Answer: A**

**Why correct:** Tasks referencing the same job cluster key share it for the run; it terminates when the run completes.

```mermaid
flowchart LR
  JC["job cluster 'main'"] --> T1[task 1] & T2[task 2] & T3[task 3]
  T3 --> E["run ends → cluster terminates"]
```

Tasks that reference the same job cluster key reuse it within the run, avoiding repeated startup.

**Why the others are wrong:**
- **B** — They terminate after the run.
- **C** — They're scoped to one job run.
- **D** — Sharing is supported.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 17

*(Section 7: Governance and Security (15%))*

Which is the correct hierarchy level to grant `SELECT` if a group should read exactly one table and nothing else in its schema?

A) On the metastore
B) On the table itself (plus USE CATALOG/USE SCHEMA)
C) On the catalog
D) On the schema

**Correct Answer: B**

**Why correct:** Granting at the table level limits access to that object only.

```mermaid
flowchart TB
  C["catalog: USE CATALOG"] --> S["schema: USE SCHEMA"] --> T["table: SELECT ✅"]
  S --> O["other tables: no SELECT ⛔"]
```

Granting at the table level scopes data access precisely while traversal privileges let the group reach it.

**Why the others are wrong:**
- **A** — Metastore-level is far too broad.
- **C** — Catalog-level grants cover everything in the catalog.
- **D** — Schema-level grants cover all tables in the schema.

Reference: [privileges-and-access-control.md](../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 18

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

Which is the best first place to check why a declarative pipeline update failed?

A) The dashboard's refresh status
B) The pipeline UI's event log/error details for that update
C) Catalog Explorer permissions tab
D) The Git provider's PR list

**Correct Answer: B**

**Why correct:** Pipeline updates record errors and progress in the event log shown in the pipeline UI.

**Why the others are wrong:**
- **A** — Dashboards are downstream consumers.
- **C** — Permissions might matter but the event log shows the actual error.
- **D** — PRs relate to code review.

Reference: [monitoring-alerts-and-event-logs.md](../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Section 6 guide](../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 19

*(Section 2: Data Ingestion and Loading (21%))*

Which factor from the exam guide most strongly suggests a managed connector over custom notebook code?

A) The data must remain in the source system and be queried live
B) The source is an unsupported proprietary API
C) Governance needs and low maintenance for a supported enterprise source
D) The data is a 1 KB file on a laptop

**Correct Answer: C**

**Why correct:** Managed connectors give governed, low-maintenance ingestion for supported sources.

**Why the others are wrong:**
- **A** — Live querying in place is federation.
- **B** — Unsupported APIs require custom code.
- **D** — Tiny local files are uploaded via UI.

Reference: [lakeflow-connect.md](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 20

*(Section 3: Data Transformation and Modeling (22%))*

Which code defines a streaming table in a Python declarative pipeline that reads incrementally from `bronze_orders`?

A) `def silver(): return spark.readStream.table('bronze_orders')` with no decorator
B) `@dp.table\ndef silver(): return spark.read.table('bronze_orders')`
C) `@dp.table\ndef silver(): return spark.readStream.table('bronze_orders')`
D) `@dp.temporary_view\ndef silver(): return spark.readStream.table('bronze_orders')`

**Correct Answer: C**

**Why correct:** A `@dp.table` returning a streaming DataFrame (readStream) defines a streaming table.

**Why the others are wrong:**
- **A** — Without a decorator the pipeline doesn't register a dataset.
- **B** — A batch read inside @dp.table defines a materialized view-style dataset, not an incremental stream.
- **D** — A temporary view isn't persisted.

Reference: [lakeflow-declarative-pipelines.md](../../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 21

*(Section 1: Databricks Intelligence Platform (6%))*

A team's ETL job runs once daily for 20 minutes and uses standard PySpark and SQL only. Which compute is generally most cost-effective with least management?

A) An all-purpose cluster with no auto-termination
B) A 4X-Large SQL warehouse
C) A GPU cluster
D) Serverless jobs compute (standard performance mode)

**Correct Answer: D**

**Why correct:** Serverless jobs bill only for run time, need no configuration, and standard mode optimizes for cost.

**Why the others are wrong:**
- **A** — Always-on all-purpose compute is the costliest option.
- **B** — SQL warehouses run SQL only and this size is excessive.
- **C** — GPUs aren't needed for standard ETL.

Reference: [compute-options.md](../../../01-databricks-fundamentals/platform/compute-options.md) · [Section 1 guide](../domain-1-databricks-intelligence-platform/README.md)

---

## Question 22

*(Section 2: Data Ingestion and Loading (21%))*

Which SQL extracts the first element's `sku` from an array field `items` inside a STRUCT column `order`?

A) `order.items.sku[1]`
B) `order:items:sku`
C) `order.items[0].sku`
D) `explode(order.items.sku)`

**Correct Answer: C**

**Why correct:** Arrays are zero-indexed; dot notation navigates struct fields.

**Why the others are wrong:**
- **A** — Index 1 is the second element and the path order is wrong.
- **B** — Colon syntax applies to JSON strings/VARIANT, not STRUCT.
- **D** — explode returns all elements as rows.

Reference: [semi-structured-variant-and-ai-functions.md](../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 23

*(Section 4: Working with Lakeflow Jobs (16%))*

A job's ingest task must run whenever files arrive, but a monthly reconciliation task in the same workflow should run on the 1st of each month. What's the cleanest design?

A) One continuous job that checks the date in code
B) Run reconciliation manually
C) One job with both triggers on every task
D) Two jobs: one with a file arrival trigger for ingestion, one scheduled monthly for reconciliation

**Correct Answer: D**

**Why correct:** A job has one trigger configuration; different cadences are best expressed as separate jobs (optionally linked with Run Job tasks).

**Why the others are wrong:**
- **A** — Continuous jobs waste compute.
- **B** — Manual runs are error-prone.
- **C** — Triggers are job-level, not per task.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 24

*(Section 5: Implementing CI/CD (10%))*

A bundle includes a Python package that must be built into a wheel and installed for a job task at deployment. Which bundle feature handles this?

A) Git folders
B) Table update triggers
C) Secret scopes
D) The `artifacts` mapping (e.g., type whl with a build command), referenced by the task's libraries/environment

**Correct Answer: D**

**Why correct:** Artifacts define build steps whose outputs (wheels) are uploaded and used by tasks at deploy time.

**Why the others are wrong:**
- **A** — Git folders sync code; they don't build wheels.
- **B** — Triggers start jobs.
- **C** — Secrets store credentials.

Reference: [declarative-automation-bundles.md](../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 5 guide](../domain-5-implementing-ci-cd/README.md)

---

## Question 25

*(Section 7: Governance and Security (15%))*

What happens to a user's query on a table with a column mask when the user is not in the exempt group?

A) The column is omitted from results
B) The query runs, and the masked column returns the masked value defined by the function
C) The user sees the original value but with a warning
D) The query fails with permission denied

**Correct Answer: B**

**Why correct:** Masks transform values at query time rather than blocking the query.

**Why the others are wrong:**
- **A** — The column is present with masked values.
- **C** — Original values are hidden.
- **D** — Masks don't block queries.

Reference: [row-filters-column-masks-and-abac.md](../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 26

*(Section 3: Data Transformation and Modeling (22%))*

A pipeline must never let a negative `price` into silver but must not stop when one appears; operations should be able to monitor how often it happens. Which expectation fits?

A) `EXPECT (price >= 0) ON VIOLATION DROP ROW` — dropped counts appear in data quality metrics
B) `EXPECT (price >= 0) ON VIOLATION FAIL UPDATE`
C) `EXPECT (price >= 0)` with no action
D) A CHECK constraint on bronze

**Correct Answer: A**

**Why correct:** DROP ROW removes invalid rows, continues processing, and records counts.

**Why the others are wrong:**
- **B** — FAIL UPDATE stops processing.
- **C** — Warn-only lets negative prices into silver.
- **D** — Bronze constraints would fail ingestion of raw data.

Reference: [data-quality-expectations.md](../../../01-databricks-fundamentals/pipelines/data-quality-expectations.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 27

*(Section 2: Data Ingestion and Loading (21%))*

Why is Auto Loader recommended inside Lakeflow Spark Declarative Pipelines for file ingestion?

A) Auto Loader runs without compute inside pipelines
B) The pipeline manages the stream's checkpoints and schema locations automatically, reducing operational setup
C) Pipelines can only read Parquet
D) Pipelines disable schema evolution

**Correct Answer: B**

**Why correct:** In pipelines, Auto Loader's state locations are managed for you, simplifying production ingestion.

**Why the others are wrong:**
- **A** — Pipelines always use compute.
- **C** — Pipelines read many formats.
- **D** — Pipelines support schema evolution.

Reference: [auto-loader.md](../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 28

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

Which tables benefit from predictive optimization?

A) Temporary views
B) Unity Catalog managed tables in catalogs/schemas where it's enabled
C) Only external Parquet tables
D) Hive metastore tables

**Correct Answer: B**

**Why correct:** Predictive optimization manages maintenance for UC managed tables.

**Why the others are wrong:**
- **A** — Views have no files to maintain.
- **C** — External tables aren't its target.
- **D** — Legacy HMS tables aren't managed by it.

Reference: [table-layout-and-optimization.md](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 6 guide](../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 29

*(Section 4: Working with Lakeflow Jobs (16%))*

In the job's Graph view, a task shows status 'Excluded'. What does this typically indicate?

A) The task failed with an error
B) The task wasn't run because it was on a branch not taken by an If/else condition or was excluded from a repair/selection
C) The task is still running
D) The task was deleted

**Correct Answer: B**

**Why correct:** Excluded tasks were intentionally not executed (e.g., condition not met or not selected).

**Why the others are wrong:**
- **A** — Failures show as Failed.
- **C** — Running tasks show Running.
- **D** — Deleted tasks don't appear.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 30

*(Section 7: Governance and Security (15%))*

A table has a row filter that references a mapping table `sec.user_regions`. Which permission consideration applies?

A) The mapping table must be external
B) Row filters can't reference other tables
C) Every querying user must have MODIFY on the mapping table
D) The filter function's logic accesses the mapping table under the function's definer semantics, so querying users don't need direct SELECT on it

**Correct Answer: D**

**Why correct:** UC row filters and masks are SQL UDFs that run with the function owner's rights for referenced objects, so users don't need direct access to the mapping table.

```mermaid
flowchart LR
  U["analyst (no access to mapping)"] --> Q["SELECT * FROM orders"] --> F["row filter fn (DEFINER rights)"] --> M[("sec.user_regions")]
  F --> R["only permitted rows"]
```

The filter function reads the mapping table with its owner's rights; the analyst only needs access to the protected table.

**Why the others are wrong:**
- **A** — Table type is irrelevant.
- **B** — Filters can reference mapping tables.
- **C** — MODIFY isn't required to read a mapping.

Reference: [row-filters-column-masks-and-abac.md](../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 31

*(Section 3: Data Transformation and Modeling (22%))*

Which statement about `explode` and `posexplode` is correct?

A) `explode` keeps empty arrays as null rows
B) `posexplode` returns each element along with its position index; `explode` returns only the element
C) `posexplode` only works on maps
D) Both functions aggregate arrays into strings

**Correct Answer: B**

**Why correct:** posexplode adds a `pos` column with the element index.

**Why the others are wrong:**
- **A** — That's explode_outer behaviour.
- **C** — It works on arrays (and maps).
- **D** — Neither aggregates.

Reference: [dataframe-api-and-spark-sql.md](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 32

*(Section 5: Implementing CI/CD (10%))*

Which sequence best represents a CI/CD pipeline for bundles?

A) Never validate; deploy directly to prod from laptops
B) On PR: `bundle destroy -t prod`
C) On merge: edit prod jobs in the UI
D) On PR: run tests and `bundle validate`; on merge: `bundle deploy -t staging`, run integration tests, then `bundle deploy -t prod`

**Correct Answer: D**

**Why correct:** Validation on PRs and staged deployments with tests promote reliable releases.

```mermaid
flowchart LR
  PR[PR] --> V["tests + bundle validate"] --> M[merge]
  M --> S["deploy staging + integration tests"] --> P["deploy prod (service principal)"]
```

Each stage gates the next: code is validated before merge, proven in staging, then deployed to prod by automation.

**Why the others are wrong:**
- **A** — Unvalidated laptop deploys are risky.
- **B** — Destroying prod on PRs is destructive.
- **C** — Manual edits drift.

Reference: [cli-sdk-rest-api.md](../../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md) · [Section 5 guide](../domain-5-implementing-ci-cd/README.md)

---

## Question 33

*(Section 2: Data Ingestion and Loading (21%))*

A data engineer wants to inspect the first lines of a CSV in a volume before loading it. Which command does this from a notebook?

A) `dbutils.secrets.get('file.csv')`
B) `%run /Volumes/main/raw/in/file.csv`
C) `spark.sql('DESCRIBE DETAIL file.csv')`
D) `dbutils.fs.head('/Volumes/main/raw/in/file.csv')`

**Correct Answer: D**

**Why correct:** dbutils.fs.head returns the first bytes of a file.

**Why the others are wrong:**
- **A** — Secrets don't read files.
- **B** — %run executes notebooks, not CSVs.
- **C** — DESCRIBE DETAIL describes tables.

Reference: [workspace-notebooks-and-volumes.md](../../../01-databricks-fundamentals/platform/workspace-notebooks-and-volumes.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 34

*(Section 3: Data Transformation and Modeling (22%))*

Which command shows the operations, versions, users, and operation metrics of a Delta table?

A) `SHOW TBLPROPERTIES t`
B) `DESCRIBE HISTORY t`
C) `DESCRIBE DETAIL t`
D) `SHOW GRANTS ON TABLE t`

**Correct Answer: B**

**Why correct:** DESCRIBE HISTORY lists table versions with operation details.

**Why the others are wrong:**
- **A** — Properties only.
- **C** — DETAIL shows current metadata like size/files.
- **D** — Permissions only.

Reference: [delta-lake-core.md](../../../01-databricks-fundamentals/delta-lake/delta-lake-core.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 35

*(Section 4: Working with Lakeflow Jobs (16%))*

Which is the main benefit of a For each task compared with duplicating a task 20 times in the DAG?

A) It guarantees iterations finish in input order
B) It removes the need for compute
C) It merges all iterations' outputs into one table automatically
D) One definition iterates over inputs with concurrency control, reducing configuration duplication while keeping per-iteration visibility

**Correct Answer: D**

**Why correct:** For each reduces duplication and adds structured iteration with concurrency limits and per-iteration status.

**Why the others are wrong:**
- **A** — Concurrent iterations may finish in any order.
- **B** — Compute is still used.
- **C** — Outputs aren't merged automatically.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 36

*(Section 7: Governance and Security (15%))*

Which scenario is best addressed with ABAC row filter policies on a schema rather than a single table's row filter?

A) Dozens of tables tagged `geo_scoped` must all restrict rows by the user's region using the same logic
B) One small lookup table needs filtering
C) A notebook needs to filter a DataFrame
D) A single dashboard needs a filter

**Correct Answer: A**

**Why correct:** ABAC applies consistent row filtering across many tagged tables centrally.

**Why the others are wrong:**
- **B** — A single table can use a direct filter.
- **C** — DataFrame filtering isn't governance.
- **D** — Dashboard filters aren't security controls.

Reference: [row-filters-column-masks-and-abac.md](../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 37

*(Section 1: Databricks Intelligence Platform (6%))*

Which statement about the lakehouse approach on Databricks is accurate?

A) A single copy of data in open formats in cloud storage serves BI, data engineering, streaming, and ML under one governance layer
B) Each workload keeps its own separate copy of data
C) Data must be copied into a proprietary warehouse before BI can query it
D) Only structured data can be stored

**Correct Answer: A**

**Why correct:** The lakehouse combines open storage with Delta Lake reliability and Unity Catalog governance for all workloads on one copy.

**Why the others are wrong:**
- **B** — Duplication is what the lakehouse removes.
- **C** — That's the two-tier pattern the lakehouse avoids.
- **D** — Semi-structured and unstructured data are supported.

Reference: [lakehouse-and-data-intelligence-platform.md](../../../01-databricks-fundamentals/platform/lakehouse-and-data-intelligence-platform.md) · [Section 1 guide](../domain-1-databricks-intelligence-platform/README.md)

---

## Question 38

*(Section 2: Data Ingestion and Loading (21%))*

A streaming source occasionally delivers late events. For an Associate-level ingestion into bronze (append-only, no aggregations), what is typically required?

A) A 1-day watermark on bronze
B) A cross join with a calendar table
C) Nothing special — append the events as they arrive; lateness handling matters for downstream aggregations
D) Complete output mode

**Correct Answer: C**

**Why correct:** Bronze appends raw events; watermarks become relevant for stateful operations like windowed aggregations downstream.

**Why the others are wrong:**
- **A** — Watermarks bound state for stateful ops; a stateless append doesn't need one.
- **B** — Irrelevant to lateness.
- **D** — Complete mode is for aggregations.

Reference: [08-batch-streaming-and-cdc.md](../../../00-foundations/08-batch-streaming-and-cdc.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 39

*(Section 3: Data Transformation and Modeling (22%))*

After setting `spark.sql.shuffle.partitions = 2000` on a 5 GB aggregation, runtime got worse. Why might this be, and what should be done?

A) Shuffle partitions only affect joins, not aggregations
B) 2000 partitions always cause skew
C) Too many partitions create tiny tasks with overhead; revert or lower the value (or rely on AQE) and re-measure
D) The setting disables Photon

**Correct Answer: C**

**Why correct:** More partitions aren't always better; for moderate data, excessive partitions add scheduling overhead.

**Why the others are wrong:**
- **A** — Aggregations shuffle too.
- **B** — Skew is about key distribution, not partition count.
- **D** — It doesn't disable Photon.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 40

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

An all-purpose cluster used for development keeps running over weekends, inflating cost. Which setting addresses this?

A) Disabling Photon
B) Increasing the number of workers
C) Switching access mode to dedicated
D) Auto-termination after a period of inactivity

**Correct Answer: D**

**Why correct:** Auto-termination stops idle all-purpose clusters automatically.

**Why the others are wrong:**
- **A** — Photon doesn't control idle time.
- **B** — More workers increase cost.
- **C** — Access mode doesn't stop clusters.

Reference: [compute-options.md](../../../01-databricks-fundamentals/platform/compute-options.md) · [Section 6 guide](../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 41

*(Section 5: Implementing CI/CD (10%))*

In production mode, which setting is strongly recommended so deployed jobs don't run as the deploying user?

A) Disabling notifications
B) `run_as` set to a service principal
C) Removing all permissions
D) `mode: development`

**Correct Answer: B**

**Why correct:** run_as ensures workloads execute under a stable, least-privilege automation identity.

**Why the others are wrong:**
- **A** — Notifications are unrelated.
- **C** — Removing permissions breaks operation.
- **D** — Development mode is for dev.

Reference: [declarative-automation-bundles.md](../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 5 guide](../domain-5-implementing-ci-cd/README.md)

---

## Question 42

*(Section 4: Working with Lakeflow Jobs (16%))*

A team wants a downstream job to start only after an upstream job completes successfully, without merging them. What's an appropriate approach?

A) Use a cluster init script
B) Add a Run Job task at the end of the upstream job that triggers the downstream job (or use a table update trigger on the upstream's output)
C) Use a Git webhook
D) Schedule both jobs at the same time

**Correct Answer: B**

**Why correct:** Run Job tasks or data-driven triggers chain jobs without merging them.

**Why the others are wrong:**
- **A** — Init scripts configure nodes.
- **C** — Git events aren't data completion signals.
- **D** — Simultaneous schedules ignore completion.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 43

*(Section 7: Governance and Security (15%))*

An analyst can see a table in Catalog Explorer's listing but can't read its data. Which privilege might they have instead of SELECT?

A) MODIFY
B) EXECUTE
C) BROWSE
D) WRITE VOLUME

**Correct Answer: C**

**Why correct:** BROWSE lets users discover objects and metadata without accessing data.

**Why the others are wrong:**
- **A** — MODIFY implies write access (and typically isn't granted without SELECT).
- **B** — EXECUTE applies to functions.
- **D** — WRITE VOLUME applies to volumes.

Reference: [privileges-and-access-control.md](../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 44

*(Section 2: Data Ingestion and Loading (21%))*

A team must ingest SharePoint documents (PDFs) for downstream AI processing, governed in Unity Catalog. Which approach aligns with Lakeflow Connect?

A) Store PDFs as strings in a CSV
B) Use Lakehouse Federation to SharePoint
C) Use COPY INTO with FILEFORMAT = CSV
D) Use the managed SharePoint connector to land files/metadata into UC (e.g., volumes/tables) for downstream parsing

**Correct Answer: D**

**Why correct:** Managed connectors cover unstructured sources like SharePoint, landing governed data for processing.

**Why the others are wrong:**
- **A** — Embedding PDFs in CSV is impractical.
- **B** — Federation targets databases/catalogs.
- **C** — PDFs aren't CSV.

Reference: [lakeflow-connect.md](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 45

*(Section 3: Data Transformation and Modeling (22%))*

Which practice best validates that a gold aggregate is complete after each refresh?

A) Verify the table is in a schema named gold
B) Confirm the notebook ran without printing errors
C) Reconcile row counts or totals against the source/silver for the same period and alert on mismatches
D) Check that the table name is correct

**Correct Answer: C**

**Why correct:** Reconciliation compares results with sources to detect missing or duplicated data.

**Why the others are wrong:**
- **A** — Location doesn't validate completeness.
- **B** — A clean run can still produce incomplete data.
- **D** — Names don't validate data.

Reference: [data-quality-expectations.md](../../../01-databricks-fundamentals/pipelines/data-quality-expectations.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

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
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
<!-- terms:end -->
