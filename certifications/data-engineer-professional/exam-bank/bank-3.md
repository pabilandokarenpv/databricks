# Professional Exam Bank 3 — Study-Mode Practice Exam (60 Questions)

**Study mode:** every question is followed immediately by its answer, why it's right, why each other option is wrong, and (for many) an explained diagram. For timed blind practice use [`../practice-questions/full-exams/`](../practice-questions/full-exams/index.md).

| Section | Weight | Questions |
|---|---|---|
| [1. Developing Code for Data Processing using Python and SQL](../domain-1-code-development-python-sql/README.md) | 23% | 14 |
| [2. Data Ingestion & Acquisition](../domain-2-data-ingestion-and-acquisition/README.md) | 12% | 7 |
| [3. Data Manipulation](../domain-3-data-manipulation/README.md) | 12% | 7 |
| [4. Monitoring and Alerting](../domain-4-monitoring-and-alerting/README.md) | 10% | 6 |
| [5. Cost & Performance Optimization](../domain-5-cost-and-performance-optimization/README.md) | 15% | 9 |
| [6. Ensuring Data Security and Compliance](../domain-6-data-security-and-compliance/README.md) | 8% | 5 |
| [7. Data Governance](../domain-7-data-governance/README.md) | 5% | 3 |
| [8. Debugging and Deploying](../domain-8-debugging-and-deploying/README.md) | 10% | 6 |
| [9. Data Modeling](../domain-9-data-modeling/README.md) | 5% | 3 |
| **Total** | **100%** | **60** |

Sections are interleaved like the real exam. This bank contains **13 explained diagrams**. All scenarios are distinct from the other banks, the full mock exams, and the domain practice sets.

---

## Question 1

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A monorepo contains three independent data products. Each must be deployed separately with its own lifecycle. How should bundles be organized?

A) One bundle per data product (each with its own `databricks.yml`) in separate folders, sharing common libraries via a versioned package
B) One `databricks.yml` per environment for all products
C) A single bundle with all products and one deployment
D) No bundles; deploy via notebooks

**Correct Answer: A**

**Why correct:** Independent lifecycles map to separate bundles; shared code is packaged.

```mermaid
flowchart TB
  R[monorepo] --> A["products/sales/databricks.yml"]
  R --> B["products/marketing/databricks.yml"]
  R --> C["products/finance/databricks.yml"]
  L["libs/common (wheel)"] --> A & B & C
```

Each product deploys on its own cadence; the shared wheel is versioned so products upgrade deliberately.

**Why the others are wrong:**
- **B** — Environment-per-file couples products.
- **C** — Couples lifecycles.
- **D** — No IaC.

Reference: [declarative-automation-bundles.md](../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 2

*(Section 5: Cost & Performance Optimization (15%))*

A team enabled liquid clustering on a 10 TB table via `ALTER TABLE ... CLUSTER BY (id)`. Query performance didn't improve immediately. Why?

A) Existing data isn't clustered until OPTIMIZE (or predictive optimization) runs; new writes get clustered
B) Liquid clustering only works on new tables
C) ZORDER must run first
D) Clustering requires partitions

**Correct Answer: A**

**Why correct:** Clustering applies to new writes and to existing data when OPTIMIZE runs.

```mermaid
flowchart LR
  A["ALTER ... CLUSTER BY (id)"] --> N["new writes clustered ✅"]
  A --> O["existing files unclustered ⏳"] --> P["OPTIMIZE / PO"] --> C["clustered ✅"]
```

Changing keys is cheap and immediate for new data; existing data is clustered incrementally by OPTIMIZE.

**Why the others are wrong:**
- **B** — Works on existing tables.
- **C** — Not compatible.
- **D** — Not required.

Reference: [table-layout-and-optimization.md](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 3

*(Section 2: Data Ingestion & Acquisition (12%))*

A Kafka stream occasionally receives malformed JSON values. Ingestion must not stop and bad records must be kept for analysis. What's the best design?

A) Use COPY INTO
B) Land raw `value` (as string/binary) in bronze, parse in silver with `from_json` (malformed → nulls) or `try_parse_json`, and quarantine failed parses
C) Parse with strict mode in bronze and fail on errors
D) Drop the topic

**Correct Answer: B**

**Why correct:** Separating raw landing from parsing preserves bad records and keeps ingestion running.

```mermaid
flowchart LR
  K[[Kafka]] --> B[("bronze: raw value")]
  B --> P{"parse OK?"}
  P -->|yes| S[("silver")]
  P -->|no| Q[("quarantine")]
```

Raw landing is never blocked by bad payloads; parsing failures are routed for inspection.

**Why the others are wrong:**
- **A** — Not for Kafka.
- **C** — Stops ingestion.
- **D** — Not a solution.

Reference: [lakeflow-connect.md](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 4

*(Section 3: Data Manipulation (12%))*

Which PySpark code computes the previous order amount per customer?

A) `F.max('amount').over(Window.partitionBy('customer_id'))`
B) `F.lead('amount', 1).over(Window.orderBy('order_ts'))`
C) `F.first('amount')`
D) `F.lag('amount', 1).over(Window.partitionBy('customer_id').orderBy('order_ts'))`

**Correct Answer: D**

**Why correct:** lag over a per-customer ordered window returns the previous value.

**Why the others are wrong:**
- **A** — Max isn't previous.
- **B** — lead returns next and lacks partition.
- **C** — Aggregate without window.

Reference: [dataframe-api-and-spark-sql.md](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 5

*(Section 4: Monitoring and Alerting (10%))*

Which query identifies the top 10 most expensive SKUs last month?

A) Query `system.compute.node_types`
B) Query pipeline event logs
C) Query `system.access.audit`
D) Aggregate `system.billing.usage` by `sku_name` for last month, joined to `list_prices` for USD, ordered descending

**Correct Answer: D**

**Why correct:** Usage by SKU with prices yields cost per SKU.

**Why the others are wrong:**
- **A** — Instance metadata.
- **B** — Pipeline-specific.
- **C** — Audit isn't cost.

Reference: [system-tables.md](../../../01-databricks-fundamentals/observability/system-tables.md) · [Section 4 guide](../domain-4-monitoring-and-alerting/README.md)

---

## Question 6

*(Section 8: Debugging and Deploying (10%))*

A notebook on classic compute fails with `Driver is up but is not responsive, likely due to GC`. Which data should be reviewed?

A) OpenSharing recipients
B) Driver logs and Spark UI (driver memory/GC), focusing on large collects/broadcasts or many small-file listings
C) Bundle summary
D) Metric views

**Correct Answer: B**

**Why correct:** Driver GC issues come from driver memory pressure.

```mermaid
flowchart TD
  E["driver unresponsive (GC)"] --> L["driver logs: GC pauses"]
  L --> C{"cause?"}
  C --> A["collect()/toPandas"]
  C --> B["large broadcast"]
  C --> F["millions of small files planning"]
```

Driver-side memory pressure usually traces back to pulling data to the driver, broadcasting big tables, or planning over huge file lists.

**Why the others are wrong:**
- **A** — Unrelated.
- **C** — Unrelated.
- **D** — Unrelated.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 8 guide](../domain-8-debugging-and-deploying/README.md)

---

## Question 7

*(Section 6: Ensuring Data Security and Compliance (8%))*

Which grant allows a data engineering group to create external tables only in `s3://acme-landing/finance/` and nowhere else?

A) WRITE FILES on the bucket root
B) CREATE EXTERNAL TABLE on all external locations
C) ALL PRIVILEGES on the metastore
D) CREATE EXTERNAL TABLE on an external location scoped to that path (plus schema privileges)

**Correct Answer: D**

**Why correct:** External location privileges scope storage access by path.

```mermaid
flowchart LR
  SC["storage credential"] --> EL["external location<br/>s3://acme-landing/finance/"] --> G["GRANT CREATE EXTERNAL TABLE → finance_eng"]
  EL2["other paths"] -.->|"no grant"| X["⛔"]
```

Scoping the external location to the finance prefix and granting only there confines where tables can be registered.

**Why the others are wrong:**
- **A** — Too broad and doesn't grant table creation.
- **B** — Too broad.
- **C** — Too broad.

Reference: [privileges-and-access-control.md](../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 6 guide](../domain-6-data-security-and-compliance/README.md)

---

## Question 8

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A pipeline imports `acme_utils` from a workspace file path, but in production (deployed by bundle) it fails to import. What is the most robust approach?

A) Package `acme_utils` as a wheel built by the bundle and declare it as a pipeline/job dependency
B) Copy the file to every notebook
C) Install via cluster init script on serverless
D) Use `sys.path.append` with an absolute personal folder path

**Correct Answer: A**

**Why correct:** Packaging avoids path assumptions and ensures availability in each environment.

**Why the others are wrong:**
- **B** — Duplication.
- **C** — Not supported on serverless.
- **D** — Brittle and environment-specific.

Reference: [testing-and-dependencies.md](../../../01-databricks-fundamentals/devops/testing-and-dependencies.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 9

*(Section 5: Cost & Performance Optimization (15%))*

Which is the best reason to choose deletion vectors for a table?

A) Frequent small updates/deletes where rewriting full files is expensive
B) Tables without statistics
C) Tables that are read once
D) Append-only logs

**Correct Answer: A**

**Why correct:** DVs optimize modification-heavy workloads.

**Why the others are wrong:**
- **B** — Unrelated.
- **C** — No benefit.
- **D** — No benefit.

Reference: [table-layout-and-optimization.md](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 10

*(Section 7: Data Governance (5%))*

Which query lists table descriptions in schema `prod.sales` for a documentation audit?

A) `SELECT table_name, comment FROM prod.information_schema.tables WHERE table_schema = 'sales'`
B) `LIST 'prod.sales'`
C) `DESCRIBE HISTORY prod.sales`
D) `SHOW GRANTS ON SCHEMA prod.sales`

**Correct Answer: A**

**Why correct:** information_schema.tables includes comments.

**Why the others are wrong:**
- **B** — Lists files.
- **C** — Not valid for schemas.
- **D** — Permissions only.

Reference: [lineage-tags-and-discovery.md](../../../01-databricks-fundamentals/unity-catalog/lineage-tags-and-discovery.md) · [Section 7 guide](../domain-7-data-governance/README.md)

---

## Question 11

*(Section 9: Data Modeling (5%))*

A star schema's customer dimension changes daily. Facts must join to the dimension version valid at the transaction time. Which join pattern is correct?

A) Join only on business key to the current row
B) Cross join facts and dimension
C) Join on surrogate key generated per query
D) Join on business key and `fact.ts >= dim.__START_AT AND (fact.ts < dim.__END_AT OR dim.__END_AT IS NULL)`

**Correct Answer: D**

**Why correct:** Point-in-time joins use validity ranges.

```mermaid
flowchart LR
  F["fact: C1 @ 2026-03-10"] --> D1["dim C1 Silver: Jan 1 → Mar 1"]
  F --> D2["dim C1 Gold: Mar 1 → NULL ✅"]
```

Only the dimension row whose validity interval contains the fact timestamp matches.

**Why the others are wrong:**
- **A** — Uses current attributes for old facts.
- **B** — Wrong.
- **C** — Non-deterministic keys.

Reference: [medallion-and-dimensional-modeling.md](../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [Section 9 guide](../domain-9-data-modeling/README.md)

---

## Question 12

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A scalar pandas UDF processes large batches and occasionally OOMs in Python workers. Which setting reduces memory per batch?

A) Lower `spark.sql.execution.arrow.maxRecordsPerBatch`
B) Use complete output mode
C) Increase broadcast threshold
D) Enable deletion vectors

**Correct Answer: A**

**Why correct:** Smaller Arrow batches reduce Python worker memory per call.

**Why the others are wrong:**
- **B** — Streaming setting unrelated.
- **C** — Unrelated to UDF batches.
- **D** — Unrelated.

Reference: [udfs-and-functions.md](../../../01-databricks-fundamentals/spark/udfs-and-functions.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 13

*(Section 2: Data Ingestion & Acquisition (12%))*

Parquet files land in cloud storage from an external system that occasionally changes column types (int → long). Which approach handles this safely?

A) Convert to CSV
B) Auto Loader with schema evolution and rescued data, and Delta type widening where supported (or cast explicitly in silver)
C) Fail every time and fix manually
D) COPY INTO with force

**Correct Answer: B**

**Why correct:** Schema evolution/rescue plus widening/casting manage type drift.

**Why the others are wrong:**
- **A** — Loses types.
- **C** — High toil.
- **D** — force reloads files.

Reference: [auto-loader.md](../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 14

*(Section 3: Data Manipulation (12%))*

A large aggregation uses `collect_list` per user over billions of events, causing executor OOM. What's a better approach?

A) Avoid building huge arrays; compute needed aggregates directly (counts, sums) or bound list size (e.g., slice top-N via windows)
B) Use collect_set instead
C) Broadcast events
D) Increase driver memory

**Correct Answer: A**

**Why correct:** Large arrays per key are memory-intensive; compute summaries instead.

**Why the others are wrong:**
- **B** — Still large.
- **C** — Not feasible.
- **D** — Executors fail, not driver.

Reference: [dataframe-api-and-spark-sql.md](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 15

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A pipeline ingests files from a partner bucket. After processing, files should be archived to another path automatically to keep the landing zone small. Which Auto Loader option supports this?

A) `maxFilesPerTrigger`
B) `cloudFiles.includeExistingFiles=false`
C) `cloudFiles.cleanSource` with move/delete behavior (and retention)
D) `schemaHints`

**Correct Answer: C**

**Why correct:** cleanSource can move or delete processed files after a retention period.

**Why the others are wrong:**
- **A** — Rate limit.
- **B** — Controls initial file inclusion.
- **D** — Types only.

Reference: [auto-loader.md](../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 16

*(Section 4: Monitoring and Alerting (10%))*

Which system table shows OPTIMIZE and VACUUM performed automatically and their resource usage?

A) `system.access.table_lineage`
B) `system.query.history`
C) `system.storage.predictive_optimization_operations_history`
D) `system.lakeflow.jobs`

**Correct Answer: C**

**Why correct:** This table logs PO operations.

**Why the others are wrong:**
- **A** — Lineage.
- **B** — SQL queries.
- **D** — Jobs metadata.

Reference: [system-tables.md](../../../01-databricks-fundamentals/observability/system-tables.md) · [Section 4 guide](../domain-4-monitoring-and-alerting/README.md)

---

## Question 17

*(Section 8: Debugging and Deploying (10%))*

A job with 12 tasks failed at task 7. The engineer wants to re-run tasks 7–12 but skip task 9, which is known flaky and non-essential today. What can repair do?

A) Repair can only re-run task 7
B) Repair always re-runs all tasks
C) Repair allows selecting which tasks to re-run (failed tasks and chosen dependents), so task 9 can be excluded if dependencies allow
D) Repair requires a new job ID

**Correct Answer: C**

**Why correct:** Repair supports selecting tasks to re-run.

```mermaid
flowchart LR
  t6["1–6 ✅"] --> t7["7 ❌"] --> t8["8"] --> t9["9 (flaky)"] --> t10["10–12"]
  R["repair: select 7, 8, 10–12"] -.-> t7
```

Repair lets you choose the subset to re-run, reusing successful upstream results.

**Why the others are wrong:**
- **A** — Can include dependents.
- **B** — Not all tasks.
- **D** — Same job.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 8 guide](../domain-8-debugging-and-deploying/README.md)

---

## Question 18

*(Section 5: Cost & Performance Optimization (15%))*

Which statement about VACUUM and deletion vectors is correct?

A) VACUUM rewrites active files
B) After purging soft-deleted rows (REORG PURGE/OPTIMIZE rewrites), VACUUM removes old files containing deleted rows once beyond retention
C) Deletion vectors prevent VACUUM
D) VACUUM purges deletion vectors automatically without rewrites

**Correct Answer: B**

**Why correct:** Purge rewrites files; VACUUM deletes unreferenced old files.

**Why the others are wrong:**
- **A** — VACUUM deletes, doesn't rewrite.
- **C** — VACUUM still works.
- **D** — VACUUM doesn't rewrite active files.

Reference: [table-layout-and-optimization.md](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 19

*(Section 6: Ensuring Data Security and Compliance (8%))*

Which function call would an ABAC policy use to match columns tagged with key `pii` and value `ssn`?

A) `schema_of_variant('pii')`
B) `is_account_group_member('pii')`
C) `current_user() = 'ssn'`
D) `has_tag_value('pii', 'ssn')`

**Correct Answer: D**

**Why correct:** has_tag_value matches governed tag key/value pairs in policy conditions.

**Why the others are wrong:**
- **A** — Unrelated.
- **B** — Group membership, not tags.
- **C** — User identity, not tags.

Reference: [row-filters-column-masks-and-abac.md](../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [Section 6 guide](../domain-6-data-security-and-compliance/README.md)

---

## Question 20

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

Which code defines a materialized view in a Python declarative pipeline?

A) `@dp.materialized_view` decorating a function returning a batch DataFrame
B) `@dp.table` returning `spark.readStream...`
C) `dp.create_streaming_table('x')`
D) `@dp.temporary_view` returning a stream

**Correct Answer: A**

**Why correct:** materialized_view defines an MV with batch semantics.

```mermaid
flowchart LR
  A["@dp.table + readStream"] --> ST["streaming table"]
  B["@dp.materialized_view + read"] --> MV["materialized view"]
  C["@dp.temporary_view"] --> TV["pipeline-scoped view"]
```

The decorator plus the read type decide what kind of dataset the pipeline creates.

**Why the others are wrong:**
- **B** — That's a streaming table.
- **C** — That creates a streaming table target.
- **D** — That's a temporary view.

Reference: [lakeflow-declarative-pipelines.md](../../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 21

*(Section 2: Data Ingestion & Acquisition (12%))*

A team publishes a Delta table to Iceberg readers using UniForm. Which statement is correct?

A) UniForm converts the table to Iceberg permanently and disables Delta
B) Data is duplicated into Iceberg files
C) Iceberg clients can write to UniForm tables freely
D) Iceberg metadata is generated (asynchronously) for the same Parquet files, so Iceberg clients read without copies via the UC Iceberg REST catalog

**Correct Answer: D**

**Why correct:** UniForm adds Iceberg metadata to the same data files.

**Why the others are wrong:**
- **A** — Delta remains primary.
- **B** — No duplication.
- **C** — UniForm is primarily read-oriented for Iceberg clients.

Reference: [change-data-feed-and-uniform.md](../../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 22

*(Section 3: Data Manipulation (12%))*

A VARIANT column `v` contains `{"price":"12.50"}` (string). Which expression yields DECIMAL(10,2)?

A) `v.price`
B) `v:price::DECIMAL(10,2)`
C) `v['price'] + 0`
D) `variant_explode(v:price)`

**Correct Answer: B**

**Why correct:** Path extraction with cast converts to the desired type.

**Why the others are wrong:**
- **A** — Dot notation is for STRUCT.
- **C** — Map access syntax isn't correct.
- **D** — Explode isn't for scalars.

Reference: [semi-structured-variant-and-ai-functions.md](../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 23

*(Section 5: Cost & Performance Optimization (15%))*

Which caching mechanism returns instant results for an identical query re-run on unchanged data in a SQL warehouse?

A) df.cache()
B) Disk cache
C) Query result cache
D) Delta log checkpoint

**Correct Answer: C**

**Why correct:** Result cache stores query results for identical queries.

**Why the others are wrong:**
- **A** — Session-scoped DataFrame cache.
- **B** — Disk cache speeds data reads, not instant results.
- **D** — Log checkpoint speeds metadata reads.

Reference: [table-layout-and-optimization.md](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 24

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A team must choose between Structured Streaming and declarative pipelines for a new 15-table medallion ETL with CDC and quality checks, owned by a SQL-centric team. What's the best choice?

A) Federation
B) Batch notebooks with full reloads
C) Hand-written Structured Streaming jobs per table
D) Lakeflow Spark Declarative Pipelines (SQL), using AUTO CDC and expectations

**Correct Answer: D**

**Why correct:** SDP minimizes operational overhead and fits SQL teams with built-in CDC and quality.

```mermaid
flowchart LR
  Q{"Many dependent tables?<br/>CDC + quality?<br/>SQL team?"} -->|yes| SDP["Declarative pipelines"]
  Q -->|"custom sinks / side effects"| SS["Structured Streaming + foreachBatch"]
```

Declarative pipelines win when requirements are standard ETL; Structured Streaming wins for custom per-batch behaviour.

**Why the others are wrong:**
- **A** — Not ETL.
- **B** — Inefficient.
- **C** — More operational burden.

Reference: [lakeflow-declarative-pipelines.md](../../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 25

*(Section 4: Monitoring and Alerting (10%))*

Which SDK method retrieves events for a declarative pipeline to check for errors programmatically?

A) `w.jobs.get_run(...)`
B) `w.workspace.list(...)`
C) `w.clusters.events(...)` only
D) `w.pipelines.list_pipeline_events(pipeline_id=...)`

**Correct Answer: D**

**Why correct:** Pipeline events API returns event log entries.

**Why the others are wrong:**
- **A** — Job runs, not pipeline events.
- **B** — Lists files.
- **C** — Cluster events aren't pipeline events.

Reference: [cli-sdk-rest-api.md](../../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md) · [Section 4 guide](../domain-4-monitoring-and-alerting/README.md)

---

## Question 26

*(Section 8: Debugging and Deploying (10%))*

A bundle's job references a notebook path that doesn't exist. Which command would catch this before deployment changes anything?

A) `databricks jobs list`
B) `databricks bundle validate -t <target>`
C) `databricks clusters list`
D) `databricks bundle run`

**Correct Answer: B**

**Why correct:** Validation checks configuration including paths.

**Why the others are wrong:**
- **A** — Lists jobs.
- **C** — Lists clusters.
- **D** — Run happens after deploy.

Reference: [declarative-automation-bundles.md](../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 8 guide](../domain-8-debugging-and-deploying/README.md)

---

## Question 27

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A source sends full table snapshots, each labeled with a snapshot version. The team needs to process historical snapshots in order to build SCD2 history from day one. Which approach fits?

A) MERGE the latest snapshot only
B) AUTO CDC FROM SNAPSHOT with a source function that returns the next snapshot and its version, stored as SCD Type 2
C) Append all snapshots to a streaming table
D) A view over the latest snapshot

**Correct Answer: B**

**Why correct:** Snapshot CDC can iterate historical snapshots in version order.

**Why the others are wrong:**
- **A** — Loses history.
- **C** — No SCD semantics.
- **D** — No history.

Reference: [auto-cdc-and-scd.md](../../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 28

*(Section 2: Data Ingestion & Acquisition (12%))*

A SQL Server source has 2,000 tables; only 50 are needed. How should the managed connector be configured?

A) Create 50 separate connections
B) Select only the needed schemas/tables in the ingestion pipeline configuration
C) Use federation for 1,950 tables
D) Ingest all and delete unused

**Correct Answer: B**

**Why correct:** Connectors let you choose objects to ingest.

**Why the others are wrong:**
- **A** — Unnecessary.
- **C** — Irrelevant.
- **D** — Wasteful.

Reference: [lakeflow-connect.md](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 29

*(Section 3: Data Manipulation (12%))*

Which built-in AI function is best for extracting named entities like `person` and `organization` from text into a structured result?

A) `ai_translate(text, 'en')`
B) `ai_extract(text, array('person','organization'))`
C) `ai_summarize(text)`
D) `ai_classify(text, array('person','organization'))`

**Correct Answer: B**

**Why correct:** ai_extract returns extracted entity values for requested labels.

**Why the others are wrong:**
- **A** — Translation only.
- **C** — Summaries aren't entities.
- **D** — Returns a single label.

Reference: [semi-structured-variant-and-ai-functions.md](../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 30

*(Section 5: Cost & Performance Optimization (15%))*

Which SQL reads changes from a Delta table between two timestamps?

A) `SELECT * FROM table_changes('silver.orders', '2026-12-01T00:00:00', '2026-12-02T00:00:00')`
B) `SELECT * FROM silver.orders VERSION AS OF '2026-12-01'`
C) `SELECT * FROM silver.orders@changes`
D) `DESCRIBE HISTORY silver.orders`

**Correct Answer: A**

**Why correct:** table_changes accepts version or timestamp ranges.

**Why the others are wrong:**
- **B** — Time travel returns a snapshot, not changes.
- **C** — Invalid syntax.
- **D** — History lists operations.

Reference: [change-data-feed-and-uniform.md](../../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 31

*(Section 6: Ensuring Data Security and Compliance (8%))*

A research dataset includes age, ZIP, and gender. Even without names, individuals could be re-identified. Which technique reduces this risk while keeping analytical value?

A) Keep exact values but add comments
B) Hash the ZIP codes
C) Generalize quasi-identifiers (age bands, ZIP prefixes) and suppress rare combinations (k-anonymity style)
D) Encrypt the table

**Correct Answer: C**

**Why correct:** Generalization and suppression reduce linkage risk.

```mermaid
flowchart LR
  R["age 37, ZIP 94107, F"] --> G["age 30-39, ZIP 941**, F"] --> K["group size ≥ k"]
  K -->|"rare combos"| S["suppress"]
```

Coarsening quasi-identifiers until each combination covers many people reduces re-identification risk while preserving analysis.

**Why the others are wrong:**
- **A** — Doesn't reduce risk.
- **B** — Hashes of small domains are reversible and still unique.
- **D** — Doesn't help published analysis.

Reference: [data-privacy-pii-and-compliance.md](../../../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md) · [Section 6 guide](../domain-6-data-security-and-compliance/README.md)

---

## Question 32

*(Section 7: Data Governance (5%))*

A new catalog `sandbox` should be visible only from the development workspace even though the metastore is shared with production. What feature enforces this?

A) A cluster policy
B) A comment on the catalog
C) A tag on the catalog
D) Workspace-catalog binding

**Correct Answer: D**

**Why correct:** Binding restricts which workspaces can access a catalog.

**Why the others are wrong:**
- **A** — Policies govern compute.
- **B** — Comments don't restrict access.
- **C** — Tags don't restrict access by themselves.

Reference: [privileges-and-access-control.md](../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 7 guide](../domain-7-data-governance/README.md)

---

## Question 33

*(Section 9: Data Modeling (5%))*

Which is a correct reason to prefer a metric view over a materialized view for a KPI like conversion rate?

A) Ratios must be computed from base measures at the query's grain; metric views compute measures at query time for any grouping
B) Metric views store precomputed results for every grain
C) Metric views don't require compute
D) Materialized views can't compute ratios

**Correct Answer: A**

**Why correct:** Metric views ensure correct aggregation semantics for ratios.

**Why the others are wrong:**
- **B** — They don't store every grain.
- **C** — They use compute.
- **D** — MVs can compute ratios at a fixed grain.

Reference: [medallion-and-dimensional-modeling.md](../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [Section 9 guide](../domain-9-data-modeling/README.md)

---

## Question 34

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

An SCD2 target must expose a 'current' view for analysts. What's the simplest approach?

A) Use DESCRIBE HISTORY
B) Create a view `SELECT * EXCEPT(__START_AT, __END_AT) FROM dim WHERE __END_AT IS NULL`
C) Copy current rows nightly
D) Maintain a second AUTO CDC SCD1 flow from the SCD2 table

**Correct Answer: B**

**Why correct:** Filtering open rows yields current state.

**Why the others are wrong:**
- **A** — Not a query of current rows.
- **C** — Stale and duplicative.
- **D** — Unnecessary complexity.

Reference: [auto-cdc-and-scd.md](../../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 35

*(Section 4: Monitoring and Alerting (10%))*

A team publishes the pipeline event log to a UC table. What's a key benefit?

A) It reduces pipeline costs to zero
B) Event data can be queried with SQL, joined with other data, and used for dashboards and alerts
C) It replaces expectations
D) It disables the pipeline UI

**Correct Answer: B**

**Why correct:** Persisted event logs enable observability tooling.

**Why the others are wrong:**
- **A** — No.
- **C** — Expectations still needed.
- **D** — UI remains.

Reference: [monitoring-alerts-and-event-logs.md](../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Section 4 guide](../domain-4-monitoring-and-alerting/README.md)

---

## Question 36

*(Section 8: Debugging and Deploying (10%))*

Which is a correct description of Git folders' role in CI/CD on Databricks?

A) Git folders are the CI system
B) Git folders replace the Git provider
C) Git folders deploy dashboards automatically
D) Git folders support developer workflows (branching, committing) in the workspace; production deployment is typically automated via CI (bundles or Git folder updates)

**Correct Answer: D**

**Why correct:** Git folders integrate development with Git; CI/CD automates deployment.

**Why the others are wrong:**
- **A** — CI runs elsewhere.
- **B** — Provider still hosts repos/PRs.
- **C** — Not automatic.

Reference: [git-folders.md](../../../01-databricks-fundamentals/devops/git-folders.md) · [Section 8 guide](../domain-8-debugging-and-deploying/README.md)

---

## Question 37

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

Which output mode and sink pattern fits a streaming job that maintains running totals per merchant in a Delta table updated every minute?

A) Update mode with foreachBatch MERGE into the Delta table
B) Append mode without watermark
C) Complete mode writing to a Kafka topic
D) Append mode with deletion vectors

**Correct Answer: A**

**Why correct:** Running totals change; update mode + MERGE maintains current totals.

```mermaid
flowchart LR
  S[["stream"]] --> AGG["groupBy merchant sum"] -->|"update mode"| FB["foreachBatch"] --> M["MERGE into gold.totals"]
```

Update mode emits only changed totals per batch; MERGE upserts them into the Delta table.

**Why the others are wrong:**
- **B** — Append aggregations need watermarks and emit final rows only.
- **C** — Not a Delta table.
- **D** — Deletion vectors don't define output semantics.

Reference: [structured-streaming.md](../../../01-databricks-fundamentals/streaming/structured-streaming.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 38

*(Section 5: Cost & Performance Optimization (15%))*

A query profile shows a filter on `event_date` but the scan reads all files, and the table's stats only cover the first 32 columns while `event_date` is column 45. What's the fix?

A) Increase warehouse size only
B) Disable Photon
C) Add ZORDER on a liquid-clustered table
D) Configure stats collection on `event_date` (e.g., `delta.dataSkippingStatsColumns`) and recompute/rewrite stats, or cluster on it

**Correct Answer: D**

**Why correct:** Skipping requires stats on the filter column.

**Why the others are wrong:**
- **A** — Doesn't fix skipping.
- **B** — Unrelated.
- **C** — Not allowed.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 39

*(Section 2: Data Ingestion & Acquisition (12%))*

A provider shares a table that later gets columns renamed via column mapping. What's a key consideration for recipients?

A) Shares break permanently
B) Schema changes propagate to recipients; coordinate changes (or share stable views) to avoid breaking consumers
C) Recipients must recreate catalogs daily
D) Recipients never see schema changes

**Correct Answer: B**

**Why correct:** Sharing is live; schema changes affect consumers.

**Why the others are wrong:**
- **A** — Not permanently.
- **C** — Not required.
- **D** — They do see changes.

Reference: [sharing-federation-and-clean-rooms.md](../../../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 40

*(Section 3: Data Manipulation (12%))*

Which practice controls LLM cost when enriching a 2-billion-row historical table once and new rows thereafter?

A) Call ai_query on every dashboard query
B) Use an MV that recomputes all rows daily
C) Re-enrich weekly
D) Backfill once in a batch job, then enrich only new rows via a streaming table (AI function in the incremental flow)

**Correct Answer: D**

**Why correct:** Incremental processing avoids repeated inference.

```mermaid
flowchart LR
  H[("history 2B rows")] -->|"one-time batch backfill"| E[("enriched table")]
  N[[new rows]] -->|"streaming table: ai_classify once per row"| E
```

Each row is paid for once: history in a backfill, new rows incrementally.

**Why the others are wrong:**
- **A** — Pays per query.
- **B** — Pays repeatedly.
- **C** — Pays repeatedly.

Reference: [semi-structured-variant-and-ai-functions.md](../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 41

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

Which statement about the RocksDB state store on Databricks is correct?

A) It stores data in Kafka
B) It stores streaming state on local disk with checkpointing, supporting large state with less JVM memory pressure than the in-memory default
C) It is required for stateless queries
D) It replaces checkpoints

**Correct Answer: B**

**Why correct:** RocksDB is recommended for large state and works with checkpoints.

**Why the others are wrong:**
- **A** — Not Kafka.
- **C** — Stateless queries don't need state stores.
- **D** — Checkpoints still required.

Reference: [structured-streaming.md](../../../01-databricks-fundamentals/streaming/structured-streaming.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 42

*(Section 6: Ensuring Data Security and Compliance (8%))*

A GDPR deletion must also cover a feature table and a gold aggregate keyed by a salted-hash customer key. How do you locate rows?

A) Compute the same salted hash from the customer's identifier (using the protected salt) and delete rows matching that key in each table
B) Delete all rows
C) Delete by email in gold
D) Hashes can't be matched

**Correct Answer: A**

**Why correct:** Deterministic pseudonyms can be recomputed to find related rows.

**Why the others are wrong:**
- **B** — Over-deletion.
- **C** — Gold doesn't store email.
- **D** — Deterministic hashes can be matched with the salt.

Reference: [data-privacy-pii-and-compliance.md](../../../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md) · [Section 6 guide](../domain-6-data-security-and-compliance/README.md)

---

## Question 43

*(Section 5: Cost & Performance Optimization (15%))*

A broadcast hint was added to a 3 GB table, and queries now fail with OOM. What does the query profile/plan likely show and what's the fix?

A) Disk cache misses; restart
B) No join; increase stats
C) BroadcastExchange of a large relation exhausting memory; remove the hint and let a shuffle join run
D) SortMergeJoin; add more shuffle partitions

**Correct Answer: C**

**Why correct:** Broadcasting large tables causes memory issues.

**Why the others are wrong:**
- **A** — Unrelated.
- **B** — There is a join.
- **D** — The hint forced broadcast.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 44

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A job's first task decides which of three downstream paths to execute based on a configuration table. If/else supports only two branches. How can three paths be implemented?

A) Use three jobs triggered manually
B) Chain If/else tasks (nested conditions) or use run-if conditions with task values to select one of three paths
C) Use For each
D) Not possible

**Correct Answer: B**

**Why correct:** Nested If/else tasks can express multi-way branching.

**Why the others are wrong:**
- **A** — Manual triggering isn't orchestration.
- **C** — For each iterates.
- **D** — It's possible.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 45

*(Section 4: Monitoring and Alerting (10%))*

Which alert would detect a 'silent failure' where a job succeeds but writes zero rows?

A) An alert on a query checking today's row count in the target table (e.g., = 0 or below baseline)
B) A Git hook
C) A failure notification
D) A duration warning

**Correct Answer: A**

**Why correct:** Success status doesn't guarantee data; data-level alerts catch it.

```mermaid
flowchart LR
  J["job: SUCCEEDED ✅"] --> T[("target: 0 rows today ⚠️")]
  A["alert: COUNT(*) today = 0"] --> T
  A --> N["notify on-call"]
```

Job-level notifications only see task outcomes; a data-level alert checks the actual output.

**Why the others are wrong:**
- **B** — Unrelated.
- **C** — Job didn't fail.
- **D** — Might not be slow.

Reference: [monitoring-alerts-and-event-logs.md](../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Section 4 guide](../domain-4-monitoring-and-alerting/README.md)

---

## Question 46

*(Section 8: Debugging and Deploying (10%))*

Which system table can show whether failed runs correlate with a specific trigger type (e.g., file arrival vs schedule)?

A) `system.billing.list_prices`
B) `system.access.column_lineage`
C) `system.lakeflow.job_run_timeline` (includes trigger type and result state)
D) `information_schema.columns`

**Correct Answer: C**

**Why correct:** Run timeline records trigger information and outcomes.

**Why the others are wrong:**
- **A** — Prices.
- **B** — Lineage.
- **D** — Metadata.

Reference: [system-tables.md](../../../01-databricks-fundamentals/observability/system-tables.md) · [Section 8 guide](../domain-8-debugging-and-deploying/README.md)

---

## Question 47

*(Section 2: Data Ingestion & Acquisition (12%))*

Which object represents an organization receiving data in OpenSharing?

A) External location
B) Provider
C) Recipient
D) Connection

**Correct Answer: C**

**Why correct:** Recipients are the receiving parties granted access to shares.

**Why the others are wrong:**
- **A** — External locations are storage.
- **B** — Provider is the sender (from the recipient's view).
- **D** — Connections are federation.

Reference: [sharing-federation-and-clean-rooms.md](../../../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 48

*(Section 3: Data Manipulation (12%))*

An engineer wants expectations to fail the update only when violations exceed a threshold (e.g., >5% of rows). Expectations themselves are per-row. What's a workable pattern?

A) Use warn/drop expectations for per-row rules and a downstream check (or alert/If-else task) that computes violation rate from event log metrics and fails/halts when > 5%
B) Use FAIL UPDATE
C) Disable expectations
D) Use a Delta CHECK constraint

**Correct Answer: A**

**Why correct:** Threshold-based enforcement uses metrics plus orchestration logic.

**Why the others are wrong:**
- **B** — Fails on any single violation.
- **C** — No monitoring.
- **D** — Fails on any violation.

Reference: [data-quality-expectations.md](../../../01-databricks-fundamentals/pipelines/data-quality-expectations.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 49

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

Which CLI command creates a job from a JSON specification file?

A) `databricks workspace import job.json`
B) `databricks jobs create --json @job.json`
C) `databricks fs cp job.json`
D) `databricks bundle run job.json`

**Correct Answer: B**

**Why correct:** jobs create accepts a JSON spec.

**Why the others are wrong:**
- **A** — Imports workspace files.
- **C** — Copies files.
- **D** — Bundle run requires bundle resources.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 50

*(Section 5: Cost & Performance Optimization (15%))*

Which choice reduces cost for an interactive development cluster that sits idle most of the afternoon?

A) Larger driver
B) Auto-termination (or using serverless notebooks)
C) Disable autoscaling
D) More workers

**Correct Answer: B**

**Why correct:** Stopping idle compute saves money.

**Why the others are wrong:**
- **A** — More cost.
- **C** — More cost.
- **D** — More cost.

Reference: [compute-options.md](../../../01-databricks-fundamentals/platform/compute-options.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 51

*(Section 7: Data Governance (5%))*

Which statement about governed tags vs ungoverned tags is correct?

A) Governed tags have centrally defined keys/allowed values and controlled assignment, enabling use in ABAC policies; ungoverned tags are free-form labels
B) Governed tags can only be applied to catalogs
C) There's no difference
D) Ungoverned tags can drive ABAC policies

**Correct Answer: A**

**Why correct:** Governance of tags is what makes them trustworthy for policy.

**Why the others are wrong:**
- **B** — Applicable to tables/columns too.
- **C** — There is a difference.
- **D** — They can't.

Reference: [lineage-tags-and-discovery.md](../../../01-databricks-fundamentals/unity-catalog/lineage-tags-and-discovery.md) · [Section 7 guide](../domain-7-data-governance/README.md)

---

## Question 52

*(Section 9: Data Modeling (5%))*

A fact table should be clustered for the most common BI filters: `store_id` and `sale_date`. Which DDL is appropriate on a new UC managed table?

A) `ZORDER BY (store_id, sale_date)` in CREATE
B) `CLUSTER BY (store_id) PARTITIONED BY (sale_date)`
C) `CREATE TABLE ... CLUSTER BY (store_id, sale_date)`
D) `PARTITIONED BY (store_id, sale_date)`

**Correct Answer: C**

**Why correct:** Liquid clustering keys align with access patterns without partitioning.

**Why the others are wrong:**
- **A** — ZORDER is an OPTIMIZE option, not DDL.
- **B** — Not compatible.
- **D** — Risks over-partitioning.

Reference: [medallion-and-dimensional-modeling.md](../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [Section 9 guide](../domain-9-data-modeling/README.md)

---

## Question 53

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

Which scenario requires classic compute rather than serverless?

A) A Python script using pandas
B) A daily PySpark ETL
C) A SQL transformation
D) A task needing a custom Docker container image and GPU-specific drivers installed via init scripts

**Correct Answer: D**

**Why correct:** Custom containers/init scripts/GPU drivers require classic compute.

**Why the others are wrong:**
- **A** — Supported via environments.
- **B** — Serverless handles typical ETL.
- **C** — SQL is supported.

Reference: [compute-options.md](../../../01-databricks-fundamentals/platform/compute-options.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 54

*(Section 6: Ensuring Data Security and Compliance (8%))*

Which workspace permission lets a user run a SQL warehouse but not change its configuration?

A) CAN MONITOR only
B) IS OWNER
C) CAN USE
D) CAN MANAGE

**Correct Answer: C**

**Why correct:** CAN USE allows running queries on the warehouse.

**Why the others are wrong:**
- **A** — Monitoring doesn't allow running queries.
- **B** — Full control.
- **D** — Allows configuration.

Reference: [privileges-and-access-control.md](../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 6 guide](../domain-6-data-security-and-compliance/README.md)

---

## Question 55

*(Section 4: Monitoring and Alerting (10%))*

Which source would show that a declarative pipeline update spent most time waiting for cluster resources?

A) The pipeline event log (`cluster_resources` / update progress events) and update timeline in the pipeline UI
B) Git folder history
C) Catalog Explorer comments
D) system.billing.list_prices

**Correct Answer: A**

**Why correct:** Event logs include resource and progress events.

**Why the others are wrong:**
- **B** — Code only.
- **C** — Metadata only.
- **D** — Prices only.

Reference: [monitoring-alerts-and-event-logs.md](../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Section 4 guide](../domain-4-monitoring-and-alerting/README.md)

---

## Question 56

*(Section 8: Debugging and Deploying (10%))*

A SQL warehouse query occasionally fails with a timeout during peak hours but succeeds off-peak. Which evidence and fix are most appropriate?

A) Disable Unity Catalog
B) Add ZORDER to all tables
C) Check query history/profile for queueing time; increase warehouse max clusters for concurrency (or schedule heavy queries off-peak)
D) Enable deletion vectors

**Correct Answer: C**

**Why correct:** Peak-time failures with queueing indicate concurrency limits.

**Why the others are wrong:**
- **A** — Not an option.
- **B** — Not the cause.
- **D** — Unrelated.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 8 guide](../domain-8-debugging-and-deploying/README.md)

---

## Question 57

*(Section 2: Data Ingestion & Acquisition (12%))*

A federated foreign catalog for PostgreSQL is slow for a query with a filter on an indexed column. What feature helps performance?

A) Disk cache on the foreign table
B) Liquid clustering on the foreign table
C) Deletion vectors
D) Predicate pushdown to the source so filtering happens in PostgreSQL

**Correct Answer: D**

**Why correct:** Federation pushes down filters/projections to the source engine.

**Why the others are wrong:**
- **A** — Not the primary mechanism for federated scans.
- **B** — Can't cluster external DB tables.
- **C** — Delta-only feature.

Reference: [sharing-federation-and-clean-rooms.md](../../../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 58

*(Section 3: Data Manipulation (12%))*

Which join returns customers that have no orders, efficiently at scale?

A) `customers.union(orders)`
B) `customers.join(orders, 'customer_id', 'inner')`
C) `customers.join(orders, 'customer_id', 'left_anti')`
D) `customers.crossJoin(orders)`

**Correct Answer: C**

**Why correct:** Left anti returns non-matching left rows.

**Why the others are wrong:**
- **A** — Stacks rows.
- **B** — Returns only matches.
- **D** — Cartesian.

Reference: [dataframe-api-and-spark-sql.md](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 59

*(Section 5: Cost & Performance Optimization (15%))*

Which is a sign a table is over-partitioned?

A) Liquid clustering enabled
B) No partitions
C) A few partitions of several GB each
D) Thousands of partitions each with a few small files (well under 1 GB per partition)

**Correct Answer: D**

**Why correct:** Many tiny partitions indicate over-partitioning.

**Why the others are wrong:**
- **A** — Different strategy.
- **B** — Not over-partitioned.
- **C** — Healthy.

Reference: [table-layout-and-optimization.md](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 60

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

Integration tests should run against realistic data without touching production. What's the recommended setup?

A) Skip integration tests
B) Run tests on production tables
C) Deploy the bundle to a staging target using a staging catalog populated with representative (masked) data, then run test jobs
D) Use only mocked DataFrames

**Correct Answer: C**

**Why correct:** Staging isolates tests while exercising real pipelines.

**Why the others are wrong:**
- **A** — Leaves gaps.
- **B** — Risky.
- **D** — Unit-level only.

Reference: [testing-and-dependencies.md](../../../01-databricks-fundamentals/devops/testing-and-dependencies.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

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
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Liquid clustering** | Delta's way of physically grouping rows with similar key values, adjustable at any time. | Lets queries skip files that can't match a filter — replaces partitioning and Z-ORDER for most tables. |
| **OPTIMIZE** | A command that compacts many small files into fewer large ones (and applies clustering). | Faster reads; fixes the "small files problem". |
| **Predictive optimization** | Databricks automatically running OPTIMIZE, VACUUM and statistics collection on Unity Catalog managed tables. | No maintenance jobs to schedule; tables stay fast and cheap. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Kafka / Kinesis** | Message streaming services that carry real-time events. | Common streaming sources for Structured Streaming. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
<!-- terms:end -->
