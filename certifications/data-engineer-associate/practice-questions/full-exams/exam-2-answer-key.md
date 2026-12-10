# Associate Full Mock Exam 2 — Answer Key & Explanations

Companion to [exam-2-questions.md](exam-2-questions.md). For each question: the correct letter, why it's right, why each distractor is wrong, and where to review.

## Score tracker by section

| Section | Questions | Your correct |
|---|---|---|
| 1. Databricks Intelligence Platform (6%) | 3 | ___ |
| 2. Data Ingestion and Loading (21%) | 9 | ___ |
| 3. Data Transformation and Modeling (22%) | 10 | ___ |
| 4. Working with Lakeflow Jobs (16%) | 7 | ___ |
| 5. Implementing CI/CD (10%) | 5 | ___ |
| 6. Troubleshooting, Monitoring, and Optimization (10%) | 4 | ___ |
| 7. Governance and Security (15%) | 7 | ___ |
| **Total** | **45** | ___ / 45 |

Passing guidance: Databricks doesn't publish a cut score for the current versions; treat **≥ 80%** here as ready, **70–79%** as borderline (review every miss), **< 70%** as not yet.

---

## Question 1 — Section 3

**Correct Answer: B**

**Why B is correct:** `CREATE OR REPLACE TABLE` atomically replaces the contents as a new version, preserving history for time travel.

**Why the other options are wrong:**
- **A:** Truncate + insert is two separate commits; readers can see an empty table in between.
- **C:** Drop + create loses history and briefly leaves no table.
- **D:** Delete + insert is also two commits and slower.

Review: [delta-lake-core.md](../../../../01-databricks-fundamentals/delta-lake/delta-lake-core.md) · [Section 3 guide](../../domain-3-data-transformation-and-modeling/README.md)

---

## Question 2 — Section 2

**Correct Answer: A**

**Why A is correct:** The VALIDATE clause parses the source data and reports problems without loading it.

**Why the other options are wrong:**
- **B:** OPTIMIZE compacts existing table files.
- **C:** force reloads files and writes data.
- **D:** DESCRIBE DETAIL describes tables, not file parsing.

Review: [copy-into-and-file-ingestion.md](../../../../01-databricks-fundamentals/ingestion/copy-into-and-file-ingestion.md) · [Section 2 guide](../../domain-2-data-ingestion-and-loading/README.md)

---

## Question 3 — Section 4

**Correct Answer: A**

**Why A is correct:** SQL tasks run queries, SQL files, alerts, or dashboards on a SQL warehouse.

**Why the other options are wrong:**
- **B:** Wheel tasks run Python packages.
- **C:** dbt tasks run dbt projects.
- **D:** A notebook could run SQL but isn't the native way to run a saved query on a warehouse.

Review: [lakeflow-jobs.md](../../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 4 — Section 7

**Correct Answer: C**

**Why C is correct:** Storage credentials encapsulate cloud identities; external locations bind them to paths, and UC privileges on external locations control who can use them.

**Why the other options are wrong:**
- **A:** Managed volumes use UC-managed storage, not an arbitrary S3 path.
- **B:** Sharing keys with users bypasses governance.
- **D:** Mounts are a legacy, ungoverned pattern.

Review: [object-model-and-securables.md](../../../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md) · [Section 7 guide](../../domain-7-governance-and-security/README.md)

---

## Question 5 — Section 5

**Correct Answer: A**

**Why A is correct:** Feature branches isolate changes until they're reviewed and merged.

**Why the other options are wrong:**
- **B:** Committing to main bypasses review and affects everyone.
- **C:** Shared working copies cause conflicts; each developer should have their own Git folder.
- **D:** Deleting main is destructive.

Review: [git-folders.md](../../../../01-databricks-fundamentals/devops/git-folders.md) · [Section 5 guide](../../domain-5-implementing-ci-cd/README.md)

---

## Question 6 — Section 6

**Correct Answer: D**

**Why D is correct:** The matrix view displays each task's outcome across recent runs, making intermittent failures and slowdowns obvious.

**Why the other options are wrong:**
- **A:** Environment shows Spark configs.
- **B:** Catalog Explorer shows data, not job runs.
- **C:** Revisions show code changes, not run outcomes.

Review: [monitoring-alerts-and-event-logs.md](../../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Section 6 guide](../../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 7 — Section 3

**Correct Answer: C**

**Why C is correct:** `withColumnRenamed` renames a column, and `drop` removes columns.

**Why the other options are wrong:**
- **A:** `alias` on a DataFrame names the DataFrame, not the column.
- **B:** Spark DataFrames don't have a pandas-style `rename` method.
- **D:** `withColumn` requires a column expression.

Review: [dataframe-api-and-spark-sql.md](../../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../../domain-3-data-transformation-and-modeling/README.md)

---

## Question 8 — Section 1

**Correct Answer: B**

**Why B is correct:** Unity Catalog is the unified governance layer: permissions, audit logs, lineage, and discovery for data and AI assets across workspaces.

**Why the other options are wrong:**
- **A:** Spark is the processing engine.
- **C:** The ML runtime is a compute image with ML libraries.
- **D:** Delta Lake is the table format providing ACID transactions and versioning.

Review: [lakehouse-and-data-intelligence-platform.md](../../../../01-databricks-fundamentals/platform/lakehouse-and-data-intelligence-platform.md) · [Section 1 guide](../../domain-1-databricks-intelligence-platform/README.md)

---

## Question 9 — Section 2

**Correct Answer: C**

**Why C is correct:** Directory listing needs no extra cloud setup and works well at modest volumes; notification/file events are for very large directories and high arrival rates.

**Why the other options are wrong:**
- **A:** Listing a huge directory each batch scales poorly.
- **B:** At millions of files per hour, repeated listing becomes slow and costly.
- **D:** Neither mode guarantees sub-second latency; it's not a reason to pick listing.

Review: [auto-loader.md](../../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Section 2 guide](../../domain-2-data-ingestion-and-loading/README.md)

---

## Question 10 — Section 4

**Correct Answer: D**

**Why D is correct:** Continuous jobs ensure there is always an active run, starting a new one when the previous ends.

**Why the other options are wrong:**
- **A:** A schedule would start overlapping or periodic runs rather than maintaining one active run.
- **B:** Manual requires human action.
- **C:** File arrival only starts runs when files land.

Review: [lakeflow-jobs.md](../../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 11 — Section 7

**Correct Answer: B**

**Why B is correct:** Managed volumes' storage is managed by Unity Catalog; dropping the volume removes its data. External volumes keep files.

**Why the other options are wrong:**
- **A:** There's no automatic move.
- **C:** Non-empty managed volumes can be dropped.
- **D:** That's external volume behaviour.

Review: [workspace-notebooks-and-volumes.md](../../../../01-databricks-fundamentals/platform/workspace-notebooks-and-volumes.md) · [Section 7 guide](../../domain-7-governance-and-security/README.md)

---

## Question 12 — Section 3

**Correct Answer: C**

**Why C is correct:** UNION ALL concatenates rows without de-duplication, avoiding an expensive shuffle.

**Why the other options are wrong:**
- **A:** EXCEPT returns rows in a not in b.
- **B:** UNION removes duplicates, losing legitimate rows and adding cost.
- **D:** INTERSECT returns only common rows.

Review: [05-sql-for-data-engineering.md](../../../../00-foundations/05-sql-for-data-engineering.md) · [Section 3 guide](../../domain-3-data-transformation-and-modeling/README.md)

---

## Question 13 — Section 2

**Correct Answer: D**

**Why D is correct:** The rescued data column captures values that don't match the expected schema (including type mismatches), so data isn't lost and the stream continues.

**Why the other options are wrong:**
- **A:** Type mismatches are rescued, not fatal, when the rescued column is enabled.
- **B:** Only the mismatched value is rescued; the file is processed.
- **C:** Auto Loader doesn't change column types for mismatches.

Review: [auto-loader.md](../../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Section 2 guide](../../domain-2-data-ingestion-and-loading/README.md)

---

## Question 14 — Section 5

**Correct Answer: D**

**Why D is correct:** Precedence is: `--var` flag, then `BUNDLE_VAR_` environment variables, then target values, then defaults.

**Why the other options are wrong:**
- **A:** Defaults have the lowest precedence.
- **B:** The environment variable overrides the target value.
- **C:** Multiple sources are resolved by precedence, not errors.

Review: [declarative-automation-bundles.md](../../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 5 guide](../../domain-5-implementing-ci-cd/README.md)

---

## Question 15 — Section 3

**Correct Answer: B**

**Why B is correct:** A cross join produces the Cartesian product: 12 × 300 = 3,600 rows.

**Why the other options are wrong:**
- **A:** Union stacks rows; it doesn't combine them.
- **C:** There's no shared key; an inner join wouldn't create all combinations.
- **D:** A left join requires a matching key.

Review: [dataframe-api-and-spark-sql.md](../../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../../domain-3-data-transformation-and-modeling/README.md)

---

## Question 16 — Section 4

**Correct Answer: C**

**Why C is correct:** AT_LEAST_ONE_FAILED runs the task when one or more dependencies fail — ideal for compensating or alerting tasks.

**Why the other options are wrong:**
- **A:** NONE_FAILED runs when no dependency failed.
- **B:** ALL_SUCCESS runs only when everything succeeded.
- **D:** ALL_DONE runs regardless of outcome, sending pages on success too.

Review: [lakeflow-jobs.md](../../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 17 — Section 7

**Correct Answer: C**

**Why C is correct:** CREATE TABLE on a schema allows creating tables in that schema only.

**Why the other options are wrong:**
- **A:** MODIFY allows writing data, not creating tables.
- **B:** ALL PRIVILEGES is far too broad.
- **D:** Catalog-level CREATE TABLE applies to all schemas in prod.

Review: [privileges-and-access-control.md](../../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 7 guide](../../domain-7-governance-and-security/README.md)

---

## Question 18 — Section 6

**Correct Answer: A**

**Why A is correct:** Capacity errors come from the cloud provider; changing instance type/zone, using flexible instance options, or serverless avoids the shortage.

**Why the other options are wrong:**
- **B:** Libraries aren't related to capacity errors.
- **C:** UC has nothing to do with cloud capacity.
- **D:** Spark configs don't affect VM provisioning.

Review: [compute-options.md](../../../../01-databricks-fundamentals/platform/compute-options.md) · [Section 6 guide](../../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 19 — Section 2

**Correct Answer: A**

**Why A is correct:** `maxFilesPerTrigger` (or `maxBytesPerTrigger`) rate-limits each micro-batch; `availableNow` processes the backlog across multiple bounded batches.

**Why the other options are wrong:**
- **B:** mergeSchema affects schema evolution.
- **C:** Excluding existing files would skip the backlog entirely.
- **D:** Notification mode changes discovery, not batch size.

Review: [auto-loader.md](../../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Section 2 guide](../../domain-2-data-ingestion-and-loading/README.md)

---

## Question 20 — Section 3

**Correct Answer: D**

**Why D is correct:** Tables smaller than the auto-broadcast threshold are broadcast; raising it allows a moderately sized dimension to be broadcast (memory permitting).

**Why the other options are wrong:**
- **A:** Default parallelism affects RDD operations, not join strategy.
- **B:** More shuffle partitions don't avoid the shuffle.
- **C:** -1 disables broadcast joins entirely.

Review: [performance-tuning-and-spark-ui.md](../../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 3 guide](../../domain-3-data-transformation-and-modeling/README.md)

---

## Question 21 — Section 1

**Correct Answer: C**

**Why C is correct:** Pools keep idle, ready instances so clusters acquire nodes faster; idle pool instances cost cloud VM fees but no DBUs.

**Why the other options are wrong:**
- **A:** An always-on all-purpose cluster avoids startup but costs far more and is not recommended for production jobs.
- **B:** Photon speeds query execution, not provisioning.
- **D:** Shuffle partitions don't affect cluster startup.

Review: [compute-options.md](../../../../01-databricks-fundamentals/platform/compute-options.md) · [Section 1 guide](../../domain-1-databricks-intelligence-platform/README.md)

---

## Question 22 — Section 2

**Correct Answer: A**

**Why A is correct:** MySQL CDC reads row-level change events from the binary log; row-based logging is required to capture full row changes.

**Why the other options are wrong:**
- **B:** Foreign keys are unrelated to change capture.
- **C:** The general log records statements for debugging, not row changes for CDC.
- **D:** Views don't provide change streams or deletes.

Review: [lakeflow-connect.md](../../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../../domain-2-data-ingestion-and-loading/README.md)

---

## Question 23 — Section 4

**Correct Answer: B**

**Why B is correct:** If/else condition tasks support equality and numeric comparison operators on operands that can include parameters and task values.

**Why the other options are wrong:**
- **A:** Numeric comparisons are also supported.
- **C:** They don't evaluate arbitrary code.
- **D:** Pattern matching isn't the supported operator set.

Review: [lakeflow-jobs.md](../../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 24 — Section 5

**Correct Answer: C**

**Why C is correct:** `bundle destroy` removes resources and files deployed for the target.

**Why the other options are wrong:**
- **A:** Validate doesn't change anything.
- **B:** Git operations don't remove workspace resources.
- **D:** Deleting the workspace root is dangerous and doesn't target bundle resources.

Review: [declarative-automation-bundles.md](../../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 5 guide](../../domain-5-implementing-ci-cd/README.md)

---

## Question 25 — Section 7

**Correct Answer: C**

**Why C is correct:** Owners have full control; assigning ownership to groups avoids orphaned objects when people leave and supports team management.

**Why the other options are wrong:**
- **A:** Concentrating ownership on one person is risky.
- **B:** Every securable has an owner.
- **D:** Individual ownership is fragile.

Review: [privileges-and-access-control.md](../../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 7 guide](../../domain-7-governance-and-security/README.md)

---

## Question 26 — Section 3

**Correct Answer: D**

**Why D is correct:** Executor OOMs mean each executor lacks memory for its tasks; more executor memory (often via larger/memory-optimized instances) addresses it.

**Why the other options are wrong:**
- **A:** Fewer partitions make each task bigger, worsening OOMs.
- **B:** Broadcasting larger tables increases memory pressure.
- **C:** The driver isn't the failing component.

Review: [performance-tuning-and-spark-ui.md](../../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 3 guide](../../domain-3-data-transformation-and-modeling/README.md)

---

## Question 27 — Section 2

**Correct Answer: D**

**Why D is correct:** Managed connectors handle source schema evolution so new fields appear in the target tables without custom code.

**Why the other options are wrong:**
- **A:** Connectors write to UC tables, not side files.
- **B:** Managed connectors are designed to handle schema changes.
- **C:** Tables are maintained incrementally, not recreated.

Review: [lakeflow-connect.md](../../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../../domain-2-data-ingestion-and-loading/README.md)

---

## Question 28 — Section 6

**Correct Answer: D**

**Why D is correct:** Liquid clustering keys can be changed in place; new data and OPTIMIZE use the new keys (OPTIMIZE FULL re-clusters all existing data).

**Why the other options are wrong:**
- **A:** Partitioning by a high-cardinality key causes small-file problems.
- **B:** A rebuild is unnecessary.
- **C:** ZORDER isn't supported on liquid-clustered tables.

Review: [table-layout-and-optimization.md](../../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 6 guide](../../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 29 — Section 4

**Correct Answer: A**

**Why A is correct:** Task-level retries re-execute just that task; configuration includes max retries and minimum retry interval.

**Why the other options are wrong:**
- **B:** Only the failed task is retried.
- **C:** Retries are bounded by configuration.
- **D:** Deterministic logic errors fail on every attempt.

Review: [lakeflow-jobs.md](../../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 30 — Section 7

**Correct Answer: B**

**Why B is correct:** Row filters are attached with `SET ROW FILTER <function> ON (<columns>)`.

**Why the other options are wrong:**
- **A:** Not valid SQL.
- **C:** SET MASK attaches a column mask, not a row filter.
- **D:** A view is a different mechanism and doesn't secure the base table.

Review: [row-filters-column-masks-and-abac.md](../../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [Section 7 guide](../../domain-7-governance-and-security/README.md)

---

## Question 31 — Section 3

**Correct Answer: B**

**Why B is correct:** Materialized views persist results and refresh them; views are saved queries executed on every read.

**Why the other options are wrong:**
- **A:** Views can be used anywhere SQL runs.
- **C:** Standard views don't store results.
- **D:** Dashboards commonly query materialized views.

Review: [medallion-and-dimensional-modeling.md](../../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [Section 3 guide](../../domain-3-data-transformation-and-modeling/README.md)

---

## Question 32 — Section 5

**Correct Answer: B**

**Why B is correct:** `databricks.yml` uses `include` globs to pull in additional configuration files.

**Why the other options are wrong:**
- **A:** Notebooks don't load bundle configuration.
- **C:** Files must be referenced via include.
- **D:** Only one databricks.yml exists; others are included.

Review: [declarative-automation-bundles.md](../../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 5 guide](../../domain-5-implementing-ci-cd/README.md)

---

## Question 33 — Section 2

**Correct Answer: C**

**Why C is correct:** Secret scopes store credentials securely and redact them in outputs, keeping them out of code and Git.

**Why the other options are wrong:**
- **A:** Comments are visible to anyone who can read the notebook.
- **B:** Widget values are visible and logged.
- **D:** Committing secrets to Git exposes them permanently.

Review: [lakeflow-connect.md](../../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../../domain-2-data-ingestion-and-loading/README.md)

---

## Question 34 — Section 3

**Correct Answer: D**

**Why D is correct:** Temporary views within a pipeline encapsulate reusable logic without persisting data or publishing to the catalog.

**Why the other options are wrong:**
- **A:** Materializing adds storage and refresh cost without need.
- **B:** A separate job adds orchestration complexity.
- **C:** Streaming tables persist data.

Review: [lakeflow-declarative-pipelines.md](../../../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [Section 3 guide](../../domain-3-data-transformation-and-modeling/README.md)

---

## Question 35 — Section 4

**Correct Answer: C**

**Why C is correct:** Dashboard tasks refresh AI/BI dashboards within a job and can send updates to subscribers.

**Why the other options are wrong:**
- **A:** If/else only branches.
- **B:** Pipeline tasks run declarative pipelines.
- **D:** Run Job triggers another job.

Review: [databricks-sql.md](../../../../01-databricks-fundamentals/platform/databricks-sql.md) · [Section 4 guide](../../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 36 — Section 7

**Correct Answer: B**

**Why B is correct:** ABAC policies specify the principals they apply to and exceptions, so exempt groups see unmasked values.

**Why the other options are wrong:**
- **A:** Tags are on data, not per-user.
- **C:** Duplicating data defeats governance.
- **D:** Broad grants don't bypass masks and are over-privileged.

Review: [row-filters-column-masks-and-abac.md](../../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [Section 7 guide](../../domain-7-governance-and-security/README.md)

---

## Question 37 — Section 1

**Correct Answer: B**

**Why B is correct:** Serverless pricing bundles infrastructure into the DBU rate and stops billing when work ends; classic clusters incur DBUs plus cloud VM charges, including idle time while running.

**Why the other options are wrong:**
- **A:** Classic VMs are billed by the cloud provider.
- **C:** Serverless jobs are billed by usage.
- **D:** Serverless is usage-based, not a flat fee.

Review: [compute-options.md](../../../../01-databricks-fundamentals/platform/compute-options.md) · [Section 1 guide](../../domain-1-databricks-intelligence-platform/README.md)

---

## Question 38 — Section 2

**Correct Answer: D**

**Why D is correct:** `from_json` parses a JSON string into a STRUCT with the provided schema, from which typed fields can be selected.

**Why the other options are wrong:**
- **A:** `to_json` converts structs to JSON strings — the reverse.
- **B:** Splitting on commas breaks on nested JSON.
- **C:** `explode` works on arrays/maps.

Review: [semi-structured-variant-and-ai-functions.md](../../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) · [Section 2 guide](../../domain-2-data-ingestion-and-loading/README.md)

---

## Question 39 — Section 3

**Correct Answer: B**

**Why B is correct:** Quarantine is implemented by routing rows that fail the rules to a separate table while the main table keeps only valid rows.

**Why the other options are wrong:**
- **A:** Failing stops the pipeline rather than separating rows.
- **C:** Drop alone loses the invalid rows.
- **D:** Warn-only lets invalid rows into silver.

Review: [data-quality-expectations.md](../../../../01-databricks-fundamentals/pipelines/data-quality-expectations.md) · [Section 3 guide](../../domain-3-data-transformation-and-modeling/README.md)

---

## Question 40 — Section 6

**Correct Answer: D**

**Why D is correct:** AQE re-optimizes plans during execution using runtime statistics, including skew join handling and partition coalescing.

**Why the other options are wrong:**
- **A:** Auto Loader ingests files.
- **B:** Disk caching speeds repeated reads.
- **C:** Photon is a vectorized engine; runtime re-planning is AQE.

Review: [performance-tuning-and-spark-ui.md](../../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 6 guide](../../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 41 — Section 5

**Correct Answer: C**

**Why C is correct:** Conflicting edits must be resolved manually; Git folders provide a conflict resolution experience, after which the result is committed.

**Why the other options are wrong:**
- **A:** Files aren't deleted on conflict.
- **B:** Git doesn't auto-resolve conflicting line changes by timestamp.
- **D:** Pulls with conflicts are supported, requiring resolution.

Review: [git-folders.md](../../../../01-databricks-fundamentals/devops/git-folders.md) · [Section 5 guide](../../domain-5-implementing-ci-cd/README.md)

---

## Question 42 — Section 4

**Correct Answer: C**

**Why C is correct:** File arrival triggers can wait a configured time after the last file change before starting a run, allowing batch uploads to complete.

**Why the other options are wrong:**
- **A:** Timeouts don't affect trigger timing.
- **B:** Retries don't affect when runs start.
- **D:** Continuous runs ignore arrival completeness.

Review: [lakeflow-jobs.md](../../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 43 — Section 7

**Correct Answer: C**

**Why C is correct:** ABAC relies on governed tags to ensure classification is controlled and trustworthy.

**Why the other options are wrong:**
- **A:** Customers define governed tags.
- **B:** Governed tags can be applied to tables and columns, not just catalogs.
- **D:** Ungoverned tags can't drive access policies.

Review: [row-filters-column-masks-and-abac.md](../../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [Section 7 guide](../../domain-7-governance-and-security/README.md)

---

## Question 44 — Section 2

**Correct Answer: C**

**Why C is correct:** Incremental ingestion tracks progress (checkpoints, file logs, CDC positions) so each run handles only new or changed data.

**Why the other options are wrong:**
- **A:** That describes low-latency streaming, which isn't required for incremental processing.
- **B:** Incremental ingestion is ongoing.
- **D:** That's a full batch reload.

Review: [08-batch-streaming-and-cdc.md](../../../../00-foundations/08-batch-streaming-and-cdc.md) · [Section 2 guide](../../domain-2-data-ingestion-and-loading/README.md)

---

## Question 45 — Section 3

**Correct Answer: D**

**Why D is correct:** Delta constraints are enforced transactionally; any violating row causes the whole write to fail.

**Why the other options are wrong:**
- **A:** Constraints aren't removed automatically.
- **B:** Delta doesn't partially commit a write.
- **C:** CHECK constraints are enforced, not advisory.

Review: [delta-lake-core.md](../../../../01-databricks-fundamentals/delta-lake/delta-lake-core.md) · [Section 3 guide](../../domain-3-data-transformation-and-modeling/README.md)

---
