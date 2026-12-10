# Associate Full Mock Exam 1 — Answer Key & Explanations

Companion to [exam-1-questions.md](exam-1-questions.md). For each question: the correct letter, why it's right, why each distractor is wrong, and where to review.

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

**Correct Answer: D**

**Why D is correct:** `split` returns an array, and index `[1]` is the second element (zero-based), which is 'Clara'.

**Why the other options are wrong:**
- **A:** 'Maria' is index 0.
- **B:** Indexing selects a single element from the array.
- **C:** 'Santos' is index 2.

Review: [dataframe-api-and-spark-sql.md](../../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../../domain-3-data-transformation-and-modeling/README.md)

---

## Question 2 — Section 2

**Correct Answer: A**

**Why A is correct:** To avoid type-mismatch failures as files vary, Auto Loader defaults to STRING for CSV/JSON; enabling `inferColumnTypes` or adding `schemaHints` yields typed columns.

**Why the other options are wrong:**
- **B:** A missing checkpoint affects progress tracking, not inferred types.
- **C:** Delta supports all Spark types; the string types come from inference settings.
- **D:** Auto Loader reads CSV with headers via the `header` option.

Review: [auto-loader.md](../../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Section 2 guide](../../domain-2-data-ingestion-and-loading/README.md)

---

## Question 3 — Section 4

**Correct Answer: D**

**Why D is correct:** When data arrival is predictable and the SLA is clock-based, a time-based schedule is simplest and sufficient.

**Why the other options are wrong:**
- **A:** Table update could work but adds complexity when a predictable schedule meets the SLA.
- **B:** Continuous runs are wasteful for a once-daily report.
- **C:** File arrival adds nothing when timing is predictable and isn't tied to files here.

Review: [lakeflow-jobs.md](../../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 4 — Section 7

**Correct Answer: B**

**Why B is correct:** `DESCRIBE EXTENDED` includes table metadata such as Type (MANAGED/EXTERNAL) and Location.

**Why the other options are wrong:**
- **A:** SHOW TABLES lists names only.
- **C:** DESCRIBE HISTORY shows versions/operations.
- **D:** SHOW GRANTS shows permissions.

Review: [object-model-and-securables.md](../../../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md) · [Section 7 guide](../../domain-7-governance-and-security/README.md)

---

## Question 5 — Section 5

**Correct Answer: D**

**Why D is correct:** Git folders support common Git operations in the workspace; repository administration, PR approval, and CI runner setup happen in the Git provider.

**Why the other options are wrong:**
- **A:** PR approvals and branch protection are Git-provider features.
- **B:** CI runners are configured in the CI system.
- **C:** Repository creation happens in the provider.

Review: [git-folders.md](../../../../01-databricks-fundamentals/devops/git-folders.md) · [Section 5 guide](../../domain-5-implementing-ci-cd/README.md)

---

## Question 6 — Section 6

**Correct Answer: D**

**Why D is correct:** Run history provides a baseline; comparing task durations pinpoints where time went before choosing a fix.

**Why the other options are wrong:**
- **A:** Notifications don't affect performance.
- **B:** Recreating the job loses history and doesn't diagnose anything.
- **C:** Scaling before diagnosing may not help (e.g., skew) and increases cost.

Review: [monitoring-alerts-and-event-logs.md](../../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Section 6 guide](../../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 7 — Section 3

**Correct Answer: D**

**Why D is correct:** `dropna` with `subset` drops rows having nulls in the listed columns only.

**Why the other options are wrong:**
- **A:** Without subset, any null in any column drops the row.
- **B:** This keeps only the rows with null `customer_id` — the opposite.
- **C:** `fillna` replaces nulls instead of removing rows.

Review: [dataframe-api-and-spark-sql.md](../../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../../domain-3-data-transformation-and-modeling/README.md)

---

## Question 8 — Section 1

**Correct Answer: A**

**Why A is correct:** Databricks has a control plane (managed services) and a compute plane; serverless compute resources live in a serverless compute plane in Databricks' account, while classic clusters are launched in the customer's own cloud account network.

**Why the other options are wrong:**
- **B:** Only classic compute runs in the customer VPC.
- **C:** This reverses the two models.
- **D:** The control plane hosts services like the web app and scheduler, not customer workloads.

Review: [architecture-control-and-compute-plane.md](../../../../01-databricks-fundamentals/platform/architecture-control-and-compute-plane.md) · [Section 1 guide](../../domain-1-databricks-intelligence-platform/README.md)

---

## Question 9 — Section 2

**Correct Answer: A**

**Why A is correct:** The schema location stores inferred schema versions, and the checkpoint stores stream offsets and the record of discovered files for exactly-once processing.

**Why the other options are wrong:**
- **B:** These filter which files are read.
- **C:** These control batch size and format, not schema persistence or progress.
- **D:** These are Delta write options for schema changes, not progress tracking.

Review: [auto-loader.md](../../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Section 2 guide](../../domain-2-data-ingestion-and-loading/README.md)

---

## Question 10 — Section 4

**Correct Answer: B**

**Why B is correct:** The default run-if is ALL_SUCCESS, so a failed dependency prevents the downstream task from running.

**Why the other options are wrong:**
- **A:** Tasks don't run with empty inputs after upstream failure.
- **C:** Retries only happen if configured, and they're not infinite.
- **D:** That would require AT_LEAST_ONE_SUCCESS.

Review: [lakeflow-jobs.md](../../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 11 — Section 7

**Correct Answer: C**

**Why C is correct:** Unity Catalog supports converting external tables to managed with `ALTER TABLE ... SET MANAGED`, moving data under UC management.

**Why the other options are wrong:**
- **A:** No such table property converts table type.
- **B:** Renaming doesn't change the table type.
- **D:** VACUUM only removes old files.

Review: [object-model-and-securables.md](../../../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md) · [Section 7 guide](../../domain-7-governance-and-security/README.md)

---

## Question 12 — Section 3

**Correct Answer: C**

**Why C is correct:** A left join keeps every row from the left table and fills right-side columns with nulls when there's no match.

**Why the other options are wrong:**
- **A:** Inner join drops orders without a matching customer.
- **B:** Cross join returns every combination of rows.
- **D:** Left anti returns only orders without a match.

Review: [dataframe-api-and-spark-sql.md](../../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../../domain-3-data-transformation-and-modeling/README.md)

---

## Question 13 — Section 2

**Correct Answer: A**

**Why A is correct:** `force = true` disables COPY INTO's file-skipping idempotency so all matching files are loaded again.

**Why the other options are wrong:**
- **B:** mergeSchema controls schema evolution, not reloading.
- **C:** Deleting the log corrupts the table.
- **D:** Repeated runs still skip previously loaded files.

Review: [copy-into-and-file-ingestion.md](../../../../01-databricks-fundamentals/ingestion/copy-into-and-file-ingestion.md) · [Section 2 guide](../../domain-2-data-ingestion-and-loading/README.md)

---

## Question 14 — Section 5

**Correct Answer: B**

**Why B is correct:** A bundle is defined by a single root `databricks.yml`; other YAML files can be included from it.

**Why the other options are wrong:**
- **A:** Python packaging files are optional.
- **C:** Targets are defined inside the YAML configuration, not separate JSON files.
- **D:** Requirements files are optional.

Review: [declarative-automation-bundles.md](../../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 5 guide](../../domain-5-implementing-ci-cd/README.md)

---

## Question 15 — Section 3

**Correct Answer: B**

**Why B is correct:** A left anti join returns left rows that have no match on the key — ideal for finding new records.

**Why the other options are wrong:**
- **A:** `subtract` compares entire rows, not just the key, and requires matching schemas.
- **C:** Left semi returns rows that DO have a match.
- **D:** A left join returns all incoming rows with target columns attached.

Review: [dataframe-api-and-spark-sql.md](../../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../../domain-3-data-transformation-and-modeling/README.md)

---

## Question 16 — Section 4

**Correct Answer: C**

**Why C is correct:** For each iterates a nested task over a list (literal or task value) with concurrency control and per-iteration parameters via `{{input}}`.

**Why the other options are wrong:**
- **A:** Nested tasks can be notebooks, Python, SQL, etc.
- **B:** It orchestrates tasks, not DataFrame rows.
- **D:** All iterations live in one job.

Review: [lakeflow-jobs.md](../../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 17 — Section 7

**Correct Answer: C**

**Why C is correct:** In Unity Catalog, `MODIFY` allows adding, updating, and deleting data in tables; traversal privileges are also needed.

**Why the other options are wrong:**
- **A:** CREATE CATALOG creates catalogs, not writes to tables.
- **B:** EXECUTE applies to functions.
- **D:** WRITE VOLUME applies to files in volumes.

Review: [privileges-and-access-control.md](../../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 7 guide](../../domain-7-governance-and-security/README.md)

---

## Question 18 — Section 6

**Correct Answer: C**

**Why C is correct:** Spill metrics show data that didn't fit in memory being written to disk during shuffles/aggregations.

**Why the other options are wrong:**
- **A:** Large input is normal for big scans and doesn't imply spill.
- **B:** Executor count describes cluster size.
- **D:** Job count isn't related to spill.

Review: [performance-tuning-and-spark-ui.md](../../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 6 guide](../../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 19 — Section 2

**Correct Answer: D**

**Why D is correct:** Managed database connectors capture changes from the database log; for PostgreSQL that means logical replication (wal_level=logical) with a publication and replication slot.

**Why the other options are wrong:**
- **A:** Timestamp watermarks miss deletes and aren't the connector's CDC mechanism.
- **B:** Read replicas are unrelated to logical CDC capture.
- **C:** Dumps are full snapshots, not CDC.

Review: [lakeflow-connect.md](../../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../../domain-2-data-ingestion-and-loading/README.md)

---

## Question 20 — Section 3

**Correct Answer: A**

**Why A is correct:** `COUNT(*)` counts all rows; `COUNT(col)` counts only non-null values.

**Why the other options are wrong:**
- **B:** `COUNT(phone)` skips the 3 nulls.
- **C:** `COUNT(*)` doesn't skip nulls.
- **D:** This reverses the two semantics.

Review: [05-sql-for-data-engineering.md](../../../../00-foundations/05-sql-for-data-engineering.md) · [Section 3 guide](../../domain-3-data-transformation-and-modeling/README.md)

---

## Question 21 — Section 1

**Correct Answer: B**

**Why B is correct:** A Unity Catalog metastore is the regional top-level container; attaching multiple workspaces to it gives them one shared set of catalogs, permissions, lineage, and audit.

**Why the other options are wrong:**
- **A:** Multiple metastores in one region fragment governance and require manual syncing.
- **C:** The Hive metastore is per-workspace and lacks UC's centralized governance.
- **D:** Replicating data per workspace defeats the single-copy lakehouse model.

Review: [object-model-and-securables.md](../../../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md) · [Section 1 guide](../../domain-1-databricks-intelligence-platform/README.md)

---

## Question 22 — Section 2

**Correct Answer: C**

**Why C is correct:** Standard connectors are sources you use in your own pipeline code — like Kafka or cloud files — when you need control over parsing and transformation; SaaS and database CDC sources have managed connectors.

**Why the other options are wrong:**
- **A:** SQL Server CDC is handled by the managed database connector.
- **B:** ServiceNow is a SaaS source with a managed connector.
- **D:** Workday is a SaaS source with a managed connector.

Review: [lakeflow-connect.md](../../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../../domain-2-data-ingestion-and-loading/README.md)

---

## Question 23 — Section 4

**Correct Answer: B**

**Why B is correct:** Jobs support notifications for start, success, failure, and duration warnings to email, Slack, webhooks, and more.

**Why the other options are wrong:**
- **A:** Catalog Explorer manages data objects, not job alerts.
- **C:** Init scripts configure nodes, not notifications.
- **D:** Printing doesn't notify anyone.

Review: [lakeflow-jobs.md](../../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 24 — Section 5

**Correct Answer: D**

**Why D is correct:** Targets carry per-environment configuration and resource overrides while sharing the same resource definitions.

**Why the other options are wrong:**
- **A:** Branch names don't configure deployments.
- **B:** Copying YAML duplicates configuration.
- **C:** Widgets parameterize notebooks, not deployment identity or schedules.

Review: [declarative-automation-bundles.md](../../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 5 guide](../../domain-5-implementing-ci-cd/README.md)

---

## Question 25 — Section 7

**Correct Answer: B**

**Why B is correct:** REVOKE removes a granted privilege. The SQL DENY statement applies to legacy Hive metastore table ACLs, while UC is default-deny with access removed by REVOKE.

**Why the other options are wrong:**
- **A:** Not valid SQL.
- **C:** Not valid SQL.
- **D:** The DENY statement is for the legacy hive_metastore; UC removes grants with REVOKE (UC has separate ABAC DENY policies).

Review: [privileges-and-access-control.md](../../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 7 guide](../../domain-7-governance-and-security/README.md)

---

## Question 26 — Section 3

**Correct Answer: D**

**Why D is correct:** Too many shuffle partitions on small data creates tiny tasks dominated by overhead; fewer partitions improve efficiency.

**Why the other options are wrong:**
- **A:** More partitions make the overhead worse.
- **B:** Memory isn't the bottleneck for 50 MB.
- **C:** There's no join to broadcast here.

Review: [performance-tuning-and-spark-ui.md](../../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 3 guide](../../domain-3-data-transformation-and-modeling/README.md)

---

## Question 27 — Section 2

**Correct Answer: B**

**Why B is correct:** The upload UI quickly creates a managed table (or uploads to a volume) from a small local file — ideal for one-off reference data.

**Why the other options are wrong:**
- **A:** JDBC reads from databases, not local files.
- **C:** Managed connectors are for enterprise SaaS/database sources.
- **D:** Auto Loader is for ongoing ingestion from cloud storage.

Review: [workspace-notebooks-and-volumes.md](../../../../01-databricks-fundamentals/platform/workspace-notebooks-and-volumes.md) · [Section 2 guide](../../domain-2-data-ingestion-and-loading/README.md)

---

## Question 28 — Section 6

**Correct Answer: A**

**Why A is correct:** Predictive optimization uses table usage signals to decide when to run maintenance for UC managed tables, removing the need for manual schedules.

**Why the other options are wrong:**
- **B:** It targets managed tables.
- **C:** It maintains tables; it doesn't rewrite queries.
- **D:** No manual schedules are needed.

Review: [table-layout-and-optimization.md](../../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 6 guide](../../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 29 — Section 4

**Correct Answer: A**

**Why A is correct:** File arrival triggers monitor storage locations governed by Unity Catalog — volumes or external locations — not legacy DBFS paths.

**Why the other options are wrong:**
- **B:** File arrival is its own trigger type, separate from continuous.
- **C:** Task type is unrelated to trigger support.
- **D:** Mounts are a legacy pattern and don't enable file arrival triggers.

Review: [lakeflow-jobs.md](../../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 30 — Section 7

**Correct Answer: A**

**Why A is correct:** The function evaluates the current querying principal's membership in an account-level group, enabling per-user dynamic filtering and masking.

**Why the other options are wrong:**
- **B:** It checks the caller, not the owner.
- **C:** It returns a boolean, not a count.
- **D:** It checks group membership, not workspace names.

Review: [row-filters-column-masks-and-abac.md](../../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [Section 7 guide](../../domain-7-governance-and-security/README.md)

---

## Question 31 — Section 3

**Correct Answer: D**

**Why D is correct:** Standard views run their query at read time, so they're always current; for light logic on small data the per-query cost is trivial.

**Why the other options are wrong:**
- **A:** Streaming tables need streaming sources and are persisted; unnecessary here.
- **B:** A weekly rebuild is stale most of the week.
- **C:** A daily refresh means data can be up to a day stale.

Review: [medallion-and-dimensional-modeling.md](../../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [Section 3 guide](../../domain-3-data-transformation-and-modeling/README.md)

---

## Question 32 — Section 5

**Correct Answer: B**

**Why B is correct:** Service principals with OAuth M2M provide a non-human, revocable identity suited to automation.

**Why the other options are wrong:**
- **A:** Credentials must never be stored in repositories.
- **C:** Personal tokens tie production to one person and break when they leave.
- **D:** Deployments require authentication.

Review: [cli-sdk-rest-api.md](../../../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md) · [Section 5 guide](../../domain-5-implementing-ci-cd/README.md)

---

## Question 33 — Section 2

**Correct Answer: D**

**Why D is correct:** Databricks SQL's colon path syntax extracts fields directly from JSON strings (and VARIANT) without a schema.

**Why the other options are wrong:**
- **A:** Bracket access applies to MAP/STRUCT types, not raw strings.
- **B:** Dot notation works for STRUCT columns, not JSON strings.
- **C:** `explode` works on arrays/maps, not JSON strings.

Review: [semi-structured-variant-and-ai-functions.md](../../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) · [Section 2 guide](../../domain-2-data-ingestion-and-loading/README.md)

---

## Question 34 — Section 3

**Correct Answer: C**

**Why C is correct:** Streaming tables must read from a streaming source; `STREAM(bronze)` (or `STREAM read_files`) makes the read incremental.

**Why the other options are wrong:**
- **A:** Clustering is unrelated to stream semantics.
- **B:** INSERT OVERWRITE isn't how pipeline datasets are declared.
- **D:** A temporary view isn't persisted and doesn't address the requirement for a silver table.

Review: [lakeflow-declarative-pipelines.md](../../../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [Section 3 guide](../../domain-3-data-transformation-and-modeling/README.md)

---

## Question 35 — Section 4

**Correct Answer: C**

**Why C is correct:** Task values share small values between tasks; dynamic value references pass them into downstream task configuration, including For each inputs.

**Why the other options are wrong:**
- **A:** Hard-coding prevents data-driven iteration.
- **B:** Tasks run in separate processes; globals don't persist across tasks.
- **D:** Stdout isn't a supported mechanism for passing values.

Review: [lakeflow-jobs.md](../../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 36 — Section 7

**Correct Answer: A**

**Why A is correct:** Dynamic views protect data only when accessed through the view; principals with base-table access bypass the logic. Row filters/column masks on the table avoid this gap.

**Why the other options are wrong:**
- **B:** Views work on all UC-enabled compute.
- **C:** Views can include CASE logic.
- **D:** Group names aren't the issue described.

Review: [row-filters-column-masks-and-abac.md](../../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [Section 7 guide](../../domain-7-governance-and-security/README.md)

---

## Question 37 — Section 1

**Correct Answer: A**

**Why A is correct:** GPUs, init scripts, and full language support including Scala require classic compute; dedicated access mode supports these workloads, and auto-termination limits idle cost.

**Why the other options are wrong:**
- **B:** SQL warehouses only run SQL.
- **C:** Pipelines are for declarative ETL, not interactive GPU notebooks.
- **D:** Serverless notebooks don't support init scripts or GPU instance selection in this way and focus on Python/SQL.

Review: [compute-options.md](../../../../01-databricks-fundamentals/platform/compute-options.md) · [Section 1 guide](../../domain-1-databricks-intelligence-platform/README.md)

---

## Question 38 — Section 2

**Correct Answer: C**

**Why C is correct:** Auto Loader tracks discovered files in its checkpoint, so each run processes only files it hasn't seen — then stops.

**Why the other options are wrong:**
- **A:** Already-ingested files aren't reprocessed.
- **B:** availableNow can be run repeatedly on a schedule.
- **D:** Tracking is by file discovery in the checkpoint, not by modification-time filters.

Review: [auto-loader.md](../../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Section 2 guide](../../domain-2-data-ingestion-and-loading/README.md)

---

## Question 39 — Section 3

**Correct Answer: D**

**Why D is correct:** `FAIL UPDATE` stops the update when any record violates the expectation, so the write for that flow doesn't commit.

**Why the other options are wrong:**
- **A:** Quarantine must be implemented manually with separate tables.
- **B:** Keeping and counting is the default warn behaviour.
- **C:** Dropping is `DROP ROW`.

Review: [data-quality-expectations.md](../../../../01-databricks-fundamentals/pipelines/data-quality-expectations.md) · [Section 3 guide](../../domain-3-data-transformation-and-modeling/README.md)

---

## Question 40 — Section 6

**Correct Answer: B**

**Why B is correct:** Library conflicts are resolved by choosing mutually compatible versions and restarting the Python process so the correct versions load.

**Why the other options are wrong:**
- **A:** Runtime libraries can't be removed and doing so would break other functionality.
- **C:** Cluster size doesn't fix dependency resolution.
- **D:** Changing languages doesn't solve the Python dependency conflict.

Review: [testing-and-dependencies.md](../../../../01-databricks-fundamentals/devops/testing-and-dependencies.md) · [Section 6 guide](../../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 41 — Section 5

**Correct Answer: A**

**Why A is correct:** `bundle run` triggers a job or pipeline defined in the bundle for the specified target.

**Why the other options are wrong:**
- **B:** `jobs create` creates a new job from JSON, not run a bundle resource.
- **C:** Validate only checks configuration.
- **D:** Deploy creates/updates resources but doesn't run them.

Review: [declarative-automation-bundles.md](../../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 5 guide](../../domain-5-implementing-ci-cd/README.md)

---

## Question 42 — Section 4

**Correct Answer: D**

**Why D is correct:** Data-driven triggers align runs with actual data availability, avoiding premature and empty runs.

**Why the other options are wrong:**
- **A:** Cost depends on the workload; not always cheaper.
- **B:** Trigger type doesn't change task limits.
- **C:** Scheduled jobs can run on serverless.

Review: [lakeflow-jobs.md](../../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 43 — Section 7

**Correct Answer: A**

**Why A is correct:** ABAC applies policies centrally based on governed tags across many objects and automatically to new matching objects.

**Why the other options are wrong:**
- **B:** Renaming a column isn't an access-control problem.
- **C:** Temporary session objects aren't governed by policies.
- **D:** A single column is simpler with a direct mask.

Review: [row-filters-column-masks-and-abac.md](../../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [Section 7 guide](../../domain-7-governance-and-security/README.md)

---

## Question 44 — Section 2

**Correct Answer: C**

**Why C is correct:** High-volume continuous files → Auto Loader; Salesforce → managed connector; a source only supported by an existing partner tool → partner connector, avoiding custom code.

**Why the other options are wrong:**
- **A:** Federation doesn't ingest files, and uploads are manual.
- **B:** COPY INTO scales poorly to continuous high-volume files, and custom REST code for Salesforce adds maintenance.
- **D:** Managed connectors aren't used for raw file drops, and Auto Loader doesn't read Salesforce.

Review: [lakeflow-connect.md](../../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../../domain-2-data-ingestion-and-loading/README.md)

---

## Question 45 — Section 3

**Correct Answer: C**

**Why C is correct:** A left anti join returns fact rows without a matching dimension key — any non-zero count indicates referential integrity violations.

**Why the other options are wrong:**
- **A:** This counts products, not orphaned facts.
- **B:** Non-null keys can still be missing from the dimension.
- **D:** The inner join counts valid rows, not violations.

Review: [data-quality-expectations.md](../../../../01-databricks-fundamentals/pipelines/data-quality-expectations.md) · [Section 3 guide](../../domain-3-data-transformation-and-modeling/README.md)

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
| **DataFrame** | A table-like object in code (rows and named columns) that Spark processes in parallel. | The main way to transform data in Python/Scala; same engine as SQL. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Auto Loader** | Databricks' incremental file ingester (`cloudFiles` source): finds and loads only new files from cloud storage. | Ingesting landing-zone files reliably at any scale, with schema inference and evolution. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **Checkpoint** | A folder where a stream records which data it has processed and its state. | Lets a stream restart exactly where it stopped, without duplicates or gaps. |
| **Securable** | Any object you can grant permissions on (catalog, schema, table, volume, function…). | The things access control applies to. |
<!-- terms:end -->
