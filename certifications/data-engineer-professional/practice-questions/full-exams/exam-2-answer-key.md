# Professional Full Mock Exam 2 — Answer Key & Explanations

Companion to [exam-2-questions.md](exam-2-questions.md). For each question: the correct letter, why it's right, why each distractor is wrong, and where to review.

## Score tracker by section

| Section | Questions | Your correct |
|---|---|---|
| 1. Developing Code for Data Processing using Python and SQL (23%) | 14 | ___ |
| 2. Data Ingestion & Acquisition (12%) | 7 | ___ |
| 3. Data Manipulation (12%) | 7 | ___ |
| 4. Monitoring and Alerting (10%) | 6 | ___ |
| 5. Cost & Performance Optimization (15%) | 9 | ___ |
| 6. Ensuring Data Security and Compliance (8%) | 5 | ___ |
| 7. Data Governance (5%) | 3 | ___ |
| 8. Debugging and Deploying (10%) | 6 | ___ |
| 9. Data Modeling (5%) | 3 | ___ |
| **Total** | **60** | ___ / 60 |

Passing guidance: Databricks doesn't publish a cut score for the current versions; treat **≥ 80%** here as ready, **70–79%** as borderline (review every miss), **< 70%** as not yet.

---

## Question 1 — Section 1

**Correct Answer: D**

**Why D is correct:** Targets plus variables/overrides express environment-specific configuration with one codebase.

**Why the other options are wrong:**
- **A:** Hard-coding environment logic in code is brittle.
- **B:** Branch-per-environment drifts.
- **C:** Manual edits are overwritten and untracked.

Review: [declarative-automation-bundles.md](../../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 2 — Section 5

**Correct Answer: C**

**Why C is correct:** Automatic clustering relies on managed tables and predictive optimization telemetry.

**Why the other options are wrong:**
- **A:** Partitioning isn't compatible with liquid clustering.
- **B:** ZORDER/external tables aren't eligible.
- **D:** Legacy HMS tables aren't eligible.

Review: [table-layout-and-optimization.md](../../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../../domain-5-cost-and-performance-optimization/README.md)

---

## Question 3 — Section 2

**Correct Answer: A**

**Why A is correct:** Pub/Sub has a Structured Streaming connector.

**Why the other options are wrong:**
- **B:** Auto Loader reads files in storage.
- **C:** COPY INTO reads files.
- **D:** Federation targets databases/catalogs.

Review: [lakeflow-connect.md](../../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 4 — Section 3

**Correct Answer: C**

**Why C is correct:** RANGE with an interval uses actual date distance, so missing days don't shift the window.

**Why the other options are wrong:**
- **A:** Aggregates the whole history per store.
- **B:** No partition and an unbounded frame.
- **D:** ROWS counts rows, so gaps make the window span more than 7 days.

Review: [dataframe-api-and-spark-sql.md](../../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../../domain-3-data-manipulation/README.md)

---

## Question 5 — Section 4

**Correct Answer: D**

**Why D is correct:** Billing usage records attribute usage to warehouses via metadata.

**Why the other options are wrong:**
- **A:** Jobs table describes jobs.
- **B:** Lineage isn't cost.
- **C:** Revisions track code.

Review: [system-tables.md](../../../../01-databricks-fundamentals/observability/system-tables.md) · [Section 4 guide](../../domain-4-monitoring-and-alerting/README.md)

---

## Question 6 — Section 8

**Correct Answer: D**

**Why D is correct:** Query profiles show per-operator time on serverless and SQL warehouses.

**Why the other options are wrong:**
- **A:** Git doesn't show performance.
- **B:** Serverless has no init scripts.
- **C:** Prices aren't diagnostics.

Review: [performance-tuning-and-spark-ui.md](../../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 8 guide](../../domain-8-debugging-and-deploying/README.md)

---

## Question 7 — Section 6

**Correct Answer: D**

**Why D is correct:** Least privilege: view rights on the dashboard and read-only data access.

**Why the other options are wrong:**
- **A:** Far too broad.
- **B:** Allows writing data.
- **C:** Allows editing.

Review: [privileges-and-access-control.md](../../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 6 guide](../../domain-6-data-security-and-compliance/README.md)

---

## Question 8 — Section 1

**Correct Answer: D**

**Why D is correct:** Pipelines must declare dependencies (e.g., the wheel) in their environment configuration.

**Why the other options are wrong:**
- **A:** Table type doesn't affect imports.
- **B:** Mode doesn't install packages.
- **C:** Photon doesn't install packages.

Review: [testing-and-dependencies.md](../../../../01-databricks-fundamentals/devops/testing-and-dependencies.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 9 — Section 5

**Correct Answer: A**

**Why A is correct:** OPTIMIZE FULL re-clusters all records according to current keys.

**Why the other options are wrong:**
- **B:** PURGE removes soft-deleted rows.
- **C:** ZORDER isn't used with liquid clustering.
- **D:** VACUUM deletes old files.

Review: [table-layout-and-optimization.md](../../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../../domain-5-cost-and-performance-optimization/README.md)

---

## Question 10 — Section 7

**Correct Answer: B**

**Why B is correct:** information_schema tag views expose tags across objects.

**Why the other options are wrong:**
- **A:** Lists tables, not tags.
- **C:** Audit history isn't tag metadata.
- **D:** Billing tags are workload tags, not column tags.

Review: [lineage-tags-and-discovery.md](../../../../01-databricks-fundamentals/unity-catalog/lineage-tags-and-discovery.md) · [Section 7 guide](../../domain-7-data-governance/README.md)

---

## Question 11 — Section 9

**Correct Answer: B**

**Why B is correct:** Align partitions with coarse time grain, cluster by access columns, compact regularly.

**Why the other options are wrong:**
- **A:** Small files and poor skipping.
- **C:** Over-partitioned.
- **D:** Random partitions defeat pruning.

Review: [medallion-and-dimensional-modeling.md](../../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [Section 9 guide](../../domain-9-data-modeling/README.md)

---

## Question 12 — Section 1

**Correct Answer: C**

**Why C is correct:** Built-ins avoid Python serialization overhead and benefit from the optimizer and Photon.

**Why the other options are wrong:**
- **A:** Caching doesn't address UDF cost.
- **B:** More executors don't remove per-row overhead.
- **D:** There's no model to load; pandas UDFs still cross into Python.

Review: [udfs-and-functions.md](../../../../01-databricks-fundamentals/spark/udfs-and-functions.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 13 — Section 2

**Correct Answer: C**

**Why C is correct:** The after-image holds new values; the LSN preserves source order; op identifies deletes.

**Why the other options are wrong:**
- **A:** before holds prior values; offsets may not reflect source order across partitions.
- **B:** Processing time isn't source order.
- **D:** Appending loses CDC semantics.

Review: [auto-cdc-and-scd.md](../../../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) · [Section 2 guide](../../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 14 — Section 3

**Correct Answer: B**

**Why B is correct:** Duplicate keys on one side multiply matching rows.

**Why the other options are wrong:**
- **A:** Left join doesn't duplicate unless keys repeat.
- **C:** Join strategy doesn't change results.
- **D:** AQE doesn't change semantics.

Review: [dataframe-api-and-spark-sql.md](../../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../../domain-3-data-manipulation/README.md)

---

## Question 15 — Section 1

**Correct Answer: A**

**Why A is correct:** Full refresh clears and rebuilds streaming tables from available source data; disallowing reset protects tables whose sources expire.

**Why the other options are wrong:**
- **B:** It doesn't change dataset type.
- **C:** It doesn't delete source files.
- **D:** Full refresh can apply to any table selected.

Review: [lakeflow-declarative-pipelines.md](../../../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 16 — Section 4

**Correct Answer: D**

**Why D is correct:** Audit logs capture administrative actions like job deletion.

**Why the other options are wrong:**
- **A:** Run timelines record runs, not config deletions.
- **B:** Billing doesn't record actions.
- **C:** Spark UI shows execution.

Review: [system-tables.md](../../../../01-databricks-fundamentals/observability/system-tables.md) · [Section 4 guide](../../domain-4-monitoring-and-alerting/README.md)

---

## Question 17 — Section 8

**Correct Answer: A**

**Why A is correct:** Repairs execute tasks again with current configuration/source unless pinned to a specific commit.

**Why the other options are wrong:**
- **B:** Not when the source is a branch.
- **C:** Repairs are within the run.
- **D:** All task types are repairable.

Review: [lakeflow-jobs.md](../../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 8 guide](../../domain-8-debugging-and-deploying/README.md)

---

## Question 18 — Section 5

**Correct Answer: D**

**Why D is correct:** Deletion vectors optimize updates/deletes; append-only workloads don't use them.

**Why the other options are wrong:**
- **A:** Benefits.
- **B:** Benefits.
- **C:** Benefits.

Review: [table-layout-and-optimization.md](../../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../../domain-5-cost-and-performance-optimization/README.md)

---

## Question 19 — Section 6

**Correct Answer: C**

**Why C is correct:** Small input spaces make unsalted hashes brute-forceable.

**Why the other options are wrong:**
- **A:** Hashing doesn't change row counts.
- **B:** SHA-256 is one-way but brute-forceable for small domains.
- **D:** Hashes are deterministic and joinable.

Review: [data-privacy-pii-and-compliance.md](../../../../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md) · [Section 6 guide](../../domain-6-data-security-and-compliance/README.md)

---

## Question 20 — Section 1

**Correct Answer: D**

**Why D is correct:** Development mode reuses compute and disables automatic retries for quick, visible iteration.

**Why the other options are wrong:**
- **A:** Continuous mode is about latency, not dev iteration.
- **B:** Production mode retries on failure.
- **C:** Full refresh reprocesses everything unnecessarily.

Review: [lakeflow-declarative-pipelines.md](../../../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 21 — Section 2

**Correct Answer: D**

**Why D is correct:** The gateway extracts continuously; the pipeline's schedule determines freshness of targets.

**Why the other options are wrong:**
- **A:** Schedule frequency affects lakehouse compute, not source extraction rate.
- **B:** The gateway runs continuously.
- **C:** Managed ingestion pipelines are scheduled.

Review: [lakeflow-connect.md](../../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 22 — Section 3

**Correct Answer: D**

**Why D is correct:** schema_of_variant describes the structure of a VARIANT value (and schema_of_variant_agg aggregates across rows).

**Why the other options are wrong:**
- **A:** typeof returns the top-level type only.
- **B:** schema_of_json works on JSON strings.
- **C:** Not a function.

Review: [semi-structured-variant-and-ai-functions.md](../../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) · [Section 3 guide](../../domain-3-data-manipulation/README.md)

---

## Question 23 — Section 5

**Correct Answer: C**

**Why C is correct:** system.storage.predictive_optimization_operations_history records operations.

**Why the other options are wrong:**
- **A:** Not applicable.
- **B:** It's a system table.
- **D:** History is available.

Review: [table-layout-and-optimization.md](../../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../../domain-5-cost-and-performance-optimization/README.md)

---

## Question 24 — Section 1

**Correct Answer: A**

**Why A is correct:** If/else handles branching; ALL_DONE ensures notification after whichever branch ran (or failed).

**Why the other options are wrong:**
- **B:** For each would run both.
- **C:** A single notebook loses orchestration features.
- **D:** Separate jobs complicate coordination.

Review: [lakeflow-jobs.md](../../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 25 — Section 4

**Correct Answer: D**

**Why D is correct:** flow_progress events include metrics such as output rows, backlog, and expectations.

**Why the other options are wrong:**
- **A:** user_action records user operations.
- **B:** cluster_resources describe compute scaling.
- **C:** create_update marks updates starting.

Review: [monitoring-alerts-and-event-logs.md](../../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Section 4 guide](../../domain-4-monitoring-and-alerting/README.md)

---

## Question 26 — Section 8

**Correct Answer: C**

**Why C is correct:** summary lists deployed resources and links.

**Why the other options are wrong:**
- **A:** fs ls lists files.
- **B:** destroy removes resources.
- **D:** reset overwrites job settings.

Review: [declarative-automation-bundles.md](../../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 8 guide](../../domain-8-debugging-and-deploying/README.md)

---

## Question 27 — Section 1

**Correct Answer: B**

**Why B is correct:** Repair re-runs failed iterations and downstream tasks, saving compute.

**Why the other options are wrong:**
- **A:** Removes the logic.
- **C:** Concurrency doesn't fix the failed iteration.
- **D:** Wasteful.

Review: [lakeflow-jobs.md](../../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 28 — Section 2

**Correct Answer: D**

**Why D is correct:** D2D shares mount as catalogs in the recipient's metastore, governed by the recipient's UC grants.

**Why the other options are wrong:**
- **A:** Recipients are metastores, not individual analysts.
- **B:** Token files are for D2O.
- **C:** Copying defeats live sharing.

Review: [sharing-federation-and-clean-rooms.md](../../../../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md) · [Section 2 guide](../../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 29 — Section 3

**Correct Answer: D**

**Why D is correct:** Parsing once into VARIANT or typed columns avoids repeated text parsing.

**Why the other options are wrong:**
- **A:** More text parsing adds cost.
- **B:** CSV is unsuitable for nested JSON.
- **C:** Driver memory isn't the bottleneck.

Review: [semi-structured-variant-and-ai-functions.md](../../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) · [Section 3 guide](../../domain-3-data-manipulation/README.md)

---

## Question 30 — Section 5

**Correct Answer: B**

**Why B is correct:** Multiple changes per key in a batch must be reduced to the latest to avoid MERGE errors and wrong state.

**Why the other options are wrong:**
- **A:** Multiple matches per key cause MERGE errors.
- **C:** Alphabetical order isn't commit order.
- **D:** Ignoring updates/deletes loses changes.

Review: [change-data-feed-and-uniform.md](../../../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md) · [Section 5 guide](../../domain-5-cost-and-performance-optimization/README.md)

---

## Question 31 — Section 6

**Correct Answer: C**

**Why C is correct:** Suppression removes data.

**Why the other options are wrong:**
- **A:** That's display masking.
- **B:** That's pseudonymization.
- **D:** That's generalization.

Review: [data-privacy-pii-and-compliance.md](../../../../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md) · [Section 6 guide](../../domain-6-data-security-and-compliance/README.md)

---

## Question 32 — Section 7

**Correct Answer: C**

**Why C is correct:** Group ownership or MANAGE enables collective administration without individual dependency.

**Why the other options are wrong:**
- **A:** Never share passwords.
- **B:** Over-privileged.
- **D:** Individual ownership is fragile.

Review: [privileges-and-access-control.md](../../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 7 guide](../../domain-7-data-governance/README.md)

---

## Question 33 — Section 9

**Correct Answer: D**

**Why D is correct:** Metric views centralize semantic definitions.

**Why the other options are wrong:**
- **A:** Queries still use compute.
- **B:** They compute at query time rather than storing every grain.
- **C:** They sit on top of facts.

Review: [medallion-and-dimensional-modeling.md](../../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [Section 9 guide](../../domain-9-data-modeling/README.md)

---

## Question 34 — Section 1

**Correct Answer: C**

**Why C is correct:** Performance-optimized serverless prioritizes fast startup and execution.

**Why the other options are wrong:**
- **A:** Memory isn't the stated constraint.
- **B:** Retries are unrelated to startup.
- **D:** Standard mode optimizes cost and may start slower.

Review: [compute-options.md](../../../../01-databricks-fundamentals/platform/compute-options.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 35 — Section 4

**Correct Answer: C**

**Why C is correct:** Cancel stops an active run.

**Why the other options are wrong:**
- **A:** Reset overwrites job settings.
- **B:** Pipeline updates start pipeline runs.
- **D:** Repair re-runs tasks.

Review: [cli-sdk-rest-api.md](../../../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md) · [Section 4 guide](../../domain-4-monitoring-and-alerting/README.md)

---

## Question 36 — Section 8

**Correct Answer: C**

**Why C is correct:** Production mode validations prevent dev-only behaviors like compute overrides.

**Why the other options are wrong:**
- **A:** Variables don't enforce this.
- **B:** Unrelated.
- **D:** Development mode allows them.

Review: [declarative-automation-bundles.md](../../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 8 guide](../../domain-8-debugging-and-deploying/README.md)

---

## Question 37 — Section 1

**Correct Answer: B**

**Why B is correct:** A struct sequence provides a total ordering with tie-breakers.

**Why the other options are wrong:**
- **A:** SEQUENCE BY is required.
- **C:** Ingestion time doesn't reflect source order.
- **D:** Ties cause nondeterministic results.

Review: [auto-cdc-and-scd.md](../../../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 38 — Section 5

**Correct Answer: D**

**Why D is correct:** Clustering happens on write/OPTIMIZE; unclustered data limits skipping until clustered.

**Why the other options are wrong:**
- **A:** Photon doesn't affect pruning.
- **B:** Comments are metadata.
- **C:** Warehouse type doesn't affect file pruning.

Review: [performance-tuning-and-spark-ui.md](../../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 5 guide](../../domain-5-cost-and-performance-optimization/README.md)

---

## Question 39 — Section 2

**Correct Answer: C**

**Why C is correct:** D2D supports additional asset types beyond tables.

**Why the other options are wrong:**
- **A:** Partition filters apply to tables in both.
- **B:** History can be shared for tables.
- **D:** Tables are shareable via both.

Review: [sharing-federation-and-clean-rooms.md](../../../../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md) · [Section 2 guide](../../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 40 — Section 3

**Correct Answer: A**

**Why A is correct:** ai_translate is the task-specific AI function for translation.

**Why the other options are wrong:**
- **B:** ai_classify assigns labels.
- **C:** translate replaces characters, not languages.
- **D:** ai_mask redacts entities.

Review: [semi-structured-variant-and-ai-functions.md](../../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) · [Section 3 guide](../../domain-3-data-manipulation/README.md)

---

## Question 41 — Section 1

**Correct Answer: B**

**Why B is correct:** CDC targets have updates/deletes; CDF or MVs handle them downstream.

**Why the other options are wrong:**
- **A:** Bypasses the applied logic.
- **C:** Plain streams expect append-only.
- **D:** The event log isn't a data source for rows.

Review: [auto-cdc-and-scd.md](../../../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 42 — Section 6

**Correct Answer: D**

**Why D is correct:** ABAC policies cover matching objects within scope dynamically.

**Why the other options are wrong:**
- **A:** That's the per-table approach.
- **B:** Queries still run, with masking.
- **C:** Policies don't drop columns.

Review: [row-filters-column-masks-and-abac.md](../../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [Section 6 guide](../../domain-6-data-security-and-compliance/README.md)

---

## Question 43 — Section 5

**Correct Answer: A**

**Why A is correct:** Cache-hit metrics show data served from local SSD rather than remote storage.

**Why the other options are wrong:**
- **B:** Pruning is about skipping.
- **C:** Join type isn't cache.
- **D:** Exchange is about shuffle.

Review: [performance-tuning-and-spark-ui.md](../../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 5 guide](../../domain-5-cost-and-performance-optimization/README.md)

---

## Question 44 — Section 1

**Correct Answer: A**

**Why A is correct:** Exactly-once relies on checkpointed offsets, deterministic replay, and an idempotent sink.

**Why the other options are wrong:**
- **B:** Non-idempotent JDBC writes can duplicate.
- **C:** Output mode doesn't provide exactly-once.
- **D:** Consumer commits alone don't ensure sink idempotency.

Review: [structured-streaming.md](../../../../01-databricks-fundamentals/streaming/structured-streaming.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 45 — Section 4

**Correct Answer: D**

**Why D is correct:** Duration warnings alert when runs exceed expected time.

**Why the other options are wrong:**
- **A:** Success notifications come at the end.
- **B:** Git events are unrelated.
- **C:** Start notifications don't detect slowness.

Review: [monitoring-alerts-and-event-logs.md](../../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Section 4 guide](../../domain-4-monitoring-and-alerting/README.md)

---

## Question 46 — Section 8

**Correct Answer: A**

**Why A is correct:** The Git folder (repos) API updates a workspace Git folder to a branch/commit.

**Why the other options are wrong:**
- **B:** Workspace pushes aren't how CI updates folders.
- **C:** Destroy removes resources.
- **D:** Cluster restarts don't update code.

Review: [git-folders.md](../../../../01-databricks-fundamentals/devops/git-folders.md) · [Section 8 guide](../../domain-8-debugging-and-deploying/README.md)

---

## Question 47 — Section 2

**Correct Answer: A**

**Why A is correct:** Connection-level credentials enable governed access without exposing secrets.

**Why the other options are wrong:**
- **B:** Credentials are needed.
- **C:** Widgets aren't secure.
- **D:** Users don't supply credentials.

Review: [sharing-federation-and-clean-rooms.md](../../../../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md) · [Section 2 guide](../../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 48 — Section 3

**Correct Answer: C**

**Why C is correct:** FAIL UPDATE stops on any violation; default warn monitors.

**Why the other options are wrong:**
- **A:** Warn-only doesn't fail.
- **B:** Dropping hides violations of the critical rule.
- **D:** Severity is reversed.

Review: [data-quality-expectations.md](../../../../01-databricks-fundamentals/pipelines/data-quality-expectations.md) · [Section 3 guide](../../domain-3-data-manipulation/README.md)

---

## Question 49 — Section 1

**Correct Answer: C**

**Why C is correct:** Stream-static joins read the current static version each batch, without updating prior outputs.

**Why the other options are wrong:**
- **A:** Delta static sides refresh per batch.
- **B:** They're supported.
- **D:** Watermarks are required for stream-stream joins.

Review: [structured-streaming.md](../../../../01-databricks-fundamentals/streaming/structured-streaming.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 50 — Section 5

**Correct Answer: A**

**Why A is correct:** Standard mode trades startup latency for lower cost — ideal for flexible batch windows.

**Why the other options are wrong:**
- **B:** Costs more for speed not needed.
- **C:** Memory isn't the requirement.
- **D:** Continuous adds always-on cost.

Review: [compute-options.md](../../../../01-databricks-fundamentals/platform/compute-options.md) · [Section 5 guide](../../domain-5-cost-and-performance-optimization/README.md)

---

## Question 51 — Section 7

**Correct Answer: B**

**Why B is correct:** UC captures lineage at runtime automatically.

**Why the other options are wrong:**
- **A:** Storage tab shows cached data.
- **C:** Summaries list deployed resources.
- **D:** Git tracks code.

Review: [lineage-tags-and-discovery.md](../../../../01-databricks-fundamentals/unity-catalog/lineage-tags-and-discovery.md) · [Section 7 guide](../../domain-7-data-governance/README.md)

---

## Question 52 — Section 9

**Correct Answer: B**

**Why B is correct:** SCD2 keeps history with validity ranges for point-in-time joins.

**Why the other options are wrong:**
- **A:** Type 1 overwrites history.
- **C:** Current-only lacks history.
- **D:** Latest-only lacks history.

Review: [medallion-and-dimensional-modeling.md](../../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [Section 9 guide](../../domain-9-data-modeling/README.md)

---

## Question 53 — Section 1

**Correct Answer: A**

**Why A is correct:** Append mode with watermarks emits finalized aggregates that won't change, suitable for Delta appends.

**Why the other options are wrong:**
- **B:** Complete mode rewrites the full result and ignores watermark-based finalization.
- **C:** Update mode needs MERGE via foreachBatch for Delta.
- **D:** Append + watermark works.

Review: [structured-streaming.md](../../../../01-databricks-fundamentals/streaming/structured-streaming.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 54 — Section 6

**Correct Answer: A**

**Why A is correct:** Deep clones are independent copies; shallow clones reference source files — erasure plans must cover copies.

**Why the other options are wrong:**
- **B:** Deep clones are independent.
- **C:** Copies must be considered.
- **D:** Deep clones hold their own data.

Review: [data-privacy-pii-and-compliance.md](../../../../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md) · [Section 6 guide](../../domain-6-data-security-and-compliance/README.md)

---

## Question 55 — Section 4

**Correct Answer: D**

**Why D is correct:** Query history and warehouse events reveal queueing and health.

**Why the other options are wrong:**
- **A:** Widgets are parameters.
- **B:** Not relevant.
- **C:** Pipeline logs cover pipelines.

Review: [monitoring-alerts-and-event-logs.md](../../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Section 4 guide](../../domain-4-monitoring-and-alerting/README.md)

---

## Question 56 — Section 8

**Correct Answer: D**

**Why D is correct:** Cluster configuration history plus run timelines allow correlation.

**Why the other options are wrong:**
- **A:** Views metadata is unrelated.
- **B:** Audit lacks configuration details.
- **C:** Prices aren't configuration.

Review: [system-tables.md](../../../../01-databricks-fundamentals/observability/system-tables.md) · [Section 8 guide](../../domain-8-debugging-and-deploying/README.md)

---

## Question 57 — Section 2

**Correct Answer: A**

**Why A is correct:** By default, a file path is processed once; allowOverwrites changes that behavior.

**Why the other options are wrong:**
- **B:** It doesn't fail by default.
- **C:** Auto Loader doesn't delete files (unless cleanSource configured).
- **D:** Not by default.

Review: [auto-loader.md](../../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Section 2 guide](../../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 58 — Section 3

**Correct Answer: C**

**Why C is correct:** Reducing to distinct pairs once and counting avoids repeated huge distinct operations while keeping exactness.

**Why the other options are wrong:**
- **A:** collect_set of billions blows memory.
- **B:** Approximate isn't acceptable for audit.
- **D:** Cross join is enormous.

Review: [dataframe-api-and-spark-sql.md](../../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../../domain-3-data-manipulation/README.md)

---

## Question 59 — Section 5

**Correct Answer: A**

**Why A is correct:** ZORDER co-locates data within partitions for multi-dimensional skipping.

**Why the other options are wrong:**
- **B:** Stats enable skipping.
- **C:** VACUUM doesn't affect layout.
- **D:** Creates excessive partitions.

Review: [table-layout-and-optimization.md](../../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../../domain-5-cost-and-performance-optimization/README.md)

---

## Question 60 — Section 1

**Correct Answer: B**

**Why B is correct:** Pure functions isolate logic from I/O and are easy to test.

**Why the other options are wrong:**
- **A:** Production testing is risky and slow.
- **C:** Embedded I/O makes tests require real tables.
- **D:** Globals hinder isolation.

Review: [testing-and-dependencies.md](../../../../01-databricks-fundamentals/devops/testing-and-dependencies.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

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
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **Managed table** | A table whose files Unity Catalog stores and manages; dropping it deletes the data. | Simplest option; gets predictive optimization and other automatic features. |
| **Predictive optimization** | Databricks automatically running OPTIMIZE, VACUUM and statistics collection on Unity Catalog managed tables. | No maintenance jobs to schedule; tables stay fast and cheap. |
| **Liquid clustering** | Delta's way of physically grouping rows with similar key values, adjustable at any time. | Lets queries skip files that can't match a filter — replaces partitioning and Z-ORDER for most tables. |
| **External table** | A table whose files live at a path you control; dropping it keeps the files. | When data must stay in a specific location or be shared with other tools. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Auto Loader** | Databricks' incremental file ingester (`cloudFiles` source): finds and loads only new files from cloud storage. | Ingesting landing-zone files reliably at any scale, with schema inference and evolution. |
| **COPY INTO** | A SQL command that loads files from a location into a table, skipping files already loaded. | Simple, idempotent batch file loads (thousands of files) without streaming. |
<!-- terms:end -->
