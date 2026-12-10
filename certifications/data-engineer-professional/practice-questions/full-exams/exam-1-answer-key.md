# Professional Full Mock Exam 1 — Answer Key & Explanations

Companion to [exam-1-questions.md](exam-1-questions.md). For each question: the correct letter, why it's right, why each distractor is wrong, and where to review.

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

**Why D is correct:** Separating packaged library code, resource definitions, pipeline sources, and tests supports reuse and CI/CD.

**Why the other options are wrong:**
- **A:** Copied code diverges.
- **B:** Duplication prevents consistent testing.
- **C:** YAML isn't for embedding code.

Review: [declarative-automation-bundles.md](../../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 2 — Section 5

**Correct Answer: B**

**Why B is correct:** Platform-managed storage lets Databricks automate maintenance decisions.

**Why the other options are wrong:**
- **A:** Managed tables store Delta files.
- **C:** External tables are queryable.
- **D:** Compaction still happens — automatically.

Review: [table-layout-and-optimization.md](../../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../../domain-5-cost-and-performance-optimization/README.md)

---

## Question 3 — Section 2

**Correct Answer: D**

**Why D is correct:** Kinesis is consumed by the streaming source; checkpoints store sequence positions for exactly-once with Delta.

**Why the other options are wrong:**
- **A:** Kinesis isn't a SaaS app connector.
- **B:** Federation is for databases.
- **C:** COPY INTO reads files.

Review: [lakeflow-connect.md](../../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 4 — Section 3

**Correct Answer: B**

**Why B is correct:** dense_rank partitioned per customer keeps tied timestamps and limits to the top three distinct timestamps.

**Why the other options are wrong:**
- **A:** LIMIT applies to the whole result.
- **C:** Window functions can't be used in WHERE.
- **D:** No partition gives the global top 3, and row_number breaks ties arbitrarily.

Review: [dataframe-api-and-spark-sql.md](../../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../../domain-3-data-manipulation/README.md)

---

## Question 5 — Section 4

**Correct Answer: D**

**Why D is correct:** Job run timelines record run results and timing for reliability analysis.

**Why the other options are wrong:**
- **A:** List prices are costs per SKU.
- **B:** information_schema lists tables.
- **C:** Node types list instance types.

Review: [system-tables.md](../../../../01-databricks-fundamentals/observability/system-tables.md) · [Section 4 guide](../../domain-4-monitoring-and-alerting/README.md)

---

## Question 6 — Section 8

**Correct Answer: D**

**Why D is correct:** Init script stdout/stderr are captured in init script logs.

**Why the other options are wrong:**
- **A:** Spark hasn't started yet.
- **B:** Not a pipeline.
- **C:** No SQL query ran.

Review: [performance-tuning-and-spark-ui.md](../../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 8 guide](../../domain-8-debugging-and-deploying/README.md)

---

## Question 7 — Section 6

**Correct Answer: B**

**Why B is correct:** Scope access narrowly to the storage path and the target schema.

**Why the other options are wrong:**
- **A:** Too broad.
- **C:** Massively over-privileged.
- **D:** Admin rights exceed needs.

Review: [privileges-and-access-control.md](../../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 6 guide](../../domain-6-data-security-and-compliance/README.md)

---

## Question 8 — Section 1

**Correct Answer: C**

**Why C is correct:** Environment drift from unpinned versions causes API breaks; pinning in a shared bundle definition fixes it.

**Why the other options are wrong:**
- **A:** Worker count doesn't affect imports.
- **B:** Catalog differences don't cause import errors.
- **D:** Photon doesn't affect Python imports.

Review: [testing-and-dependencies.md](../../../../01-databricks-fundamentals/devops/testing-and-dependencies.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 9 — Section 5

**Correct Answer: B**

**Why B is correct:** Deletion vectors avoid full-file rewrites for small deletes and reduce write conflicts.

**Why the other options are wrong:**
- **A:** Partitioning by a high-cardinality ID is harmful.
- **C:** Statistics don't affect delete rewrites.
- **D:** Bigger files increase rewrite cost.

Review: [table-layout-and-optimization.md](../../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../../domain-5-cost-and-performance-optimization/README.md)

---

## Question 10 — Section 7

**Correct Answer: B**

**Why B is correct:** Column comments document meaning and surface in discovery tools.

**Why the other options are wrong:**
- **A:** Schema comments describe the schema, not the column.
- **C:** DESCRIBE reads metadata.
- **D:** Tags are key/value labels, not descriptions in this form.

Review: [lineage-tags-and-discovery.md](../../../../01-databricks-fundamentals/unity-catalog/lineage-tags-and-discovery.md) · [Section 7 guide](../../domain-7-data-governance/README.md)

---

## Question 11 — Section 9

**Correct Answer: D**

**Why D is correct:** Partitions should align with coarse time grain, not high-cardinality IDs.

**Why the other options are wrong:**
- **A:** It causes small files.
- **B:** It increases file counts.
- **C:** Delta supports partitioning.

Review: [medallion-and-dimensional-modeling.md](../../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [Section 9 guide](../../domain-9-data-modeling/README.md)

---

## Question 12 — Section 1

**Correct Answer: B**

**Why B is correct:** SQL UDFs are inlined into query plans, optimized, governed in UC, and usable from SQL warehouses.

**Why the other options are wrong:**
- **A:** Pandas UDFs add Arrow transfer overhead for logic that SQL can express.
- **C:** Init scripts aren't available on serverless/warehouses and add complexity.
- **D:** Row-at-a-time Python is the slowest option.

Review: [udfs-and-functions.md](../../../../01-databricks-fundamentals/spark/udfs-and-functions.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 13 — Section 2

**Correct Answer: B**

**Why B is correct:** binaryFile returns path, modificationTime, length, and content for each file; Auto Loader makes it incremental.

**Why the other options are wrong:**
- **A:** Files aren't on a bus.
- **C:** Text reading isn't appropriate for binary.
- **D:** CSV parsing corrupts binary data.

Review: [auto-loader.md](../../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Section 2 guide](../../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 14 — Section 3

**Correct Answer: B**

**Why B is correct:** Without PARTITION BY, all rows move to a single partition; partitioning distributes the window computation.

**Why the other options are wrong:**
- **A:** Output mode applies to streaming.
- **C:** Shuffle partitions don't split an unpartitioned window.
- **D:** The single task runs on an executor; driver memory won't help.

Review: [dataframe-api-and-spark-sql.md](../../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../../domain-3-data-manipulation/README.md)

---

## Question 15 — Section 1

**Correct Answer: B**

**Why B is correct:** applyInPandas runs a pandas function per group and returns a DataFrame, ideal for per-group modeling.

**Why the other options are wrong:**
- **A:** Scalar UDFs see batches of rows without group semantics.
- **C:** SQL UDFs can't run Python libraries.
- **D:** mapInPandas lacks per-group guarantees.

Review: [udfs-and-functions.md](../../../../01-databricks-fundamentals/spark/udfs-and-functions.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 16 — Section 4

**Correct Answer: C**

**Why C is correct:** The clusters table records cluster configurations over time, including auto-termination.

**Why the other options are wrong:**
- **A:** Lineage is about data flows.
- **B:** Query history covers SQL queries.
- **D:** This table tracks PO operations.

Review: [system-tables.md](../../../../01-databricks-fundamentals/observability/system-tables.md) · [Section 4 guide](../../domain-4-monitoring-and-alerting/README.md)

---

## Question 17 — Section 8

**Correct Answer: A**

**Why A is correct:** Repairs target failed/affected tasks and record repair history.

**Why the other options are wrong:**
- **B:** Repairs stay within the same run.
- **C:** That's a new run.
- **D:** Multi-task jobs support repair.

Review: [lakeflow-jobs.md](../../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 8 guide](../../domain-8-debugging-and-deploying/README.md)

---

## Question 18 — Section 5

**Correct Answer: B**

**Why B is correct:** Liquid clustering isn't combinable with partitioning/ZORDER and clusters incrementally.

**Why the other options are wrong:**
- **A:** ZORDER isn't supported with liquid clustering.
- **C:** Not compatible with partitioning.
- **D:** It is incremental.

Review: [table-layout-and-optimization.md](../../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../../domain-5-cost-and-performance-optimization/README.md)

---

## Question 19 — Section 6

**Correct Answer: D**

**Why D is correct:** Tokenization allows authorized reversal via a protected mapping.

**Why the other options are wrong:**
- **A:** Unsalted hashes can be brute-forced and aren't reversible by design for the fraud team.
- **B:** Suppression removes identifiers entirely.
- **C:** Generalization is irreversible.

Review: [data-privacy-pii-and-compliance.md](../../../../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md) · [Section 6 guide](../../domain-6-data-security-and-compliance/README.md)

---

## Question 20 — Section 1

**Correct Answer: A**

**Why A is correct:** Managed file events avoid repeated listings, scaling discovery for very high file counts.

**Why the other options are wrong:**
- **B:** Batch size doesn't fix discovery costs.
- **C:** COPY INTO scales worse for huge file counts.
- **D:** trigger(once) is deprecated and doesn't fix listing.

Review: [auto-loader.md](../../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 21 — Section 2

**Correct Answer: B**

**Why B is correct:** UniForm/managed Iceberg expose tables to Iceberg engines without duplication.

**Why the other options are wrong:**
- **A:** CSV loses types and performance.
- **C:** D2D targets Databricks recipients.
- **D:** Exports create copies and staleness.

Review: [change-data-feed-and-uniform.md](../../../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md) · [Section 2 guide](../../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 22 — Section 3

**Correct Answer: D**

**Why D is correct:** Colon path syntax with array indexing and `::` cast works on VARIANT.

**Why the other options are wrong:**
- **A:** get_json_object expects a JSON string.
- **B:** Dot syntax is for STRUCT.
- **C:** Bracket key syntax is for maps.

Review: [semi-structured-variant-and-ai-functions.md](../../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) · [Section 3 guide](../../domain-3-data-manipulation/README.md)

---

## Question 23 — Section 5

**Correct Answer: B**

**Why B is correct:** They differ in automation, storage, scope, and what is cached.

**Why the other options are wrong:**
- **A:** Spark cache is per session/cluster.
- **C:** They're different mechanisms.
- **D:** That's the result cache.

Review: [table-layout-and-optimization.md](../../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../../domain-5-cost-and-performance-optimization/README.md)

---

## Question 24 — Section 1

**Correct Answer: A**

**Why A is correct:** The SDK wraps the Jobs API with typed models and unified authentication.

**Why the other options are wrong:**
- **B:** The Spark UI is for monitoring.
- **C:** notebook.run runs notebooks, not job definitions.
- **D:** COPY INTO loads files.

Review: [cli-sdk-rest-api.md](../../../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 25 — Section 4

**Correct Answer: C**

**Why C is correct:** Event logs record backlog/throughput per flow; alerts can evaluate thresholds on them.

**Why the other options are wrong:**
- **A:** Dashboard refresh is unrelated.
- **B:** Code activity isn't backlog.
- **D:** Prices aren't backlog metrics.

Review: [monitoring-alerts-and-event-logs.md](../../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Section 4 guide](../../domain-4-monitoring-and-alerting/README.md)

---

## Question 26 — Section 8

**Correct Answer: B**

**Why B is correct:** Production mode encourages/enforces best practices such as running as a service principal.

**Why the other options are wrong:**
- **A:** Performance isn't the concern.
- **C:** Photon isn't restricted.
- **D:** Notebook count is irrelevant.

Review: [declarative-automation-bundles.md](../../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 8 guide](../../domain-8-debugging-and-deploying/README.md)

---

## Question 27 — Section 1

**Correct Answer: C**

**Why C is correct:** Streaming tables process each new input once, ideal for append-only, low-latency enrichment.

**Why the other options are wrong:**
- **A:** That favors MVs.
- **B:** That's not a requirement STs satisfy.
- **D:** That favors MVs (stream-static joins use the dimension snapshot at processing time).

Review: [lakeflow-declarative-pipelines.md](../../../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 28 — Section 2

**Correct Answer: C**

**Why C is correct:** The gateway handles extraction and staging; the pipeline applies staged data to target tables.

**Why the other options are wrong:**
- **A:** Foreign catalogs are for federation.
- **B:** The pipeline applies changes on a schedule.
- **D:** Recipients are for sharing.

Review: [lakeflow-connect.md](../../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 29 — Section 3

**Correct Answer: A**

**Why A is correct:** VARIANT avoids repeated text parsing and supports flexible structure.

**Why the other options are wrong:**
- **B:** No fixed schema is required.
- **C:** Delta supports VARIANT.
- **D:** String JSON must be parsed every query.

Review: [semi-structured-variant-and-ai-functions.md](../../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) · [Section 3 guide](../../domain-3-data-manipulation/README.md)

---

## Question 30 — Section 5

**Correct Answer: A**

**Why A is correct:** Updates produce a pre-image and post-image row.

**Why the other options are wrong:**
- **B:** Not a CDF change type.
- **C:** Those are other operations.
- **D:** Updates generate two rows.

Review: [change-data-feed-and-uniform.md](../../../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md) · [Section 5 guide](../../domain-5-cost-and-performance-optimization/README.md)

---

## Question 31 — Section 6

**Correct Answer: C**

**Why C is correct:** Generalization reduces precision of quasi-identifiers.

**Why the other options are wrong:**
- **A:** Hashing is pseudonymization.
- **B:** Removal is suppression.
- **D:** Encryption is reversible protection, not generalization.

Review: [data-privacy-pii-and-compliance.md](../../../../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md) · [Section 6 guide](../../domain-6-data-security-and-compliance/README.md)

---

## Question 32 — Section 7

**Correct Answer: B**

**Why B is correct:** BROWSE allows viewing metadata without reading data.

**Why the other options are wrong:**
- **A:** MODIFY grants write access.
- **C:** USE CONNECTION is for federation connections.
- **D:** SELECT grants data access.

Review: [privileges-and-access-control.md](../../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 7 guide](../../domain-7-data-governance/README.md)

---

## Question 33 — Section 9

**Correct Answer: C**

**Why C is correct:** Ratio measures must be computed from base aggregates at the requested grain; metric views do this at query time.

**Why the other options are wrong:**
- **A:** Averaging daily ratios gives wrong results.
- **B:** AVG(amount) is average line amount, not per order.
- **D:** Row-level ratios summed are meaningless.

Review: [medallion-and-dimensional-modeling.md](../../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [Section 9 guide](../../domain-9-data-modeling/README.md)

---

## Question 34 — Section 1

**Correct Answer: A**

**Why A is correct:** Snapshot CDC diffs consecutive snapshots to derive changes and maintain SCD history.

**Why the other options are wrong:**
- **B:** Appending snapshots duplicates data without SCD semantics.
- **C:** Treating every snapshot row as a change event creates spurious versions.
- **D:** An MV of the latest snapshot has no history.

Review: [auto-cdc-and-scd.md](../../../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 35 — Section 4

**Correct Answer: C**

**Why C is correct:** Lifecycle state shows whether the run has ended; result state shows the outcome.

**Why the other options are wrong:**
- **A:** These are configuration details.
- **B:** These identify/link the run.
- **D:** These identify the run, not its outcome.

Review: [cli-sdk-rest-api.md](../../../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md) · [Section 4 guide](../../domain-4-monitoring-and-alerting/README.md)

---

## Question 36 — Section 8

**Correct Answer: C**

**Why C is correct:** Locking prod locations and deploying only through CI ensures reviewed code runs.

**Why the other options are wrong:**
- **A:** Disabling Git folders removes version control.
- **B:** Policy without enforcement fails.
- **D:** Personal folders are worse.

Review: [git-folders.md](../../../../01-databricks-fundamentals/devops/git-folders.md) · [Section 8 guide](../../domain-8-debugging-and-deploying/README.md)

---

## Question 37 — Section 1

**Correct Answer: B**

**Why B is correct:** AUTO CDC SCD2 adds `__START_AT` and `__END_AT`; the open (current) row has a null end.

**Why the other options are wrong:**
- **A:** Start is always populated.
- **C:** LIMIT 1 returns one row total, not per customer.
- **D:** AUTO CDC doesn't create an is_current column.

Review: [auto-cdc-and-scd.md](../../../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 38 — Section 5

**Correct Answer: C**

**Why C is correct:** Checkpoints track progress through table versions for streaming CDF reads.

**Why the other options are wrong:**
- **A:** startingVersion is only for the first start.
- **B:** Reads don't delete change data.
- **D:** Streaming resumes incrementally.

Review: [change-data-feed-and-uniform.md](../../../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md) · [Section 5 guide](../../domain-5-cost-and-performance-optimization/README.md)

---

## Question 39 — Section 2

**Correct Answer: D**

**Why D is correct:** Shares can include partition-filtered tables or views, limiting what recipients see.

**Why the other options are wrong:**
- **A:** Relying on recipients exposes all data.
- **B:** Federation is for querying external DBs.
- **C:** Clean rooms are heavier than needed.

Review: [sharing-federation-and-clean-rooms.md](../../../../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md) · [Section 2 guide](../../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 40 — Section 3

**Correct Answer: B**

**Why B is correct:** With failOnError false, ai_query returns a result struct including errors rather than raising.

**Why the other options are wrong:**
- **A:** Expectations are unrelated.
- **C:** MV vs ST doesn't change error handling.
- **D:** Loops don't address per-row errors.

Review: [semi-structured-variant-and-ai-functions.md](../../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) · [Section 3 guide](../../domain-3-data-manipulation/README.md)

---

## Question 41 — Section 1

**Correct Answer: B**

**Why B is correct:** Delta doesn't accept update-mode streaming writes directly; foreachBatch + MERGE implements upserts per micro-batch.

**Why the other options are wrong:**
- **A:** Complete mode rewrites everything each batch — costly at scale.
- **C:** Update-mode upserts require MERGE logic.
- **D:** Append aggregation needs a watermark and emits only finalized rows.

Review: [structured-streaming.md](../../../../01-databricks-fundamentals/streaming/structured-streaming.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 42 — Section 6

**Correct Answer: C**

**Why C is correct:** Mapping-table-driven functions in ABAC policies scale access rules across tagged tables.

**Why the other options are wrong:**
- **A:** BI filters aren't enforced security.
- **B:** Base-table access bypasses views.
- **D:** Copies multiply storage and drift.

Review: [row-filters-column-masks-and-abac.md](../../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [Section 6 guide](../../domain-6-data-security-and-compliance/README.md)

---

## Question 43 — Section 5

**Correct Answer: C**

**Why C is correct:** Spill indicates insufficient memory; larger warehouses provide more memory, and reducing data lowers pressure.

**Why the other options are wrong:**
- **A:** High pruning is good.
- **B:** Zero exchange is good.
- **D:** Caching is beneficial.

Review: [performance-tuning-and-spark-ui.md](../../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 5 guide](../../domain-5-cost-and-performance-optimization/README.md)

---

## Question 44 — Section 1

**Correct Answer: D**

**Why D is correct:** Bounding dedupe state with a watermark lets the engine drop old keys.

**Why the other options are wrong:**
- **A:** Complete mode doesn't bound dedupe state.
- **B:** Unbounded state will eventually exhaust memory anyway.
- **C:** Removing the checkpoint loses exactly-once progress.

Review: [structured-streaming.md](../../../../01-databricks-fundamentals/streaming/structured-streaming.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 45 — Section 4

**Correct Answer: A**

**Why A is correct:** Alerts evaluate query results against conditions on a schedule and notify.

**Why the other options are wrong:**
- **B:** Git rules govern code.
- **C:** Spark UI is for execution diagnostics.
- **D:** Job failures don't reflect business metric changes.

Review: [monitoring-alerts-and-event-logs.md](../../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Section 4 guide](../../domain-4-monitoring-and-alerting/README.md)

---

## Question 46 — Section 8

**Correct Answer: A**

**Why A is correct:** Collecting large data overwhelms driver memory.

**Why the other options are wrong:**
- **B:** Shuffle partitions don't affect collect size.
- **C:** Deletion vectors are unrelated.
- **D:** Workers don't add driver memory.

Review: [performance-tuning-and-spark-ui.md](../../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 8 guide](../../domain-8-debugging-and-deploying/README.md)

---

## Question 47 — Section 2

**Correct Answer: B**

**Why B is correct:** Clean rooms allow joint computation on combined data with only approved outputs visible.

**Why the other options are wrong:**
- **A:** Code sharing doesn't address data privacy.
- **C:** Full sharing exposes raw data.
- **D:** Federation exposes data to the querying side.

Review: [sharing-federation-and-clean-rooms.md](../../../../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md) · [Section 2 guide](../../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 48 — Section 3

**Correct Answer: C**

**Why C is correct:** Inverted rules route failing rows to a quarantine dataset while the main table drops them.

**Why the other options are wrong:**
- **A:** Fail stops instead of separating rows.
- **B:** Warn-only keeps bad rows in the main table.
- **D:** Printing isn't a data pipeline mechanism.

Review: [data-quality-expectations.md](../../../../01-databricks-fundamentals/pipelines/data-quality-expectations.md) · [Section 3 guide](../../domain-3-data-manipulation/README.md)

---

## Question 49 — Section 1

**Correct Answer: A**

**Why A is correct:** Changing stateful operators/keys is incompatible with stored state; a new checkpoint is required.

**Why the other options are wrong:**
- **B:** Output mode doesn't make state compatible.
- **C:** Shuffle partitions must also stay fixed for stateful queries.
- **D:** Tampering corrupts the checkpoint.

Review: [structured-streaming.md](../../../../01-databricks-fundamentals/streaming/structured-streaming.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 50 — Section 5

**Correct Answer: D**

**Why D is correct:** Data skipping relies on min/max statistics for the column; expressions on the column can defeat it.

**Why the other options are wrong:**
- **A:** ZORDER isn't compatible with liquid clustering.
- **B:** Strings are supported.
- **C:** Skipping works with clustering and stats, not just partitions.

Review: [performance-tuning-and-spark-ui.md](../../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 5 guide](../../domain-5-cost-and-performance-optimization/README.md)

---

## Question 51 — Section 7

**Correct Answer: D**

**Why D is correct:** Inheritance flows down to current and future children; it can't be selectively revoked at the child level.

**Why the other options are wrong:**
- **A:** Future tables inherit too.
- **B:** Inheritance flows downward only.
- **C:** You can't revoke an inherited privilege on a child.

Review: [privileges-and-access-control.md](../../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 7 guide](../../domain-7-data-governance/README.md)

---

## Question 52 — Section 9

**Correct Answer: C**

**Why C is correct:** Compaction merges small files into appropriately sized files.

**Why the other options are wrong:**
- **A:** Clustering isn't the cause.
- **B:** Finer partitions worsen small files.
- **D:** CSV is less efficient.

Review: [medallion-and-dimensional-modeling.md](../../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [Section 9 guide](../../domain-9-data-modeling/README.md)

---

## Question 53 — Section 1

**Correct Answer: D**

**Why D is correct:** High-memory serverless gives more memory to memory-intensive tasks like large pandas operations.

**Why the other options are wrong:**
- **A:** Shuffle partitions don't affect pandas memory.
- **B:** Photon isn't the issue.
- **C:** Standard mode targets cost, not memory.

Review: [compute-options.md](../../../../01-databricks-fundamentals/platform/compute-options.md) · [Section 1 guide](../../domain-1-code-development-python-sql/README.md)

---

## Question 54 — Section 6

**Correct Answer: D**

**Why D is correct:** Logical deletes plus purge and timely VACUUM achieve physical removal within the policy window.

**Why the other options are wrong:**
- **A:** Log retention settings don't remove data files.
- **B:** Archiving keeps data longer.
- **C:** Not querying doesn't delete data.

Review: [data-privacy-pii-and-compliance.md](../../../../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md) · [Section 6 guide](../../domain-6-data-security-and-compliance/README.md)

---

## Question 55 — Section 4

**Correct Answer: B**

**Why B is correct:** The matrix view visualizes task outcomes across runs, exposing patterns.

**Why the other options are wrong:**
- **A:** Running doesn't diagnose patterns.
- **C:** Permissions are unrelated.
- **D:** Tags are metadata.

Review: [monitoring-alerts-and-event-logs.md](../../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Section 4 guide](../../domain-4-monitoring-and-alerting/README.md)

---

## Question 56 — Section 8

**Correct Answer: B**

**Why B is correct:** System tables provide queryable historical run data.

**Why the other options are wrong:**
- **A:** Spark UI is per cluster/session.
- **C:** Revisions track code.
- **D:** Table history tracks writes.

Review: [system-tables.md](../../../../01-databricks-fundamentals/observability/system-tables.md) · [Section 8 guide](../../domain-8-debugging-and-deploying/README.md)

---

## Question 57 — Section 2

**Correct Answer: B**

**Why B is correct:** Foreign catalogs are governed like other catalogs; analysts need traversal and SELECT privileges.

**Why the other options are wrong:**
- **A:** External locations are for cloud storage.
- **C:** USE CONNECTION is for creating foreign catalogs, not querying them.
- **D:** Federated tables are read-only.

Review: [sharing-federation-and-clean-rooms.md](../../../../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md) · [Section 2 guide](../../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 58 — Section 3

**Correct Answer: D**

**Why D is correct:** Salting spreads a hot key across multiple tasks; a second aggregation recombines results.

**Why the other options are wrong:**
- **A:** The bottleneck is an executor task.
- **B:** Different metric, same skew.
- **C:** Broadcasting a fact table is infeasible and irrelevant.

Review: [dataframe-api-and-spark-sql.md](../../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../../domain-3-data-manipulation/README.md)

---

## Question 59 — Section 5

**Correct Answer: A**

**Why A is correct:** Partitioning works for huge tables with low-cardinality, always-used filters and large partitions.

**Why the other options are wrong:**
- **B:** CLUSTER BY AUTO suits unknown patterns.
- **C:** Too small and high-cardinality.
- **D:** Small tables don't benefit.

Review: [table-layout-and-optimization.md](../../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../../domain-5-cost-and-performance-optimization/README.md)

---

## Question 60 — Section 1

**Correct Answer: B**

**Why B is correct:** Integration tests validate real pipeline outputs in a staging environment as part of CD.

**Why the other options are wrong:**
- **A:** PR descriptions don't execute tests.
- **C:** Unit tests don't exercise the full pipeline.
- **D:** Production isn't for testing.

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
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **Managed table** | A table whose files Unity Catalog stores and manages; dropping it deletes the data. | Simplest option; gets predictive optimization and other automatic features. |
| **External table** | A table whose files live at a path you control; dropping it keeps the files. | When data must stay in a specific location or be shared with other tools. |
| **Kafka / Kinesis** | Message streaming services that carry real-time events. | Common streaming sources for Structured Streaming. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Checkpoint** | A folder where a stream records which data it has processed and its state. | Lets a stream restart exactly where it stopped, without duplicates or gaps. |
<!-- terms:end -->
