# Professional Exam Bank 2 — Study-Mode Practice Exam (60 Questions)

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

A bundle must deploy a job whose tasks are generated from a YAML list of 60 tables (one task per table) maintained by analysts. Which bundle capability best supports generating these resources dynamically?

A) Python support for Declarative Automation Bundles, generating job/task definitions from metadata at deploy time
B) Creating tasks in the UI after deploy
C) Copy-pasting 60 task blocks in YAML
D) Using `%run` in notebooks

**Correct Answer: A**

**Why correct:** Python bundle definitions can programmatically create resources from metadata, keeping config DRY.

```mermaid
flowchart LR
  M["tables.yml (60 entries)"] --> P["resources/jobs.py<br/>(Python for bundles)"] --> J["job with 60 tasks"]
  P -->|"databricks bundle deploy"| W[("workspace")]
```

The metadata file is the single source of truth; Python bundle code expands it into tasks at deploy time, so adding a table is a one-line metadata change.

**Why the others are wrong:**
- **B** — UI edits drift and are overwritten.
- **C** — Duplicated YAML is error-prone.
- **D** — %run shares notebook code, not job definitions.

Reference: [declarative-automation-bundles.md](../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 2

*(Section 5: Cost & Performance Optimization (15%))*

A 30 GB table is filtered by `status` (5 values) and `created_at`. Which layout is most appropriate on modern Databricks?

A) Partition by status only
B) Liquid clustering on (`created_at`, `status`) or CLUSTER BY AUTO; avoid partitioning a table this size
C) ZORDER weekly by all columns
D) Partition by status and created_at

**Correct Answer: B**

**Why correct:** Small-to-medium tables should avoid partitioning; clustering supports skipping.

**Why the others are wrong:**
- **A** — Partitions would be too small/imbalanced.
- **C** — Manual and ineffective.
- **D** — Over-partitioning.

Reference: [table-layout-and-optimization.md](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 3

*(Section 2: Data Ingestion & Acquisition (12%))*

Avro messages in Kafka use a Confluent Schema Registry. Which function decodes them in Spark on Databricks?

A) `from_json(col('value'))`
B) `cast(value as string)` only
C) `from_avro(col('value'), options with schema registry address)` (Databricks supports schema registry integration)
D) `parse_json(value)`

**Correct Answer: C**

**Why correct:** from_avro decodes Avro, with schema registry support for Confluent-encoded payloads.

```mermaid
flowchart LR
  K[["Kafka value: magic byte + schema id + Avro"]] --> F["from_avro(value, registry options)"] --> S["typed columns"]
  SR[("Schema Registry")] -.-> F
```

The registry supplies the writer schema referenced by the message's schema id so Spark can decode the binary Avro payload.

**Why the others are wrong:**
- **A** — Avro isn't JSON.
- **B** — Casting binary Avro to string is garbage.
- **D** — parse_json expects JSON text.

Reference: [lakeflow-connect.md](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 4

*(Section 3: Data Manipulation (12%))*

An analyst wants the percentage of each category's revenue relative to the total revenue across all categories in the same query. Which expression works?

A) `revenue / SUM(revenue)` without GROUP BY
B) `revenue / SUM(revenue) OVER ()`
C) `RANK() OVER (ORDER BY revenue)`
D) `revenue / COUNT(*) OVER (PARTITION BY category)`

**Correct Answer: B**

**Why correct:** An empty OVER() window computes the grand total alongside each row.

```mermaid
flowchart LR
  R1["cat A: 50"] --> T["SUM(revenue) OVER () = 200"]
  R2["cat B: 150"] --> T
  T --> P1["A: 25%"] & P2["B: 75%"]
```

An empty window spans all rows, so every row can divide by the same grand total without a separate join.

**Why the others are wrong:**
- **A** — Invalid mixing of aggregate and non-aggregate.
- **C** — Ranks aren't percentages.
- **D** — Wrong denominator.

Reference: [dataframe-api-and-spark-sql.md](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 5

*(Section 4: Monitoring and Alerting (10%))*

Which system table records prices per SKU over time, needed to convert DBUs to estimated dollars?

A) `system.billing.usage`
B) `system.compute.warehouses`
C) `system.access.audit`
D) `system.billing.list_prices`

**Correct Answer: D**

**Why correct:** list_prices stores SKU prices with validity periods.

**Why the others are wrong:**
- **A** — Usage has quantities, not prices.
- **B** — Warehouse configs.
- **C** — Audit events.

Reference: [system-tables.md](../../../01-databricks-fundamentals/observability/system-tables.md) · [Section 4 guide](../domain-4-monitoring-and-alerting/README.md)

---

## Question 6

*(Section 8: Debugging and Deploying (10%))*

A job fails with `java.lang.ClassNotFoundException` for a JDBC driver on a classic cluster. Where should the engineer look and what's the likely fix?

A) Check cluster library status/logs; install the JDBC driver (Maven/JAR) on the cluster or task libraries
B) system.billing.usage; buy more DBUs
C) Bundle summary; destroy
D) Query profile; add broadcast

**Correct Answer: A**

**Why correct:** Missing JVM libraries appear in logs and are fixed by installing the driver.

**Why the others are wrong:**
- **B** — Unrelated.
- **C** — Unrelated.
- **D** — Not a query plan issue.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 8 guide](../domain-8-debugging-and-deploying/README.md)

---

## Question 7

*(Section 6: Ensuring Data Security and Compliance (8%))*

Which is the least-privilege way for a BI service to read gold tables via a SQL warehouse?

A) A service principal with CAN USE on the warehouse and USE CATALOG/USE SCHEMA/SELECT on the gold schema
B) ALL PRIVILEGES on the metastore
C) CAN MANAGE on the warehouse and MODIFY on gold
D) A personal user token with workspace admin

**Correct Answer: A**

**Why correct:** Grant only usage of compute and read access to required data.

**Why the others are wrong:**
- **B** — Over-privileged.
- **C** — Write and manage rights aren't needed.
- **D** — Over-privileged and tied to a person.

Reference: [privileges-and-access-control.md](../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 6 guide](../domain-6-data-security-and-compliance/README.md)

---

## Question 8

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A team's wheel depends on `pyarrow`, and the serverless environment already includes a pyarrow version. Installing the wheel upgrades pyarrow, breaking Spark/pandas interop. What should they do?

A) Install pyarrow via init script
B) Relax or align the wheel's pyarrow requirement with the environment's version (avoid forcing a conflicting upgrade), testing against the target environment version
C) Force-install the newest pyarrow
D) Disable Arrow in Spark

**Correct Answer: B**

**Why correct:** Avoid overriding core runtime libraries with incompatible versions; align constraints.

**Why the others are wrong:**
- **A** — Serverless doesn't support init scripts.
- **C** — Forcing upgrades causes breakage.
- **D** — Disabling Arrow degrades performance and pandas UDFs.

Reference: [testing-and-dependencies.md](../../../01-databricks-fundamentals/devops/testing-and-dependencies.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 9

*(Section 5: Cost & Performance Optimization (15%))*

Which statement about OPTIMIZE on a liquid-clustered table is correct?

A) OPTIMIZE requires ZORDER BY
B) OPTIMIZE rewrites the entire table every time
C) OPTIMIZE isn't allowed on liquid-clustered tables
D) OPTIMIZE incrementally clusters data that isn't yet clustered; already-clustered files aren't rewritten unnecessarily

**Correct Answer: D**

**Why correct:** Liquid clustering is incremental by design.

**Why the others are wrong:**
- **A** — ZORDER isn't used.
- **B** — That's ZORDER behaviour.
- **C** — It's allowed.

Reference: [table-layout-and-optimization.md](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 10

*(Section 7: Data Governance (5%))*

Which practice best helps AI assistants (e.g., Genie) and users interpret tables correctly?

A) No comments to save space
B) Storing definitions in a PDF
C) Rich, accurate table and column comments (descriptions, units, business definitions) maintained in Unity Catalog
D) Short cryptic column names

**Correct Answer: C**

**Why correct:** Metadata comments improve both human and AI understanding.

**Why the others are wrong:**
- **A** — Removes context.
- **B** — Not attached to data.
- **D** — Hurts comprehension.

Reference: [lineage-tags-and-discovery.md](../../../01-databricks-fundamentals/unity-catalog/lineage-tags-and-discovery.md) · [Section 7 guide](../domain-7-data-governance/README.md)

---

## Question 11

*(Section 9: Data Modeling (5%))*

A model designer is choosing the grain of a fact table for subscription events. Analysts need daily active subscribers and churn per plan. Which grain is most appropriate for the core fact?

A) One row per plan per year
B) One row per customer lifetime
C) One row per subscription per day (periodic snapshot), from which daily actives and churn can be derived
D) One row per dashboard query

**Correct Answer: C**

**Why correct:** Daily snapshot grain supports daily metrics and churn analysis.

**Why the others are wrong:**
- **A** — Too coarse.
- **B** — Loses time dimension.
- **D** — Not a data grain.

Reference: [medallion-and-dimensional-modeling.md](../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [Section 9 guide](../domain-9-data-modeling/README.md)

---

## Question 12

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A data team wants a table-valued function that returns all open orders for a given customer, callable from SQL warehouses by analysts. Which implementation fits?

A) A view per customer
B) A scalar Python UDF registered in a notebook
C) A Unity Catalog SQL table function (`RETURNS TABLE(...)`)
D) A pandas UDF

**Correct Answer: C**

**Why correct:** SQL table-valued functions in UC return rows, are governed, and callable from SQL.

**Why the others are wrong:**
- **A** — Views per customer don't scale.
- **B** — Session-scoped and scalar.
- **D** — Pandas UDFs are scalar/grouped in DataFrames.

Reference: [udfs-and-functions.md](../../../01-databricks-fundamentals/spark/udfs-and-functions.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 13

*(Section 2: Data Ingestion & Acquisition (12%))*

Files arrive in nested date folders `/landing/yyyy/mm/dd/`. Auto Loader should only pick JSON files under these folders and ignore `_SUCCESS` markers. What should be configured?

A) `cloudFiles.includeExistingFiles = false`
B) `cloudFiles.format = 'text'`
C) A path/glob filter such as `pathGlobFilter = '*.json'` (or a glob in the load path)
D) `maxFilesPerTrigger = 1`

**Correct Answer: C**

**Why correct:** Glob filters restrict which files are discovered.

**Why the others are wrong:**
- **A** — That skips existing files, not markers.
- **B** — Wrong format.
- **D** — Rate limit only.

Reference: [auto-loader.md](../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 14

*(Section 3: Data Manipulation (12%))*

Which approach detects records that changed between yesterday's and today's full snapshots of a 500M-row table?

A) Compare row counts only
B) Use UNION and DISTINCT
C) Compute a hash of business columns per key and compare via a full outer/anti join on key and hash
D) Sort both tables and compare line by line on the driver

**Correct Answer: C**

**Why correct:** Key+hash comparison efficiently finds inserts, updates, and deletes at scale.

```mermaid
flowchart LR
  Y["yesterday: key, hash"] --> J{"FULL OUTER JOIN on key"}
  T["today: key, hash"] --> J
  J --> I["only today → insert"]
  J --> D["only yesterday → delete"]
  J --> U["both, hash differs → update"]
```

Hashing business columns turns row comparison into cheap key+hash comparison, classifying every key in one pass.

**Why the others are wrong:**
- **A** — Counts miss updates.
- **B** — Doesn't identify changes per key.
- **D** — Not scalable.

Reference: [dataframe-api-and-spark-sql.md](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 15

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A production Auto Loader pipeline must alert when unexpected fields appear while never losing them and never stopping ingestion. Which configuration plus monitoring fits?

A) `schemaEvolutionMode = rescue` and an alert/expectation on `_rescued_data IS NOT NULL` rates
B) `addNewColumns` without monitoring
C) `none` without rescued column
D) `failOnNewColumns`

**Correct Answer: A**

**Why correct:** Rescue mode keeps ingestion running and preserves unexpected data for monitoring.

```mermaid
flowchart LR
  F["file with extra field"] --> AL["Auto Loader (rescue)"] --> B[("bronze")]
  B --> R["_rescued_data IS NOT NULL"] --> A["alert / expectation metric"]
```

Rescue mode never stops ingestion; the rescued column becomes the monitoring signal that the contract drifted.

**Why the others are wrong:**
- **B** — addNewColumns changes schema and fails once — not the requirement.
- **C** — Loses data.
- **D** — Stops ingestion.

Reference: [auto-loader.md](../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 16

*(Section 4: Monitoring and Alerting (10%))*

An analyst joins `system.billing.usage` with `system.lakeflow.jobs` to show job names alongside cost. Which column links them?

A) `usage_metadata.job_id` to `jobs.job_id` (plus workspace_id)
B) `custom_tags['team']`
C) `usage_date`
D) `sku_name`

**Correct Answer: A**

**Why correct:** Usage metadata carries job IDs for attribution.

**Why the others are wrong:**
- **B** — Tags are optional and not keys.
- **C** — Dates aren't identifiers.
- **D** — SKU isn't a job key.

Reference: [system-tables.md](../../../01-databricks-fundamentals/observability/system-tables.md) · [Section 4 guide](../domain-4-monitoring-and-alerting/README.md)

---

## Question 17

*(Section 8: Debugging and Deploying (10%))*

Which statement about job parameter overrides in repair runs is correct?

A) Parameters can't be changed after a run starts or ends
B) Overrides apply to future runs permanently
C) You can provide new job parameter values when repairing, and repaired tasks use the overridden values
D) Repairs always reuse original parameters

**Correct Answer: C**

**Why correct:** Repair supports parameter overrides for the re-executed tasks.

**Why the others are wrong:**
- **A** — Repair allows changes.
- **B** — Overrides are per repair.
- **D** — Overrides are supported.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 8 guide](../domain-8-debugging-and-deploying/README.md)

---

## Question 18

*(Section 5: Cost & Performance Optimization (15%))*

Which feature reduces write conflicts between concurrent MERGE operations touching different rows of the same files?

A) Row-level concurrency enabled by deletion vectors (with liquid clustering)
B) Using VACUUM more often
C) Hive partitioning by date
D) Disabling statistics

**Correct Answer: A**

**Why correct:** Row-level concurrency detects conflicts at the row level rather than file level.

**Why the others are wrong:**
- **B** — Unrelated.
- **C** — Partitioning helps only if writes target separate partitions.
- **D** — Unrelated.

Reference: [table-layout-and-optimization.md](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 19

*(Section 6: Ensuring Data Security and Compliance (8%))*

Which statement about ABAC policies and per-table masks is correct?

A) Per-table masks automatically apply to new tables
B) ABAC requires dynamic views
C) ABAC doesn't support column masks
D) ABAC policies attached at catalog/schema scale centrally via governed tags; per-table masks are configured individually and suit isolated cases

**Correct Answer: D**

**Why correct:** That's the key difference in scale and maintenance.

**Why the others are wrong:**
- **A** — Per-table masks don't propagate.
- **B** — No views required.
- **C** — ABAC supports masks and filters.

Reference: [row-filters-column-masks-and-abac.md](../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [Section 6 guide](../domain-6-data-security-and-compliance/README.md)

---

## Question 20

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A pipeline team needs to write enriched events from a declarative pipeline to an external Kafka topic for a downstream microservice. Which pipeline feature supports this?

A) A materialized view
B) A sink (e.g., Kafka sink) with an append flow writing to it
C) A temporary view
D) COPY INTO

**Correct Answer: B**

**Why correct:** Pipelines support sinks for writing to external systems such as Kafka.

**Why the others are wrong:**
- **A** — MVs write UC tables.
- **C** — Temporary views aren't outputs.
- **D** — COPY INTO loads files into tables.

Reference: [lakeflow-declarative-pipelines.md](../../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 21

*(Section 2: Data Ingestion & Acquisition (12%))*

A pipeline ingests CDC from Lakeflow Connect for 120 tables. Which architecture minimizes custom code?

A) Managed connector ingestion pipeline landing streaming tables (SCD1/2 per table) for all 120 tables
B) Nightly JDBC full dumps
C) 120 hand-written foreachBatch MERGE jobs
D) Federation for all reporting

**Correct Answer: A**

**Why correct:** Managed connectors scale across many tables with built-in CDC application.

**Why the others are wrong:**
- **B** — Heavy and stale.
- **C** — High maintenance.
- **D** — Federation hits sources for every query.

Reference: [auto-cdc-and-scd.md](../../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 22

*(Section 3: Data Manipulation (12%))*

A team must ingest JSON files directly into a single VARIANT column to avoid schema inference issues. Which reader option supports this?

A) `inferSchema => true`
B) `multiLine => false` only
C) `mergeSchema => true`
D) `read_files(..., format => 'json', singleVariantColumn => 'v')`

**Correct Answer: D**

**Why correct:** singleVariantColumn loads each JSON record into one VARIANT column.

**Why the others are wrong:**
- **A** — Inference creates typed columns.
- **B** — Line handling only.
- **C** — Schema merging is unrelated.

Reference: [semi-structured-variant-and-ai-functions.md](../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 23

*(Section 5: Cost & Performance Optimization (15%))*

A dashboard query on a SQL warehouse is fast on the second run but slow on the first each morning. Which explanation is most plausible?

A) Unity Catalog re-checks grants slowly
B) The first run reads from remote storage while subsequent runs benefit from the disk cache/result cache
C) Liquid clustering runs every morning
D) Photon is disabled for first runs

**Correct Answer: B**

**Why correct:** Caches warm after the first access.

**Why the others are wrong:**
- **A** — Permission checks are fast.
- **C** — Clustering isn't triggered by queries.
- **D** — Photon isn't disabled.

Reference: [table-layout-and-optimization.md](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 24

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

Which scenario favors a triggered pipeline over a continuous pipeline?

A) IoT alerting within 10 seconds
B) A real-time operational dashboard refreshing every few seconds
C) Fraud detection requiring seconds-level latency
D) Data is consumed by a daily report; updates every 2 hours are sufficient and cost should be minimized

**Correct Answer: D**

**Why correct:** Triggered pipelines run updates and stop, avoiding always-on cost when latency needs are relaxed.

**Why the others are wrong:**
- **A** — Needs continuous.
- **B** — Needs continuous.
- **C** — Needs continuous.

Reference: [lakeflow-declarative-pipelines.md](../../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 25

*(Section 4: Monitoring and Alerting (10%))*

A pipeline must be started from an external orchestrator and then polled until completion. Which API calls fit?

A) Jobs runs/repair
B) Clusters start
C) Start an update via the Pipelines API (`POST /api/2.0/pipelines/{id}/updates`) and poll the update status (or events)
D) Workspace import

**Correct Answer: C**

**Why correct:** The Pipelines API starts updates and exposes status.

**Why the others are wrong:**
- **A** — Repair is for job runs.
- **B** — Clusters start compute only.
- **D** — Imports files.

Reference: [cli-sdk-rest-api.md](../../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md) · [Section 4 guide](../domain-4-monitoring-and-alerting/README.md)

---

## Question 26

*(Section 8: Debugging and Deploying (10%))*

Which practice keeps bundle deployments reproducible across environments?

A) Pin artifact builds and dependency versions, keep environment differences in targets/variables, and deploy from CI on tagged commits
B) Edit deployed jobs manually
C) Use different repos per environment
D) Deploy from local uncommitted changes

**Correct Answer: A**

**Why correct:** Pinned, versioned, automated deployments are reproducible.

**Why the others are wrong:**
- **B** — Drift.
- **C** — Divergence.
- **D** — Not reproducible.

Reference: [declarative-automation-bundles.md](../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 8 guide](../domain-8-debugging-and-deploying/README.md)

---

## Question 27

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

An AUTO CDC flow receives a delete event for a key and, two minutes later, an older (lower sequence) update for the same key arrives late. What is the expected behavior?

A) The late older update is ignored because the delete has a higher sequence (tombstone retained for a period)
B) The pipeline fails
C) The key is resurrected with the old values
D) Both rows are kept as duplicates

**Correct Answer: A**

**Why correct:** AUTO CDC uses sequencing and tombstones so late older events don't resurrect deleted rows.

```mermaid
sequenceDiagram
  participant S as source events
  participant T as target (SCD1)
  S->>T: seq 5 UPDATE k1
  S->>T: seq 7 DELETE k1 (tombstone kept)
  S->>T: seq 6 UPDATE k1 (late)
  Note over T: seq 6 < 7 so the late update is ignored and k1 stays deleted
```

Tombstones remember the delete's sequence number for a period, so older late events can't resurrect the row.

**Why the others are wrong:**
- **B** — No failure is expected.
- **C** — Sequencing prevents resurrection.
- **D** — No duplicates in SCD1.

Reference: [auto-cdc-and-scd.md](../../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 28

*(Section 2: Data Ingestion & Acquisition (12%))*

A data provider wants to share an ML model and a notebook demonstrating usage with a partner who uses Databricks. Which method supports this?

A) OpenSharing Databricks-to-Databricks share containing the model and notebook
B) Lakehouse Federation
C) COPY INTO
D) D2O token sharing

**Correct Answer: A**

**Why correct:** D2D supports sharing models and notebooks.

```mermaid
flowchart LR
  P["Provider metastore"] --> SH["Share: model + notebook + tables"]
  SH -->|D2D| R["Recipient metastore (catalog from share)"]
  SH -.->|"D2O: tables only"| X["pandas / BI clients"]
```

Only Databricks-to-Databricks sharing carries non-table assets such as models, notebooks, and volumes.

**Why the others are wrong:**
- **B** — Federation queries DBs.
- **C** — Loads files.
- **D** — D2O doesn't support notebooks/models.

Reference: [sharing-federation-and-clean-rooms.md](../../../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 29

*(Section 3: Data Manipulation (12%))*

Which function checks whether a VARIANT field is JSON null (distinct from SQL NULL for a missing path)?

A) `coalesce(v:field)`
B) `isnull(v)`
C) `is_variant_null(v:field)`
D) `nvl(v)`

**Correct Answer: C**

**Why correct:** is_variant_null distinguishes JSON null values.

**Why the others are wrong:**
- **A** — Coalesce returns first non-null.
- **B** — SQL NULL check.
- **D** — Replacement function.

Reference: [semi-structured-variant-and-ai-functions.md](../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 30

*(Section 5: Cost & Performance Optimization (15%))*

A team must build an audit table that records every change (before/after) to `silver.accounts`. Which approach is most efficient?

A) Use system.billing.usage
B) Compare full snapshots hourly
C) Enable CDF and stream changes (including update pre/post images) into an append-only audit table
D) Use DESCRIBE HISTORY parsing

**Correct Answer: C**

**Why correct:** CDF provides row-level change images directly.

**Why the others are wrong:**
- **A** — Unrelated.
- **B** — Expensive and coarse.
- **D** — History has operation metadata, not row data.

Reference: [change-data-feed-and-uniform.md](../../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 31

*(Section 6: Ensuring Data Security and Compliance (8%))*

Which is an example of crypto-shredding for right-to-erasure?

A) Suppressing a column in gold only
B) Generalizing ages to decades
C) Hashing all emails with the same salt
D) Encrypting each customer's PII with a per-customer key and deleting the key upon an erasure request

**Correct Answer: D**

**Why correct:** Deleting the key renders encrypted data unrecoverable.

```mermaid
flowchart LR
  D["PII encrypted with key_C42"] --> K[("key vault")]
  E["erasure request C42"] --> X["delete key_C42"] --> U["ciphertext unrecoverable everywhere"]
```

Deleting one key makes every encrypted copy (including backups) unreadable, without hunting each copy down.

**Why the others are wrong:**
- **A** — Bronze/silver still contain data.
- **B** — Generalization isn't erasure.
- **C** — Hashes remain linkable.

Reference: [data-privacy-pii-and-compliance.md](../../../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md) · [Section 6 guide](../domain-6-data-security-and-compliance/README.md)

---

## Question 32

*(Section 7: Data Governance (5%))*

Which statement about ownership in Unity Catalog is correct?

A) Owners can't grant privileges
B) Ownership is fixed at creation
C) The owner of a schema can manage privileges on the schema and objects within it; ownership can be transferred with `ALTER ... SET OWNER TO`
D) Only metastore admins can be owners

**Correct Answer: C**

**Why correct:** Owners have management rights; ownership is transferable.

**Why the others are wrong:**
- **A** — Owners can grant.
- **B** — It's transferable.
- **D** — Groups/users/SPs can own objects.

Reference: [privileges-and-access-control.md](../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 7 guide](../domain-7-data-governance/README.md)

---

## Question 33

*(Section 9: Data Modeling (5%))*

A metric view must allow slicing revenue by product category, which lives in `dim_product`. How is this modeled?

A) Duplicate category into every fact row manually
B) Create a separate metric view per category
C) Use a temporary view
D) Define a join from the fact source to `dim_product` in the metric view and expose `category` as a dimension

**Correct Answer: D**

**Why correct:** Metric views support joins to dimension tables to expose dimensions.

**Why the others are wrong:**
- **A** — Unnecessary denormalization.
- **B** — Unscalable.
- **C** — Not governed or persistent.

Reference: [medallion-and-dimensional-modeling.md](../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [Section 9 guide](../domain-9-data-modeling/README.md)

---

## Question 34

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

Which statement about AUTO CDC targets is correct?

A) The target must be a streaming table created (e.g., `CREATE OR REFRESH STREAMING TABLE`) before defining the AUTO CDC flow
B) The target must be an external Parquet folder
C) The target must be a materialized view
D) The target is created automatically as a view

**Correct Answer: A**

**Why correct:** AUTO CDC writes into a streaming table target.

**Why the others are wrong:**
- **B** — Targets are UC tables.
- **C** — MVs aren't CDC targets.
- **D** — Not a view.

Reference: [auto-cdc-and-scd.md](../../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 35

*(Section 4: Monitoring and Alerting (10%))*

Which is the best way to monitor AI agent response quality over time alongside data pipeline alerts in Databricks?

A) Git commit counts
B) Spark UI
C) Use agent evaluation/monitoring outputs (e.g., MLflow evaluation tables) and create Lakehouse alerts on quality metrics
D) Cluster init logs

**Correct Answer: C**

**Why correct:** Agent quality metrics are produced by evaluation/monitoring and can drive alerts.

**Why the others are wrong:**
- **A** — Unrelated.
- **B** — Execution metrics only.
- **D** — Startup logs.

Reference: [monitoring-alerts-and-event-logs.md](../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Section 4 guide](../domain-4-monitoring-and-alerting/README.md)

---

## Question 36

*(Section 8: Debugging and Deploying (10%))*

During a production incident, a hotfix must be deployed quickly but still reviewed. Which flow is appropriate?

A) Edit the production notebook directly
B) Deploy from a developer laptop
C) Create a hotfix branch from main, make the fix, open an expedited PR with required checks, merge, and let CI deploy
D) Disable CI temporarily

**Correct Answer: C**

**Why correct:** Expedited review retains safety and traceability.

**Why the others are wrong:**
- **A** — Unreviewed changes.
- **B** — Untracked deploys.
- **D** — Removes safety.

Reference: [git-folders.md](../../../01-databricks-fundamentals/devops/git-folders.md) · [Section 8 guide](../domain-8-debugging-and-deploying/README.md)

---

## Question 37

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

Which trigger lets a Structured Streaming job process all data available at start time in multiple rate-limited batches and then stop, suitable for scheduled incremental runs?

A) `trigger(continuous='1 second')`
B) `trigger(processingTime='0 seconds')`
C) `trigger(availableNow=True)`
D) `trigger(once=True)`

**Correct Answer: C**

**Why correct:** availableNow processes available data in multiple batches respecting rate limits, then stops.

**Why the others are wrong:**
- **A** — Experimental continuous processing.
- **B** — Runs continuously.
- **D** — Deprecated single-batch trigger that ignores rate limits.

Reference: [structured-streaming.md](../../../01-databricks-fundamentals/streaming/structured-streaming.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 38

*(Section 5: Cost & Performance Optimization (15%))*

A query profile shows 'Time spent' dominated by scheduling with many very small tasks reading tiny files. What's the best remedy?

A) Add more clusters to the warehouse
B) Disable Photon
C) Compact small files (OPTIMIZE / auto compaction / predictive optimization)
D) Increase shuffle partitions

**Correct Answer: C**

**Why correct:** Small files create per-file overhead; compaction reduces file count.

```mermaid
flowchart LR
  B["before: 120,000 files × 1 MB"] --> O["OPTIMIZE / auto compaction"] --> A["after: ~120 files × 1 GB"]
```

Fewer, larger files mean fewer tasks and less per-file overhead, so the scan time is dominated by useful reading.

**Why the others are wrong:**
- **A** — Concurrency scaling doesn't fix small files.
- **B** — Photon isn't the issue.
- **D** — More partitions worsen overhead.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 39

*(Section 2: Data Ingestion & Acquisition (12%))*

A D2O recipient's security team prefers not to manage long-lived bearer tokens. Which recipient authentication option helps?

A) Embedding a PAT in the recipient's code
B) Using a public bucket
C) Sharing the provider's admin password
D) OIDC token federation for open sharing recipients

**Correct Answer: D**

**Why correct:** OIDC federation lets recipients authenticate with their identity provider instead of static tokens.

**Why the others are wrong:**
- **A** — Long-lived tokens are what they want to avoid.
- **B** — Public buckets aren't secure sharing.
- **C** — Never share passwords.

Reference: [sharing-federation-and-clean-rooms.md](../../../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 40

*(Section 3: Data Manipulation (12%))*

A team wants sentiment scores on product reviews in a SQL warehouse with the least code. Which is most direct?

A) `ai_analyze_sentiment(review_text)`
B) `ai_mask(review_text, array('sentiment'))`
C) `ai_classify(review_text, array('sentiment'))`
D) A custom pandas UDF calling a public API

**Correct Answer: A**

**Why correct:** ai_analyze_sentiment is the built-in task function.

**Why the others are wrong:**
- **B** — Masking isn't sentiment.
- **C** — Single label isn't sentiment analysis.
- **D** — More code and governance risk.

Reference: [semi-structured-variant-and-ai-functions.md](../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 41

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A streaming query writes to a Delta table using `foreachBatch`. To ensure the Delta write itself is idempotent across replays without MERGE, which options can be used?

A) Delta writer options `txnAppId` and `txnVersion` (set to a stable app id and the batch_id)
B) `overwriteSchema`
C) `mergeSchema`
D) `checkpointLocation` on the inner write

**Correct Answer: A**

**Why correct:** txnAppId/txnVersion let Delta skip duplicate writes from replayed batches.

```mermaid
flowchart LR
  B["batch_id 42"] --> W["write(txnAppId='orders_job', txnVersion=42)"] --> D[("Delta")]
  R["replay of batch 42"] --> W2["same txnAppId/txnVersion"] -->|"skipped: already committed"| D
```

Delta records the (appId, version) pair; a replay with the same pair is recognized and not written twice.

**Why the others are wrong:**
- **B** — Schema replacement only.
- **C** — Schema evolution only.
- **D** — Inner batch writes don't use checkpoints.

Reference: [structured-streaming.md](../../../01-databricks-fundamentals/streaming/structured-streaming.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 42

*(Section 6: Ensuring Data Security and Compliance (8%))*

A compliance pipeline must detect PII in newly onboarded tables automatically. Which Databricks capability helps first?

A) Spark UI
B) Delta time travel
C) Bundles
D) Unity Catalog data classification, which scans tables and suggests/applies classification tags

**Correct Answer: D**

**Why correct:** Classification detects sensitive data types and tags them.

**Why the others are wrong:**
- **A** — Execution metrics.
- **B** — Versioning.
- **C** — Deployment.

Reference: [data-privacy-pii-and-compliance.md](../../../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md) · [Section 6 guide](../domain-6-data-security-and-compliance/README.md)

---

## Question 43

*(Section 5: Cost & Performance Optimization (15%))*

Which optimization changes a query plan from sort-merge join to broadcast at runtime when one side turns out to be small after filtering?

A) Disk cache
B) Deletion vectors
C) Adaptive Query Execution's dynamic join selection
D) Predictive optimization

**Correct Answer: C**

**Why correct:** AQE re-plans joins using runtime statistics.

**Why the others are wrong:**
- **A** — Cache affects reads.
- **B** — DVs affect deletes.
- **D** — PO handles table maintenance.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 44

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A job uses dynamic value references. Which reference returns the job run's start date in ISO format for use as a parameter?

A) `{{run.date}}`
B) `${current_date}`
C) `{{input}}`
D) `{{job.start_time.iso_date}}`

**Correct Answer: D**

**Why correct:** Dynamic value references include job start time fields like iso_date.

**Why the others are wrong:**
- **A** — Not a valid reference.
- **B** — Bundle-style substitution isn't evaluated at run time this way.
- **C** — input is for For each iterations.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 45

*(Section 4: Monitoring and Alerting (10%))*

A job should branch: if an alert task detects that today's row count is anomalous, route to a 'hold' task; otherwise proceed to publishing. What's required?

A) Include the alert as a SQL task and use an If/else task on its outcome to branch
B) Use only email notifications
C) Use a For each over alerts
D) Use cluster policies

**Correct Answer: A**

**Why correct:** Alert tasks plus If/else enable conditional orchestration.

**Why the others are wrong:**
- **B** — Notifications don't branch.
- **C** — For each iterates.
- **D** — Policies govern compute.

Reference: [monitoring-alerts-and-event-logs.md](../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Section 4 guide](../domain-4-monitoring-and-alerting/README.md)

---

## Question 46

*(Section 8: Debugging and Deploying (10%))*

An incident started at 02:13. Which combination best reconstructs what happened?

A) Only billing data
B) `system.lakeflow.job_run_timeline` for failing runs, `system.access.audit` for config/permission changes around 02:13, and task logs/Spark UI for errors
C) Only the dashboard
D) Only Git history

**Correct Answer: B**

**Why correct:** Combining run history, audit events, and logs gives a complete timeline.

```mermaid
flowchart LR
  T["job_run_timeline: failures from 02:13"] --> R["incident timeline"]
  A["access.audit: grant revoked 02:11"] --> R
  L["task logs: PERMISSION_DENIED"] --> R
```

Each source contributes one piece: when runs failed, what changed just before, and the exact error.

**Why the others are wrong:**
- **A** — Cost only.
- **C** — Insufficient.
- **D** — Code only.

Reference: [system-tables.md](../../../01-databricks-fundamentals/observability/system-tables.md) · [Section 8 guide](../domain-8-debugging-and-deploying/README.md)

---

## Question 47

*(Section 2: Data Ingestion & Acquisition (12%))*

Which is a limitation to consider when choosing Lakehouse Federation for a production workload?

A) Query performance and concurrency are bounded by the external source, and each query loads the source
B) Federation copies all data nightly
C) Federation can't apply UC permissions
D) Federation only works with Delta

**Correct Answer: A**

**Why correct:** Federation queries the source live, so it inherits source limits.

**Why the others are wrong:**
- **B** — No copying.
- **C** — UC permissions apply.
- **D** — It targets external engines.

Reference: [sharing-federation-and-clean-rooms.md](../../../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 48

*(Section 3: Data Manipulation (12%))*

A data contract allows up to 0.1% rows with missing optional fields but zero rows with invalid IDs. How should enforcement be designed in a pipeline?

A) Fail on invalid IDs (FAIL UPDATE), warn on optional fields, and alert when the warn-violation rate exceeds 0.1% using event log metrics
B) Fail on both
C) Drop rows for both
D) Warn on both

**Correct Answer: A**

**Why correct:** Different severities map to different actions plus monitoring thresholds.

**Why the others are wrong:**
- **B** — Failing on optional fields is too strict.
- **C** — Dropping invalid IDs hides contract breaches.
- **D** — Warn on IDs violates the contract.

Reference: [data-quality-expectations.md](../../../01-databricks-fundamentals/pipelines/data-quality-expectations.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 49

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

Two jobs must run in sequence, but are owned by different teams with separate deployment cycles. Which approach preserves ownership boundaries while ensuring order?

A) Merge both jobs into one owned by Team A
B) Ask Team A to email Team B
C) Team A's job ends with a Run Job task triggering Team B's job (or Team B uses a table update trigger on A's output)
D) Schedule B 2 hours after A

**Correct Answer: C**

**Why correct:** Run Job tasks or data-driven triggers chain jobs without merging ownership.

```mermaid
flowchart LR
  subgraph A["Team A job"]
    a1[ingest] --> a2[publish]
  end
  subgraph B["Team B job"]
    b1[consume] --> b2[report]
  end
  a2 -->|"Run Job task OR table update trigger"| b1
```

Each team deploys its own job; the link is either an explicit Run Job task or a data-driven trigger on A's output table.

**Why the others are wrong:**
- **A** — Merging breaks ownership boundaries.
- **B** — Manual.
- **D** — Time gaps are fragile.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 50

*(Section 5: Cost & Performance Optimization (15%))*

A team over-provisioned a classic job cluster with 40 workers for a job that processes 5 GB. What's the most cost-effective change?

A) Move to serverless jobs (or right-size the cluster/autoscaling)
B) Use an all-purpose cluster
C) Enable continuous trigger
D) Add 20 more workers

**Correct Answer: A**

**Why correct:** Right-sizing or serverless avoids paying for idle capacity.

**Why the others are wrong:**
- **B** — More expensive per DBU.
- **C** — Always-on cost.
- **D** — More waste.

Reference: [compute-options.md](../../../01-databricks-fundamentals/platform/compute-options.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 51

*(Section 7: Data Governance (5%))*

A team wants to mark an old revenue table as not recommended and steer users to the new one in search results. What should they do?

A) Delete the new table
B) Mark it as deprecated (and certify the new table), with comments pointing to the replacement
C) Rename both tables to the same name
D) Add a tag 'ok'

**Correct Answer: B**

**Why correct:** Certification/deprecation and comments guide users to trusted assets.

**Why the others are wrong:**
- **A** — Destructive.
- **C** — Impossible and confusing.
- **D** — Not meaningful.

Reference: [lineage-tags-and-discovery.md](../../../01-databricks-fundamentals/unity-catalog/lineage-tags-and-discovery.md) · [Section 7 guide](../domain-7-data-governance/README.md)

---

## Question 52

*(Section 9: Data Modeling (5%))*

An Iceberg table used by multiple engines accumulates thousands of small files from streaming writes. What maintenance is needed?

A) Partition by minute
B) Disable statistics
C) Regular compaction (rewrite data files) to balanced sizes, plus snapshot expiration as appropriate
D) Convert to CSV

**Correct Answer: C**

**Why correct:** Compaction maintains balanced file sizes for performance.

**Why the others are wrong:**
- **A** — Worsens small files.
- **B** — Hurts skipping.
- **D** — Worse format.

Reference: [medallion-and-dimensional-modeling.md](../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [Section 9 guide](../domain-9-data-modeling/README.md)

---

## Question 53

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

Which statement about serverless notebooks/jobs environments is correct?

A) You choose instance types and init scripts
B) You select an environment version and declare dependencies; init scripts and most Spark configs aren't supported
C) Serverless requires Scala
D) Serverless can only run SQL

**Correct Answer: B**

**Why correct:** Serverless uses managed environments with declared dependencies.

**Why the others are wrong:**
- **A** — That's classic compute.
- **C** — Python/SQL are supported.
- **D** — Python notebooks/jobs are supported.

Reference: [compute-options.md](../../../01-databricks-fundamentals/platform/compute-options.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 54

*(Section 6: Ensuring Data Security and Compliance (8%))*

Why must VACUUM retention be considered when committing to delete personal data within 30 days?

A) Retention only applies to external tables
B) Deleted rows remain in older data files until VACUUM removes files older than the retention period; retention plus job cadence must fit within 30 days
C) VACUUM is required to run DELETE
D) VACUUM deletes the Delta log immediately

**Correct Answer: B**

**Why correct:** Physical removal timing depends on retention settings.

**Why the others are wrong:**
- **A** — Applies to Delta tables generally.
- **C** — DELETE runs without VACUUM.
- **D** — VACUUM removes data files, not the log immediately.

Reference: [data-privacy-pii-and-compliance.md](../../../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md) · [Section 6 guide](../domain-6-data-security-and-compliance/README.md)

---

## Question 55

*(Section 4: Monitoring and Alerting (10%))*

Which Jobs UI view reveals overlapping task executions and the critical path in a single run?

A) Timeline view
B) Matrix view
C) Permissions view
D) Tags view

**Correct Answer: A**

**Why correct:** Timeline shows when each task ran within the run.

**Why the others are wrong:**
- **B** — Matrix spans runs.
- **C** — Not timing.
- **D** — Not timing.

Reference: [monitoring-alerts-and-event-logs.md](../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Section 4 guide](../domain-4-monitoring-and-alerting/README.md)

---

## Question 56

*(Section 8: Debugging and Deploying (10%))*

A streaming job's micro-batch duration steadily increases over days while input rate is stable. The Structured Streaming tab shows growing state rows. What is the likely cause?

A) Photon disabled
B) Disk cache misses
C) Unbounded state (missing or too-long watermark for stateful ops) causing state store growth
D) Too many comments on tables

**Correct Answer: C**

**Why correct:** Growing state indicates state isn't being evicted.

```mermaid
flowchart LR
  S["stateful op without watermark"] --> G["state rows grow every batch"] --> L["longer batches, memory pressure"]
  W["add/shorten watermark"] --> E["old state evicted"]
```

Without eviction, state accumulates forever; a watermark lets the engine drop state that can no longer change.

**Why the others are wrong:**
- **A** — Photon doesn't cause state growth.
- **B** — Cache doesn't explain state growth.
- **D** — Unrelated.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 8 guide](../domain-8-debugging-and-deploying/README.md)

---

## Question 57

*(Section 2: Data Ingestion & Acquisition (12%))*

A MySQL CDC connector stopped capturing deletes correctly. Investigation shows `binlog_row_image=MINIMAL`. What should be changed?

A) Set `binlog_row_image=FULL` (with `binlog_format=ROW`) so complete row images are logged
B) Increase gateway compute
C) Disable the binlog
D) Switch to statement-based logging

**Correct Answer: A**

**Why correct:** Full row images ensure CDC captures complete change information.

**Why the others are wrong:**
- **B** — Compute doesn't fix log content.
- **C** — Disables CDC.
- **D** — Statement logging isn't suitable for CDC.

Reference: [lakeflow-connect.md](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 58

*(Section 3: Data Manipulation (12%))*

A query must return customers who placed orders in both January and February. Which SQL is correct and efficient?

A) `SELECT customer_id FROM orders WHERE month IN ('2026-01','2026-02') GROUP BY customer_id HAVING COUNT(DISTINCT month) = 2`
B) `SELECT customer_id FROM orders CROSS JOIN months`
C) `SELECT DISTINCT customer_id FROM orders`
D) `SELECT customer_id FROM orders WHERE month = '2026-01' AND month = '2026-02'`

**Correct Answer: A**

**Why correct:** HAVING COUNT(DISTINCT month)=2 ensures both months are present.

**Why the others are wrong:**
- **B** — Cross join is wrong.
- **C** — Returns all customers.
- **D** — A single row can't have two months.

Reference: [dataframe-api-and-spark-sql.md](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 59

*(Section 5: Cost & Performance Optimization (15%))*

What does `delta.dataSkippingStatsColumns` control?

A) Which columns are vacuumed
B) Which columns have statistics collected for data skipping
C) Which columns are clustered
D) Which columns are masked

**Correct Answer: B**

**Why correct:** It specifies stats collection columns.

**Why the others are wrong:**
- **A** — VACUUM works on files.
- **C** — Clustering is separate.
- **D** — Masking is UC.

Reference: [table-layout-and-optimization.md](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 60

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

Which tool lets developers run unit tests from their IDE or CI against Databricks compute (serverless or cluster) using a local SparkSession API?

A) Databricks Connect
B) dbutils.notebook.run
C) Lakehouse Federation
D) COPY INTO

**Correct Answer: A**

**Why correct:** Databricks Connect lets local code run Spark operations on remote Databricks compute.

**Why the others are wrong:**
- **B** — Runs notebooks within Databricks.
- **C** — Queries external DBs.
- **D** — Loads files.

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
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Liquid clustering** | Delta's way of physically grouping rows with similar key values, adjustable at any time. | Lets queries skip files that can't match a filter — replaces partitioning and Z-ORDER for most tables. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Kafka / Kinesis** | Message streaming services that carry real-time events. | Common streaming sources for Structured Streaming. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
<!-- terms:end -->
