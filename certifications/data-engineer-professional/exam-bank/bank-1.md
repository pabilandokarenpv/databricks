# Professional Exam Bank 1 — Study-Mode Practice Exam (60 Questions)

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

Sections are interleaved like the real exam. This bank contains **14 explained diagrams**. All scenarios are distinct from the other banks, the full mock exams, and the domain practice sets.

---

## Question 1

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

An e-commerce team's bundle contains a job, a pipeline, and a shared library. They want PRs to fail fast on broken code and config, and merges to deploy automatically to staging and then production. Which CI/CD design fits?

A) Developers deploy from laptops after merging
B) PR: `bundle deploy -t prod`
C) No tests; deploy weekly by hand
D) PR: run pytest + `bundle validate -t staging`; merge: `bundle deploy -t staging`, run integration-test job, then `bundle deploy -t prod` as a service principal

**Correct Answer: D**

**Why correct:** Validation gates on PRs and staged automated deployments ensure only tested code reaches prod.

```mermaid
flowchart LR
  PR["Pull request"] --> T["pytest + bundle validate"]
  T --> M["Merge to main"] --> S["deploy -t staging"] --> I["integration tests job"] --> P["deploy -t prod (SP, OAuth M2M)"]
```

Each gate must pass before the next stage; production deploys are automated under a non-human identity, making releases repeatable and auditable.

**Why the others are wrong:**
- **A** — Manual laptop deploys are unaudited and inconsistent.
- **B** — Deploying unreviewed PRs to prod is dangerous.
- **C** — Manual, untested releases are risky.

Reference: [declarative-automation-bundles.md](../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 2

*(Section 5: Cost & Performance Optimization (15%))*

Which combination best fits a CDC target table that receives frequent MERGE upserts by `customer_id` and serves lookups by `customer_id`?

A) Liquid clustering on `customer_id` plus deletion vectors
B) ZORDER by every column
C) Partition by customer_id
D) No statistics

**Correct Answer: A**

**Why correct:** Clustering narrows files touched by MERGE and lookups; DVs reduce rewrites.

```mermaid
flowchart LR
  M["MERGE by customer_id"] --> LC["Liquid clustering:<br/>few files touched"] --> DV["Deletion vectors:<br/>mark rows, no full rewrite"]
  Q["Lookup WHERE customer_id=…"] --> LC
```

Clustering on the key limits which files a MERGE or lookup must read; deletion vectors avoid rewriting the files that are touched.

**Why the others are wrong:**
- **B** — ZORDER on everything is ineffective and manual.
- **C** — High-cardinality partitions create tiny files.
- **D** — Stats are essential for skipping.

Reference: [table-layout-and-optimization.md](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 3

*(Section 2: Data Ingestion & Acquisition (12%))*

A Kafka topic has 48 partitions. After a deploy, the ingestion stream must not reprocess old messages but should continue from where it left off. What determines the restart position?

A) `startingOffsets='earliest'` on every restart
B) The Delta table's latest version
C) The offsets stored in the stream's checkpoint; `startingOffsets` applies only to a brand-new checkpoint
D) The consumer group committed offsets in Kafka

**Correct Answer: C**

**Why correct:** Structured Streaming tracks Kafka offsets in its checkpoint; startingOffsets is used only initially.

```mermaid
flowchart LR
  K[[Kafka partitions 0..47]] --> Q[Stream]
  Q <--> CK[("Checkpoint: offsets per partition")]
  Q --> D[("Delta bronze")]
  R["restart"] -.->|"resume from checkpoint offsets"| Q
```

On restart the query reads its last committed offsets from the checkpoint and continues; Kafka consumer-group commits aren't the source of truth.

**Why the others are wrong:**
- **A** — That reprocesses everything.
- **B** — Table versions don't encode Kafka offsets.
- **D** — Spark manages offsets itself in the checkpoint.

Reference: [lakeflow-connect.md](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 4

*(Section 3: Data Manipulation (12%))*

Which SQL sessionizes clickstream by starting a new session after 30 minutes of inactivity per user?

A) Compute a new-session flag with `lag(ts)` over `PARTITION BY user_id ORDER BY ts` when the gap exceeds 30 minutes, then a running `SUM(flag)` over the same window as session number
B) A cross join of users and sessions
C) row_number() over ORDER BY ts
D) GROUP BY user_id, date_trunc('hour', ts)

**Correct Answer: A**

**Why correct:** Lag finds gaps; cumulative sum of the new-session flag assigns session IDs.

```mermaid
flowchart LR
  A["10:00 flag 1 → s1"] --> B["10:10 flag 0 → s1"] --> C["11:05 flag 1 (gap 55m) → s2"] --> D["11:20 flag 0 → s2"]
```

A gap over 30 minutes sets flag=1; the running sum turns flags into incrementing session numbers per user.

**Why the others are wrong:**
- **B** — Meaningless here.
- **C** — No partition and no gap logic.
- **D** — Hourly buckets split or merge sessions incorrectly.

Reference: [dataframe-api-and-spark-sql.md](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 5

*(Section 4: Monitoring and Alerting (10%))*

A FinOps analyst must attribute serverless spend to teams. Jobs and pipelines are tagged with `team`. Which approach works?

A) Count job runs
B) Aggregate `system.billing.usage` by `custom_tags['team']` (and join list prices for USD)
C) Read cluster event logs
D) Ask each team for estimates

**Correct Answer: B**

**Why correct:** Billing usage records include custom tags for attribution.

```mermaid
flowchart LR
  J["Jobs/pipelines tagged team=growth"] --> U[("system.billing.usage<br/>custom_tags")]
  U --> A["SUM(usage_quantity × price)<br/>GROUP BY team"] --> D[FinOps dashboard]
```

Tags flow into usage records, so a simple aggregation produces per-team cost.

**Why the others are wrong:**
- **A** — Run counts aren't cost.
- **C** — Event logs don't carry billing.
- **D** — Estimates aren't data.

Reference: [system-tables.md](../../../01-databricks-fundamentals/observability/system-tables.md) · [Section 4 guide](../domain-4-monitoring-and-alerting/README.md)

---

## Question 6

*(Section 8: Debugging and Deploying (10%))*

An executor repeatedly dies during a stage; Spark UI shows one task with 30× more shuffle read than others before failure. What's the diagnosis?

A) Init script failure
B) Skew causing a single oversized partition to OOM the executor
C) Bundle validation error
D) Driver OOM

**Correct Answer: B**

**Why correct:** Disproportionate shuffle read on one task indicates skew leading to OOM.

```mermaid
flowchart LR
  S["stage tasks"] --> N["199 tasks: ~1 GB"]
  S --> H["1 task: 30 GB ⚠️"] --> X["executor OOM / lost"]
```

Executor loss correlated with an outlier partition points to skew, not insufficient overall cluster size.

**Why the others are wrong:**
- **A** — Startup succeeded.
- **C** — Not a deploy issue.
- **D** — Driver isn't failing.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 8 guide](../domain-8-debugging-and-deploying/README.md)

---

## Question 7

*(Section 6: Ensuring Data Security and Compliance (8%))*

A developer group needs to attach notebooks to a shared classic cluster and restart it when it hangs, but must not change its configuration. Which permission fits?

A) CAN MANAGE
B) Workspace admin
C) CAN RESTART (includes attach) on the cluster
D) CAN ATTACH TO only

**Correct Answer: C**

**Why correct:** CAN RESTART allows attaching and restarting without editing configuration.

**Why the others are wrong:**
- **A** — Allows configuration edits.
- **B** — Over-privileged.
- **D** — Can't restart.

Reference: [privileges-and-access-control.md](../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 6 guide](../domain-6-data-security-and-compliance/README.md)

---

## Question 8

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

After upgrading the environment version of a serverless job, a pinned library now fails to import due to a conflict with a pre-installed package in the new environment. What's the most appropriate approach?

A) Install with init scripts
B) Remove all pins so pip chooses latest
C) Pin the library to a version compatible with the new environment (or keep the previous environment version until compatible), tested in CI before rollout
D) Ignore and retry

**Correct Answer: C**

**Why correct:** Environment versions include specific base packages; dependencies must be compatible and validated.

**Why the others are wrong:**
- **A** — Serverless doesn't support init scripts.
- **B** — Unpinned latest may break unpredictably.
- **D** — Retries won't fix conflicts.

Reference: [testing-and-dependencies.md](../../../01-databricks-fundamentals/devops/testing-and-dependencies.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 9

*(Section 5: Cost & Performance Optimization (15%))*

A team still schedules weekly `OPTIMIZE` and daily `VACUUM` on UC managed tables after enabling predictive optimization. What should they do?

A) Convert tables to external
B) Disable predictive optimization
C) Remove the manual schedules (predictive optimization handles maintenance) and verify via the operations history system table
D) Keep both to be safe

**Correct Answer: C**

**Why correct:** Duplicated maintenance wastes compute; PO automates it with observability.

```mermaid
flowchart LR
  M["manual OPTIMIZE/VACUUM jobs"] -.->|"remove"| X["❌ duplicate work"]
  PO["predictive optimization"] --> H[("operations history system table")]
```

Once predictive optimization is on, manual maintenance only adds cost; verify its work in the history table.

**Why the others are wrong:**
- **A** — Loses PO eligibility.
- **B** — Loses automation.
- **D** — Redundant compute.

Reference: [table-layout-and-optimization.md](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 10

*(Section 7: Data Governance (5%))*

A data catalog initiative wants every gold table to state its owner team, refresh cadence, and grain. What's the most effective Unity Catalog practice?

A) Put details in table names
B) Write a wiki page only
C) Standardize table COMMENTs for description/grain/cadence and tags (e.g., `owner_team`, `tier`) applied via CI/bundles
D) Email the details quarterly

**Correct Answer: C**

**Why correct:** Metadata in UC is searchable and stays with the data; automating it ensures consistency.

**Why the others are wrong:**
- **A** — Names become unwieldy.
- **B** — Wikis drift from data.
- **D** — Not discoverable.

Reference: [lineage-tags-and-discovery.md](../../../01-databricks-fundamentals/unity-catalog/lineage-tags-and-discovery.md) · [Section 7 guide](../domain-7-data-governance/README.md)

---

## Question 11

*(Section 9: Data Modeling (5%))*

A team is designing a gold model for sales analytics consumed by Genie and dashboards. Which architecture is most appropriate?

A) Star schema (facts + dimensions) with MV-based aggregate facts and a UC metric view defining governed measures
B) Per-dashboard copies of data
C) Only bronze tables
D) One huge JSON VARIANT table

**Correct Answer: A**

**Why correct:** Dimensional models plus metric views provide performance and consistent semantics.

```mermaid
flowchart LR
  F["fact_sales (MV, daily grain)"] --> MVW["metric view: Revenue, AOV, Margin"]
  D1[dim_store] --> MVW
  D2[dim_product] --> MVW
  MVW --> G[Genie] & B[Dashboards]
```

Facts and dimensions provide structure; the metric view gives one definition of each KPI to every consumer.

**Why the others are wrong:**
- **B** — Copies diverge.
- **C** — Raw data isn't consumable.
- **D** — Unstructured for BI.

Reference: [medallion-and-dimensional-modeling.md](../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [Section 9 guide](../domain-9-data-modeling/README.md)

---

## Question 12

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A team must apply a proprietary scoring function written in Python to 3 billion rows. It uses numpy vector operations and has no expensive initialization. Which choice performs best?

A) A scalar pandas UDF (Series → Series) using vectorized numpy operations
B) Collect to the driver and use numpy
C) A row-at-a-time Python UDF
D) A SQL UDF

**Correct Answer: A**

**Why correct:** Pandas UDFs exchange Arrow batches and exploit numpy vectorization, far faster than per-row Python.

```mermaid
flowchart LR
  E["Engine (JVM/Photon)"] -->|"Arrow batch (10k rows)"| P["pandas UDF<br/>numpy vectorized"] -->|"Arrow batch"| E
  E -.->|"1 row at a time"| R["Python UDF (slow)"]
```

Batch transfer amortizes serialization and lets numpy operate on whole arrays, while row-at-a-time UDFs pay overhead per row.

**Why the others are wrong:**
- **B** — Driver can't hold 3B rows.
- **C** — Per-row overhead dominates.
- **D** — SQL can't run the Python function.

Reference: [udfs-and-functions.md](../../../01-databricks-fundamentals/spark/udfs-and-functions.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 13

*(Section 2: Data Ingestion & Acquisition (12%))*

A source delivers both CSV and JSON files into the same folder. The team needs separate bronze tables. What's the cleanest Auto Loader approach?

A) One stream with format 'json' for both
B) COPY INTO without patterns
C) One stream with `cloudFiles.format='auto'`
D) Two Auto Loader streams with path glob filters (e.g., `pathGlobFilter='*.csv'` / `'*.json'`) and different formats and checkpoints

**Correct Answer: D**

**Why correct:** Separate streams filter by extension with the correct format and independent checkpoints.

**Why the others are wrong:**
- **A** — CSV can't be parsed as JSON.
- **B** — Without patterns both formats would be loaded together.
- **C** — Not a valid format.

Reference: [auto-loader.md](../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 14

*(Section 3: Data Manipulation (12%))*

Which join strategy should be preferred when joining a 50 GB table to a 60 MB lookup on a cluster with ample memory, and how can it be enforced?

A) Shuffle hash join via repartition on both sides
B) Sort-merge join via `/*+ MERGE */`
C) Broadcast hash join via `/*+ BROADCAST(lookup) */` or `F.broadcast(lookup)`
D) Cross join

**Correct Answer: C**

**Why correct:** Broadcasting the small side avoids shuffling the larger one.

**Why the others are wrong:**
- **A** — Repartitioning still shuffles.
- **B** — Sort-merge shuffles both sides.
- **D** — Cross join is wrong.

Reference: [dataframe-api-and-spark-sql.md](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 15

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

Which statement about Unity Catalog Python functions (`LANGUAGE PYTHON`) is correct?

A) They are governed UC objects callable from SQL (including SQL warehouses), executing Python in an isolated environment
B) They don't support EXECUTE grants
C) They can only be called from notebooks in the session that created them
D) They're identical to `spark.udf.register`

**Correct Answer: A**

**Why correct:** UC Python functions are catalog-registered, permissioned, and usable from SQL compute.

**Why the others are wrong:**
- **B** — EXECUTE grants apply.
- **C** — That's session UDFs.
- **D** — Session registration isn't governed or persistent.

Reference: [udfs-and-functions.md](../../../01-databricks-fundamentals/spark/udfs-and-functions.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 16

*(Section 4: Monitoring and Alerting (10%))*

Security wants to know which users read a sensitive table in the last 7 days. Which source and filter is appropriate?

A) `system.billing.usage`
B) Pipeline event log
C) `system.access.table_lineage` only
D) `system.access.audit` filtered to Unity Catalog table access actions for that table

**Correct Answer: D**

**Why correct:** Audit logs record access events with user identity.

**Why the others are wrong:**
- **A** — Billing isn't access.
- **B** — Event logs are pipeline-specific.
- **C** — Lineage shows data flows from queries, but audit is the authoritative access log for user reads.

Reference: [system-tables.md](../../../01-databricks-fundamentals/observability/system-tables.md) · [Section 4 guide](../domain-4-monitoring-and-alerting/README.md)

---

## Question 17

*(Section 8: Debugging and Deploying (10%))*

A run failed in task `load` because a downstream table was locked by a concurrent writer. After the conflict clears, which action minimizes recompute?

A) Repair run of `load` (and its dependents)
B) Re-run the whole job
C) Wait for the next scheduled run
D) Create a new job

**Correct Answer: A**

**Why correct:** Repair re-executes only failed/affected tasks.

**Why the others are wrong:**
- **B** — Wasteful.
- **C** — Delays recovery.
- **D** — Unnecessary.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 8 guide](../domain-8-debugging-and-deploying/README.md)

---

## Question 18

*(Section 5: Cost & Performance Optimization (15%))*

A data scientist repeatedly reads the same 80 GB feature table on a classic cluster for iterative experiments. Which instance choice maximizes disk cache benefit?

A) Instance types with fast local SSDs (storage-optimized/disk-cache-enabled)
B) Smallest instances without local disks
C) GPU instances only
D) Spot instances only

**Correct Answer: A**

**Why correct:** The disk cache uses local SSDs; instances with ample SSD help.

**Why the others are wrong:**
- **B** — No SSD means no disk cache.
- **C** — GPUs don't imply SSD cache.
- **D** — Spot affects price, not cache.

Reference: [table-layout-and-optimization.md](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 19

*(Section 6: Ensuring Data Security and Compliance (8%))*

An ABAC policy masks `pii` columns for all users except `pii_readers`. The ETL service principal transforming bronze to silver receives masked values, corrupting silver. What's the right fix?

A) Give analysts pii_readers
B) Exempt the ETL service principal (add it to the EXCEPT list or an exempt group) so it reads unmasked data while analysts remain masked
C) Remove the policy
D) Disable masks on silver

**Correct Answer: B**

**Why correct:** Policies must account for pipeline identities that legitimately need raw data.

```mermaid
flowchart LR
  P["ABAC mask policy<br/>TO all users EXCEPT pii_readers, etl_sp"] --> B[("bronze pii cols")]
  E[etl_sp] -->|unmasked| B
  A[analyst] -->|masked| B
```

Exempting the ETL identity preserves data correctness for processing while still masking for human consumers.

**Why the others are wrong:**
- **A** — Over-exposes PII.
- **C** — Removes protection for everyone.
- **D** — Silver may still contain PII needing masks.

Reference: [row-filters-column-masks-and-abac.md](../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [Section 6 guide](../domain-6-data-security-and-compliance/README.md)

---

## Question 20

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A team wants a single streaming table `all_orders` fed by three regional bronze streams, plus a one-time backfill from a historical table, without union rewrites when adding regions. Which pipeline feature fits?

A) Three separate tables queried with a view
B) A foreachBatch job
C) Multiple append flows (`CREATE FLOW ... INSERT INTO all_orders`) including an `INSERT INTO ONCE` backfill flow
D) A materialized view with UNION ALL recomputed daily

**Correct Answer: C**

**Why correct:** Append flows let multiple sources write incrementally to one streaming table; ONCE flows handle backfills.

```mermaid
flowchart LR
  US[("us_orders")] -->|flow_us| T[("all_orders ST")]
  EU[("eu_orders")] -->|flow_eu| T
  AP[("apac_orders")] -->|flow_apac| T
  H[("history_2024")] -->|"flow_backfill (ONCE)"| T
```

Each flow maintains its own checkpoint; adding a region is adding a flow, not rewriting a union. The backfill flow runs once.

**Why the others are wrong:**
- **A** — Doesn't produce a single incremental table.
- **B** — More code and manual checkpoint management.
- **D** — Full recomputation is wasteful.

Reference: [lakeflow-declarative-pipelines.md](../../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 21

*(Section 2: Data Ingestion & Acquisition (12%))*

Lakeflow Connect lands an SQL Server table into UC. Downstream, analysts need SCD Type 2 history of customer address changes. Which approach is lowest effort?

A) Snapshot the table daily with CTAS
B) Compute history in dashboards
C) Configure the managed connector's destination with SCD Type 2 history tracking (or apply AUTO CDC SCD2 downstream on the CDC feed)
D) Ask DBAs to add history tables in SQL Server

**Correct Answer: C**

**Why correct:** Managed connectors and AUTO CDC both support SCD2 history without hand-written logic.

**Why the others are wrong:**
- **A** — Daily snapshots miss intra-day changes and duplicate data.
- **B** — Dashboards aren't a data layer.
- **D** — Pushes work to the source system.

Reference: [auto-cdc-and-scd.md](../../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 22

*(Section 3: Data Manipulation (12%))*

A VARIANT column holds an `attributes` object with arbitrary keys per product. Analysts need one row per key/value pair. Which function fits?

A) `variant_explode(v:attributes)` in a LATERAL clause
B) `explode(v)` on the VARIANT directly as an array
C) `split(v, ':')`
D) `flatten(v)`

**Correct Answer: A**

**Why correct:** variant_explode expands VARIANT objects/arrays into rows with key/position and value.

**Why the others are wrong:**
- **B** — explode expects ARRAY/MAP types.
- **C** — String splitting doesn't apply.
- **D** — flatten is for nested arrays.

Reference: [semi-structured-variant-and-ai-functions.md](../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 23

*(Section 5: Cost & Performance Optimization (15%))*

Which option allows a recipient to stream CDF from a shared table?

A) Share via D2O without history
B) Use Lakehouse Federation
C) Share the table WITH HISTORY (CDF enabled at source)
D) Share a materialized view

**Correct Answer: C**

**Why correct:** History sharing exposes versions needed for CDF/streaming.

**Why the others are wrong:**
- **A** — No history means no CDF.
- **B** — Federation isn't sharing.
- **D** — MVs don't provide CDF this way.

Reference: [change-data-feed-and-uniform.md](../../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 24

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

An aggregate over a fact stream joined with a frequently updated dimension must always reflect current dimension attributes for all rows. A streaming table implementation shows stale attributes for older rows. Why, and what's the fix?

A) Photon is disabled
B) Watermarks are missing; add them
C) The checkpoint is corrupted; delete it
D) Stream-static joins enrich each row with the dimension version at processing time; use a materialized view to recompute with current dimension values

**Correct Answer: D**

**Why correct:** Streaming tables don't revisit old rows; MVs recompute against current sources.

**Why the others are wrong:**
- **A** — Photon doesn't change semantics.
- **B** — Watermarks bound lateness, not dimension refresh.
- **C** — Deleting checkpoints reprocesses but doesn't keep it current.

Reference: [lakeflow-declarative-pipelines.md](../../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 25

*(Section 4: Monitoring and Alerting (10%))*

A monitoring script must list the last 20 runs of a job and print any failure messages. Which SDK call fits?

A) `w.clusters.list()`
B) `w.pipelines.create()`
C) `w.jobs.list_runs(job_id=..., limit=20)` and inspect `run.state.result_state`/`state_message`
D) `w.workspace.import_()`

**Correct Answer: C**

**Why correct:** list_runs returns run objects with states and messages.

**Why the others are wrong:**
- **A** — Clusters API doesn't list job runs.
- **B** — Creating pipelines is unrelated.
- **D** — Importing files is unrelated.

Reference: [cli-sdk-rest-api.md](../../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md) · [Section 4 guide](../domain-4-monitoring-and-alerting/README.md)

---

## Question 26

*(Section 8: Debugging and Deploying (10%))*

A team accidentally deleted a production job created by a bundle. How should they restore it?

A) Restore from Delta time travel
B) Recreate it by hand in the UI
C) Ask support to undelete
D) Re-run `databricks bundle deploy -t prod`, which recreates missing resources from the configuration

**Correct Answer: D**

**Why correct:** Bundles declare desired state; deploy reconciles and recreates resources.

**Why the others are wrong:**
- **A** — Jobs aren't Delta tables.
- **B** — Manual recreation drifts from code.
- **C** — Unnecessary.

Reference: [declarative-automation-bundles.md](../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 8 guide](../domain-8-debugging-and-deploying/README.md)

---

## Question 27

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

AUTO CDC SCD Type 2 must not create a new history row when only `last_seen_at` changes, but must for `tier` or `address` changes. Which clause achieves this?

A) `SEQUENCE BY last_seen_at`
B) `COLUMNS * EXCEPT (last_seen_at)`
C) `TRACK HISTORY ON * EXCEPT (last_seen_at)`
D) `IGNORE NULL UPDATES`

**Correct Answer: C**

**Why correct:** TRACK HISTORY ON selects which column changes produce new SCD2 versions.

**Why the others are wrong:**
- **A** — Sequencing by a changing attribute would be wrong.
- **B** — That removes the column from the target entirely.
- **D** — That controls null handling in updates.

Reference: [auto-cdc-and-scd.md](../../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 28

*(Section 2: Data Ingestion & Acquisition (12%))*

A provider must revoke a partner's access to shared data immediately. What's the fastest action?

A) Revoke the recipient's SELECT on the share (or drop the recipient / rotate its token)
B) Ask the partner to stop querying
C) Change the table's comment
D) Delete the source table

**Correct Answer: A**

**Why correct:** Access is controlled by share grants and recipient credentials.

**Why the others are wrong:**
- **B** — Not enforceable.
- **C** — Comments don't control access.
- **D** — Destructive and unnecessary.

Reference: [sharing-federation-and-clean-rooms.md](../../../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 29

*(Section 3: Data Manipulation (12%))*

Which is a recommended practice when using AI functions such as `ai_query` in production pipelines?

A) Use deterministic settings (e.g., temperature 0) and structured output formats, process each row once (streaming tables), and monitor cost/errors
B) Use free-form prompts without validation
C) Re-run inference on all history in every refresh
D) Call AI functions from the driver in a Python loop

**Correct Answer: A**

**Why correct:** Determinism, structured outputs, incremental processing, and monitoring make AI enrichment reliable and cost-efficient.

**Why the others are wrong:**
- **B** — Hard to parse and validate.
- **C** — Wasteful.
- **D** — Loses parallelism and governance.

Reference: [semi-structured-variant-and-ai-functions.md](../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 30

*(Section 5: Cost & Performance Optimization (15%))*

A team uses CDF to propagate silver deletes to gold. After a VACUUM with default retention, a lagging downstream job fails reading old versions. Why?

A) CDF is disabled by VACUUM
B) Gold was partitioned
C) Change data files older than the retention period were removed, so the job can't read versions it hadn't processed; keep downstream lag within retention or increase retention
D) VACUUM converts tables to external

**Correct Answer: C**

**Why correct:** CDF reads rely on files retained per VACUUM settings.

**Why the others are wrong:**
- **A** — VACUUM doesn't disable CDF.
- **B** — Unrelated.
- **D** — Not true.

Reference: [change-data-feed-and-uniform.md](../../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 31

*(Section 6: Ensuring Data Security and Compliance (8%))*

Which pairing correctly matches technique to GDPR status?

A) Encryption → anonymous
B) Hashing → anonymous
C) Salted hashing → pseudonymized (still personal data); robust generalization/aggregation → can be anonymous
D) Tokenization → anonymous

**Correct Answer: C**

**Why correct:** Reversible or linkable techniques remain personal data; irreversible aggregation/generalization can achieve anonymity.

```mermaid
flowchart LR
  H["salted hash"] --> P["pseudonymous → personal data"]
  T["token / encryption"] --> P
  G["robust generalization / aggregation"] --> A["can be anonymous"]
```

If data can be linked back to a person (with a salt, vault, or key), it remains personal data.

**Why the others are wrong:**
- **A** — Reversible with the key.
- **B** — Linkable pseudonyms remain personal data.
- **D** — Reversible with the vault.

Reference: [data-privacy-pii-and-compliance.md](../../../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md) · [Section 6 guide](../domain-6-data-security-and-compliance/README.md)

---

## Question 32

*(Section 7: Data Governance (5%))*

A schema-level `USE SCHEMA, SELECT` grant to `analysts` exists. A sensitive table must be excluded for analysts. What's the correct approach?

A) Move the sensitive table to a separate schema (or apply ABAC/DENY policies), since a table-level REVOKE can't override the inherited grant
B) Add a comment saying 'restricted'
C) Rename the table
D) REVOKE SELECT on the table from analysts

**Correct Answer: A**

**Why correct:** Inherited privileges can't be carved out with table-level revokes.

**Why the others are wrong:**
- **B** — Comments don't enforce access.
- **C** — Renaming doesn't change access.
- **D** — No direct grant exists to revoke.

Reference: [privileges-and-access-control.md](../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 7 guide](../domain-7-data-governance/README.md)

---

## Question 33

*(Section 9: Data Modeling (5%))*

Which partitioning choice aligns with the grain of a daily snapshot fact table (one row per account per day) that is 200 TB?

A) Partition by `snapshot_ts` to the second
B) Partition by `snapshot_date` (if partitioning at all) and cluster by `account_id`
C) Partition by a hash of all columns
D) Partition by `account_id`

**Correct Answer: B**

**Why correct:** Coarse time partitions align with the grain; clustering handles account lookups.

**Why the others are wrong:**
- **A** — Too fine-grained.
- **C** — Meaningless for pruning.
- **D** — High-cardinality partitions.

Reference: [medallion-and-dimensional-modeling.md](../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [Section 9 guide](../domain-9-data-modeling/README.md)

---

## Question 34

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A CDC feed sends partial updates where unchanged columns arrive as NULL. Applying them with AUTO CDC SCD1 overwrites good values with NULLs. Which option fixes this?

A) `IGNORE NULL UPDATES`
B) `STORED AS SCD TYPE 2`
C) `APPLY AS TRUNCATE WHEN ...`
D) `TRACK HISTORY ON *`

**Correct Answer: A**

**Why correct:** IGNORE NULL UPDATES retains existing values when the incoming update has NULLs for those columns.

**Why the others are wrong:**
- **B** — SCD2 still applies NULLs to new versions.
- **C** — Truncate handling is unrelated.
- **D** — History tracking is for SCD2 version creation.

Reference: [auto-cdc-and-scd.md](../../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 35

*(Section 4: Monitoring and Alerting (10%))*

A pipeline team wants alerts when any expectation's failure rate exceeds 1% per update. What's a robust implementation?

A) Use cluster logs
B) Use Git hooks
C) Check the UI manually each morning
D) Publish the event log to a table, compute failure rates from expectation metrics per update, and create a Lakehouse alert on that query

**Correct Answer: D**

**Why correct:** Event-log-derived metrics plus alerts automate quality monitoring.

**Why the others are wrong:**
- **A** — Cluster logs don't expose expectation metrics conveniently.
- **B** — Unrelated.
- **C** — Manual checks aren't reliable.

Reference: [monitoring-alerts-and-event-logs.md](../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Section 4 guide](../domain-4-monitoring-and-alerting/README.md)

---

## Question 36

*(Section 8: Debugging and Deploying (10%))*

Which practice prevents unreviewed code from running in production when jobs use Git folders?

A) Allow all users CAN MANAGE on the production folder
B) Only CI updates the production Git folder after PR approval; restrict write access to that folder
C) Run production from developer branches
D) Disable branch protection

**Correct Answer: B**

**Why correct:** Controlled updates through CI enforce review.

**Why the others are wrong:**
- **A** — Allows unreviewed edits.
- **C** — Unreviewed code.
- **D** — Weakens review.

Reference: [git-folders.md](../../../01-databricks-fundamentals/devops/git-folders.md) · [Section 8 guide](../domain-8-debugging-and-deploying/README.md)

---

## Question 37

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A team must join an `impressions` stream with a `clicks` stream to attribute clicks within 1 hour of an impression, while bounding state. Which design is correct?

A) Complete output mode
B) No watermarks; rely on checkpoints
C) A stream-static join to clicks
D) Watermarks on both streams and a join condition constraining `click_ts` between `impression_ts` and `impression_ts + 1 hour`

**Correct Answer: D**

**Why correct:** Stream-stream joins need watermarks plus time-range conditions to know when state can be dropped.

```mermaid
sequenceDiagram
  participant I as impressions (wm 2h)
  participant J as join state
  participant C as clicks (wm 3h)
  I->>J: imp@10:00 buffered
  C->>J: click@10:20 → match ✅
  Note over J: once watermark passes 11:00+delay,<br/>imp@10:00 state is dropped
```

The time-range condition plus watermarks tell the engine how long to keep each impression buffered waiting for clicks; afterward, state is cleaned.

**Why the others are wrong:**
- **A** — Output mode doesn't bound join state.
- **B** — Without watermarks, state grows unbounded.
- **C** — Clicks are a stream, not static.

Reference: [structured-streaming.md](../../../01-databricks-fundamentals/streaming/structured-streaming.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 38

*(Section 5: Cost & Performance Optimization (15%))*

A query profile shows a large Exchange before an aggregation on `(country, product_id)` and a long tail on one task for `country='PH'`. What is the issue and fix?

A) Missing broadcast; add a hint
B) Skew on the aggregation key; use salting/two-stage aggregation or AQE skew handling
C) Disk cache misses; restart warehouse
D) Too much pruning; disable stats

**Correct Answer: B**

**Why correct:** A long tail on a specific key indicates skew.

**Why the others are wrong:**
- **A** — There's no join.
- **C** — Caching isn't the issue.
- **D** — Pruning is beneficial.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 39

*(Section 2: Data Ingestion & Acquisition (12%))*

A Clean Room collaborator wants to see raw rows from the other party's table. What does the clean room model allow?

A) Write access to the other party's tables
B) Only outputs of approved notebooks/queries designated for output; raw data from other collaborators isn't directly visible
C) Export of all data to CSV
D) Full read access to all collaborators' tables

**Correct Answer: B**

**Why correct:** Clean rooms restrict outputs to approved computations.

**Why the others are wrong:**
- **A** — No write access.
- **C** — Exports of raw data aren't allowed.
- **D** — That defeats the purpose.

Reference: [sharing-federation-and-clean-rooms.md](../../../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 40

*(Section 3: Data Manipulation (12%))*

A team wants to extract text from thousands of scanned PDF invoices in a volume using a built-in AI function. Which is most appropriate?

A) Read files with `read_files(..., format => 'binaryFile')` and apply `ai_parse_document(content)`
B) `COPY INTO ... FILEFORMAT = CSV`
C) `ai_classify(path, array('invoice'))`
D) `from_json(content)`

**Correct Answer: A**

**Why correct:** ai_parse_document extracts structured content from documents provided as binary.

**Why the others are wrong:**
- **B** — PDFs aren't CSV.
- **C** — Classifying paths doesn't extract text.
- **D** — Binary PDFs aren't JSON.

Reference: [semi-structured-variant-and-ai-functions.md](../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 41

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A foreachBatch writer MERGEs into Delta and also inserts audit rows into an external Postgres table. After a failure, a batch is replayed and audit rows are duplicated. How should this be fixed?

A) Increase trigger interval
B) Make the external write idempotent using `batch_id` (e.g., upsert keyed by batch_id or record keys) so replays don't duplicate
C) Disable checkpoints
D) Use complete output mode

**Correct Answer: B**

**Why correct:** foreachBatch provides at-least-once to arbitrary sinks; idempotency keyed by batch_id makes replays safe.

**Why the others are wrong:**
- **A** — Interval doesn't prevent replays.
- **C** — Disabling checkpoints breaks recovery.
- **D** — Output mode doesn't fix side effects.

Reference: [structured-streaming.md](../../../01-databricks-fundamentals/streaming/structured-streaming.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 42

*(Section 6: Ensuring Data Security and Compliance (8%))*

A streaming bronze table ingests support emails containing free-text PII. Which approach ensures silver never contains raw emails or phone numbers, even when formats vary?

A) Mask only in the BI tool
B) Apply `ai_mask` (or robust regex) in the streaming silver transform, plus expectations that drop/quarantine rows still matching PII patterns
C) Weekly batch cleanup
D) Rely on users not to query PII

**Correct Answer: B**

**Why correct:** In-flight redaction plus validation enforces PII-free silver continuously.

**Why the others are wrong:**
- **A** — BI masking leaves data exposed.
- **C** — Exposure window.
- **D** — Not a control.

Reference: [data-privacy-pii-and-compliance.md](../../../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md) · [Section 6 guide](../domain-6-data-security-and-compliance/README.md)

---

## Question 43

*(Section 5: Cost & Performance Optimization (15%))*

Which query profile metric indicates that predicate pushdown and data skipping worked well for a scan?

A) Large Exchange size
B) High spill
C) A SortMergeJoin
D) A high ratio of files/bytes pruned relative to total

**Correct Answer: D**

**Why correct:** Pruning metrics directly reflect skipping effectiveness.

**Why the others are wrong:**
- **A** — Exchange is shuffle.
- **B** — Spill is memory pressure.
- **C** — Join type is unrelated.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 44

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A job must refresh 30 country-specific gold tables in parallel (max 6 concurrently) after a shared silver pipeline, then publish only if all succeeded. One country fails intermittently. Which design gives the best operability?

A) 30 separate jobs triggered on schedule
B) Pipeline task → For each over the country list (concurrency 6) → publish task with ALL_SUCCESS; use repair to re-run only failed iterations
C) Run Job tasks for each country with ALL_DONE
D) One notebook looping over countries

**Correct Answer: B**

**Why correct:** For each gives per-country iterations with concurrency, and repair can target failures.

**Why the others are wrong:**
- **A** — Scheduling 30 jobs loses dependency gating.
- **C** — ALL_DONE would publish even after failures.
- **D** — No per-iteration repair/visibility.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 45

*(Section 4: Monitoring and Alerting (10%))*

Which feature can monitor table freshness and completeness anomalies across many tables in a schema with minimal configuration?

A) Spark UI
B) Git folders
C) Data quality monitoring anomaly detection (formerly Lakehouse Monitoring)
D) Bundles

**Correct Answer: C**

**Why correct:** Anomaly detection checks freshness/completeness automatically across tables.

**Why the others are wrong:**
- **A** — Spark UI is per-query.
- **B** — Version control.
- **D** — Deployment tooling.

Reference: [monitoring-alerts-and-event-logs.md](../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Section 4 guide](../domain-4-monitoring-and-alerting/README.md)

---

## Question 46

*(Section 8: Debugging and Deploying (10%))*

An SLA review needs the p95 duration of each task in a job over the last month. Which source is best?

A) Spark UI of the last run
B) `system.lakeflow.job_task_run_timeline` aggregated with percentile functions
C) Notebook outputs
D) `DESCRIBE HISTORY` of outputs

**Correct Answer: B**

**Why correct:** Task run timelines provide historical per-task durations.

**Why the others are wrong:**
- **A** — Single run only.
- **C** — Not systematic.
- **D** — Table history isn't task timing.

Reference: [system-tables.md](../../../01-databricks-fundamentals/observability/system-tables.md) · [Section 8 guide](../domain-8-debugging-and-deploying/README.md)

---

## Question 47

*(Section 2: Data Ingestion & Acquisition (12%))*

Which object must be created first to query an external MySQL database through Lakehouse Federation?

A) A volume
B) A connection (type mysql) holding host and credentials
C) A storage credential
D) A share

**Correct Answer: B**

**Why correct:** Connections encapsulate external database access; foreign catalogs build on them.

**Why the others are wrong:**
- **A** — Volumes govern files.
- **C** — Storage credentials are for cloud storage.
- **D** — Shares are for sharing.

Reference: [sharing-federation-and-clean-rooms.md](../../../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 48

*(Section 3: Data Manipulation (12%))*

Where can an engineer query the number of rows that failed each expectation in a pipeline, for building alerts?

A) `system.billing.usage`
B) The pipeline event log (`event_log(...)`), in `flow_progress` details `data_quality.expectations`
C) Spark UI Storage tab
D) `DESCRIBE DETAIL` of the table

**Correct Answer: B**

**Why correct:** Expectation metrics are emitted to the event log.

**Why the others are wrong:**
- **A** — Billing data isn't quality metrics.
- **C** — Storage shows caching.
- **D** — Table detail doesn't include expectation metrics.

Reference: [data-quality-expectations.md](../../../01-databricks-fundamentals/pipelines/data-quality-expectations.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 49

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A data engineer must create a job via the REST API that runs a notebook from a Git repository tag `v2.3.0`. Which part of the job specification is required?

A) A `run_as` group
B) A `git_source` with the repository URL, provider, and `git_tag`, and tasks with relative notebook paths
C) An `existing_cluster_id` only
D) A dashboard subscription

**Correct Answer: B**

**Why correct:** Jobs referencing Git specify git_source with branch/tag/commit; task paths are relative to the repo.

**Why the others are wrong:**
- **A** — run_as defines identity, not code.
- **C** — Compute alone doesn't specify code source.
- **D** — Unrelated.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 50

*(Section 5: Cost & Performance Optimization (15%))*

Which is the most cost-effective serverless configuration for a nightly batch with a flexible 4-hour SLA?

A) A continuously running job
B) Serverless jobs in standard performance mode
C) Performance-optimized mode
D) A 4X-Large SQL warehouse

**Correct Answer: B**

**Why correct:** Standard mode minimizes cost for latency-tolerant workloads.

**Why the others are wrong:**
- **A** — Always-on cost.
- **C** — Pays extra for unneeded speed.
- **D** — Wrong compute type.

Reference: [compute-options.md](../../../01-databricks-fundamentals/platform/compute-options.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 51

*(Section 7: Data Governance (5%))*

Before dropping a silver column, an engineer wants to know which downstream tables and dashboards use it. Which tool answers this?

A) system.billing.usage
B) Git blame
C) Spark UI
D) Unity Catalog column-level lineage (Catalog Explorer Lineage or `system.access.column_lineage`)

**Correct Answer: D**

**Why correct:** Column lineage shows downstream dependencies.

**Why the others are wrong:**
- **A** — Billing isn't lineage.
- **B** — Code history doesn't show data consumers.
- **C** — Execution-level only.

Reference: [lineage-tags-and-discovery.md](../../../01-databricks-fundamentals/unity-catalog/lineage-tags-and-discovery.md) · [Section 7 guide](../domain-7-data-governance/README.md)

---

## Question 52

*(Section 9: Data Modeling (5%))*

Which object should store pre-computed monthly revenue by region for fast BI, refreshing incrementally as silver changes?

A) A temporary view
B) A materialized view
C) A volume CSV export
D) A Python variable

**Correct Answer: B**

**Why correct:** MVs persist aggregates and refresh incrementally where possible.

**Why the others are wrong:**
- **A** — Not persisted.
- **C** — Exports go stale.
- **D** — Not shared or persisted.

Reference: [medallion-and-dimensional-modeling.md](../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [Section 9 guide](../domain-9-data-modeling/README.md)

---

## Question 53

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A team configures a serverless job task that writes to a non-idempotent external system. They also want Databricks not to automatically re-optimize and retry the task in ways that could repeat side effects. What should they configure?

A) Use a SQL warehouse
B) Disable auto-optimization/automatic retries on the serverless task
C) Set max concurrent runs to 10
D) Enable performance-optimized mode

**Correct Answer: B**

**Why correct:** Disabling serverless auto-optimization/retries prevents repeated execution of side effects.

**Why the others are wrong:**
- **A** — SQL warehouses don't run this task type.
- **C** — Concurrency increases overlap risk.
- **D** — Performance mode doesn't disable retries.

Reference: [compute-options.md](../../../01-databricks-fundamentals/platform/compute-options.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 54

*(Section 6: Ensuring Data Security and Compliance (8%))*

Which Delta operation is needed after DELETE on a deletion-vector-enabled table to physically rewrite files without the deleted rows before VACUUM?

A) `RESTORE TABLE t`
B) `REORG TABLE t APPLY (PURGE)`
C) `ALTER TABLE t SET MANAGED`
D) `OPTIMIZE t ZORDER BY (id)`

**Correct Answer: B**

**Why correct:** REORG ... PURGE rewrites files to remove soft-deleted rows.

**Why the others are wrong:**
- **A** — RESTORE rolls back.
- **C** — SET MANAGED converts table type.
- **D** — ZORDER is a layout operation.

Reference: [data-privacy-pii-and-compliance.md](../../../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md) · [Section 6 guide](../domain-6-data-security-and-compliance/README.md)

---

## Question 55

*(Section 4: Monitoring and Alerting (10%))*

A job should alert if a streaming task's backlog exceeds a threshold for too long. Which job feature supports this directly?

A) A repair run
B) A For each task
C) On-success notification
D) Streaming backlog notification thresholds on the job/task

**Correct Answer: D**

**Why correct:** Jobs support notifications for streaming backlog metrics.

**Why the others are wrong:**
- **A** — Repair re-runs failures.
- **B** — For each iterates.
- **C** — Success notifications don't detect backlog.

Reference: [monitoring-alerts-and-event-logs.md](../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Section 4 guide](../domain-4-monitoring-and-alerting/README.md)

---

## Question 56

*(Section 8: Debugging and Deploying (10%))*

A Python job fails with a stack trace pointing to a UDF raising `ZeroDivisionError` on some rows. Where is the full Python traceback most readily found?

A) In the bundle YAML
B) In Catalog Explorer
C) In the failed task's run output/error details and the executor stderr logs (via Spark UI)
D) In system.billing.usage

**Correct Answer: C**

**Why correct:** UDF exceptions surface in task errors and executor logs.

**Why the others are wrong:**
- **A** — Config only.
- **B** — Catalog metadata only.
- **D** — Billing isn't errors.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 8 guide](../domain-8-debugging-and-deploying/README.md)

---

## Question 57

*(Section 2: Data Ingestion & Acquisition (12%))*

An enterprise wants to ingest from an Oracle database where a supported managed connector exists, but an architect proposes nightly JDBC full extracts. Which is the strongest argument for the managed CDC connector?

A) It captures inserts/updates/deletes incrementally with less source load and less custom code, giving fresher data
B) JDBC extracts produce Delta tables automatically
C) JDBC can't read Oracle
D) Managed connectors are free

**Correct Answer: A**

**Why correct:** CDC is incremental and delete-aware; full extracts are heavy and stale.

**Why the others are wrong:**
- **B** — JDBC reads into DataFrames you must write.
- **C** — JDBC can read Oracle.
- **D** — Connectors consume compute.

Reference: [lakeflow-connect.md](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 58

*(Section 3: Data Manipulation (12%))*

Which window frame computes a cumulative total from the first row to the current row per account?

A) No frame and no ORDER BY
B) `ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING`
C) `RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING`
D) `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` with `PARTITION BY account_id ORDER BY ts`

**Correct Answer: D**

**Why correct:** Unbounded preceding to current row gives running totals.

**Why the others are wrong:**
- **A** — Without ORDER BY you get the partition total.
- **B** — That's a reverse cumulative.
- **C** — That's a sliding 3-row window.

Reference: [dataframe-api-and-spark-sql.md](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 59

*(Section 5: Cost & Performance Optimization (15%))*

Which statement about statistics collection for data skipping in Delta is correct?

A) Stats are collected on all columns always
B) Stats are disabled for managed tables
C) Stats are only collected on partition columns
D) By default stats are collected on the first 32 columns; commonly filtered columns beyond that need `delta.dataSkippingStatsColumns` (or reordering)

**Correct Answer: D**

**Why correct:** Stat collection defaults to the first N columns; configuration can target specific columns.

```mermaid
flowchart LR
  C1["cols 1–32: stats ✅"] --> SK["data skipping"]
  C45["col 45: no stats ⛔"] -.-> NS["full scan"]
  CFG["dataSkippingStatsColumns"] --> C45
```

Only columns with collected min/max statistics can drive file skipping.

**Why the others are wrong:**
- **A** — Not all columns by default.
- **B** — Managed tables collect stats.
- **C** — Not only partitions.

Reference: [table-layout-and-optimization.md](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 60

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A test must ensure a transformation's output schema exactly matches a contract (names, types, nullability) before deployment. Which utility fits?

A) `assertSchemaEqual(actual_df.schema, expected_schema)`
B) `DESCRIBE HISTORY`
C) `assertDataFrameEqual` on empty DataFrames only
D) `df.printSchema()` and visual inspection

**Correct Answer: A**

**Why correct:** assertSchemaEqual programmatically verifies schema contracts.

**Why the others are wrong:**
- **B** — History shows table versions.
- **C** — Not the right tool for schema contracts alone.
- **D** — Manual inspection isn't automated.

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
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
| **Unit test** | Small automated tests of individual functions. | Catch bugs before they reach production. |
| **Principal / service principal** | A principal is any identity (user, group, service principal). A service principal is a non-human identity for automation. | Production jobs should run as a service principal, not a person. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **CDC** | Change data capture — capturing inserts, updates and deletes from a source as a stream of change events. | Keeping a copy in sync without reloading everything. |
| **MERGE** | SQL upsert: update matching rows, insert new ones (and optionally delete) in one atomic command. | Applying changes or deduplicating into a target table. |
<!-- terms:end -->
