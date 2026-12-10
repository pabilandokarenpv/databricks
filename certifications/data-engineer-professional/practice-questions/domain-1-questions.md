# Professional — Section 1: Developing Code for Data Processing using Python and SQL — Practice Questions (14)

Covers [Section 1 (23%)](../domain-1-code-development-python-sql/README.md). Each question is followed immediately by the correct answer, why it's right, and why every other option is wrong. Work them right after studying the section; a miss means re-read the linked doc.

---

## Question 1

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A team's bundle has grown to 40 notebooks that each copy-paste the same cleaning functions. Changes must be unit-tested in CI and deployed to dev/staging/prod. Which project structure best supports modularity and CI/CD?

A) Create one giant notebook containing all logic
B) Keep the functions in a notebook and `%run` it from all 40 notebooks
C) Store the functions as strings in a Delta table and `exec()` them
D) Move shared logic into an importable Python package under `src/`, build it as a wheel via bundle `artifacts`, keep notebooks/entry points thin, and put pytest tests under `tests/`

**Correct Answer: D**

**Why correct:** A package (wheel) gives one versioned, importable implementation that both jobs/pipelines and tests can import; bundles build and deploy the artifact consistently to each target.

**Why the others are wrong:**
- **A** — A monolithic notebook is hard to test, review, and reuse.
- **B** — `%run` shares code but isn't packageable/testable in CI the same way and couples notebooks.
- **C** — Executing code from tables is insecure and untestable.

Reference: [declarative-automation-bundles.md](../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 2

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A serverless job task fails with `ERROR: Cannot install pkg-a==3.1 and pkg-b==2.0 because these package versions have conflicting dependencies` (both require different versions of `protobuf`). What is the best fix?

A) Remove the environment spec and rely on `%pip` inside the notebook
B) Install pkg-b with an init script on the serverless compute
C) Retry the task until pip resolves it
D) Choose versions of pkg-a and pkg-b that depend on a compatible protobuf range (or add an explicit compatible protobuf pin) in the task's environment dependencies

**Correct Answer: D**

**Why correct:** Resolver conflicts are fixed by selecting a mutually compatible set of versions and declaring them in the serverless environment.

**Why the others are wrong:**
- **A** — Moving installs into the notebook doesn't resolve the conflict and hides dependencies from the job definition.
- **B** — Serverless compute doesn't support init scripts.
- **C** — Dependency resolution is deterministic; retries won't help.

Reference: [testing-and-dependencies.md](../../../01-databricks-fundamentals/devops/testing-and-dependencies.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 3

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A pipeline's environment lists a dependency as a source archive `geo-utils-1.2.tar.gz` stored in a volume. Installation fails with `error: command 'gcc' failed`. What should the team do?

A) Build a wheel for the package in CI (or obtain a prebuilt wheel) and reference the `.whl` instead of the source archive
B) Rename the archive to `.whl`
C) Increase the pipeline cluster size
D) Install gcc using `%sh apt-get` in a pipeline notebook

**Correct Answer: A**

**Why correct:** Source archives must be compiled at install time and may need build tools unavailable in the environment; prebuilt wheels install without compilation.

**Why the others are wrong:**
- **B** — Renaming doesn't create a valid wheel.
- **C** — Size doesn't provide compilers.
- **D** — Pipelines don't support ad-hoc system package installation this way, and it's not reproducible.

Reference: [testing-and-dependencies.md](../../../01-databricks-fundamentals/devops/testing-and-dependencies.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 4

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

Analysts using a serverless SQL warehouse need a reusable, governed function that standardizes Philippine phone numbers. It must be discoverable and permissioned like other data assets. Which implementation fits?

A) A Unity Catalog function (SQL, or Python with LANGUAGE PYTHON) in a schema, with EXECUTE granted to analysts
B) A pandas UDF defined in a job
C) A temporary function created at the start of each analyst session
D) A Python UDF registered with `spark.udf.register` in a notebook

**Correct Answer: A**

**Why correct:** UC functions are stored in the catalog, governed with EXECUTE grants, and callable from SQL warehouses across sessions and workspaces.

**Why the others are wrong:**
- **B** — Job-scoped pandas UDFs aren't available to analysts' SQL.
- **C** — Temporary functions must be recreated each session and aren't governed.
- **D** — Session-registered UDFs aren't visible to other sessions or warehouses.

Reference: [udfs-and-functions.md](../../../01-databricks-fundamentals/spark/udfs-and-functions.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 5

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A data engineer must score 1.2 billion rows with a scikit-learn model in PySpark. The model takes 30 seconds to load. Which UDF approach is most efficient?

A) A row-at-a-time Python UDF that loads the model inside the function
B) Collect the data with toPandas() and score on the driver
C) A SQL UDF calling the model
D) An iterator-of-Series pandas UDF that loads the model once per executor process iterator and scores Arrow batches

**Correct Answer: D**

**Why correct:** The iterator pandas UDF variant allows expensive initialization once per iterator, then vectorized scoring over batches via Arrow.

**Why the others are wrong:**
- **A** — Row-at-a-time UDFs are slow and loading the model per call is catastrophic.
- **B** — Collecting 1.2B rows to the driver will fail.
- **C** — SQL UDFs can't run scikit-learn.

Reference: [udfs-and-functions.md](../../../01-databricks-fundamentals/spark/udfs-and-functions.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 6

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A pipeline ingests JSON files continuously via Auto Loader into bronze, applies expectations in silver, and must run 24/7 with minute-level latency in production, automatically recovering from transient failures. Which pipeline configuration fits?

A) A notebook with `while True:` loops on an all-purpose cluster
B) Triggered pipeline in development mode
C) Continuous pipeline mode in production mode (with retries) on serverless compute
D) Triggered pipeline scheduled once per day

**Correct Answer: C**

**Why correct:** Continuous mode keeps processing with low latency; production mode enables automatic retries and restarts for recoverable errors.

**Why the others are wrong:**
- **A** — Hand-rolled loops lack managed checkpoints and recovery.
- **B** — Development mode disables automatic retries and triggered runs stop after each update.
- **D** — Daily triggering misses minute-level latency.

Reference: [lakeflow-declarative-pipelines.md](../../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 7

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A platform team must create 120 nearly identical ingestion jobs (one per source system) programmatically and keep them in sync with a metadata table. Which approach is most maintainable?

A) Click through the UI 120 times
B) Write one job with 120 tasks hard-coded in the UI
C) Email the metadata to each team to create their own jobs
D) Generate the jobs as code — e.g., Python for Declarative Automation Bundles reading the metadata — and deploy with the CLI

**Correct Answer: D**

**Why correct:** Programmatic, version-controlled generation (bundles in Python, or API/SDK) keeps many jobs consistent and reproducible.

**Why the others are wrong:**
- **A** — Manual creation drifts and is error-prone.
- **B** — A single hard-coded job is hard to maintain and couples failures.
- **C** — Decentralized manual creation leads to inconsistency.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 8

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A dashboard reads daily revenue by product category. Silver `orders` receives late updates (refunds change amounts) and deletes for fraud. Freshness of 1 hour is fine and cost matters. Which dataset type for the gold aggregate?

A) A streaming table reading `STREAM(orders)`
B) A view queried directly by the dashboard
C) A continuous streaming table with complete output
D) A materialized view refreshed hourly (incremental refresh where possible on serverless)

**Correct Answer: D**

**Why correct:** MVs keep aggregates correct as sources change, including updates and deletes, and can refresh incrementally; hourly refresh meets the SLA.

**Why the others are wrong:**
- **A** — Streaming tables assume append-only; updates/deletes break or are ignored.
- **B** — A view recomputes the aggregation on every dashboard query — costly.
- **C** — Continuous complete output keeps compute running and rewrites the full result.

Reference: [lakeflow-declarative-pipelines.md](../../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 9

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A Debezium feed of customer changes arrives with fields `op`, `after.*`, and `ts_ms`. Events can arrive out of order. The business needs a dimension preserving the history of `segment` changes but not of `last_login` changes. Which AUTO CDC configuration fits?

A) `STORED AS SCD TYPE 1` with `SEQUENCE BY` ingestion time
B) `STORED AS SCD TYPE 2` sequenced by arrival order
C) `KEYS (customer_id)`, `SEQUENCE BY ts_ms`, `APPLY AS DELETE WHEN op = 'd'`, `STORED AS SCD TYPE 2`, `TRACK HISTORY ON * EXCEPT (last_login)`
D) A MERGE in foreachBatch without sequencing

**Correct Answer: C**

**Why correct:** SCD2 keeps history; SEQUENCE BY the source timestamp orders out-of-order events; TRACK HISTORY ON excludes noisy columns from creating new versions; APPLY AS DELETE handles deletes.

**Why the others are wrong:**
- **A** — SCD1 overwrites and keeps no history; ingestion time doesn't reflect source order.
- **B** — Arrival order is exactly what breaks with out-of-order events.
- **D** — Unsequenced MERGE mishandles out-of-order events and doesn't build history.

Reference: [auto-cdc-and-scd.md](../../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 10

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

Which requirement most strongly favors implementing a streaming workload with Spark Structured Streaming (in a job) rather than a Lakeflow Spark Declarative Pipeline?

A) A standard bronze/silver/gold medallion with expectations
B) The team wants managed checkpoints, retries, and lineage with minimal code
C) Each micro-batch must call an external REST API and write to two different non-Delta sinks with custom transactional logic
D) SCD Type 2 from a CDC feed

**Correct Answer: C**

**Why correct:** Arbitrary per-batch side effects and custom multi-sink logic are best handled with Structured Streaming's foreachBatch; pipelines optimize standard declarative ETL.

**Why the others are wrong:**
- **A** — That's the sweet spot for declarative pipelines.
- **B** — Those are pipeline strengths.
- **D** — AUTO CDC handles SCD2 natively in pipelines.

Reference: [lakeflow-declarative-pipelines.md](../../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 11

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A job must process a list of 25 table names produced at run time by an upstream task, at most 5 at a time, and then—only if all succeed—refresh a dashboard. How should it be built?

A) If/else task for each table name
B) 25 separate jobs triggered by table update
C) One notebook looping over the tables sequentially, then refreshing the dashboard
D) Upstream task sets a task value list → For each task (concurrency 5) over `{{tasks.list.values.tables}}` → dashboard task depending on the For each with ALL_SUCCESS

**Correct Answer: D**

**Why correct:** For each provides data-driven iteration with concurrency; standard dependency semantics gate the final step on success.

**Why the others are wrong:**
- **A** — If/else branches; it doesn't iterate.
- **B** — 25 jobs fragment orchestration.
- **C** — Sequential loops lose parallelism and per-item observability/repair.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 12

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A serverless job task posts invoices to a payment provider's API. After transient failures, automatic retries caused duplicate invoices. The team will make the endpoint idempotent later; for now duplicates must stop. What should they change?

A) Disable automatic retries (and auto-optimization) for that serverless task
B) Enable the high-memory option
C) Increase the task timeout
D) Switch to performance-optimized mode

**Correct Answer: A**

**Why correct:** Non-idempotent side effects must not be retried automatically; serverless task settings allow disabling retries.

**Why the others are wrong:**
- **B** — Memory doesn't affect duplicate side effects.
- **C** — Timeouts don't prevent retries.
- **D** — Performance mode affects speed/cost, not retries.

Reference: [compute-options.md](../../../01-databricks-fundamentals/platform/compute-options.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 13

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A refactor of `enrich_orders(df)` must be proven not to change its output for a fixed input, ignoring row order and allowing tiny floating-point differences. Which test assertion fits?

A) `assert actual.count() == expected.count()`
B) `assertSchemaEqual(actual.schema, expected.schema)` only
C) `assertDataFrameEqual(actual, expected, rtol=1e-6)` (row order is ignored by default)
D) `assert actual.collect() == expected.collect()`

**Correct Answer: C**

**Why correct:** assertDataFrameEqual compares schema and rows, is order-insensitive by default, and supports tolerances for floats.

**Why the others are wrong:**
- **A** — Equal counts don't prove equal data.
- **B** — Schema equality doesn't check values.
- **D** — collect() comparison is order-sensitive and float-intolerant.

Reference: [testing-and-dependencies.md](../../../01-databricks-fundamentals/devops/testing-and-dependencies.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---

## Question 14

*(Section 1: Developing Code for Data Processing using Python and SQL (23%))*

A streaming query computes 10-minute tumbling-window counts of sensor events using `outputMode('append')`. No output ever appears in the sink. What is the most likely cause?

A) No watermark was defined, so the engine can never determine that a window is final to emit it in append mode
B) Append mode requires a complete trigger
C) The checkpoint location is on a volume
D) Tumbling windows aren't supported in streaming

**Correct Answer: A**

**Why correct:** Append mode for aggregations emits only finalized results, which requires a watermark to bound lateness.

**Why the others are wrong:**
- **B** — There's no such trigger requirement.
- **C** — Volumes are valid checkpoint locations.
- **D** — Tumbling windows are supported.

Reference: [structured-streaming.md](../../../01-databricks-fundamentals/streaming/structured-streaming.md) · [Section 1 guide](../domain-1-code-development-python-sql/README.md)

---
