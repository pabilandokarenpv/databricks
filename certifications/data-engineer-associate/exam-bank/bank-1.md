# Associate Exam Bank 1 — Study-Mode Practice Exam (45 Questions)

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

Sections are interleaved like the real exam. This bank contains **13 explained diagrams**. All scenarios are distinct from the other banks, the full mock exams, and the domain practice sets.

---

## Question 1

*(Section 3: Data Transformation and Modeling (22%))*

A data engineer wants a silver column `order_date` (DATE) from `order_ts` strings like `2026-12-10 14:32:00`, and invalid timestamps should become NULL instead of failing the job. Which expression is best?

A) `CAST(order_ts AS INT)`
B) `to_date(try_to_timestamp(order_ts))` (or `try_cast`), producing NULL for invalid strings
C) `substring(order_ts, 1, 10)` stored as STRING
D) `date_format(order_ts, 'yyyy')`

**Correct Answer: B**

**Why correct:** try_ functions return NULL for unparseable values instead of raising errors, and to_date converts to a DATE type.

**Why the others are wrong:**
- **A** — Casting a timestamp string to INT is meaningless.
- **C** — A substring keeps a STRING type, not a DATE.
- **D** — This extracts just the year as a string.

Reference: [dataframe-api-and-spark-sql.md](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 2

*(Section 2: Data Ingestion and Loading (21%))*

A medical-device company lands JSON telemetry in a UC volume. Engineers want new devices' extra fields added to bronze automatically, accepting a brief restart when that happens, and want bad values preserved instead of dropped. Which Auto Loader configuration matches?

A) `schemaEvolutionMode = failOnNewColumns`
B) `schemaEvolutionMode = rescue`
C) `schemaEvolutionMode = addNewColumns` with the rescued data column enabled (default when inferring)
D) `schemaEvolutionMode = none` with an explicit schema

**Correct Answer: C**

**Why correct:** `addNewColumns` evolves the schema (failing once and resuming after restart), while `_rescued_data` captures type mismatches and malformed values.

```mermaid
flowchart TD
  F["New file: extra field fw_version"] --> M{addNewColumns}
  M --> X["Stream fails: UnknownFieldException"]
  X --> S["Schema v2 saved at schemaLocation"]
  S --> R["Job retry restarts stream"] --> OK["fw_version column added ✅"]
  B["Value 'abc' for INT column"] --> RD["goes to _rescued_data"]
```

The new field triggers the planned fail-evolve-restart cycle; Lakeflow Jobs retries make it seamless. Independently, values that don't fit the schema are preserved in `_rescued_data` rather than lost.

**Why the others are wrong:**
- **A** — `failOnNewColumns` requires manual intervention.
- **B** — `rescue` never adds columns; extra fields only go to `_rescued_data`.
- **D** — `none` ignores new fields — they wouldn't be added.

Reference: [auto-loader.md](../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 3

*(Section 4: Working with Lakeflow Jobs (16%))*

A job ingests data, then branches: if the ingest task's task value `row_count` is 0, it should send a 'no data' alert; otherwise it should run transformation and dashboard refresh. Which structure implements this?

A) ingest → transform → dashboard with retries
B) Two separate jobs triggered manually
C) ingest → If/else task (`{{tasks.ingest.values.row_count}} == 0`) → true branch: alert task; false branch: transform → dashboard
D) ingest → For each task over row_count

**Correct Answer: C**

**Why correct:** If/else condition tasks branch the DAG using task values from upstream tasks.

```mermaid
flowchart LR
  I[ingest<br/>sets row_count] --> C{"If/else<br/>row_count == 0"}
  C -- true --> A[SQL alert: no data]
  C -- false --> T[transform] --> D[dashboard]
```

The condition task reads the task value at run time; only one branch executes, and the other branch's tasks are marked as excluded/skipped.

**Why the others are wrong:**
- **A** — Retries don't implement branching.
- **B** — Manual triggering isn't automated orchestration.
- **D** — For each loops over lists; it doesn't branch on a value.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 4

*(Section 7: Governance and Security (15%))*

A team creates `CREATE TABLE prod.ref.countries (code STRING, name STRING)` with no LOCATION clause. Where are the data files stored and what happens on DROP?

A) In Unity Catalog managed storage for the catalog/schema; DROP deletes the data (recoverable briefly with UNDROP)
B) In the user's home folder; DROP keeps files
C) In the DBFS root; DROP keeps files
D) Nowhere until a LOCATION is added

**Correct Answer: A**

**Why correct:** Without LOCATION, the table is managed; files live in UC managed storage and are removed when the table is dropped.

```mermaid
flowchart LR
  C["CREATE TABLE ... (no LOCATION)"] --> M["MANAGED table<br/>UC-managed storage"] --> D["DROP → data deleted<br/>(UNDROP window)"]
  E["CREATE TABLE ... LOCATION 's3://...'"] --> X["EXTERNAL table"] --> K["DROP → files kept"]
```

The presence of LOCATION determines managed vs external, which in turn determines what DROP does to the underlying files.

**Why the others are wrong:**
- **B** — Tables aren't stored in user home folders.
- **C** — UC managed tables don't use DBFS root.
- **D** — Managed tables store data immediately.

Reference: [object-model-and-securables.md](../../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 5

*(Section 5: Implementing CI/CD (10%))*

A data engineer made changes on branch `feature/scd` in their Git folder. Which sequence correctly gets the change reviewed and into main?

A) Commit and push the branch from the Git folder → open a pull request in the Git provider → review and merge → pull main in Git folders
B) Commit directly to main in the workspace
C) Run the notebook in production and then commit
D) Export the notebook as HTML and email it

**Correct Answer: A**

**Why correct:** The standard flow is branch → commit/push → PR in the provider → review/merge → update other working copies.

```mermaid
flowchart LR
  B[feature/scd branch] --> C["Commit & push<br/>(Git folder)"] --> PR["Pull request<br/>(GitHub)"] --> M[Merge to main] --> P[Pull main<br/>in Git folders / CD deploy]
```

Databricks handles local Git operations; the provider hosts review and merge; CI/CD or a pull then brings main to environments.

**Why the others are wrong:**
- **B** — Bypasses review.
- **C** — Running unreviewed code in prod is risky.
- **D** — Emailing HTML isn't version control.

Reference: [git-folders.md](../../../01-databricks-fundamentals/devops/git-folders.md) · [Section 5 guide](../domain-5-implementing-ci-cd/README.md)

---

## Question 6

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

A stage's summary metrics show: duration min 2 s, median 3 s, max 3 s; shuffle read small; spill 0; but there are 40,000 tasks and the stage takes 6 minutes. What's the most likely issue?

A) Driver out-of-memory
B) Disk spill from insufficient memory
C) Severe data skew
D) Too many tiny partitions/files causing scheduling overhead — compact files or reduce partitions

**Correct Answer: D**

**Why correct:** Uniform, very short tasks in huge numbers point to over-partitioning or small files, where overhead dominates.

```mermaid
flowchart LR
  A["40,000 tasks × ~3 s"] --> B["Scheduling & file-open overhead dominates"]
  B --> C["Fix: OPTIMIZE / auto compaction,<br/>fewer partitions (AQE coalesce)"]
```

Each task carries fixed overhead; thousands of tiny tasks waste time. Compacting files or coalescing partitions reduces task count.

**Why the others are wrong:**
- **A** — Nothing indicates driver OOM.
- **B** — Spill is zero.
- **C** — Skew would show max ≫ median.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 6 guide](../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 7

*(Section 3: Data Transformation and Modeling (22%))*

An events DataFrame must keep one row per `(user_id, event_id)` combination, discarding exact duplicates by those keys; which row is kept doesn't matter. What is the simplest code?

A) `events.groupBy('user_id').count()`
B) `events.distinct()`
C) `events.dropDuplicates(['user_id', 'event_id'])`
D) `events.join(events, ['user_id', 'event_id'])`

**Correct Answer: C**

**Why correct:** dropDuplicates on a subset keeps one row per key combination; when it doesn't matter which, it's the simplest choice.

**Why the others are wrong:**
- **A** — groupBy count changes the output shape.
- **B** — distinct compares all columns, so rows differing in other columns remain.
- **D** — A self-join multiplies rows.

Reference: [dataframe-api-and-spark-sql.md](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 8

*(Section 1: Databricks Intelligence Platform (6%))*

An auditor asks the data team to show exactly what the `finance.gold.quarter_close` table contained on 30 September at midnight, two weeks ago. No backups were taken. The table's default retention settings have not been changed. What should the team do?

A) Restore from the Unity Catalog audit log
B) Use `DESCRIBE DETAIL` to reconstruct old rows
C) It's impossible without a backup
D) Query it with `TIMESTAMP AS OF '2026-09-30T00:00:00'` (Delta time travel)

**Correct Answer: D**

**Why correct:** Delta keeps prior versions via its transaction log; within retention (default log retention 30 days, and data files kept until VACUUM removes them after 7 days by default), time travel queries can read historical snapshots. If VACUUM hasn't removed those files, the query works.

```mermaid
flowchart LR
  v10["v10 Sep 29"] --> v11["v11 Sep 30 00:00 ✅ queried"] --> v12["v12 Oct 3"] --> v13["v13 today"]
  Q["SELECT ... TIMESTAMP AS OF Sep 30"] -.-> v11
```

Each write creates a new table version in the `_delta_log`. A timestamp-based time-travel query picks the latest version committed at or before that time (v11 here) and reads exactly the data files that version referenced — as long as VACUUM hasn't deleted them.

**Why the others are wrong:**
- **A** — Audit logs record actions, not table contents.
- **B** — DESCRIBE DETAIL shows current metadata, not historical rows.
- **C** — Delta's version history makes this possible without a separate backup (within retention).

Reference: [delta-lake-core.md](../../../01-databricks-fundamentals/delta-lake/delta-lake-core.md) · [Section 1 guide](../domain-1-databricks-intelligence-platform/README.md)

---

## Question 9

*(Section 2: Data Ingestion and Loading (21%))*

A SQL-only team loads partner CSVs with `COPY INTO`. The partner started sending an additional column. The team wants it added to the target table automatically. What should they add?

A) `PATTERN = '*.csv'`
B) `VALIDATE 100 ROWS`
C) `COPY_OPTIONS ('force' = 'true')`
D) `COPY_OPTIONS ('mergeSchema' = 'true')` (with matching FORMAT_OPTIONS as needed)

**Correct Answer: D**

**Why correct:** mergeSchema allows COPY INTO to evolve the target schema with new columns.

**Why the others are wrong:**
- **A** — PATTERN filters files.
- **B** — VALIDATE checks parsing without loading.
- **C** — force reloads files; it doesn't evolve the schema.

Reference: [copy-into-and-file-ingestion.md](../../../01-databricks-fundamentals/ingestion/copy-into-and-file-ingestion.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 10

*(Section 4: Working with Lakeflow Jobs (16%))*

A job's transform task occasionally fails due to a known transient storage throttling error that clears after a minute. What is the most appropriate setting?

A) Increase the job's maximum concurrent runs
B) Set the job to continuous
C) Set run-if ALL_DONE on downstream tasks
D) Set max retries (e.g., 3) and a minimum retry interval of at least 60 seconds on that task

**Correct Answer: D**

**Why correct:** Retries with an interval give the transient condition time to resolve before the next attempt.

**Why the others are wrong:**
- **A** — Concurrency allows overlapping runs, not retries.
- **B** — Continuous scheduling doesn't add retry behaviour for a failed task.
- **C** — ALL_DONE would run downstream tasks even after failure, propagating bad state.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 11

*(Section 7: Governance and Security (15%))*

Which grant set lets the `bi_readers` group query every table in `prod.gold` but nothing else in `prod`?

A) ALL PRIVILEGES on SCHEMA prod.gold
B) USE CATALOG on prod only
C) USE CATALOG on prod; USE SCHEMA and SELECT on prod.gold
D) SELECT on CATALOG prod

**Correct Answer: C**

**Why correct:** Traversal privileges plus SELECT at the schema level give read access to all gold tables without exposing other schemas.

```mermaid
flowchart TB
  C["prod: USE CATALOG"] --> G["prod.gold: USE SCHEMA + SELECT ✅"]
  C --> S["prod.silver: no grant ⛔"]
  G --> T1[gold.t1 ✅] & T2[gold.t2 ✅]
```

SELECT granted on the schema is inherited by its tables; other schemas remain inaccessible because nothing is granted there.

**Why the others are wrong:**
- **A** — ALL PRIVILEGES includes write/create rights.
- **B** — USE CATALOG alone grants no data access.
- **D** — Catalog-level SELECT exposes all schemas.

Reference: [privileges-and-access-control.md](../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 12

*(Section 3: Data Transformation and Modeling (22%))*

A data engineer tuned a job by changing `spark.sql.shuffle.partitions` from 200 to 800. How should they verify the change actually helped?

A) Check that the notebook still compiles
B) Look at the number of files in the source table
C) Re-run the same workload on the same data and compute, then compare duration and stage metrics (spill, task times) to the baseline
D) Assume it helped because more partitions mean more parallelism

**Correct Answer: C**

**Why correct:** Tuning requires measurement: rerun under equivalent conditions and compare to the baseline using run duration and Spark UI metrics.

```mermaid
flowchart LR
  A["Baseline run<br/>42 min, spill 90 GB"] --> B["Change one setting<br/>shuffle.partitions 200→800"] --> C["Re-run same data/compute"] --> D{"Better?"}
  D -- "yes: 18 min, spill 0" --> K[Keep]
  D -- no --> R[Revert]
```

Change one thing at a time and compare like-for-like; otherwise improvements (or regressions) can't be attributed to the change.

**Why the others are wrong:**
- **A** — Compilation says nothing about performance.
- **B** — Source file count is unrelated to the change.
- **D** — More partitions can also add overhead; assumptions aren't measurement.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 13

*(Section 2: Data Ingestion and Loading (21%))*

A bank must ingest from an on-premises SQL Server with inserts, updates, and deletes, landing current-state tables in Unity Catalog every 10 minutes with minimal custom code. Which design fits?

A) COPY INTO from nightly CSV exports
B) Lakehouse Federation queried by dashboards
C) Lakeflow Connect managed SQL Server connector: UC connection, ingestion gateway reading CDC/change tracking, and an ingestion pipeline scheduled every 10 minutes
D) A JDBC full-table read every 10 minutes with overwrite

**Correct Answer: C**

**Why correct:** Managed DB connectors capture changes from SQL Server's CDC or change tracking via a gateway and apply them to UC tables on a schedule — incremental, delete-aware, low-code.

```mermaid
flowchart LR
  SQL[("SQL Server<br/>CDC enabled")] --> GW[Ingestion gateway<br/>snapshot + changes]
  GW --> STG[("Staging volume")]
  STG --> P[Ingestion pipeline<br/>every 10 min]
  P --> T[("UC streaming tables")]
```

The gateway continuously extracts the initial snapshot and ongoing changes and stages them; the pipeline applies staged changes to target tables on its schedule, giving fresh, delete-aware mirrors.

**Why the others are wrong:**
- **A** — Nightly CSVs miss the 10-minute freshness and deletes.
- **B** — Federation doesn't land tables and queries the source on every read.
- **D** — Full reloads are expensive and stress the source.

Reference: [lakeflow-connect.md](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 14

*(Section 5: Implementing CI/CD (10%))*

In a bundle, how should a job reference the ID of a pipeline that is defined in the same bundle?

A) Use the substitution `${resources.pipelines.<key>.id}`
B) Hard-code the pipeline ID copied from the UI
C) Look up the ID in a notebook at run time
D) Pipelines can't be referenced by jobs in bundles

**Correct Answer: A**

**Why correct:** Bundle substitutions resolve resource IDs at deploy time per target, avoiding hard-coded IDs that differ across environments.

**Why the others are wrong:**
- **B** — Hard-coded IDs break across environments.
- **C** — Run-time lookup is unnecessary complexity.
- **D** — Jobs can reference bundle pipelines.

Reference: [declarative-automation-bundles.md](../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 5 guide](../domain-5-implementing-ci-cd/README.md)

---

## Question 15

*(Section 3: Data Transformation and Modeling (22%))*

Which PySpark code adds a column `is_vip` that is TRUE when `lifetime_value > 10000` and FALSE otherwise?

A) `df.filter(F.col('lifetime_value') > 10000)`
B) `df.withColumn('is_vip', F.when(F.col('lifetime_value') > 10000, True).otherwise(False))`
C) `df.select('is_vip')`
D) `df.withColumnRenamed('lifetime_value', 'is_vip')`

**Correct Answer: B**

**Why correct:** when/otherwise implements conditional column logic, like SQL CASE WHEN.

**Why the others are wrong:**
- **A** — filter removes rows instead of adding a column.
- **C** — There's no existing is_vip column to select.
- **D** — Renaming doesn't compute the flag.

Reference: [dataframe-api-and-spark-sql.md](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 16

*(Section 4: Working with Lakeflow Jobs (16%))*

A job has tasks A and B with no dependency between them, and task C depending on both. How are A and B executed?

A) C runs first, then A and B
B) Only A runs because it was created first
C) A and B run in parallel; C starts after both finish (per its run-if condition)
D) A runs, then B, then C, in creation order

**Correct Answer: C**

**Why correct:** Tasks without dependencies between them run concurrently; dependent tasks wait for their upstreams.

**Why the others are wrong:**
- **A** — Dependents run after their upstreams.
- **B** — Both independent tasks run.
- **D** — Order of creation doesn't serialize independent tasks.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 17

*(Section 7: Governance and Security (15%))*

A nightly job runs as the service principal `sp_ingest`, which needs to read files from the volume `prod.raw.landing` and append to `prod.bronze.events`. Which privileges are needed (besides USE CATALOG/USE SCHEMA)?

A) ALL PRIVILEGES on the catalog
B) READ VOLUME on the volume; MODIFY and SELECT on the table
C) WRITE VOLUME on the volume; SELECT on the table
D) EXECUTE on the volume; CREATE TABLE on the schema

**Correct Answer: B**

**Why correct:** Reading volume files requires READ VOLUME; writing table data requires MODIFY (SELECT is typically needed too).

**Why the others are wrong:**
- **A** — Far more than least privilege.
- **C** — Writing to the volume isn't required, and SELECT alone can't append.
- **D** — EXECUTE is for functions; CREATE TABLE doesn't allow appends to an existing table.

Reference: [privileges-and-access-control.md](../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 18

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

Which Jobs UI view best shows how long each task took within a single run and which tasks were on the critical path?

A) The timeline (Gantt) view of the run
B) The notifications panel
C) The matrix view of past runs
D) The job's permissions page

**Correct Answer: A**

**Why correct:** The timeline visualizes task start/end times within a run, revealing the longest tasks and overlaps.

**Why the others are wrong:**
- **B** — Notifications don't show durations.
- **C** — Matrix compares status across runs, not intra-run timing.
- **D** — Permissions are unrelated.

Reference: [monitoring-alerts-and-event-logs.md](../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Section 6 guide](../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 19

*(Section 2: Data Ingestion and Loading (21%))*

Which statement about Auto Loader's checkpoint is correct?

A) It stores a copy of all ingested data for backup
B) It is optional; Auto Loader tracks files in the target table
C) It must be shared by all streams writing to the same table
D) It records discovered/processed files (in a RocksDB store) and stream progress so that restarts continue without reprocessing

**Correct Answer: D**

**Why correct:** The checkpoint holds file discovery state and offsets that provide exactly-once processing across restarts; each stream needs its own.

```mermaid
flowchart LR
  AL["Auto Loader"] <--> CK[("checkpoint<br/>offsets + RocksDB file log")]
  AL --> T[("table")]
  X["restart"] -.-> CK
```

On restart the stream reads the checkpoint to know which files are done; deleting it means starting over.

**Why the others are wrong:**
- **A** — Checkpoints store metadata, not data copies.
- **B** — COPY INTO tracks files in the table; Auto Loader uses its checkpoint.
- **C** — Checkpoints must never be shared between streams.

Reference: [auto-loader.md](../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 20

*(Section 3: Data Transformation and Modeling (22%))*

A streaming table in gold aggregates order totals by store from an append-only silver stream. Later, silver begins receiving corrections (updates) to historical orders. What problem arises and what's the fix?

A) The streaming table processes each input row once and won't reflect updates; switch the gold dataset to a materialized view
B) Nothing changes; streaming tables re-read history automatically
C) The streaming table will double-count; add a watermark
D) The table will be dropped; enable CDF on gold

**Correct Answer: A**

**Why correct:** Streaming tables assume append-only input; updates in sources aren't reflected in prior results. Materialized views recompute to stay consistent with source changes.

```mermaid
flowchart LR
  S[("silver: orders<br/>+ corrections")] -->|append-only semantics| ST[gold ST ❌ stale totals]
  S -->|recompute / incremental refresh| MV[gold MV ✅ correct totals]
```

A streaming table only sees new appended rows; corrections to existing rows are invisible (or cause failures). A materialized view's refresh reflects the current source state.

**Why the others are wrong:**
- **B** — Streaming tables don't reprocess history.
- **C** — Watermarks bound lateness for streams; they don't handle updates.
- **D** — CDF on gold doesn't fix how gold consumes silver.

Reference: [medallion-and-dimensional-modeling.md](../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 21

*(Section 1: Databricks Intelligence Platform (6%))*

A company runs 30 short ad-hoc SQL queries per hour from a BI tool, with long idle gaps overnight. They want instant startup and no charges while idle. Which compute fits best?

A) An all-purpose cluster with 8 workers
B) A serverless SQL warehouse with a short auto-stop
C) A job cluster triggered per query
D) A Classic SQL warehouse that never stops

**Correct Answer: B**

**Why correct:** Serverless SQL warehouses start in seconds and auto-stop quickly when idle, so spiky BI workloads pay only for active time.

**Why the others are wrong:**
- **A** — All-purpose clusters aren't optimized for BI and cost more.
- **C** — Job clusters take minutes to start and aren't suited to interactive queries.
- **D** — A warehouse that never stops bills during idle hours, and classic startup is slower.

Reference: [compute-options.md](../../../01-databricks-fundamentals/platform/compute-options.md) · [Section 1 guide](../domain-1-databricks-intelligence-platform/README.md)

---

## Question 22

*(Section 2: Data Ingestion and Loading (21%))*

A data engineer must ingest a vendor's daily ZIP of XML invoices delivered to SFTP, but only a partner ETL tool the company already licenses supports this vendor's format and SFTP pattern. What is the most pragmatic ingestion choice?

A) Ask the vendor to switch to Salesforce
B) Build a custom JVM parser in a notebook
C) Use the partner connector/tool to land the data in Unity Catalog
D) Use Lakehouse Federation

**Correct Answer: C**

**Why correct:** When a supported partner integration already handles the source, using it avoids custom code while still landing governed data.

**Why the others are wrong:**
- **A** — Unrealistic and unrelated.
- **B** — Custom parsing adds maintenance when an existing tool works.
- **D** — Federation doesn't read SFTP files.

Reference: [lakeflow-connect.md](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 23

*(Section 4: Working with Lakeflow Jobs (16%))*

A job is triggered by file arrival. A burst of uploads causes many runs to overlap, and the team wants new triggers to wait rather than run concurrently. Which job setting helps?

A) Use run-if NONE_FAILED
B) Disable the file arrival trigger
C) Set maximum concurrent runs to 1 and enable queueing
D) Increase retries

**Correct Answer: C**

**Why correct:** Limiting concurrent runs (with queueing) ensures new runs wait for the current one to finish.

```mermaid
flowchart LR
  F1["file 1"] --> Q{"max concurrent runs = 1<br/>queueing on"}
  F2["file 2"] --> Q
  Q --> R1["run 1"] --> R2["run 2 (queued until run 1 ends)"]
```

Queueing serializes runs so a burst of triggers doesn't produce overlapping executions.

**Why the others are wrong:**
- **A** — Run-if applies to task dependencies, not job concurrency.
- **B** — Disabling the trigger stops automation entirely.
- **D** — Retries don't affect concurrency.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 24

*(Section 5: Implementing CI/CD (10%))*

Which statement about deploying a bundle with `databricks bundle deploy -t staging` is correct?

A) It only validates syntax
B) It runs every job in the bundle immediately
C) It uploads source files, builds artifacts, and creates or updates the bundle's jobs and pipelines in the staging target, tracking deployment state
D) It merges the current branch into main

**Correct Answer: C**

**Why correct:** deploy synchronizes code and resource definitions to the target; running is a separate command.

**Why the others are wrong:**
- **A** — That's validate.
- **B** — Running requires `bundle run`.
- **D** — Git merges are separate.

Reference: [declarative-automation-bundles.md](../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 5 guide](../domain-5-implementing-ci-cd/README.md)

---

## Question 25

*(Section 7: Governance and Security (15%))*

Customer support agents should see only the last four digits of phone numbers in `prod.crm.customers`; the `fraud` group sees full numbers. Which column mask function body is correct?

A) `SELECT phone FROM prod.crm.customers WHERE right(phone,4)`
B) `CASE WHEN current_user() = 'fraud' THEN phone ELSE NULL END`
C) `WHERE is_account_group_member('fraud')`
D) `CASE WHEN is_account_group_member('fraud') THEN phone ELSE concat('***-***-', right(phone, 4)) END`

**Correct Answer: D**

**Why correct:** Mask functions return a value per row based on the caller; group membership determines whether the full or partial value is returned.

**Why the others are wrong:**
- **A** — Not a valid mask expression.
- **B** — current_user() returns a user identity, not a group name, and NULL hides too much.
- **C** — A WHERE clause filters rows (row filter logic), not values.

Reference: [row-filters-column-masks-and-abac.md](../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 26

*(Section 3: Data Transformation and Modeling (22%))*

Which SQL creates a materialized view inside a Lakeflow Spark Declarative Pipeline?

A) `CREATE OR REFRESH MATERIALIZED VIEW gold_sales AS SELECT ...`
B) `CREATE LIVE STREAM gold_sales AS SELECT ...`
C) `CREATE MATERIALIZED TABLE gold_sales AS SELECT ...`
D) `CREATE TEMP TABLE gold_sales AS SELECT ...`

**Correct Answer: A**

**Why correct:** Pipelines use `CREATE OR REFRESH MATERIALIZED VIEW` and `CREATE OR REFRESH STREAMING TABLE`.

**Why the others are wrong:**
- **B** — Not valid syntax (legacy DLT used LIVE keywords, but not this form).
- **C** — Not valid syntax.
- **D** — Temp tables aren't pipeline datasets.

Reference: [lakeflow-declarative-pipelines.md](../../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 27

*(Section 2: Data Ingestion and Loading (21%))*

A pipeline uses `trigger(availableNow=True)` and runs every 30 minutes on serverless jobs compute. What does this combination achieve?

A) Incremental processing of only new data per run, with compute shut down between runs
B) Continuous sub-second processing
C) One-time processing that can never run again
D) A full reload of all data every 30 minutes

**Correct Answer: A**

**Why correct:** availableNow processes all currently available new data and stops; scheduling it yields incremental batch at low cost.

```mermaid
sequenceDiagram
  participant S as Scheduler
  participant Q as Stream (availableNow)
  participant T as Table
  S->>Q: 10:00 start
  Q->>T: process new data since checkpoint
  Q-->>S: stop (compute released)
  S->>Q: 10:30 start
  Q->>T: process data since 10:00 run
```

Each scheduled run resumes from the checkpoint, processes only what's new, then exits — there is no always-on cluster between runs.

**Why the others are wrong:**
- **B** — Continuous processing needs a running stream.
- **C** — It can run repeatedly.
- **D** — The checkpoint prevents reprocessing old data.

Reference: [08-batch-streaming-and-cdc.md](../../../00-foundations/08-batch-streaming-and-cdc.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 28

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

Which is a key advantage of liquid clustering over Hive-style partitioning?

A) It disables data skipping
B) Clustering keys can be changed without rewriting the table and high-cardinality keys are supported without creating many small files
C) It requires partitions to be at least 1 GB
D) It can be combined with ZORDER on the same table

**Correct Answer: B**

**Why correct:** Liquid clustering is flexible and incremental and handles high-cardinality columns gracefully.

**Why the others are wrong:**
- **A** — It improves data skipping.
- **C** — The 1 GB guidance applies to partitioning.
- **D** — Liquid clustering isn't compatible with ZORDER or partitioning.

Reference: [table-layout-and-optimization.md](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 6 guide](../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 29

*(Section 4: Working with Lakeflow Jobs (16%))*

A team needs to run the same transformation for each file group listed by an upstream task, with at most 4 concurrent executions, and wants failed groups to be individually re-runnable. Which feature fits?

A) For each task with concurrency 4 and input from the upstream task value
B) If/else task
C) Run Job task
D) A single notebook task with a `ThreadPoolExecutor`

**Correct Answer: A**

**Why correct:** For each provides per-item iterations with concurrency control and individual visibility/repair.

**Why the others are wrong:**
- **B** — If/else branches; it doesn't iterate.
- **C** — Run Job triggers a whole other job.
- **D** — Threads inside one task lose per-item orchestration features.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 30

*(Section 7: Governance and Security (15%))*

Analysts in `latam_team` should see rows only where `region = 'LATAM'`, and analysts in `emea_team` only `region = 'EMEA'`, from the same table. Which approach requires the fewest objects?

A) One row filter function using `is_account_group_member` to map each group to its region, attached to the table
B) Two dynamic views and base-table SELECT for everyone
C) Column masks on every column
D) Two copies of the table, one per region

**Correct Answer: A**

**Why correct:** A single row filter can encode group-to-region logic for all users of the table.

**Why the others are wrong:**
- **B** — Base-table SELECT bypasses dynamic views.
- **C** — Masks change values; they don't filter rows.
- **D** — Copies multiply storage and maintenance.

Reference: [row-filters-column-masks-and-abac.md](../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 31

*(Section 3: Data Transformation and Modeling (22%))*

After a pipeline update, where can an engineer see how many records failed each expectation in a silver table?

A) In the Spark UI Environment tab
B) In the Git folder history
C) In the pipeline UI's data quality metrics, backed by the pipeline event log
D) In `DESCRIBE HISTORY` of the bronze table

**Correct Answer: C**

**Why correct:** Expectation pass/fail counts are recorded in the event log and surfaced in the pipeline UI.

**Why the others are wrong:**
- **A** — Environment shows configs.
- **B** — Git history shows code changes.
- **D** — Bronze history shows bronze operations, not silver expectation metrics.

Reference: [data-quality-expectations.md](../../../01-databricks-fundamentals/pipelines/data-quality-expectations.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 32

*(Section 5: Implementing CI/CD (10%))*

A team wants to start a deployed job with a specific parameter value from a shell script in CI. Which CLI command is appropriate?

A) `databricks bundle validate --job-parameters ...`
B) `databricks fs cp job.json dbfs:/`
C) `databricks clusters start`
D) `databricks jobs run-now <job_id> --job-parameters '{"env":"staging"}'`

**Correct Answer: D**

**Why correct:** `jobs run-now` triggers a job run and supports passing job parameters.

**Why the others are wrong:**
- **A** — validate checks configuration.
- **B** — Copying a file doesn't run a job.
- **C** — Starting a cluster doesn't run the job.

Reference: [cli-sdk-rest-api.md](../../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md) · [Section 5 guide](../domain-5-implementing-ci-cd/README.md)

---

## Question 33

*(Section 2: Data Ingestion and Loading (21%))*

A notebook calls a REST API that returns paginated JSON. The team wants the raw responses preserved for replay and then loaded incrementally into bronze. Where should the notebook write the responses?

A) To files in a Unity Catalog volume, then ingest them with Auto Loader or COPY INTO
B) To a temporary view
C) To workspace notebook outputs
D) To the driver's local disk only

**Correct Answer: A**

**Why correct:** Volumes provide governed, durable storage for raw files; incremental loaders then move them into Delta tables while raw files remain for replay.

**Why the others are wrong:**
- **B** — Temporary views vanish at session end.
- **C** — Notebook outputs aren't durable data storage.
- **D** — Driver local disk is ephemeral.

Reference: [lakeflow-connect.md](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 34

*(Section 3: Data Transformation and Modeling (22%))*

A DataFrame has a struct column `address` with fields `street`, `city`, `zip`. Which code creates top-level columns for each field?

A) `df.select('*', 'address.*')`
B) `df.explode('address')`
C) `df.select(F.flatten('address'))`
D) `df.withColumn('address', F.split('address', ','))`

**Correct Answer: A**

**Why correct:** Selecting `struct.*` expands all struct fields into top-level columns.

**Why the others are wrong:**
- **B** — explode is for arrays/maps and isn't a DataFrame method like this.
- **C** — flatten is for nested arrays.
- **D** — split operates on strings.

Reference: [dataframe-api-and-spark-sql.md](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 35

*(Section 4: Working with Lakeflow Jobs (16%))*

Which is a valid way to make a job start automatically when another team's Unity Catalog table `ops.gold.inventory` receives new data?

A) Schedule the job every 10 seconds
B) Use a Git webhook
C) Configure a file arrival trigger on the table name
D) Configure a table update trigger on `ops.gold.inventory`

**Correct Answer: D**

**Why correct:** Table update triggers start runs when specified UC tables are updated.

**Why the others are wrong:**
- **A** — Very frequent schedules waste compute and add load.
- **B** — Git webhooks respond to code changes, not data updates.
- **C** — File arrival watches storage paths, not table names.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 36

*(Section 7: Governance and Security (15%))*

The SQL `DENY SELECT ON TABLE ...` statement appears in an old runbook. In a Unity Catalog workspace, what is the accurate interpretation?

A) The DENY statement applies to legacy Hive metastore table ACLs; in UC, access is denied by default and removed with REVOKE (UC also offers ABAC DENY policies)
B) DENY deletes the table
C) DENY is the only way to block access in UC
D) DENY grants additional permissions

**Correct Answer: A**

**Why correct:** UC privileges are additive grants with default deny; legacy DENY targets hive_metastore objects, while UC provides tag-based DENY policies separately.

**Why the others are wrong:**
- **B** — DENY doesn't delete data.
- **C** — REVOKE or not granting is the normal UC approach.
- **D** — DENY never grants.

Reference: [privileges-and-access-control.md](../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 37

*(Section 1: Databricks Intelligence Platform (6%))*

Which pairing of current and former Databricks product names is correct?

A) Git folders — formerly Unity Catalog
B) Lakeflow Spark Declarative Pipelines — formerly Delta Live Tables
C) Declarative Automation Bundles — formerly Delta Sharing
D) Lakeflow Jobs — formerly Auto Loader

**Correct Answer: B**

**Why correct:** Delta Live Tables was renamed to Lakeflow (Spark) Declarative Pipelines; Workflows became Lakeflow Jobs; Repos became Git folders; Databricks Asset Bundles became Declarative Automation Bundles; Delta Sharing evolved into OpenSharing.

**Why the others are wrong:**
- **A** — Git folders were formerly Repos.
- **C** — Bundles were formerly Databricks Asset Bundles.
- **D** — Lakeflow Jobs was formerly Workflows; Auto Loader still exists.

Reference: [lakehouse-and-data-intelligence-platform.md](../../../01-databricks-fundamentals/platform/lakehouse-and-data-intelligence-platform.md) · [Section 1 guide](../domain-1-databricks-intelligence-platform/README.md)

---

## Question 38

*(Section 2: Data Ingestion and Loading (21%))*

Nested JSON arrives with a field `tags` that is an array of strings. Analysts need one row per tag. Orders without tags can be excluded. Which SQL is correct?

A) `SELECT order_id, split(tags, ',') FROM bronze.orders`
B) `SELECT order_id, tag FROM bronze.orders LATERAL VIEW explode(tags) t AS tag`
C) `SELECT order_id, flatten(tags) FROM bronze.orders`
D) `SELECT order_id, tags[*] FROM bronze.orders`

**Correct Answer: B**

**Why correct:** explode creates one row per array element; LATERAL VIEW is the SQL form (rows with empty/null arrays are excluded, which is acceptable here).

**Why the others are wrong:**
- **A** — split works on strings, not arrays.
- **C** — flatten merges nested arrays, not rows.
- **D** — `tags[*]` isn't valid Spark SQL syntax.

Reference: [semi-structured-variant-and-ai-functions.md](../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 39

*(Section 3: Data Transformation and Modeling (22%))*

Which statement about `spark.default.parallelism` versus `spark.sql.shuffle.partitions` is correct?

A) They are two names for the same setting
B) `spark.sql.shuffle.partitions` sets partitions after DataFrame/SQL shuffles; `spark.default.parallelism` is the default partition count for RDD operations
C) `spark.sql.shuffle.partitions` controls the broadcast threshold
D) `spark.default.parallelism` controls the number of workers

**Correct Answer: B**

**Why correct:** DataFrame/SQL shuffles use shuffle.partitions (AQE may adjust), while default.parallelism applies to RDD-based operations.

**Why the others are wrong:**
- **A** — They're distinct settings.
- **C** — The broadcast threshold is a separate setting.
- **D** — Neither controls worker count.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 40

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

A job fails during cluster startup with an error from an init script that downloads a package from an internal artifact server. Where should the engineer look first?

A) The dashboard's refresh history
B) Catalog Explorer lineage
C) The init script logs for the cluster to see the script's error output
D) The Spark UI SQL tab

**Correct Answer: C**

**Why correct:** Init script failures are recorded in init script logs, which show the script's stdout/stderr.

**Why the others are wrong:**
- **A** — Dashboard history is unrelated.
- **B** — Lineage relates to data flow.
- **D** — Spark UI is available only after Spark starts and shows query plans.

Reference: [compute-options.md](../../../01-databricks-fundamentals/platform/compute-options.md) · [Section 6 guide](../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 41

*(Section 5: Implementing CI/CD (10%))*

A team wants every developer to be able to deploy their own isolated copy of the project to the shared dev workspace without colliding with each other. Which bundle feature supports this?

A) Using production mode for all targets
B) A target with `mode: development`, which deploys per-user with name prefixes
C) Separate Git repositories per developer
D) Manually renaming jobs after deploy

**Correct Answer: B**

**Why correct:** Development mode namespaces deployments per user and pauses schedules, allowing safe parallel development.

**Why the others are wrong:**
- **A** — Production mode deploys shared, real resources.
- **C** — Separate repos fragment the codebase.
- **D** — Manual renames are error-prone and overwritten.

Reference: [declarative-automation-bundles.md](../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 5 guide](../domain-5-implementing-ci-cd/README.md)

---

## Question 42

*(Section 4: Working with Lakeflow Jobs (16%))*

Why might a team orchestrate a declarative pipeline as a pipeline task within a Lakeflow job rather than scheduling the pipeline alone?

A) To convert the pipeline into a notebook
B) Because pipelines cannot be scheduled on their own
C) To combine the pipeline update with other steps (e.g., an API extract before it and a dashboard refresh after it) in one DAG with shared triggers and notifications
D) Because pipeline tasks run without compute

**Correct Answer: C**

**Why correct:** Jobs coordinate heterogeneous steps; a pipeline task lets the pipeline participate in a larger workflow with dependencies and notifications.

**Why the others are wrong:**
- **A** — Pipeline tasks don't convert pipelines.
- **B** — Pipelines can have their own schedules.
- **D** — Pipelines always require compute.

Reference: [lakeflow-declarative-pipelines.md](../../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 43

*(Section 7: Governance and Security (15%))*

Which statement about ABAC policies in Unity Catalog is correct?

A) Policies only work on external tables
B) Policies must be attached to each column individually
C) Policies replace the need for USE CATALOG privileges
D) Policies attached at a catalog or schema apply to all matching tables/columns within, including those created later

**Correct Answer: D**

**Why correct:** ABAC policies are inherited across their scope and match objects by governed tags, covering future objects automatically.

**Why the others are wrong:**
- **A** — Policies apply to UC tables generally.
- **B** — That describes per-column masks.
- **C** — Traversal privileges are still required for access.

Reference: [row-filters-column-masks-and-abac.md](../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 44

*(Section 2: Data Ingestion and Loading (21%))*

A team ingests with Auto Loader and wants to record which source file each bronze row came from, for lineage and debugging. What is the simplest approach?

A) Select `_metadata.file_path` (and optionally `_metadata.file_modification_time`) into a column
B) Parse the checkpoint folder
C) Rename every file to include a row ID
D) Use `input_file_name()` from a separate batch job later

**Correct Answer: A**

**Why correct:** The hidden `_metadata` column exposes file path, name, size, and modification time for each row.

**Why the others are wrong:**
- **B** — Checkpoints aren't meant to be parsed for lineage.
- **C** — Renaming files is impractical.
- **D** — A separate job adds complexity; `_metadata` is the supported approach.

Reference: [auto-loader.md](../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 45

*(Section 3: Data Transformation and Modeling (22%))*

A gold table `dim_customer` must have exactly one row per `customer_id`. Which check detects violations?

A) `DESCRIBE DETAIL dim_customer`
B) `SELECT customer_id, COUNT(*) FROM dim_customer GROUP BY customer_id HAVING COUNT(*) > 1`
C) `SELECT * FROM dim_customer WHERE customer_id IS NOT NULL`
D) `SELECT COUNT(*) FROM dim_customer`

**Correct Answer: B**

**Why correct:** Grouping by the key and filtering counts above 1 lists duplicate keys.

**Why the others are wrong:**
- **A** — DESCRIBE DETAIL shows file/table metadata.
- **C** — Non-null keys can still be duplicated.
- **D** — A total row count doesn't reveal duplicates.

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
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **DataFrame** | A table-like object in code (rows and named columns) that Spark processes in parallel. | The main way to transform data in Python/Scala; same engine as SQL. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
<!-- terms:end -->
