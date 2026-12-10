# Associate — Section 3: Data Transformation and Modeling — Practice Questions (10)

Covers [Section 3 (22%)](../domain-3-data-transformation-and-modeling/README.md). Each question is followed immediately by the correct answer, why it's right, and why every other option is wrong. Work them right after studying the section; a miss means re-read the linked doc.

---

## Question 1

*(Section 3: Data Transformation and Modeling (22%))*

Two source systems produce customer DataFrames with the same columns but in a different column order. A data engineer writes `combined = crm_df.union(billing_df)` and finds emails appearing in the `phone` column. What should they use instead?

A) `crm_df.join(billing_df, 'customer_id', 'outer')`
B) `crm_df.union(billing_df).distinct()`
C) `crm_df.unionByName(billing_df)`
D) `crm_df.crossJoin(billing_df)`

**Correct Answer: C**

**Why correct:** `union` matches columns by position; `unionByName` matches by column name, fixing the misalignment while keeping all rows.

**Why the others are wrong:**
- **A** — An outer join merges columns side by side rather than stacking rows, changing the shape of the data.
- **B** — `distinct` removes duplicates but still aligns columns by position, so data stays in the wrong columns.
- **D** — A cross join produces every combination of rows — not a union.

Reference: [dataframe-api-and-spark-sql.md](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 2

*(Section 3: Data Transformation and Modeling (22%))*

A silver table must keep only the most recent record for each `device_id`, based on `updated_at`. Which approach guarantees the latest record is kept?

A) `df.groupBy('device_id').agg(F.max('updated_at'))`
B) `df.dropDuplicates(['device_id'])`
C) `df.orderBy(F.desc('updated_at')).dropDuplicates(['device_id'])`
D) Add `row_number()` over a window partitioned by `device_id` ordered by `updated_at` descending, and keep rows where it equals 1

**Correct Answer: D**

**Why correct:** A window with `row_number()` deterministically ranks records per key by timestamp, so filtering for 1 keeps exactly the latest full record.

**Why the others are wrong:**
- **A** — This returns only the max timestamp per device, losing all other columns of the latest record.
- **B** — `dropDuplicates` keeps an arbitrary row per key — not necessarily the latest.
- **C** — Distributed `dropDuplicates` doesn't respect a prior `orderBy`, so the kept row is still not guaranteed to be the latest.

Reference: [dataframe-api-and-spark-sql.md](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 3

*(Section 3: Data Transformation and Modeling (22%))*

A dashboard tile shows the number of unique visitors over 3 billion page-view rows. The business accepts roughly 2% error but the query must be fast and cheap. Which function should be used?

A) `count(visitor_id)`
B) `count(DISTINCT visitor_id)`
C) `sum(visitor_id)`
D) `approx_count_distinct(visitor_id)`

**Correct Answer: D**

**Why correct:** `approx_count_distinct` uses HyperLogLog to estimate distinct counts with small, configurable error at a fraction of the cost of an exact distinct count.

**Why the others are wrong:**
- **A** — `count(col)` counts non-null rows, not unique visitors.
- **B** — Exact distinct counting over billions of rows requires a large shuffle and is expensive.
- **C** — Summing IDs is meaningless for counting visitors.

Reference: [dataframe-api-and-spark-sql.md](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 4

*(Section 3: Data Transformation and Modeling (22%))*

A job joins a 4 TB `sales` fact table with a 25 MB `stores` dimension. The Spark UI shows both sides being shuffled in a sort-merge join. What is the most effective change?

A) Broadcast the `stores` table (e.g., `F.broadcast(stores)` or raise `spark.sql.autoBroadcastJoinThreshold` above its size)
B) Repartition `sales` by `store_id` before the join
C) Increase `spark.sql.shuffle.partitions` to 4000
D) Cache the `sales` table before the join

**Correct Answer: A**

**Why correct:** Broadcasting the small dimension to every executor allows a broadcast hash join, eliminating the shuffle of the 4 TB fact table.

**Why the others are wrong:**
- **B** — Repartitioning itself is a full shuffle of the large table.
- **C** — More shuffle partitions still shuffle 4 TB; it may reduce spill but not avoid the shuffle.
- **D** — Caching 4 TB doesn't remove the join shuffle and consumes memory.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 5

*(Section 3: Data Transformation and Modeling (22%))*

After an aggregation-heavy job slows down, the Spark UI shows large 'Spill (Disk)' values for the aggregation stage while task durations are fairly uniform. Which tuning change should be tried first (then re-measured)?

A) Lower `spark.sql.autoBroadcastJoinThreshold` to -1
B) Increase `spark.driver.memory`
C) Increase `spark.sql.shuffle.partitions` (or let AQE auto-tune) so each task handles less data
D) Decrease `spark.sql.shuffle.partitions` to 8

**Correct Answer: C**

**Why correct:** Spill means each task's partition doesn't fit in executor memory; more (smaller) shuffle partitions reduce per-task data. The change should be validated by re-running and comparing metrics.

**Why the others are wrong:**
- **A** — Disabling broadcast joins doesn't address memory pressure in an aggregation stage.
- **B** — Spill happens on executors; the driver's memory isn't the bottleneck here.
- **D** — Fewer partitions make each task larger, worsening spill.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 6

*(Section 3: Data Transformation and Modeling (22%))*

A gold table of daily revenue by region is read by 60 dashboards throughout the day. The silver source receives late corrections and occasional deletes. Which Unity Catalog object best fits the gold layer?

A) A materialized view, refreshed on a schedule
B) A standard view
C) A streaming table
D) A temporary view

**Correct Answer: A**

**Why correct:** A materialized view stores precomputed results for fast, cheap reads and on refresh reflects the current state of its sources, including updates and deletes (incrementally when possible).

**Why the others are wrong:**
- **B** — A standard view re-runs the aggregation for every one of the 60 dashboards' queries.
- **C** — Streaming tables assume append-only input; corrections and deletes in silver wouldn't be reflected correctly.
- **D** — Temporary views are session-scoped and not shareable with dashboards.

Reference: [medallion-and-dimensional-modeling.md](../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 7

*(Section 3: Data Transformation and Modeling (22%))*

In a Lakeflow Spark Declarative Pipeline, a gold dataset counts click events per minute from an append-only silver stream and must be updated with minimal latency and cost per new event. Which dataset type is most suitable?

A) A streaming table
B) A materialized view with a full recompute
C) A standard view
D) A Delta table rewritten by a nightly CTAS

**Correct Answer: A**

**Why correct:** Streaming tables process each new input row once, incrementally — ideal for append-only sources and low latency.

**Why the others are wrong:**
- **B** — Full recomputation re-processes all history on every refresh.
- **C** — A view recomputes on every query and isn't persisted.
- **D** — A nightly CTAS can't meet a low-latency requirement.

Reference: [lakeflow-declarative-pipelines.md](../../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 8

*(Section 3: Data Transformation and Modeling (22%))*

In a declarative pipeline, rows with a null `order_id` are useless and should be removed from silver, but the pipeline must keep running. Rows with a missing `country` should be kept but counted. Which expectations implement this?

A) Both constraints with `ON VIOLATION FAIL UPDATE`
B) A Delta `CHECK (order_id IS NOT NULL AND country IS NOT NULL)` constraint on the silver table
C) `CONSTRAINT id EXPECT (order_id IS NOT NULL) ON VIOLATION FAIL UPDATE` and `CONSTRAINT cty EXPECT (country IS NOT NULL) ON VIOLATION DROP ROW`
D) `CONSTRAINT id EXPECT (order_id IS NOT NULL) ON VIOLATION DROP ROW` and `CONSTRAINT cty EXPECT (country IS NOT NULL)`

**Correct Answer: D**

**Why correct:** `DROP ROW` removes invalid rows while continuing; an expectation with no action is warn-only — rows are kept and violations are recorded in metrics.

**Why the others are wrong:**
- **A** — Failing on either rule stops the pipeline instead of continuing.
- **B** — A `CHECK` constraint fails the entire write if any row violates it, and can't keep rows while counting violations.
- **C** — `FAIL UPDATE` stops the pipeline, and dropping rows with missing country loses data that should be kept.

Reference: [data-quality-expectations.md](../../../01-databricks-fundamentals/pipelines/data-quality-expectations.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 9

*(Section 3: Data Transformation and Modeling (22%))*

A data engineer appends a DataFrame that contains a new column `discount_code` to an existing Delta table and receives an error about a schema mismatch. The new column is intended and should be added. What is the correct fix?

A) Run `VACUUM` on the table before the append
B) Write with `.option('mergeSchema', 'true')`
C) Write with `.mode('overwrite')` and no options
D) Drop the `discount_code` column before writing

**Correct Answer: B**

**Why correct:** Delta enforces the table schema by default; enabling `mergeSchema` evolves the table schema to add the new column during the append.

**Why the others are wrong:**
- **A** — `VACUUM` removes old files and has nothing to do with schema enforcement.
- **C** — Overwrite without `overwriteSchema` still enforces the schema and would also delete existing data.
- **D** — Dropping the column loses data that's intended to be kept.

Reference: [delta-lake-core.md](../../../01-databricks-fundamentals/delta-lake/delta-lake-core.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

## Question 10

*(Section 3: Data Transformation and Modeling (22%))*

A data engineer needs basic statistics (count, mean, standard deviation, min, max, and quartiles) for the numeric columns of a silver DataFrame to sanity-check a new load. Which single method provides all of these?

A) `df.describe()`
B) `df.agg(F.avg('*'))`
C) `df.count()`
D) `df.summary()`

**Correct Answer: D**

**Why correct:** `summary()` returns count, mean, stddev, min, the 25%/50%/75% percentiles, and max by default.

**Why the others are wrong:**
- **A** — `describe()` provides count, mean, stddev, min, max — but not quartiles.
- **B** — `avg('*')` isn't valid for computing all of these statistics.
- **C** — `count()` returns only the row count.

Reference: [dataframe-api-and-spark-sql.md](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../domain-3-data-transformation-and-modeling/README.md)

---

<!-- visuals:start -->
---

## Visual review — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Medallion architecture — bronze → silver → gold

![Medallion architecture: bronze, silver, gold layers](https://docs.databricks.com/aws/en/assets/images/medallion-architecture-15e2d57ad70d28b1701dda4f7271d862.png)

*Source: [Databricks docs — lakehouse/medallion](https://docs.databricks.com/aws/en/lakehouse/medallion)*

**How to read it, step by step**

1. **Left: sources** (batch files, streams, databases) land in **bronze**: raw data kept as-is, with ingestion metadata, full history.
2. **Silver**: cleaned, de-duplicated, type-cast, joined and conformed — the trustworthy "single version of the facts".
3. **Gold**: business-level aggregates and dimensional models built for a specific use (dashboards, ML features, reports).
4. **Right: consumers** — BI/reporting, data science/ML, streaming analytics — mostly read gold (sometimes silver).

**What it means for you:** Each layer raises quality one step and has one job. Because bronze keeps the raw data, you can always rebuild silver and gold when logic changes — no need to re-extract from the source.

**Exam angle:** Associate §3 / Professional §9: where should de-duplication, type casting and joins happen? → **silver**. Aggregates for BI? → **gold**. Raw, append-only, replayable? → **bronze**.

### Figure 2 — Lakeflow Spark Declarative Pipelines — core concepts

![How the core concepts of pipelines relate to each other](https://docs.databricks.com/aws/en/assets/images/dlt-core-concepts-6bc9894d3682035cadac19f3980875ae.png)

*Source: [Databricks docs — ldp/concepts](https://docs.databricks.com/aws/en/ldp/concepts)*

**How to read it, step by step**

1. A **pipeline** is the unit you deploy and run; it contains source code files (SQL/Python).
2. Inside, **flows** move data from **sources** to **targets**.
3. Targets are **streaming tables** (incremental, append/CDC), **materialized views** (results kept up to date, recomputed incrementally when possible) and **sinks** (Kafka, external Delta).
4. The engine builds a **dependency graph (DAG)** from your definitions and runs everything in the right order.

**What it means for you:** You declare *what* each dataset is; the pipeline works out *order, incrementality, retries and infrastructure*.

**Exam angle:** Associate §3 / Professional §2–3: streaming table for append-only/CDC ingest; materialized view for aggregates/joins over changing data.
<!-- visuals:end -->

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **DataFrame** | A table-like object in code (rows and named columns) that Spark processes in parallel. | The main way to transform data in Python/Scala; same engine as SQL. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Spark UI** | The web pages showing what Spark did: jobs, stages, tasks, memory, shuffles. | Diagnosing slow or failing jobs (skew, spill, OOM). |
| **Broadcast join** | Sending a small table to every worker so a join needs no shuffle of the big table. | Makes joins of big-with-small tables much faster. |
| **Worker / executor** | The "worker" machines/processes that actually process chunks of data in parallel. | More workers = more data processed at the same time. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
<!-- terms:end -->
