# Section 3: Data Transformation and Modeling (22%)

The **largest** section (~10 questions). It asks: **"Can you turn raw bronze data into trustworthy
silver and consumable gold — cleaning, joining, reshaping, de-duplicating, aggregating, tuning, and
validating — with PySpark or SQL, and pick the right gold object?"** Expect code snippets.

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Broadcast join** | Sending a small table to every worker so a join needs no shuffle of the big table. | Makes joins of big-with-small tables much faster. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Materialized view** | A table that stores the result of a query and is refreshed (incrementally when possible) as sources change. | Pre-computed joins/aggregates that stay correct, even after upstream updates or deletes. |
| **Streaming table** | A Delta table fed by a stream; each run processes only new input rows. | Incremental ingestion (append-only or CDC) with exactly-once guarantees. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Expectation** | A data-quality rule on a pipeline dataset (e.g. `id IS NOT NULL`) with an action: warn, drop row, or fail. | Catching bad data automatically and measuring quality every run. |
| **MERGE** | SQL upsert: update matching rows, insert new ones (and optionally delete) in one atomic command. | Applying changes or deduplicating into a target table. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Schema evolution** | Allowing a table's columns to change (e.g. new columns) when new data arrives. | Ingestion keeps working when sources add fields. |
| **DataFrame** | A table-like object in code (rows and named columns) that Spark processes in parallel. | The main way to transform data in Python/Scala; same engine as SQL. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Spill** | When data doesn't fit in memory and Spark writes it temporarily to disk. | A sign of too-large partitions or skew; slows queries down. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Driver** | The "manager" machine in a cluster: runs your program and splits the work into tasks. | Coordinates the workers. If you pull too much data back to it (e.g. `collect()`), it runs out of memory. |
| **Worker / executor** | The "worker" machines/processes that actually process chunks of data in parallel. | More workers = more data processed at the same time. |
<!-- terms:end -->

## Why this section is shaped the way it is

This is the daily work of a data engineer. Exam questions show a short PySpark or SQL snippet and
ask what it produces, which line fixes a bug, or which approach meets a requirement. Wrong answers
exploit subtle semantics: `union` vs `unionByName`, `explode` dropping empty arrays,
`dropDuplicates` keeping an arbitrary row, `count(col)` ignoring nulls, a view vs a materialized
view's freshness/cost.

## Plain-English analogies

- **Bronze → silver** = washing and sorting vegetables; **silver → gold** = cooking the dish for a
  specific customer.
- **Broadcast join** = photocopying a small menu for every waiter instead of everyone walking to the
  single menu board (shuffle).
- **Materialized view** = a pre-cooked buffet tray refreshed on schedule; **view** = cooked to order
  every time; **streaming table** = a conveyor that only cooks new orders.
- **Expectations** = quality inspectors on the line (warn, bin, or stop the line).

<!-- visuals:start -->
## What it looks like in Databricks — official images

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

### Figure 3 — Expectations in the pipeline graph

![Pipeline expectations flow graph](https://docs.databricks.com/aws/en/assets/images/flow-graph-c2f8bac291da88399a8d8d13296b7c38.png)

*Source: [Databricks docs — ldp/expectations](https://docs.databricks.com/aws/en/ldp/expectations)*

**How to read it, step by step**

1. Each dataset node in the pipeline graph shows its **expectations** (data-quality constraints).
2. Selecting a dataset shows **records passed / failed** per expectation in the data quality tab.
3. The **data quality** panel shows, per expectation: name, constraint, action (warn/drop/fail), **records passed**, **records failed**, and % failed.
4. The same numbers are stored in the pipeline **event log** (`flow_progress` events → `details:flow_progress.data_quality.expectations`) so you can chart them over time.

**What it means for you:** Quality rules live next to the transformation and are measured on every update — visible data quality instead of a separate test suite that nobody runs. Because metrics land in the event log, you can alert when the failure rate jumps.

**Exam angle:** Associate §3: `CONSTRAINT name EXPECT (cond)` = warn (keep row, count failure).
<!-- visuals:end -->

## Objective map

| Obj | Concept | Doc |
|---|---|---|
| 3.1–3.4 | Cleaning, joins, unions, columns/rows, explode, dedupe, aggregates | [`dataframe-api-and-spark-sql.md`](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [`05-sql-for-data-engineering.md`](../../../00-foundations/05-sql-for-data-engineering.md) |
| 3.5 | Tuning parameters, re-measure | [`performance-tuning-and-spark-ui.md`](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [`07-distributed-computing-and-spark.md`](../../../00-foundations/07-distributed-computing-and-spark.md) |
| 3.6 | Gold objects: MV, view, streaming table, tables | [`medallion-and-dimensional-modeling.md`](../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [`lakeflow-declarative-pipelines.md`](../../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) |
| 3.7 | Quality checks & validation | [`data-quality-expectations.md`](../../../01-databricks-fundamentals/pipelines/data-quality-expectations.md) |
| all | Delta writes, MERGE, schema evolution | [`delta-lake-core.md`](../../../01-databricks-fundamentals/delta-lake/delta-lake-core.md) |

## 3.1 — Clean bronze into silver

```mermaid
flowchart LR
    B[(bronze)] --> T["types: cast / to_timestamp / try_cast"] --> N["nulls: coalesce / fillna / dropna(subset)"] --> S["standardize: trim / lower / regexp_replace"] --> D["dedupe"] --> V["validate"] --> SV[(silver)]
```

```python
silver = (spark.table("main.bronze.customers")
  .withColumn("email", F.lower(F.trim("email")))
  .withColumn("signup_ts", F.to_timestamp("signup_ts"))
  .withColumn("age", F.col("age").cast("int"))
  .fillna({"country": "UNKNOWN"})
  .dropna(subset=["customer_id"]))
silver.write.mode("overwrite").saveAsTable("main.silver.customers")
```

## 3.2 — Combining DataFrames

| Operation | Key behaviour |
|---|---|
| `join(..., "inner")` | Matches only |
| `join(..., "left")` | All left rows; nulls for unmatched |
| `join(F.broadcast(small), key)` | No shuffle of big side |
| Multi-key | `on=["a","b"]` or combined conditions with `&` |
| `crossJoin` | N×M rows |
| `union` | **UNION ALL by position** (keeps dupes) |
| `unionByName` | By column name; `allowMissingColumns=True` |
| SQL `UNION` | Removes duplicates (expensive) |

## 3.3 — Columns, rows, structure

`withColumn`, `withColumnRenamed`, `drop`, `select`, `F.split(...)[i]`, `filter/where`,
`F.explode` (drops null/empty) vs `explode_outer` (keeps), struct field access `col("a.b")`, `a.*`.

## 3.4 — Dedupe & aggregate

| Need | Use |
|---|---|
| Remove identical rows | `dropDuplicates()` / `DISTINCT` |
| One row per key (any) | `dropDuplicates(["key"])` |
| **Latest** row per key | `row_number()` over `partitionBy(key).orderBy(ts desc)` = 1, or `QUALIFY` |
| Count rows / non-null values | `count("*")` / `count(col)` |
| Distinct count fast at scale | `approx_count_distinct` |
| Quick stats | `describe()` / `summary()` (mean, stddev, min, max, quartiles) |

## 3.5 — Tuning parameters and re-measuring

| Parameter | Raise when | Lower when |
|---|---|---|
| `spark.sql.shuffle.partitions` | Shuffle partitions too big → **spill** | Many tiny tasks on small data |
| `spark.sql.autoBroadcastJoinThreshold` | Small-ish dimension isn't broadcast | Broadcast causing driver/executor OOM |
| `spark.executor.memory` | Executors spill/OOM | — |
| `spark.driver.memory` | Driver OOM from collect/broadcast (better: stop collecting) | — |
| `spark.default.parallelism` | RDD ops underutilize cores | — |

Process: **baseline → change one parameter → re-run same workload → compare** (Spark UI/query
profile/run duration). On serverless these are mostly auto-managed.

## 3.6 — Gold layer objects in UC

```mermaid
flowchart TD
    G["Gold need"] --> A{"Expensive aggregation/join,<br/>read many times?"}
    A -->|yes| B{"Source append-only,<br/>result is incremental by nature?"}
    B -->|yes| ST["STREAMING TABLE"]
    B -->|no / sources update| MV["MATERIALIZED VIEW"]
    A -->|"no: light logic,<br/>always current"| V["VIEW"]
    G --> T{"Custom snapshot logic in a job<br/>(CTAS / MERGE)?"} -->|yes| TB["Managed TABLE (BI table)"]
```

| | View | Materialized view | Streaming table | Table |
|---|---|---|---|---|
| Stores results | ❌ | ✅ | ✅ | ✅ |
| Freshness | Query time | Last refresh | Last incremental run | Last write |
| Compute per read | High (runs query) | Low | Low | Low |
| Refresh | n/a | `REFRESH` / schedule / pipeline; incremental when possible | Pipeline update/`REFRESH` | Your job |
| Handles source updates/deletes | ✅ | ✅ | ❌ (append semantics) | Your logic |

## 3.7 — Quality checks & validation

- In pipelines: **expectations** — warn (default), `DROP ROW`, `FAIL UPDATE`; quarantine via inverted
  rules into a separate table.
- On Delta tables: `CHECK` and `NOT NULL` **constraints** (violating write fails entirely).
- Gold validations: key uniqueness, referential integrity (`left_anti` = 0 rows), reconciliation with
  source counts, freshness, accepted values.

## Worked scenarios

1. **Two sources have the same columns in different order; combine keeping all rows.** →
   `unionByName`.
2. **`orders.items` is an array; need one row per item, but orders with empty items must remain.** →
   `explode_outer`.
3. **Keep the most recent record per `customer_id` deterministically.** → `row_number` window, not
   `dropDuplicates(["customer_id"])`.
4. **Dashboard tile shows unique visitors over 2B rows; ±2% acceptable, must be fast.** →
   `approx_count_distinct`.
5. **Join 3 TB fact to 20 MB dimension; big shuffle observed.** → broadcast the dimension (hint or
   threshold).
6. **Daily revenue aggregate queried by 40 dashboards; silver gets late corrections.** →
   **Materialized view**.
7. **Gold "events per minute" from append-only stream, low latency.** → **Streaming table**.
8. **Rows with null `order_id` must never reach silver, but the pipeline must keep running.** →
   expectation `ON VIOLATION DROP ROW` (or quarantine).
9. **Appending a DataFrame with an extra column fails.** → schema enforcement; use `mergeSchema` if the
   column is intended.
10. **Aggregation spills to disk heavily.** → increase `spark.sql.shuffle.partitions` (or rely on
    AQE) / memory-optimized workers; re-measure.

## Common traps

| Trap | Reality |
|---|---|
| `union` matches by name | **By position** |
| `dropDuplicates(["id"])` keeps the latest | Keeps an **arbitrary** row |
| `count(col)` counts all rows | Skips **nulls** |
| A view is cached | A view re-runs its query every time |
| Streaming tables reflect source deletes | Append semantics; use MV or CDC flows |
| `FAIL UPDATE` drops bad rows | It **stops** the update |

## Must-know checklist

- [ ] Read PySpark/SQL for cleaning, joins (incl. broadcast, multi-key, cross), unions, explode
- [ ] Latest-per-key with windows / QUALIFY
- [ ] approx_count_distinct, describe/summary
- [ ] Four tuning parameters + re-measure loop
- [ ] View vs MV vs streaming table vs table for gold
- [ ] Expectations actions and quarantine; Delta constraints

Labs: [`labs.md`](labs.md) · Practice: [`../practice-questions/domain-3-questions.md`](../practice-questions/domain-3-questions.md)
