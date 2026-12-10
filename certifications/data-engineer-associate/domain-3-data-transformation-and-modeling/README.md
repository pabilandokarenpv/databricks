# Section 3: Data Transformation and Modeling (22%)

The **largest** section (~10 questions). It asks: **"Can you turn raw bronze data into trustworthy
silver and consumable gold — cleaning, joining, reshaping, de-duplicating, aggregating, tuning, and
validating — with PySpark or SQL, and pick the right gold object?"** Expect code snippets.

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
