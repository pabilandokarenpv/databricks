# DataFrame API & Spark SQL — Reading, Cleaning, Joining, Reshaping, Deduplicating, Aggregating, Window Functions, Nested Data

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 3.1–3.4 (clean bronze→silver, joins/unions, column/row manipulation, explode, dedupe, aggregations) · [Professional](../../certifications/data-engineer-professional/README.md) Section 3.1 (window functions, joins, aggregations at scale), 1.11 (`DataFrame.transform`)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **DataFrame** | A table-like object in code (rows and named columns) that Spark processes in parallel. | The main way to transform data in Python/Scala; same engine as SQL. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **VARIANT** | A column type that stores semi-structured JSON efficiently. | Ingest JSON with changing shape without breaking the schema; query fields with `:` paths. |
| **Skew** | When one key/partition has far more data than the others, so one task runs much longer. | Explains "99% done, one task still running". Fixed with AQE skew handling, salting or broadcasting. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **UDF** | User-defined function — your own function callable in SQL or DataFrames. | Custom logic Spark doesn't have built in (prefer built-ins when possible — they're faster). |
<!-- terms:end -->

## Definition

A **DataFrame** is a distributed table with named, typed columns. You manipulate it with the
**PySpark DataFrame API** or **Spark SQL** — they compile to the same plan. This page is the
practical cookbook of operations both exams show as code.

## Plain-English Analogy

A spreadsheet that's too big for one computer, where every formula you write is applied to all
rows in parallel by a team — and where you describe the formula, not the loop.

## How It Works — a bronze → silver cleaning pipeline

```mermaid
flowchart LR
    B[(bronze.orders_raw<br/>strings, nulls, dupes, nested JSON)] --> C1["cast types<br/>trim/lower"]
    C1 --> C2["handle nulls<br/>(fill / drop / default)"]
    C2 --> C3["explode arrays<br/>flatten structs"]
    C3 --> C4["deduplicate<br/>(latest per key)"]
    C4 --> C5["validate<br/>(filters / expectations)"]
    C5 --> S[(silver.orders)]
```

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Spark UI — SQL / DataFrame tab

![Spark UI SQL tab](https://spark.apache.org/docs/latest/img/webui-sql-tab.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. Lists every SQL/DataFrame query with duration and the jobs it triggered.
2. Each row: query description, submitted time, duration and the job IDs it ran.
3. Click a query to open its **plan visualization** with per-operator metrics.

**What it means for you:** Maps *your query* (rather than a job number) to its execution — the best entry point for DataFrame/SQL performance work.

**Exam angle:** Professional §5.

### Figure 2 — Spark UI — physical plan with per-operator metrics

![Spark UI SQL plan visualization](https://spark.apache.org/docs/latest/img/webui-sql-dag.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. Boxes are operators (Scan, Filter, Exchange = shuffle, SortMergeJoin/BroadcastHashJoin, HashAggregate).
2. Each box shows rows output, time, data size, spill.
3. **Exchange** nodes are shuffles; **BroadcastExchange** means a small table was sent to every executor.

**What it means for you:** Read bottom-up: where do row counts explode (bad join) or stay high after a filter (no pruning)?

**Exam angle:** Professional §5: identify join strategy and pushed-down filters from the plan (`EXPLAIN` gives the same in text).
<!-- visuals:end -->

## Code You Should Recognize

### Reading & writing

```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window

df = spark.read.table("main.bronze.orders_raw")              # or spark.table(...)
df = spark.sql("SELECT * FROM main.bronze.orders_raw")

(df.write.mode("append").saveAsTable("main.silver.orders"))      # append | overwrite | error(default) | ignore
(df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("main.silver.orders"))
```

### Cleaning (Associate 3.1)

```python
silver = (df
  .withColumn("order_id", F.trim("order_id"))
  .withColumn("email", F.lower(F.col("email")))
  .withColumn("amount", F.col("amount").cast("decimal(12,2)"))
  .withColumn("order_ts", F.to_timestamp("order_ts", "yyyy-MM-dd HH:mm:ss"))
  .withColumn("country", F.coalesce(F.col("country"), F.lit("UNKNOWN")))
  .fillna({"discount": 0})
  .dropna(subset=["order_id"])                       # drop rows with null key
  .filter(F.col("amount") >= 0))
```

```sql
SELECT trim(order_id) AS order_id,
       lower(email) AS email,
       CAST(amount AS DECIMAL(12,2)) AS amount,
       to_timestamp(order_ts, 'yyyy-MM-dd HH:mm:ss') AS order_ts,
       coalesce(country, 'UNKNOWN') AS country,
       try_cast(qty AS INT) AS qty          -- NULL instead of error on bad values
FROM main.bronze.orders_raw
WHERE order_id IS NOT NULL;
```

### Column & row manipulation (Associate 3.3)

| Need | PySpark | SQL |
|---|---|---|
| Add column | `withColumn("x", expr)` / `withColumns({...})` | `SELECT *, expr AS x` |
| Rename | `withColumnRenamed("a","b")` | `a AS b` |
| Drop | `drop("a","b")` | `SELECT * EXCEPT (a, b)` |
| Select subset | `select("a", F.col("b"))` | `SELECT a, b` |
| Split string | `F.split("full_name", " ")[0]` | `split(full_name, ' ')[0]` |
| Filter | `filter(cond)` / `where(cond)` | `WHERE cond` |
| Conditional | `F.when(c, v).otherwise(v2)` | `CASE WHEN c THEN v ELSE v2 END` |
| Explode array → rows | `F.explode("items")` (drops empty/null), `explode_outer` keeps them | `explode(items)`, `LATERAL VIEW explode(...)` |
| Struct field | `F.col("address.city")` | `address.city` |
| JSON string → struct | `F.from_json("payload", schema)` | `from_json(payload, 'a INT, b STRING')` |
| JSON string field | — | `payload:customer.id` (colon syntax on STRING/VARIANT) |
| Flatten all struct fields | `select("addr.*")` | `addr.*` |

```python
# Explode an array of line items into one row per item
lines = (orders
  .select("order_id", F.explode("items").alias("item"))
  .select("order_id", "item.sku", "item.qty", "item.price"))
```

### Joins and unions (Associate 3.2)

```python
orders.join(customers, on="customer_id", how="inner")
orders.join(customers, on="customer_id", how="left")
orders.join(F.broadcast(dim_store), "store_id")                                # broadcast join
orders.join(shipments, on=["order_id", "line_no"], how="inner")                # multi-key
orders.join(shipments, (orders.order_id == shipments.oid) & (orders.ln == shipments.ln), "left")
dates.crossJoin(stores)                                                         # cartesian
new_rows = incoming.join(target, "id", "left_anti")                             # not yet in target

a.union(b)            # UNION ALL semantics, by POSITION
a.unionByName(b)      # by column NAME
a.unionByName(b, allowMissingColumns=True)
a.union(b).distinct() # UNION (dedupe)
```

> Trap: after `orders.join(customers, orders.id == customers.id)` (expression join) both `id`
> columns remain → ambiguous column errors; joining with `on="id"` keeps one.

### Deduplication (Associate 3.4)

```python
df.dropDuplicates()                          # exact duplicate rows
df.dropDuplicates(["order_id"])              # one arbitrary row per key (non-deterministic which!)

# Deterministic: keep the latest per key
w = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc())
latest = (df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn"))
```

```sql
SELECT * FROM bronze.orders
QUALIFY row_number() OVER (PARTITION BY order_id ORDER BY updated_at DESC) = 1;
```

### Aggregations (Associate 3.4)

```python
(df.groupBy("country")
   .agg(F.count("*").alias("orders"),
        F.countDistinct("customer_id").alias("customers_exact"),
        F.approx_count_distinct("customer_id").alias("customers_approx"),   # HyperLogLog, fast
        F.avg("amount").alias("avg_amount"),
        F.sum("amount").alias("revenue")))

df.describe("amount").show()      # count, mean, stddev, min, max
df.summary().show()               # + quartiles (25%, 50%, 75%)
```

### Window functions (Professional 3.1)

```python
w_cust = Window.partitionBy("customer_id").orderBy("order_ts")
df = (df
  .withColumn("order_seq", F.row_number().over(w_cust))
  .withColumn("prev_amount", F.lag("amount", 1).over(w_cust))
  .withColumn("running_total", F.sum("amount").over(w_cust.rowsBetween(Window.unboundedPreceding, 0)))
  .withColumn("rank_in_country", F.dense_rank().over(Window.partitionBy("country").orderBy(F.desc("amount")))))
```

Performance note at scale: a window **partitioned by a skewed key** (or with no `partitionBy` →
everything into one partition!) is a classic bottleneck — always partition windows.

### Higher-order functions (arrays without exploding)

```sql
SELECT order_id,
       transform(items, i -> i.qty * i.price) AS line_totals,
       filter(items, i -> i.qty > 0)          AS valid_items,
       aggregate(items, 0D, (acc, i) -> acc + i.qty * i.price) AS order_total,
       exists(items, i -> i.sku = 'X1')       AS has_x1
FROM silver.orders;
```

### `DataFrame.transform` for composable, testable steps (Professional 1.11)

```python
def clean(df):     return df.dropna(subset=["order_id"])
def enrich(df):    return df.withColumn("order_date", F.to_date("order_ts"))

result = raw.transform(clean).transform(enrich)
```

### Pivot / unpivot

```python
df.groupBy("store").pivot("month").sum("revenue")
```

```sql
SELECT * FROM monthly UNPIVOT (revenue FOR month IN (jan, feb, mar));
```

## Use Cases

- Bronze JSON with arrays → explode → silver line items.
- Two source systems with different column orders → `unionByName`.
- Customer table with daily snapshots → latest record per customer via `row_number`.

## When NOT to

- `dropDuplicates(["key"])` when you need a **specific** row (e.g. latest) — use a window.
- `countDistinct` on billions for a dashboard → `approx_count_distinct`.
- Window without `partitionBy` on big data.

## Why It's Important

- **Exam:** this is the heart of Associate Section 3 (22%) and Professional Section 3.

## Hands-on Lab

Build silver from a nested JSON bronze table: cast, fill nulls, explode items, dedupe latest,
aggregate — see [Associate Domain 3 labs](../../certifications/data-engineer-associate/domain-3-data-transformation-and-modeling/labs.md).

## Exam Tips

- `union` = by position, keeps dupes; `unionByName` = by name.
- `explode` drops null/empty arrays; `explode_outer` keeps the parent row.
- `dropDuplicates(subset)` keeps an arbitrary row; latest-per-key needs `row_number`.
- `count("*")` vs `count(col)` (nulls).
- `approx_count_distinct` for fast estimates.

## Related Terms

[SQL foundations](../../00-foundations/05-sql-for-data-engineering.md) · [UDFs](udfs-and-functions.md) ·
[VARIANT & semi-structured](../advanced/semi-structured-variant-and-ai-functions.md) ·
[Performance](performance-tuning-and-spark-ui.md)
