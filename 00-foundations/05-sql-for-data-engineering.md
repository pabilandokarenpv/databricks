# SQL for Data Engineering — Joins, Aggregations, Window Functions, CTEs, MERGE, Nulls

> **Appears in:** Foundation for [Associate](../certifications/data-engineer-associate/README.md) Section 3 (joins, unions, dedupe, aggregates) and [Professional](../certifications/data-engineer-professional/README.md) Section 3.1 (window functions, joins, aggregations at scale). Every SQL snippet on both exams uses this.

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **MERGE** | SQL upsert: update matching rows, insert new ones (and optionally delete) in one atomic command. | Applying changes or deduplicating into a target table. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Databricks SQL** | Databricks' data-warehouse experience: SQL editor, warehouses, dashboards, alerts. | Analytics and BI directly on lakehouse tables. |
| **Materialized view** | A table that stores the result of a query and is refreshed (incrementally when possible) as sources change. | Pre-computed joins/aggregates that stay correct, even after upstream updates or deletes. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **DataFrame** | A table-like object in code (rows and named columns) that Spark processes in parallel. | The main way to transform data in Python/Scala; same engine as SQL. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
<!-- terms:end -->

## Definition

**SQL** (Structured Query Language) is the declarative language for asking questions of tabular
data: you describe *what* result you want, and the engine decides *how* to compute it. On
Databricks, SQL runs on the same engine as PySpark — the two are interchangeable for most
transformations.

## Plain-English Analogy

SQL is ordering at a restaurant: you say "a medium steak with fries, no onions" (the result),
not "light the grill to 230°C, flip at 4 minutes" (the procedure). The kitchen (query
optimizer) picks the procedure.

## Purpose

Most data-engineering transformations — cleaning, joining, aggregating, de-duplicating, upserting
— are expressible in SQL, which analysts, engineers, and tools all understand. The exams show
code and ask what it returns or which statement achieves a goal.

## How It Works — logical order of a SELECT

People write SQL top-down, but the engine evaluates it in this logical order. Knowing it explains
why you can't use a `SELECT` alias inside `WHERE`, and why `QUALIFY` exists.

```mermaid
flowchart LR
    A["1 FROM / JOIN"] --> B["2 WHERE<br/>(row filter)"] --> C["3 GROUP BY"] --> D["4 HAVING<br/>(group filter)"] --> E["5 window functions"] --> F["6 QUALIFY<br/>(window filter)"] --> G["7 SELECT<br/>(projection, aliases)"] --> H["8 DISTINCT"] --> I["9 ORDER BY"] --> J["10 LIMIT"]
```

1. Build the row set (`FROM`, `JOIN`).
2. Drop rows (`WHERE`) — aggregates don't exist yet, so `WHERE SUM(x) > 10` is invalid.
3. Group, then filter groups (`HAVING SUM(x) > 10`).
4. Compute window functions over the remaining rows; filter on them with `QUALIFY`.
5. Project columns, de-duplicate, sort, limit.

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Query history — the query summary panel

![Query execution summary simple view](https://docs.databricks.com/aws/en/assets/images/query-profile-summary-4e219e1124680c6f61b9a3bc426072c9.png)

*Source: [Databricks docs — sql/user/queries/query-profile](https://docs.databricks.com/aws/en/sql/user/queries/query-profile)*

**How to read it, step by step**

1. Open **Query History**, click a query: the panel shows **status, duration, rows returned, bytes read**, and which **warehouse/compute** ran it.
2. The time breakdown splits **scheduling / waiting for compute**, **optimizing**, and **executing** — tells you whether the problem is the query or a queue.
3. Metrics such as *bytes read from cache* and *files/partitions pruned* show whether data skipping worked.

**What it means for you:** First stop when "the dashboard is slow": is time spent queuing (scale the warehouse) or executing (fix the query/table layout)?

**Exam angle:** Associate §6 / Professional §4–5: use **query history + query profile** to diagnose slow SQL; long queue time → increase warehouse size/max clusters.

### Figure 2 — The query profile — operator-level details

![Query profile details](https://docs.databricks.com/aws/en/assets/images/query-profile-details-432767aba97d9a4a5fb7d5d7c8a396f4.png)

*Source: [Databricks docs — sql/user/queries/query-profile](https://docs.databricks.com/aws/en/sql/user/queries/query-profile)*

**How to read it, step by step**

1. **See query profile** opens a graph (tree) of **operators**: scans, filters, joins, aggregations, exchanges (shuffles).
2. Each node shows **time spent, rows in/out, memory, spill**; the most expensive nodes are highlighted.
3. Click a **scan** node to see files read vs pruned; click a **join** to see the strategy (broadcast vs shuffle hash/sort-merge).

**What it means for you:** This is the SQL-warehouse equivalent of the Spark UI's SQL tab. Look for the fattest node: a full scan (add clustering / filters), a huge shuffle (skew or missing broadcast), or spill to disk (more memory / fix skew).

**Exam angle:** Professional §4–5: identify **spill, skew, exploding joins, missing pruning** from the query profile.
<!-- visuals:end -->

## Key Concepts

### Joins

```mermaid
flowchart TB
    subgraph J["Join types (L = left, R = right)"]
        I["INNER: rows with a match in both"]
        LJ["LEFT [OUTER]: all L rows, R columns NULL when no match"]
        RJ["RIGHT [OUTER]: all R rows"]
        FJ["FULL [OUTER]: all rows from both"]
        CJ["CROSS: every L × every R (cartesian)"]
        SJ["LEFT SEMI: L rows that HAVE a match (no R columns)"]
        AJ["LEFT ANTI: L rows that have NO match"]
    end
```

| Join | Returns | Typical use |
|---|---|---|
| `INNER` | Matching rows only | Orders with a known customer |
| `LEFT` | All left rows + matches | Keep all orders even if the customer is missing |
| `FULL OUTER` | Everything | Reconciliation between two systems |
| `CROSS` | Cartesian product | Generate every date × store combination (careful: N×M rows) |
| `LEFT SEMI` | Left rows that exist in right | "Customers who ordered" without duplicating per order |
| `LEFT ANTI` | Left rows missing in right | "New records not yet in target", orphan detection |

**Multi-key join**: `ON a.order_id = b.order_id AND a.line_no = b.line_no`.

**Join traps:** duplicate keys on the right side *multiply* left rows (fan-out); `NULL = NULL` is
not true, so NULL keys never match (use `<=>`, the null-safe equal operator, if needed).

### UNION vs UNION ALL

| | `UNION ALL` | `UNION` (= `UNION DISTINCT`) |
|---|---|---|
| Duplicates | Kept | Removed |
| Cost | Cheap (no shuffle) | Expensive (de-dup shuffle) |
| Column matching | **By position** | By position |

In PySpark, `df1.union(df2)` behaves like **UNION ALL** (keeps duplicates, matches by position);
`unionByName` matches columns **by name** (and `allowMissingColumns=True` fills gaps with NULL).

### Aggregations

| Function | Note |
|---|---|
| `COUNT(*)` | Counts rows, including NULLs |
| `COUNT(col)` | Counts **non-NULL** values of `col` |
| `COUNT(DISTINCT col)` | Exact distinct — expensive at scale |
| `approx_count_distinct(col)` | HyperLogLog estimate — fast, small error (default rsd ≈ 5%) |
| `SUM`, `AVG`, `MIN`, `MAX` | Ignore NULLs |
| `percentile_approx`, `median` | Approximate quantiles |
| `collect_list` / `collect_set` | Gather values into an array (set = de-duplicated) |
| `count_if(cond)`, `sum(CASE WHEN ...)` | Conditional aggregation |
| `GROUP BY ROLLUP / CUBE / GROUPING SETS` | Subtotals and grand totals |

### Window functions

A window function computes a value **for each row** using a set of related rows (the window)
**without collapsing rows** like `GROUP BY` does.

```sql
function(...) OVER (
  PARTITION BY <group columns>      -- restart the calculation per group
  ORDER BY <sort columns>           -- order within the group
  ROWS BETWEEN <start> AND <end>    -- optional frame (running totals, moving averages)
)
```

| Function | Result |
|---|---|
| `ROW_NUMBER()` | 1,2,3,4 — unique, no ties (used for **dedupe / latest record**) |
| `RANK()` | 1,2,2,4 — ties share, gaps after |
| `DENSE_RANK()` | 1,2,2,3 — ties share, no gaps |
| `LAG(col, n)` / `LEAD(col, n)` | Previous / next row's value |
| `SUM(x) OVER (... ROWS UNBOUNDED PRECEDING)` | Running total |
| `AVG(x) OVER (... ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)` | 7-row moving average |
| `FIRST_VALUE` / `LAST_VALUE` | First/last in frame |
| `NTILE(n)` | Bucket into n groups |

```mermaid
flowchart LR
    subgraph P1["PARTITION customer=C1 (ORDER BY ts DESC)"]
        a1["ts=10:05 → row_number 1 ✅ keep"]
        a2["ts=09:00 → 2"]
        a3["ts=08:30 → 3"]
    end
    subgraph P2["PARTITION customer=C2"]
        b1["ts=11:00 → 1 ✅ keep"]
        b2["ts=07:10 → 2"]
    end
```

The diagram shows the **"latest record per key"** pattern: partition by the key, order by
timestamp descending, keep `row_number = 1`. This is the most common dedupe pattern on both exams.

### Common Table Expressions (CTEs)

```sql
WITH latest AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY updated_at DESC) AS rn
  FROM bronze.customers
)
SELECT * EXCEPT (rn) FROM latest WHERE rn = 1;
```

Same with `QUALIFY` (Databricks SQL supports it):

```sql
SELECT * FROM bronze.customers
QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY updated_at DESC) = 1;
```

### NULL handling

| Need | Expression |
|---|---|
| Replace NULL | `COALESCE(col, 'unknown')`, `ifnull`, `nvl` |
| Test | `col IS NULL` (never `= NULL`) |
| Null-safe equality | `a <=> b` |
| Division safely | `try_divide(a, b)` returns NULL instead of erroring |
| Safe cast | `try_cast('abc' AS INT)` → NULL instead of error |
| Drop rows with NULLs (PySpark) | `df.dropna(subset=[...])`, fill: `df.fillna({...})` |

### DML for data engineers

| Statement | Purpose |
|---|---|
| `INSERT INTO t SELECT ...` | Append |
| `INSERT OVERWRITE t SELECT ...` | Replace contents (atomic in Delta) |
| `CREATE OR REPLACE TABLE t AS SELECT ...` (CTAS) | Create/replace table from a query |
| `UPDATE t SET ... WHERE ...` | Change rows |
| `DELETE FROM t WHERE ...` | Remove rows |
| `MERGE INTO target USING source ON ... WHEN MATCHED ... WHEN NOT MATCHED ...` | **Upsert** — the core incremental pattern |

```sql
MERGE INTO silver.customers AS t
USING updates AS s
  ON t.customer_id = s.customer_id
WHEN MATCHED AND s.op = 'DELETE' THEN DELETE
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED AND s.op <> 'DELETE' THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;   -- optional: target rows missing from the source
```

`MERGE` fails if **multiple source rows match the same target row** — de-duplicate the source
first (window function above). That exact error is a classic exam scenario.

### Views

| Object | Stores data? | Refresh |
|---|---|---|
| View | No — query runs every time | Always current |
| Temporary view | No, session-scoped | Disappears with the session |
| Materialized view | **Yes**, pre-computed | Refreshed (incrementally when possible) |

## Use Cases

- Latest record per key (dedupe) → `ROW_NUMBER` / `QUALIFY`.
- Sessionization, gaps → `LAG`.
- Running revenue → windowed `SUM`.
- Upsert daily changes → `MERGE`.
- "Rows in source not yet in target" → `LEFT ANTI JOIN`.

## When NOT to use it

- Don't `COUNT(DISTINCT)` billions of values for a dashboard tile when ±2% is fine — use
  `approx_count_distinct`.
- Don't `UNION` when duplicates are impossible or wanted — `UNION ALL` avoids a shuffle.
- Don't `CROSS JOIN` large tables unless the cartesian product is the goal.

## Why It's Important

- **Real world:** most production transformations on Databricks are SQL (Databricks SQL,
  declarative pipelines in SQL, dbt).
- **Exam:** Associate 3.2–3.4 and Professional 3.1 test these directly with code snippets.

## Hands-on Lab

Use the `samples.tpch` catalog in Databricks Free Edition: write (1) a `LEFT ANTI JOIN` to find
customers without orders, (2) a `ROW_NUMBER` latest-order-per-customer, (3) a 7-day moving
average of order totals, (4) a `MERGE` from a small updates table. Steps:
[`../labs/README.md`](../labs/README.md).

## Exam Tips

- `union` in PySpark keeps duplicates and matches **by position**; use `unionByName` to match by
  name.
- `COUNT(col)` skips NULLs; `COUNT(*)` doesn't.
- "Approximate distinct users, fast" → `approx_count_distinct`.
- "MERGE fails: multiple source rows matched" → de-duplicate the source.
- Filter on a window function → `QUALIFY` (or a CTE/subquery), not `WHERE`.

## Related Terms

[DataFrame API & Spark SQL on Databricks](../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) ·
[Delta Lake DML](../01-databricks-fundamentals/delta-lake/delta-lake-core.md) ·
[Data modeling](04-data-modeling.md)
