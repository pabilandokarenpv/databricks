# UDFs — SQL UDFs, Unity Catalog Functions, Python UDFs, Pandas (Vectorized) UDFs, Batch Python UDFs

> **Appears in:** [Professional](../../certifications/data-engineer-professional/README.md) Section 1.3 (develop UDFs in Pandas, Python, and SQL, including Unity Catalog functions, under given constraints) · [Associate](../../certifications/data-engineer-associate/README.md) Section 7.3 (masks/filters are SQL UDFs)

## Definition

A **user-defined function (UDF)** is custom logic you register and call like a built-in function.
Databricks supports **SQL UDFs**, **Python UDFs** (row-at-a-time), **pandas UDFs** (vectorized, on
batches via Apache Arrow), and registering them in **Unity Catalog** as governed, reusable
functions (`catalog.schema.function`) — including UC **Python** functions executed in a secure
sandbox.

## Plain-English Analogy

Built-in functions are the **power tools already wired into the factory line**. A SQL UDF is a
**new jig made from those same power tools** — still on the line, still fast. A Python UDF is
**shipping each part to a craftsman in another building and back** — flexible but slow. A pandas
UDF ships **pallets of parts** at once instead of single parts — much less transport overhead.

## Purpose

When built-in functions can't express logic (a proprietary scoring formula, a Python library call)
— or when you want a reusable, governed, shareable definition (a masking function used by many
tables).

## How It Works — the cost of crossing into Python

```mermaid
flowchart LR
    subgraph JVM["Engine (JVM / Photon)"]
        R[Rows in columnar batches]
    end
    subgraph Py["Python worker process"]
        U1["Python UDF:<br/>called once PER ROW"]
        U2["Pandas UDF:<br/>called once PER BATCH<br/>(pd.Series / pd.DataFrame)"]
    end
    R -->|"serialize row by row (slow)"| U1 --> R
    R -->|"Apache Arrow batches (fast)"| U2 --> R
    S["SQL UDF / built-ins:<br/>inlined into the plan,<br/>optimized, Photon-capable"] --- R
```

## Key Concepts & Code

### Preference order

**Built-in functions → SQL UDF → pandas UDF → Python UDF.** Each step right costs performance.

### SQL UDF (and UC function)

```sql
CREATE OR REPLACE FUNCTION main.util.net_amount(gross DOUBLE, discount DOUBLE)
RETURNS DOUBLE
COMMENT 'Gross minus discount, floored at 0'
RETURN greatest(gross - coalesce(discount, 0), 0);

SELECT order_id, main.util.net_amount(amount, discount) FROM main.silver.orders;
GRANT EXECUTE ON FUNCTION main.util.net_amount TO `analysts`;
```

- Stored in UC → **governed** (EXECUTE privilege), discoverable, reusable across workspaces and
  SQL warehouses, shown in lineage.
- SQL UDFs are **inlined** into the query plan → optimized like built-ins.
- Table-valued SQL UDFs (`RETURNS TABLE(...)`) return rows.
- Row filters and column masks **are** SQL UDFs.

### UC Python UDF (governed Python)

```sql
CREATE OR REPLACE FUNCTION main.util.normalize_phone(p STRING)
RETURNS STRING
LANGUAGE PYTHON
AS $$
import re
digits = re.sub(r'\D', '', p or '')
return '+63' + digits[-10:] if len(digits) >= 10 else None
$$;
```

Runs in an isolated sandbox; callable from SQL warehouses; governed like SQL UDFs. Can declare
dependencies (environment) in newer runtimes.

### Python UDF (session-scoped, row-at-a-time)

```python
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

@udf(returnType=StringType())
def bucket(amount):
    return "high" if amount and amount > 1000 else "low"

df.withColumn("bucket", bucket("amount"))
spark.udf.register("bucket_sql", bucket)       # callable from SQL in this session only
```

### Pandas UDF (vectorized)

```python
import pandas as pd
from pyspark.sql.functions import pandas_udf

@pandas_udf("double")
def fahrenheit_to_c(f: pd.Series) -> pd.Series:      # Series → Series (scalar)
    return (f - 32) * 5 / 9

df.withColumn("temp_c", fahrenheit_to_c("temp_f"))
```

Pandas UDF flavours (inferred from type hints):

| Hint | Kind | Use |
|---|---|---|
| `pd.Series -> pd.Series` | Scalar | Element-wise math, model scoring |
| `Iterator[pd.Series] -> Iterator[pd.Series]` | Scalar iterator | Expensive one-time setup per batch stream (load a model once) |
| `pd.Series -> scalar` | Grouped aggregate | Custom aggregation in `groupBy().agg()` |
| `groupBy(...).applyInPandas(func, schema)` | Grouped map | Per-group pandas logic (e.g., fit a model per store) |
| `mapInPandas(func, schema)` | Map over batches | Arbitrary batch → batch transforms |

### Choosing under constraints (Professional 1.3)

| Constraint in the question | Choose |
|---|---|
| Must be usable by analysts in a **SQL warehouse**, governed, reusable | **UC SQL function** (or UC Python function) |
| Logic expressible in SQL; best performance | **SQL UDF** / built-ins |
| Needs a Python library (numpy/scikit-learn), large data | **Pandas UDF** |
| Needs per-group Python processing | **applyInPandas** |
| Load an expensive model once, then score | **Iterator pandas UDF** |
| Quick prototype, small data | Python UDF |
| Mask/filter data by group | SQL UDF attached as **column mask / row filter** |

## Use Cases

- `mask_email` UC function used in 300 table masks.
- Pandas UDF applying a pre-trained sklearn model to 500M rows.
- `applyInPandas` forecasting per store.

## When NOT to

- Don't write a UDF for something `pyspark.sql.functions` already does (`regexp_replace`,
  `date_trunc`, `sha2`, `transform`).
- Don't use session-registered Python UDFs for shared production logic → UC functions.

## Why It's Important

- **Exam:** Professional 1.3 asks you to pick the UDF type "under given constraints" (performance,
  governance, SQL access).

## Hands-on Lab

Implement the same "net amount" logic as a built-in expression, SQL UDF, Python UDF, and pandas UDF
on 50M rows; compare durations. See
[Professional Domain 1 labs](../../certifications/data-engineer-professional/domain-1-code-development-python-sql/labs.md).

## Exam Tips

- Fastest custom logic → **SQL UDF**; Python needed → **pandas UDF** (Arrow, vectorized).
- Row-at-a-time Python UDFs are slowest; also block Photon for that operator.
- Governed, reusable across SQL warehouses/workspaces → **UC function** with `EXECUTE` grants.

## Related Terms

[DataFrame API](dataframe-api-and-spark-sql.md) · [Row filters & masks](../unity-catalog/row-filters-column-masks-and-abac.md) ·
[AI functions](../advanced/semi-structured-variant-and-ai-functions.md)
