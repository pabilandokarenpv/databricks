# UDFs — SQL UDFs, Unity Catalog Functions, Python UDFs, Pandas (Vectorized) UDFs, Batch Python UDFs

> **Appears in:** [Professional](../../certifications/data-engineer-professional/README.md) Section 1.3 (develop UDFs in Pandas, Python, and SQL, including Unity Catalog functions, under given constraints) · [Associate](../../certifications/data-engineer-associate/README.md) Section 7.3 (masks/filters are SQL UDFs)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **UDF** | User-defined function — your own function callable in SQL or DataFrames. | Custom logic Spark doesn't have built in (prefer built-ins when possible — they're faster). |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Privilege / GRANT** | A permission (e.g. `SELECT`, `MODIFY`, `USE CATALOG`) given to a user, group or service principal with `GRANT`. | Controls who can see or change which data. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **SQL warehouse** | Compute built specifically for SQL queries and BI dashboards. | Serving analysts and BI tools fast and cheaply, with automatic scaling for many users. |
| **Lineage** | An automatic record of which tables, columns, jobs and notebooks data flowed through. | Impact analysis, debugging bad data, compliance audits. |
| **Row filter / column mask** | Functions attached to a table that hide rows or mask column values depending on who is querying. | Fine-grained security (e.g. each region sees only its rows; only HR sees salaries). |
| **Photon** | Databricks' fast query engine written in C++ that runs SQL and DataFrame work. | Makes queries several times faster; usually lowers total cost even though its DBU rate is higher. |
| **DataFrame** | A table-like object in code (rows and named columns) that Spark processes in parallel. | The main way to transform data in Python/Scala; same engine as SQL. |
| **AI Functions** | SQL functions that call large language models (e.g. `ai_query`, `ai_classify`, `ai_summarize`). | Enriching text data inside pipelines and queries. |
<!-- terms:end -->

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

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Lineage for a Unity Catalog function (UDF)

![The Lineage tab for a UDF in Catalog Explorer](https://docs.databricks.com/aws/en/assets/images/udf-lineage-tab-2ce6d52961687a3d9029897bf0e8a050.png)

*Source: [Databricks docs — data-governance/unity-catalog/data-lineage](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)*

**How to read it, step by step**

1. Unity Catalog **functions** have their own Lineage tab.
2. It lists the tables/views that use the function and the queries, notebooks and jobs that call it.
3. Upstream: the tables the function reads (if any). Downstream: views/tables whose definitions call it.
4. Queries/notebooks/jobs list *who calls it* — the people to notify before a change.

**What it means for you:** Unity Catalog functions are governed objects like tables: they have owners, GRANTs (`EXECUTE`) and lineage. Before changing a shared function you can see every consumer — the same safety net tables get.

**Exam angle:** Associate §3 / Professional §1: UC functions are governed objects with lineage, unlike session-scoped Python UDFs.

### Figure 2 — Choosing an AI Function — task-specific vs ai_query

![Decision tree for task-specific AI functions and ai_query](https://docs.databricks.com/aws/en/assets/images/ai-function-decision-tree-bf7fdb678c63687921a43d6d73d59725.svg)

*Source: [Databricks docs — large-language-models/ai-functions](https://docs.databricks.com/aws/en/large-language-models/ai-functions)*

**How to read it, step by step**

1. Is your task a common one (classify, extract, summarize, translate, sentiment, mask, fix grammar)? → use the **task-specific function** (`ai_classify`, `ai_extract`, `ai_summarize`, `ai_translate`, `ai_analyze_sentiment`, `ai_mask`…).
2. Need a custom prompt, a specific model, or structured output? → **`ai_query`** with a model endpoint.
3. Both run in SQL/pipelines over whole tables (batch inference) on Databricks-hosted models.

**What it means for you:** LLMs become a SQL function you apply to a column, so enrichment (sentiment, categories, extracted fields) becomes just another pipeline step.

**Exam angle:** Associate §3 / Professional §3: enrich text columns in SQL with AI Functions; `ai_query` for custom prompts/models.
<!-- visuals:end -->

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
