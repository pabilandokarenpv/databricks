# Python for Data Engineering — the Subset You Need for PySpark, UDFs, Packaging, and Tests

> **Appears in:** Foundation for [Associate](../certifications/data-engineer-associate/README.md) Sections 2–3 (PySpark code) and [Professional](../certifications/data-engineer-professional/README.md) Section 1 (project structure, dependencies, UDFs, tests).

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **UDF** | User-defined function — your own function callable in SQL or DataFrames. | Custom logic Spark doesn't have built in (prefer built-ins when possible — they're faster). |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Driver** | The "manager" machine in a cluster: runs your program and splits the work into tasks. | Coordinates the workers. If you pull too much data back to it (e.g. `collect()`), it runs out of memory. |
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
| **Worker / executor** | The "worker" machines/processes that actually process chunks of data in parallel. | More workers = more data processed at the same time. |
| **DataFrame** | A table-like object in code (rows and named columns) that Spark processes in parallel. | The main way to transform data in Python/Scala; same engine as SQL. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **OOM** | Out of memory — a machine needed more RAM than it had and the process failed. | A common failure; fix by processing less data per machine, avoiding `collect()`, or bigger machines. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **Photon** | Databricks' fast query engine written in C++ that runs SQL and DataFrame work. | Makes queries several times faster; usually lowers total cost even though its DBU rate is higher. |
| **Lazy evaluation / action** | Spark only builds a plan for transformations; real work happens when an *action* (`count`, `write`, `collect`) asks for a result. | Lets Spark optimize the whole plan before running it. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
<!-- terms:end -->

## Definition

Python is the general-purpose language most data engineers use alongside SQL. On Databricks you
use it in three ways: **PySpark** (a Python API that *describes* distributed computations Spark
executes), **plain Python** (helpers, API calls, config), and **packaging** (organising code into
importable modules and wheels that jobs install).

## Plain-English Analogy

PySpark code is a **recipe card handed to a kitchen brigade**. Writing `df.filter(...)` doesn't
cook anything — it adds a line to the recipe. Only when someone says "serve it" (an **action**:
`display`, `count`, `write`) does the brigade (the cluster) cook, in parallel. Plain Python code,
by contrast, is you cooking alone at home on the driver.

## Purpose

You need enough Python to (1) read PySpark snippets on the exam, (2) know when code runs on the
driver vs the cluster, (3) write UDFs only when built-ins can't do the job, (4) structure a
project so it can be tested and deployed through CI/CD.

## How It Works — driver vs executors

```mermaid
flowchart LR
    subgraph Driver["Driver (one machine)"]
        P["Your notebook / script<br/>plain Python runs HERE"]
        Plan["PySpark builds a logical plan<br/>(nothing executes yet)"]
    end
    subgraph Cluster["Executors (many machines)"]
        E1["Task on partition 1"]
        E2["Task on partition 2"]
        E3["Task on partition N"]
    end
    P --> Plan -->|"action: write / count / collect"| Cluster
    Cluster -->|"collect() / toPandas()<br/>pulls ALL data to driver ⚠️"| P
```

1. Ordinary Python (`for` loops, `requests.get`, pandas on a small frame) runs **only on the
   driver**.
2. PySpark DataFrame operations build a **plan**. When an action runs, Spark ships tasks to
   executors, each processing one partition in parallel.
3. `collect()` / `toPandas()` bring **all** rows back to the driver — on big data this causes
   driver **out-of-memory** errors (an Associate Section 6 troubleshooting topic).

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — A Databricks notebook in action (animated)

![Demo of Databricks notebook](https://assets.docs.databricks.com/_static/images/notebooks/notebook-demo.gif)

*Source: [Databricks docs — notebooks](https://docs.databricks.com/aws/en/notebooks/)*

**How to read it, step by step**

1. **Cells** hold code (Python, SQL, Scala, R) or Markdown; each cell runs on the attached compute and shows its result below.
2. **Language magic commands** (`%sql`, `%python`, `%md`, `%run`) let you mix languages in one notebook.
3. **Results** render as tables with built-in charts and download options.
4. The **compute selector** at the top shows what the notebook is attached to (serverless or a cluster).

**What it means for you:** A notebook is your interactive workbench: explore data, build transformations, and later schedule the same notebook as a job task.

**Exam angle:** Associate §1/§3: `%run` includes another notebook; `dbutils.widgets` parameterize notebooks for jobs; notebooks are versioned with Git folders.

### Figure 2 — Spark cluster anatomy — driver, cluster manager, executors

![Spark cluster overview: driver, cluster manager, worker nodes with executors](https://spark.apache.org/docs/latest/img/cluster-overview.png)

*Source: [Apache Spark docs — cluster-overview.html](https://spark.apache.org/docs/latest/cluster-overview.html)*

**How to read it, step by step**

1. **Driver program** (left) runs your code and holds the SparkContext/SparkSession; it plans the work.
2. **Cluster manager** (middle) hands out machines — on Databricks this is managed for you.
3. **Worker nodes** (right) run **executors**: processes that execute **tasks** and cache data.
4. Arrows: the driver sends tasks to executors and collects results.

**What it means for you:** One machine (driver) thinks; many machines (executors) work in parallel. Bringing too much data back to the driver (`collect()`) is a classic out-of-memory cause.

**Exam angle:** Associate §6 / Professional §5: driver OOM ← `collect()`/huge broadcast; executor OOM/spill ← skew or too-large partitions.
<!-- visuals:end -->

## Key Concepts

### Python features that appear in PySpark code

| Feature | Example | Why it matters |
|---|---|---|
| Method chaining in parentheses | `(spark.read.format("json").option(...).load(path))` | Almost every exam snippet looks like this |
| Functions / lambdas | `def clean(df): return df.dropna()` | Reusable transformations; `DataFrame.transform(clean)` |
| f-strings | `f"main.{schema}.orders"` | Building table names from parameters |
| Dictionaries | `options = {"cloudFiles.format": "json"}` → `.options(**options)` | Passing reader options |
| List comprehensions | `[F.col(c).alias(c.lower()) for c in df.columns]` | Renaming many columns |
| Decorators | `@dp.table`, `@F.udf`, `@pandas_udf` | Declarative pipelines and UDFs are defined with decorators |
| Type hints | `def f(s: pd.Series) -> pd.Series:` | pandas UDF types are inferred from hints |
| Exceptions | `try/except` | Error handling in `foreachBatch`, API calls |
| Imports / modules | `from my_pkg.transforms import clean` | Project structure for bundles and tests |

### `pyspark.sql.functions` — use built-ins first

```python
from pyspark.sql import functions as F

clean = (df
  .withColumn("email", F.lower(F.trim("email")))
  .withColumn("amount", F.col("amount").cast("decimal(10,2)"))
  .withColumn("order_date", F.to_date("order_ts"))
  .filter(F.col("amount") > 0)
  .dropDuplicates(["order_id"]))
```

Built-in functions run inside the JVM/Photon engine — fast. A Python UDF ships every row to a
Python worker process and back — slow. **Rule: built-in > SQL UDF > pandas UDF > row-by-row Python
UDF.** Details in [`udfs-and-functions.md`](../01-databricks-fundamentals/spark/udfs-and-functions.md).

### pandas vs PySpark

| | pandas | PySpark DataFrame |
|---|---|---|
| Runs on | One machine (driver) | Cluster |
| Data size | Fits in memory | TBs+ |
| Execution | Eager | Lazy |
| Bridge | `spark_df.toPandas()` (⚠️ driver memory) | `spark.createDataFrame(pdf)`; pandas API on Spark: `import pyspark.pandas as ps` |

### Project structure (Professional 1.1)

```
my_project/
├── databricks.yml              # bundle definition (Declarative Automation Bundles)
├── resources/
│   ├── ingest_job.yml
│   └── sales_pipeline.yml
├── src/
│   └── my_project/
│       ├── __init__.py
│       ├── transforms.py       # pure functions: DataFrame in → DataFrame out
│       └── io.py               # readers/writers (side effects isolated)
├── tests/
│   ├── conftest.py             # SparkSession fixture
│   └── test_transforms.py
├── pyproject.toml              # package metadata + dependencies → builds a wheel
└── requirements-dev.txt
```

Principles: keep transformation logic in **pure functions** in importable modules (testable),
keep notebooks thin, pin dependencies, build a **wheel** (`.whl`) as the deployable artifact.

### Dependencies and environments

| Mechanism | Scope |
|---|---|
| `%pip install pkg==1.2.3` | Notebook-scoped (restarts Python) |
| Cluster/compute libraries (PyPI, wheel, Maven) | All notebooks on that classic cluster |
| **Serverless environments** (environment version + dependency list) | Serverless notebooks/jobs |
| Job task libraries / bundle `artifacts` | Per task, built and uploaded at deploy |
| Pipeline environment dependencies | Declarative pipelines |

Version conflicts (two packages need incompatible versions of a shared dependency, or a package
conflicts with a pre-installed runtime library) are Professional 1.2 material — diagnose with
`pip` error output and fix by pinning compatible versions. See
[`testing-and-dependencies.md`](../01-databricks-fundamentals/devops/testing-and-dependencies.md).

### Testing basics

```python
# tests/test_transforms.py
from pyspark.testing import assertDataFrameEqual, assertSchemaEqual
from my_project.transforms import add_order_date

def test_add_order_date(spark):
    src = spark.createDataFrame([("o1", "2026-12-01 10:00:00")], "order_id string, order_ts string")
    out = src.transform(add_order_date)
    expected = spark.createDataFrame([("o1", "2026-12-01 10:00:00", "2026-12-01")],
                                     "order_id string, order_ts string, order_date string") \
                    .selectExpr("order_id", "order_ts", "to_date(order_date) as order_date")
    assertDataFrameEqual(out, expected)
```

- **Unit test** = one function, small in-memory data.
- **Integration test** = the whole pipeline against real (test) tables.
- `DataFrame.transform(func)` chains custom functions so they are easy to unit-test.

## Use Cases

- Calling a REST API in a notebook to land JSON in a volume (Associate 2.5).
- A reusable `clean_customers(df)` function used by three pipelines and covered by pytest.
- A pandas UDF wrapping a scikit-learn model for vectorized scoring.

## When NOT to use Python

- Pure set-based transforms are often clearer in SQL.
- Don't loop over rows in Python (`for row in df.collect()`) — express it as DataFrame operations.

## Why It's Important

- **Exam:** many questions are code-reading; Professional adds project structure, dependency
  troubleshooting, UDF selection, and testing.

## Hands-on Lab

Write `clean_orders(df)` as a pure function, apply it with `df.transform(clean_orders)`, and test
it with `assertDataFrameEqual` in a notebook cell. See
[Professional Domain 1 labs](../certifications/data-engineer-professional/domain-1-code-development-python-sql/labs.md).

## Exam Tips

- `collect()` / `toPandas()` on large data → **driver OOM**.
- Transformations are lazy; nothing happens until an action.
- Prefer built-in functions over UDFs; if a UDF is needed, prefer **pandas (vectorized)** over
  row-at-a-time Python.
- `%pip install` restarts the Python process — run it at the top of the notebook.

## Related Terms

[Distributed computing & Spark](07-distributed-computing-and-spark.md) ·
[UDFs](../01-databricks-fundamentals/spark/udfs-and-functions.md) ·
[Testing & dependencies](../01-databricks-fundamentals/devops/testing-and-dependencies.md) ·
[Declarative Automation Bundles](../01-databricks-fundamentals/devops/declarative-automation-bundles.md)
