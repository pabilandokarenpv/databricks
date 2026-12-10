# Section 1 Labs — Code Development (Python & SQL)

Setup: [`../../../labs/README.md`](../../../labs/README.md). Free Edition covers all labs except
those marked *(workspace trial)*.

```sql
CREATE SCHEMA IF NOT EXISTS lab.pro;
CREATE VOLUME IF NOT EXISTS lab.pro.files;
```

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Unit test** | Small automated tests of individual functions. | Catch bugs before they reach production. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **UDF** | User-defined function — your own function callable in SQL or DataFrames. | Custom logic Spark doesn't have built in (prefer built-ins when possible — they're faster). |
| **AUTO CDC / APPLY CHANGES** | Pipeline API that applies a CDC feed to a target table in the correct order (`SEQUENCE BY`). | Builds SCD Type 1 or Type 2 tables without hand-written MERGE logic. |
| **CDC** | Change data capture — capturing inserts, updates and deletes from a source as a stream of change events. | Keeping a copy in sync without reloading everything. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **ETL / ELT** | Extract, Transform, Load — get data, clean/reshape it, store it (ELT = load first, transform inside the platform). | Turning raw data into usable tables. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **CLI / SDK / REST API** | Ways to control Databricks from code: command line tool, language libraries, HTTP endpoints. | Automation and integration with other systems. |
| **State / stateful** | Information a stream must remember between batches (running counts, open windows, dedup keys). | Enables aggregations and joins on streams; must be bounded with watermarks. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
<!-- terms:end -->

## Lab 1.1 — Bundle project with a wheel

```bash
databricks bundle init default-python        # include a sample job & python package
tree -L 2                                     # inspect databricks.yml, resources/, src/, tests/
databricks bundle validate && databricks bundle deploy -t dev && databricks bundle run -t dev <job_key>
```

Move a transform function into `src/<pkg>/transforms.py`, import it from the job entry point, add a
pytest in `tests/`, redeploy.

## Lab 1.2 — Dependency conflict

```python
%pip install "numpy==1.21.6"        # observe resolver warnings/conflicts with the environment
dbutils.library.restartPython()
import numpy, pandas; print(numpy.__version__, pandas.__version__)
```

Fix by pinning compatible versions; then declare the dependency in a serverless job **environment**
(Job → task → Environment and Libraries) and rerun as a job.

## Lab 1.3 — UDF performance comparison

```python
from pyspark.sql import functions as F
import pandas as pd
df = spark.range(0, 20_000_000).withColumn("x", F.rand()*100)

spark.sql("CREATE OR REPLACE FUNCTION lab.pro.f_sql(x DOUBLE) RETURNS DOUBLE RETURN x * 1.12 + 3")
@F.udf("double")
def f_py(x): return x * 1.12 + 3
@F.pandas_udf("double")
def f_pd(x: pd.Series) -> pd.Series: return x * 1.12 + 3

for name, col in [("builtin", F.col("x")*1.12+3), ("sql", F.expr("lab.pro.f_sql(x)")),
                  ("python", f_py("x")), ("pandas", f_pd("x"))]:
    import time; t = time.time()
    df.select(col.alias("y")).agg(F.sum("y")).collect(); print(name, round(time.time()-t, 1))
```

## Lab 1.4 — AUTO CDC SCD1 vs SCD2 with out-of-order events

```sql
CREATE OR REPLACE TABLE lab.pro.customer_changes AS SELECT * FROM VALUES
 ('C1','Silver', 1, 'UPSERT'), ('C1','Platinum', 3, 'UPSERT'), ('C1','Gold', 2, 'UPSERT'),
 ('C2','Bronze', 1, 'UPSERT'), ('C2', NULL, 2, 'DELETE')
AS t(customer_id, segment, seq, op);
```

Pipeline source (new ETL pipeline, catalog `lab`, schema `pro_pipe`):

```sql
CREATE OR REFRESH STREAMING TABLE changes AS SELECT * FROM STREAM(lab.pro.customer_changes);

CREATE OR REFRESH STREAMING TABLE dim_customer_scd1;
CREATE FLOW f1 AS AUTO CDC INTO dim_customer_scd1 FROM STREAM(changes)
KEYS (customer_id) APPLY AS DELETE WHEN op = 'DELETE' SEQUENCE BY seq
COLUMNS * EXCEPT (op) STORED AS SCD TYPE 1;

CREATE OR REFRESH STREAMING TABLE dim_customer_scd2;
CREATE FLOW f2 AS AUTO CDC INTO dim_customer_scd2 FROM STREAM(changes)
KEYS (customer_id) APPLY AS DELETE WHEN op = 'DELETE' SEQUENCE BY seq
COLUMNS * EXCEPT (op) STORED AS SCD TYPE 2;
```

Verify: SCD1 C1 = Platinum; C2 deleted. SCD2 C1 has 3 rows ordered Silver→Gold→Platinum by
`__START_AT`, current row `__END_AT IS NULL`.

## Lab 1.5 — Jobs via CLI with For Each

```bash
cat > job.json <<'EOF'
{ "name": "pro_foreach_demo",
  "tasks": [
    { "task_key": "per_day",
      "for_each_task": {
        "inputs": "[\"2026-12-07\",\"2026-12-08\",\"2026-12-09\"]",
        "concurrency": 3,
        "task": { "task_key": "per_day_iter",
                  "notebook_task": { "notebook_path": "/Workspace/Users/<you>/reprocess_day",
                                     "base_parameters": { "day": "{{input}}" } } } } } ] }
EOF
databricks jobs create --json @job.json
databricks jobs run-now <job_id>
```

## Lab 1.6 — Stateful streaming semantics

```python
from pyspark.sql import functions as F
src = (spark.readStream.format("rate").option("rowsPerSecond", 50).load()
          .withColumn("device", (F.col("value") % 5).cast("string"))
          .withColumn("event_time", F.col("timestamp") - F.expr("INTERVAL 1 MINUTE") * (F.rand() < 0.1).cast("int")))
agg = (src.withWatermark("event_time", "2 minutes")
          .groupBy(F.window("event_time", "1 minute"), "device").count())
q = (agg.writeStream.outputMode("append")
        .option("checkpointLocation", "/Volumes/lab/pro/files/_chk/rate_agg")
        .trigger(processingTime="20 seconds").toTable("lab.pro.rate_agg"))
```

Let it run 3 minutes; observe rows appear only after windows close. Stop it, restart with the same
checkpoint (resumes). Remove `withWatermark` and see the append-mode error. Try `outputMode("update")`
with `foreachBatch` + MERGE.

## Lab 1.7 — Unit tests

```python
%pip install pytest
from pyspark.testing import assertDataFrameEqual, assertSchemaEqual
def add_net(df): return df.withColumn("net", df.amount - df.discount)
src = spark.createDataFrame([(100.0, 10.0)], "amount double, discount double")
assertDataFrameEqual(src.transform(add_net), spark.createDataFrame([(100.0, 10.0, 90.0)], "amount double, discount double, net double"))
assertSchemaEqual(src.transform(add_net).schema, spark.createDataFrame([], "amount double, discount double, net double").schema)
```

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

### Figure 2 — Spark UI — SQL / DataFrame tab

![Spark UI SQL tab](https://spark.apache.org/docs/latest/img/webui-sql-tab.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. Lists every SQL/DataFrame query with duration and the jobs it triggered.
2. Each row: query description, submitted time, duration and the job IDs it ran.
3. Click a query to open its **plan visualization** with per-operator metrics.

**What it means for you:** Maps *your query* (rather than a job number) to its execution — the best entry point for DataFrame/SQL performance work.

**Exam angle:** Professional §5.
<!-- visuals:end -->
