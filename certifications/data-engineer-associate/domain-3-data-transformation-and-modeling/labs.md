# Section 3 Labs — Transformation & Modeling (Databricks Free Edition)

Prereq: Section 2 labs (`lab.ingest.orders_al`). Setup: [`../../../labs/README.md`](../../../labs/README.md).

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **Query profile** | A visual breakdown of how a SQL query ran: operators, time, rows, spill. | Finding why a SQL query is slow. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Expectation** | A data-quality rule on a pipeline dataset (e.g. `id IS NOT NULL`) with an action: warn, drop row, or fail. | Catching bad data automatically and measuring quality every run. |
| **ETL / ELT** | Extract, Transform, Load — get data, clean/reshape it, store it (ELT = load first, transform inside the platform). | Turning raw data into usable tables. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
<!-- terms:end -->

## Lab 3.1 — Bronze → silver cleaning

```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window

bronze = spark.table("lab.ingest.orders_al")
silver = (bronze
  .withColumn("amount", F.col("amount").cast("decimal(12,2)"))
  .withColumn("country", F.coalesce("country", F.lit("UNKNOWN")))
  .filter(F.col("amount") > 0)
  .dropna(subset=["order_id"]))
silver.write.mode("overwrite").saveAsTable("lab.ingest.orders_silver")
```

## Lab 3.2 — Joins & unions

```python
countries = spark.createDataFrame([("PH","Philippines"),("SG","Singapore")], "code string, name string")
s = spark.table("lab.ingest.orders_silver")
display(s.join(countries, s.country == countries.code, "left"))
display(s.join(F.broadcast(countries), s.country == countries.code, "inner"))
a = spark.createDataFrame([(1,"x")], "id int, v string"); b = spark.createDataFrame([("y",2)], "v string, id int")
display(a.unionByName(b))           # correct
# a.union(b) would mismatch columns by position — try it and read the error/result
```

## Lab 3.3 — Dedupe latest per key + aggregates

```python
dupes = s.unionByName(s.withColumn("amount", F.col("amount") + 1))      # create duplicate keys
w = Window.partitionBy("order_id").orderBy(F.col("amount").desc())
latest = dupes.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
display(latest.groupBy("country").agg(F.count("*").alias("n"),
        F.approx_count_distinct("order_id").alias("approx_orders"), F.avg("amount")))
display(latest.summary())
```

## Lab 3.4 — Tuning & re-measure (classic compute only; on serverless observe query profile)

```python
import time
spark.conf.set("spark.sql.shuffle.partitions", 8)
t=time.time(); spark.table("samples.tpch.lineitem").groupBy("l_orderkey").count().write.mode("overwrite").saveAsTable("lab.ingest.t1"); print(time.time()-t)
spark.conf.set("spark.sql.shuffle.partitions", 200)
t=time.time(); spark.table("samples.tpch.lineitem").groupBy("l_orderkey").count().write.mode("overwrite").saveAsTable("lab.ingest.t2"); print(time.time()-t)
```

## Lab 3.5 — Declarative pipeline with gold objects & expectations

Create an **ETL pipeline** (Jobs & Pipelines → ETL pipeline), default catalog `lab`, schema `pipe`,
with this SQL file:

```sql
CREATE OR REFRESH STREAMING TABLE bronze_orders
AS SELECT * FROM STREAM read_files('/Volumes/lab/ingest/landing/orders/', format => 'json');

CREATE OR REFRESH STREAMING TABLE silver_orders (
  CONSTRAINT valid_id  EXPECT (order_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT positive  EXPECT (amount > 0),
  CONSTRAINT known_cty EXPECT (country IS NOT NULL)
) AS SELECT order_id, CAST(amount AS DECIMAL(12,2)) amount, country FROM STREAM(bronze_orders);

CREATE OR REFRESH MATERIALIZED VIEW gold_revenue_by_country
AS SELECT country, SUM(amount) revenue, COUNT(*) orders FROM silver_orders GROUP BY country;

CREATE TEMPORARY VIEW v_big_orders AS SELECT * FROM silver_orders WHERE amount > 400;
```

Run it, open the **data quality** panel (warn vs drop counts), and query the event log:

```sql
SELECT event_type, message FROM event_log(TABLE(lab.pipe.silver_orders)) ORDER BY timestamp DESC LIMIT 20;
```

## Lab 3.6 — Delta constraint & schema enforcement

```sql
ALTER TABLE lab.ingest.orders_silver ADD CONSTRAINT pos CHECK (amount > 0);
INSERT INTO lab.ingest.orders_silver (order_id, amount, country) VALUES ('bad', -1, 'PH');  -- fails
```

```python
extra = spark.table("lab.ingest.orders_silver").limit(1).withColumn("note", F.lit("x"))
# extra.write.mode("append").saveAsTable("lab.ingest.orders_silver")         # fails: schema enforcement
extra.write.mode("append").option("mergeSchema","true").saveAsTable("lab.ingest.orders_silver")
```

**Self-check:** Which gold object would you use for a dashboard read 500 times/day? Why did the
silver table drop some rows but keep rows with null country?

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Multiple expectations on one dataset

![Pipeline with multiple expectations flow graph](https://docs.databricks.com/aws/en/assets/images/multiple-expectations-e760f5dee94c9619be11e355f3b3dc17.png)

*Source: [Databricks docs — ldp/expectations](https://docs.databricks.com/aws/en/ldp/expectations)*

**How to read it, step by step**

1. A dataset can carry several expectations, each with its own action.
2. In Python, `@dp.expect_all`, `@dp.expect_all_or_drop`, `@dp.expect_all_or_fail` take a dict of rules.
3. Metrics are reported per expectation.

**What it means for you:** Group related rules; quarantine pattern = one table keeps valid rows (`expect_all_or_drop`), another keeps the inverse for review.

**Exam angle:** Professional §3: quarantine invalid records rather than silently dropping them when auditability matters.

### Figure 2 — RESTORE output — what Delta reports after rolling back a table

![Restore metrics example](https://docs.databricks.com/aws/en/assets/images/restore-metrics-9e4db0d85102a172c50c84a2cc605d87.png)

*Source: [Databricks docs — delta/history](https://docs.databricks.com/aws/en/delta/history)*

**How to read it, step by step**

1. `RESTORE TABLE t TO VERSION AS OF n` (or `TIMESTAMP AS OF`) returns one row of metrics.
2. Columns include **table size after restore**, **number of files after restore**, **files removed**, **files restored**, and their sizes.
3. The restore itself is a **new commit** in the transaction log — history is not erased, so you can even undo the restore.

**What it means for you:** RESTORE is a metadata operation: Delta re-points the table at the older set of data files. It only works if those files still exist — after VACUUM removes them, the old versions cannot be restored.

**Exam angle:** Associate §3 / Professional §3: RESTORE creates a new version; **VACUUM** limits how far back time travel/restore can go (default retention 7 days).
<!-- visuals:end -->
