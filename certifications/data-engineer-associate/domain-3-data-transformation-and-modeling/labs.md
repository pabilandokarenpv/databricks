# Section 3 Labs — Transformation & Modeling (Databricks Free Edition)

Prereq: Section 2 labs (`lab.ingest.orders_al`). Setup: [`../../../labs/README.md`](../../../labs/README.md).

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
