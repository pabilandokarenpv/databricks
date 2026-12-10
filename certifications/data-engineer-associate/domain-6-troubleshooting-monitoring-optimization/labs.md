# Section 6 Labs — Troubleshooting, Monitoring & Optimization

Setup: [`../../../labs/README.md`](../../../labs/README.md). Serverless shows the **query profile**
instead of the full Spark UI; where a step needs the Spark UI, read the explanation if you only
have Free Edition.

## Lab 6.1 — Create skew and see it

```python
from pyspark.sql import functions as F
big = (spark.range(0, 20_000_000)
         .withColumn("k", F.when(F.rand() < 0.6, F.lit(1)).otherwise((F.rand()*10000).cast("int"))))
dim = spark.range(0, 10000).withColumnRenamed("id", "k").withColumn("label", F.concat(F.lit("L"), "k"))
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)       # classic only: force shuffle join
res = big.join(dim, "k").groupBy("label").count()
res.write.mode("overwrite").saveAsTable("lab.ingest.skew_demo")
```

Open the query profile / Spark UI → the join stage: compare **median vs max** task duration and
shuffle read per task. Then re-run with `F.broadcast(dim)` and compare.

## Lab 6.2 — Spill

On classic compute, `spark.conf.set("spark.sql.shuffle.partitions", 4)` and aggregate a large table;
look for **Spill (Memory/Disk)** in the stage; set partitions to 400 (or `auto`) and compare.

## Lab 6.3 — Liquid clustering vs none

```sql
CREATE OR REPLACE TABLE lab.ingest.li_plain AS SELECT * FROM samples.tpch.lineitem;
CREATE OR REPLACE TABLE lab.ingest.li_clustered CLUSTER BY (l_shipdate) AS SELECT * FROM samples.tpch.lineitem;
OPTIMIZE lab.ingest.li_clustered;
SELECT count(*) FROM lab.ingest.li_plain     WHERE l_shipdate = '1995-03-15';
SELECT count(*) FROM lab.ingest.li_clustered WHERE l_shipdate = '1995-03-15';
```

Compare **files read / pruned** in each query profile. Then: `ALTER TABLE lab.ingest.li_clustered
CLUSTER BY AUTO;` and `DESCRIBE DETAIL` (clustering columns).

## Lab 6.4 — Jobs UI health

Run the Section 4 job 5 times with the SG failure toggled on/off. Open **matrix view**: identify the
failing task pattern and the run-duration trend. Query (if available):

```sql
SELECT job_id, result_state, period_start_time, period_end_time
FROM system.lakeflow.job_run_timeline ORDER BY period_start_time DESC LIMIT 20;
```

## Lab 6.5 — Library conflict & driver OOM (thought + small repro)

```python
%pip install "pandas==1.3.5"          # likely conflicts with runtime pyarrow/numpy → observe the error/warnings
```

Restart Python (`dbutils.library.restartPython()`), then fix by pinning a compatible version.
Explain why `spark.table("samples.tpch.lineitem").toPandas()` is dangerous on the driver.

**Self-check:** Which metric proves skew? Which proves spill? Which feature would remove the need to
schedule OPTIMIZE/VACUUM on managed tables?
