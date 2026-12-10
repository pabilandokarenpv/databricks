# Section 1 Labs — Code Development (Python & SQL)

Setup: [`../../../labs/README.md`](../../../labs/README.md). Free Edition covers all labs except
those marked *(workspace trial)*.

```sql
CREATE SCHEMA IF NOT EXISTS lab.pro;
CREATE VOLUME IF NOT EXISTS lab.pro.files;
```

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
