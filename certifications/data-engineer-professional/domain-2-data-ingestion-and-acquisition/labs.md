# Section 2 Labs — Ingestion & Acquisition

## Lab 2.1 — Many formats with Auto Loader / read_files

```python
base = "/Volumes/lab/pro/files/multi"
spark.range(100).write.mode("overwrite").parquet(f"{base}/parquet")
spark.range(100).selectExpr("id", "cast(id as string) s").write.mode("overwrite").json(f"{base}/json")
spark.range(100).write.mode("overwrite").option("header", True).csv(f"{base}/csv")
dbutils.fs.put(f"{base}/bin/hello.txt", "hello binary", True)
```

```sql
SELECT * FROM read_files('/Volumes/lab/pro/files/multi/parquet', format => 'parquet') LIMIT 5;
SELECT * FROM read_files('/Volumes/lab/pro/files/multi/csv', format => 'csv', header => true) LIMIT 5;
SELECT path, length FROM read_files('/Volumes/lab/pro/files/multi/bin', format => 'binaryFile');
```

## Lab 2.2 — Kafka-style payload parsing (simulated)

```python
from pyspark.sql import functions as F
kafka_like = spark.createDataFrame([(b'k1', b'{"order_id":"o1","amount":12.5,"op":"c","ts_ms":1}')],
                                   "key binary, value binary")
schema = "order_id string, amount double, op string, ts_ms long"
display(kafka_like.select(F.from_json(F.col("value").cast("string"), schema).alias("e")).select("e.*"))
```

Real Kafka code is in [`lakeflow-connect.md`](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md).

## Lab 2.3 — Debezium-like CDC → AUTO CDC

Create a table of Debezium envelopes (`op` in c/u/d, `after` struct, `ts_ms`) and write an AUTO CDC
flow with `SEQUENCE BY ts_ms`, `APPLY AS DELETE WHEN op = 'd'`, `COLUMNS after.*`. Compare SCD1/SCD2.

## Lab 2.4 — Lakeflow Connect database CDC *(workspace trial)*

Follow the managed connector setup for PostgreSQL: enable `wal_level=logical`, create publication &
replication slot, create a UC connection, an ingestion gateway, and an ingestion pipeline to
`lab.pro_cdc`. Observe initial snapshot then incremental changes after `UPDATE`/`DELETE` at the source.

## Lab 2.5 — OpenSharing *(workspace with sharing enabled)*

```sql
CREATE SHARE lab_share;
ALTER SHARE lab_share ADD TABLE lab.pro.rate_agg WITH HISTORY;
CREATE RECIPIENT lab_open_recipient;                 -- D2O: download credential file from the activation link
GRANT SELECT ON SHARE lab_share TO RECIPIENT lab_open_recipient;
```

On your laptop: `pip install delta-sharing`; `delta_sharing.load_as_pandas("<profile>#lab_share.pro.rate_agg")`.

## Lab 2.6 — Lakehouse Federation *(needs a reachable DB)*

```sql
CREATE CONNECTION pg_demo TYPE postgresql
  OPTIONS (host '<host>', port '5432', user secret('lab','pg_user'), password secret('lab','pg_pw'));
CREATE FOREIGN CATALOG pg_cat USING CONNECTION pg_demo OPTIONS (database 'postgres');
GRANT USE CATALOG, USE SCHEMA, SELECT ON CATALOG pg_cat TO `account users`;
SELECT * FROM pg_cat.public.some_table LIMIT 10;
```

**Self-check:** When D2D vs D2O? Why `WITH HISTORY`? What breaks if Postgres WAL retention is shorter
than gateway downtime?
