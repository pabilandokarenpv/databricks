# Section 2 Labs — Ingestion & Loading (Databricks Free Edition)

Setup: [`../../../labs/README.md`](../../../labs/README.md). Uses a managed volume as the landing zone.

```sql
CREATE SCHEMA IF NOT EXISTS lab.ingest;
CREATE VOLUME IF NOT EXISTS lab.ingest.landing;
```

## Lab 2.1 — Create sample files in a volume

```python
import json, random
base = "/Volumes/lab/ingest/landing/orders"
dbutils.fs.mkdirs(base)
def write_batch(name, n, extra=False):
    rows = []
    for i in range(n):
        r = {"order_id": f"{name}-{i}", "amount": round(random.uniform(-5, 500), 2),
             "country": random.choice(["PH", "SG", None]), "items": [{"sku": "A1", "qty": 2}]}
        if extra: r["coupon_code"] = "XMAS"
        rows.append(json.dumps(r))
    dbutils.fs.put(f"{base}/{name}.json", "\n".join(rows), overwrite=True)
write_batch("day1", 50); write_batch("day2", 50)
```

## Lab 2.2 — COPY INTO is idempotent

```sql
CREATE TABLE IF NOT EXISTS lab.ingest.orders_copy;
COPY INTO lab.ingest.orders_copy
FROM '/Volumes/lab/ingest/landing/orders/' FILEFORMAT = JSON
COPY_OPTIONS ('mergeSchema' = 'true');           -- loads 100 rows
COPY INTO lab.ingest.orders_copy
FROM '/Volumes/lab/ingest/landing/orders/' FILEFORMAT = JSON
COPY_OPTIONS ('mergeSchema' = 'true');           -- loads 0 rows (already loaded)
SELECT count(*) FROM lab.ingest.orders_copy;
```

## Lab 2.3 — Auto Loader with availableNow + schema evolution

```python
def run_autoloader():
    (spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", "/Volumes/lab/ingest/landing/_schemas/orders")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load("/Volumes/lab/ingest/landing/orders/")
     .writeStream
        .option("checkpointLocation", "/Volumes/lab/ingest/landing/_chk/orders")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable("lab.ingest.orders_al")
     .awaitTermination())

run_autoloader()                                   # 100 rows
write_batch("day3", 20, extra=True)                # new column coupon_code
try:
    run_autoloader()                               # expect UnknownFieldException (schema updated)
except Exception as e:
    print("Expected failure:", type(e).__name__)
run_autoloader()                                   # succeeds; coupon_code column now present
display(spark.table("lab.ingest.orders_al"))
```

Repeat with `schemaEvolutionMode = rescue` on a new checkpoint/table and inspect `_rescued_data`.

## Lab 2.4 — REST API → volume → table (notebook pattern for 2.5)

```python
import requests, datetime, json
resp = requests.get("https://api.github.com/repos/databricks/cli/releases?per_page=5", timeout=30)
path = f"/Volumes/lab/ingest/landing/api/releases_{datetime.date.today()}.json"
dbutils.fs.put(path, "\n".join(json.dumps(r) for r in resp.json()), overwrite=True)
spark.read.json(path).select("tag_name", "published_at").write.mode("append").saveAsTable("lab.ingest.cli_releases")
```

Then make it a two-task job (extract notebook → Auto Loader notebook). If outbound internet is blocked
in your edition, generate the JSON locally instead.

## Lab 2.5 — Nested JSON

```python
from pyspark.sql import functions as F
df = spark.table("lab.ingest.orders_al")
display(df.select("order_id", F.explode_outer("items").alias("i")).select("order_id", "i.sku", "i.qty"))
```

## Lab 2.6 — Upload UI

Download any small CSV, **New → Add data → Upload files**, create `lab.ingest.mapping`, then
`DESCRIBE EXTENDED` it (managed Delta table).

**Self-check questions:** Why did the second COPY INTO load 0 rows? Why did Auto Loader fail once with
`addNewColumns`? What would `failOnNewColumns` have done?
