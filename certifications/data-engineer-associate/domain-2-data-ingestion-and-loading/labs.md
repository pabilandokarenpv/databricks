# Section 2 Labs — Ingestion & Loading (Databricks Free Edition)

Setup: [`../../../labs/README.md`](../../../labs/README.md). Uses a managed volume as the landing zone.

```sql
CREATE SCHEMA IF NOT EXISTS lab.ingest;
CREATE VOLUME IF NOT EXISTS lab.ingest.landing;
```

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **COPY INTO** | A SQL command that loads files from a location into a table, skipping files already loaded. | Simple, idempotent batch file loads (thousands of files) without streaming. |
| **Idempotent** | Safe to run more than once with the same result (no duplicates). | Retries and re-runs don't corrupt data. |
| **Auto Loader** | Databricks' incremental file ingester (`cloudFiles` source): finds and loads only new files from cloud storage. | Ingesting landing-zone files reliably at any scale, with schema inference and evolution. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Schema evolution** | Allowing a table's columns to change (e.g. new columns) when new data arrives. | Ingestion keeps working when sources add fields. |
| **Checkpoint** | A folder where a stream records which data it has processed and its state. | Lets a stream restart exactly where it stopped, without duplicates or gaps. |
| **CLI / SDK / REST API** | Ways to control Databricks from code: command line tool, language libraries, HTTP endpoints. | Automation and integration with other systems. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
<!-- terms:end -->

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

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Where volumes sit in Unity Catalog

![Unity Catalog object model diagram, focused on volume](https://docs.databricks.com/aws/en/assets/images/object-model-volume-d472dba24dca8002ff629cde896d4753.png)

*Source: [Databricks docs — volumes](https://docs.databricks.com/aws/en/volumes/)*

**How to read it, step by step**

1. Top: **metastore** → **catalog** → **schema** (the same three-level namespace as tables).
2. Inside a schema, a **volume** sits next to tables, views, functions and models.
3. A volume governs **files** (CSV, JSON, images, PDFs, wheels) rather than rows; its path is `/Volumes/<catalog>/<schema>/<volume>/...`.
4. Volumes are *managed* (storage handled by Unity Catalog) or *external* (pointing at an external location you control).

**What it means for you:** Volumes replace DBFS mounts: file access gets the same GRANT-based permissions and auditing as tables. Auto Loader and COPY INTO commonly read landing files from a volume.

**Exam angle:** Associate §1/§2/§7: non-tabular files → **volume**; privileges are `READ VOLUME` / `WRITE VOLUME`; path format `/Volumes/c/s/v/`.

### Figure 2 — Lakeflow Connect — how a SaaS connector pipeline runs

![Pipeline orchestration diagram for SaaS connectors](https://docs.databricks.com/aws/en/assets/images/saas-connector-orchestration-18ab6ef96dab616bb8d5bfb122f33bd9.png)

*Source: [Databricks docs — ingestion/lakeflow-connect](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/)*

**How to read it, step by step**

1. A **connection** in Unity Catalog stores the SaaS credentials (OAuth).
2. An **ingestion pipeline** calls the SaaS API and writes **streaming tables** in a destination catalog/schema.
3. A **job** (schedule) triggers the pipeline; each run pulls only new/changed records.

**What it means for you:** For SaaS sources there is no gateway — the pipeline talks to the vendor API directly on serverless compute.

**Exam angle:** Associate §2: SaaS connector = connection + ingestion pipeline (+ schedule).
<!-- visuals:end -->
