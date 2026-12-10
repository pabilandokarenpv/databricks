# Section 3 Labs — Data Manipulation

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Query profile** | A visual breakdown of how a SQL query ran: operators, time, rows, spill. | Finding why a SQL query is slow. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **VARIANT** | A column type that stores semi-structured JSON efficiently. | Ingest JSON with changing shape without breaking the schema; query fields with `:` paths. |
| **AI Functions** | SQL functions that call large language models (e.g. `ai_query`, `ai_classify`, `ai_summarize`). | Enriching text data inside pipelines and queries. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
<!-- terms:end -->

## Lab 3.1 — Windows at scale

```sql
-- Top 3 parts by revenue per supplier (TPCH)
SELECT l_suppkey, l_partkey, sum(l_extendedprice) rev
FROM samples.tpch.lineitem GROUP BY ALL
QUALIFY dense_rank() OVER (PARTITION BY l_suppkey ORDER BY sum(l_extendedprice) DESC) <= 3;

-- Running total & 7-row moving average per customer
SELECT o_custkey, o_orderdate, o_totalprice,
  sum(o_totalprice) OVER (PARTITION BY o_custkey ORDER BY o_orderdate ROWS UNBOUNDED PRECEDING) running,
  avg(o_totalprice) OVER (PARTITION BY o_custkey ORDER BY o_orderdate ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) ma7
FROM samples.tpch.orders;
```

Run one window **without** `PARTITION BY` on `lineitem` and look at the query profile (single-task
sort/window) — then cancel.

## Lab 3.2 — VARIANT

```sql
CREATE OR REPLACE TABLE lab.pro.iot_raw AS SELECT * FROM VALUES
 ('{"device":{"id":"d1"},"reading":{"temp":21.5,"humidity":40},"tags":["a","b"]}'),
 ('{"device":{"id":"d2"},"reading":{"temp":"hot"}}'),
 ('{bad json')
AS t(raw);

CREATE OR REPLACE TABLE lab.pro.iot_v AS SELECT try_parse_json(raw) AS v FROM lab.pro.iot_raw;
SELECT v:device.id::STRING id,
       try_variant_get(v, '$.reading.temp', 'DOUBLE') temp,
       v:tags[0]::STRING first_tag,
       schema_of_variant(v) shape
FROM lab.pro.iot_v;
```

## Lab 3.3 — AI functions

```sql
SELECT text,
       ai_classify(text, array('delivery','quality','price')) topic,
       ai_analyze_sentiment(text) sentiment,
       ai_mask(text, array('email','phone')) masked
FROM VALUES ('Package arrived late, email me at ana@ex.com'),
            ('Great quality for the price!') AS t(text);
```

(Free Edition provides limited Foundation Model API access; if unavailable, read the outputs in
[`semi-structured-variant-and-ai-functions.md`](../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md).)

## Lab 3.4 — Quarantine pattern in a pipeline

```python
from pyspark import pipelines as dp
rules = {"valid_id": "order_id IS NOT NULL", "positive": "amount > 0"}
quarantine = "NOT(" + " AND ".join(rules.values()) + ")"

@dp.table
def bronze_orders():
    return spark.readStream.table("lab.ingest.orders_al")

@dp.table
@dp.expect_all_or_drop(rules)
def silver_orders_valid():
    return spark.readStream.table("bronze_orders")

@dp.table
def silver_orders_quarantine():
    return spark.readStream.table("bronze_orders").where(quarantine)
```

Run; confirm valid + quarantine counts = bronze count; inspect data-quality metrics in the event log.

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Event-time windows — counts per 10-minute window sliding every 5 minutes

![Window operations](https://spark.apache.org/docs/latest/img/structured-streaming-window.png)

*Source: [Apache Spark docs — apis-on-dataframes-and-datasets.html](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)*

**How to read it, step by step**

1. Each event is assigned to every window its **event time** falls into (sliding windows overlap).
2. Counts are kept per window × key.
3. With 10-min windows sliding every 5 min, an event at 12:07 falls in both 12:00–12:10 and 12:05–12:15.
4. Result rows are keyed by (window, word).

**What it means for you:** Group by *when the event happened* (event time), not when it arrived (processing time) — so late-arriving events still count in the right window.

**Exam angle:** Professional §3: `window(col, '10 minutes', '5 minutes')`.

### Figure 2 — Late data — an old event updates an old window

![Handling late data](https://spark.apache.org/docs/latest/img/structured-streaming-late-data.png)

*Source: [Apache Spark docs — apis-on-dataframes-and-datasets.html](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)*

**How to read it, step by step**

1. An event generated at 12:04 arrives at 12:11; Spark still updates the 12:00–12:10 window because it keeps that window's **state**.
2. Without limits the engine would keep every old window's state forever in case more late data arrives.
3. Watermarks (next figures) tell Spark when it may safely drop old state.

**What it means for you:** Late data handling is a trade-off: keep state longer (more correct, more memory) or drop it sooner (less memory, late events ignored).

**Exam angle:** Professional §3.
<!-- visuals:end -->
