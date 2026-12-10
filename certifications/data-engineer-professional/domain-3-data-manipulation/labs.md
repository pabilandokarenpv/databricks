# Section 3 Labs — Data Manipulation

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
