# Section 3: Data Manipulation (12%)

~7 questions. It asks: **"Can you transform large datasets correctly and efficiently — windows,
joins, aggregations at scale; semi-structured data with VARIANT; AI-powered enrichment; and
quality enforcement with expectations?"**

## Why this section is shaped the way it is

These are the transformation tools beyond the Associate basics. At scale, a window without a
partition key or a skewed join takes hours; flexible JSON needs VARIANT rather than brittle schemas;
enrichment that once required ML teams is now an SQL function; and quality enforcement must choose
between quarantine, drop, or fail deliberately.

## Plain-English analogies

- **Window function** = each student's rank within their own class, without merging classes.
- **VARIANT** = a scanned letter with an index — flexible but fast to look up.
- **`ai_query`** = a reading assistant you can give any instruction; **`ai_classify`** = one that
  sorts into fixed bins.
- **Quarantine** = a rework station instead of the bin.

Docs: [`dataframe-api-and-spark-sql.md`](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) ·
[`performance-tuning-and-spark-ui.md`](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) ·
[`semi-structured-variant-and-ai-functions.md`](../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) ·
[`data-quality-expectations.md`](../../../01-databricks-fundamentals/pipelines/data-quality-expectations.md)

## 3.1 — Window functions, joins, aggregations at scale

```sql
-- Sessionize clicks: new session when gap > 30 min
WITH g AS (
  SELECT *, CASE WHEN timestampdiff(MINUTE, lag(ts) OVER (PARTITION BY user_id ORDER BY ts), ts) > 30
                 OR lag(ts) OVER (PARTITION BY user_id ORDER BY ts) IS NULL THEN 1 ELSE 0 END AS new_sess
  FROM silver.clicks)
SELECT *, sum(new_sess) OVER (PARTITION BY user_id ORDER BY ts ROWS UNBOUNDED PRECEDING) AS session_no
FROM g;

-- Top 3 products per category
SELECT * FROM gold.product_sales
QUALIFY dense_rank() OVER (PARTITION BY category ORDER BY revenue DESC) <= 3;

-- 7-day moving average per store
SELECT store_id, d, avg(revenue) OVER (PARTITION BY store_id ORDER BY d
       ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS rev_7d FROM gold.daily_store;
```

Scale considerations:

| Pattern | Risk | Mitigation |
|---|---|---|
| Window **without** `PARTITION BY` | All rows to one task | Always partition |
| Window/aggregation on skewed key | One giant task | Salting, two-stage aggregation, AQE |
| Large ⋈ small | Shuffle | Broadcast hint |
| Large ⋈ large on same key repeatedly | Repeated shuffles | Cluster both tables on the join key; filter early |
| Exact `COUNT(DISTINCT)` on billions | Memory/shuffle | `approx_count_distinct` if tolerance allowed |
| `RANGE` frames on timestamps | Correctness | Know `ROWS` vs `RANGE` semantics |

## 3.2 — VARIANT, `parse_json`, `variant_get`

```sql
SELECT v:device.id::STRING AS device_id,
       variant_get(v, '$.reading.temp', 'DOUBLE') AS temp,
       try_variant_get(v, '$.reading.humidity', 'INT') AS humidity,
       v:tags[0]::STRING AS first_tag
FROM bronze.iot_v;
```

| Function | Behaviour |
|---|---|
| `parse_json(str)` | String → VARIANT; **error** on malformed JSON |
| `try_parse_json(str)` | NULL on malformed |
| `v:path::type` | Path extraction + cast |
| `variant_get(v, '$.path', 'type')` | Typed extraction; error on invalid cast |
| `try_variant_get` | NULL on invalid cast |
| `schema_of_variant` / `schema_of_variant_agg` | Inspect shapes |
| `variant_explode` | Expand arrays/objects to rows |

## 3.3 — AI functions in pipelines

```sql
CREATE OR REFRESH STREAMING TABLE silver_reviews AS
SELECT *,
  ai_classify(text, array('delivery','quality','price','support')) AS topic,
  ai_analyze_sentiment(text) AS sentiment,
  ai_query('databricks-meta-llama-3-3-70b-instruct',
           concat('Extract the product name only: ', text)) AS product
FROM STREAM(bronze_reviews);
```

Design choices: **streaming table** so each row is enriched once (MV full recomputes re-pay tokens);
fixed label set → `ai_classify`; custom prompt/custom model endpoint → `ai_query` (with
`responseFormat` for structured output, `temperature 0`); PII removal → `ai_mask`; batch inference
is throughput-optimized; `failOnError => false` to keep the pipeline flowing and capture errors.

## 3.4 — Expectations: quarantine, drop, fail

| Requirement | Implementation |
|---|---|
| Keep rows but measure violations | `EXPECT (cond)` (warn) |
| Remove invalid rows | `ON VIOLATION DROP ROW` / `expect_or_drop` |
| Stop on contract breach | `ON VIOLATION FAIL UPDATE` / `expect_or_fail` |
| Keep invalid rows separately for review | **Quarantine**: valid table with `expect_all_or_drop(rules)` + quarantine table with `WHERE NOT(all rules)` |

```mermaid
flowchart LR
    B[(bronze)] --> V["silver_valid<br/>@expect_all_or_drop(rules)"]
    B --> Q["silver_quarantine<br/>WHERE NOT(rule1 AND rule2 …)"]
    V --> G[(gold)]
    Q --> R[steward review / replay]
```

## Worked scenarios

1. **"Latest 3 orders per customer" on 4B rows.** → `row_number()` window partitioned by customer,
   `QUALIFY ≤ 3`.
2. **A window with no `PARTITION BY` runs on a single task for hours.** → Add a partition key or
   restructure.
3. **Device JSON adds keys weekly; queries must be fast and robust.** → Store as **VARIANT**; extract
   with `:` / `variant_get`.
4. **Malformed JSON rows crash `parse_json`.** → `try_parse_json` + expectation/quarantine on NULL.
5. **Route support tickets into 5 known categories inside the pipeline.** → `ai_classify` in a
   streaming table.
6. **Use a custom fine-tuned model endpoint for enrichment from SQL.** → `ai_query('<endpoint>', …)`.
7. **Bad records must not reach silver but must be kept for audit.** → Quarantine pattern.
8. **Pipeline must halt if any currency code is unknown.** → `ON VIOLATION FAIL UPDATE`.

## Common traps

| Trap | Reality |
|---|---|
| `variant_get` returns NULL on bad cast | That's `try_variant_get`; `variant_get` errors |
| Expectations have a built-in "quarantine" action | Implement via inverted-rule table |
| AI enrichment in an MV is cheapest | Re-computation re-pays — prefer ST for append data |
| `RANK` = `ROW_NUMBER` | RANK ties share & gaps; ROW_NUMBER unique |

## Must-know checklist

- [ ] Window frames, ranking functions, QUALIFY, sessionization
- [ ] Scale pitfalls: unpartitioned windows, skew, broadcast
- [ ] VARIANT functions incl. try_ variants
- [ ] AI functions selection & pipeline cost considerations
- [ ] Expectation actions and quarantine

Labs: [`labs.md`](labs.md) · Practice: [`../practice-questions/domain-3-questions.md`](../practice-questions/domain-3-questions.md)
