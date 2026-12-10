# Section 3: Data Manipulation (12%)

~7 questions. It asks: **"Can you transform large datasets correctly and efficiently — windows,
joins, aggregations at scale; semi-structured data with VARIANT; AI-powered enrichment; and
quality enforcement with expectations?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **VARIANT** | A column type that stores semi-structured JSON efficiently. | Ingest JSON with changing shape without breaking the schema; query fields with `:` paths. |
| **Expectation** | A data-quality rule on a pipeline dataset (e.g. `id IS NOT NULL`) with an action: warn, drop row, or fail. | Catching bad data automatically and measuring quality every run. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Skew** | When one key/partition has far more data than the others, so one task runs much longer. | Explains "99% done, one task still running". Fixed with AQE skew handling, salting or broadcasting. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **AQE** | Adaptive Query Execution — Spark re-plans a query while it runs, using real data sizes. | Automatically fixes skewed joins, merges tiny partitions and switches to broadcast joins. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Broadcast join** | Sending a small table to every worker so a join needs no shuffle of the big table. | Makes joins of big-with-small tables much faster. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **AI Functions** | SQL functions that call large language models (e.g. `ai_query`, `ai_classify`, `ai_summarize`). | Enriching text data inside pipelines and queries. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Streaming table** | A Delta table fed by a stream; each run processes only new input rows. | Incremental ingestion (append-only or CDC) with exactly-once guarantees. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Materialized view** | A table that stores the result of a query and is refreshed (incrementally when possible) as sources change. | Pre-computed joins/aggregates that stay correct, even after upstream updates or deletes. |
<!-- terms:end -->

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

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Watermark in update mode

![Watermarking in update mode](https://spark.apache.org/docs/latest/img/structured-streaming-watermark-update-mode.png)

*Source: [Apache Spark docs — apis-on-dataframes-and-datasets.html](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)*

**How to read it, step by step**

1. **Watermark = max event time seen − threshold** (dashed line), recalculated each trigger.
2. Late events *above* the watermark still update their window; events *below* it are dropped.
3. In update mode, changed window counts are emitted each trigger.
4. Example: threshold 10 min; max event time seen 12:21 → watermark 12:11; a late event at 12:04 for window 12:00–12:10 is dropped, one at 12:13 is accepted.

**What it means for you:** The watermark trades completeness for bounded state/memory. In update mode results can be revised every trigger until the watermark passes the window.

**Exam angle:** Professional §3: `withWatermark('event_time', '10 minutes')` bounds state for aggregations and stream-stream joins.

### Figure 2 — Tumbling vs sliding vs session windows

![Types of time windows](https://spark.apache.org/docs/latest/img/structured-streaming-time-window-types.jpg)

*Source: [Apache Spark docs — apis-on-dataframes-and-datasets.html](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)*

**How to read it, step by step**

1. **Tumbling:** fixed size, no overlap (each event in exactly one window).
2. **Sliding:** fixed size, overlapping (an event can be in several).
3. **Session:** dynamic size — a window stays open while events keep arriving within a gap.

**What it means for you:** Pick by question: hourly totals → tumbling; moving average → sliding; user visits → session.

**Exam angle:** Professional §3: `window()` vs `session_window()`.

### Figure 3 — Reference flow — streaming and change data capture (CDC)

![Spark Structured Streaming architecture on Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-streaming-cdc-05188366dc97a320f5318faacfaf0b1c.png)

*Source: [Databricks docs — lakehouse-architecture/reference#streaming-and-change-data-capture-cdc](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#streaming-and-change-data-capture-cdc)*

**How to read it, step by step**

1. **Left: message queues/streams** — Apache Kafka (or Amazon MSK) and Amazon Kinesis carry events (clicks, IoT readings) and database change events (CDC).
2. **Structured Streaming** (the streaming engine inside Spark, used by both notebooks and Lakeflow pipelines) reads the stream continuously or in micro-batches.
3. **CDC data** flows into **AUTO CDC** (formerly APPLY CHANGES) in a pipeline, which applies inserts/updates/deletes in the right order to a target table (SCD type 1 or 2).
4. **Delta tables in Unity Catalog** are the sink; they are immediately queryable by SQL/BI and can themselves be read as a stream by the next layer.

**What it means for you:** Streaming on Databricks is "the same tables, updated continuously". A Delta table can be both a streaming *sink* and a streaming *source*, which is how bronze → silver → gold stays incremental.

**Exam angle:** Professional §2–3: Kafka/Kinesis → Structured Streaming; ordered upserts from a change feed → AUTO CDC (`SEQUENCE BY`), SCD Type 2 → `STORED AS SCD TYPE 2`.
<!-- visuals:end -->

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
