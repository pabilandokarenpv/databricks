# Semi-Structured Data (STRUCT/ARRAY/MAP, JSON, VARIANT) & AI Functions (`ai_query`, `ai_classify`, `ai_extract`, `ai_mask`, …)

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 2.7 (ingest JSON/nested data), 3.3 (explode arrays) · [Professional](../../certifications/data-engineer-professional/README.md) Sections **3.2** (VARIANT, `parse_json`, `variant_get`), **3.3** (AI functions incl. `ai_query` for enrichment and classification in pipelines), 6.4 (PII masking)

## Definition

- **Semi-structured data** has structure that varies by record (JSON events with optional/nested
  fields). Databricks represents it with complex types (**STRUCT**, **ARRAY**, **MAP**), JSON
  strings, or the **VARIANT** type — a binary-encoded, flexible column that stores any JSON-like
  value efficiently and lets you query paths without a fixed schema.
- **AI functions** are built-in SQL functions that call large language models / Databricks model
  serving endpoints from SQL or DataFrames: general (`ai_query`) and task-specific
  (`ai_classify`, `ai_extract`, `ai_mask`, `ai_analyze_sentiment`, `ai_summarize`, `ai_translate`,
  `ai_fix_grammar`, `ai_similarity`, `ai_gen`, `ai_parse_document`).

## Plain-English Analogy

A STRUCT is a **form with fixed boxes**; a JSON string is a **handwritten letter** you must read every
time; VARIANT is a **scanned letter with an index** — flexible like a letter, but you can jump straight
to "the address line" quickly. AI functions are hiring a **reading assistant** that can tag, summarize,
or black out names in thousands of letters at once.

## How It Works — VARIANT

```mermaid
flowchart LR
    J["raw JSON strings<br/>{'user':{'id':7,'tags':['a','b']},'amt':12.5}"] -->|"parse_json() / read_files(..., variant)"| V["VARIANT column<br/>(binary, self-describing,<br/>shredded for fast paths)"]
    V -->|"v:user.id::int<br/>variant_get(v,'$.user.id','int')"| Q[Typed columns in silver]
    V -->|"schema drift: new keys<br/>just appear"| Q
```

## Key Concepts & Code

### Complex types

```sql
SELECT
  payload.customer.id            AS customer_id,     -- STRUCT dot access
  payload.items[0].sku           AS first_sku,       -- ARRAY index
  attributes['color']            AS color,           -- MAP key
  size(payload.items)            AS n_items
FROM bronze.orders_struct;

SELECT order_id, item.* FROM bronze.orders_struct LATERAL VIEW explode(payload.items) t AS item;
```

### JSON strings

```sql
SELECT raw:customer.id::string AS customer_id,                -- colon path syntax on JSON STRING
       from_json(raw, 'customer STRUCT<id STRING>, amount DOUBLE') AS parsed,
       get_json_object(raw, '$.amount') AS amount_str,
       schema_of_json('{"a":1,"b":[1,2]}') AS inferred_schema
FROM bronze.events_json;
```

### VARIANT (Professional 3.2)

```sql
CREATE TABLE bronze.events_v (id BIGINT, v VARIANT);

INSERT INTO bronze.events_v SELECT id, parse_json(raw) FROM bronze.events_json;   -- error on invalid JSON
-- try_parse_json(raw) returns NULL instead of error

SELECT
  v:user.id::BIGINT                        AS user_id,         -- path + cast
  variant_get(v, '$.amount', 'DECIMAL(10,2)') AS amount,       -- typed extraction (error on bad cast)
  try_variant_get(v, '$.amount', 'INT')    AS amount_int,      -- NULL on bad cast
  v:items[0].sku::STRING                   AS first_sku,
  schema_of_variant(v)                     AS shape,
  is_variant_null(v:coupon)                AS coupon_is_null
FROM bronze.events_v;

-- Expand arrays/objects inside a VARIANT
SELECT id, f.key, f.value FROM bronze.events_v, LATERAL variant_explode(v:attributes) AS f;

-- Ingest JSON straight to VARIANT
SELECT * FROM read_files('/Volumes/main/raw/events/', format => 'json', singleVariantColumn => 'v');
```

| Representation | Schema needed | Query speed | Schema drift | Use |
|---|---|---|---|---|
| JSON **STRING** | No | Slow (parse every query) | Easy | Rarely; temporary |
| **STRUCT/ARRAY** | Yes (fixed) | Fast | Needs evolution | Known, stable schema |
| **VARIANT** | No | Fast (binary + shredding) | Easy | **Evolving/unknown JSON**, bronze/silver for API/event data |

### AI functions (Professional 3.3)

```sql
-- Task-specific
SELECT ticket_id,
       ai_classify(body, array('billing', 'technical', 'account', 'other')) AS category,
       ai_analyze_sentiment(body)                                          AS sentiment,
       ai_extract(body, array('order_id', 'product'))                      AS entities,
       ai_mask(body, array('email', 'phone', 'person'))                     AS body_redacted,
       ai_summarize(body, 30)                                               AS summary
FROM silver.support_tickets;

-- General-purpose: any serving endpoint (Foundation Model APIs, external, or your own model)
SELECT review_id,
       ai_query('databricks-meta-llama-3-3-70b-instruct',
                concat('Classify this review as POSITIVE, NEGATIVE or NEUTRAL. Answer one word. Review: ', text),
                modelParameters => named_struct('temperature', 0.0)) AS label,
       ai_query('my_churn_model_endpoint', named_struct('tenure', tenure, 'plan', plan)) AS churn_score
FROM silver.reviews;

-- Structured output via responseFormat (JSON schema) for reliable parsing
SELECT ai_query('databricks-claude-sonnet-4',
                concat('Extract fields from: ', body),
                responseFormat => 'STRUCT<company:STRING, amount:DOUBLE>') AS extracted
FROM bronze.invoices_text;

-- Documents
SELECT path, ai_parse_document(content) AS parsed FROM read_files('/Volumes/main/raw/pdfs/', format => 'binaryFile');
```

Using AI functions **in pipelines**:

```sql
CREATE OR REFRESH STREAMING TABLE silver_reviews_enriched
AS SELECT *, ai_classify(text, array('shipping','quality','price','service')) AS topic
FROM STREAM(bronze_reviews);
```

Production considerations: **batch inference** is optimized for throughput (AI functions on tables
run as batch jobs); cost per token; use `temperature 0` for deterministic labels; set `failOnError
=> false` to get error columns rather than failing; cache/enrich once (streaming table processes each
row once — cheaper than MV recomputation); governance via UC on serving endpoints.

| Need | Function |
|---|---|
| Choose among fixed labels | `ai_classify` |
| Pull named fields from text | `ai_extract` (or `ai_query` + `responseFormat`) |
| Remove PII from text | `ai_mask` |
| Any prompt / custom model / own endpoint | **`ai_query`** |
| Sentiment | `ai_analyze_sentiment` |
| PDFs/images to text/structure | `ai_parse_document` |

## Use Cases

- Clickstream JSON with evolving properties stored as VARIANT in bronze; promoted fields to typed silver columns.
- Ticket routing: `ai_classify` in a streaming table, then a job branches on volumes per category.
- PII redaction of chat transcripts with `ai_mask` before silver.

## When NOT to

- VARIANT for a stable, well-known schema queried heavily by BI → typed columns are clearer.
- AI functions for deterministic rules a regex/SQL can do (cheaper, exact).
- `ai_query` on MVs that fully recompute daily over the same rows → re-pays tokens; prefer streaming
  tables for append-only enrichment.

## Why It's Important

- **Exam:** Professional 3.2–3.3 explicitly; Associate 2.7/3.3 for nested JSON and explode.

## Hands-on Lab

Convert a JSON string column to VARIANT, extract with `:` paths and `variant_get`, explode an array;
run `ai_classify` and `ai_query` on 20 sample texts (Free Edition supports Foundation Model API pay-per-token
endpoints with limits). See [Professional Domain 3 labs](../../certifications/data-engineer-professional/domain-3-data-manipulation/labs.md).

## Exam Tips

- Flexible JSON, fast queries, no fixed schema → **VARIANT** (`parse_json`, `v:path::type`,
  `variant_get`).
- `try_` variants return NULL instead of failing.
- Custom prompt or own model endpoint in SQL → **`ai_query`**; fixed label set → **`ai_classify`**.
- Enrich each new row once, cheaply → AI function inside a **streaming table**.

## Related Terms

[DataFrame API](../spark/dataframe-api-and-spark-sql.md) · [Ingestion](../ingestion/lakeflow-connect.md) ·
[PII](../security/data-privacy-pii-and-compliance.md) · [File formats](../../00-foundations/02-data-storage-and-file-formats.md)
