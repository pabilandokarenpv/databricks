# Professional — Section 3: Data Manipulation — Practice Questions (7)

Covers [Section 3 (12%)](../domain-3-data-manipulation/README.md). Each question is followed immediately by the correct answer, why it's right, and why every other option is wrong. Work them right after studying the section; a miss means re-read the linked doc.

---

## Question 1

*(Section 3: Data Manipulation (12%))*

A query must flag each transaction where the amount is more than 3× the customer's average of their previous 30 transactions. Which approach is correct and scalable?

A) A window ordered by `ts` with no partition
B) A self-join of the table to itself on customer_id without time constraints
C) A window partitioned by `customer_id`, ordered by `ts`, with frame `ROWS BETWEEN 30 PRECEDING AND 1 PRECEDING` to compute the trailing average, then compare
D) groupBy(customer_id).avg(amount) joined back to every row

**Correct Answer: C**

**Why correct:** A partitioned window with a bounded frame computes trailing statistics per customer without shuffling everything to one task.

**Why the others are wrong:**
- **A** — No partition sends all rows to a single task.
- **B** — An unconstrained self-join explodes row counts.
- **D** — A global average per customer ignores the 'previous 30' requirement.

Reference: [dataframe-api-and-spark-sql.md](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 2

*(Section 3: Data Manipulation (12%))*

IoT payloads are stored as VARIANT in `v`. Some devices send `temp` as a number and others as strings like `"hot"`. A query must return a DOUBLE and NULL for non-numeric values without failing. Which expression should be used?

A) `parse_json(v:temp)`
B) `try_variant_get(v, '$.temp', 'DOUBLE')`
C) `variant_get(v, '$.temp', 'DOUBLE')`
D) `v:temp::INT`

**Correct Answer: B**

**Why correct:** try_variant_get returns NULL when the cast is invalid instead of raising an error.

**Why the others are wrong:**
- **A** — parse_json converts strings to VARIANT; it doesn't extract a DOUBLE.
- **C** — variant_get errors on an invalid cast.
- **D** — A strict cast to INT would fail and changes the type.

Reference: [semi-structured-variant-and-ai-functions.md](../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 3

*(Section 3: Data Manipulation (12%))*

A bronze table stores raw API responses as JSON strings. A silver table must store them as VARIANT, but malformed JSON must not fail the pipeline; malformed rows should be quarantined. Which approach fits?

A) Use `try_parse_json(raw)` and route rows where the result is NULL to a quarantine table via inverted expectations
B) Use `parse_json(raw)` directly
C) Cast the string to STRUCT
D) Store as BINARY

**Correct Answer: A**

**Why correct:** try_parse_json yields NULL on malformed input, enabling quarantine logic without pipeline failure.

**Why the others are wrong:**
- **B** — parse_json errors on malformed JSON.
- **C** — Casting a string to STRUCT isn't valid for JSON parsing.
- **D** — Binary storage isn't queryable.

Reference: [semi-structured-variant-and-ai-functions.md](../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 4

*(Section 3: Data Manipulation (12%))*

A support platform wants each new ticket in a streaming silver table classified into one of `billing`, `technical`, `account`, `other`, using an LLM, at the lowest token cost. Which design fits best?

A) Export tickets to a spreadsheet for manual labeling
B) Use `ai_classify(body, array('billing','technical','account','other'))` in a streaming table so each ticket is classified once
C) Use `ai_query` with a long free-form prompt in a materialized view that fully recomputes daily
D) Use a Python UDF calling a public website

**Correct Answer: B**

**Why correct:** ai_classify is purpose-built for fixed label sets, and streaming tables process each row once, avoiding repeated inference costs.

**Why the others are wrong:**
- **A** — Manual labeling doesn't scale.
- **C** — Full recomputation re-pays inference costs on old rows.
- **D** — Uncontrolled external calls lack governance and performance.

Reference: [semi-structured-variant-and-ai-functions.md](../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 5

*(Section 3: Data Manipulation (12%))*

A pipeline needs to extract `vendor_name` and `invoice_total` as typed fields from free-text invoice descriptions using a model serving endpoint, with reliably parseable output. Which approach fits?

A) `ai_query('<endpoint>', prompt, responseFormat => 'STRUCT<vendor_name:STRING, invoice_total:DOUBLE>')`
B) `ai_classify(description, array('vendor','total'))`
C) `regexp_extract` on every possible format
D) `ai_mask(description, array('vendor'))`

**Correct Answer: A**

**Why correct:** ai_query supports structured outputs via responseFormat, yielding typed fields from a custom prompt/endpoint.

**Why the others are wrong:**
- **B** — ai_classify picks a label; it doesn't extract values.
- **C** — Regex can't cover arbitrary free text reliably.
- **D** — ai_mask redacts entities rather than extracting them.

Reference: [semi-structured-variant-and-ai-functions.md](../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 6

*(Section 3: Data Manipulation (12%))*

A silver pipeline must keep invalid records out of silver, keep them for review, and still fail the update if a record lacks a primary key (which indicates a broken source). How should expectations be designed?

A) No expectations; validate in the dashboard
B) Warn-only expectations on all rules
C) `expect_or_fail` on the primary-key rule; `expect_all_or_drop` for other rules on silver; and a quarantine table selecting rows that fail the other rules
D) `expect_or_drop` on the primary key and fail on everything else

**Correct Answer: C**

**Why correct:** Combining fail for critical contract breaks, drop for row-level issues, and a quarantine table meets all three requirements.

**Why the others are wrong:**
- **A** — Dashboard validation is too late.
- **B** — Warn-only lets invalid records into silver.
- **D** — This reverses severity and would stop on minor issues.

Reference: [data-quality-expectations.md](../../../01-databricks-fundamentals/pipelines/data-quality-expectations.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

## Question 7

*(Section 3: Data Manipulation (12%))*

A daily aggregation joins a 3 TB `events` table to a 2 TB `sessions` table on `session_id` and is dominated by shuffles. Both tables are reused in many such joins. Which change most reduces repeated shuffle cost?

A) Broadcast the 2 TB table
B) Convert both tables to CSV
C) Increase driver memory
D) Liquid-cluster both tables on `session_id` (and filter/project early) so data is co-located and scans skip irrelevant files

**Correct Answer: D**

**Why correct:** Clustering on the join key improves co-location and data skipping; early filtering/projection cuts shuffled bytes. Broadcasting terabytes is infeasible.

**Why the others are wrong:**
- **A** — A 2 TB table can't be broadcast.
- **B** — CSV is slower and larger than Delta/Parquet.
- **C** — Driver memory isn't the bottleneck.

Reference: [dataframe-api-and-spark-sql.md](../../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Section 3 guide](../domain-3-data-manipulation/README.md)

---

<!-- visuals:start -->
---

## Visual review — official images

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
<!-- visuals:end -->

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **DataFrame** | A table-like object in code (rows and named columns) that Spark processes in parallel. | The main way to transform data in Python/Scala; same engine as SQL. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **VARIANT** | A column type that stores semi-structured JSON efficiently. | Ingest JSON with changing shape without breaking the schema; query fields with `:` paths. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
<!-- terms:end -->
