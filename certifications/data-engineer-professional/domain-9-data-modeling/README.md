# Section 9: Data Modeling (5%)

~3 questions. It asks: **"Can you design physical layouts (Delta/Iceberg) that scale, and dimensional
models that serve BI efficiently and consistently using materialized views and Unity Catalog metric
views?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Materialized view** | A table that stores the result of a query and is refreshed (incrementally when possible) as sources change. | Pre-computed joins/aggregates that stay correct, even after upstream updates or deletes. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Liquid clustering** | Delta's way of physically grouping rows with similar key values, adjustable at any time. | Lets queries skip files that can't match a filter — replaces partitioning and Z-ORDER for most tables. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Metric view** | A Unity Catalog object defining business metrics (measures and dimensions) once. | Consistent numbers across dashboards, Genie and SQL. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Genie** | Ask-in-plain-English interface that writes SQL against curated tables. | Self-service answers for non-SQL users. |
| **Predictive optimization** | Databricks automatically running OPTIMIZE, VACUUM and statistics collection on Unity Catalog managed tables. | No maintenance jobs to schedule; tables stay fast and cheap. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
<!-- terms:end -->

## Why this section is shaped the way it is

Modeling at Professional level joins **logical** design (grain, facts, dimensions, SCDs, governed
metrics) with **physical** design (partition by grain, cluster by access pattern, compact for
balanced files). Distractors partition by high-cardinality keys, define KPIs separately in every
dashboard, or pre-aggregate with views that recompute on every read.

## Plain-English analogies

- **Grain** = deciding whether a receipt line or a whole receipt is "one row".
- **Clustering by access pattern** = shelving books the way people actually search for them.
- **Metric view** = the company's official dictionary of KPIs — everyone uses the same definition.

Docs: [`medallion-and-dimensional-modeling.md`](../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) ·
[`table-layout-and-optimization.md`](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) ·
[`change-data-feed-and-uniform.md`](../../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md) ·
foundation [`04-data-modeling.md`](../../../00-foundations/04-data-modeling.md)

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Medallion architecture — bronze → silver → gold

![Medallion architecture: bronze, silver, gold layers](https://docs.databricks.com/aws/en/assets/images/medallion-architecture-15e2d57ad70d28b1701dda4f7271d862.png)

*Source: [Databricks docs — lakehouse/medallion](https://docs.databricks.com/aws/en/lakehouse/medallion)*

**How to read it, step by step**

1. **Left: sources** (batch files, streams, databases) land in **bronze**: raw data kept as-is, with ingestion metadata, full history.
2. **Silver**: cleaned, de-duplicated, type-cast, joined and conformed — the trustworthy "single version of the facts".
3. **Gold**: business-level aggregates and dimensional models built for a specific use (dashboards, ML features, reports).
4. **Right: consumers** — BI/reporting, data science/ML, streaming analytics — mostly read gold (sometimes silver).

**What it means for you:** Each layer raises quality one step and has one job. Because bronze keeps the raw data, you can always rebuild silver and gold when logic changes — no need to re-extract from the source.

**Exam angle:** Associate §3 / Professional §9: where should de-duplication, type casting and joins happen? → **silver**. Aggregates for BI? → **gold**. Raw, append-only, replayable? → **bronze**.

### Figure 2 — Metric views — define a metric once, use it everywhere

![Diagram showing that metric views are defined on source tables and consumed by many interfaces](https://docs.databricks.com/aws/en/assets/images/what-is-e47897bcd7c9a7a16b119c3b1857ee42.png)

*Source: [Databricks docs — metric-views](https://docs.databricks.com/aws/en/metric-views/)*

**How to read it, step by step**

1. **Bottom:** source tables (facts and dimensions).
2. **Middle:** a **metric view** (YAML definition in Unity Catalog) declares *dimensions* (things you group by) and *measures* (aggregations such as `SUM(revenue)`).
3. **Top:** consumers — SQL (`MEASURE(revenue)`), AI/BI dashboards, Genie, external BI tools — all get the same number.

**What it means for you:** Stops the "three dashboards, three definitions of revenue" problem. Measures are aggregated correctly at whatever grain the query asks for.

**Exam angle:** Professional §9: semantic layer → **metric views**, queried with `MEASURE()`.
<!-- visuals:end -->

## 9.1 — Scalable Delta/Iceberg layouts

```mermaid
flowchart TD
    T["Design a large table"] --> G["1. Declare grain<br/>(e.g., one row per event)"]
    G --> P{"2. Partition?"}
    P -->|"very large, low-cardinality time column always filtered,<br/>≥1 GB per partition"| PD["Partition by date (the grain's time key)"]
    P -->|"otherwise"| NP["No partitioning"]
    NP --> C["3. CLUSTER BY the top filter/join columns (≤4)<br/>or CLUSTER BY AUTO"]
    PD --> Z["(legacy) ZORDER within partitions"]
    C & Z --> K["4. Compaction: auto compaction / OPTIMIZE / predictive optimization<br/>→ balanced ~100MB–1GB files"]
```

| Principle | Good | Bad |
|---|---|---|
| Partition aligned to grain | Daily events partitioned by `event_date` | Partitioned by `event_ts` (per second) or `user_id` |
| Cluster aligned to access | `CLUSTER BY (customer_id, event_date)` for customer lookups | Clustering on rarely filtered columns |
| Compaction | Balanced file sizes | Thousands of KB-sized files from streaming |
| Iceberg | Partition transforms (`days(ts)`), sort order, compaction | Over-partitioning |

## 9.2 — Dimensional models with materialized views & metric views

```mermaid
flowchart LR
    SV[(silver order lines)] --> F["MV fact_daily_sales<br/>(grain: day × store × product)"]
    D1[(dim_store)] --> F
    D2[(dim_product SCD2)] --> F
    F --> MV2["metric view sales_metrics<br/>measures: Revenue, Orders, AOV<br/>dimensions: Month, Region, Category"]
    MV2 --> BI[AI/BI dashboards]
    MV2 --> GN[Genie]
    MV2 --> SQL["SQL: MEASURE(Revenue)"]
```

- **Materialized views** pre-compute aggregate facts; refreshed incrementally when possible; correct
  when silver changes.
- **Metric views** (UC) define measures once; queried with `MEASURE()`; ratios re-aggregate correctly
  at any grain; governed and used by Genie/dashboards.

## Worked scenarios

1. **Event table (40 TB) queried by date range and customer.** → Partition by `event_date` only if
   needed (or none), **cluster by `customer_id`** (+date), compaction via predictive optimization.
2. **Table partitioned by `order_id` has 80M tiny files.** → Remove partitioning; liquid clustering.
3. **Five dashboards compute "Average Order Value" differently.** → **Metric view** with AOV measure.
4. **Daily sales aggregate scanned by 300 dashboard queries/day; must reflect late silver
   corrections.** → **Materialized view** fact.
5. **Iceberg consumers need efficient reads.** → Iceberg partition transforms + compaction (or UniForm
   on a well-clustered Delta table).

## Common traps

| Trap | Reality |
|---|---|
| Partition by high-cardinality key | Small-file explosion |
| Average of averages across grains | Use metric views / re-aggregate from base measures |
| Views for heavy, frequently read aggregates | Use MVs |

## Must-know checklist

- [ ] Grain-aligned partitioning rules
- [ ] Clustering by access pattern; compaction mechanisms
- [ ] Star schema with MV facts; SCD2 dims
- [ ] Metric view YAML & `MEASURE()`

Labs: [`labs.md`](labs.md) · Practice: [`../practice-questions/domain-9-questions.md`](../practice-questions/domain-9-questions.md)
