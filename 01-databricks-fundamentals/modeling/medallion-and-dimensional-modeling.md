# Medallion Architecture & Dimensional Modeling on Databricks — Bronze/Silver/Gold, Gold Objects, Materialized Views, UC Metric Views, Layout by Grain

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 3.1, 3.6 (Gold layer objects: MVs, views, streaming tables, BI tables) · [Professional](../../certifications/data-engineer-professional/README.md) Section **9** (9.1 layouts by grain/access/compaction; 9.2 dimensional models with MVs and UC metric views)
> *Concepts first: [`../../00-foundations/04-data-modeling.md`](../../00-foundations/04-data-modeling.md).*

## Definition

The **medallion architecture** organises lakehouse data into layers of increasing quality:
**bronze** (raw, as ingested), **silver** (cleaned, conformed, de-duplicated, joined), **gold**
(business-level aggregates and dimensional models for consumption). On top of gold, **UC metric
views** define governed business metrics once for dashboards, Genie, and SQL.

## Plain-English Analogy

**Ore → refined metal → jewellery.** Bronze is the ore exactly as mined (keep it — you may refine it
differently later). Silver is purified metal of known quality. Gold is the finished piece shaped for
a specific buyer.

## How It Works

![Medallion architecture: bronze (raw ingestion and history), silver (filtered, cleaned, augmented), gold (business-level aggregates) layers, feeding BI, ML, and streaming analytics](https://docs.databricks.com/aws/en/assets/images/medallion-architecture-15e2d57ad70d28b1701dda4f7271d862.png)

*Source: [Databricks docs — Medallion architecture](https://docs.databricks.com/aws/en/lakehouse/medallion). Read left to right: sources (batch and streaming) land unchanged in **bronze**, which preserves full history for replay; **silver** applies cleaning, validation, de-duplication, and joins so the data represents an enterprise view of key entities; **gold** shapes silver into project-specific, aggregated, read-optimized tables for reporting, ML, and apps. Quality and structure increase left to right; each layer can be rebuilt from the one before.*

```mermaid
flowchart LR
    subgraph Bronze["BRONZE — raw"]
        b1["append-only, source schema<br/>+ ingest metadata (_metadata.file_path,<br/>ingested_at, _rescued_data)"]
    end
    subgraph Silver["SILVER — cleaned & conformed"]
        s1["typed, deduped, validated (expectations)<br/>CDC applied (SCD1/SCD2)<br/>joined/enriched entities"]
    end
    subgraph Gold["GOLD — consumption"]
        g1["star schemas: facts + dims<br/>materialized-view aggregates<br/>metric views (semantic layer)"]
    end
    Bronze -->|"streaming tables<br/>(incremental)"| Silver -->|"MVs / streaming tables / tables"| Gold
    Gold --> BI[AI/BI dashboards & Genie]
    Gold --> ML[ML features]
    Gold --> SH[Sharing]
```

## Key Concepts

### Layer responsibilities

| | Bronze | Silver | Gold |
|---|---|---|---|
| Content | Raw records exactly as received (often STRING/VARIANT) | Cleaned, typed, deduped, conformed entities | Aggregates, star schemas, feature tables |
| Typical object | **Streaming table** (Auto Loader / Lakeflow Connect) | Streaming table (append/CDC), sometimes MV | **Materialized views**, tables, views, **metric views** |
| Quality rules | Minimal (keep everything; rescue bad data) | Expectations: drop/quarantine/fail | Business validations, reconciliation |
| Who reads | Data engineers | Engineers, data scientists, analytics engineers | Analysts, BI, executives, apps |
| Retention | Long (replay) unless PII limits | Long | Per use |
| Access | Most restricted (raw PII) | Restricted | Broadest (governed) |

### Gold layer object choice (Associate 3.6)

| Object | Persisted | Freshness/refresh | Best for |
|---|---|---|---|
| **View** | ❌ | Always current (computed at query) | Light logic, security subsets, low query volume |
| **Materialized view** | ✅ | Refresh on schedule/trigger; incremental when possible | Expensive aggregations/joins read often (dashboards) |
| **Streaming table** | ✅ | Incremental, append | Real-time-ish gold from append streams (e.g., event counts) |
| **Table (BI/analytics table)** | ✅ | You write it (CTAS/MERGE in a job) | Full control, complex logic, snapshots |
| **Metric view** | ❌ (definition) | Query-time over source | Consistent KPIs across tools |

```mermaid
flowchart TD
    Q["Gold dataset needed"] --> A{"Read by many dashboards,<br/>expensive to compute?"}
    A -->|yes| B{"Source append-only and<br/>logic incremental by nature?"}
    B -->|yes| ST["Streaming table"]
    B -->|no| MV["Materialized view"]
    A -->|"no / must be always current<br/>& cheap"| V["View"]
    Q --> C{"Need a reusable governed<br/>KPI definition (Genie, BI)?"}
    C -->|yes| MET["Metric view"]
```

### UC metric views (Professional 9.2)

A **metric view** is a UC object (defined in YAML) declaring a **source** (table/view/SQL), **dimensions**
(group-by attributes, possibly from joined dimension tables), and **measures** (aggregations like
`SUM(amount) - SUM(returns)`), so every consumer computes the KPI identically. Queried with the
`MEASURE()` function.

```sql
CREATE OR REPLACE VIEW main.gold.sales_metrics
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
source: main.gold.fact_sales
joins:
  - name: store
    source: main.gold.dim_store
    on: source.store_sk = store.store_sk
dimensions:
  - name: Order Month
    expr: DATE_TRUNC('MONTH', order_date)
  - name: Region
    expr: store.region
measures:
  - name: Revenue
    expr: SUM(amount)
  - name: Orders
    expr: COUNT(DISTINCT order_id)
  - name: Avg Order Value
    expr: SUM(amount) / COUNT(DISTINCT order_id)
$$;

SELECT `Region`, `Order Month`, MEASURE(`Revenue`), MEASURE(`Avg Order Value`)
FROM main.gold.sales_metrics
GROUP BY ALL;
```

Why not just a view? A ratio like "Avg Order Value" must be re-aggregated correctly at any grain
(region, month, region×month) — metric views compute measures at query time for the requested
dimensions, avoiding the classic "average of averages" error, and they're governed/discoverable and
used by Genie and AI/BI.

### Dimensional models with MVs (Professional 9.2)

```sql
CREATE OR REPLACE MATERIALIZED VIEW main.gold.fact_daily_sales
CLUSTER BY (order_date)
AS SELECT o.order_date, s.store_sk, p.product_sk,
          SUM(o.qty) qty, SUM(o.amount) revenue, COUNT(*) lines
   FROM main.silver.order_lines o
   JOIN main.gold.dim_store s   ON o.store_id = s.store_id
   JOIN main.gold.dim_product p ON o.sku = p.sku AND p.is_current
   GROUP BY ALL;
```

- **Facts** pre-aggregated at a declared **grain** (day × store × product).
- **Dims** from silver; SCD2 dims via AUTO CDC.
- MVs keep the aggregates correct as silver changes (incremental refresh when possible).

### Physical layout by grain & access (Professional 9.1)

| Principle | Practice |
|---|---|
| **Partitions aligned to data grain** (only if partitioning at all) | Partition daily fact tables by **date** (the grain/time key), never by a finer grain or high-cardinality ID; each partition ≥ ~1 GB |
| **Clustering aligned to access patterns** | `CLUSTER BY` the columns most used in filters/joins (e.g. `customer_id`, `event_date`); up to 4 keys; `CLUSTER BY AUTO` if unknown |
| **Compaction for balanced file sizes** | OPTIMIZE / auto compaction / predictive optimization → avoid small files and skewed file sizes |
| Iceberg tables | Same principles: partition transforms (`days(ts)`), sort orders, compaction |

## Use Cases

- Retail: bronze POS events → silver order lines (deduped) → gold daily sales MV + metric view used
  by Genie and dashboards.
- Finance: SCD2 customer dimension + fact table for "revenue by segment at time of sale".

## When NOT to

- Don't skip bronze for "efficiency" — you lose replay ability.
- Don't create gold MVs nobody queries (refresh cost).
- Don't use views for heavy aggregations read hundreds of times a day.

## Why It's Important

- **Exam:** Associate 3.6 (choose gold object), Professional 9.1–9.2 (layout & metric views).

## Hands-on Lab

Build bronze/silver/gold for `samples.tpch`, create a gold MV and a metric view, and query it with
`MEASURE()`. See [Professional Domain 9 labs](../../certifications/data-engineer-professional/domain-9-data-modeling/labs.md).

## Exam Tips

- Raw + history for replay → **bronze**; clean/conformed → **silver**; aggregated/business → **gold**.
- Frequently read expensive aggregate → **materialized view**.
- One governed KPI definition used everywhere → **metric view** (query with `MEASURE()`).
- Partition by grain (date), cluster by access pattern, compact for balanced files.

## Related Terms

[Declarative pipelines](../pipelines/lakeflow-declarative-pipelines.md) · [AUTO CDC](../pipelines/auto-cdc-and-scd.md) ·
[Layout](../delta-lake/table-layout-and-optimization.md) · [Databricks SQL](../platform/databricks-sql.md)
