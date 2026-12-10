# Section 9: Data Modeling (5%)

~3 questions. It asks: **"Can you design physical layouts (Delta/Iceberg) that scale, and dimensional
models that serve BI efficiently and consistently using materialized views and Unity Catalog metric
views?"**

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
