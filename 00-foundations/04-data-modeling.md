# Data Modeling Fundamentals — Normalization, Star Schemas, Facts & Dimensions, Grain, SCDs

> **Appears in:** Foundation for [Associate](../certifications/data-engineer-associate/README.md) Section 3 (silver/gold modeling) and [Professional](../certifications/data-engineer-professional/README.md) Sections 1.7 (SCD Type 1/2) and 9 (dimensional models, metric views).

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **SCD Type 1 / Type 2** | Slowly changing dimension: Type 1 overwrites old values; Type 2 keeps history with start/end dates per version. | Type 1 for "current state"; Type 2 when you must know what a value was at a past time. |
| **Metric view** | A Unity Catalog object defining business metrics (measures and dimensions) once. | Consistent numbers across dashboards, Genie and SQL. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Materialized view** | A table that stores the result of a query and is refreshed (incrementally when possible) as sources change. | Pre-computed joins/aggregates that stay correct, even after upstream updates or deletes. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **AUTO CDC / APPLY CHANGES** | Pipeline API that applies a CDC feed to a target table in the correct order (`SEQUENCE BY`). | Builds SCD Type 1 or Type 2 tables without hand-written MERGE logic. |
| **CDC** | Change data capture — capturing inserts, updates and deletes from a source as a stream of change events. | Keeping a copy in sync without reloading everything. |
| **Genie** | Ask-in-plain-English interface that writes SQL against curated tables. | Self-service answers for non-SQL users. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
<!-- terms:end -->

## Definition

**Data modeling** is deciding how data is split into tables, what each row represents, how
tables relate through keys, and how history is kept — so that queries are correct, fast, and
easy to write.

## Plain-English Analogy

A **receipt** is a fact: *on this date, this customer bought this product at this store for this
amount*. The **customer card**, **product catalog**, and **store directory** are dimensions —
descriptive context you look the receipt's codes up in. A star schema is a shoebox of receipts
(fact table) surrounded by the reference binders (dimension tables).

## Purpose

Operational databases are modeled to make **writes** safe and fast (normalized — no duplicated
data). Analytics needs **reads** to be simple and fast (fewer joins, pre-computed aggregates,
history preserved). Data engineers reshape from the first style into the second, layer by layer.

## How It Works — from normalized OLTP to a star schema

```mermaid
erDiagram
    DIM_CUSTOMER ||--o{ FACT_SALES : "customer_sk"
    DIM_PRODUCT  ||--o{ FACT_SALES : "product_sk"
    DIM_STORE    ||--o{ FACT_SALES : "store_sk"
    DIM_DATE     ||--o{ FACT_SALES : "date_sk"
    FACT_SALES {
        bigint sale_id
        int date_sk
        bigint customer_sk
        bigint product_sk
        int store_sk
        int quantity
        decimal amount
    }
    DIM_CUSTOMER {
        bigint customer_sk PK
        string customer_id "natural/business key"
        string name
        string segment
        date valid_from
        date valid_to
        boolean is_current
    }
    DIM_PRODUCT {
        bigint product_sk PK
        string sku
        string category
    }
    DIM_STORE {
        int store_sk PK
        string city
        string region
    }
    DIM_DATE {
        int date_sk PK
        date calendar_date
        int fiscal_quarter
    }
```

1. The **fact table** (`FACT_SALES`) holds one row per sale line — measurable numbers
   (`quantity`, `amount`) plus foreign keys to dimensions. It is long and narrow and grows fast.
2. Each **dimension** holds descriptive attributes (`segment`, `category`, `region`) used to
   filter and group. They are wide and comparatively small.
3. Queries join the fact to a few dimensions and aggregate:
   `SUM(amount) GROUP BY region, fiscal_quarter`.
4. `DIM_CUSTOMER` carries `valid_from / valid_to / is_current` — it is an **SCD Type 2**
   dimension that keeps the history of each customer's changes (explained below).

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

## Key Concepts

### Normalization vs denormalization

| | Normalized (3NF) | Denormalized (star / wide tables) |
|---|---|---|
| Duplicate data | Avoided | Accepted |
| Joins per query | Many | Few |
| Best for | OLTP writes, integrity | Analytics reads, BI |
| Where in medallion | Sources / sometimes silver | Gold |

### Grain

The **grain** is *what one row means*. "One row per order line", "one row per customer per
day". Declare it before anything else — mixing grains (daily rows and monthly rows in one table)
causes double-counting. The Professional exam's Section 9.1 explicitly says *align partitions to
data grain*.

### Keys

| Key | Meaning |
|---|---|
| **Natural / business key** | The ID from the source system (`customer_id = 'C-1001'`). |
| **Surrogate key** | A warehouse-generated ID (`customer_sk = 58`) — needed when one business key has several historical rows (SCD2). On Databricks often an `IDENTITY` column or a hash. |
| **Primary / foreign key constraints** | On Databricks they are **informational** (not enforced) but help BI tools and the optimizer. |
| **Composite key** | Uniqueness defined by several columns (`order_id, line_no`). |

### Star vs snowflake

- **Star**: dimensions are flat (city and region both in `DIM_STORE`). Fewer joins → preferred
  for BI.
- **Snowflake**: dimensions normalized further (`DIM_STORE → DIM_CITY → DIM_REGION`). Less
  redundancy, more joins.

### Slowly Changing Dimensions (SCD)

Dimension attributes change: a customer moves from "Silver" to "Gold" segment. How do you
record it?

| Type | Behaviour | History kept? | Example |
|---|---|---|---|
| **Type 0** | Never change | — | Date of birth |
| **Type 1** | **Overwrite** the old value | ❌ | Fix a typo in a name; "current segment only" |
| **Type 2** | **Add a new row**; close the old one (`valid_to`, `is_current=false`) | ✅ full | Report revenue by the segment the customer had *at the time of the sale* |
| **Type 3** | Add a "previous value" column | Only one prior value | `segment`, `previous_segment` |

```mermaid
sequenceDiagram
    participant Src as Source CDC feed
    participant D as dim_customer (SCD2)
    Src->>D: C-1001 segment=Silver @ 2026-01-05
    Note over D: row1: Silver, valid_from 01-05, valid_to NULL, current
    Src->>D: C-1001 segment=Gold @ 2026-06-10
    Note over D: row1: Silver, valid_to 06-10, not current
    Note over D: row2: Gold, valid_from 06-10, valid_to NULL, current
    Src->>D: C-1001 name typo fix (Type 1 column)
    Note over D: name overwritten on row2 only
```

On Databricks you rarely hand-write SCD logic: Lakeflow Spark Declarative Pipelines'
**`AUTO CDC ... STORED AS SCD TYPE 1 | 2`** does it, handling out-of-order events. See
[`auto-cdc-and-scd.md`](../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md).

### Fact table types

| Type | One row per | Example |
|---|---|---|
| Transaction fact | event | each sale line |
| Periodic snapshot | entity per period | account balance per day |
| Accumulating snapshot | process instance, updated as it progresses | order with placed/shipped/delivered timestamps |

### Aggregates, materialized views, and metric views

- **Pre-computed aggregates** (daily revenue by region) make dashboards fast. On Databricks,
  build them as **materialized views**, which refresh incrementally.
- A **semantic / metric layer** defines a business metric *once* ("net revenue = gross − returns −
  discounts") so every dashboard and AI agent computes it identically. On Databricks: **Unity
  Catalog metric views** (Professional 9.2).

### Data Vault and One Big Table (awareness)

- **Data Vault** (hubs, links, satellites) — auditable, insert-only modeling for complex
  enterprises; sometimes used in silver.
- **One Big Table (OBT)** — fully denormalized wide table; easy for BI, expensive to maintain.

## Code You Should Recognize

```sql
-- A gold fact + dimension join with aggregation
SELECT d.region, dt.fiscal_quarter, SUM(f.amount) AS revenue
FROM gold.fact_sales f
JOIN gold.dim_store d  ON f.store_sk = d.store_sk
JOIN gold.dim_date  dt ON f.date_sk  = dt.date_sk
GROUP BY d.region, dt.fiscal_quarter;

-- Point-in-time join to an SCD2 dimension: the segment the customer had WHEN the sale happened
SELECT f.sale_id, c.segment
FROM silver.sales f
JOIN gold.dim_customer c
  ON f.customer_id = c.customer_id
 AND f.sale_ts >= c.valid_from
 AND (f.sale_ts < c.valid_to OR c.valid_to IS NULL);

-- Surrogate key with an identity column
CREATE TABLE gold.dim_product (
  product_sk BIGINT GENERATED ALWAYS AS IDENTITY,
  sku STRING NOT NULL,
  category STRING,
  CONSTRAINT pk_product PRIMARY KEY (product_sk)   -- informational
);
```

## Use Cases

- **Finance reporting by historical segment** → SCD Type 2 customer dimension.
- **"Show me the current address"** → SCD Type 1.
- **Executive KPI dashboard used by 300 people** → materialized-view aggregates + metric view.

## When NOT to use it

- Don't build a full star schema for an exploratory one-off analysis — a view is enough.
- Don't use SCD Type 2 for attributes nobody analyses historically — it multiplies rows for no
  benefit; use Type 1.

## Why It's Important

- **Real world:** wrong grain and wrong SCD type are the most common causes of "the dashboard
  numbers don't match finance".
- **Exam:** Professional 1.7 (AUTO CDC SCD Type 1 vs 2) and 9.2 (dimensional models with
  materialized views and metric views); Associate 3.6 (gold layer objects).

## Hands-on Lab

Build `dim_customer` as SCD Type 1 and Type 2 from the same three-version change feed, then run
the point-in-time join above. Steps in the Professional
[Domain 1 labs](../certifications/data-engineer-professional/domain-1-code-development-python-sql/labs.md).

## Exam Tips

- "Keep history of changes / report as-of the time of the event" → **SCD Type 2**.
- "Only the latest value matters, overwrite" → **SCD Type 1**.
- "Define a KPI once, reuse consistently across dashboards and AI/BI Genie" → **metric view**.
- "Pre-compute expensive aggregates, refresh incrementally" → **materialized view**.

## Related Terms

[Medallion & dimensional modeling on Databricks](../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) ·
[AUTO CDC & SCD](../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) ·
[SQL for data engineering](05-sql-for-data-engineering.md)
