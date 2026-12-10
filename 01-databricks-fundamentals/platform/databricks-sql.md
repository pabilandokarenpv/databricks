# Databricks SQL — Warehouses, Queries, AI/BI Dashboards, Genie, Alerts, Query Profile

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 1.2 (compute choice), 4.2 (SQL query/dashboard tasks) · [Professional](../../certifications/data-engineer-professional/README.md) Sections 4.4 (alerts), 5.5 (query profile), 9.2 (metric views)

## Definition

**Databricks SQL (DBSQL)** is the SQL analytics part of the platform: **SQL warehouses** (compute
optimized for SQL), a **SQL editor**, saved **queries**, **AI/BI dashboards**, **Genie** (ask
questions in natural language), **alerts** (notify when a query result crosses a threshold), and
connectivity for BI tools (Power BI, Tableau) over JDBC/ODBC.

## Plain-English Analogy

If the rest of Databricks is the factory, Databricks SQL is the **showroom** — fast, well-lit,
built for many visitors asking questions at once, with a receptionist (Genie) who answers in
plain language and a bell that rings (alert) when stock runs low.

## Purpose

Gives analysts and BI tools warehouse-grade SQL performance directly on lakehouse tables — no
copy into a separate warehouse.

## How It Works

```mermaid
flowchart LR
    BI["Power BI / Tableau<br/>(JDBC/ODBC)"] --> WH
    Ed[SQL editor / queries] --> WH
    Dash[AI/BI dashboards] --> WH
    Genie[Genie: natural language → SQL] --> WH
    Alert[Alerts: scheduled query + condition] --> WH
    WH["SQL warehouse<br/>(serverless: Photon, IWM, autoscale clusters)"] --> UC{{Unity Catalog}} --> T[(Delta tables,<br/>MVs, metric views)]
    WH --> QP[Query history & query profile]
```

## Key Concepts

| Concept | Detail |
|---|---|
| **SQL warehouse** | Compute for SQL. Serverless (recommended), Pro, Classic. Sized by T-shirt size; scaled by min/max clusters for concurrency; auto-stop. |
| **Query history** | Every query with duration, rows, user, warehouse — click through to the **query profile**. |
| **Query profile** | Visual DAG of operators (scan, filter, join, aggregate, exchange/shuffle) with time, rows, bytes, **files/bytes pruned**, spill. Professional 5.5 and 8.1 core tool. |
| **AI/BI dashboards** | Dashboards (formerly Lakeview); datasets + visualizations; schedules & subscriptions; can be a **job task**. |
| **Genie** | Natural-language Q&A over curated tables/metric views (Genie spaces, now **Genie Agents**). |
| **Alerts** | Run a query on a schedule; if a condition is met, notify (email, Slack, webhook). Can run as a job task. Newer **lakehouse alerts** extend monitoring to data quality, cost, audit, AI agent quality (Professional 4.4). |
| **Materialized views / streaming tables in DBSQL** | Created with SQL in a warehouse; refresh via `REFRESH` or schedule — managed by a serverless pipeline under the hood. |
| **Metric views** | UC objects defining governed metrics (measures + dimensions) once — see [modeling doc](../modeling/medallion-and-dimensional-modeling.md). |
| **Result cache** | Repeated identical queries on unchanged data return cached results instantly. |
| **Predictive I/O / IWM** | Serverless features: smarter scanning; intelligent workload management for concurrency. |

### Reading a query profile (what to look for)

```mermaid
flowchart TB
    S["Scan sales<br/>files read 4,800 / pruned 200 ⚠️<br/>bytes read 1.2 TB"] --> F["Filter region='PH'"]
    F --> X["Exchange (shuffle)<br/>800 GB ⚠️"]
    D["Scan dim_store (small)"] --> J
    X --> J["Join: SortMergeJoin ⚠️<br/>(could be broadcast)"]
    J --> A["Aggregate"]
```

Reading the hypothetical profile above: (1) the scan pruned almost nothing → **data skipping is
not working** for this filter (cluster by `region`, or check stats); (2) a huge exchange → a
**shuffle** that could disappear; (3) a sort-merge join with a small dimension → candidate for
**broadcast**. Each ⚠️ maps to a Professional 5.5 objective: "data-skipping gaps, join
strategies, and shuffles".

## Code You Should Recognize

```sql
-- Materialized view in Databricks SQL (refreshes incrementally when possible)
CREATE OR REPLACE MATERIALIZED VIEW gold.daily_revenue
  SCHEDULE EVERY 1 HOUR
AS SELECT order_date, region, SUM(amount) AS revenue
   FROM silver.orders GROUP BY order_date, region;

REFRESH MATERIALIZED VIEW gold.daily_revenue;

-- Streaming table from files in a volume, created from DBSQL
CREATE OR REFRESH STREAMING TABLE bronze.orders_raw
AS SELECT * FROM STREAM read_files('/Volumes/main/raw/orders/', format => 'json');
```

## Use Cases

- Executive dashboard on gold MVs, scheduled refresh, emailed PDF snapshot.
- Alert when yesterday's order count drops 30% below the 7-day average.
- Genie space for sales managers over a metric view.

## When NOT to use

- Python/ML or complex non-SQL transforms → notebooks/jobs on serverless or classic compute.
- SQL warehouses cannot run Python notebooks.

## Why It's Important

- **Exam:** compute selection for BI (Assoc 1.2), SQL query/dashboard **task types** in jobs (Assoc
  4.2), alerts (Pro 4.4), query profile (Pro 5.5/8.1).

## Pricing

SQL DBUs per warehouse size per hour of uptime; serverless includes VMs and auto-stops quickly.

## Hands-on Lab

Create a serverless SQL warehouse (Free Edition has one), run a join on `samples.tpch`, open the
query profile, and identify the scan, exchange, and join operators. Then create an alert on a
`COUNT(*)` query.

## Exam Tips

- Many concurrent users → **increase max clusters**; single slow query → **larger warehouse size**.
- "Files pruned" low in query profile → data-skipping problem → clustering/stats.
- Dashboards and SQL queries/alerts can be **tasks in Lakeflow Jobs**.

## Related Terms

[Compute options](compute-options.md) · [Performance tuning](../spark/performance-tuning-and-spark-ui.md) ·
[Monitoring & alerts](../observability/monitoring-alerts-and-event-logs.md) ·
[Metric views](../modeling/medallion-and-dimensional-modeling.md)
