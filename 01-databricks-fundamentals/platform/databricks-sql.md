# Databricks SQL — Warehouses, Queries, AI/BI Dashboards, Genie, Alerts, Query Profile

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 1.2 (compute choice), 4.2 (SQL query/dashboard tasks) · [Professional](../../certifications/data-engineer-professional/README.md) Sections 4.4 (alerts), 5.5 (query profile), 9.2 (metric views)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Databricks SQL** | Databricks' data-warehouse experience: SQL editor, warehouses, dashboards, alerts. | Analytics and BI directly on lakehouse tables. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Genie** | Ask-in-plain-English interface that writes SQL against curated tables. | Self-service answers for non-SQL users. |
| **Query profile** | A visual breakdown of how a SQL query ran: operators, time, rows, spill. | Finding why a SQL query is slow. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Metric view** | A Unity Catalog object defining business metrics (measures and dimensions) once. | Consistent numbers across dashboards, Genie and SQL. |
| **SQL warehouse** | Compute built specifically for SQL queries and BI dashboards. | Serving analysts and BI tools fast and cheaply, with automatic scaling for many users. |
| **Lakehouse** | Data-lake storage + warehouse reliability (via Delta Lake) + one governance layer (Unity Catalog). | One copy of data serving BI, data engineering and AI together. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **DAG** | Directed acyclic graph — boxes connected by one-way arrows with no loops. | Represents task dependencies in jobs, pipelines and Spark plans. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Spill** | When data doesn't fit in memory and Spark writes it temporarily to disk. | A sign of too-large partitions or skew; slows queries down. |
| **Audit log** | Records of who did what and when (`system.access.audit`). | Security investigations and compliance. |
| **Materialized view** | A table that stores the result of a query and is refreshed (incrementally when possible) as sources change. | Pre-computed joins/aggregates that stay correct, even after upstream updates or deletes. |
<!-- terms:end -->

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

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Reference flow — BI and SQL analytics

![BI and SQL analytics reference architecture for Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-bi-114ee3ddee9652bd81a1f858b753ca0d.png)

*Source: [Databricks docs — lakehouse-architecture/reference#bi-and-sql-analytics](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#bi-and-sql-analytics)*

**How to read it, step by step**

1. **Gold tables** (and metric views) in Unity Catalog are the input.
2. **SQL warehouses** (compute built for SQL, ideally serverless) execute the queries, using Photon and caching.
3. **Consumers:** Databricks **AI/BI dashboards**, **Genie** spaces, the **SQL editor**, and external BI tools such as Tableau, Power BI or Amazon QuickSight over JDBC/ODBC.

**What it means for you:** Analysts never touch clusters — they point a SQL tool at a warehouse. Your gold layer design (clean names, aggregates, metric views) is what they experience.

**Exam angle:** Associate §1.2: *"BI dashboards / ad-hoc SQL"* → **SQL warehouse** (serverless preferred), not an all-purpose cluster.

### Figure 2 — Query history — the query summary panel

![Query execution summary simple view](https://docs.databricks.com/aws/en/assets/images/query-profile-summary-4e219e1124680c6f61b9a3bc426072c9.png)

*Source: [Databricks docs — sql/user/queries/query-profile](https://docs.databricks.com/aws/en/sql/user/queries/query-profile)*

**How to read it, step by step**

1. Open **Query History**, click a query: the panel shows **status, duration, rows returned, bytes read**, and which **warehouse/compute** ran it.
2. The time breakdown splits **scheduling / waiting for compute**, **optimizing**, and **executing** — tells you whether the problem is the query or a queue.
3. Metrics such as *bytes read from cache* and *files/partitions pruned* show whether data skipping worked.

**What it means for you:** First stop when "the dashboard is slow": is time spent queuing (scale the warehouse) or executing (fix the query/table layout)?

**Exam angle:** Associate §6 / Professional §4–5: use **query history + query profile** to diagnose slow SQL; long queue time → increase warehouse size/max clusters.

### Figure 3 — The query profile — operator-level details

![Query profile details](https://docs.databricks.com/aws/en/assets/images/query-profile-details-432767aba97d9a4a5fb7d5d7c8a396f4.png)

*Source: [Databricks docs — sql/user/queries/query-profile](https://docs.databricks.com/aws/en/sql/user/queries/query-profile)*

**How to read it, step by step**

1. **See query profile** opens a graph (tree) of **operators**: scans, filters, joins, aggregations, exchanges (shuffles).
2. Each node shows **time spent, rows in/out, memory, spill**; the most expensive nodes are highlighted.
3. Click a **scan** node to see files read vs pruned; click a **join** to see the strategy (broadcast vs shuffle hash/sort-merge).

**What it means for you:** This is the SQL-warehouse equivalent of the Spark UI's SQL tab. Look for the fattest node: a full scan (add clustering / filters), a huge shuffle (skew or missing broadcast), or spill to disk (more memory / fix skew).

**Exam angle:** Professional §4–5: identify **spill, skew, exploding joins, missing pruning** from the query profile.
<!-- visuals:end -->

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
