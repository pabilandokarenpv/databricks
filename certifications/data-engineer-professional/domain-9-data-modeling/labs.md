# Section 9 Labs — Data Modeling

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Materialized view** | A table that stores the result of a query and is refreshed (incrementally when possible) as sources change. | Pre-computed joins/aggregates that stay correct, even after upstream updates or deletes. |
| **Metric view** | A Unity Catalog object defining business metrics (measures and dimensions) once. | Consistent numbers across dashboards, Genie and SQL. |
<!-- terms:end -->

## Lab 9.1 — Star schema with MV fact

```sql
CREATE OR REPLACE TABLE lab.pro.dim_customer AS
SELECT c_custkey AS customer_sk, c_name, c_mktsegment AS segment, n_name AS nation
FROM samples.tpch.customer JOIN samples.tpch.nation ON c_nationkey = n_nationkey;

CREATE OR REPLACE MATERIALIZED VIEW lab.pro.fact_daily_sales
AS SELECT o_orderdate AS order_date, o_custkey AS customer_sk,
          count(*) AS orders, sum(o_totalprice) AS revenue
   FROM samples.tpch.orders GROUP BY ALL;
```

## Lab 9.2 — Metric view

```sql
CREATE OR REPLACE VIEW lab.pro.sales_metrics
WITH METRICS LANGUAGE YAML AS $$
version: 1.1
source: lab.pro.fact_daily_sales
joins:
  - name: cust
    source: lab.pro.dim_customer
    on: source.customer_sk = cust.customer_sk
dimensions:
  - name: Order Month
    expr: DATE_TRUNC('MONTH', order_date)
  - name: Segment
    expr: cust.segment
measures:
  - name: Revenue
    expr: SUM(revenue)
  - name: Orders
    expr: SUM(orders)
  - name: Avg Order Value
    expr: SUM(revenue) / SUM(orders)
$$;

SELECT `Segment`, MEASURE(`Revenue`), MEASURE(`Avg Order Value`) FROM lab.pro.sales_metrics GROUP BY ALL;
SELECT `Order Month`, MEASURE(`Avg Order Value`) FROM lab.pro.sales_metrics GROUP BY ALL ORDER BY 1;
```

Compare `Avg Order Value` by segment with a naive `AVG(revenue/orders)` over daily rows — note the
"average of averages" difference.

## Lab 9.3 — Layout by grain & access

Design (on paper, then implement on a sample): a 10-year event table queried by `customer_id` and
date range — choose partitioning (or none), clustering keys, and compaction approach; justify each
against [`table-layout-and-optimization.md`](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md).

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Metric views — define a metric once, use it everywhere

![Diagram showing that metric views are defined on source tables and consumed by many interfaces](https://docs.databricks.com/aws/en/assets/images/what-is-e47897bcd7c9a7a16b119c3b1857ee42.png)

*Source: [Databricks docs — metric-views](https://docs.databricks.com/aws/en/metric-views/)*

**How to read it, step by step**

1. **Bottom:** source tables (facts and dimensions).
2. **Middle:** a **metric view** (YAML definition in Unity Catalog) declares *dimensions* (things you group by) and *measures* (aggregations such as `SUM(revenue)`).
3. **Top:** consumers — SQL (`MEASURE(revenue)`), AI/BI dashboards, Genie, external BI tools — all get the same number.

**What it means for you:** Stops the "three dashboards, three definitions of revenue" problem. Measures are aggregated correctly at whatever grain the query asks for.

**Exam angle:** Professional §9: semantic layer → **metric views**, queried with `MEASURE()`.

### Figure 2 — Reference flow — BI and SQL analytics

![BI and SQL analytics reference architecture for Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-bi-114ee3ddee9652bd81a1f858b753ca0d.png)

*Source: [Databricks docs — lakehouse-architecture/reference#bi-and-sql-analytics](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#bi-and-sql-analytics)*

**How to read it, step by step**

1. **Gold tables** (and metric views) in Unity Catalog are the input.
2. **SQL warehouses** (compute built for SQL, ideally serverless) execute the queries, using Photon and caching.
3. **Consumers:** Databricks **AI/BI dashboards**, **Genie** spaces, the **SQL editor**, and external BI tools such as Tableau, Power BI or Amazon QuickSight over JDBC/ODBC.

**What it means for you:** Analysts never touch clusters — they point a SQL tool at a warehouse. Your gold layer design (clean names, aggregates, metric views) is what they experience.

**Exam angle:** Associate §1.2: *"BI dashboards / ad-hoc SQL"* → **SQL warehouse** (serverless preferred), not an all-purpose cluster.
<!-- visuals:end -->
