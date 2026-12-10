# Section 9 Labs — Data Modeling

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
