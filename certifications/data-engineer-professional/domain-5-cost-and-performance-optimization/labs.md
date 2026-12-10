# Section 5 Labs — Cost & Performance Optimization

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Liquid clustering** | Delta's way of physically grouping rows with similar key values, adjustable at any time. | Lets queries skip files that can't match a filter — replaces partitioning and Z-ORDER for most tables. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **OPTIMIZE** | A command that compacts many small files into fewer large ones (and applies clustering). | Faster reads; fixes the "small files problem". |
| **Change Data Feed (CDF)** | A Delta feature that records row-level inserts, updates and deletes for each table version. | Lets downstream jobs process only what changed instead of the whole table. |
| **MERGE** | SQL upsert: update matching rows, insert new ones (and optionally delete) in one atomic command. | Applying changes or deduplicating into a target table. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Query profile** | A visual breakdown of how a SQL query ran: operators, time, rows, spill. | Finding why a SQL query is slow. |
| **Data skipping** | Using min/max statistics per file to avoid reading files that can't contain matching rows. | Makes filtered queries read far less data. |
| **Predictive optimization** | Databricks automatically running OPTIMIZE, VACUUM and statistics collection on Unity Catalog managed tables. | No maintenance jobs to schedule; tables stay fast and cheap. |
<!-- terms:end -->

## Lab 5.1 — Liquid clustering vs partitioning vs none

```sql
CREATE OR REPLACE TABLE lab.pro.li_none AS SELECT * FROM samples.tpch.lineitem;
CREATE OR REPLACE TABLE lab.pro.li_part PARTITIONED BY (l_shipmode) AS SELECT * FROM samples.tpch.lineitem;
CREATE OR REPLACE TABLE lab.pro.li_lc CLUSTER BY (l_orderkey, l_shipdate) AS SELECT * FROM samples.tpch.lineitem;
OPTIMIZE lab.pro.li_lc;

SELECT sum(l_extendedprice) FROM lab.pro.li_none WHERE l_orderkey BETWEEN 1000 AND 2000;
SELECT sum(l_extendedprice) FROM lab.pro.li_lc   WHERE l_orderkey BETWEEN 1000 AND 2000;
```

Compare **files read/pruned** and duration in query profiles. Then `ALTER TABLE lab.pro.li_lc CLUSTER
BY (l_partkey); OPTIMIZE lab.pro.li_lc FULL;` — keys changed without recreating the table.

## Lab 5.2 — Deletion vectors

```sql
CREATE OR REPLACE TABLE lab.pro.dv_on TBLPROPERTIES ('delta.enableDeletionVectors'=true) AS SELECT * FROM samples.tpch.orders;
CREATE OR REPLACE TABLE lab.pro.dv_off TBLPROPERTIES ('delta.enableDeletionVectors'=false) AS SELECT * FROM samples.tpch.orders;
DELETE FROM lab.pro.dv_on  WHERE o_orderkey % 1000 = 0;
DELETE FROM lab.pro.dv_off WHERE o_orderkey % 1000 = 0;
DESCRIBE HISTORY lab.pro.dv_on;   -- compare operationMetrics: numDeletionVectorsAdded vs numFilesRemoved/added
DESCRIBE HISTORY lab.pro.dv_off;
REORG TABLE lab.pro.dv_on APPLY (PURGE);
```

## Lab 5.3 — Change Data Feed downstream

```sql
ALTER TABLE lab.pro.dv_on SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
UPDATE lab.pro.dv_on SET o_orderstatus = 'X' WHERE o_orderkey = 1;
DELETE FROM lab.pro.dv_on WHERE o_orderkey = 2;
SELECT _change_type, _commit_version, o_orderkey, o_orderstatus
FROM table_changes('lab.pro.dv_on', 3) ORDER BY _commit_version;
```

Then stream it with `readChangeFeed` + `foreachBatch` MERGE into a gold table (see
[`structured-streaming.md`](../../../01-databricks-fundamentals/streaming/structured-streaming.md)).

## Lab 5.4 — Query profile reading

Run a join between `lab.pro.li_none` and `samples.tpch.supplier` with/without `/*+ BROADCAST(s) */`
and identify: Exchange size, join type, pruning. Write a 3-line diagnosis.

## Lab 5.5 — Predictive optimization evidence

```sql
SELECT * FROM system.storage.predictive_optimization_operations_history ORDER BY start_time DESC LIMIT 20;
```

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Spark UI — physical plan with per-operator metrics

![Spark UI SQL plan visualization](https://spark.apache.org/docs/latest/img/webui-sql-dag.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. Boxes are operators (Scan, Filter, Exchange = shuffle, SortMergeJoin/BroadcastHashJoin, HashAggregate).
2. Each box shows rows output, time, data size, spill.
3. **Exchange** nodes are shuffles; **BroadcastExchange** means a small table was sent to every executor.

**What it means for you:** Read bottom-up: where do row counts explode (bad join) or stay high after a filter (no pruning)?

**Exam angle:** Professional §5: identify join strategy and pushed-down filters from the plan (`EXPLAIN` gives the same in text).

### Figure 2 — Why predictive optimization skipped a table

![Catalog Explorer history tab showing predictive optimization skip reasons](https://docs.databricks.com/aws/en/assets/images/po-skip-reasons-catalog-explorer-23718dc2b98d310b2e0bc12f210ef318.png)

*Source: [Databricks docs — optimizations/predictive-optimization](https://docs.databricks.com/aws/en/optimizations/predictive-optimization)*

**How to read it, step by step**

1. Click a **Not applied** row to open the skip reason.
2. Typical reasons: the table is too small, nothing changed since the last run, or a setting prevents the operation.
3. Use the reason to decide whether to act (e.g. nothing needed) or change a setting.

**What it means for you:** "Skipped" is usually a sign of health, not failure — predictive optimization only spends compute when it expects a benefit.

**Exam angle:** Professional §4–5: troubleshoot maintenance via the History tab and the predictive optimization system table.
<!-- visuals:end -->
