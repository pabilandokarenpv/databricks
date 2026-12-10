# Section 5 Labs — Cost & Performance Optimization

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
