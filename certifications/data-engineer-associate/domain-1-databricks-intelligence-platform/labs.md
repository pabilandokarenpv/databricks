# Section 1 Labs — Platform & Compute (Databricks Free Edition)

All labs run on **Databricks Free Edition** (serverless). Setup: [`../../../labs/README.md`](../../../labs/README.md).

## Lab 1.1 — Map the object hierarchy

```sql
SELECT current_metastore(), current_catalog(), current_schema(), current_user();
SHOW CATALOGS;
SHOW SCHEMAS IN samples;
SHOW TABLES IN samples.tpch;
DESCRIBE EXTENDED samples.tpch.orders;     -- note Type, Location, Provider (delta)
```

**Explain in your own words:** which line shows this is a Delta table? Which part of
`samples.tpch.orders` is the catalog, schema, table?

## Lab 1.2 — See Delta's transaction log at work

```sql
CREATE CATALOG IF NOT EXISTS lab;            -- Free Edition: use your workspace catalog if CREATE CATALOG isn't allowed
CREATE SCHEMA IF NOT EXISTS lab.platform;
CREATE OR REPLACE TABLE lab.platform.t (id INT, v STRING);
INSERT INTO lab.platform.t VALUES (1,'a');
INSERT INTO lab.platform.t VALUES (2,'b');
UPDATE lab.platform.t SET v = 'B' WHERE id = 2;
DESCRIBE HISTORY lab.platform.t;             -- versions 0..3: CREATE, WRITE, WRITE, UPDATE
SELECT * FROM lab.platform.t VERSION AS OF 2;   -- before the update
DESCRIBE DETAIL lab.platform.t;              -- numFiles, sizeInBytes, location
```

**Check yourself:** which component made `VERSION AS OF` possible — Delta Lake or Unity Catalog?
(Delta Lake.) Which component decided you were allowed to run it? (Unity Catalog.)

## Lab 1.3 — Compare compute for the same workload

1. In a serverless notebook run:
   ```python
   df = spark.table("samples.tpch.lineitem").groupBy("l_returnflag").count()
   display(df)
   ```
   Note the time to first result (serverless startup is seconds).
2. Create a **job** with that notebook as a task on **serverless jobs compute**; run it; open the run
   and note duration and compute.
3. Open **SQL Warehouses**, start the serverless warehouse, run the same aggregation in SQL and open
   the **query profile**.

**Reflect:** which would you choose for (a) nightly production, (b) a dashboard used by 100 people,
(c) interactive exploration?

## Lab 1.4 — Cost thinking (paper exercise)

A nightly job runs 40 minutes. Option A: all-purpose cluster left running 24h. Option B: job cluster
created per run. Option C: serverless jobs. List which costs each option incurs (DBUs at which rate,
idle time, VM cost) — compare with [`compute-options.md`](../../../01-databricks-fundamentals/platform/compute-options.md).
