# Delta Lake Core — Transaction Log, ACID, Time Travel, Schema Enforcement & Evolution, DML, MERGE, Clones

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 1.1, 2, 3, 7.1 · [Professional](../../certifications/data-engineer-professional/README.md) Sections 1.7, 5, 6.5, 9

## Definition

**Delta Lake** is the open-source table format that Databricks uses by default for every table.
A Delta table is a folder of **Parquet data files** plus a **`_delta_log/` transaction log** that
records, commit by commit, which files belong to the table. That log gives plain object storage
**ACID transactions, versioning (time travel), schema enforcement, and fast DML** (`UPDATE`,
`DELETE`, `MERGE`).

## Plain-English Analogy

A **bank account**. The data files are the cash in the vault; the transaction log is the
**ledger**. You never figure out your balance by counting the vault — you read the ledger. A
withdrawal that fails half-way is never written to the ledger, so the balance is never wrong. And
because every ledger line is kept, you can say "what was my balance last Tuesday?" (time travel).

## Purpose

Plain Parquet folders have no transactions: concurrent writers corrupt each other, failed jobs
leave partial files, and updating one row means rewriting folders. Delta fixes this while keeping
the data in open Parquet files in your storage.

## How It Works

```mermaid
flowchart TB
    subgraph Table["s3://.../sales/  (a Delta table)"]
        direction TB
        subgraph Log["_delta_log/"]
            L0["00000.json  — add f1, f2 (CREATE + INSERT)"]
            L1["00001.json  — add f3 (INSERT)"]
            L2["00002.json  — remove f2, add f4 (UPDATE rewrote f2)"]
            CK["00010.checkpoint.parquet — snapshot of state every N commits"]
        end
        F1[part-f1.parquet]
        F2["part-f2.parquet (no longer current)"]
        F3[part-f3.parquet]
        F4[part-f4.parquet]
    end
    R["Reader of version 2"] -->|"replays log: f1,f3,f4"| F1 & F3 & F4
```

1. Every write creates **new** Parquet files and then atomically writes the next numbered JSON
   commit (`00002.json`) listing **add** and **remove** actions. The write "happens" at the
   instant that commit file appears — that's the atomicity.
2. A reader lists the log, replays commits (starting from the latest **checkpoint** Parquet for
   speed), and gets the exact set of current files. It never sees half a write.
3. `UPDATE`/`DELETE`/`MERGE` don't edit files in place (object storage can't); they write
   replacement files and mark old ones **removed** — or, with **deletion vectors**, just mark
   deleted rows (see [layout doc](table-layout-and-optimization.md)).
4. Removed files stay on storage until **`VACUUM`** deletes them after the retention period — so
   old versions remain readable (**time travel**) until then.
5. Concurrent writers use **optimistic concurrency**: each tries to commit; if two commits
   conflict on the same files, one retries or fails with a `ConcurrentModificationException`-type
   error. Row-level concurrency (with deletion vectors / liquid clustering) reduces conflicts.
6. Each commit also stores **per-file column statistics** (min/max/null counts for the first 32
   columns by default), which power **data skipping**.

## Key Concepts

### ACID on Delta

| Property | Delta mechanism |
|---|---|
| Atomicity | Commit = single log file write |
| Consistency | Schema enforcement, `NOT NULL`, `CHECK` constraints |
| Isolation | Snapshot isolation for reads; serializable/write-serializable for writes |
| Durability | Log and data in durable object storage |

### Schema enforcement vs schema evolution

| | Schema **enforcement** (default) | Schema **evolution** (opt-in) |
|---|---|---|
| What happens when incoming data has an extra column or wrong type | Write **fails** | New columns are **added** to the table schema |
| How to enable | — | `.option("mergeSchema", "true")` on write; `MERGE WITH SCHEMA EVOLUTION`; `spark.databricks.delta.schema.autoMerge.enabled` |
| Replace schema entirely | — | `.option("overwriteSchema", "true")` with overwrite |

Type changes: widening (e.g. `INT` → `BIGINT`) can be allowed with **type widening**; other type
changes require rewriting (`overwriteSchema`). Column rename/drop requires **column mapping**
(`'delta.columnMapping.mode' = 'name'`).

### Writes and DML

```sql
-- Create (managed UC table; Delta is default)
CREATE TABLE main.sales.orders (order_id STRING, amount DECIMAL(10,2), order_ts TIMESTAMP);

-- CTAS
CREATE OR REPLACE TABLE main.sales.orders_clean AS
SELECT order_id, CAST(amount AS DECIMAL(10,2)) amount, order_ts FROM main.sales.orders_raw;

INSERT INTO main.sales.orders VALUES ('o1', 10.50, current_timestamp());
INSERT OVERWRITE main.sales.orders SELECT * FROM staging;     -- atomic replace
-- Replace only rows matching a predicate (selective overwrite)
INSERT INTO main.sales.orders REPLACE WHERE order_date = '2026-12-01' SELECT * FROM staging_day;

UPDATE main.sales.orders SET amount = 0 WHERE order_id = 'o9';
DELETE FROM main.sales.orders WHERE order_ts < '2020-01-01';
```

`CREATE OR REPLACE TABLE` vs `DROP` + `CREATE`: replace keeps the table's **history** (time travel
to the old version still works) and is atomic; drop+create loses history and has a window where the
table doesn't exist.

### MERGE (upsert)

```sql
MERGE INTO main.sales.customers t
USING (SELECT * FROM updates QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) = 1) s
ON t.id = s.id
WHEN MATCHED AND s.is_deleted THEN DELETE
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

- Fails if multiple source rows match one target row → de-duplicate source first (as above).
- `WHEN NOT MATCHED BY SOURCE THEN DELETE` removes target rows absent from the source (full sync).
- Insert-only dedupe (append only unseen records):
  `MERGE INTO t USING s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *`.

### Time travel, history, restore

```sql
DESCRIBE HISTORY main.sales.orders;                       -- version, timestamp, operation, user, metrics
SELECT * FROM main.sales.orders VERSION AS OF 12;
SELECT * FROM main.sales.orders TIMESTAMP AS OF '2026-12-01T00:00:00';
SELECT * FROM main.sales.orders@v12;                      -- shorthand
RESTORE TABLE main.sales.orders TO VERSION AS OF 12;      -- roll back (new commit)
```

Time travel works only while the old files exist: `VACUUM` removes unreferenced files older than
the retention threshold (**default 7 days**, `delta.deletedFileRetentionDuration`); log entries
are kept per `delta.logRetentionDuration` (**default 30 days**).

### Clones

| | **Deep clone** | **Shallow clone** |
|---|---|---|
| Copies data files | ✅ full copy | ❌ references source files |
| Independent of source | ✅ | ❌ (source `VACUUM` can break it) |
| Use | Backups, migration, prod→test copies | Quick test/dev experiments |

```sql
CREATE TABLE dev.sales.orders_test SHALLOW CLONE prod.sales.orders;
CREATE TABLE backup.sales.orders DEEP CLONE prod.sales.orders;   -- incremental on re-run
```

### Constraints and generated columns

```sql
ALTER TABLE main.sales.orders ADD CONSTRAINT positive_amount CHECK (amount >= 0);   -- enforced
ALTER TABLE main.sales.orders ALTER COLUMN order_id SET NOT NULL;                   -- enforced
-- PRIMARY KEY / FOREIGN KEY are informational (not enforced)
CREATE TABLE t (id BIGINT GENERATED ALWAYS AS IDENTITY, d DATE GENERATED ALWAYS AS (CAST(ts AS DATE)), ts TIMESTAMP);
```

### Inspecting a table

| Command | Shows |
|---|---|
| `DESCRIBE TABLE` / `DESCRIBE EXTENDED` | Columns, types; extended adds owner, location, type (MANAGED/EXTERNAL), properties |
| `DESCRIBE DETAIL` | Format, location, `numFiles`, `sizeInBytes`, partition/clustering columns, features |
| `DESCRIBE HISTORY` | Versions and operation metrics |
| `SHOW TBLPROPERTIES` | Table properties (`delta.enableChangeDataFeed`, retention, etc.) |

## Use Cases

- Nightly upsert of changed customers → `MERGE`.
- Bad deploy corrupted a table → `RESTORE TO VERSION AS OF`.
- Audit "what did the report table contain at quarter close?" → time travel.
- Safe test copy of 5 TB prod table without copying data → shallow clone.

## When NOT to use

- High-frequency single-row OLTP updates → Lakebase/Postgres.
- Relying on time travel as **long-term backup** — `VACUUM` removes history; use deep clones or
  longer retention deliberately.

## Why It's Important

- **Exam:** everything is a Delta table. Questions on schema enforcement vs evolution, MERGE
  behaviour, history/time travel limits, `CREATE OR REPLACE` vs drop/recreate, and `VACUUM`
  retention are recurring.

## Pricing

No separate charge — Delta is the storage format; you pay compute for operations and storage for
files (including old versions until vacuumed).

## Hands-on Lab

Create a table, insert 3 times, update once, `DESCRIBE HISTORY`, time travel to v1, `RESTORE`, then
try appending a DataFrame with an extra column — first without `mergeSchema` (fails), then with
it (succeeds). Steps: [Associate Domain 3 labs](../../certifications/data-engineer-associate/domain-3-data-transformation-and-modeling/labs.md).

## Exam Tips

- Extra column in incoming data and write **fails** → schema **enforcement**; fix with
  `mergeSchema`/schema evolution only if the new column is wanted.
- `VACUUM` default retention **7 days**; after vacuum, time travel to older versions fails.
- `RESTORE` creates a **new version** (history is preserved).
- `CREATE OR REPLACE TABLE` preserves history; `DROP TABLE` on a managed table deletes data
  (recoverable with `UNDROP` within the retention window for UC managed tables).
- PK/FK constraints are **informational**; `CHECK` and `NOT NULL` are **enforced**.

## Related Terms

[Table layout & optimization](table-layout-and-optimization.md) ·
[Change Data Feed & UniForm](change-data-feed-and-uniform.md) ·
[Lakehouse concept](../../00-foundations/03-warehouse-lake-lakehouse.md) ·
[Managed vs external tables](../unity-catalog/object-model-and-securables.md)
