# Delta Lake Core — Transaction Log, ACID, Time Travel, Schema Enforcement & Evolution, DML, MERGE, Clones

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 1.1, 2, 3, 7.1 · [Professional](../../certifications/data-engineer-professional/README.md) Sections 1.7, 5, 6.5, 9

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Transaction log** | The `_delta_log` folder of JSON/checkpoint files recording every change to a Delta table. | The source of truth for which files make up each table version — enables ACID and time travel. |
| **ACID** | Atomic, Consistent, Isolated, Durable — guarantees that a write fully happens or not at all, and readers never see half-written data. | Reliable tables even with many writers and failures. |
| **Time travel** | Querying a table as it was at an earlier version or timestamp. | Auditing, reproducing reports, recovering from mistakes (with RESTORE). |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **MERGE** | SQL upsert: update matching rows, insert new ones (and optionally delete) in one atomic command. | Applying changes or deduplicating into a target table. |
| **Parquet** | A columnar file format (stores data column by column, compressed). | Fast analytics — queries read only the columns they need. Delta tables are made of Parquet files. |
| **Cloud object storage** | Cheap, unlimited file storage in the cloud (Amazon S3 on AWS). | Where all your table data physically lives, in your own cloud account. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **Checkpoint** | A folder where a stream records which data it has processed and its state. | Lets a stream restart exactly where it stopped, without duplicates or gaps. |
| **Liquid clustering** | Delta's way of physically grouping rows with similar key values, adjustable at any time. | Lets queries skip files that can't match a filter — replaces partitioning and Z-ORDER for most tables. |
| **Data skipping** | Using min/max statistics per file to avoid reading files that can't contain matching rows. | Makes filtered queries read far less data. |
| **Schema evolution** | Allowing a table's columns to change (e.g. new columns) when new data arrives. | Ingestion keeps working when sources add fields. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Audit log** | Records of who did what and when (`system.access.audit`). | Security investigations and compliance. |
<!-- terms:end -->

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

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Inside a Parquet file — row groups, column chunks, footer

![Parquet file layout](https://parquet.apache.org/images/FileLayout.gif)

*Source: [Apache Parquet docs — ](https://parquet.apache.org/docs/file-format/)*

**How to read it, step by step**

1. A file is split into **row groups** (horizontal slices of rows).
2. Inside each row group, data is stored **column by column** (*column chunks*), each split into **pages**.
3. The **footer** (file metadata) holds the schema and per-column **min/max statistics** for each row group, followed by the magic number `PAR1`.

**What it means for you:** Columnar layout means a query reading 3 of 100 columns reads ~3% of the bytes; min/max stats let engines **skip** row groups that can't match a filter. Delta Lake tables *are* Parquet files plus a transaction log.

**Exam angle:** Associate §1/§3: Delta = Parquet + `_delta_log`; data skipping uses column statistics.

### Figure 2 — RESTORE output — what Delta reports after rolling back a table

![Restore metrics example](https://docs.databricks.com/aws/en/assets/images/restore-metrics-9e4db0d85102a172c50c84a2cc605d87.png)

*Source: [Databricks docs — delta/history](https://docs.databricks.com/aws/en/delta/history)*

**How to read it, step by step**

1. `RESTORE TABLE t TO VERSION AS OF n` (or `TIMESTAMP AS OF`) returns one row of metrics.
2. Columns include **table size after restore**, **number of files after restore**, **files removed**, **files restored**, and their sizes.
3. The restore itself is a **new commit** in the transaction log — history is not erased, so you can even undo the restore.

**What it means for you:** RESTORE is a metadata operation: Delta re-points the table at the older set of data files. It only works if those files still exist — after VACUUM removes them, the old versions cannot be restored.

**Exam angle:** Associate §3 / Professional §3: RESTORE creates a new version; **VACUUM** limits how far back time travel/restore can go (default retention 7 days).

### Figure 3 — What a lakehouse is — Delta tables + Unity Catalog on cloud storage

![A diagram of the lakehouse architecture using Unity Catalog and delta tables](https://docs.databricks.com/aws/en/assets/images/lakehouse-diagram-865ba5c041f60df99ff6bee1ebaad26d.png)

*Source: [Databricks docs — lakehouse](https://docs.databricks.com/aws/en/lakehouse/)*

**How to read it, step by step**

1. **Bottom: cloud object storage** — cheap, durable, unlimited (S3). This is the *data lake* part.
2. **Delta Lake tables** on top of the files add warehouse features: ACID transactions, schema enforcement, time travel, MERGE/UPDATE/DELETE.
3. **Unity Catalog** above that governs every table, view, volume, function and model — permissions, lineage, audit, discovery.
4. **Top: workloads** — ETL, streaming, SQL/BI, data science/ML — all reading the *same* tables.

**What it means for you:** A lakehouse = *lake storage* + *warehouse reliability* + *one governance layer*. You stop keeping two copies of data (one in a lake for ML, one in a warehouse for BI).

**Exam angle:** Associate §1.1: the answer to *"benefit of a lakehouse"* is one copy of data in open formats serving BI **and** AI with unified governance.
<!-- visuals:end -->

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
