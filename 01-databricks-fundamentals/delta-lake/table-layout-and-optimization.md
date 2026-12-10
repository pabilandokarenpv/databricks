# Table Layout & Optimization — Partitioning, Z-Order, Liquid Clustering, CLUSTER BY AUTO, OPTIMIZE, VACUUM, Deletion Vectors, Predictive Optimization, Disk Cache

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Section 6.4 (liquid clustering, predictive optimization) · [Professional](../../certifications/data-engineer-professional/README.md) Sections 5.1, 5.2, 5.3, 5.6, 9.1

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Liquid clustering** | Delta's way of physically grouping rows with similar key values, adjustable at any time. | Lets queries skip files that can't match a filter — replaces partitioning and Z-ORDER for most tables. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **OPTIMIZE** | A command that compacts many small files into fewer large ones (and applies clustering). | Faster reads; fixes the "small files problem". |
| **VACUUM** | A command that deletes data files no longer referenced by the table (older than the retention period, 7 days by default). | Saves storage cost and physically removes deleted data (privacy) — but limits time travel. |
| **Predictive optimization** | Databricks automatically running OPTIMIZE, VACUUM and statistics collection on Unity Catalog managed tables. | No maintenance jobs to schedule; tables stay fast and cheap. |
| **Data skipping** | Using min/max statistics per file to avoid reading files that can't contain matching rows. | Makes filtered queries read far less data. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Managed table** | A table whose files Unity Catalog stores and manages; dropping it deletes the data. | Simplest option; gets predictive optimization and other automatic features. |
| **Idempotent** | Safe to run more than once with the same result (no duplicates). | Retries and re-runs don't corrupt data. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Time travel** | Querying a table as it was at an earlier version or timestamp. | Auditing, reproducing reports, recovering from mistakes (with RESTORE). |
| **Parquet** | A columnar file format (stores data column by column, compressed). | Fast analytics — queries read only the columns they need. Delta tables are made of Parquet files. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
<!-- terms:end -->

## Definition

**Table layout** is how a table's rows are physically arranged into files. Good layout lets the
engine **skip** most files for a query and keeps files at healthy sizes. Databricks offers
manual tools (partitioning, Z-order, `OPTIMIZE`, `VACUUM`) and modern automatic ones (**liquid
clustering**, **`CLUSTER BY AUTO`**, **predictive optimization**, **deletion vectors**,
**auto compaction / optimized writes**, the **disk cache**).

## Plain-English Analogy

A **library**. Partitioning is building **separate rooms** per genre — great if every visitor asks
by genre, terrible if you made a room per author (thousands of tiny rooms). Z-ordering is
**re-shelving** books inside the rooms so similar books sit together — but someone must redo it
by hand after new deliveries. Liquid clustering is a **librarian who continuously and
incrementally re-shelves** by whatever keys you choose, and lets you change those keys without
rebuilding the rooms. Predictive optimization is the **facilities manager** who decides when the
librarian should work.

## Purpose

Query cost is dominated by **bytes read**. Data skipping only works if rows with similar values
of the filter columns live in the same files (tight min/max ranges). Meanwhile streaming and
frequent small writes create small files; updates leave stale files. Layout tools fight both.

## How It Works — data skipping

```mermaid
flowchart LR
    Q["SELECT ... WHERE customer_id = 42"] --> Stats["Delta log stats<br/>(min/max per file)"]
    Stats --> A["file A: id 1–900 ✅ read"]
    Stats --> B["file B: id 901–2000 ⛔ skip"]
    Stats --> C["file C: id 2001–3500 ⛔ skip"]
    subgraph Bad["Unclustered: every file spans 1–3500"]
        D["file A: 1–3500 read"]
        E["file B: 1–3490 read"]
        F["file C: 3–3500 read"]
    end
```

Clustering makes min/max ranges narrow → most files skipped. Unclustered data has wide ranges →
every file must be read even with stats.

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

### Figure 2 — Predictive optimization in a table's History tab

![Catalog Explorer History tab with run-type dropdown showing automatic runs and a skipped VACUUM](https://docs.databricks.com/aws/en/assets/images/po-skip-reasons-run-type-dropdown-690fd44f570ac1a502d866351e6d611f.png)

*Source: [Databricks docs — optimizations/predictive-optimization](https://docs.databricks.com/aws/en/optimizations/predictive-optimization)*

**How to read it, step by step**

1. In **Catalog Explorer → table → History**, the run-type dropdown filters **All runs / Automatic runs / Manual runs**.
2. *Automatic runs* are operations predictive optimization performed for you (OPTIMIZE, VACUUM, ANALYZE).
3. A row marked **Not applied** in the *Operation* column means predictive optimization evaluated the table but skipped the operation.

**What it means for you:** Predictive optimization removes the chore of scheduling OPTIMIZE/VACUUM jobs on Unity Catalog **managed** tables; the History tab is how you audit what it did.

**Exam angle:** Professional §5: predictive optimization = **managed tables only**, runs on serverless, enabled at account/catalog/schema level; check `system.storage.predictive_optimization_operations_history`.

### Figure 3 — Why predictive optimization skipped a table

![Catalog Explorer history tab showing predictive optimization skip reasons](https://docs.databricks.com/aws/en/assets/images/po-skip-reasons-catalog-explorer-23718dc2b98d310b2e0bc12f210ef318.png)

*Source: [Databricks docs — optimizations/predictive-optimization](https://docs.databricks.com/aws/en/optimizations/predictive-optimization)*

**How to read it, step by step**

1. Click a **Not applied** row to open the skip reason.
2. Typical reasons: the table is too small, nothing changed since the last run, or a setting prevents the operation.
3. Use the reason to decide whether to act (e.g. nothing needed) or change a setting.

**What it means for you:** "Skipped" is usually a sign of health, not failure — predictive optimization only spends compute when it expects a benefit.

**Exam angle:** Professional §4–5: troubleshoot maintenance via the History tab and the predictive optimization system table.
<!-- visuals:end -->

## Key Concepts

### The layout techniques compared (Professional 5.6)

| | **Hive-style partitioning** | **Z-ORDER** | **Liquid clustering** | **CLUSTER BY AUTO** |
|---|---|---|---|---|
| Declared with | `PARTITIONED BY (col)` | `OPTIMIZE t ZORDER BY (c1,c2)` | `CLUSTER BY (c1, c2)` | `CLUSTER BY AUTO` |
| How it works | Separate folder per value | Rewrites files co-locating values via space-filling curve | Incremental clustering on write/OPTIMIZE; tracks clustered vs unclustered files | Databricks picks & changes clustering keys from query history (needs predictive optimization) |
| Change keys later | Full rewrite | Just run with new columns (full rewrite of affected files) | `ALTER TABLE ... CLUSTER BY (new)` — no rewrite needed immediately | Automatic |
| Incremental | n/a | ❌ re-clusters everything each time | ✅ only new/unclustered data | ✅ |
| High-cardinality keys | ❌ terrible | ✅ | ✅ | ✅ |
| Combine with partitioning | — | ✅ | ❌ **not compatible** with partitioning or ZORDER | ❌ |
| Up to | 1+ columns | several (effect weakens) | **up to 4** clustering keys | auto |
| Recommendation | Only very large tables with low-cardinality, always-filtered column (and ≥1 GB per partition) | Legacy | **Default for new tables** | When access patterns vary/unknown on UC managed tables |

```sql
CREATE TABLE main.sales.events (event_ts TIMESTAMP, customer_id BIGINT, type STRING)
CLUSTER BY (customer_id, event_ts);

ALTER TABLE main.sales.events CLUSTER BY (type);       -- change keys; new writes/OPTIMIZE use them
ALTER TABLE main.sales.events CLUSTER BY NONE;          -- remove
CREATE TABLE main.sales.clicks (...) CLUSTER BY AUTO;   -- let Databricks choose
OPTIMIZE main.sales.events;                             -- clusters unclustered data incrementally
OPTIMIZE main.sales.events FULL;                        -- re-cluster all records (e.g., after key change)
```

```mermaid
flowchart TD
    Q["New table — how to lay it out?"] --> A{"UC managed table with<br/>predictive optimization?"}
    A -->|"yes, access patterns vary"| AUTO["CLUSTER BY AUTO"]
    A -->|"know the filter/join columns"| LC["CLUSTER BY (up to 4 cols)"]
    A -->|"legacy table already partitioned,<br/>huge, filtered by date"| P["Keep partitioning<br/>(maybe add ZORDER within)"]
    LC --> N["Small table < ~1 GB?<br/>→ often no clustering needed"]
```

### OPTIMIZE (compaction)

`OPTIMIZE` rewrites many small files into fewer large ones (target ~1 GB, auto-tuned by table
size) — **bin-packing**; with ZORDER or liquid clustering it also co-locates data. It is
idempotent and creates a new table version (data unchanged, layout improved).

### Auto compaction & optimized writes

| Feature | When | Effect |
|---|---|---|
| **Optimized writes** | During the write | Shuffles data before writing so each partition gets fewer, larger files |
| **Auto compaction** | Right after a write succeeds | Synchronously compacts small files in the touched partitions |

Both are on by default for many operations on recent runtimes/UC managed tables; set via
`delta.autoOptimize.optimizeWrite` / `delta.autoOptimize.autoCompact`.

### VACUUM

```sql
VACUUM main.sales.orders;                    -- remove unreferenced files older than retention (default 7 days)
VACUUM main.sales.orders RETAIN 240 HOURS;   -- 10 days
VACUUM main.sales.orders DRY RUN;            -- list what would be deleted
```

- Deletes **data files no longer referenced** by any version within retention. Doesn't touch the
  log (log cleanup is automatic per `logRetentionDuration`).
- Retention below 7 days is blocked by a safety check (`spark.databricks.delta.retentionDurationCheck.enabled`) because it can break concurrent readers/streams and time travel.
- After `VACUUM`, **time travel beyond the retention window fails**.
- Required for **GDPR**: deleted rows still physically exist in old files until vacuumed.

### Deletion vectors (Professional 5.2)

Without deletion vectors, deleting/updating one row rewrites the entire Parquet file containing
it (**copy-on-write**). With **deletion vectors**, Delta writes a small bitmap marking which rows
in a file are deleted (**merge-on-read**); readers skip marked rows; files are physically
rewritten later (by `OPTIMIZE`/`REORG` or predictive optimization).

```mermaid
flowchart LR
    subgraph COW["Copy-on-write (no DVs)"]
        a["file1 (1M rows)"] -->|"DELETE 1 row"| b["rewrite file1' (999,999 rows)"]
    end
    subgraph MOR["Merge-on-read (deletion vectors)"]
        c["file1 (1M rows)"] -->|"DELETE 1 row"| d["DV bitmap: row 517 deleted<br/>(tiny write)"]
        d --> e["reader skips row 517"]
    end
```

| Best for | Deletion vectors? |
|---|---|
| Frequent small `UPDATE`/`DELETE`/`MERGE` touching few rows per file | ✅ big win |
| Read-heavy table rarely modified | Neutral |
| GDPR: rows must be **physically** removed | Must purge: `REORG TABLE t APPLY (PURGE)` then `VACUUM` |

```sql
ALTER TABLE t SET TBLPROPERTIES ('delta.enableDeletionVectors' = true);
REORG TABLE t APPLY (PURGE);   -- rewrite files to physically drop soft-deleted rows
```

### Predictive optimization (Associate 6.4, Professional 5.1)

For **Unity Catalog managed tables**, Databricks automatically decides **when** to run
`OPTIMIZE`, `VACUUM`, `ANALYZE` (statistics), and clustering, based on usage — no schedules to
maintain. Enabled at account/catalog/schema level (default on for many accounts). It's a main
reason the exam says **managed tables reduce maintenance overhead**.

```mermaid
flowchart LR
    U[Query & write telemetry] --> PO{"Predictive optimization<br/>(UC managed tables)"}
    PO --> O[OPTIMIZE when beneficial]
    PO --> V[VACUUM on schedule]
    PO --> A[ANALYZE stats]
    PO --> C[Choose clustering keys<br/>for CLUSTER BY AUTO]
    PO --> SYS["system.storage.predictive_optimization_operations_history"]
```

### Statistics

- Delta collects min/max/null counts on the **first 32 columns** at write time
  (`delta.dataSkippingNumIndexedCols`, or `delta.dataSkippingStatsColumns` to choose columns) —
  put commonly filtered columns early or configure explicitly.
- `ANALYZE TABLE t COMPUTE STATISTICS` gathers table/column stats for the optimizer.

### Disk cache (Professional 5.3)

The **disk cache** (formerly **Delta cache**) automatically stores copies of remote Parquet/Delta
data on worker **local SSDs** in a fast decompressed format. Repeated reads of the same data
(dashboards, iterative analysis) come from local disk instead of cloud storage.

| | Disk cache | Spark cache (`df.cache()`) |
|---|---|---|
| Automatic | ✅ (on supported instance types / SQL warehouses) | ❌ manual |
| Storage | Local SSD | Executor memory (+disk) |
| Granularity | File data blocks | Any DataFrame result |
| Invalidation | Automatic when files change | Manual (`unpersist`) |
| Survives across queries/users on the cluster | ✅ | Only in that session |

## Use Cases

| Situation | Choice |
|---|---|
| New 4 TB events table filtered by `customer_id` and time | `CLUSTER BY (customer_id, event_ts)` |
| UC managed table, many teams, unpredictable filters | `CLUSTER BY AUTO` + predictive optimization |
| Streaming writes make 50k tiny files/day | Auto compaction/optimized writes or predictive optimization |
| CDC `MERGE` updates 0.1% of rows hourly | Deletion vectors + liquid clustering on the merge key |
| GDPR erasure | `DELETE` → `REORG ... PURGE` (if DVs) → `VACUUM` |
| BI dashboard repeatedly reads same gold table | Disk cache (SQL warehouse / storage-optimized workers) |

## When NOT to

- Partition tables under ~1 TB or by high-cardinality columns.
- `VACUUM RETAIN 0 HOURS` in production (breaks streams/time travel).
- ZORDER on a liquid-clustered table (not allowed) — use `OPTIMIZE` alone.

## Why It's Important

- **Exam:** Professional Section 5 (15%) is largely this page; Associate 6.4 asks features of
  liquid clustering and predictive optimization.

## Pricing

`OPTIMIZE`/`VACUUM` consume compute (predictive optimization bills serverless DBUs); good layout
reduces query compute far more than it costs.

## Hands-on Lab

Create a 20M-row table (from `samples.tpch.lineitem`) unclustered and clustered by
`l_orderkey`; run the same selective filter on both and compare "files read/pruned" in the query
profile. Steps: [Professional Domain 5 labs](../../certifications/data-engineer-professional/domain-5-cost-and-performance-optimization/labs.md).

## Exam Tips

- Liquid clustering: **incremental**, keys **changeable without rewrite**, **up to 4 keys**,
  **not with partitioning/ZORDER**.
- `CLUSTER BY AUTO` → needs **UC managed table + predictive optimization**.
- Deletion vectors → speed up **small updates/deletes** (merge-on-read).
- Predictive optimization → automates **OPTIMIZE/VACUUM/ANALYZE** on **managed** tables.
- Disk cache → speeds **repeated reads** of the same remote data via local SSD.
- `VACUUM` default **7 days**; needed to physically delete data.

## Related Terms

[Delta core](delta-lake-core.md) · [CDF & UniForm](change-data-feed-and-uniform.md) ·
[Performance tuning](../spark/performance-tuning-and-spark-ui.md) · [Storage foundations](../../00-foundations/02-data-storage-and-file-formats.md)
