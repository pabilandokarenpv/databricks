# Section 5: Cost & Performance Optimization (15%)

~9 questions — second-largest. It asks: **"Can you make tables and queries fast and cheap by
choosing the right Delta features (managed tables, predictive optimization, liquid clustering,
deletion vectors, CLUSTER BY AUTO, disk cache, Change Data Feed) and by reading query profiles?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Managed table** | A table whose files Unity Catalog stores and manages; dropping it deletes the data. | Simplest option; gets predictive optimization and other automatic features. |
| **Predictive optimization** | Databricks automatically running OPTIMIZE, VACUUM and statistics collection on Unity Catalog managed tables. | No maintenance jobs to schedule; tables stay fast and cheap. |
| **Liquid clustering** | Delta's way of physically grouping rows with similar key values, adjustable at any time. | Lets queries skip files that can't match a filter — replaces partitioning and Z-ORDER for most tables. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Change Data Feed (CDF)** | A Delta feature that records row-level inserts, updates and deletes for each table version. | Lets downstream jobs process only what changed instead of the whole table. |
| **OPTIMIZE** | A command that compacts many small files into fewer large ones (and applies clustering). | Faster reads; fixes the "small files problem". |
| **VACUUM** | A command that deletes data files no longer referenced by the table (older than the retention period, 7 days by default). | Saves storage cost and physically removes deleted data (privacy) — but limits time travel. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Query profile** | A visual breakdown of how a SQL query ran: operators, time, rows, spill. | Finding why a SQL query is slow. |
| **Data skipping** | Using min/max statistics per file to avoid reading files that can't contain matching rows. | Makes filtered queries read far less data. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Parquet** | A columnar file format (stores data column by column, compressed). | Fast analytics — queries read only the columns they need. Delta tables are made of Parquet files. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **SQL warehouse** | Compute built specifically for SQL queries and BI dashboards. | Serving analysts and BI tools fast and cheaply, with automatic scaling for many users. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Broadcast join** | Sending a small table to every worker so a join needs no shuffle of the big table. | Makes joins of big-with-small tables much faster. |
<!-- terms:end -->

## Why this section is shaped the way it is

Performance on Databricks is mostly about **bytes read and bytes shuffled**, and maintenance cost is
mostly about **people scheduling OPTIMIZE/VACUUM**. The exam wants the modern, automatic answer:
managed tables + predictive optimization + liquid clustering, deletion vectors for update-heavy
tables, CDF for incremental downstream, and a query-profile-driven diagnosis. Distractors are legacy
or manual (Hive partitioning on high-cardinality keys, scheduled ZORDER jobs, full table re-reads).

## Plain-English analogies

- **Liquid clustering** = a librarian continuously re-shelving by your chosen keys; you can change
  the keys any time.
- **Deletion vectors** = sticky notes saying "ignore line 517" instead of reprinting the page.
- **Disk cache** = keeping a photocopy of frequently read pages at your desk.
- **CDF** = the bank's "changes since last statement" report.
- **Query profile** = an X-ray of the query.

Docs: [`table-layout-and-optimization.md`](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) ·
[`change-data-feed-and-uniform.md`](../../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md) ·
[`performance-tuning-and-spark-ui.md`](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) ·
[`databricks-sql.md`](../../../01-databricks-fundamentals/platform/databricks-sql.md) ·
[`object-model-and-securables.md`](../../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md)

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Spark UI — stage detail and task metrics (finding skew and spill)

![Spark UI stage detail](https://spark.apache.org/docs/latest/img/StagePage.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. **Summary metrics** table shows min / 25th / median / 75th / max for task duration, GC time, shuffle read size, **spill (memory/disk)**.
2. If **max ≫ median** for duration or shuffle read → **data skew** (one key much bigger than others).
3. Non-zero **spill** → partitions too big for memory.
4. Task list at the bottom shows each task's executor, locality and errors.
5. **Event timeline** (expand it) shows each task as a bar: one bar much longer than the rest is skew made visible.
6. Compare **Shuffle Read Size / Records** min vs max — a max many times the median confirms the skewed key.

**What it means for you:** This page is how you *prove* skew or spill instead of guessing. Skew → one task holds the job hostage; spill → partitions bigger than executor memory.

**Exam angle:** Professional §5 (heavily tested): skew → AQE skew join / salting / broadcast; spill → more/larger memory, more partitions, fix skew.

### Figure 2 — The query profile — operator-level details

![Query profile details](https://docs.databricks.com/aws/en/assets/images/query-profile-details-432767aba97d9a4a5fb7d5d7c8a396f4.png)

*Source: [Databricks docs — sql/user/queries/query-profile](https://docs.databricks.com/aws/en/sql/user/queries/query-profile)*

**How to read it, step by step**

1. **See query profile** opens a graph (tree) of **operators**: scans, filters, joins, aggregations, exchanges (shuffles).
2. Each node shows **time spent, rows in/out, memory, spill**; the most expensive nodes are highlighted.
3. Click a **scan** node to see files read vs pruned; click a **join** to see the strategy (broadcast vs shuffle hash/sort-merge).

**What it means for you:** This is the SQL-warehouse equivalent of the Spark UI's SQL tab. Look for the fattest node: a full scan (add clustering / filters), a huge shuffle (skew or missing broadcast), or spill to disk (more memory / fix skew).

**Exam angle:** Professional §4–5: identify **spill, skew, exploding joins, missing pruning** from the query profile.

### Figure 3 — Predictive optimization in a table's History tab

![Catalog Explorer History tab with run-type dropdown showing automatic runs and a skipped VACUUM](https://docs.databricks.com/aws/en/assets/images/po-skip-reasons-run-type-dropdown-690fd44f570ac1a502d866351e6d611f.png)

*Source: [Databricks docs — optimizations/predictive-optimization](https://docs.databricks.com/aws/en/optimizations/predictive-optimization)*

**How to read it, step by step**

1. In **Catalog Explorer → table → History**, the run-type dropdown filters **All runs / Automatic runs / Manual runs**.
2. *Automatic runs* are operations predictive optimization performed for you (OPTIMIZE, VACUUM, ANALYZE).
3. A row marked **Not applied** in the *Operation* column means predictive optimization evaluated the table but skipped the operation.

**What it means for you:** Predictive optimization removes the chore of scheduling OPTIMIZE/VACUUM jobs on Unity Catalog **managed** tables; the History tab is how you audit what it did.

**Exam angle:** Professional §5: predictive optimization = **managed tables only**, runs on serverless, enabled at account/catalog/schema level; check `system.storage.predictive_optimization_operations_history`.

### Figure 4 — Creating classic compute — the simple compute form

![Simple compute form](https://docs.databricks.com/aws/en/assets/images/simple-form-ca9c44423abe9f43bc9df4c75d9cb7c9.png)

*Source: [Databricks docs — compute/configure](https://docs.databricks.com/aws/en/compute/configure)*

**How to read it, step by step**

1. **Name and policy** at the top: a *compute policy* is an admin template that limits what you can pick (instance types, max workers) — a cost-control tool.
2. **Machine learning toggle / Databricks Runtime version:** the runtime is the bundle of Spark + Delta + libraries the machine boots with. Choose an **LTS** (long-term support) version for production.
3. **Photon acceleration:** the vectorized C++ engine — faster SQL/DataFrame work, higher DBU rate.
4. **Worker type & min/max workers (autoscaling):** how big each machine is and how many the cluster may grow/shrink between.
5. **Single node** option: driver only, no workers — fine for small data and learning.
6. **Terminate after N minutes of inactivity (auto-termination):** stops paying for idle machines.
7. **Access mode** (in Advanced): *Standard* (shared, multiple users, Unity Catalog fine-grained security) vs *Dedicated* (single user/group).

**What it means for you:** Every field here is a cost or capability lever. Most exam "why did my cluster cost so much / fail to start / not see Unity Catalog tables" answers live on this form: auto-termination, autoscaling limits, policy, access mode, runtime version.

**Exam angle:** Associate §1.2, §6.5 / Professional §5: auto-termination for idle cost; job compute (not all-purpose) for scheduled jobs; access mode must be Standard or Dedicated for Unity Catalog; pools reduce start time.
<!-- visuals:end -->

## 5.1 — Managed tables + Predictive Optimization + Liquid Clustering reduce maintenance

```mermaid
flowchart LR
    MT["UC managed table"] --> PO["Predictive optimization<br/>auto OPTIMIZE · VACUUM · ANALYZE"]
    MT --> LC["Liquid clustering / CLUSTER BY AUTO<br/>incremental, keys changeable"]
    PO --> R["No maintenance jobs to write,<br/>schedule, or monitor"]
    LC --> R
    PO --> H["system.storage.predictive_optimization_operations_history"]
```

## 5.2 — Choose an optimization for an access pattern

| Access pattern | Choose | Why |
|---|---|---|
| Frequent small `UPDATE`/`DELETE`/`MERGE` touching few rows per file | **Deletion vectors** | Avoid rewriting whole files (merge-on-read) |
| Known frequent filters/joins on 1–4 columns (incl. high cardinality) | **Liquid clustering** `CLUSTER BY (cols)` | Data skipping, incremental, changeable |
| Filters vary / unknown / many teams; UC managed table | **`CLUSTER BY AUTO`** | Keys chosen & evolved from workload (needs PO) |
| Upserts by key + selective reads by key | Liquid clustering on key **+** deletion vectors | Both |
| Small table (< ~1 GB) | Nothing special | Overhead > benefit |

## 5.3 — Delta (disk) cache

Automatic local-SSD caching of remote Parquet/Delta data for **repeated reads** of the same data
(dashboards, iterative analysis). Different from `df.cache()` (memory, manual, session-scoped) and
from the SQL **result cache** (identical query results). Best on storage-optimized/SSD instances and
SQL warehouses; invalidated automatically when files change.

## 5.4 — Change Data Feed for incremental downstream

```mermaid
flowchart LR
    S[(silver.orders<br/>delta.enableChangeDataFeed=true)] -->|"readChangeFeed / table_changes<br/>_change_type: insert, update_preimage,<br/>update_postimage, delete"| P["incremental MERGE into gold<br/>(only changed keys)"]
    P --> G[(gold.order_status)]
```

Process only changed rows instead of re-reading the full table; captures updates **and deletes**;
starts recording **after** enabling; retained per VACUUM.

## 5.5 — Query profile: data-skipping gaps, join strategies, shuffles

| Profile signal | Meaning | Action |
|---|---|---|
| Scan: files read ≈ total, **pruned ≈ 0** for a selective filter | Data-skipping gap | Cluster on filter columns; ensure stats on those columns; avoid functions on filter columns |
| `SortMergeJoin` with a tiny side | Missed broadcast | Broadcast hint / threshold; check stats (`ANALYZE`) |
| Large **Exchange** bytes | Shuffle-heavy | Filter/aggregate earlier, broadcast, cluster both sides on join key |
| Spill on aggregate/sort/join | Memory pressure | Bigger warehouse/instances, more partitions |
| One task/partition dominating | Skew | AQE skew handling, salting |
| High "bytes read from cache" | Disk cache working | — |

## 5.6 — Liquid clustering vs partitioning vs ZORDER

| | Partitioning | ZORDER | Liquid clustering |
|---|---|---|---|
| Good for | Huge tables, low-cardinality, always-filtered column (≥1 GB/partition) | Multi-column skipping on legacy tables | **Default for new tables** of any size where filters are known |
| High-cardinality | ❌ | ✅ | ✅ |
| Change keys | Rewrite | Re-run (full) | `ALTER TABLE … CLUSTER BY` |
| Incremental | — | ❌ | ✅ |
| Combinable | with ZORDER | with partitions | ❌ neither |
| Small files risk | High if over-partitioned | — | Low |

## Worked scenarios

1. **400 managed tables; team spends hours scheduling OPTIMIZE/VACUUM.** → Enable **predictive
   optimization** (managed tables).
2. **Hourly MERGE updates 0.05% of rows; each MERGE rewrites many files.** → **Deletion vectors** (+
   liquid clustering on merge key).
3. **Ad-hoc analysts filter by different columns every week on a UC managed table.** → **`CLUSTER BY
   AUTO`**.
4. **Table partitioned by `customer_id` (2M partitions) is slow.** → Re-create with **liquid
   clustering** on `customer_id`.
5. **Dashboard reads the same 200 GB gold table 1,000 times a day.** → Benefit from **disk cache**
   (SQL warehouse) / result cache.
6. **Gold must be updated with only rows that changed in silver, including deletes.** → **CDF** +
   MERGE.
7. **Query profile shows files pruned 3 of 9,000 for `WHERE event_date = …`.** → Data-skipping gap →
   cluster by `event_date`.
8. **Profile shows SortMergeJoin with a 5 MB dimension.** → Broadcast.

## Common traps

| Trap | Reality |
|---|---|
| ZORDER a liquid-clustered table | Not allowed |
| CLUSTER BY AUTO on external tables | Requires managed + PO |
| Deletion vectors physically delete | They mark; purge with REORG/OPTIMIZE, then VACUUM |
| CDF backfills history | Only from enable time |
| Disk cache = `df.cache()` | Different mechanisms |

## Must-know checklist

- [ ] PO operations & scope (managed tables)
- [ ] DV vs LC vs AUTO decision table
- [ ] Disk cache vs Spark cache vs result cache
- [ ] CDF metadata columns & usage
- [ ] Query profile signals → actions
- [ ] LC vs partitioning vs ZORDER comparison

Labs: [`labs.md`](labs.md) · Practice: [`../practice-questions/domain-5-questions.md`](../practice-questions/domain-5-questions.md)
