# Professional — Section 5: Cost & Performance Optimization — Practice Questions (9)

Covers [Section 5 (15%)](../domain-5-cost-and-performance-optimization/README.md). Each question is followed immediately by the correct answer, why it's right, and why every other option is wrong. Work them right after studying the section; a miss means re-read the linked doc.

---

## Question 1

*(Section 5: Cost & Performance Optimization (15%))*

A company has 900 Unity Catalog managed tables; engineers spend hours maintaining OPTIMIZE and VACUUM schedules, and some tables are forgotten. What should they adopt?

A) A single job that OPTIMIZEs all tables hourly
B) Predictive optimization on the catalogs/schemas, which runs OPTIMIZE, VACUUM, and ANALYZE automatically for managed tables
C) Convert all tables to external tables
D) Disable VACUUM entirely

**Correct Answer: B**

**Why correct:** Predictive optimization automates maintenance for managed tables based on usage, removing schedules.

**Why the others are wrong:**
- **A** — Blanket hourly OPTIMIZE wastes compute and still requires maintenance.
- **C** — External tables lose predictive optimization.
- **D** — Disabling VACUUM grows storage and retains deleted data.

Reference: [table-layout-and-optimization.md](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 2

*(Section 5: Cost & Performance Optimization (15%))*

An hourly MERGE updates about 0.1% of rows in a 12 TB orders table, spread across many files, causing large file rewrites. Which feature most directly reduces write amplification?

A) Deletion vectors (merge-on-read), optionally with liquid clustering on the merge key
B) Disabling data skipping statistics
C) Partitioning by order_id
D) ZORDER by order_id nightly

**Correct Answer: A**

**Why correct:** Deletion vectors mark changed/deleted rows without rewriting entire files; clustering on the key reduces files touched.

**Why the others are wrong:**
- **B** — Statistics removal hurts reads and doesn't help writes.
- **C** — Partitioning by a high-cardinality key creates small files.
- **D** — ZORDER improves reads but doesn't avoid MERGE rewrites.

Reference: [table-layout-and-optimization.md](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 3

*(Section 5: Cost & Performance Optimization (15%))*

A UC managed table is queried by many teams with changing filter columns; nobody knows the dominant pattern. Which layout choice minimizes ongoing tuning?

A) No statistics collection
B) Partition by every commonly filtered column
C) ZORDER by all columns weekly
D) `CLUSTER BY AUTO` with predictive optimization enabled

**Correct Answer: D**

**Why correct:** Automatic liquid clustering chooses and evolves keys based on observed queries.

**Why the others are wrong:**
- **A** — Without stats, skipping fails.
- **B** — Multi-column partitioning causes small files and rigid layouts.
- **C** — ZORDER on many columns dilutes effectiveness and requires jobs.

Reference: [table-layout-and-optimization.md](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 4

*(Section 5: Cost & Performance Optimization (15%))*

A BI team repeatedly queries the same 300 GB gold table on a SQL warehouse throughout the day. Which built-in mechanism speeds up repeated reads of the same underlying data files?

A) Running VACUUM before each query
B) Recreating the table every hour
C) The disk (Delta) cache keeping local SSD copies of remote data
D) `df.cache()` in each user's notebook

**Correct Answer: C**

**Why correct:** The disk cache automatically stores frequently read remote data locally for faster subsequent reads.

**Why the others are wrong:**
- **A** — VACUUM removes old files; it doesn't cache.
- **B** — Recreating adds work.
- **D** — Notebook caches are session-scoped and don't help warehouse queries.

Reference: [table-layout-and-optimization.md](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 5

*(Section 5: Cost & Performance Optimization (15%))*

Gold `customer_ltv` is recomputed nightly from 2 billion silver rows even though only ~50,000 silver rows change per day (including deletes). How can processing be made incremental?

A) Partition gold by customer_id
B) Enable Change Data Feed on silver and process only changed keys (inserts, updates, deletes) into gold
C) Use COPY INTO from silver
D) Increase the cluster size

**Correct Answer: B**

**Why correct:** CDF exposes row-level changes so downstream jobs process only what changed.

**Why the others are wrong:**
- **A** — Partitioning doesn't create change awareness.
- **C** — COPY INTO loads files, not table changes.
- **D** — More compute still reprocesses everything.

Reference: [change-data-feed-and-uniform.md](../../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 6

*(Section 5: Cost & Performance Optimization (15%))*

After enabling Change Data Feed on `silver.orders` today, an engineer queries `table_changes('silver.orders', 0)` expecting all history since creation, but gets an error or missing changes. Why?

A) CDF only records changes made after it was enabled; earlier versions have no change data
B) Version 0 is reserved
C) CDF requires a materialized view
D) table_changes only works in Python

**Correct Answer: A**

**Why correct:** Change data is captured from the enabling commit onward.

**Why the others are wrong:**
- **B** — Version 0 is a normal version.
- **C** — CDF works on Delta tables directly.
- **D** — It's available in SQL.

Reference: [change-data-feed-and-uniform.md](../../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 7

*(Section 5: Cost & Performance Optimization (15%))*

A query profile shows a scan of 18,000 files with only 12 pruned for `WHERE event_date = '2026-12-01'` on a 40 TB table. What does this indicate and what's the fix?

A) Too much caching — disable disk cache
B) A data-skipping gap — the table isn't clustered on `event_date`; apply liquid clustering on it (and ensure stats exist for the column)
C) A broadcast join issue — add a hint
D) Driver OOM — increase driver memory

**Correct Answer: B**

**Why correct:** Low pruning for a selective predicate means files have wide ranges for that column; clustering narrows ranges to enable skipping.

**Why the others are wrong:**
- **A** — Caching isn't the cause.
- **C** — No join is involved.
- **D** — Nothing indicates driver memory issues.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 8

*(Section 5: Cost & Performance Optimization (15%))*

A query profile for a join shows `SortMergeJoin` where one side is a 4 MB filtered dimension and a large Exchange on the 2 TB fact side. Which change is most likely to help?

A) Increase shuffle partitions on the dimension
B) Partition the fact by the dimension key
C) Ensure a broadcast join (hint or adequate threshold/stats) so the fact side isn't shuffled
D) Add ORDER BY

**Correct Answer: C**

**Why correct:** Broadcasting the tiny side avoids shuffling the huge side.

**Why the others are wrong:**
- **A** — Partitioning the small side doesn't prevent the fact shuffle.
- **B** — Repartitioning the fact is costly and still shuffles.
- **D** — Sorting adds work.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

## Question 9

*(Section 5: Cost & Performance Optimization (15%))*

Which comparison of layout strategies is correct?

A) Liquid clustering is incremental and lets keys change without rewrites; partitioning suits very large tables with a low-cardinality, always-filtered column; ZORDER can't be combined with liquid clustering
B) Partitioning is ideal for high-cardinality columns
C) Liquid clustering can be combined with partitioning on the same table
D) ZORDER is incremental and liquid clustering requires full rewrites

**Correct Answer: A**

**Why correct:** These are the key distinctions between the three strategies.

**Why the others are wrong:**
- **B** — High cardinality partitioning creates small files.
- **C** — Liquid clustering isn't compatible with partitioning.
- **D** — It's the reverse.

Reference: [table-layout-and-optimization.md](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 5 guide](../domain-5-cost-and-performance-optimization/README.md)

---

<!-- visuals:start -->
---

## Visual review — official images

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
<!-- visuals:end -->

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Managed table** | A table whose files Unity Catalog stores and manages; dropping it deletes the data. | Simplest option; gets predictive optimization and other automatic features. |
| **OPTIMIZE** | A command that compacts many small files into fewer large ones (and applies clustering). | Faster reads; fixes the "small files problem". |
| **VACUUM** | A command that deletes data files no longer referenced by the table (older than the retention period, 7 days by default). | Saves storage cost and physically removes deleted data (privacy) — but limits time travel. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Predictive optimization** | Databricks automatically running OPTIMIZE, VACUUM and statistics collection on Unity Catalog managed tables. | No maintenance jobs to schedule; tables stay fast and cheap. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **External table** | A table whose files live at a path you control; dropping it keeps the files. | When data must stay in a specific location or be shared with other tools. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
<!-- terms:end -->
