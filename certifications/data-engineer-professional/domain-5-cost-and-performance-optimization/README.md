# Section 5: Cost & Performance Optimization (15%)

~9 questions — second-largest. It asks: **"Can you make tables and queries fast and cheap by
choosing the right Delta features (managed tables, predictive optimization, liquid clustering,
deletion vectors, CLUSTER BY AUTO, disk cache, Change Data Feed) and by reading query profiles?"**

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
