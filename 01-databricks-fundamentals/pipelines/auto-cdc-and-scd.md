# AUTO CDC (formerly APPLY CHANGES) — CDC Processing, SCD Type 1 & Type 2, Out-of-Order Events, Snapshots

> **Appears in:** [Professional](../../certifications/data-engineer-professional/README.md) Sections 1.7 (AUTO CDC APIs, SCD Type 1 and 2), 2.2 (incremental CDC with Delta or Iceberg targets) · [Associate](../../certifications/data-engineer-associate/README.md) (awareness)
> *Formerly known as: `APPLY CHANGES INTO` / `dlt.apply_changes()`; now `AUTO CDC` / `dp.create_auto_cdc_flow()`.*

## Definition

**AUTO CDC** is a declarative pipeline API that applies a stream of change events (inserts,
updates, deletes) to a target **streaming table**, maintaining it as **SCD Type 1** (current state
only) or **SCD Type 2** (full history with validity ranges), correctly ordering events with a
**sequence** column — even when events arrive out of order.

## Plain-English Analogy

A **court stenographer's transcript** (CDC feed) arrives in scrambled pages. AUTO CDC re-sorts the
pages by line number (`SEQUENCE BY`), then either keeps only the **latest statement** per witness
(SCD1) or keeps **every statement with its time range** (SCD2).

## Purpose

Hand-writing CDC `MERGE` logic is error-prone: out-of-order events, duplicate events, deletes
arriving before inserts, SCD2 window maintenance, late updates for already-closed rows. AUTO CDC
encapsulates all of it.

## How It Works

```mermaid
flowchart LR
    SRC["CDC source stream<br/>(Lakeflow Connect, Kafka Debezium,<br/>CDF, files)"] --> F["AUTO CDC flow<br/>KEYS (id)<br/>SEQUENCE BY seq<br/>APPLY AS DELETE WHEN op='D'"]
    F -->|"SCD TYPE 1"| T1[(target: latest row per key)]
    F -->|"SCD TYPE 2"| T2[(target: history rows with<br/>__START_AT / __END_AT)]
```

Worked example — events for customer `C1` (arriving out of order):

| arrival | seq | op | segment |
|---|---|---|---|
| 1 | 1 | INSERT | Silver |
| 2 | 3 | UPDATE | Platinum |
| 3 | 2 | UPDATE | Gold |
| 4 | 4 | DELETE | — |

**SCD Type 1 result** (after all events): row deleted (seq 4 is last). Before the delete: segment =
**Platinum** (seq 3 wins even though seq 2 arrived later).

**SCD Type 2 result** (with `APPLY AS DELETE`): 

| id | segment | __START_AT | __END_AT |
|---|---|---|---|
| C1 | Silver | 1 | 2 |
| C1 | Gold | 2 | 3 |
| C1 | Platinum | 3 | 4 |

(The late seq-2 event is slotted into the correct place in history.)

## Code You Should Recognize

```sql
-- Target must be a streaming table
CREATE OR REFRESH STREAMING TABLE dim_customer;

CREATE FLOW customer_cdc AS AUTO CDC INTO dim_customer
FROM STREAM(bronze_customer_changes)
KEYS (customer_id)
APPLY AS DELETE WHEN operation = 'DELETE'
APPLY AS TRUNCATE WHEN operation = 'TRUNCATE'     -- SCD1 only
SEQUENCE BY change_seq                            -- or STRUCT(ts, seq) for tie-breaks
COLUMNS * EXCEPT (operation, change_seq, _rescued_data)
STORED AS SCD TYPE 2
TRACK HISTORY ON * EXCEPT (last_login_ts);        -- changes only to these cols don't create new versions
```

```python
from pyspark import pipelines as dp
from pyspark.sql.functions import col, expr

dp.create_streaming_table("dim_customer")

dp.create_auto_cdc_flow(
    target="dim_customer",
    source="bronze_customer_changes",
    keys=["customer_id"],
    sequence_by=col("change_seq"),
    apply_as_deletes=expr("operation = 'DELETE'"),
    except_column_list=["operation", "change_seq"],
    stored_as_scd_type=2,                 # or 1
    track_history_except_column_list=["last_login_ts"],
)
```

| Clause | Meaning |
|---|---|
| `KEYS` | Business key(s) identifying a row |
| `SEQUENCE BY` | Ordering column (timestamp/LSN); **must be sortable**; ties broken by struct of columns |
| `APPLY AS DELETE WHEN` | Condition marking delete events |
| `APPLY AS TRUNCATE WHEN` | Truncate events (SCD1 only) |
| `COLUMNS` / `EXCEPT` | Which source columns to keep |
| `STORED AS SCD TYPE 1 / 2` | Default 1 |
| `TRACK HISTORY ON` | SCD2: which column changes create new history rows |
| `IGNORE NULL UPDATES` | Updates with NULL keep existing values (partial updates) |

SCD2 targets get `__START_AT` and `__END_AT` columns (type of the sequence column); the current row
has `__END_AT IS NULL`.

### Snapshot-based CDC (AUTO CDC FROM SNAPSHOT)

When the source gives **full snapshots** (daily dump of a table) rather than change events:

```python
dp.create_auto_cdc_from_snapshot_flow(
    target="dim_product",
    source="product_snapshots",           # or a function returning (df, version) for historical snapshots
    keys=["sku"],
    stored_as_scd_type=2)
```

The pipeline diffs consecutive snapshots to derive inserts/updates/deletes.

### Tombstones & late deletes

Deletes are kept as tombstones for a period so late-arriving older events for a deleted key are
handled correctly: `pipelines.cdc.tombstoneGCThresholdInSeconds` (default ~2 days).

### Delta or Iceberg targets (Professional 2.2)

AUTO CDC targets are streaming tables (Delta); for Iceberg consumers, enable Iceberg reads
(UniForm / Iceberg-compatible managed tables) so external Iceberg engines see the CDC result.

### Reading downstream from an AUTO CDC target

The target has updates/deletes → downstream streaming reads need **CDF** (`readChangeFeed`) or use
a **materialized view** downstream. A plain `STREAM(dim_customer)` would fail on non-append
changes.

## AUTO CDC vs hand-written MERGE

| | AUTO CDC | MERGE in foreachBatch |
|---|---|---|
| Out-of-order handling | ✅ built-in via sequence | Manual |
| SCD2 history maintenance | ✅ built-in | Complex manual logic |
| Duplicate events in a batch | ✅ handled | Must dedupe or MERGE fails |
| Flexibility | Pipeline-bound | Any logic/sink |

## Use Cases

- Mirror Postgres `orders` (SCD1) from Lakeflow Connect.
- Customer dimension with history for point-in-time reporting (SCD2).
- Daily full snapshot from a legacy system → SCD2 via snapshot CDC.

## When NOT to

- Pure append-only events (clicks) → simple streaming table.
- Need custom side effects per change → foreachBatch.

## Why It's Important

- **Exam:** Professional 1.7 directly; expect choosing SCD type, reading `__START_AT/__END_AT`,
  sequence ordering, delete handling, and "formerly APPLY CHANGES".

## Hands-on Lab

Create a small change table with out-of-order sequence numbers and deletes; run AUTO CDC as SCD1 and
SCD2 in a pipeline; compare results. See
[Professional Domain 1 labs](../../certifications/data-engineer-professional/domain-1-code-development-python-sql/labs.md).

## Exam Tips

- History needed → `STORED AS SCD TYPE 2`; current only → SCD TYPE 1 (default).
- Out-of-order events → `SEQUENCE BY` decides, not arrival order.
- Current SCD2 row → `__END_AT IS NULL`.
- Source provides full dumps, not changes → **AUTO CDC FROM SNAPSHOT**.
- Downstream streaming from a CDC target → use **CDF** or an MV.

## Related Terms

[Declarative pipelines](lakeflow-declarative-pipelines.md) · [Data modeling (SCD)](../../00-foundations/04-data-modeling.md) ·
[Lakeflow Connect CDC](../ingestion/lakeflow-connect.md) · [Change Data Feed](../delta-lake/change-data-feed-and-uniform.md)
