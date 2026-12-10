# Data Quality — Pipeline Expectations, Quarantine Pattern, Constraints, Validation Rules, Quality Monitoring

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Section 3.7 (data quality checks and validation rules for Silver and Gold) · [Professional](../../certifications/data-engineer-professional/README.md) Sections 3.4 (expectations to quarantine, drop, or fail), 4.3 (event log quality metrics), 4.4 (alerts)

## Definition

**Expectations** are named data-quality rules (SQL boolean expressions) declared on pipeline
datasets, with an **action on violation**: keep and record (**warn**), **drop** the row, or **fail**
the update. Outside pipelines, Delta **constraints** (`CHECK`, `NOT NULL`) enforce rules at write
time, and **data quality monitoring** tracks freshness/completeness/drift over time.

## Plain-English Analogy

A **factory quality-control line**: each inspector (expectation) checks one rule. Some just write
down defects and let the item pass (warn), some throw defective items in the bin (drop), some stop
the whole conveyor (fail), and a smart factory sends defective items to a **rework station**
(quarantine) instead of the bin.

## How It Works

```mermaid
flowchart LR
    IN[(bronze rows)] --> E1{"EXPECT order_id IS NOT NULL<br/>ON VIOLATION DROP ROW"}
    E1 -->|pass| E2{"EXPECT amount > 0<br/>(warn)"}
    E1 -->|fail| X1[dropped ✗<br/>counted in metrics]
    E2 -->|pass or fail| E3{"EXPECT currency IN ('PHP','USD')<br/>ON VIOLATION FAIL UPDATE"}
    E3 -->|pass| OUT[(silver rows)]
    E3 -->|fail| STOP[🛑 update fails, transaction rolled back]
    M[(event log: per-expectation<br/>passed / failed counts)] -.-> E1 & E2 & E3
```

## Key Concepts

### Expectation actions

| Action | SQL | Python | Effect | Metric |
|---|---|---|---|---|
| **Warn** (default) | `CONSTRAINT c EXPECT (cond)` | `@dp.expect("c", "cond")` | Invalid rows **kept** | Recorded |
| **Drop** | `... ON VIOLATION DROP ROW` | `@dp.expect_or_drop` | Invalid rows removed | Recorded |
| **Fail** | `... ON VIOLATION FAIL UPDATE` | `@dp.expect_or_fail` | Update fails; no partial write for that flow | Error in event log |
| Multiple | — | `@dp.expect_all({...})`, `expect_all_or_drop`, `expect_all_or_fail` | Group of rules | — |

### Quarantine pattern (Professional 3.4)

Expectations don't natively route bad rows to another table — you implement quarantine by
**inverting the rules**:

```python
rules = {"valid_id": "order_id IS NOT NULL", "positive_amount": "amount > 0"}
quarantine_rule = "NOT({0})".format(" AND ".join(rules.values()))

@dp.table
@dp.expect_all_or_drop(rules)
def silver_orders():
    return spark.readStream.table("bronze_orders")

@dp.table
def quarantine_orders():
    return spark.readStream.table("bronze_orders").where(quarantine_rule)
```

Or tag rows with an `is_quarantined` flag in one table and split downstream (views/partitions).

```mermaid
flowchart LR
    B[(bronze)] --> G["silver_orders<br/>expect_all_or_drop(rules)"]
    B --> Q["quarantine_orders<br/>WHERE NOT(all rules)"]
    Q --> R[Review / fix / replay]
```

### Delta table constraints (outside pipelines)

```sql
ALTER TABLE silver.orders ADD CONSTRAINT valid_amount CHECK (amount >= 0);
ALTER TABLE silver.orders ALTER COLUMN order_id SET NOT NULL;
```

A write containing **any** violating row **fails entirely** (atomic). Existing data must satisfy
the constraint when adding it.

### Validation rules in plain Spark/SQL (Associate 3.7)

```python
from pyspark.sql import functions as F
checks = df.agg(
    F.sum(F.col("order_id").isNull().cast("int")).alias("null_ids"),
    (F.count("*") - F.countDistinct("order_id")).alias("dup_ids"),
    F.sum((F.col("amount") < 0).cast("int")).alias("neg_amounts"))
r = checks.first()
assert r.null_ids == 0 and r.dup_ids == 0, f"Quality check failed: {r}"
```

Common gold-layer validations: **uniqueness** of the grain key, **referential integrity** (every
fact key exists in its dimension → `left_anti` join returns 0), **row-count reconciliation** with
source, **freshness** (`max(event_ts)` recent), **accepted values**, **range checks**.

### Monitoring data quality over time

- **Event log** expectation metrics (pipelines).
- **Data quality monitoring** (formerly Lakehouse Monitoring) in UC: profiles tables, tracks
  freshness/completeness anomalies, drift; results as metric tables + dashboards; alerts.
- **Lakehouse/SQL alerts** on quality queries (Professional 4.4).

## Use Cases

- Drop rows with null keys in silver (unusable), warn on missing optional fields.
- Fail the pipeline if currency codes outside the allowed list appear (contract breach).
- Quarantine malformed records for a data steward to fix.

## When NOT to

- Don't `FAIL UPDATE` on rules that commonly have a few bad rows — the whole pipeline stops.
- Don't silently `DROP` rows that must be accounted for (financial records) — quarantine.

## Why It's Important

- **Exam:** Associate 3.7; Professional 3.4 phrasing "quarantine, drop, or fail" maps 1:1 to the
  patterns above.

## Hands-on Lab

Add three expectations (warn/drop/fail) to a silver table; feed bad rows; inspect the pipeline UI
data-quality tab and the event log; implement the quarantine table. See
[Professional Domain 3 labs](../../certifications/data-engineer-professional/domain-3-data-manipulation/labs.md).

## Exam Tips

- Default expectation = **warn** (rows kept, metrics recorded).
- `DROP ROW` = remove bad rows; `FAIL UPDATE` = stop.
- Quarantine = **separate table with inverted conditions**.
- Delta `CHECK` constraint violation → **whole write fails**.

## Related Terms

[Declarative pipelines](lakeflow-declarative-pipelines.md) · [Monitoring & event logs](../observability/monitoring-alerts-and-event-logs.md) ·
[Quality foundations](../../00-foundations/09-data-quality-governance-security.md)
