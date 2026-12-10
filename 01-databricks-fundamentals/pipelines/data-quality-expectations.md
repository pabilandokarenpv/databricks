# Data Quality — Pipeline Expectations, Quarantine Pattern, Constraints, Validation Rules, Quality Monitoring

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Section 3.7 (data quality checks and validation rules for Silver and Gold) · [Professional](../../certifications/data-engineer-professional/README.md) Sections 3.4 (expectations to quarantine, drop, or fail), 4.3 (event log quality metrics), 4.4 (alerts)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Expectation** | A data-quality rule on a pipeline dataset (e.g. `id IS NOT NULL`) with an action: warn, drop row, or fail. | Catching bad data automatically and measuring quality every run. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Lakehouse** | Data-lake storage + warehouse reliability (via Delta Lake) + one governance layer (Unity Catalog). | One copy of data serving BI, data engineering and AI together. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
<!-- terms:end -->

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

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Expectations in the pipeline graph

![Pipeline expectations flow graph](https://docs.databricks.com/aws/en/assets/images/flow-graph-c2f8bac291da88399a8d8d13296b7c38.png)

*Source: [Databricks docs — ldp/expectations](https://docs.databricks.com/aws/en/ldp/expectations)*

**How to read it, step by step**

1. Each dataset node in the pipeline graph shows its **expectations** (data-quality constraints).
2. Selecting a dataset shows **records passed / failed** per expectation in the data quality tab.
3. The **data quality** panel shows, per expectation: name, constraint, action (warn/drop/fail), **records passed**, **records failed**, and % failed.
4. The same numbers are stored in the pipeline **event log** (`flow_progress` events → `details:flow_progress.data_quality.expectations`) so you can chart them over time.

**What it means for you:** Quality rules live next to the transformation and are measured on every update — visible data quality instead of a separate test suite that nobody runs. Because metrics land in the event log, you can alert when the failure rate jumps.

**Exam angle:** Associate §3: `CONSTRAINT name EXPECT (cond)` = warn (keep row, count failure).

### Figure 2 — When an expectation fails the update — ON VIOLATION FAIL UPDATE

![Pipeline flow failure explanation graph](https://docs.databricks.com/aws/en/assets/images/flow-failure-bc56274739638e71c067e8740b190909.png)

*Source: [Databricks docs — ldp/expectations](https://docs.databricks.com/aws/en/ldp/expectations)*

**How to read it, step by step**

1. An expectation declared with `ON VIOLATION FAIL UPDATE` stops the flow at the first bad record.
2. The update fails, the transaction is rolled back, and the error names the expectation and record.
3. Because pipeline updates are transactional, **no partial data** from that update is committed.
4. Fix the data or the rule, then re-run the update (or full refresh the table if needed).

**What it means for you:** Use FAIL for invariants that must never break (e.g. primary key not null, amounts never negative in a finance table) — bad data never lands, at the cost of the pipeline stopping until someone acts.

**Exam angle:** Associate §3: three actions — **warn** (default, keep), **DROP ROW** (discard), **FAIL UPDATE** (stop).

### Figure 3 — Multiple expectations on one dataset

![Pipeline with multiple expectations flow graph](https://docs.databricks.com/aws/en/assets/images/multiple-expectations-e760f5dee94c9619be11e355f3b3dc17.png)

*Source: [Databricks docs — ldp/expectations](https://docs.databricks.com/aws/en/ldp/expectations)*

**How to read it, step by step**

1. A dataset can carry several expectations, each with its own action.
2. In Python, `@dp.expect_all`, `@dp.expect_all_or_drop`, `@dp.expect_all_or_fail` take a dict of rules.
3. Metrics are reported per expectation.

**What it means for you:** Group related rules; quarantine pattern = one table keeps valid rows (`expect_all_or_drop`), another keeps the inverse for review.

**Exam angle:** Professional §3: quarantine invalid records rather than silently dropping them when auditability matters.
<!-- visuals:end -->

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
