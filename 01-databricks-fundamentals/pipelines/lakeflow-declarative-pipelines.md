# Lakeflow Spark Declarative Pipelines — Streaming Tables, Materialized Views, Views, Flows, Sinks, Modes, Event Log

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 3.6 (gold objects: MVs, views, streaming tables), 3.7, 4.2 (pipeline task) · [Professional](../../certifications/data-engineer-professional/README.md) Sections 1.4, 1.6 (ST vs MV), 1.7, 1.8 (Structured Streaming vs SDP), 3.4, 4.3
> *Formerly known as: **Delta Live Tables (DLT)**. Built on open-source **Apache Spark Declarative Pipelines**. Docs also say "Lakeflow pipelines" / "Lakeflow Declarative Pipelines".*

## Definition

**Lakeflow Spark Declarative Pipelines (SDP)** is a framework where you **declare the datasets**
you want (in SQL or Python) and how each is derived, and Databricks works out the dependency graph,
orchestration, incremental processing, checkpoints, retries, compute, data-quality enforcement,
and monitoring.

## Plain-English Analogy

Imperative ETL is **giving a taxi driver turn-by-turn directions**. Declarative pipelines are
**telling the driver the destination** — "I want a clean orders table and a daily revenue table" —
and the driver picks the route, handles detours (retries), and remembers where they stopped
(checkpoints).

## Purpose

Hand-built Structured Streaming + jobs require managing checkpoints, ordering, retries, schema
evolution, quality checks, and backfills yourself. SDP makes the common medallion pattern
declarative and production-ready with far less code.

## How It Works

```mermaid
flowchart LR
    subgraph Pipeline["Pipeline: sales_etl (serverless, triggered)"]
        A["bronze_orders<br/>STREAMING TABLE<br/>(Auto Loader)"] --> B["silver_orders<br/>STREAMING TABLE<br/>(expectations)"]
        C["customers_cdc<br/>STREAMING TABLE<br/>(AUTO CDC SCD2)"] --> D
        B --> D["gold_revenue_by_segment<br/>MATERIALIZED VIEW"]
        B --> E["v_orders_ph<br/>VIEW (not persisted)"]
    end
    EL[(Event log:<br/>flow progress, expectations,<br/>lineage, errors)] -.-> Pipeline
```

1. You write **source code files** (SQL or Python) declaring datasets.
2. On **update**, the pipeline **parses all definitions**, builds the **DAG** from references,
   validates, then runs flows in dependency order.
3. **Streaming tables** process only new input (incremental, exactly-once via managed checkpoints).
4. **Materialized views** recompute results — **incrementally when possible** (Enzyme engine on
   serverless), fully otherwise.
5. Every event (progress, row counts, expectation pass/fail, errors) goes to the **event log**.

## Key Concepts

### Dataset types (Associate 3.6, Professional 1.6)

| Type | Stores data | Processing | Source semantics | Use for |
|---|---|---|---|---|
| **Streaming table** | ✅ Delta | **Incremental**: each input row processed once (append/CDC) | Append-only or CDC streaming sources | Ingestion (bronze), append-style silver, AUTO CDC targets, low latency |
| **Materialized view** | ✅ Delta | **Recomputed** to reflect current source state (incrementally when possible) | Any (batch semantics); handles updates/deletes in sources | Aggregations, joins with changing dims, gold |
| **View** (temporary in pipeline) | ❌ | Computed when referenced | — | Intermediate logic not needed as a table; data quality checks without persistence |
| **Sink** | external | Stream to Kafka/Event Hubs/external Delta | — | Writing outside UC tables |
| **Flow** | — | A query writing into a target (append flow, AUTO CDC flow) | — | Multiple sources into one streaming table; backfills |

Choosing ST vs MV:

```mermaid
flowchart TD
    Q["New dataset"] --> A{"Source is append-only / stream,<br/>each record processed once?"}
    A -->|yes| B{"Need lowest latency &<br/>cost per new record?"}
    B -->|yes| ST["Streaming table"]
    A -->|no: source has updates/deletes,<br/>or aggregations/joins must stay correct| MV["Materialized view"]
    ST -.->|"aggregating a stream with<br/>changing dims → wrong/stale results"| MV
```

| Requirement | Pick |
|---|---|
| Ingest new files every few minutes, lowest cost | **Streaming table** |
| Daily KPIs that must reflect late updates and corrections in silver | **Materialized view** |
| Join a fact stream to a dimension that changes, result must reflect current dimension | **Materialized view** (a stream-static join in an ST uses the dim snapshot at processing time) |
| Huge append-only log, only new rows matter | **Streaming table** |
| Logic used by two downstream tables, no need to persist | **View** |

### SQL syntax

```sql
-- Bronze: Auto Loader via read_files
CREATE OR REFRESH STREAMING TABLE bronze_orders
COMMENT 'Raw orders'
AS SELECT * FROM STREAM read_files('/Volumes/main/raw/orders/', format => 'json');

-- Silver: streaming transform with expectations
CREATE OR REFRESH STREAMING TABLE silver_orders (
  CONSTRAINT valid_id     EXPECT (order_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT positive_amt EXPECT (amount > 0)            ON VIOLATION FAIL UPDATE,
  CONSTRAINT has_country  EXPECT (country IS NOT NULL)   -- warn only
)
CLUSTER BY (order_date)
AS SELECT order_id, CAST(amount AS DECIMAL(12,2)) amount, country, to_date(order_ts) order_date
   FROM STREAM(bronze_orders);

-- Gold: materialized view
CREATE OR REFRESH MATERIALIZED VIEW gold_daily_revenue
AS SELECT order_date, country, SUM(amount) revenue FROM silver_orders GROUP BY ALL;

-- Temporary view (pipeline-scoped)
CREATE TEMPORARY VIEW v_big_orders AS SELECT * FROM silver_orders WHERE amount > 10000;
```

`STREAM(...)` / `STREAM read_files` means "read incrementally". Reading a table **without**
`STREAM` inside a streaming table definition reads it as a static snapshot (stream-static join).

### Python syntax

```python
from pyspark import pipelines as dp          # newer module; older code uses `import dlt`
from pyspark.sql import functions as F

@dp.table(comment="Raw orders")              # streaming table when the query is a stream
def bronze_orders():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json").load("/Volumes/main/raw/orders/"))

@dp.table
@dp.expect_or_drop("valid_id", "order_id IS NOT NULL")
@dp.expect_or_fail("positive_amt", "amount > 0")
def silver_orders():
    return spark.readStream.table("bronze_orders").withColumn("order_date", F.to_date("order_ts"))

@dp.materialized_view
def gold_daily_revenue():
    return spark.read.table("silver_orders").groupBy("order_date", "country").agg(F.sum("amount").alias("revenue"))

@dp.temporary_view
def v_big_orders():
    return spark.read.table("silver_orders").where("amount > 10000")
```

(Legacy `dlt` equivalents: `@dlt.table`, `@dlt.view`, `dlt.read_stream("x")`, `dlt.read("x")`,
`@dlt.expect_or_drop`.)

### Multiple flows into one target (append flows, backfill)

```sql
CREATE OR REFRESH STREAMING TABLE all_events;
CREATE FLOW events_us AS INSERT INTO all_events BY NAME SELECT * FROM STREAM(us_events);
CREATE FLOW events_eu AS INSERT INTO all_events BY NAME SELECT * FROM STREAM(eu_events);
-- one-time backfill flow
CREATE FLOW backfill_2024 AS INSERT INTO ONCE all_events BY NAME SELECT * FROM archive_2024;
```

### Pipeline settings & modes

| Setting | Options | Notes |
|---|---|---|
| **Pipeline mode** | **Triggered** (runs an update then stops) / **Continuous** (keeps running, low latency) | Triggered + schedule = cheap incremental; continuous = always-on cost |
| **Development vs production mode** | Dev: reuses cluster, **no automatic retries** → fast iteration. Prod: retries on failure, restarts cluster for recoverable errors | Toggle in UI / `development: true` |
| **Compute** | **Serverless** (recommended; performance-optimized or standard) or classic with autoscaling | Serverless enables incremental MV refresh |
| **Edition** (classic) | Core / Pro (adds CDC) / Advanced (adds expectations) | Serverless includes all |
| **Default catalog/schema** | Target for datasets | Pipelines publish to UC |
| **Channel** | Current / Preview runtime | |
| **Full refresh** | Recompute a table from scratch (clears streaming state/checkpoint) | Use after logic changes needing reprocessing; careful: sources may not retain history |
| `pipelines.reset.allowed = false` | Table property preventing full refresh of a table | Protect bronze whose sources expire |

### Event log (Professional 4.3)

```sql
SELECT timestamp, event_type, message, details
FROM event_log(TABLE(main.sales.silver_orders))      -- or event_log('<pipeline-id>')
WHERE event_type IN ('flow_progress', 'update_progress');

-- Data quality metrics per expectation
SELECT details:flow_progress:data_quality:expectations
FROM event_log('<pipeline-id>') WHERE event_type = 'flow_progress';
```

Event types include `create_update`, `update_progress`, `flow_progress` (rows, backlog, data
quality), `flow_definition` (lineage/schema), `cluster_resources`, `user_action`, plus errors.
It can be published to a UC table for alerting.

### Structured Streaming vs Declarative Pipelines (Professional 1.8)

| Choose **SDP** when | Choose **Structured Streaming (jobs)** when |
|---|---|
| Standard medallion ETL, many tables, dependencies | Custom sinks/logic: `foreachBatch` to arbitrary systems, complex per-batch side effects |
| Want managed checkpoints, retries, DAG, quality, lineage | Need fine control over triggers, state store, query lifecycle |
| SCD/CDC with AUTO CDC | Advanced stateful processing (`transformWithState`) beyond SDP support |
| Team prefers SQL | Integrating with existing streaming apps/libraries |
| Least operational overhead | Unusual sources/sinks not supported by pipelines |

## Use Cases

- Bronze/silver/gold pipeline in SQL, triggered hourly, serverless.
- Continuous low-latency pipeline from Kafka with expectations.
- CDC from Lakeflow Connect into SCD2 dimension with AUTO CDC.

## When NOT to

- One-off ad hoc transformations → notebook/SQL.
- Complex custom streaming sinks/side effects → Structured Streaming job.
- Continuous mode for data consumed daily → triggered.

## Why It's Important

- **Exam:** Associate 3.6 (ST vs MV vs view), Professional 1.4/1.6/1.8 and 4.3; most "least effort,
  production-ready" answers point here.

## Pricing

Serverless pipeline DBUs (performance or standard mode) or classic pipeline DBUs by edition;
continuous pipelines bill continuously.

## Hands-on Lab

Build the bronze→silver→gold pipeline above in Free Edition (ETL pipeline editor), run in
development mode, break an expectation, read the event log. See
[Associate Domain 3 labs](../../certifications/data-engineer-associate/domain-3-data-transformation-and-modeling/labs.md).

## Exam Tips

- ST = **incremental/append**, each row once; MV = **always-correct result**, recomputed
  (incrementally where possible).
- Dev mode → no retries, cluster reuse; Prod mode → retries.
- Triggered vs continuous = **cost vs latency**.
- Full refresh resets streaming state — dangerous if source data has expired.
- `STREAM(table)` = incremental read; without it = snapshot.

## Related Terms

[AUTO CDC & SCD](auto-cdc-and-scd.md) · [Expectations](data-quality-expectations.md) ·
[Auto Loader](../ingestion/auto-loader.md) · [Structured Streaming](../streaming/structured-streaming.md) ·
[Event log & monitoring](../observability/monitoring-alerts-and-event-logs.md)
