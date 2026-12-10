# Spark Architecture on Databricks — Driver, Executors, Jobs/Stages/Tasks, Catalyst, AQE, Photon

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 3.5, 6.3 · [Professional](../../certifications/data-engineer-professional/README.md) Sections 5.5, 8.1
> *Vendor-neutral concepts are in [`../../00-foundations/07-distributed-computing-and-spark.md`](../../00-foundations/07-distributed-computing-and-spark.md) — read that first; this page covers what's Databricks-specific.*

## Definition

On Databricks, every notebook, job, and pipeline runs on **Apache Spark** inside the Databricks
Runtime (or serverless equivalent), optionally accelerated by **Photon**. The driver plans work;
executors run tasks on partitions; the optimizer (Catalyst + Adaptive Query Execution) picks the
physical plan.

## Plain-English Analogy

The driver is a **head chef** who reads the order, plans the prep, and assigns stations; executors
are **line cooks**; Photon is giving the line cooks **industrial food processors** instead of knives
for the jobs the processors can handle.

## How It Works

```mermaid
flowchart TB
    subgraph Driver
        SP[SparkSession `spark`]
        CAT[Catalyst optimizer]
        AQE[Adaptive Query Execution]
        SCH[DAG & task scheduler]
    end
    subgraph W1["Worker 1"]
        E1["Executor: cores 1..4<br/>memory · local SSD (disk cache)"]
    end
    subgraph W2["Worker 2"]
        E2["Executor"]
    end
    SP --> CAT --> SCH
    SCH --> E1 & E2
    E1 & E2 -->|"runtime stats"| AQE --> SCH
    E1 & E2 <--> ST[(Cloud storage)]
    PH["Photon (vectorized C++) executes<br/>supported operators inside executors"] -.-> E1 & E2
```

1. Your code calls the **SparkSession** (`spark`), pre-created in notebooks.
2. **Catalyst** turns it into an optimized plan: predicate pushdown into the Delta scan (using
   stats for data skipping), column pruning, constant folding, join reordering.
3. The scheduler splits the job into stages at shuffle boundaries and sends tasks to executors.
4. **AQE** re-plans between stages using actual sizes: coalesce shuffle partitions, switch to
   broadcast, split skewed partitions.
5. **Photon** runs supported operators (scans, filters, joins, aggregations, writes) in
   vectorized native code; unsupported ones fall back to the JVM transparently.

## Key Concepts

| Concept | Databricks specifics |
|---|---|
| SparkSession | `spark` available in notebooks; `spark.conf.set()` for session configs (limited on serverless) |
| Partitions on read | Files split into ~128 MB input partitions (`spark.sql.files.maxPartitionBytes`) |
| Shuffle partitions | Default 200; **AQE auto-optimizes** (`spark.sql.shuffle.partitions=auto` supported on Databricks) |
| Photon | On by default for SQL warehouses and serverless; option on classic clusters; best for SQL/DataFrame workloads, not for RDD/Python UDF-heavy code |
| Spark UI | Jobs → Stages → Tasks; SQL/DataFrame tab shows query plans; Storage; Executors; Structured Streaming tab |
| Query profile | Serverless & SQL warehouses' visual plan view; also available for notebooks on serverless |
| Cluster logs | Driver logs (stdout/stderr/log4j), event logs, init script logs; deliverable to storage |
| Lazy evaluation | Transformations build plan; actions run it — `display()` is an action |

### Explaining plans

```python
df = spark.table("samples.tpch.orders").filter("o_orderstatus = 'O'").groupBy("o_orderpriority").count()
df.explain(mode="formatted")     # physical plan with operators, Exchange (shuffle) nodes, Photon markers
```

Look for: `Exchange` (shuffle), `BroadcastHashJoin` vs `SortMergeJoin`, `PhotonScan`/`Photon*`
operators, `PushedFilters` in the scan, `PartitionFilters`.

## Use Cases

- Understanding why `display(df)` triggered three jobs (each action/sample = a job).
- Why a Python UDF made the query lose Photon acceleration.

## When NOT to

- Don't tune Spark configs on serverless — most aren't settable; choose performance mode instead.
- Don't use RDD APIs for DataFrame work — no Catalyst/Photon optimization (and not available on
  standard access mode/serverless).

## Why It's Important

Architecture vocabulary underpins every performance and troubleshooting question.

## Hands-on Lab

Run `explain("formatted")` on a join + aggregation; find the Exchange; enable/disable broadcast via
`spark.sql.autoBroadcastJoinThreshold` on classic compute and compare plans.

## Exam Tips

- Stage boundary = shuffle. Tasks per stage = partitions.
- Photon accelerates SQL/DataFrame ops; Python UDFs and RDDs don't benefit.
- AQE: coalesce partitions, dynamic broadcast switch, skew-join splitting.

## Related Terms

[Performance tuning & Spark UI](performance-tuning-and-spark-ui.md) · [DataFrame API](dataframe-api-and-spark-sql.md) ·
[Compute](../platform/compute-options.md)
