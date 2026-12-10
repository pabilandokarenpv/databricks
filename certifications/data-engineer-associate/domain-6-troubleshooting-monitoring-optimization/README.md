# Section 6: Troubleshooting, Monitoring, and Optimization (10%)

~4–5 questions. It asks: **"When a pipeline is slow or failing, can you read the Jobs UI and Spark
UI to find why — and do you know the platform features (liquid clustering, predictive optimization)
that prevent problems?"**

## Why this section is shaped the way it is

The exam names exact symptoms: run-time trends versus baselines, job statuses and upstream
blockers in the task graph, **data skew, shuffling, disk spill** from stage metrics, cluster
startup failures, library conflicts, out-of-memory errors. Wrong answers typically "throw hardware
at it" (more workers for skew), or confuse driver vs executor problems.

## Plain-English analogies

- **Baseline** = your normal commute time; a run taking 3× longer is a traffic jam worth
  investigating.
- **Upstream blocker** = the first domino that fell; everything after shows "upstream failed".
- **Skew** = one checkout lane with all the shoppers; **shuffle** = everyone changing lanes;
  **spill** = a shopping cart so full items go on the floor.
- **Liquid clustering** = a librarian continuously re-shelving by your chosen keys;
  **predictive optimization** = the facilities manager who schedules the librarian.

Reference docs: [`monitoring-alerts-and-event-logs.md`](../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) ·
[`performance-tuning-and-spark-ui.md`](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) ·
[`table-layout-and-optimization.md`](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) ·
[`compute-options.md`](../../../01-databricks-fundamentals/platform/compute-options.md) ·
[`testing-and-dependencies.md`](../../../01-databricks-fundamentals/devops/testing-and-dependencies.md)

## 6.1 — Performance trends vs baselines

- Jobs UI **run list / duration chart** and **matrix view**: compare the current run's duration to
  recent runs (baseline). A sudden jump → data volume change, skew, new code, cluster change.
- At scale: `system.lakeflow.job_run_timeline` for p50/p90 durations by job.

## 6.2 — Monitoring pipeline health in the Jobs UI

```mermaid
flowchart LR
    A["ingest ✅ 4m"] --> B["clean ❌ Failed<br/>(error: schema mismatch)"]
    B --> C["aggregate ⏭ Upstream failed"]
    B --> D["publish ⏭ Upstream failed"]
    A --> E["audit ✅"]
```

Read the graph: the **first red task (Failed)** is the blocker; downstream tasks show **Upstream
failed**. Use **Timeline** to see which task dominates duration and **matrix view** for failure
rates and patterns across runs. Statuses: Pending, Queued, Running, Succeeded, Failed, Timed out,
Canceled, Skipped, Upstream failed.

## 6.3 — Spark UI bottlenecks (stage-level metrics)

| Symptom in Stages tab | Bottleneck | Fix |
|---|---|---|
| Task duration **max ≫ median**; one task with huge shuffle read | **Data skew** | AQE skew join, salting, broadcast the other side, handle hot keys separately |
| Very large **Shuffle Read/Write** | **Shuffling** | Broadcast small tables, filter/aggregate earlier, fewer wide ops |
| **Spill (Memory)/(Disk)** > 0 | **Disk spill** (memory pressure) | More shuffle partitions, larger/memory-optimized workers, less data per task |
| Thousands of ~ms tasks | Too many small partitions/files | AQE coalesce, `OPTIMIZE` |

```mermaid
flowchart TD
    S["Slow stage"] --> Q1{"max task time ≫ median?"}
    Q1 -->|yes| SK[Skew]
    Q1 -->|no| Q2{"Spill > 0?"}
    Q2 -->|yes| SP[Spill]
    Q2 -->|no| Q3{"Huge shuffle bytes?"}
    Q3 -->|yes| SH[Shuffle]
    Q3 -->|no| IO["I/O: small files / no data skipping"]
```

## 6.4 — Liquid clustering and predictive optimization

| Liquid clustering | Predictive optimization |
|---|---|
| `CLUSTER BY (c1..c4)` or `CLUSTER BY AUTO` | Automatic maintenance for **UC managed tables** |
| Incremental clustering on write/`OPTIMIZE` | Runs `OPTIMIZE`, `VACUUM`, `ANALYZE` when beneficial |
| Change keys anytime without rewriting | No schedules to manage; history in system table |
| Replaces partitioning & ZORDER (not combinable) | Enables `CLUSTER BY AUTO` key selection |
| Handles high-cardinality & skewed keys | Enabled at account/catalog/schema level |

## 6.5 — Cluster startup failures, library conflicts, OOM

| Problem | Typical cause | Fix |
|---|---|---|
| Cluster won't start: instance capacity/quota | Cloud capacity or quota | Other instance type/AZ, pools, quota increase, serverless |
| Start fails: init script | Script error / unreachable package repo | Check init script logs |
| `ModuleNotFoundError` / version conflict | Missing/clashing library versions | Pin compatible versions; notebook-scoped `%pip`; serverless environment spec |
| **Driver OOM** | `collect()`/`toPandas()`, huge broadcast | Write to table instead; reduce broadcast; bigger driver |
| **Executor OOM** | Huge partitions, skew | More partitions, fix skew, memory-optimized workers |

## Worked scenarios

1. **A job that normally takes 20 min took 75 min today.** → Compare with run history baseline; open
   the slow task's Spark UI for skew/spill; check input volume.
2. **Graph view: task C failed, D and E show "Upstream failed".** → Investigate **C** (the blocker).
3. **Stage: median task 8s, max task 19 min.** → **Skew**.
4. **Stage shows Spill (Disk) 80 GB.** → Memory pressure → more shuffle partitions / memory-optimized
   instances.
5. **Table filtered by `customer_id` and `event_date` is slow; partitions by `customer_id` produced
   millions of tiny files.** → Re-create with **liquid clustering** on `(customer_id, event_date)`.
6. **Team forgets to run OPTIMIZE/VACUUM on hundreds of managed tables.** → **Predictive
   optimization**.
7. **Notebook crashes with driver OOM after `df.toPandas()` on 300M rows.** → Don't collect; write to
   a table / aggregate first.

## Common traps

| Trap | Reality |
|---|---|
| Add workers to fix skew | One task still has the hot key |
| Predictive optimization works on external tables | **Managed** tables |
| Liquid clustering + PARTITIONED BY | Not compatible |
| Driver OOM fixed by bigger executors | Driver is separate — stop collecting / bigger driver |

## Must-know checklist

- [ ] Baseline comparison in run history
- [ ] Graph/matrix/timeline views; statuses; upstream blocker
- [ ] Skew vs shuffle vs spill signatures in stage metrics
- [ ] Liquid clustering & predictive optimization features
- [ ] Startup failure, library conflict, driver vs executor OOM causes

Labs: [`labs.md`](labs.md) · Practice: [`../practice-questions/domain-6-questions.md`](../practice-questions/domain-6-questions.md)
