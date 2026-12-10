# Section 1: Developing Code for Data Processing using Python and SQL (23%)

The largest section (~14 questions) and the broadest: project structure, dependencies, UDFs,
streaming pipelines, Lakeflow Jobs automation and control flow, ST vs MV, AUTO CDC/SCD, Structured
Streaming vs declarative pipelines, compute settings, testing, and stateful streaming semantics.

In plain terms: **"Can you write, package, test, schedule, and run production pipelines that stay
correct under failures, late data, and changing requirements?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **UDF** | User-defined function — your own function callable in SQL or DataFrames. | Custom logic Spark doesn't have built in (prefer built-ins when possible — they're faster). |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Lakeflow Jobs** | Databricks' orchestrator (formerly Workflows): runs tasks on a schedule or trigger, in dependency order, with retries and alerts. | Automating production pipelines. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Materialized view** | A table that stores the result of a query and is refreshed (incrementally when possible) as sources change. | Pre-computed joins/aggregates that stay correct, even after upstream updates or deletes. |
| **AUTO CDC / APPLY CHANGES** | Pipeline API that applies a CDC feed to a target table in the correct order (`SEQUENCE BY`). | Builds SCD Type 1 or Type 2 tables without hand-written MERGE logic. |
| **CDC** | Change data capture — capturing inserts, updates and deletes from a source as a stream of change events. | Keeping a copy in sync without reloading everything. |
| **SCD Type 1 / Type 2** | Slowly changing dimension: Type 1 overwrites old values; Type 2 keeps history with start/end dates per version. | Type 1 for "current state"; Type 2 when you must know what a value was at a past time. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **State / stateful** | Information a stream must remember between batches (running counts, open windows, dedup keys). | Enables aggregations and joins on streams; must be bounded with watermarks. |
| **Idempotent** | Safe to run more than once with the same result (no duplicates). | Retries and re-runs don't corrupt data. |
| **Watermark** | A moving cut-off (latest event time minus a delay) after which late data is ignored. | Bounds the memory streaming aggregations and joins need. |
| **Checkpoint** | A folder where a stream records which data it has processed and its state. | Lets a stream restart exactly where it stopped, without duplicates or gaps. |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
<!-- terms:end -->

## Why this section is shaped the way it is

Professional engineers are judged on what happens on day 300, not day 1: a restart after a crash,
an out-of-order CDC event, a dependency upgrade, a new country to onboard, a non-idempotent API call
that must not repeat. Each objective encodes one of those production realities. Wrong answers are
usually correct-looking code that breaks under one of them (no watermark → unbounded state;
`dropDuplicates` → wrong SCD row; shared checkpoint → corrupted progress; retries on a
non-idempotent task → duplicate side effects).

## Plain-English analogies

- **Bundle project structure** = a restaurant chain's standard kitchen layout — every branch
  (environment) identical except the sign outside (variables).
- **Dependency conflict** = two recipes demanding different brands of the same yeast in one oven.
- **Pandas UDF** = shipping pallets instead of single parcels between buildings.
- **Watermark** = "we wait 10 minutes for latecomers, then close the doors and clean up."
- **Checkpoint** = a bookmark plus the notes you need to resume reading.
- **AUTO CDC `SEQUENCE BY`** = sorting the shuffled transcript pages by line number before reading.
- **Repairable job with For Each** = a relay where only the runner who tripped re-runs their leg.

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Spark UI — physical plan with per-operator metrics

![Spark UI SQL plan visualization](https://spark.apache.org/docs/latest/img/webui-sql-dag.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. Boxes are operators (Scan, Filter, Exchange = shuffle, SortMergeJoin/BroadcastHashJoin, HashAggregate).
2. Each box shows rows output, time, data size, spill.
3. **Exchange** nodes are shuffles; **BroadcastExchange** means a small table was sent to every executor.

**What it means for you:** Read bottom-up: where do row counts explode (bad join) or stay high after a filter (no pruning)?

**Exam angle:** Professional §5: identify join strategy and pushed-down filters from the plan (`EXPLAIN` gives the same in text).

### Figure 2 — Choosing an AI Function — task-specific vs ai_query

![Decision tree for task-specific AI functions and ai_query](https://docs.databricks.com/aws/en/assets/images/ai-function-decision-tree-bf7fdb678c63687921a43d6d73d59725.svg)

*Source: [Databricks docs — large-language-models/ai-functions](https://docs.databricks.com/aws/en/large-language-models/ai-functions)*

**How to read it, step by step**

1. Is your task a common one (classify, extract, summarize, translate, sentiment, mask, fix grammar)? → use the **task-specific function** (`ai_classify`, `ai_extract`, `ai_summarize`, `ai_translate`, `ai_analyze_sentiment`, `ai_mask`…).
2. Need a custom prompt, a specific model, or structured output? → **`ai_query`** with a model endpoint.
3. Both run in SQL/pipelines over whole tables (batch inference) on Databricks-hosted models.

**What it means for you:** LLMs become a SQL function you apply to a column, so enrichment (sentiment, categories, extracted fields) becomes just another pipeline step.

**Exam angle:** Associate §3 / Professional §3: enrich text columns in SQL with AI Functions; `ai_query` for custom prompts/models.

### Figure 3 — Lakeflow Spark Declarative Pipelines — core concepts

![How the core concepts of pipelines relate to each other](https://docs.databricks.com/aws/en/assets/images/dlt-core-concepts-6bc9894d3682035cadac19f3980875ae.png)

*Source: [Databricks docs — ldp/concepts](https://docs.databricks.com/aws/en/ldp/concepts)*

**How to read it, step by step**

1. A **pipeline** is the unit you deploy and run; it contains source code files (SQL/Python).
2. Inside, **flows** move data from **sources** to **targets**.
3. Targets are **streaming tables** (incremental, append/CDC), **materialized views** (results kept up to date, recomputed incrementally when possible) and **sinks** (Kafka, external Delta).
4. The engine builds a **dependency graph (DAG)** from your definitions and runs everything in the right order.

**What it means for you:** You declare *what* each dataset is; the pipeline works out *order, incrementality, retries and infrastructure*.

**Exam angle:** Associate §3 / Professional §2–3: streaming table for append-only/CDC ingest; materialized view for aggregates/joins over changing data.
<!-- visuals:end -->

## Objective map

| Obj | Topic | Primary docs |
|---|---|---|
| 1.1 | Bundle project structure | [`declarative-automation-bundles.md`](../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [`06-python…`](../../../00-foundations/06-python-for-data-engineering.md) |
| 1.2 | Dependency troubleshooting | [`testing-and-dependencies.md`](../../../01-databricks-fundamentals/devops/testing-and-dependencies.md) |
| 1.3 | UDFs (pandas, Python, SQL, UC) | [`udfs-and-functions.md`](../../../01-databricks-fundamentals/spark/udfs-and-functions.md) |
| 1.4 | Streaming pipelines with Auto Loader | [`auto-loader.md`](../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [`lakeflow-declarative-pipelines.md`](../../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) |
| 1.5, 1.9 | Jobs via UI/API/CLI; If/Else, For Each | [`lakeflow-jobs.md`](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [`cli-sdk-rest-api.md`](../../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md) |
| 1.6, 1.8 | ST vs MV; Structured Streaming vs SDP | [`lakeflow-declarative-pipelines.md`](../../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) |
| 1.7 | AUTO CDC, SCD 1/2 | [`auto-cdc-and-scd.md`](../../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) |
| 1.10 | Compute config | [`compute-options.md`](../../../01-databricks-fundamentals/platform/compute-options.md) |
| 1.11 | Testing | [`testing-and-dependencies.md`](../../../01-databricks-fundamentals/devops/testing-and-dependencies.md) |
| 1.12 | Stateful streaming | [`structured-streaming.md`](../../../01-databricks-fundamentals/streaming/structured-streaming.md) |

## 1.1 — Scalable Python project structure for bundles

```mermaid
flowchart TB
    R["repo root = bundle"] --> Y["databricks.yml (one)"]
    R --> RS["resources/ (jobs.yml, pipelines.yml)"]
    R --> SRC["src/<pkg>/ (pure transform functions, io)"]
    R --> PIP["src/pipelines/ (SDP SQL/Python)"]
    R --> T["tests/ (pytest unit tests)"]
    R --> PP["pyproject.toml → wheel artifact"]
    SRC -->|imported by| NB["thin notebooks / job entry points / pipelines"]
    T -->|imports| SRC
```

Principles: logic in an **importable package** (wheel) shared by jobs and pipelines; thin entry
points; **one** `databricks.yml`; resources split into `resources/*.yml` via `include`; per-env
differences in **targets/variables**; tests next to code; CI runs tests + `bundle validate`.

## 1.2 — Dependency conflicts & install failures

| Symptom | Likely cause | Fix |
|---|---|---|
| `pip ResolutionImpossible` | Two requirements need incompatible versions | Pin a compatible set; upgrade/downgrade one; constraints file |
| Import works in notebook, fails in job | Library installed notebook-scoped (`%pip`) but not in the job's environment | Declare in the task's **environment spec** / task libraries / bundle |
| Old version imported after `%pip install` | Python not restarted / runtime-preinstalled version shadows | `dbutils.library.restartPython()`; pin explicitly; match environment version |
| `Failed building wheel` for a `.tar.gz` | Source archive needs compilers/headers | Use a **prebuilt wheel**; build wheel in CI and deploy as artifact |
| `ModuleNotFoundError: mypkg` in pipeline | Pipeline environment lacks the wheel / wrong path | Add to pipeline `environment.dependencies`; check artifact path |
| Serverless: init script / cluster library ignored | Not supported on serverless | Use **environment** dependencies |
| Can't reach PyPI | Egress restricted | Private mirror / wheels in a UC volume |

## 1.3 — UDF selection under constraints

| Constraint | Choose |
|---|---|
| Fastest custom logic, expressible in SQL | **SQL UDF** (inlined) |
| Must be callable by analysts on SQL warehouses, governed, reusable | **UC function** (SQL or Python) + `GRANT EXECUTE` |
| Needs numpy/pandas/scikit-learn over many rows | **Pandas UDF** (Arrow, vectorized) |
| Load a model once, score many batches | **Iterator pandas UDF** |
| Per-group Python processing | **`applyInPandas`** |
| Tiny data, prototype | Python UDF |

## 1.4 — Production streaming with Lakeflow Pipelines & Auto Loader

```sql
CREATE OR REFRESH STREAMING TABLE bronze_events
AS SELECT *, _metadata.file_path AS src_file
FROM STREAM read_files('/Volumes/prod/raw/events/', format => 'json',
                       schemaEvolutionMode => 'addNewColumns', inferColumnTypes => true);
```

Production checklist: managed checkpoints/schema locations (pipelines), file events/notification mode
for scale, expectations, serverless + triggered schedule (or continuous for low latency), event-log
monitoring, `pipelines.reset.allowed=false` on bronze tables whose sources expire.

## 1.5 / 1.9 — Lakeflow Jobs via UI/API/CLI; If/Else and For Each

```mermaid
flowchart LR
    L["list_new_partitions<br/>(sets task value: ['2026-12-08','2026-12-09'])"] --> FE["For each date<br/>(concurrency 4)<br/>→ reprocess_day({{input}})"]
    FE --> C{"If/else:<br/>{{job.parameters.env}} == 'prod'"}
    C -->|true| P["refresh_dashboard"]
    C -->|false| N["skip"]
```

Automation: define in **bundles** (prod), or `databricks jobs create --json`, `POST /api/2.2/jobs/create`,
SDK `w.jobs.create(...)`; run with `run-now` + `job_parameters`.

## 1.6 — Streaming table vs materialized view

| Requirement | ST | MV |
|---|---|---|
| Append-only source, process each record once | ✅ | |
| Lowest latency/cost per new record | ✅ | |
| Result must reflect updates/deletes in sources | | ✅ |
| Joins with dimensions that change; aggregates must be correct | | ✅ |
| Incremental refresh | native | when possible (serverless) |
| AUTO CDC target | ✅ (required) | |

## 1.7 — AUTO CDC, SCD Type 1/2

Key clauses: `KEYS`, `SEQUENCE BY` (handles out-of-order), `APPLY AS DELETE WHEN`, `COLUMNS … EXCEPT`,
`STORED AS SCD TYPE 1|2`, `TRACK HISTORY ON`. SCD2 adds `__START_AT`/`__END_AT`; current row
`__END_AT IS NULL`. Snapshot sources → `AUTO CDC FROM SNAPSHOT`. Formerly `APPLY CHANGES INTO`.

## 1.8 — Structured Streaming vs Spark Declarative Pipelines

| Operational constraint | Pick |
|---|---|
| Many dependent tables, want managed checkpoints/retries/lineage/quality, SQL team | **SDP** |
| CDC to SCD2 with minimal code | **SDP (AUTO CDC)** |
| Custom per-batch logic / multiple arbitrary sinks / external API calls per batch | **Structured Streaming + foreachBatch** |
| Fine-grained control of state store, custom stateful operators (`transformWithState`) | **Structured Streaming** |
| Least operational overhead | **SDP** |

## 1.10 — Compute & configuration

- **Serverless** default; **performance-optimized** for tight SLAs, **standard** for cost.
- **High-memory** serverless option for memory-hungry notebook tasks (big pandas, ML libs).
- **Disable automatic retries / auto-optimization** for non-idempotent tasks on serverless (e.g. send
  emails, call payment API).
- Environment version & dependencies per task; job clusters shared across tasks on classic.

## 1.11 — Unit & integration tests

`assertDataFrameEqual` (order-insensitive by default, tolerances for floats), `assertSchemaEqual`,
`DataFrame.transform` for composable steps, pytest fixtures for SparkSession (Databricks Connect),
integration tests as a bundle job in staging.

## 1.12 — Stateful streaming semantics

| Concept | Rule |
|---|---|
| Watermark | Bounds state & lateness: `withWatermark("ts","10 minutes")` |
| Append mode + aggregation | Requires watermark; emits only finalized windows |
| Update mode to Delta | `foreachBatch` + `MERGE` |
| Complete mode | Full result each batch — small aggregates only |
| Exactly-once | Replayable source + checkpoint + idempotent sink (Delta / MERGE / `txnAppId`+`txnVersion`) |
| Checkpoint | One per query; changing stateful logic may require a new checkpoint |
| Dedupe | `dropDuplicatesWithinWatermark` to bound state |

## Worked scenarios

1. **A job imports `sales_lib` successfully in dev notebooks but fails in prod serverless job.** →
   The wheel is only `%pip`-installed in dev; add it to the job **environment** in the bundle.
2. **Analysts on a SQL warehouse need a governed `normalize_phone` function.** → **UC Python/SQL
   function** + `GRANT EXECUTE`.
3. **Apply a sklearn model to 800M rows in a pipeline.** → **pandas (iterator) UDF**.
4. **CDC events arrive out of order; dimension must keep history.** → **AUTO CDC SCD TYPE 2** with
   `SEQUENCE BY`.
5. **Daily KPI must reflect late corrections in silver.** → **materialized view**.
6. **Per-batch: upsert to Delta AND post a summary to an internal API.** → Structured Streaming with
   **foreachBatch** (make both idempotent).
7. **Windowed counts in append mode produce no output.** → Missing **watermark**.
8. **Streaming dedupe state grows without bound.** → `dropDuplicatesWithinWatermark` with a watermark.
9. **A serverless task sends invoices via API and occasionally double-sends after auto-retry.** →
   **Disable automatic retries** (and make it idempotent).
10. **Reprocess 30 specific dates in parallel within one job.** → **For each** over the date list
    (task value), concurrency set.
11. **Ensure a refactor of `clean_orders` doesn't change outputs.** → unit test with
    `assertDataFrameEqual` on fixed input; run in CI.

## Common traps

| Trap | Reality |
|---|---|
| `dropDuplicates` on a stream is free | Unbounded state without watermark |
| Two streams can share a checkpoint | Never — one per query |
| ST handles upstream updates/deletes | Append semantics — use MV or CDF |
| `APPLY CHANGES` is the exam's term | Now **AUTO CDC** |
| Init scripts install libs on serverless | Not supported — use environments |
| Retries are always good | Not for non-idempotent side effects |

## Must-know checklist

- [ ] Bundle project layout & wheel artifacts
- [ ] Six dependency failure patterns and fixes
- [ ] UDF type selection by constraint
- [ ] ST vs MV, SDP vs Structured Streaming decision tables
- [ ] AUTO CDC syntax and SCD2 columns
- [ ] Jobs control flow, API/CLI creation, task values
- [ ] Serverless performance mode, high memory, disabling retries
- [ ] assertDataFrameEqual / assertSchemaEqual / transform
- [ ] Watermarks, output modes, foreachBatch, checkpoints, exactly-once

Labs: [`labs.md`](labs.md) · Practice: [`../practice-questions/domain-1-questions.md`](../practice-questions/domain-1-questions.md)
