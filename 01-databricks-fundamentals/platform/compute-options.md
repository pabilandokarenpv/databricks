# Compute Options — Serverless, All-Purpose, Jobs Compute, SQL Warehouses, Pools, Photon, Access Modes, Cost

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Section 1.2 (characteristics, limitations, cost models; choose by workload), 6.5 (startup failures, OOM) · [Professional](../../certifications/data-engineer-professional/README.md) Section 1.10 (serverless, performance mode, high-memory, disabling retries), 5

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **All-purpose compute** | A cluster you create and keep running for interactive work; many people can attach notebooks to it. | Exploring and developing. Too expensive for scheduled production jobs. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Job compute** | A cluster created for one job run and destroyed when it ends. | Running scheduled production work at a lower price than all-purpose compute. |
| **SQL warehouse** | Compute built specifically for SQL queries and BI dashboards. | Serving analysts and BI tools fast and cheaply, with automatic scaling for many users. |
| **Pool** | A set of idle, pre-started machines kept ready. | Clusters that draw from a pool start much faster. |
| **Photon** | Databricks' fast query engine written in C++ that runs SQL and DataFrame work. | Makes queries several times faster; usually lowers total cost even though its DBU rate is higher. |
| **Access mode** | Cluster setting for who can use it and how it's secured: *Standard* (shared, multi-user) or *Dedicated* (one user/group). | Required for Unity Catalog security; decides which features and languages are allowed. |
| **OOM** | Out of memory — a machine needed more RAM than it had and the process failed. | A common failure; fix by processing less data per machine, avoiding `collect()`, or bigger machines. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **DBU** | Databricks Unit — Databricks' billing unit of processing per hour; each compute type has its own DBU price. | Estimating and comparing cost: total cost = DBUs used × DBU price (+ the cloud VM cost on classic compute). |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
<!-- terms:end -->

## Definition

**Compute** is the set of machines that execute your notebooks, jobs, pipelines, and SQL.
Databricks offers several **compute types**, each optimized and priced for a different workload:
interactive development, scheduled production jobs, SQL/BI, and declarative pipelines — in
**serverless** (Databricks-managed) and **classic** (you configure VMs) flavours.

## Plain-English Analogy

Transport options for a company:

- **All-purpose cluster** = a **company car** kept running all day for whoever needs it — flexible,
  shared, but you pay even while it idles.
- **Jobs compute** = a **taxi called for one trip** — created for the job, gone when the job ends,
  cheaper per km.
- **Serverless** = **ride-hailing** — appears in seconds, you never think about the car, priced
  per ride.
- **SQL warehouse** = a **shuttle bus** built for many short passenger trips (BI queries).
- **Pool** = a **taxi rank** of idle cars waiting, so the next trip starts faster.

## Purpose

Matching compute to workload is the biggest cost and reliability lever on the platform — and the
Associate exam asks it directly ("select the best option for a workload").

## How It Works — decision flow

```mermaid
flowchart TD
    Q["What is the workload?"] --> A{"SQL / BI dashboards /<br/>ad-hoc SQL?"}
    A -->|yes| W["SQL warehouse<br/>(serverless preferred)"]
    A -->|no| B{"Declarative pipeline?"}
    B -->|yes| P["Pipeline compute<br/>(serverless pipelines preferred)"]
    B -->|no| C{"Scheduled / automated<br/>production job?"}
    C -->|yes| D{"Need custom VMs, GPUs,<br/>init scripts, Spark configs,<br/>own VPC?"}
    D -->|no| SJ["Serverless jobs compute"]
    D -->|yes| JC["Classic jobs compute<br/>(job cluster, created per run)"]
    C -->|no, interactive dev| E{"Need full customization?"}
    E -->|no| SN["Serverless notebooks"]
    E -->|yes| AP["Classic all-purpose cluster<br/>(+ auto-termination)"]
```

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Creating classic compute — the simple compute form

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

### Figure 2 — Setting Spark configuration properties on classic compute

![Spark configuration](https://docs.databricks.com/aws/en/assets/images/spark-config-5b5ac01ba98ce183a659f35b2dbeee74.png)

*Source: [Databricks docs — compute/configure](https://docs.databricks.com/aws/en/compute/configure)*

**How to read it, step by step**

1. In **Advanced → Spark**, the *Spark config* box takes one `key value` pair per line (for example `spark.sql.shuffle.partitions 200`).
2. These are applied when the cluster starts, for every notebook/job attached to it.
3. The same properties can instead be set per session in code with `spark.conf.set(...)`.

**What it means for you:** Cluster-level config is for settings that must be true for everyone using that compute; per-session config is for one notebook or job. Serverless compute only allows a small set of supported properties.

**Exam angle:** Professional §5: tuning knobs such as shuffle partitions/AQE are set here or in code; on serverless many low-level configs are not settable.

### Figure 3 — Setting environment variables on classic compute

![Environment Variables field](https://docs.databricks.com/aws/en/assets/images/environment-variables-09dc86941d755fddfaf69f746f6dc5f7.png)

*Source: [Databricks docs — compute/configure](https://docs.databricks.com/aws/en/compute/configure)*

**How to read it, step by step**

1. Also under **Advanced → Spark**, the *Environment variables* box takes `NAME=value` lines.
2. Values can reference secrets with `{{secrets/scope/key}}` so credentials never appear in plain text.
3. Init scripts and your code read them as normal OS environment variables.

**What it means for you:** Use for configuration that tooling expects from the environment (e.g. a library's endpoint), and use secret references for anything sensitive.

**Exam angle:** Professional §6: never hard-code credentials — reference **Databricks secrets**.
<!-- visuals:end -->

## Key Concepts / Components

### Compute types compared

| Compute type | Used for | Lifecycle | Cost profile | Key limits |
|---|---|---|---|---|
| **Serverless compute for notebooks** | Interactive Python/SQL dev | On demand, seconds to start | Serverless DBU rate; no VM bill; no idle cost after idle timeout | Limited Spark config; no init scripts; supported languages Python/SQL; no RDD APIs |
| **Serverless compute for jobs** | Production jobs | Per run | Serverless DBUs; **standard** (cost-optimized, slower start acceptable) vs **performance-optimized** mode | Same customization limits |
| **All-purpose (classic) cluster** | Interactive dev, collaboration, ad-hoc | Manually started/stopped; **auto-termination** after N idle minutes | **Highest DBU rate**; plus VMs; pay while idle | You manage size, runtime, libraries |
| **Jobs compute (classic job cluster)** | Scheduled production tasks | **Created for the job run, terminated at the end** | **Lower DBU rate** than all-purpose; plus VMs | Startup minutes; can be shared across tasks in a job |
| **SQL warehouse** (serverless / pro / classic) | SQL, dashboards, BI tools, SQL tasks | Auto-stop when idle; scales clusters for concurrency | SQL DBU rate; serverless starts in seconds | SQL only |
| **Pipeline compute** | Lakeflow Spark Declarative Pipelines | Managed by the pipeline | Pipeline DBUs (serverless or classic, by edition) | Configured through pipeline settings |
| **Instance pools** | Faster classic startup | Idle pre-warmed VMs | No DBUs while idle in pool, **but cloud VM cost** for idle instances | Classic only |

### Classic cluster configuration terms

| Term | Meaning |
|---|---|
| **Databricks Runtime (DBR)** | The image: Spark version + libraries. **LTS** versions get long-term support — prefer for production. **ML runtime** adds ML libraries/GPU support. |
| **Single node** | Driver only, no workers — small data, ML on one machine |
| **Autoscaling** (min/max workers) | Adds/removes workers by load |
| **Auto-termination** | Stops an idle all-purpose cluster after N minutes — key cost control |
| **Spot instances** | Cheaper reclaimable VMs for workers; driver on on-demand |
| **Cluster policy** | Admin-defined rules/limits (max size, allowed runtimes, required tags) |
| **Init scripts** | Shell scripts run on node startup (classic only) |
| **Instance type** | General-purpose, **memory-optimized** (big joins/aggregations, caching), **compute-optimized**, **storage-optimized** (disk cache), GPU |
| **Photon** | Vectorized engine; speeds up SQL/DataFrame workloads; on by default for SQL warehouses and serverless |

### Access modes (Unity Catalog)

| Access mode | Formerly | Who | Notes |
|---|---|---|---|
| **Standard** | Shared | Multiple users, isolated | UC-enforced; Python/SQL/Scala; some low-level APIs restricted |
| **Dedicated** | Single user | One user **or one group** | Full language support (incl. RDDs, ML runtime); UC-enforced |
| No isolation shared | — | Legacy | **Not UC-compatible** — avoid |

Fine-grained controls (row filters, column masks) are enforced on standard access mode,
serverless, and SQL warehouses; on dedicated compute they are supported on newer runtimes via
serverless filtering.

### Serverless specifics (Professional 1.10)

- **Environment version** + dependency list instead of runtime selection and cluster libraries.
- **Performance mode** for serverless jobs and pipelines: *performance-optimized* (fast startup &
  execution, higher cost) vs *standard* (lower cost, may start slower) — choose by SLA.
- **High-memory** option for serverless notebook/job tasks that need more memory per worker
  (e.g., large `toPandas`, memory-heavy Python libraries).
- **Disabling retries / auto-optimization**: serverless jobs automatically retry failed tasks and
  auto-optimize; for non-idempotent tasks (e.g., an API call that must not be repeated) you
  **disable automatic retries/auto-optimization** in the task's settings.
- **Budget policies / usage tags** attribute serverless spend to teams.

### SQL warehouse types

| Type | Startup | Features |
|---|---|---|
| **Serverless** | Seconds | Photon, intelligent workload management, predictive I/O, recommended |
| **Pro** | Minutes | Photon, predictive I/O; runs in your account |
| **Classic** | Minutes | Photon; basic features |

Warehouse sizing: **cluster size** (T-shirt: 2X-Small…4X-Large) for query complexity/latency;
**scaling (min/max clusters)** for **concurrency** (more simultaneous users).

### Cost model

```mermaid
flowchart LR
    W[Workload runtime<br/>seconds] --> X["× DBUs/hour of the compute size"] --> Y["× $/DBU for the compute type + tier"] --> Z["= Databricks cost"]
    V["Classic only:<br/>+ cloud VM cost"] --> Z2[Total]
    Z --> Z2
```

Relative DBU rates (most → least expensive per DBU, typical): **all-purpose > serverless
interactive ≈ SQL > jobs compute**. Serverless rates look higher per DBU but include the VM and
have zero idle time — often cheaper overall for spiky workloads.

## Use Cases

| Scenario | Best compute |
|---|---|
| Nightly ETL notebook, no special libraries | **Serverless jobs** (or classic jobs compute) |
| Team exploring data interactively all day, needs R/Scala & GPU | **Classic all-purpose** dedicated/standard cluster with auto-termination |
| 200 analysts hitting dashboards at 9am | **Serverless SQL warehouse** with max clusters raised |
| Streaming pipeline running 24/7 | Pipeline/jobs compute (continuous) — not an all-purpose cluster |
| Job needs a custom JDBC driver via init script | **Classic jobs compute** |
| Classic jobs start too slowly | **Pools** or switch to serverless |

## When NOT to use

- **All-purpose clusters for scheduled production** — highest DBU rate, shared state, idle cost.
- **Serverless** when you need init scripts, custom Spark configs, GPUs (classic), Scala/R
  notebooks, or specific network placement not supported.
- **Bigger cluster** to fix **skew** — skew is a data-distribution problem.

## Troubleshooting (Associate 6.5)

| Symptom | Likely cause | Fix |
|---|---|---|
| Cluster fails to start: "cloud provider capacity / instance unavailable" | Instance type unavailable in AZ / quota | Different instance type, fleet instances, quota increase, pools, serverless |
| Start fails: init script error | Script bug, unreachable package host | Check init script logs; fix script |
| Start fails: permission / IAM / subnet errors | Instance profile or networking misconfig | Fix cloud config |
| Library install failed / `ModuleNotFoundError` / version conflict | Conflicting versions, missing dependency | Pin versions, use notebook-scoped `%pip`, check library status UI |
| `OutOfMemoryError` on **driver** | `collect()`, `toPandas()`, broadcast too big, too many small files listing | Avoid collect, larger driver, reduce broadcast |
| `OutOfMemoryError` / spill on **executors** | Large partitions, skew, wide aggregations | More shuffle partitions, memory-optimized workers, fix skew |

## Why It's Important

- **Exam:** Associate 1.2 is explicit; Professional 1.10 tests serverless options. Cost-based
  answers ("most cost-effective for a scheduled job") are very common.

## Hands-on Lab

In Free Edition (serverless only): run the same aggregation in a serverless notebook and as a
scheduled job task; compare run duration in the Jobs UI. Read
[Associate Domain 1 labs](../../certifications/data-engineer-associate/domain-1-databricks-intelligence-platform/labs.md).

## Exam Tips

- **Scheduled production → jobs compute / serverless jobs**, never all-purpose.
- **BI concurrency → SQL warehouse scaling (more clusters)**; slow complex queries → **larger size**.
- **Fastest startup, zero management → serverless**.
- **Pools** cut classic startup time; idle pool VMs still cost cloud money.
- Auto-termination controls all-purpose idle cost.
- Non-idempotent serverless task → **disable automatic retries**.

## Related Terms

[Architecture](architecture-control-and-compute-plane.md) · [Databricks SQL](databricks-sql.md) ·
[Performance tuning](../spark/performance-tuning-and-spark-ui.md) · [Lakeflow Jobs](../orchestration/lakeflow-jobs.md)
