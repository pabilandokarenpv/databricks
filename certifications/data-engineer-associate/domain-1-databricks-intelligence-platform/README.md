# Section 1: Databricks Intelligence Platform (6%)

Small by weight (~3 questions), but every other section assumes it: if you mix up what Delta Lake
does versus what Unity Catalog does, or can't pick the right compute, you'll lose points in
ingestion, jobs, and governance questions too.

In plain terms this section asks: **"What are the building blocks of Databricks, and which compute
should run which workload?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **ACID** | Atomic, Consistent, Isolated, Durable — guarantees that a write fully happens or not at all, and readers never see half-written data. | Reliable tables even with many writers and failures. |
| **All-purpose compute** | A cluster you create and keep running for interactive work; many people can attach notebooks to it. | Exploring and developing. Too expensive for scheduled production jobs. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Control plane** | The part of Databricks that runs in Databricks' own cloud account: web UI, job scheduler, notebooks storage, Unity Catalog service. | Manages and coordinates everything; your actual data is not processed here. |
| **Compute plane** | Where the machines that process your data run — in your AWS account (classic) or Databricks' (serverless). | Separates processing (and data) from the management layer for security. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **Job compute** | A cluster created for one job run and destroyed when it ends. | Running scheduled production work at a lower price than all-purpose compute. |
| **SQL warehouse** | Compute built specifically for SQL queries and BI dashboards. | Serving analysts and BI tools fast and cheaply, with automatic scaling for many users. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Metastore** | The top-level Unity Catalog container for one region; holds catalogs. | Workspaces in a region attach to it so they share the same governed data. |
<!-- terms:end -->

## Why this section is shaped the way it is

Databricks' pitch is "one platform, one copy of data, one governance layer, many workloads". The
exam checks that you can name the layer responsible for each capability (storage format vs
governance vs compute) and choose compute on **characteristics, limitations, and cost** — the three
words the guide uses. Wrong answers usually (a) attribute a capability to the wrong component
("Unity Catalog provides ACID transactions"), or (b) pick technically-working but wasteful compute
("run the nightly job on an all-purpose cluster").

## Plain-English analogies

- **Delta Lake is the ledger** — it makes files behave like a reliable database table (ACID, history).
- **Unity Catalog is the security desk and library index** — who can access what, where it came
  from, what it means.
- **The control plane is the airline HQ**; **the compute plane is the planes** — serverless planes are
  Databricks' fleet, classic planes fly from your own hangar (VPC).
- **All-purpose cluster = company car left running**; **jobs compute = taxi per trip**; **serverless =
  ride-hailing**; **SQL warehouse = shuttle bus for many short BI trips**.

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — What a lakehouse is — Delta tables + Unity Catalog on cloud storage

![A diagram of the lakehouse architecture using Unity Catalog and delta tables](https://docs.databricks.com/aws/en/assets/images/lakehouse-diagram-865ba5c041f60df99ff6bee1ebaad26d.png)

*Source: [Databricks docs — lakehouse](https://docs.databricks.com/aws/en/lakehouse/)*

**How to read it, step by step**

1. **Bottom: cloud object storage** — cheap, durable, unlimited (S3). This is the *data lake* part.
2. **Delta Lake tables** on top of the files add warehouse features: ACID transactions, schema enforcement, time travel, MERGE/UPDATE/DELETE.
3. **Unity Catalog** above that governs every table, view, volume, function and model — permissions, lineage, audit, discovery.
4. **Top: workloads** — ETL, streaming, SQL/BI, data science/ML — all reading the *same* tables.

**What it means for you:** A lakehouse = *lake storage* + *warehouse reliability* + *one governance layer*. You stop keeping two copies of data (one in a lake for ML, one in a warehouse for BI).

**Exam angle:** Associate §1.1: the answer to *"benefit of a lakehouse"* is one copy of data in open formats serving BI **and** AI with unified governance.

### Figure 2 — The Data Intelligence Platform — layers at a glance

![Databricks Data Intelligence Platform](https://docs.databricks.com/aws/en/assets/images/data_intelligence_engine-5293849e711ddffe8e6e86418e36ae31.png)

*Source: [Databricks docs — introduction](https://docs.databricks.com/aws/en/introduction/)*

**How to read it, step by step**

1. **Bottom layer:** your cloud account's storage and security — Databricks runs on top of *your* AWS, it doesn't own your data.
2. **Open storage format:** Delta Lake (with UniForm/Iceberg compatibility) keeps data readable by any engine.
3. **Governance:** Unity Catalog — one place for access control, lineage, quality, discovery.
4. **Data Intelligence Engine:** AI that understands *your* data's semantics — powers predictive optimization, the Assistant, Genie natural-language querying, smart search.
5. **Top: workloads** — ETL & pipelines, orchestration, data warehousing, real-time, data science & AI.

**What it means for you:** "Data Intelligence" = the platform uses AI on its own metadata (usage, lineage, comments) to tune and explain your data. For a data engineer this shows up as features you *don't* have to do manually (auto-optimization, auto-tuned warehouses, AI-generated comments).

**Exam angle:** Associate §1.1: recognise the layers and that the platform integrates with the customer's cloud storage and security.

### Figure 3 — Creating classic compute — the simple compute form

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
<!-- visuals:end -->

## Objective 1.1 — Core components: architecture, Delta Lake, Unity Catalog

| Concept | Doc |
|---|---|
| Data Intelligence Platform & product names | [`lakehouse-and-data-intelligence-platform.md`](../../../01-databricks-fundamentals/platform/lakehouse-and-data-intelligence-platform.md) |
| Account, workspace, metastore; control vs compute plane; serverless vs classic | [`architecture-control-and-compute-plane.md`](../../../01-databricks-fundamentals/platform/architecture-control-and-compute-plane.md) |
| Delta Lake: transaction log, ACID, time travel, schema enforcement | [`delta-lake-core.md`](../../../01-databricks-fundamentals/delta-lake/delta-lake-core.md) |
| Unity Catalog: three-level namespace, securables, managed/external | [`object-model-and-securables.md`](../../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md) |
| Lakehouse concept (foundation) | [`03-warehouse-lake-lakehouse.md`](../../../00-foundations/03-warehouse-lake-lakehouse.md) |

```mermaid
flowchart TB
    Q["Which component provides…?"] --> A["ACID, time travel, schema enforcement,<br/>MERGE/UPDATE/DELETE on files"] --> DL["Delta Lake"]
    Q --> B["Access control, lineage, audit,<br/>discovery, catalog.schema.table"] --> UC["Unity Catalog"]
    Q --> C["Vectorized fast execution of SQL/DataFrames"] --> PH["Photon"]
    Q --> D["Processing engine for batch & streaming"] --> SP["Apache Spark (Databricks Runtime)"]
    Q --> E["Web UI, job scheduler, APIs"] --> CP["Control plane"]
    Q --> F["Machines that process data"] --> CPL["Compute plane (serverless or classic)"]
```

Key facts to own:

- Delta table = Parquet files + `_delta_log/`; every write is an atomic commit; readers see
  snapshots; history enables time travel until `VACUUM` removes old files (default 7 days).
- UC namespace: `catalog.schema.object`; **one metastore per region**, attached to many workspaces;
  objects: tables, views, volumes, functions, models; plus storage credentials, external locations,
  connections, shares.
- Control plane = Databricks-managed services; compute plane = serverless (Databricks' account) or
  classic (your VPC); your data lives in **your** cloud storage.

## Objective 1.2 — Compute: characteristics, limitations, cost; choose by workload

Full reference: [`compute-options.md`](../../../01-databricks-fundamentals/platform/compute-options.md) ·
[`databricks-sql.md`](../../../01-databricks-fundamentals/platform/databricks-sql.md)

| Compute | Characteristics | Limitations | Cost model | Choose for |
|---|---|---|---|---|
| **Serverless (notebooks/jobs/pipelines)** | Seconds to start; no config; auto-scaling; Photon | No init scripts, limited Spark confs, Python/SQL focus, no GPU (classic needed) | Serverless DBUs incl. VM; no idle | Default for most new workloads |
| **All-purpose cluster** | Interactive, shared, long-running; full customization | You manage size/runtime; idle cost | **Highest DBU rate** + VMs | Interactive dev needing customization |
| **Jobs compute (job cluster)** | Created per run, terminated after | Minutes to start | **Lower DBU rate** + VMs | Scheduled production on classic |
| **SQL warehouse** | SQL-only; scales clusters for concurrency; Photon; serverless option | No Python notebooks | SQL DBUs per size-hour; auto-stop | BI, dashboards, SQL tasks, alerts |
| **Pools** | Pre-warmed idle VMs | Classic only | No DBUs idle, **cloud VM cost** idle | Faster classic startup |

```mermaid
flowchart TD
    W["Workload"] --> S{"SQL/BI only?"} -->|yes| WH["SQL warehouse (serverless)"]
    S -->|no| P{"Production & scheduled?"}
    P -->|yes| C{"Needs init scripts / GPU /<br/>custom Spark conf / own VPC?"}
    C -->|no| SJ["Serverless jobs"]
    C -->|yes| JC["Classic job cluster"]
    P -->|no: interactive| I{"Needs customization?"}
    I -->|no| SN["Serverless notebook"]
    I -->|yes| AP["All-purpose + auto-termination"]
```

Access modes: **Standard** (shared, multi-user, UC isolation; formerly Shared) vs **Dedicated**
(single user or group; full language/ML support; formerly Single user). **No isolation shared** is
legacy and not UC-compatible.

## Worked scenarios (exam-style reasoning)

1. **"A nightly ETL notebook currently runs on an all-purpose cluster that stays up 24/7. Reduce
   cost without changing code."** → Run it as a **job task on serverless jobs compute** (or a job
   cluster). All-purpose has the highest DBU rate and idles.
2. **"200 analysts open dashboards at 9am; queries queue."** → SQL warehouse: raise **max clusters**
   (concurrency), not size.
3. **"One complex query takes 4 minutes on a Small warehouse; only a few users."** → Increase
   warehouse **size** (per-query resources), not cluster count.
4. **"The team needs a custom JDBC driver installed via init script for a scheduled job."** →
   **Classic jobs compute** (serverless doesn't run init scripts).
5. **"Which component lets you query a table as of last Tuesday?"** → **Delta Lake** time travel.
6. **"Analysts in three workspaces must see the same tables with the same permissions."** → Attach
   the workspaces to the **same Unity Catalog metastore**.
7. **"Interactive notebook must start in seconds; no infra management."** → **Serverless** notebooks.
8. **"Classic job clusters take 6 minutes to start; startup must be faster but serverless isn't
   allowed."** → **Instance pools**.

## Common traps

| Trap | Reality |
|---|---|
| "Unity Catalog stores the data files" | UC governs; data sits in cloud storage as Delta/Parquet |
| "Photon is a separate product to install" | It's an engine option, on by default for SQL warehouses & serverless |
| "Serverless runs in my VPC" | Serverless compute plane is in **Databricks'** account |
| "Pools are free when idle" | No DBUs, but cloud VM cost for idle instances |
| "Bigger warehouse fixes concurrency" | Concurrency → more clusters (scaling); size → single-query speed |

## Must-know checklist

- [ ] Name what Delta Lake vs UC vs Photon vs Spark vs control plane do
- [ ] Explain one metastore per region shared by workspaces
- [ ] Choose compute for: nightly job, BI concurrency, interactive dev, custom init script
- [ ] Explain DBU-based cost and why jobs compute < all-purpose
- [ ] Standard vs Dedicated access mode

Labs: [`labs.md`](labs.md) · Practice: [`../practice-questions/domain-1-questions.md`](../practice-questions/domain-1-questions.md)
