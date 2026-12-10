# Section 1: Databricks Intelligence Platform (6%)

Small by weight (~3 questions), but every other section assumes it: if you mix up what Delta Lake
does versus what Unity Catalog does, or can't pick the right compute, you'll lose points in
ingestion, jobs, and governance questions too.

In plain terms this section asks: **"What are the building blocks of Databricks, and which compute
should run which workload?"**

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
