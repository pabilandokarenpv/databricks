# Section 1 Labs — Platform & Compute (Databricks Free Edition)

All labs run on **Databricks Free Edition** (serverless). Setup: [`../../../labs/README.md`](../../../labs/README.md).

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Transaction log** | The `_delta_log` folder of JSON/checkpoint files recording every change to a Delta table. | The source of truth for which files make up each table version — enables ACID and time travel. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Job compute** | A cluster created for one job run and destroyed when it ends. | Running scheduled production work at a lower price than all-purpose compute. |
| **SQL warehouse** | Compute built specifically for SQL queries and BI dashboards. | Serving analysts and BI tools fast and cheaply, with automatic scaling for many users. |
| **Query profile** | A visual breakdown of how a SQL query ran: operators, time, rows, spill. | Finding why a SQL query is slow. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **All-purpose compute** | A cluster you create and keep running for interactive work; many people can attach notebooks to it. | Exploring and developing. Too expensive for scheduled production jobs. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **DBU** | Databricks Unit — Databricks' billing unit of processing per hour; each compute type has its own DBU price. | Estimating and comparing cost: total cost = DBUs used × DBU price (+ the cloud VM cost on classic compute). |
<!-- terms:end -->

## Lab 1.1 — Map the object hierarchy

```sql
SELECT current_metastore(), current_catalog(), current_schema(), current_user();
SHOW CATALOGS;
SHOW SCHEMAS IN samples;
SHOW TABLES IN samples.tpch;
DESCRIBE EXTENDED samples.tpch.orders;     -- note Type, Location, Provider (delta)
```

**Explain in your own words:** which line shows this is a Delta table? Which part of
`samples.tpch.orders` is the catalog, schema, table?

## Lab 1.2 — See Delta's transaction log at work

```sql
CREATE CATALOG IF NOT EXISTS lab;            -- Free Edition: use your workspace catalog if CREATE CATALOG isn't allowed
CREATE SCHEMA IF NOT EXISTS lab.platform;
CREATE OR REPLACE TABLE lab.platform.t (id INT, v STRING);
INSERT INTO lab.platform.t VALUES (1,'a');
INSERT INTO lab.platform.t VALUES (2,'b');
UPDATE lab.platform.t SET v = 'B' WHERE id = 2;
DESCRIBE HISTORY lab.platform.t;             -- versions 0..3: CREATE, WRITE, WRITE, UPDATE
SELECT * FROM lab.platform.t VERSION AS OF 2;   -- before the update
DESCRIBE DETAIL lab.platform.t;              -- numFiles, sizeInBytes, location
```

**Check yourself:** which component made `VERSION AS OF` possible — Delta Lake or Unity Catalog?
(Delta Lake.) Which component decided you were allowed to run it? (Unity Catalog.)

## Lab 1.3 — Compare compute for the same workload

1. In a serverless notebook run:
   ```python
   df = spark.table("samples.tpch.lineitem").groupBy("l_returnflag").count()
   display(df)
   ```
   Note the time to first result (serverless startup is seconds).
2. Create a **job** with that notebook as a task on **serverless jobs compute**; run it; open the run
   and note duration and compute.
3. Open **SQL Warehouses**, start the serverless warehouse, run the same aggregation in SQL and open
   the **query profile**.

**Reflect:** which would you choose for (a) nightly production, (b) a dashboard used by 100 people,
(c) interactive exploration?

## Lab 1.4 — Cost thinking (paper exercise)

A nightly job runs 40 minutes. Option A: all-purpose cluster left running 24h. Option B: job cluster
created per run. Option C: serverless jobs. List which costs each option incurs (DBUs at which rate,
idle time, VM cost) — compare with [`compute-options.md`](../../../01-databricks-fundamentals/platform/compute-options.md).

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

### Figure 2 — Databricks object hierarchy — account, workspaces and metastore

![Databricks object hierarchy: account, workspaces, metastore](https://docs.databricks.com/aws/en/assets/images/object-hierarchy-966dee8fa239626134ed6b7278beab2c.png)

*Source: [Databricks docs — getting-started/high-level-architecture](https://docs.databricks.com/aws/en/getting-started/high-level-architecture)*

**How to read it, step by step**

1. **Account** at the top: identities, billing, and Unity Catalog metastores are managed here.
2. **Workspaces** belong to the account; several workspaces in the same region attach to the **same metastore**.
3. The **metastore** contains catalogs → schemas → tables/views/volumes/functions/models, visible from every attached workspace (subject to grants and workspace bindings).

**What it means for you:** Data governance lives at the *account* level, not inside one workspace — so dev and prod workspaces can see the same governed data with different permissions.

**Exam angle:** Associate §1.1/§7: one metastore per region; workspaces attach to it; catalogs can be bound to specific workspaces.
<!-- visuals:end -->
