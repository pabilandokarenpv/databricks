# Data Warehouse vs Data Lake vs Lakehouse — and Open Table Formats

> **Appears in:** Foundation for [Associate](../certifications/data-engineer-associate/README.md) Section 1 (core components: architecture, Delta Lake, Unity Catalog) and [Professional](../certifications/data-engineer-professional/README.md) Sections 2 and 9 (Delta/Iceberg).

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Data warehouse** | A database built for fast analytics on clean, structured data. | Reliable BI reporting — but traditionally a separate, costly copy of the data. |
| **Data lake** | A big pile of raw files of any format in object storage. | Cheap storage for everything — but on its own lacks reliability and governance. |
| **Lakehouse** | Data-lake storage + warehouse reliability (via Delta Lake) + one governance layer (Unity Catalog). | One copy of data serving BI, data engineering and AI together. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Cloud object storage** | Cheap, unlimited file storage in the cloud (Amazon S3 on AWS). | Where all your table data physically lives, in your own cloud account. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **Parquet** | A columnar file format (stores data column by column, compressed). | Fast analytics — queries read only the columns they need. Delta tables are made of Parquet files. |
| **Transaction log** | The `_delta_log` folder of JSON/checkpoint files recording every change to a Delta table. | The source of truth for which files make up each table version — enables ACID and time travel. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Lineage** | An automatic record of which tables, columns, jobs and notebooks data flowed through. | Impact analysis, debugging bad data, compliance audits. |
| **Audit log** | Records of who did what and when (`system.access.audit`). | Security investigations and compliance. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **ETL / ELT** | Extract, Transform, Load — get data, clean/reshape it, store it (ELT = load first, transform inside the platform). | Turning raw data into usable tables. |
<!-- terms:end -->

## Definition

- A **data warehouse** is a database built for analytics: data is loaded into proprietary,
  highly optimized storage with a fixed schema, and queried with SQL.
- A **data lake** is cheap object storage holding files of any type (CSV, JSON, Parquet, images)
  in their raw form, read by many engines, with no transactions.
- A **lakehouse** keeps data as open files in object storage (like a lake) but adds a
  **transaction log and governance layer** that gives warehouse-grade reliability, performance,
  and security — one copy of data serving BI, data engineering, streaming, ML, and AI.

## Plain-English Analogy

- **Warehouse** = a **high-end department store**: everything is unpacked, labeled, shelved, and
  priced — fast and pleasant to shop, but expensive, and only goods that fit the shelves get in.
- **Lake** = a **giant storage unit**: everything gets thrown in cheaply, in original boxes. Great
  capacity, but finding something, knowing what's current, or stopping two people from
  rearranging the same box at once is a mess — the infamous **data swamp**.
- **Lakehouse** = the storage unit **with an inventory system, a check-in/check-out desk, and
  security guards**. Boxes stay cheap and open, but every change is logged, nobody sees a
  half-moved box, and access is controlled.

## Purpose — the history in three steps

```mermaid
timeline
    title How analytics architecture evolved
    1990s-2000s : Data warehouses (Teradata, Oracle) : structured BI, expensive, proprietary
    2010s : Data lakes (Hadoop, S3 + Hive) : cheap, any data, ML-friendly : but no ACID, swamps
    2010s pattern : Two-tier "lake + warehouse" : copy data twice, stale, two security models
    2020s : Lakehouse (Delta Lake, Iceberg, Hudi) : ACID on open files, one copy, one governance
```

The two-tier pattern (raw data in a lake, a cleaned **copy** loaded into a warehouse for BI)
caused stale data, double storage cost, two security models, and ML teams working on different
data than BI. The lakehouse removes the second copy.

## How It Works

```mermaid
flowchart TB
    subgraph WH["Data warehouse"]
        direction TB
        W1[Proprietary storage + engine tightly coupled]
        W2[Structured only · SQL only]
    end
    subgraph DL["Data lake"]
        direction TB
        L1[(Object storage: CSV/JSON/Parquet/images)]
        L2[Many engines read files directly]
        L3[❌ no transactions ❌ no fine-grained governance]
    end
    subgraph LH["Lakehouse"]
        direction TB
        H1[(Object storage: open Parquet files)]
        H2[Open table format: Delta Lake / Iceberg<br/>transaction log · schema · history]
        H3[Unified governance: Unity Catalog<br/>permissions · lineage · audit]
        H4[Engines: SQL warehouses · Spark · streaming · ML · AI]
        H1 --> H2 --> H3 --> H4
    end
```

1. Data files stay in **your** cloud object storage in an **open** format (Parquet) — no lock-in;
   other engines can read them.
2. A **table format** (Delta Lake on Databricks; Iceberg also supported) keeps a **transaction
   log** listing exactly which files make up each version of the table. Readers consult the log,
   so they always see a consistent snapshot — never a half-written state.
3. A **catalog/governance layer** (Unity Catalog) maps table names to storage, enforces
   permissions down to rows and columns, and records lineage and audit logs.
4. Many **engines** (SQL for BI, Spark for ETL, streaming, ML training, AI agents) work on the
   **same single copy** of the data.

![Databricks lakehouse architecture on AWS — control plane and compute plane, with data in the customer's cloud storage](https://docs.databricks.com/aws/en/assets/images/architecture-c2c83d23e2f7870f30137e97aaadea0b.png)

*Source: [Databricks docs — High-level architecture](https://docs.databricks.com/aws/en/getting-started/high-level-architecture). Read it as: the Databricks **control plane** (web app, job scheduler, Unity Catalog services) runs in Databricks' account; the **compute plane** — either serverless (in Databricks' account) or classic (in your VPC) — does the processing; and your data lives in **your** object storage. Detailed in [`architecture-control-and-compute-plane.md`](../01-databricks-fundamentals/platform/architecture-control-and-compute-plane.md).*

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

### Figure 3 — The whole platform on one page — Data Intelligence Platform reference architecture (AWS)

![Databricks Data Intelligence Platform reference architecture on AWS: sources, ingest, transform, query/process, serve, analyse, integrate](../diagrams/assets/databricks-reference-architecture-aws.png)

*Source: [Databricks docs — Reference architecture (AWS)](https://docs.databricks.com/aws/en/lakehouse-architecture/reference). Local copy in this repo: [`diagrams/assets/databricks-reference-architecture-aws.png`](../diagrams/assets/databricks-reference-architecture-aws.png); official image: [link](https://docs.databricks.com/aws/en/assets/images/ref-arch-overview-aws-ac9ab19c5534d2f74eea7e38734be4cb.png).*

**How to read it, step by step**

1. **Read the grey header strip left → right.** It is the life of data: **Sources → Ingest → Transform → Query/Process → Serve → Analyse**, plus an **Integrate** column on the far right for things outside Databricks (identity provider, enterprise catalog, AI services, external orchestrator). Every box sits under the stage it serves.
2. **Left edge — Sources.** Files/logs (semi-structured), sensors and IoT (unstructured), RDBMS/data warehouses (structured), business apps (SaaS such as Salesforce/Workday), and media. The three left-side labels tell you *how* data arrives: **ETL** (copied in), **Federation** (queried where it lives — AWS Glue, Amazon Redshift) and **Sharing** (Marketplace listings and data shares received from others).
3. **The big dark box is the Data Intelligence Platform** (green-outlined boxes = Databricks products; grey/outlined = third-party or AWS). Top band: **Orchestration, CI/CD, MLOps and DataOps** — Lakeflow Jobs, MLflow, Asset Bundles (now *Declarative Automation Bundles*), SDKs, Terraform provider. This is the "how work is scheduled and deployed" layer (Associate §4–5, Professional §8).
4. **Batch and Streaming ingest** sits inside the platform: **Lakeflow Connect** (managed connectors for SaaS apps and databases) and **Auto Loader** (incremental file ingestion from cloud storage). Just below, *outside* the platform, are AWS-native ingest tools (Amazon AppFlow, AWS DMS, AWS IoT Core, Amazon Kinesis) that land data in S3 or a stream for Databricks to pick up.
5. **Middle row — processing engines.** *Data Engineering and Processing* = **Pipelines** (Lakeflow Spark Declarative Pipelines) and **Spark / Photon**. *Data Warehousing* = **Databricks SQL**, **AI Functions** (call LLMs from SQL), and connectors/APIs. *Data Science/AI* (Mosaic AI) = feature engineering, traditional ML, Agent Bricks, vector search, model serving, AI Gateway.
6. **Data Intelligence** row: the AI **Assistant**, **Predictive Optimization** (Databricks automatically runs OPTIMIZE/VACUUM/ANALYZE on Unity Catalog managed tables) and **Predictive I/O** (smarter reads/writes in Photon). **Operational DB = Lakebase** (managed Postgres for apps). **Applications = Databricks Apps**.
7. **Governance band — Unity Catalog** stretches under everything: Federation, Access Control, Catalog and Lineage, Data and AI Assets, Business Semantics (metric views), Quality Monitoring. Because it is *under* every engine, one set of permissions and one lineage graph applies whether you use SQL, Python, pipelines or ML.
8. **Data Management** at the bottom: data is stored as **Delta Lake** (or **Iceberg**) tables organized as **bronze → silver → gold** (medallion), physically in **Amazon S3** (the *Storage* label). **Collaboration** = Delta Sharing (now **OpenSharing**), Marketplace, Clean Rooms.
9. **Right side — Serve/Analyse.** AI/BI **Dashboards** and **Genie** (ask questions in natural language) inside Databricks; outside it, operational DBs (Amazon RDS, DynamoDB), BI tools (Amazon QuickSight), business/AI apps, and **sharing partners** (a data consumer receiving an OpenSharing share — the little sharing icon on the arrow).

**What it means for you:** Databricks is not one tool — it is a stack where **every workload (ETL, streaming, SQL, BI, ML, apps) reads and writes the same open-format tables in your own S3**, governed by **one** catalog (Unity Catalog). That is the meaning of *lakehouse*: no copy of the data into a separate warehouse, no separate permission system per tool. When the exam asks which product fits a need, find the need's column in this picture and pick the Databricks box in it.

**Exam angle:** Associate §1.1 (core components, Delta Lake, Unity Catalog) and nearly every "which tool" question: Lakeflow Connect = SaaS/DB connectors; Auto Loader = files in cloud storage; Pipelines = declarative ETL; Jobs = orchestration; DABs = CI/CD; Unity Catalog = governance; OpenSharing = sharing across orgs; Federation = query external systems without copying.
<!-- visuals:end -->

## Key Concepts — what a table format adds over plain files

| Problem with plain Parquet folders | What a table format (Delta/Iceberg) adds |
|---|---|
| A job fails half-way → readers see partial output | **Atomic commits** — all-or-nothing |
| Two writers overwrite each other | **Concurrency control** (optimistic) |
| Someone writes a string into an int column | **Schema enforcement** |
| "What did this table look like last Tuesday?" | **Time travel** / version history |
| Updating one row means rewriting folders by hand | **UPDATE / DELETE / MERGE** |
| Listing millions of files to plan a query | **File list + statistics in metadata** → data skipping |
| Can't tell what changed | **Change Data Feed / row-level changes** |

### ACID in one minute

| Letter | Meaning | Lakehouse example |
|---|---|---|
| **A**tomicity | All of a write happens, or none | A failed `MERGE` leaves the table at the previous version |
| **C**onsistency | Data always obeys the rules | Schema enforcement and `CHECK` constraints reject bad writes |
| **I**solation | Concurrent operations don't see each other's partial work | Readers read a snapshot version while a writer commits a new one |
| **D**urability | Once committed, it stays | Commit is a file in durable object storage |

### Delta Lake vs Iceberg vs Hudi

| | Delta Lake | Apache Iceberg | Apache Hudi |
|---|---|---|---|
| Origin | Databricks (Linux Foundation) | Netflix (Apache) | Uber (Apache) |
| Metadata | `_delta_log/` JSON commits + Parquet checkpoints | Metadata JSON → manifest lists → manifests | Timeline in `.hoodie/` |
| Databricks support | Default, deepest integration | Managed & foreign Iceberg tables in Unity Catalog; **UniForm** lets Delta tables be read as Iceberg | Read via UniForm historically |
| Exam relevance | Core everywhere | Professional 2.1/2.2/9.1 (Delta **or** Iceberg targets) | Not tested |

## Use Cases — when each architecture fits

| Situation | Best fit |
|---|---|
| Small company, only SQL dashboards on structured data | Warehouse *or* a lakehouse SQL warehouse — either works |
| Petabytes of logs, images, ML training data, plus BI | **Lakehouse** |
| Must avoid vendor lock-in, multiple engines reading the same data | **Lakehouse with open format** |
| Archive of raw files nobody queries yet | Lake storage (it becomes bronze when you need it) |

## When NOT to use a lakehouse (alternatives)

- **Operational/transactional app database** (thousands of single-row updates per second for a
  web app) — use an OLTP database (Postgres, or Databricks **Lakebase**, a managed Postgres), not
  a Delta table.
- **Sub-millisecond key lookups** — use a key-value store or a serving layer.

## Why It's Important

- **Real world:** the lakehouse is the reason Databricks exists; every feature in this repo is
  part of making open files behave like a governed warehouse.
- **Exam:** Associate 1.1 explicitly tests "core components of the platform: architecture,
  Delta Lake, and Unity Catalog". Expect questions like "which component provides ACID
  transactions?" (Delta Lake) vs "which provides centralized access control and lineage?"
  (Unity Catalog).

## Hands-on Lab

Create a Delta table, run three `INSERT`s, then `DESCRIBE HISTORY` it and `SELECT ... VERSION AS
OF 1`. Then look at the files: `LIST` the table location (or inspect `DESCRIBE DETAIL`) and notice
the `_delta_log` folder of numbered JSON commits. Steps in
[`../labs/README.md`](../labs/README.md).

## Exam Tips

- "ACID transactions on cloud object storage" → **Delta Lake**.
- "Centralized governance, fine-grained access, lineage, audit across workspaces" → **Unity
  Catalog**.
- "Open format, avoid lock-in, other engines can read it" → Delta/Parquet (+ **UniForm** for
  Iceberg readers).
- "One copy of data for BI and ML" → lakehouse (vs two-tier lake + warehouse).

## Related Terms

[File formats](02-data-storage-and-file-formats.md) ·
[Delta Lake core](../01-databricks-fundamentals/delta-lake/delta-lake-core.md) ·
[Unity Catalog object model](../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md) ·
[Data Intelligence Platform](../01-databricks-fundamentals/platform/lakehouse-and-data-intelligence-platform.md)
