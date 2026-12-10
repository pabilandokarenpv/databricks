# The Databricks Data Intelligence Platform — What's in the Box

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Section 1.1 · [Professional](../../certifications/data-engineer-professional/README.md) (assumed everywhere)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Lakehouse** | Data-lake storage + warehouse reliability (via Delta Lake) + one governance layer (Unity Catalog). | One copy of data serving BI, data engineering and AI together. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Photon** | Databricks' fast query engine written in C++ that runs SQL and DataFrame work. | Makes queries several times faster; usually lowers total cost even though its DBU rate is higher. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Databricks SQL** | Databricks' data-warehouse experience: SQL editor, warehouses, dashboards, alerts. | Analytics and BI directly on lakehouse tables. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Genie** | Ask-in-plain-English interface that writes SQL against curated tables. | Self-service answers for non-SQL users. |
| **OpenSharing (Delta Sharing)** | An open protocol for sharing live tables with other organizations without copying them. | Partners read current data directly; you can revoke access any time. |
| **Clean room** | A secure space where organizations run approved analysis on combined data without seeing each other's raw rows. | Privacy-safe collaboration (e.g. ad measurement). |
| **Predictive optimization** | Databricks automatically running OPTIMIZE, VACUUM and statistics collection on Unity Catalog managed tables. | No maintenance jobs to schedule; tables stay fast and cheap. |
<!-- terms:end -->

## Definition

The **Databricks Data Intelligence Platform** is Databricks' name for its whole product: a
**lakehouse** (open Delta/Iceberg tables in your cloud storage) governed by **Unity Catalog**,
processed by **Spark/Photon-based compute**, with built-in tools for ingestion (**Lakeflow
Connect**), pipelines (**Lakeflow Spark Declarative Pipelines**), orchestration (**Lakeflow
Jobs**), SQL analytics (**Databricks SQL**, AI/BI dashboards and Genie), ML and AI (**Mosaic AI**,
MLflow, model serving, agents), an operational Postgres database (**Lakebase**), and data
sharing (**OpenSharing**, Marketplace, Clean Rooms). "Intelligence" refers to AI applied to the
platform itself — e.g. predictive optimization, AI-generated documentation, natural-language
query.

## Plain-English Analogy

A **modern airport**. The runways and terminals are the lakehouse storage (Delta Lake). Air
traffic control and passport checks are Unity Catalog — one authority deciding who goes where.
Airlines are the workloads (BI, ETL, streaming, ML), all sharing the same infrastructure instead
of each building its own airport.

## Purpose

Before platforms like this, companies stitched together a dozen tools: one for ingestion, one for
the warehouse, one for orchestration, one for ML, each with its own copy of data and its own
permissions. The platform's thesis: **one copy of data, one governance layer, many workloads**.

## How It Works — the layer cake

```mermaid
flowchart TB
    subgraph Apps["Workloads"]
        direction LR
        A1["Lakeflow<br/>Connect · Pipelines · Jobs<br/>(data engineering)"]
        A2["Databricks SQL<br/>AI/BI dashboards · Genie"]
        A3["Mosaic AI<br/>MLflow · serving · agents"]
        A4["Lakebase<br/>(OLTP Postgres)"]
        A5["OpenSharing · Marketplace<br/>Clean Rooms"]
    end
    subgraph Intel["Data intelligence engine"]
        I1["Understands your data's semantics & usage:<br/>predictive optimization, AI docs, NL query"]
    end
    subgraph Gov["Unity Catalog — unified governance"]
        G1["Access control · lineage · audit · discovery · tags · quality monitoring"]
    end
    subgraph Store["Open storage"]
        S1[("Delta Lake / Iceberg tables + volumes<br/>in your cloud object storage")]
    end
    Compute["Compute: serverless · classic clusters · SQL warehouses<br/>(Spark + Photon)"]
    Apps --> Intel --> Gov --> Store
    Compute --- Apps
```

Read bottom-up:

1. **Open storage** — tables (Delta by default) and **volumes** (governed folders for any files)
   in cloud object storage.
2. **Unity Catalog** — every table, volume, model, and function is registered here with a
   three-level name `catalog.schema.object`; every access is checked and audited here.
3. **Data intelligence engine** — uses metadata and usage to automate tuning (e.g. **predictive
   optimization** runs `OPTIMIZE`/`VACUUM` for managed tables automatically) and to power
   natural-language features.
4. **Workloads** — all run on the same compute engines and read the same governed tables.

![Databricks object hierarchy: account → workspaces; Unity Catalog metastore → catalogs → schemas → tables, views, volumes, functions, models](https://docs.databricks.com/aws/en/assets/images/object-hierarchy-966dee8fa239626134ed6b7278beab2c.png)

*Source: [Databricks docs — High-level architecture](https://docs.databricks.com/aws/en/getting-started/high-level-architecture). The diagram shows two hierarchies to keep separate in your head: the **account** (billing/identity, one per company) contains **workspaces** (where people work); independently, a **Unity Catalog metastore** (one per region) contains **catalogs → schemas → data objects**. Several workspaces in the same region attach to the same metastore — which is why governance is consistent across workspaces.*

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — The whole platform on one page — Data Intelligence Platform reference architecture (AWS)

![Databricks Data Intelligence Platform reference architecture on AWS: sources, ingest, transform, query/process, serve, analyse, integrate](../../diagrams/assets/databricks-reference-architecture-aws.png)

*Source: [Databricks docs — Reference architecture (AWS)](https://docs.databricks.com/aws/en/lakehouse-architecture/reference). Local copy in this repo: [`diagrams/assets/databricks-reference-architecture-aws.png`](../../diagrams/assets/databricks-reference-architecture-aws.png); official image: [link](https://docs.databricks.com/aws/en/assets/images/ref-arch-overview-aws-ac9ab19c5534d2f74eea7e38734be4cb.png).*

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

### Figure 3 — What a lakehouse is — Delta tables + Unity Catalog on cloud storage

![A diagram of the lakehouse architecture using Unity Catalog and delta tables](https://docs.databricks.com/aws/en/assets/images/lakehouse-diagram-865ba5c041f60df99ff6bee1ebaad26d.png)

*Source: [Databricks docs — lakehouse](https://docs.databricks.com/aws/en/lakehouse/)*

**How to read it, step by step**

1. **Bottom: cloud object storage** — cheap, durable, unlimited (S3). This is the *data lake* part.
2. **Delta Lake tables** on top of the files add warehouse features: ACID transactions, schema enforcement, time travel, MERGE/UPDATE/DELETE.
3. **Unity Catalog** above that governs every table, view, volume, function and model — permissions, lineage, audit, discovery.
4. **Top: workloads** — ETL, streaming, SQL/BI, data science/ML — all reading the *same* tables.

**What it means for you:** A lakehouse = *lake storage* + *warehouse reliability* + *one governance layer*. You stop keeping two copies of data (one in a lake for ML, one in a warehouse for BI).

**Exam angle:** Associate §1.1: the answer to *"benefit of a lakehouse"* is one copy of data in open formats serving BI **and** AI with unified governance.

### Figure 4 — Reference flow — business apps with Databricks Apps and Lakebase

![Business Apps for Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-apps-ca7dc3f20457a43b16da0fbfef855f9a.png)

*Source: [Databricks docs — lakehouse-architecture/reference#business-apps](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#business-apps)*

**How to read it, step by step**

1. **Databricks Apps** host web apps (Streamlit, Dash, React…) on serverless compute, authenticated with workspace identity.
2. **Lakebase** is a managed Postgres (OLTP — many small, fast reads/writes) database; tables can be **synced** from Delta tables so apps get low-latency lookups.
3. Apps write back to Lakebase; that data can flow back into the lakehouse for analytics.

**What it means for you:** Lakehouse tables are great for analytics (big scans) but not for per-click app lookups; Lakebase fills that gap without leaving the platform.

**Exam angle:** Context: know that Lakebase = operational (OLTP) Postgres, not a replacement for Delta tables.
<!-- visuals:end -->

## Key Concepts / Components — the product name map

| Component | What it does | Formerly / also known as | Exam section |
|---|---|---|---|
| **Delta Lake** | ACID table format on Parquet | — | Assoc 1.1, everywhere |
| **Unity Catalog (UC)** | Governance, catalog, lineage, audit | Hive metastore (legacy, per-workspace) | Assoc 1.1, 7 · Pro 6, 7 |
| **Lakeflow Connect** | Managed and standard ingestion connectors (SaaS, databases, files) | Arcion-based CDC, partner connectors | Assoc 2 · Pro 2.3 |
| **Lakeflow Spark Declarative Pipelines** (SDP, "Lakeflow pipelines") | Declarative ETL with streaming tables, MVs, expectations, AUTO CDC | **Delta Live Tables (DLT)** | Assoc 3.6 · Pro 1, 3.4 |
| **Lakeflow Jobs** | Orchestration (tasks, DAGs, triggers, control flow) | **Databricks Workflows / Jobs** | Assoc 4 · Pro 1.5, 1.9, 8.2 |
| **Auto Loader** | Incremental file ingestion (`cloudFiles`) | — | Assoc 2.3 · Pro 1.4 |
| **Databricks SQL** | SQL warehouses, queries, dashboards, alerts | DBSQL, SQL Analytics | Assoc 1.2 |
| **AI/BI** | Dashboards + **Genie** (natural-language analytics) | Lakeview dashboards; Genie spaces → **Genie Agents** | awareness |
| **Photon** | Vectorized C++ query engine | — | Assoc 1.2 |
| **Serverless compute** | Databricks-managed compute for notebooks, jobs, pipelines, SQL | — | Assoc 1.2 · Pro 1.10 |
| **Git folders** | Git integration in the workspace | **Repos** | Assoc 5.1 · Pro 8.4 |
| **Declarative Automation Bundles** | IaC/CI-CD packaging of jobs, pipelines, etc. | **Databricks Asset Bundles (DABs)** | Assoc 5.2–5.4 · Pro 1.1, 8.3 |
| **OpenSharing** | Open protocol to share data/AI assets across orgs and platforms | **Delta Sharing** | Pro 2.4 |
| **Lakehouse Federation** | Query external databases in place, governed by UC | Query federation | Pro 2.5 |
| **Clean Rooms** | Privacy-safe joint analysis with partners | — | Pro 2.4 |
| **System tables** | Operational data (billing, audit, jobs, lineage) as tables in `system` catalog | — | Pro 4.1 |
| **Lakebase** | Managed Postgres (OLTP) integrated with the lakehouse | — | awareness |
| **Mosaic AI / MLflow** | ML lifecycle, model serving, agents, AI functions | — | Pro 3.3 (AI functions) |

## Use Cases — how a data engineer uses the platform end to end

```mermaid
flowchart LR
    SF[Salesforce] -->|Lakeflow Connect<br/>managed connector| BR[(bronze)]
    PG[(Postgres CDC)] -->|Lakeflow Connect| BR
    S3[[Files in S3]] -->|Auto Loader| BR
    BR -->|Declarative pipeline:<br/>expectations, AUTO CDC| SV[(silver)]
    SV -->|materialized views,<br/>metric views| GD[(gold)]
    GD --> DASH[AI/BI dashboard]
    GD --> GEN[Genie]
    GD --> ML[ML features]
    GD -->|OpenSharing| PARTNER[Partner]
    JOBS[Lakeflow Jobs<br/>orchestrates all] -.-> BR & SV & GD
    UC[Unity Catalog<br/>governs all] -.-> BR & SV & GD
```

## When NOT to use (or what's outside the platform)

- Transactional app backends → **Lakebase** (Postgres) or an external OLTP DB, not Delta tables.
- Heavy custom streaming apps with millisecond SLAs → dedicated stream processors may fit better
  (though Structured Streaming's real-time mode narrows the gap).

## Why It's Important

- **Exam:** Associate Section 1 (6%) is small but foundational; product-name confusion (DLT vs
  pipelines vs jobs, Repos vs Git folders, DABs vs bundles) costs points everywhere else.

## Pricing / Cost Model (summary)

Everything is billed in **DBUs** per second, at rates depending on the product (jobs, all-purpose,
SQL, serverless, pipelines edition/tier), plus cloud VM costs for classic compute. See
[`compute-options.md`](compute-options.md) and <https://www.databricks.com/product/pricing>.

## Hands-on Lab

Sign up for **Databricks Free Edition** (<https://www.databricks.com/learn/free-edition>), open
**Catalog Explorer**, browse `samples` and `system` catalogs, and identify: a catalog, a schema, a
table, a volume, and a function. Then open **Jobs & Pipelines** and **SQL Warehouses**. See
[`../../labs/README.md`](../../labs/README.md).

## Exam Tips

- Old names in answer options are not automatically wrong — but the exam uses **current** names.
  Map: DLT → Lakeflow Spark Declarative Pipelines; Workflows → Lakeflow Jobs; Repos → Git folders;
  DABs → Declarative Automation Bundles; APPLY CHANGES → AUTO CDC; Delta Sharing → OpenSharing.
- "ACID" → Delta Lake. "Governance/lineage/audit/fine-grained access" → Unity Catalog. "Fast
  vectorized execution" → Photon.

## Related Terms

[Architecture](architecture-control-and-compute-plane.md) · [Compute](compute-options.md) ·
[Workspace & notebooks](workspace-notebooks-and-volumes.md) · [Databricks SQL](databricks-sql.md) ·
[Lakehouse concept](../../00-foundations/03-warehouse-lake-lakehouse.md)
