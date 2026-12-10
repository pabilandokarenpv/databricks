# Databricks Certified Data Engineer Associate

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **Lakeflow Jobs** | Databricks' orchestrator (formerly Workflows): runs tasks on a schedule or trigger, in dependency order, with retries and alerts. | Automating production pipelines. |
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Lakeflow Connect** | Managed connectors that ingest from SaaS apps (Salesforce, Workday…) and databases (SQL Server, Postgres…). | No-code/low-code ingestion with incremental loads handled for you. |
| **Auto Loader** | Databricks' incremental file ingester (`cloudFiles` source): finds and loads only new files from cloud storage. | Ingesting landing-zone files reliably at any scale, with schema inference and evolution. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
<!-- terms:end -->

## Exam Overview

| | |
|---|---|
| Who it's for | Data engineers with ~6 months of hands-on Databricks experience performing foundational data engineering tasks on the Data Intelligence Platform |
| Questions | **45 scored** multiple-choice (up to 10 additional **unscored** items may appear; they're not identified) |
| Time | **90 minutes** (extra time for unscored items is already included) |
| Format | Multiple choice (single best answer) |
| Passing score | Not published in the current guide (historically ~70%); aim for **80%+** on this repo's mocks |
| Cost | **USD 200** + applicable taxes |
| Delivery | Online proctored or test center (Kryterion/Webassessor) |
| Languages | English, Japanese, Brazilian Portuguese, Korean |
| Test aides | None allowed |
| Prerequisites | None required; related training highly recommended |
| Valid for | **2 years** — recertify via the **Associate Renewal Exam** (25 questions, 60 min) or the current full exam |
| Exam version covered | Exam published **May 4, 2026**, exam guide updated **Aug 6, 2026** (CertSafari lists the guide dated Oct 9, 2026 — same outline) |
| Official guide | <https://www.databricks.com/learn/certification/data-engineer-associate> |

> Always re-check the official exam guide two weeks before your exam date — Databricks updates
> outlines and product names frequently. This folder targets the **current** outline below.

## What This Certification Actually Tests

The Associate exam asks: **can you build and run a reliable, governed, incremental pipeline on
Databricks using the right built-in feature for each step?** Every question is a scenario that
names a requirement — "only new files", "least operational overhead", "must restrict by group",
"same code in dev and prod" — and offers options where several *work* but only one is the
idiomatic Databricks answer. The skill is mapping requirement keywords to features:

```mermaid
flowchart LR
    R1["'new files only' / 'schema drift'"] --> F1[Auto Loader]
    R2["'SQL-only, idempotent, re-runnable'"] --> F2[COPY INTO]
    R3["'SaaS / database source, no code'"] --> F3[Lakeflow Connect managed connector]
    R4["'aggregate read by dashboards'"] --> F4[Materialized view]
    R5["'run when files arrive'"] --> F5[File arrival trigger]
    R6["'same code, dev vs prod catalog'"] --> F6[Bundle variables + targets]
    R7["'max task ≫ median'"] --> F7[Data skew]
    R8["'mask column for non-members'"] --> F8[Column mask / ABAC]
```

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

### Figure 2 — Reference flow — batch ingestion and ETL

![Batch ETL reference architecture on Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-batch-e6006665ff04c22ec9c4a4248da33805.png)

*Source: [Databricks docs — lakehouse-architecture/reference#batch-ingestion-and-etl](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#batch-ingestion-and-etl)*

**How to read it, step by step**

1. **Source adapters** (AWS tools, partner tools, or app exports) copy files into **cloud object storage** (an S3 bucket / Unity Catalog volume). This is the *landing zone*.
2. **Auto Loader** watches that location and ingests **only new files** each run (it remembers which files it has already processed in a *checkpoint*).
3. **Lakeflow Spark Declarative Pipelines** transform the data through the medallion layers — bronze (raw copy) → silver (cleaned, de-duplicated, joined) → gold (business aggregates) — with **expectations** (data-quality rules) on the way.
4. **Lakeflow Jobs** schedules and orchestrates the whole thing (run every hour, retry on failure, alert on error).
5. **Unity Catalog** governs every table produced; results are served to Databricks SQL, dashboards, or ML.

**What it means for you:** This is the default "files arrive → clean tables come out" design that most exam scenarios describe. Each product has one job: Auto Loader = *find new files*, Pipelines = *transform declaratively*, Jobs = *when and in what order*.

**Exam angle:** Associate §2.1–2.3, §3, §4: match each verb in the question to the box — *incrementally ingest new files* → Auto Loader; *declarative transformations with quality checks* → Pipelines; *schedule / dependencies / retries* → Lakeflow Jobs.
<!-- visuals:end -->

## Sections & Weights

| # | Section | Weight | ≈ Questions (of 45) | Folder |
|---|---|---|---|---|
| 1 | Databricks Intelligence Platform | **6%** | 3 | [`domain-1-databricks-intelligence-platform/`](domain-1-databricks-intelligence-platform) |
| 2 | Data Ingestion and Loading | **21%** | 9 | [`domain-2-data-ingestion-and-loading/`](domain-2-data-ingestion-and-loading) |
| 3 | Data Transformation and Modeling | **22%** | 10 | [`domain-3-data-transformation-and-modeling/`](domain-3-data-transformation-and-modeling) |
| 4 | Working with Lakeflow Jobs | **16%** | 7 | [`domain-4-working-with-lakeflow-jobs/`](domain-4-working-with-lakeflow-jobs) |
| 5 | Implementing CI/CD | **10%** | 5 | [`domain-5-implementing-ci-cd/`](domain-5-implementing-ci-cd) |
| 6 | Troubleshooting, Monitoring, and Optimization | **10%** | 4 | [`domain-6-troubleshooting-monitoring-optimization/`](domain-6-troubleshooting-monitoring-optimization) |
| 7 | Governance and Security | **15%** | 7 | [`domain-7-governance-and-security/`](domain-7-governance-and-security) |

```mermaid
pie showData
    title Associate — section weights (%)
    "1 Platform" : 6
    "2 Ingestion & Loading" : 21
    "3 Transformation & Modeling" : 22
    "4 Lakeflow Jobs" : 16
    "5 CI/CD" : 10
    "6 Troubleshooting & Optimization" : 10
    "7 Governance & Security" : 15
```

## Full exam outline (objective → where it's taught)

### Section 1: Databricks Intelligence Platform (6%)
- **1.1** Core components: architecture, Delta Lake, Unity Catalog → [Domain 1](domain-1-databricks-intelligence-platform/README.md)
- **1.2** Compute services: characteristics, limitations, cost models; choose by workload → [Domain 1](domain-1-databricks-intelligence-platform/README.md)

### Section 2: Data Ingestion and Loading (21%)
- **2.1** Batch, streaming, incremental patterns; local files, Lakeflow Connect standard & managed connectors
- **2.2** `COPY INTO` incremental loads into UC tables
- **2.3** Auto Loader in batch modes (directory listing / file notification) with schema enforcement & evolution
- **2.4** Configure Lakeflow Connect for enterprise sources
- **2.5** JDBC/ODBC/REST in notebooks → cloud storage or UC tables, orchestrated by Lakeflow Jobs
- **2.6** Choose among Auto Loader, Lakeflow Connect (standard/managed), partner connectors, others
- **2.7** Ingest semi-structured/unstructured (JSON, nested) via Lakeflow Connect/managed connectors
→ [Domain 2](domain-2-data-ingestion-and-loading/README.md)

### Section 3: Data Transformation and Modeling (22%)
- **3.1** Clean bronze → silver (nulls, types) with PySpark/SQL
- **3.2** Inner, left, broadcast, multi-key, cross joins; union, union all
- **3.3** Add/drop/split/rename columns, filter rows, explode arrays
- **3.4** Deduplicate; count, approx count distinct, mean/summary
- **3.5** Tuning: shuffle partitions, default parallelism, executor/driver memory, broadcast threshold; re-measure
- **3.6** Gold objects in UC: materialized views, views, streaming tables, BI tables
- **3.7** Data quality checks and validation rules for silver/gold
→ [Domain 3](domain-3-data-transformation-and-modeling/README.md)

### Section 4: Working with Lakeflow Jobs (16%)
- **4.1** Control flow: retries, conditional tasks (branching, looping)
- **4.2** Task types (notebook, SQL query, dashboard, pipeline) and DAG dependencies
- **4.3** Schedules and trigger types: scheduled, file arrival, table update
- **4.4** Time-based vs data-driven triggers
→ [Domain 4](domain-4-working-with-lakeflow-jobs/README.md)

### Section 5: Implementing CI/CD (10%)
- **5.1** Git folders: branch, switch, commit, push, pull requests
- **5.2** Bundle variables & overrides across dev/test/prod
- **5.3** Deploy bundles to package/promote jobs, pipelines, assets
- **5.4** Databricks CLI to validate, deploy, manage bundles & assets
→ [Domain 5](domain-5-implementing-ci-cd/README.md)

### Section 6: Troubleshooting, Monitoring, and Optimization (10%)
- **6.1** Run-history trends vs baselines
- **6.2** Jobs UI: statuses, task graph upstream blockers, run times, failure rates
- **6.3** Spark UI: skew, shuffle, spill
- **6.4** Liquid clustering & predictive optimization
- **6.5** Cluster startup failures, library conflicts, OOM
→ [Domain 6](domain-6-troubleshooting-monitoring-optimization/README.md)

### Section 7: Governance and Security (15%)
- **7.1** Managed vs external tables: create, modify, delete, convert
- **7.2** GRANT, REVOKE, DENY for users, groups, service principals at the right level
- **7.3** Column masking & row-level security by group
- **7.4** UC ABAC policies for row filtering & column masking
→ [Domain 7](domain-7-governance-and-security/README.md)

## How the sections relate

```mermaid
flowchart LR
    D1["1 Platform<br/>(where things run)"] --> D2["2 Ingest<br/>(bronze)"] --> D3["3 Transform & model<br/>(silver/gold)"]
    D3 --> D4["4 Orchestrate<br/>(Lakeflow Jobs)"]
    D5["5 CI/CD<br/>(how code gets to prod)"] --> D4
    D4 --> D6["6 Monitor, troubleshoot,<br/>optimize"]
    D7["7 Governance & security<br/>(applies to every table)"] -.-> D2 & D3 & D4
```

Sections 2 + 3 + 4 = **59%** of the exam — the pipeline itself. Section 7 cuts across everything:
a transformation question may still hinge on "the service principal needs MODIFY".

## Recommended preparation (official)

- Instructor-led: **Data Engineering with Databricks**
- Self-paced (Databricks Academy): Data Ingestion with Lakeflow Connect · Deploy Workloads with
  Lakeflow Jobs · DevOps Essentials for Data Engineering · Build Data Pipelines with Apache Spark
  Declarative Pipelines · Getting started with Governance
- Hands-on: **Databricks Free Edition** (<https://www.databricks.com/learn/free-edition>) —
  every lab in this folder runs on it unless noted.

## Practice resources in this folder

| Resource | What | When |
|---|---|---|
| [`practice-questions/`](practice-questions/index.md) | 45 domain-split questions, answer + explanation under each | While studying each domain |
| [`exam-bank/`](exam-bank/README.md) | 3 study-mode banks × 45 Q (135), inline explanations of every option, diagrams | After all domains, drilling |
| [`practice-questions/full-exams/`](practice-questions/full-exams/index.md) | 2 timed, blind mock exams × 45 Q with separate answer keys | Final readiness (90 min each) |
| [`COMPLETE-STUDY-GUIDE.md`](COMPLETE-STUDY-GUIDE.md) | Everything for this cert in one file | Read-through & flip reference |
| [`topics-covered-in-this-exam.md`](topics-covered-in-this-exam.md) | Checklist of every feature/term by section | Gap check before booking |

**Total: 270 practice questions** for this cert.

## Exam-day tactics

- 90 minutes / 45 questions = **2 minutes each**; flag and move on after 2½ minutes.
- Read the **last sentence first** (what is being asked), then the scenario for the deciding
  keyword ("least overhead", "incrementally", "only members of", "without code changes").
- Eliminate options using **legacy patterns** (DBFS mounts, all-purpose clusters for scheduled jobs,
  manual file tracking, copy-pasted code per environment, granting to individual users).
- When two answers work, prefer the **managed, declarative, governed** one.
