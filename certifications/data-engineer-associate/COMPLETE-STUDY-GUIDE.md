# Databricks Certified Data Engineer Associate — Complete Study Guide

> **One file, every section, every feature.** This merges the cert overview, each section guide, and the knowledge-base docs that teach it (definitions, analogies, explained diagrams, code, use cases, when-not-to-use, exam tips) in exam-outline order. Regenerate with `python3 cache_gen/gen_docs.py`.

> Docs shared by several sections appear once — at the first section that uses them — and later sections link back to them.

## Table of Contents

- [Part 0 — Exam overview](#part-0--exam-overview)
- [Part 1 — Section 1: Databricks Intelligence Platform (6%)](#part-1--section-1-databricks-intelligence-platform-6)
- [Part 2 — Section 2: Data Ingestion and Loading (21%)](#part-2--section-2-data-ingestion-and-loading-21)
- [Part 3 — Section 3: Data Transformation and Modeling (22%)](#part-3--section-3-data-transformation-and-modeling-22)
- [Part 4 — Section 4: Working with Lakeflow Jobs (16%)](#part-4--section-4-working-with-lakeflow-jobs-16)
- [Part 5 — Section 5: Implementing CI/CD (10%)](#part-5--section-5-implementing-cicd-10)
- [Part 6 — Section 6: Troubleshooting, Monitoring, and Optimization (10%)](#part-6--section-6-troubleshooting-monitoring-and-optimization-10)
- [Part 7 — Section 7: Governance and Security (15%)](#part-7--section-7-governance-and-security-15)
- [Final exam-readiness checklist](#final-exam-readiness-checklist)

---

# Part 0 — Exam overview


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

### Exam Overview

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

### What This Certification Actually Tests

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
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — The whole platform on one page — Data Intelligence Platform reference architecture (AWS)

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

#### Figure 2 — Reference flow — batch ingestion and ETL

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

### Sections & Weights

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

### Full exam outline (objective → where it's taught)

#### Section 1: Databricks Intelligence Platform (6%)
- **1.1** Core components: architecture, Delta Lake, Unity Catalog → [Domain 1](domain-1-databricks-intelligence-platform/README.md)
- **1.2** Compute services: characteristics, limitations, cost models; choose by workload → [Domain 1](domain-1-databricks-intelligence-platform/README.md)

#### Section 2: Data Ingestion and Loading (21%)
- **2.1** Batch, streaming, incremental patterns; local files, Lakeflow Connect standard & managed connectors
- **2.2** `COPY INTO` incremental loads into UC tables
- **2.3** Auto Loader in batch modes (directory listing / file notification) with schema enforcement & evolution
- **2.4** Configure Lakeflow Connect for enterprise sources
- **2.5** JDBC/ODBC/REST in notebooks → cloud storage or UC tables, orchestrated by Lakeflow Jobs
- **2.6** Choose among Auto Loader, Lakeflow Connect (standard/managed), partner connectors, others
- **2.7** Ingest semi-structured/unstructured (JSON, nested) via Lakeflow Connect/managed connectors
→ [Domain 2](domain-2-data-ingestion-and-loading/README.md)

#### Section 3: Data Transformation and Modeling (22%)
- **3.1** Clean bronze → silver (nulls, types) with PySpark/SQL
- **3.2** Inner, left, broadcast, multi-key, cross joins; union, union all
- **3.3** Add/drop/split/rename columns, filter rows, explode arrays
- **3.4** Deduplicate; count, approx count distinct, mean/summary
- **3.5** Tuning: shuffle partitions, default parallelism, executor/driver memory, broadcast threshold; re-measure
- **3.6** Gold objects in UC: materialized views, views, streaming tables, BI tables
- **3.7** Data quality checks and validation rules for silver/gold
→ [Domain 3](domain-3-data-transformation-and-modeling/README.md)

#### Section 4: Working with Lakeflow Jobs (16%)
- **4.1** Control flow: retries, conditional tasks (branching, looping)
- **4.2** Task types (notebook, SQL query, dashboard, pipeline) and DAG dependencies
- **4.3** Schedules and trigger types: scheduled, file arrival, table update
- **4.4** Time-based vs data-driven triggers
→ [Domain 4](domain-4-working-with-lakeflow-jobs/README.md)

#### Section 5: Implementing CI/CD (10%)
- **5.1** Git folders: branch, switch, commit, push, pull requests
- **5.2** Bundle variables & overrides across dev/test/prod
- **5.3** Deploy bundles to package/promote jobs, pipelines, assets
- **5.4** Databricks CLI to validate, deploy, manage bundles & assets
→ [Domain 5](domain-5-implementing-ci-cd/README.md)

#### Section 6: Troubleshooting, Monitoring, and Optimization (10%)
- **6.1** Run-history trends vs baselines
- **6.2** Jobs UI: statuses, task graph upstream blockers, run times, failure rates
- **6.3** Spark UI: skew, shuffle, spill
- **6.4** Liquid clustering & predictive optimization
- **6.5** Cluster startup failures, library conflicts, OOM
→ [Domain 6](domain-6-troubleshooting-monitoring-optimization/README.md)

#### Section 7: Governance and Security (15%)
- **7.1** Managed vs external tables: create, modify, delete, convert
- **7.2** GRANT, REVOKE, DENY for users, groups, service principals at the right level
- **7.3** Column masking & row-level security by group
- **7.4** UC ABAC policies for row filtering & column masking
→ [Domain 7](domain-7-governance-and-security/README.md)

### How the sections relate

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

### Recommended preparation (official)

- Instructor-led: **Data Engineering with Databricks**
- Self-paced (Databricks Academy): Data Ingestion with Lakeflow Connect · Deploy Workloads with
  Lakeflow Jobs · DevOps Essentials for Data Engineering · Build Data Pipelines with Apache Spark
  Declarative Pipelines · Getting started with Governance
- Hands-on: **Databricks Free Edition** (<https://www.databricks.com/learn/free-edition>) —
  every lab in this folder runs on it unless noted.

### Practice resources in this folder

| Resource | What | When |
|---|---|---|
| [`practice-questions/`](practice-questions/index.md) | 45 domain-split questions, answer + explanation under each | While studying each domain |
| [`exam-bank/`](exam-bank/README.md) | 3 study-mode banks × 45 Q (135), inline explanations of every option, diagrams | After all domains, drilling |
| [`practice-questions/full-exams/`](practice-questions/full-exams/index.md) | 2 timed, blind mock exams × 45 Q with separate answer keys | Final readiness (90 min each) |
| [`COMPLETE-STUDY-GUIDE.md`](COMPLETE-STUDY-GUIDE.md) | Everything for this cert in one file | Read-through & flip reference |
| [`topics-covered-in-this-exam.md`](topics-covered-in-this-exam.md) | Checklist of every feature/term by section | Gap check before booking |

**Total: 270 practice questions** for this cert.

### Exam-day tactics

- 90 minutes / 45 questions = **2 minutes each**; flag and move on after 2½ minutes.
- Read the **last sentence first** (what is being asked), then the scenario for the deciding
  keyword ("least overhead", "incrementally", "only members of", "without code changes").
- Eliminate options using **legacy patterns** (DBFS mounts, all-purpose clusters for scheduled jobs,
  manual file tracking, copy-pasted code per environment, granting to individual users).
- When two answers work, prefer the **managed, declarative, governed** one.


---

# Part 1 — Section 1: Databricks Intelligence Platform (6%)

## Section guide


Small by weight (~3 questions), but every other section assumes it: if you mix up what Delta Lake
does versus what Unity Catalog does, or can't pick the right compute, you'll lose points in
ingestion, jobs, and governance questions too.

In plain terms this section asks: **"What are the building blocks of Databricks, and which compute
should run which workload?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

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

### Why this section is shaped the way it is

Databricks' pitch is "one platform, one copy of data, one governance layer, many workloads". The
exam checks that you can name the layer responsible for each capability (storage format vs
governance vs compute) and choose compute on **characteristics, limitations, and cost** — the three
words the guide uses. Wrong answers usually (a) attribute a capability to the wrong component
("Unity Catalog provides ACID transactions"), or (b) pick technically-working but wasteful compute
("run the nightly job on an all-purpose cluster").

### Plain-English analogies

- **Delta Lake is the ledger** — it makes files behave like a reliable database table (ACID, history).
- **Unity Catalog is the security desk and library index** — who can access what, where it came
  from, what it means.
- **The control plane is the airline HQ**; **the compute plane is the planes** — serverless planes are
  Databricks' fleet, classic planes fly from your own hangar (VPC).
- **All-purpose cluster = company car left running**; **jobs compute = taxi per trip**; **serverless =
  ride-hailing**; **SQL warehouse = shuttle bus for many short BI trips**.

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — What a lakehouse is — Delta tables + Unity Catalog on cloud storage

![A diagram of the lakehouse architecture using Unity Catalog and delta tables](https://docs.databricks.com/aws/en/assets/images/lakehouse-diagram-865ba5c041f60df99ff6bee1ebaad26d.png)

*Source: [Databricks docs — lakehouse](https://docs.databricks.com/aws/en/lakehouse/)*

**How to read it, step by step**

1. **Bottom: cloud object storage** — cheap, durable, unlimited (S3). This is the *data lake* part.
2. **Delta Lake tables** on top of the files add warehouse features: ACID transactions, schema enforcement, time travel, MERGE/UPDATE/DELETE.
3. **Unity Catalog** above that governs every table, view, volume, function and model — permissions, lineage, audit, discovery.
4. **Top: workloads** — ETL, streaming, SQL/BI, data science/ML — all reading the *same* tables.

**What it means for you:** A lakehouse = *lake storage* + *warehouse reliability* + *one governance layer*. You stop keeping two copies of data (one in a lake for ML, one in a warehouse for BI).

**Exam angle:** Associate §1.1: the answer to *"benefit of a lakehouse"* is one copy of data in open formats serving BI **and** AI with unified governance.

#### Figure 2 — The Data Intelligence Platform — layers at a glance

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

#### Figure 3 — Creating classic compute — the simple compute form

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

### Objective 1.1 — Core components: architecture, Delta Lake, Unity Catalog

| Concept | Doc |
|---|---|
| Data Intelligence Platform & product names | [`lakehouse-and-data-intelligence-platform.md`](../../01-databricks-fundamentals/platform/lakehouse-and-data-intelligence-platform.md) |
| Account, workspace, metastore; control vs compute plane; serverless vs classic | [`architecture-control-and-compute-plane.md`](../../01-databricks-fundamentals/platform/architecture-control-and-compute-plane.md) |
| Delta Lake: transaction log, ACID, time travel, schema enforcement | [`delta-lake-core.md`](../../01-databricks-fundamentals/delta-lake/delta-lake-core.md) |
| Unity Catalog: three-level namespace, securables, managed/external | [`object-model-and-securables.md`](../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md) |
| Lakehouse concept (foundation) | [`03-warehouse-lake-lakehouse.md`](../../00-foundations/03-warehouse-lake-lakehouse.md) |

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

### Objective 1.2 — Compute: characteristics, limitations, cost; choose by workload

Full reference: [`compute-options.md`](../../01-databricks-fundamentals/platform/compute-options.md) ·
[`databricks-sql.md`](../../01-databricks-fundamentals/platform/databricks-sql.md)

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

### Worked scenarios (exam-style reasoning)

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

### Common traps

| Trap | Reality |
|---|---|
| "Unity Catalog stores the data files" | UC governs; data sits in cloud storage as Delta/Parquet |
| "Photon is a separate product to install" | It's an engine option, on by default for SQL warehouses & serverless |
| "Serverless runs in my VPC" | Serverless compute plane is in **Databricks'** account |
| "Pools are free when idle" | No DBUs, but cloud VM cost for idle instances |
| "Bigger warehouse fixes concurrency" | Concurrency → more clusters (scaling); size → single-query speed |

### Must-know checklist

- [ ] Name what Delta Lake vs UC vs Photon vs Spark vs control plane do
- [ ] Explain one metastore per region shared by workspaces
- [ ] Choose compute for: nightly job, BI concurrency, interactive dev, custom init script
- [ ] Explain DBU-based cost and why jobs compute < all-purpose
- [ ] Standard vs Dedicated access mode

Labs: [`labs.md`](domain-1-databricks-intelligence-platform/labs.md) · Practice: [`../practice-questions/domain-1-questions.md`](practice-questions/domain-1-questions.md)


## The Databricks Data Intelligence Platform — What's in the Box

> **Appears in:** [Associate](README.md) Section 1.1 · [Professional](../data-engineer-professional/README.md) (assumed everywhere)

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

### Definition

The **Databricks Data Intelligence Platform** is Databricks' name for its whole product: a
**lakehouse** (open Delta/Iceberg tables in your cloud storage) governed by **Unity Catalog**,
processed by **Spark/Photon-based compute**, with built-in tools for ingestion (**Lakeflow
Connect**), pipelines (**Lakeflow Spark Declarative Pipelines**), orchestration (**Lakeflow
Jobs**), SQL analytics (**Databricks SQL**, AI/BI dashboards and Genie), ML and AI (**Mosaic AI**,
MLflow, model serving, agents), an operational Postgres database (**Lakebase**), and data
sharing (**OpenSharing**, Marketplace, Clean Rooms). "Intelligence" refers to AI applied to the
platform itself — e.g. predictive optimization, AI-generated documentation, natural-language
query.

### Plain-English Analogy

A **modern airport**. The runways and terminals are the lakehouse storage (Delta Lake). Air
traffic control and passport checks are Unity Catalog — one authority deciding who goes where.
Airlines are the workloads (BI, ETL, streaming, ML), all sharing the same infrastructure instead
of each building its own airport.

### Purpose

Before platforms like this, companies stitched together a dozen tools: one for ingestion, one for
the warehouse, one for orchestration, one for ML, each with its own copy of data and its own
permissions. The platform's thesis: **one copy of data, one governance layer, many workloads**.

### How It Works — the layer cake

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
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — The whole platform on one page — Data Intelligence Platform reference architecture (AWS)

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

#### Figure 2 — The Data Intelligence Platform — layers at a glance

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

#### Figure 3 — What a lakehouse is — Delta tables + Unity Catalog on cloud storage

![A diagram of the lakehouse architecture using Unity Catalog and delta tables](https://docs.databricks.com/aws/en/assets/images/lakehouse-diagram-865ba5c041f60df99ff6bee1ebaad26d.png)

*Source: [Databricks docs — lakehouse](https://docs.databricks.com/aws/en/lakehouse/)*

**How to read it, step by step**

1. **Bottom: cloud object storage** — cheap, durable, unlimited (S3). This is the *data lake* part.
2. **Delta Lake tables** on top of the files add warehouse features: ACID transactions, schema enforcement, time travel, MERGE/UPDATE/DELETE.
3. **Unity Catalog** above that governs every table, view, volume, function and model — permissions, lineage, audit, discovery.
4. **Top: workloads** — ETL, streaming, SQL/BI, data science/ML — all reading the *same* tables.

**What it means for you:** A lakehouse = *lake storage* + *warehouse reliability* + *one governance layer*. You stop keeping two copies of data (one in a lake for ML, one in a warehouse for BI).

**Exam angle:** Associate §1.1: the answer to *"benefit of a lakehouse"* is one copy of data in open formats serving BI **and** AI with unified governance.

#### Figure 4 — Reference flow — business apps with Databricks Apps and Lakebase

![Business Apps for Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-apps-ca7dc3f20457a43b16da0fbfef855f9a.png)

*Source: [Databricks docs — lakehouse-architecture/reference#business-apps](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#business-apps)*

**How to read it, step by step**

1. **Databricks Apps** host web apps (Streamlit, Dash, React…) on serverless compute, authenticated with workspace identity.
2. **Lakebase** is a managed Postgres (OLTP — many small, fast reads/writes) database; tables can be **synced** from Delta tables so apps get low-latency lookups.
3. Apps write back to Lakebase; that data can flow back into the lakehouse for analytics.

**What it means for you:** Lakehouse tables are great for analytics (big scans) but not for per-click app lookups; Lakebase fills that gap without leaving the platform.

**Exam angle:** Context: know that Lakebase = operational (OLTP) Postgres, not a replacement for Delta tables.
<!-- visuals:end -->

### Key Concepts / Components — the product name map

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

### Use Cases — how a data engineer uses the platform end to end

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

### When NOT to use (or what's outside the platform)

- Transactional app backends → **Lakebase** (Postgres) or an external OLTP DB, not Delta tables.
- Heavy custom streaming apps with millisecond SLAs → dedicated stream processors may fit better
  (though Structured Streaming's real-time mode narrows the gap).

### Why It's Important

- **Exam:** Associate Section 1 (6%) is small but foundational; product-name confusion (DLT vs
  pipelines vs jobs, Repos vs Git folders, DABs vs bundles) costs points everywhere else.

### Pricing / Cost Model (summary)

Everything is billed in **DBUs** per second, at rates depending on the product (jobs, all-purpose,
SQL, serverless, pipelines edition/tier), plus cloud VM costs for classic compute. See
[`compute-options.md`](../../01-databricks-fundamentals/platform/compute-options.md) and <https://www.databricks.com/product/pricing>.

### Hands-on Lab

Sign up for **Databricks Free Edition** (<https://www.databricks.com/learn/free-edition>), open
**Catalog Explorer**, browse `samples` and `system` catalogs, and identify: a catalog, a schema, a
table, a volume, and a function. Then open **Jobs & Pipelines** and **SQL Warehouses**. See
[`../../labs/README.md`](../../labs/README.md).

### Exam Tips

- Old names in answer options are not automatically wrong — but the exam uses **current** names.
  Map: DLT → Lakeflow Spark Declarative Pipelines; Workflows → Lakeflow Jobs; Repos → Git folders;
  DABs → Declarative Automation Bundles; APPLY CHANGES → AUTO CDC; Delta Sharing → OpenSharing.
- "ACID" → Delta Lake. "Governance/lineage/audit/fine-grained access" → Unity Catalog. "Fast
  vectorized execution" → Photon.

### Related Terms

[Architecture](../../01-databricks-fundamentals/platform/architecture-control-and-compute-plane.md) · [Compute](../../01-databricks-fundamentals/platform/compute-options.md) ·
[Workspace & notebooks](../../01-databricks-fundamentals/platform/workspace-notebooks-and-volumes.md) · [Databricks SQL](../../01-databricks-fundamentals/platform/databricks-sql.md) ·
[Lakehouse concept](../../00-foundations/03-warehouse-lake-lakehouse.md)


## Databricks Architecture — Account, Workspaces, Control Plane, Compute Plane, Storage

> **Appears in:** [Associate](README.md) Sections 1.1–1.2 · [Professional](../data-engineer-professional/README.md) Sections 1.10, 4, 8 (where logs and compute live)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Control plane** | The part of Databricks that runs in Databricks' own cloud account: web UI, job scheduler, notebooks storage, Unity Catalog service. | Manages and coordinates everything; your actual data is not processed here. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Compute plane** | Where the machines that process your data run — in your AWS account (classic) or Databricks' (serverless). | Separates processing (and data) from the management layer for security. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **Cloud object storage** | Cheap, unlimited file storage in the cloud (Amazon S3 on AWS). | Where all your table data physically lives, in your own cloud account. |
| **Driver** | The "manager" machine in a cluster: runs your program and splits the work into tasks. | Coordinates the workers. If you pull too much data back to it (e.g. `collect()`), it runs out of memory. |
| **Account / account console** | The top-level Databricks entity that owns workspaces, users and metastores. | Central admin: identity, billing, Unity Catalog metastores. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **Metastore** | The top-level Unity Catalog container for one region; holds catalogs. | Workspaces in a region attach to it so they share the same governed data. |
| **Principal / service principal** | A principal is any identity (user, group, service principal). A service principal is a non-human identity for automation. | Production jobs should run as a service principal, not a person. |
| **Federation** | Querying data that lives in another system (Postgres, Snowflake, Glue) through Unity Catalog without copying it. | Quick access and governance over external data, no pipeline needed. |
<!-- terms:end -->

### Definition

Databricks splits into a **control plane** — the backend services Databricks runs (web app,
APIs, job scheduler, Unity Catalog service, notebook storage) — and a **compute plane** — where
your data is actually processed. The compute plane is either **serverless** (in Databricks'
cloud account) or **classic** (VMs launched inside your own cloud account and VPC). Your
table data lives in **cloud object storage**.

### Plain-English Analogy

A **ride-hailing company**. The app, dispatch, and billing (control plane) are run by the
company. The cars (compute) are either the company's own fleet waiting nearby — you tap and it's
there (**serverless**) — or your own car that the company's driver drives for you on your
property (**classic**). Your luggage (data) always stays in your own garage (your storage).

### Purpose

Separating control from compute lets Databricks manage the hard platform pieces centrally while
data processing happens close to your data — either fully managed (serverless) or inside your
network boundary (classic) when compliance demands it.

### How It Works

![Databricks architecture on AWS: control plane in the Databricks account; serverless compute plane in the Databricks account; classic compute plane in the customer's AWS account; workspace storage bucket and data in the customer account](https://docs.databricks.com/aws/en/assets/images/architecture-c2c83d23e2f7870f30137e97aaadea0b.png)

*Source: [Databricks docs — High-level architecture](https://docs.databricks.com/aws/en/getting-started/high-level-architecture). Walkthrough: (1) users and API clients hit the **control plane** (top) — web application, REST APIs, job scheduler, Unity Catalog; (2) when compute is needed, the control plane launches it in the **serverless compute plane** (Databricks' account, same region) or the **classic compute plane** (your account's VPC); (3) compute reads/writes table data in your object storage under Unity Catalog's control; (4) the **workspace storage** bucket holds workspace assets (notebooks revisions, job results, logs) — separate from your tables and volumes.*

```mermaid
flowchart TB
    User["User / CI / API client"] --> CP
    subgraph CP["Control plane (Databricks account)"]
        WebApp[Web app & REST API]
        Sched[Job scheduler]
        UCsvc[Unity Catalog service]
        NB[Notebook & query metadata]
    end
    subgraph SCP["Serverless compute plane (Databricks account)"]
        SvNB[Serverless notebooks/jobs]
        SvSQL[Serverless SQL warehouses]
        SvPipe[Serverless pipelines]
    end
    subgraph Cust["Your cloud account"]
        subgraph VPC["Classic compute plane (your VPC)"]
            Cl[Classic clusters<br/>all-purpose / jobs]
            ClSQL[Classic/Pro SQL warehouses]
        end
        WSStore[("Workspace storage<br/>(results, logs, revisions)")]
        Data[("Your data: UC managed &<br/>external tables, volumes")]
    end
    CP --> SCP
    CP --> VPC
    SCP --> Data
    VPC --> Data
    VPC --> WSStore
```

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Databricks object hierarchy — account, workspaces and metastore

![Databricks object hierarchy: account, workspaces, metastore](https://docs.databricks.com/aws/en/assets/images/object-hierarchy-966dee8fa239626134ed6b7278beab2c.png)

*Source: [Databricks docs — getting-started/high-level-architecture](https://docs.databricks.com/aws/en/getting-started/high-level-architecture)*

**How to read it, step by step**

1. **Account** at the top: identities, billing, and Unity Catalog metastores are managed here.
2. **Workspaces** belong to the account; several workspaces in the same region attach to the **same metastore**.
3. The **metastore** contains catalogs → schemas → tables/views/volumes/functions/models, visible from every attached workspace (subject to grants and workspace bindings).

**What it means for you:** Data governance lives at the *account* level, not inside one workspace — so dev and prod workspaces can see the same governed data with different permissions.

**Exam angle:** Associate §1.1/§7: one metastore per region; workspaces attach to it; catalogs can be bound to specific workspaces.

#### Figure 2 — The whole platform on one page — Data Intelligence Platform reference architecture (AWS)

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
<!-- visuals:end -->

### Key Concepts / Components

#### Account vs workspace vs metastore

| Level | What it is | Managed by | Contains |
|---|---|---|---|
| **Account** | Your company's top-level Databricks entity | Account admins (account console) | Workspaces, users/groups/service principals (identity federation), metastores, billing |
| **Workspace** | An environment where people work (URL like `https://<id>.cloud.databricks.com`) | Workspace admins | Notebooks, jobs, pipelines, compute, dashboards, Git folders |
| **Unity Catalog metastore** | Top-level governance container, **one per region** | Metastore admin | Catalogs → schemas → tables/views/volumes/functions/models; storage credentials, external locations, connections, shares |

- Multiple workspaces in a region can attach to **the same metastore** — same data, same
  permissions everywhere.
- **Workspace-catalog binding** can restrict a catalog to specific workspaces (e.g., `prod`
  catalog only visible in the prod workspace).
- Identity is **account-level** (identity federation): users, groups, and service principals are
  defined once and assigned to workspaces.

#### Serverless vs classic compute plane

| | Serverless | Classic |
|---|---|---|
| Where VMs run | Databricks' account | Your cloud account/VPC |
| Startup | Seconds | Minutes (VM provisioning) |
| Management | None (no instance types, no autoscaling config) | You pick instance types, workers, autoscaling, policies |
| Billing | DBUs (VM cost included) | DBUs + your cloud VM bill |
| Network control | Network connectivity configurations, private connectivity | Full VPC control |
| Customization | Limited (environment versions, dependency lists; no init scripts/Spark configs for most) | Full (init scripts, Spark configs, Docker, GPUs) |

#### Workspace storage vs your data

| Storage | Holds | Notes |
|---|---|---|
| Workspace storage (system) | Query results, job run results, notebook revisions, cluster logs (when delivered) | Classic workspaces: an S3 bucket you provide — **don't modify it** |
| Workspace file system | Notebooks, workspace files, Git folders | Browsable in the workspace |
| **UC managed storage** | Managed tables & managed volumes | Location set at metastore/catalog/schema |
| **External locations** | External tables & volumes | Your existing buckets/containers |
| **DBFS** (Databricks File System) | Legacy file abstraction (`dbfs:/`) | **Legacy/deprecated pattern** — use UC volumes instead |

#### Serverless workspaces

Newer **serverless workspaces** come with fully managed default storage — no customer bucket
required for workspace or default catalog storage — and can still connect your own storage via
external locations. **Databricks Free Edition** is a serverless workspace.

![Databricks serverless workspace architecture with default storage managed by Databricks](https://docs.databricks.com/aws/en/assets/images/serverless-workspaces-1634da84fc840966875dfee6e9f613e0.png)

*Source: [Databricks docs — High-level architecture](https://docs.databricks.com/aws/en/getting-started/high-level-architecture). Compared with the classic diagram above, the customer-account box is optional here: compute and default storage are both Databricks-managed, which is why Free Edition needs no cloud account at all.*

### Use Cases

| Requirement | Architecture choice |
|---|---|
| Fast interactive notebooks, no infra team | Serverless workspace / serverless compute |
| Regulator demands processing inside our VPC with our security agents | Classic compute in customer VPC |
| Same governed data visible in dev, analytics, and ML workspaces | One UC metastore, multiple workspaces, catalog bindings |
| Logs must be retained for audit | Cluster log delivery + `system.access.audit` |

### When NOT to (pitfalls)

- Don't store production data in **DBFS root** or workspace storage — use UC managed/external
  locations.
- Don't create one metastore per workspace in the same region — one metastore per region is the
  model.

### Why It's Important

- **Exam:** Associate 1.1 ("core components ... architecture") and 1.2 ("compute services ...
  limitations ... cost models"). Professional 8.1 asks where diagnostics live (Spark UI, cluster
  logs, system tables, query profile) — knowing the planes tells you.

### Pricing / Cost Model

Control plane is not billed separately; you pay DBUs for compute (serverless DBUs include VMs) and
your cloud provider for classic VMs and storage. See [`compute-options.md`](../../01-databricks-fundamentals/platform/compute-options.md).

### Hands-on Lab

In Free Edition, open **Settings → Workspace** and **Catalog Explorer → Metastore details** (if
visible) to identify the metastore/region; create a catalog-less test by running
`SELECT current_metastore(), current_catalog(), current_schema();`.

### Exam Tips

- Control plane = **Databricks-managed services**; compute plane = **where data is processed**.
- Serverless compute plane runs in **Databricks' account**; classic in **yours**.
- **One metastore per region**, shared by many workspaces.
- DBFS root/mounts = legacy → prefer **UC volumes** and external locations.

### Related Terms

[Compute options](../../01-databricks-fundamentals/platform/compute-options.md) · [UC object model](../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md) ·
[Cloud fundamentals](../../00-foundations/11-cloud-fundamentals-for-databricks.md)


## Compute Options — Serverless, All-Purpose, Jobs Compute, SQL Warehouses, Pools, Photon, Access Modes, Cost

> **Appears in:** [Associate](README.md) Section 1.2 (characteristics, limitations, cost models; choose by workload), 6.5 (startup failures, OOM) · [Professional](../data-engineer-professional/README.md) Section 1.10 (serverless, performance mode, high-memory, disabling retries), 5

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

### Definition

**Compute** is the set of machines that execute your notebooks, jobs, pipelines, and SQL.
Databricks offers several **compute types**, each optimized and priced for a different workload:
interactive development, scheduled production jobs, SQL/BI, and declarative pipelines — in
**serverless** (Databricks-managed) and **classic** (you configure VMs) flavours.

### Plain-English Analogy

Transport options for a company:

- **All-purpose cluster** = a **company car** kept running all day for whoever needs it — flexible,
  shared, but you pay even while it idles.
- **Jobs compute** = a **taxi called for one trip** — created for the job, gone when the job ends,
  cheaper per km.
- **Serverless** = **ride-hailing** — appears in seconds, you never think about the car, priced
  per ride.
- **SQL warehouse** = a **shuttle bus** built for many short passenger trips (BI queries).
- **Pool** = a **taxi rank** of idle cars waiting, so the next trip starts faster.

### Purpose

Matching compute to workload is the biggest cost and reliability lever on the platform — and the
Associate exam asks it directly ("select the best option for a workload").

### How It Works — decision flow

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
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Creating classic compute — the simple compute form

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

#### Figure 2 — Setting Spark configuration properties on classic compute

![Spark configuration](https://docs.databricks.com/aws/en/assets/images/spark-config-5b5ac01ba98ce183a659f35b2dbeee74.png)

*Source: [Databricks docs — compute/configure](https://docs.databricks.com/aws/en/compute/configure)*

**How to read it, step by step**

1. In **Advanced → Spark**, the *Spark config* box takes one `key value` pair per line (for example `spark.sql.shuffle.partitions 200`).
2. These are applied when the cluster starts, for every notebook/job attached to it.
3. The same properties can instead be set per session in code with `spark.conf.set(...)`.

**What it means for you:** Cluster-level config is for settings that must be true for everyone using that compute; per-session config is for one notebook or job. Serverless compute only allows a small set of supported properties.

**Exam angle:** Professional §5: tuning knobs such as shuffle partitions/AQE are set here or in code; on serverless many low-level configs are not settable.

#### Figure 3 — Setting environment variables on classic compute

![Environment Variables field](https://docs.databricks.com/aws/en/assets/images/environment-variables-09dc86941d755fddfaf69f746f6dc5f7.png)

*Source: [Databricks docs — compute/configure](https://docs.databricks.com/aws/en/compute/configure)*

**How to read it, step by step**

1. Also under **Advanced → Spark**, the *Environment variables* box takes `NAME=value` lines.
2. Values can reference secrets with `{{secrets/scope/key}}` so credentials never appear in plain text.
3. Init scripts and your code read them as normal OS environment variables.

**What it means for you:** Use for configuration that tooling expects from the environment (e.g. a library's endpoint), and use secret references for anything sensitive.

**Exam angle:** Professional §6: never hard-code credentials — reference **Databricks secrets**.
<!-- visuals:end -->

### Key Concepts / Components

#### Compute types compared

| Compute type | Used for | Lifecycle | Cost profile | Key limits |
|---|---|---|---|---|
| **Serverless compute for notebooks** | Interactive Python/SQL dev | On demand, seconds to start | Serverless DBU rate; no VM bill; no idle cost after idle timeout | Limited Spark config; no init scripts; supported languages Python/SQL; no RDD APIs |
| **Serverless compute for jobs** | Production jobs | Per run | Serverless DBUs; **standard** (cost-optimized, slower start acceptable) vs **performance-optimized** mode | Same customization limits |
| **All-purpose (classic) cluster** | Interactive dev, collaboration, ad-hoc | Manually started/stopped; **auto-termination** after N idle minutes | **Highest DBU rate**; plus VMs; pay while idle | You manage size, runtime, libraries |
| **Jobs compute (classic job cluster)** | Scheduled production tasks | **Created for the job run, terminated at the end** | **Lower DBU rate** than all-purpose; plus VMs | Startup minutes; can be shared across tasks in a job |
| **SQL warehouse** (serverless / pro / classic) | SQL, dashboards, BI tools, SQL tasks | Auto-stop when idle; scales clusters for concurrency | SQL DBU rate; serverless starts in seconds | SQL only |
| **Pipeline compute** | Lakeflow Spark Declarative Pipelines | Managed by the pipeline | Pipeline DBUs (serverless or classic, by edition) | Configured through pipeline settings |
| **Instance pools** | Faster classic startup | Idle pre-warmed VMs | No DBUs while idle in pool, **but cloud VM cost** for idle instances | Classic only |

#### Classic cluster configuration terms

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

#### Access modes (Unity Catalog)

| Access mode | Formerly | Who | Notes |
|---|---|---|---|
| **Standard** | Shared | Multiple users, isolated | UC-enforced; Python/SQL/Scala; some low-level APIs restricted |
| **Dedicated** | Single user | One user **or one group** | Full language support (incl. RDDs, ML runtime); UC-enforced |
| No isolation shared | — | Legacy | **Not UC-compatible** — avoid |

Fine-grained controls (row filters, column masks) are enforced on standard access mode,
serverless, and SQL warehouses; on dedicated compute they are supported on newer runtimes via
serverless filtering.

#### Serverless specifics (Professional 1.10)

- **Environment version** + dependency list instead of runtime selection and cluster libraries.
- **Performance mode** for serverless jobs and pipelines: *performance-optimized* (fast startup &
  execution, higher cost) vs *standard* (lower cost, may start slower) — choose by SLA.
- **High-memory** option for serverless notebook/job tasks that need more memory per worker
  (e.g., large `toPandas`, memory-heavy Python libraries).
- **Disabling retries / auto-optimization**: serverless jobs automatically retry failed tasks and
  auto-optimize; for non-idempotent tasks (e.g., an API call that must not be repeated) you
  **disable automatic retries/auto-optimization** in the task's settings.
- **Budget policies / usage tags** attribute serverless spend to teams.

#### SQL warehouse types

| Type | Startup | Features |
|---|---|---|
| **Serverless** | Seconds | Photon, intelligent workload management, predictive I/O, recommended |
| **Pro** | Minutes | Photon, predictive I/O; runs in your account |
| **Classic** | Minutes | Photon; basic features |

Warehouse sizing: **cluster size** (T-shirt: 2X-Small…4X-Large) for query complexity/latency;
**scaling (min/max clusters)** for **concurrency** (more simultaneous users).

#### Cost model

```mermaid
flowchart LR
    W[Workload runtime<br/>seconds] --> X["× DBUs/hour of the compute size"] --> Y["× $/DBU for the compute type + tier"] --> Z["= Databricks cost"]
    V["Classic only:<br/>+ cloud VM cost"] --> Z2[Total]
    Z --> Z2
```

Relative DBU rates (most → least expensive per DBU, typical): **all-purpose > serverless
interactive ≈ SQL > jobs compute**. Serverless rates look higher per DBU but include the VM and
have zero idle time — often cheaper overall for spiky workloads.

### Use Cases

| Scenario | Best compute |
|---|---|
| Nightly ETL notebook, no special libraries | **Serverless jobs** (or classic jobs compute) |
| Team exploring data interactively all day, needs R/Scala & GPU | **Classic all-purpose** dedicated/standard cluster with auto-termination |
| 200 analysts hitting dashboards at 9am | **Serverless SQL warehouse** with max clusters raised |
| Streaming pipeline running 24/7 | Pipeline/jobs compute (continuous) — not an all-purpose cluster |
| Job needs a custom JDBC driver via init script | **Classic jobs compute** |
| Classic jobs start too slowly | **Pools** or switch to serverless |

### When NOT to use

- **All-purpose clusters for scheduled production** — highest DBU rate, shared state, idle cost.
- **Serverless** when you need init scripts, custom Spark configs, GPUs (classic), Scala/R
  notebooks, or specific network placement not supported.
- **Bigger cluster** to fix **skew** — skew is a data-distribution problem.

### Troubleshooting (Associate 6.5)

| Symptom | Likely cause | Fix |
|---|---|---|
| Cluster fails to start: "cloud provider capacity / instance unavailable" | Instance type unavailable in AZ / quota | Different instance type, fleet instances, quota increase, pools, serverless |
| Start fails: init script error | Script bug, unreachable package host | Check init script logs; fix script |
| Start fails: permission / IAM / subnet errors | Instance profile or networking misconfig | Fix cloud config |
| Library install failed / `ModuleNotFoundError` / version conflict | Conflicting versions, missing dependency | Pin versions, use notebook-scoped `%pip`, check library status UI |
| `OutOfMemoryError` on **driver** | `collect()`, `toPandas()`, broadcast too big, too many small files listing | Avoid collect, larger driver, reduce broadcast |
| `OutOfMemoryError` / spill on **executors** | Large partitions, skew, wide aggregations | More shuffle partitions, memory-optimized workers, fix skew |

### Why It's Important

- **Exam:** Associate 1.2 is explicit; Professional 1.10 tests serverless options. Cost-based
  answers ("most cost-effective for a scheduled job") are very common.

### Hands-on Lab

In Free Edition (serverless only): run the same aggregation in a serverless notebook and as a
scheduled job task; compare run duration in the Jobs UI. Read
[Associate Domain 1 labs](domain-1-databricks-intelligence-platform/labs.md).

### Exam Tips

- **Scheduled production → jobs compute / serverless jobs**, never all-purpose.
- **BI concurrency → SQL warehouse scaling (more clusters)**; slow complex queries → **larger size**.
- **Fastest startup, zero management → serverless**.
- **Pools** cut classic startup time; idle pool VMs still cost cloud money.
- Auto-termination controls all-purpose idle cost.
- Non-idempotent serverless task → **disable automatic retries**.

### Related Terms

[Architecture](../../01-databricks-fundamentals/platform/architecture-control-and-compute-plane.md) · [Databricks SQL](../../01-databricks-fundamentals/platform/databricks-sql.md) ·
[Performance tuning](../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Lakeflow Jobs](../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md)


## Databricks SQL — Warehouses, Queries, AI/BI Dashboards, Genie, Alerts, Query Profile

> **Appears in:** [Associate](README.md) Sections 1.2 (compute choice), 4.2 (SQL query/dashboard tasks) · [Professional](../data-engineer-professional/README.md) Sections 4.4 (alerts), 5.5 (query profile), 9.2 (metric views)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Databricks SQL** | Databricks' data-warehouse experience: SQL editor, warehouses, dashboards, alerts. | Analytics and BI directly on lakehouse tables. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Genie** | Ask-in-plain-English interface that writes SQL against curated tables. | Self-service answers for non-SQL users. |
| **Query profile** | A visual breakdown of how a SQL query ran: operators, time, rows, spill. | Finding why a SQL query is slow. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Metric view** | A Unity Catalog object defining business metrics (measures and dimensions) once. | Consistent numbers across dashboards, Genie and SQL. |
| **SQL warehouse** | Compute built specifically for SQL queries and BI dashboards. | Serving analysts and BI tools fast and cheaply, with automatic scaling for many users. |
| **Lakehouse** | Data-lake storage + warehouse reliability (via Delta Lake) + one governance layer (Unity Catalog). | One copy of data serving BI, data engineering and AI together. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **DAG** | Directed acyclic graph — boxes connected by one-way arrows with no loops. | Represents task dependencies in jobs, pipelines and Spark plans. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Spill** | When data doesn't fit in memory and Spark writes it temporarily to disk. | A sign of too-large partitions or skew; slows queries down. |
| **Audit log** | Records of who did what and when (`system.access.audit`). | Security investigations and compliance. |
| **Materialized view** | A table that stores the result of a query and is refreshed (incrementally when possible) as sources change. | Pre-computed joins/aggregates that stay correct, even after upstream updates or deletes. |
<!-- terms:end -->

### Definition

**Databricks SQL (DBSQL)** is the SQL analytics part of the platform: **SQL warehouses** (compute
optimized for SQL), a **SQL editor**, saved **queries**, **AI/BI dashboards**, **Genie** (ask
questions in natural language), **alerts** (notify when a query result crosses a threshold), and
connectivity for BI tools (Power BI, Tableau) over JDBC/ODBC.

### Plain-English Analogy

If the rest of Databricks is the factory, Databricks SQL is the **showroom** — fast, well-lit,
built for many visitors asking questions at once, with a receptionist (Genie) who answers in
plain language and a bell that rings (alert) when stock runs low.

### Purpose

Gives analysts and BI tools warehouse-grade SQL performance directly on lakehouse tables — no
copy into a separate warehouse.

### How It Works

```mermaid
flowchart LR
    BI["Power BI / Tableau<br/>(JDBC/ODBC)"] --> WH
    Ed[SQL editor / queries] --> WH
    Dash[AI/BI dashboards] --> WH
    Genie[Genie: natural language → SQL] --> WH
    Alert[Alerts: scheduled query + condition] --> WH
    WH["SQL warehouse<br/>(serverless: Photon, IWM, autoscale clusters)"] --> UC{{Unity Catalog}} --> T[(Delta tables,<br/>MVs, metric views)]
    WH --> QP[Query history & query profile]
```

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Reference flow — BI and SQL analytics

![BI and SQL analytics reference architecture for Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-bi-114ee3ddee9652bd81a1f858b753ca0d.png)

*Source: [Databricks docs — lakehouse-architecture/reference#bi-and-sql-analytics](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#bi-and-sql-analytics)*

**How to read it, step by step**

1. **Gold tables** (and metric views) in Unity Catalog are the input.
2. **SQL warehouses** (compute built for SQL, ideally serverless) execute the queries, using Photon and caching.
3. **Consumers:** Databricks **AI/BI dashboards**, **Genie** spaces, the **SQL editor**, and external BI tools such as Tableau, Power BI or Amazon QuickSight over JDBC/ODBC.

**What it means for you:** Analysts never touch clusters — they point a SQL tool at a warehouse. Your gold layer design (clean names, aggregates, metric views) is what they experience.

**Exam angle:** Associate §1.2: *"BI dashboards / ad-hoc SQL"* → **SQL warehouse** (serverless preferred), not an all-purpose cluster.

#### Figure 2 — Query history — the query summary panel

![Query execution summary simple view](https://docs.databricks.com/aws/en/assets/images/query-profile-summary-4e219e1124680c6f61b9a3bc426072c9.png)

*Source: [Databricks docs — sql/user/queries/query-profile](https://docs.databricks.com/aws/en/sql/user/queries/query-profile)*

**How to read it, step by step**

1. Open **Query History**, click a query: the panel shows **status, duration, rows returned, bytes read**, and which **warehouse/compute** ran it.
2. The time breakdown splits **scheduling / waiting for compute**, **optimizing**, and **executing** — tells you whether the problem is the query or a queue.
3. Metrics such as *bytes read from cache* and *files/partitions pruned* show whether data skipping worked.

**What it means for you:** First stop when "the dashboard is slow": is time spent queuing (scale the warehouse) or executing (fix the query/table layout)?

**Exam angle:** Associate §6 / Professional §4–5: use **query history + query profile** to diagnose slow SQL; long queue time → increase warehouse size/max clusters.

#### Figure 3 — The query profile — operator-level details

![Query profile details](https://docs.databricks.com/aws/en/assets/images/query-profile-details-432767aba97d9a4a5fb7d5d7c8a396f4.png)

*Source: [Databricks docs — sql/user/queries/query-profile](https://docs.databricks.com/aws/en/sql/user/queries/query-profile)*

**How to read it, step by step**

1. **See query profile** opens a graph (tree) of **operators**: scans, filters, joins, aggregations, exchanges (shuffles).
2. Each node shows **time spent, rows in/out, memory, spill**; the most expensive nodes are highlighted.
3. Click a **scan** node to see files read vs pruned; click a **join** to see the strategy (broadcast vs shuffle hash/sort-merge).

**What it means for you:** This is the SQL-warehouse equivalent of the Spark UI's SQL tab. Look for the fattest node: a full scan (add clustering / filters), a huge shuffle (skew or missing broadcast), or spill to disk (more memory / fix skew).

**Exam angle:** Professional §4–5: identify **spill, skew, exploding joins, missing pruning** from the query profile.
<!-- visuals:end -->

### Key Concepts

| Concept | Detail |
|---|---|
| **SQL warehouse** | Compute for SQL. Serverless (recommended), Pro, Classic. Sized by T-shirt size; scaled by min/max clusters for concurrency; auto-stop. |
| **Query history** | Every query with duration, rows, user, warehouse — click through to the **query profile**. |
| **Query profile** | Visual DAG of operators (scan, filter, join, aggregate, exchange/shuffle) with time, rows, bytes, **files/bytes pruned**, spill. Professional 5.5 and 8.1 core tool. |
| **AI/BI dashboards** | Dashboards (formerly Lakeview); datasets + visualizations; schedules & subscriptions; can be a **job task**. |
| **Genie** | Natural-language Q&A over curated tables/metric views (Genie spaces, now **Genie Agents**). |
| **Alerts** | Run a query on a schedule; if a condition is met, notify (email, Slack, webhook). Can run as a job task. Newer **lakehouse alerts** extend monitoring to data quality, cost, audit, AI agent quality (Professional 4.4). |
| **Materialized views / streaming tables in DBSQL** | Created with SQL in a warehouse; refresh via `REFRESH` or schedule — managed by a serverless pipeline under the hood. |
| **Metric views** | UC objects defining governed metrics (measures + dimensions) once — see [modeling doc](../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md). |
| **Result cache** | Repeated identical queries on unchanged data return cached results instantly. |
| **Predictive I/O / IWM** | Serverless features: smarter scanning; intelligent workload management for concurrency. |

#### Reading a query profile (what to look for)

```mermaid
flowchart TB
    S["Scan sales<br/>files read 4,800 / pruned 200 ⚠️<br/>bytes read 1.2 TB"] --> F["Filter region='PH'"]
    F --> X["Exchange (shuffle)<br/>800 GB ⚠️"]
    D["Scan dim_store (small)"] --> J
    X --> J["Join: SortMergeJoin ⚠️<br/>(could be broadcast)"]
    J --> A["Aggregate"]
```

Reading the hypothetical profile above: (1) the scan pruned almost nothing → **data skipping is
not working** for this filter (cluster by `region`, or check stats); (2) a huge exchange → a
**shuffle** that could disappear; (3) a sort-merge join with a small dimension → candidate for
**broadcast**. Each ⚠️ maps to a Professional 5.5 objective: "data-skipping gaps, join
strategies, and shuffles".

### Code You Should Recognize

```sql
-- Materialized view in Databricks SQL (refreshes incrementally when possible)
CREATE OR REPLACE MATERIALIZED VIEW gold.daily_revenue
  SCHEDULE EVERY 1 HOUR
AS SELECT order_date, region, SUM(amount) AS revenue
   FROM silver.orders GROUP BY order_date, region;

REFRESH MATERIALIZED VIEW gold.daily_revenue;

-- Streaming table from files in a volume, created from DBSQL
CREATE OR REFRESH STREAMING TABLE bronze.orders_raw
AS SELECT * FROM STREAM read_files('/Volumes/main/raw/orders/', format => 'json');
```

### Use Cases

- Executive dashboard on gold MVs, scheduled refresh, emailed PDF snapshot.
- Alert when yesterday's order count drops 30% below the 7-day average.
- Genie space for sales managers over a metric view.

### When NOT to use

- Python/ML or complex non-SQL transforms → notebooks/jobs on serverless or classic compute.
- SQL warehouses cannot run Python notebooks.

### Why It's Important

- **Exam:** compute selection for BI (Assoc 1.2), SQL query/dashboard **task types** in jobs (Assoc
  4.2), alerts (Pro 4.4), query profile (Pro 5.5/8.1).

### Pricing

SQL DBUs per warehouse size per hour of uptime; serverless includes VMs and auto-stops quickly.

### Hands-on Lab

Create a serverless SQL warehouse (Free Edition has one), run a join on `samples.tpch`, open the
query profile, and identify the scan, exchange, and join operators. Then create an alert on a
`COUNT(*)` query.

### Exam Tips

- Many concurrent users → **increase max clusters**; single slow query → **larger warehouse size**.
- "Files pruned" low in query profile → data-skipping problem → clustering/stats.
- Dashboards and SQL queries/alerts can be **tasks in Lakeflow Jobs**.

### Related Terms

[Compute options](../../01-databricks-fundamentals/platform/compute-options.md) · [Performance tuning](../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) ·
[Monitoring & alerts](../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) ·
[Metric views](../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md)


---

# Part 2 — Section 2: Data Ingestion and Loading (21%)

## Section guide


The second-largest section (~9 questions). It asks: **"Given a source (files, database, SaaS app,
API, stream), its volume and frequency, and governance needs — which Databricks ingestion method
should land it in a Unity Catalog table, and how do you configure it?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Lakeflow Connect** | Managed connectors that ingest from SaaS apps (Salesforce, Workday…) and databases (SQL Server, Postgres…). | No-code/low-code ingestion with incremental loads handled for you. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Auto Loader** | Databricks' incremental file ingester (`cloudFiles` source): finds and loads only new files from cloud storage. | Ingesting landing-zone files reliably at any scale, with schema inference and evolution. |
| **COPY INTO** | A SQL command that loads files from a location into a table, skipping files already loaded. | Simple, idempotent batch file loads (thousands of files) without streaming. |
| **Schema evolution** | Allowing a table's columns to change (e.g. new columns) when new data arrives. | Ingestion keeps working when sources add fields. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **VARIANT** | A column type that stores semi-structured JSON efficiently. | Ingest JSON with changing shape without breaking the schema; query fields with `:` paths. |
| **Idempotent** | Safe to run more than once with the same result (no duplicates). | Retries and re-runs don't corrupt data. |
<!-- terms:end -->

### Why this section is shaped the way it is

Ingestion is where most pipeline cost and fragility comes from: re-reading data you already loaded,
silently losing records on schema drift, or hand-coding connectors you'll maintain forever.
Databricks offers a ladder from fully managed (Lakeflow Connect managed connectors) to code you
write (JDBC/REST in notebooks). Wrong answers usually: (a) re-read everything when only new data is
needed, (b) choose code where a managed connector exists, (c) mix up Auto Loader and COPY INTO
behaviours, or (d) mishandle schema evolution.

### Plain-English analogies

- **Auto Loader** = a mailroom clerk with a logbook — opens only new envelopes, never twice.
- **COPY INTO** = a receiving dock's stamped-delivery list — re-run it and nothing is unloaded twice.
- **Lakeflow Connect managed connector** = a courier subscription — you name pickup and drop-off; they
  handle routes, retries, and schedule.
- **JDBC/REST in a notebook** = driving your own van — full control, full responsibility.
- **Schema evolution** = adding a new column to the filing cabinet when forms gain a field;
  **rescued data** = the "couldn't file this" tray.

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Reference flow — batch ingestion and ETL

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

#### Figure 2 — Layers of the ingestion/ETL stack — from fully managed to fully custom

![ETL stack diagram](https://docs.databricks.com/aws/en/assets/images/etl-stack-2654dc0593041b5291eb7434683080c6.png)

*Source: [Databricks docs — ingestion](https://docs.databricks.com/aws/en/ingestion/)*

**How to read it, step by step**

1. **Top (most managed):** Lakeflow Connect managed connectors — point-and-click, Databricks runs it.
2. **Middle:** declarative pipelines (Lakeflow Spark Declarative Pipelines) with Auto Loader / streaming tables — you write the *what*, the engine handles the *how*.
3. **Bottom (most control):** Structured Streaming and Spark code in jobs — you manage checkpoints, retries, scaling.

**What it means for you:** Pick the highest layer that does the job: less code, fewer failure modes, less ops. Drop down a layer only for custom logic the higher one cannot express.

**Exam angle:** Associate §2 / Professional §2: *"minimal operational overhead"* points up the stack; *"custom sink / foreachBatch / fine control"* points down.

#### Figure 3 — Reference flow — built-in ingestion with Lakeflow Connect

![Ingestion with Lakeflow Connect on Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-lakeflow-56b0ca399d2f5024cc9348ea21dc21b8.png)

*Source: [Databricks docs — lakehouse-architecture/reference#built-in-ingestion-from-saas-apps-and-databases-with-lakeflow-connect](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#built-in-ingestion-from-saas-apps-and-databases-with-lakeflow-connect)*

**How to read it, step by step**

1. **Left: the sources** — enterprise SaaS applications (e.g. Salesforce, Workday, ServiceNow) and operational databases (e.g. SQL Server, PostgreSQL, MySQL).
2. **The Lakeflow Connect box** is the managed connector. For SaaS sources it calls the vendor's API; for databases it reads the change log through an **ingestion gateway** (CDC = change data capture, i.e. "send me only the rows that changed").
3. **Arrow into Delta tables governed by Unity Catalog.** The connector writes *streaming tables* — the landing (bronze) layer — and every table is registered in Unity Catalog, so permissions and lineage exist from the first row.
4. **Downstream** the same tables feed the usual pipeline → SQL/BI → AI path; nothing about the rest of the stack changes because the data came from a connector.

**What it means for you:** Lakeflow Connect replaces "write your own API-polling script" for common sources. You configure a connection and pick objects; Databricks runs and monitors the pipeline, handles incremental loads and schema changes, and you are billed as serverless pipeline compute.

**Exam angle:** Associate §2 / Professional §2: *"ingest from Salesforce/SQL Server with minimal code"* → **Lakeflow Connect** (managed connector), not Auto Loader (files) and not JDBC in a notebook.
<!-- visuals:end -->

### Objective map

| Obj | Concept | Doc |
|---|---|---|
| 2.1 | Batch vs incremental vs streaming (concepts) | [`08-batch-streaming-and-cdc.md`](../../00-foundations/08-batch-streaming-and-cdc.md) |
| 2.1 | Local file upload, volumes | [`workspace-notebooks-and-volumes.md`](../../01-databricks-fundamentals/platform/workspace-notebooks-and-volumes.md) |
| 2.2 | COPY INTO | [`copy-into-and-file-ingestion.md`](../../01-databricks-fundamentals/ingestion/copy-into-and-file-ingestion.md) |
| 2.3 | Auto Loader modes, schema evolution, availableNow | [`auto-loader.md`](../../01-databricks-fundamentals/ingestion/auto-loader.md) |
| 2.4, 2.6, 2.7 | Lakeflow Connect managed/standard, choosing methods, semi-structured | [`lakeflow-connect.md`](../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) |
| 2.5 | JDBC/ODBC/REST in notebooks + Jobs | [`lakeflow-connect.md`](../../01-databricks-fundamentals/ingestion/lakeflow-connect.md#jdbc--odbc--rest-in-notebooks-associate-25) · [`lakeflow-jobs.md`](../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) |
| 2.7 | Nested JSON, VARIANT, explode | [`semi-structured-variant-and-ai-functions.md`](../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) |

### 2.1 — Ingestion patterns

```mermaid
flowchart LR
    subgraph Pattern
        B["Batch (full)<br/>read everything"]
        I["Incremental batch<br/>new since bookmark,<br/>then stop (availableNow)"]
        S["Streaming<br/>continuous micro-batches"]
    end
    subgraph Sources
        L["Local file"] -->|Upload UI / volume| B
        F["Cloud files"] -->|Auto Loader / COPY INTO| I
        F -->|Auto Loader continuous| S
        DB[("Database")] -->|"Managed connector (CDC)"| I
        SA["SaaS"] -->|Managed connector| I
        K[["Kafka/Kinesis"]] -->|Structured Streaming| S
    end
```

Key idea: on Databricks, **incremental batch and streaming are the same engine** — Auto Loader with
`trigger(availableNow=True)` is "streaming code run as a scheduled batch". Exam phrase "Auto Loader
in batch mode" means this.

### 2.2 — COPY INTO

- SQL command, **idempotent**: tracks loaded files in the target table's metadata; re-runs skip them.
- `FORMAT_OPTIONS` for reader options; `COPY_OPTIONS ('mergeSchema'='true')` for evolution;
  `('force'='true')` to reload.
- Good for thousands of files, SQL-centric teams, scheduled SQL tasks.

```sql
COPY INTO main.bronze.sales FROM '/Volumes/main/raw/landing/sales/'
FILEFORMAT = CSV FORMAT_OPTIONS ('header'='true','inferSchema'='true')
COPY_OPTIONS ('mergeSchema'='true');
```

### 2.3 — Auto Loader (batch modes, schema enforcement & evolution)

| You need… | Setting |
|---|---|
| Discover files cheaply at small scale | Directory listing (default) |
| Millions of files / avoid listing | File notification (`cloudFiles.useNotifications`) or managed file events |
| Run on a schedule then stop | `trigger(availableNow=True)` |
| Infer & persist schema | `cloudFiles.schemaLocation` (outside pipelines) |
| Real types for JSON/CSV | `cloudFiles.inferColumnTypes=true` or `schemaHints` |
| New columns added automatically | `schemaEvolutionMode = addNewColumns` (fails once, evolves on restart) |
| Never fail, keep unexpected data | `rescue` → `_rescued_data` |
| Strict contract | `failOnNewColumns` |
| Ignore extra columns | `none` |
| Exactly-once progress | `checkpointLocation` |

```mermaid
sequenceDiagram
    participant Job as Scheduled job (availableNow)
    participant AL as Auto Loader
    participant T as bronze table
    Job->>AL: run 1: files a,b
    AL->>T: load a,b (schema v1 saved)
    Job->>AL: run 2: new file c has extra column 'coupon'
    AL-->>Job: fails: UnknownFieldException (addNewColumns) — schema v2 saved
    Job->>AL: automatic retry
    AL->>T: load c with 'coupon' column ✅ (sink needs mergeSchema)
```

### 2.4 / 2.6 — Lakeflow Connect and choosing a method

| Source / need | Pick | Why |
|---|---|---|
| Salesforce, Workday, ServiceNow, GA4 — no code, governed, incremental | **Managed connector** | Handles auth, pagination, incremental cursors, schema changes |
| SQL Server/MySQL/Postgres with updates & deletes | **Managed DB connector (CDC)** | Gateway reads change logs; applies to UC tables |
| Files arriving in S3/ADLS/GCS/volume | **Auto Loader** (standard connector) | Scales, exactly-once, schema evolution |
| SQL team, periodic small file batches | **COPY INTO** | Simple, idempotent SQL |
| Source only supported by a partner tool you already use | **Partner connector** (Fivetran etc. via Partner Connect) | Avoid custom code |
| Proprietary REST API | **Notebook + REST** → volume → Auto Loader, orchestrated by Jobs | No connector exists |
| Kafka/Kinesis events | **Structured Streaming** source | Message bus |
| Tiny reference CSV from laptop | **Upload UI** | One-off |

Decision factors named by the guide: **volume, frequency, data types, governance needs**.

### 2.5 — JDBC/ODBC/REST in notebooks

- JDBC read with `partitionColumn`, `lowerBound`, `upperBound`, `numPartitions` for parallelism;
  credentials via `dbutils.secrets.get`.
- REST: `requests` → write JSON to a **volume** (landing) → Auto Loader/COPY INTO to Delta; or create a
  DataFrame directly and `saveAsTable`.
- Orchestrate as job tasks (e.g., task 1 API extract → task 2 pipeline update).

### 2.7 — Semi-structured & unstructured

- JSON with nested structs/arrays: keep raw in bronze (STRUCT/ARRAY or VARIANT), flatten in silver
  using dot notation, `explode`, `from_json`, `:` path syntax.
- Managed connectors land nested SaaS objects as structured/VARIANT columns.
- Unstructured (PDF/images) → volumes; `binaryFile` reader; AI parsing.

### Worked scenarios

1. **Partner drops ~50k JSON files/day into S3; ingest only new ones, cheaply, every 30 minutes.** →
   Auto Loader with file notification/managed file events, `availableNow` in a job scheduled every
   30 minutes (or file-arrival trigger).
2. **Finance analysts (SQL-only) load ~20 CSVs nightly; re-runs must not duplicate.** → `COPY INTO`.
3. **New column `coupon_code` appears; pipeline must pick it up automatically.** → Auto Loader
   `addNewColumns` (expect one failure + restart; jobs retry) with sink `mergeSchema`.
4. **Data contract: unexpected columns must not be loaded, but don't lose them.** → `rescue` mode;
   monitor `_rescued_data`.
5. **Mirror a PostgreSQL orders table including deletes, near-real-time, minimal code.** → Lakeflow
   Connect managed PostgreSQL connector (logical replication).
6. **Ingest Salesforce Opportunities into UC with no code.** → Managed Salesforce connector.
7. **Daily FX rates from a REST API with no connector.** → Notebook task calling API (token from
   secrets) → volume/table; orchestrated by Lakeflow Jobs.
8. **Upload a 2 MB product-mapping CSV once.** → Upload UI → managed table.
9. **Reading a 300M-row table over JDBC takes hours on one connection.** → set `partitionColumn`,
   bounds, `numPartitions` (or use CDC connector for incremental).

### Common traps

| Trap | Reality |
|---|---|
| "COPY INTO reloads all files each run" | It skips already loaded files (unless `force`) |
| "Auto Loader needs streaming 24/7" | `availableNow` runs as scheduled batch |
| "addNewColumns never fails" | It **fails once**, updates schema, succeeds on restart |
| "Auto Loader infers JSON numbers as numbers" | Defaults to **strings** for JSON/CSV unless `inferColumnTypes`/hints |
| "Use JDBC full reload daily for a huge OLTP table" | Use CDC connector (incremental) |
| "Store files in DBFS root" | Use UC **volumes** |

### Must-know checklist

- [ ] Auto Loader vs COPY INTO: scale, tracking, schema handling
- [ ] Four schema evolution modes and their behaviour
- [ ] `availableNow` meaning
- [ ] Directory listing vs file notification
- [ ] When managed connector vs standard connector vs partner vs custom code
- [ ] JDBC parallel read options & secrets
- [ ] Flatten nested JSON (explode, dot, from_json, VARIANT)

Labs: [`labs.md`](domain-2-data-ingestion-and-loading/labs.md) · Practice: [`../practice-questions/domain-2-questions.md`](practice-questions/domain-2-questions.md)


## Batch, Incremental, Streaming & Change Data Capture (CDC) — Concepts Before Tools

> **Appears in:** Foundation for [Associate](README.md) Section 2.1 (batch, streaming, incremental patterns) and [Professional](../data-engineer-professional/README.md) Sections 1.4, 1.7, 1.8, 1.12 (streaming semantics, CDC/SCD) and 2.2–2.3 (CDC ingestion).

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **CDC** | Change data capture — capturing inserts, updates and deletes from a source as a stream of change events. | Keeping a copy in sync without reloading everything. |
| **SCD Type 1 / Type 2** | Slowly changing dimension: Type 1 overwrites old values; Type 2 keeps history with start/end dates per version. | Type 1 for "current state"; Type 2 when you must know what a value was at a past time. |
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Lakehouse** | Data-lake storage + warehouse reliability (via Delta Lake) + one governance layer (Unity Catalog). | One copy of data serving BI, data engineering and AI together. |
| **Checkpoint** | A folder where a stream records which data it has processed and its state. | Lets a stream restart exactly where it stopped, without duplicates or gaps. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Auto Loader** | Databricks' incremental file ingester (`cloudFiles` source): finds and loads only new files from cloud storage. | Ingesting landing-zone files reliably at any scale, with schema inference and evolution. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Kafka / Kinesis** | Message streaming services that carry real-time events. | Common streaming sources for Structured Streaming. |
| **Transaction log** | The `_delta_log` folder of JSON/checkpoint files recording every change to a Delta table. | The source of truth for which files make up each table version — enables ACID and time travel. |
| **Change Data Feed (CDF)** | A Delta feature that records row-level inserts, updates and deletes for each table version. | Lets downstream jobs process only what changed instead of the whole table. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Lakeflow Connect** | Managed connectors that ingest from SaaS apps (Salesforce, Workday…) and databases (SQL Server, Postgres…). | No-code/low-code ingestion with incremental loads handled for you. |
<!-- terms:end -->

### Definition

- **Batch** processing handles a **bounded** dataset at once ("all of yesterday's orders").
- **Incremental** processing handles **only what's new or changed** since the last run — can be
  run as a batch on a schedule or as a stream.
- **Streaming** processes an **unbounded**, continuously arriving dataset, record by record or in
  small micro-batches, with low latency.
- **Change Data Capture (CDC)** is capturing every insert, update, and delete made in a source
  database as a stream of change events, so a target can be kept in sync without re-copying the
  whole table.

### Plain-English Analogy

Keeping a library catalog up to date:

- **Full batch reload** — every night, throw away the catalog and re-type every book. Simple,
  wasteful.
- **Incremental** — every night, only add the books returned or bought today (you remember a
  "last processed" bookmark).
- **Streaming** — a librarian updates the catalog the moment each book crosses the desk.
- **CDC** — instead of re-reading shelves, you subscribe to the front desk's logbook: "10:02
  book X checked out, 10:05 book Y re-shelved, 10:07 book Z discarded" and replay it.

### Purpose

Full reloads become impossibly slow and expensive as data grows. Incremental and streaming
patterns process each record roughly once. CDC lets you mirror operational databases (orders,
accounts) into the lakehouse with deletes and updates applied correctly.

### How It Works

#### The three ingestion patterns compared

```mermaid
flowchart TB
    subgraph B["Full batch"]
        b1[(Source: 100M rows)] -->|"every run reads ALL"| b2[(Target overwritten)]
    end
    subgraph I["Incremental batch"]
        i1[(Source)] -->|"only rows/files after<br/>the last bookmark"| i2[(Target appended/merged)]
        i3["State: checkpoint /<br/>file log / watermark column"] -.-> i1
    end
    subgraph S["Streaming"]
        s1[[Unbounded source<br/>Kafka / files arriving]] -->|"continuous micro-batches"| s2[(Target updated<br/>within seconds)]
        s3["Checkpoint: offsets + state"] -.-> s1
    end
```

The key insight for Databricks: **incremental and streaming are the same engine**. A Structured
Streaming query run with `trigger(availableNow=True)` processes all new data since the last
checkpoint and then **stops** — an *incremental batch*. Run with a processing-time trigger, the
same query keeps running — *streaming*. So "streaming" on the exam often means "incremental with
checkpoints", not necessarily "sub-second".

| | Full batch | Incremental (scheduled) | Continuous streaming |
|---|---|---|---|
| Latency | Hours | Minutes–hours | Seconds |
| Cost | Highest per run | Low | Always-on compute |
| Complexity | Lowest | Medium (needs state) | Highest |
| Typical tool on Databricks | CTAS / `INSERT OVERWRITE` | Auto Loader `availableNow`, `COPY INTO`, triggered pipelines | Continuous pipelines, Structured Streaming |

#### How "what's new" is tracked

| Technique | How it works | Weakness |
|---|---|---|
| **High-water mark column** | `WHERE updated_at > last_max` | Misses deletes; relies on reliable timestamps |
| **File tracking** | Remember which files were already loaded (Auto Loader, `COPY INTO`) | Only for file sources |
| **Offsets** | Remember position in a log (Kafka offsets) | Retention: data may expire before you read it |
| **CDC log** | Read the database's transaction log (binlog, WAL, SQL Server CDC) | Needs connector + permissions |
| **Change Data Feed** | Read row-level changes recorded by a Delta table | Must be enabled on the table |

#### Change Data Capture

```mermaid
sequenceDiagram
    participant App as Application
    participant DB as Source DB (Postgres)
    participant Log as Transaction log (WAL)
    participant C as CDC connector
    participant T as Lakehouse target
    App->>DB: INSERT order 7 (status=new)
    DB->>Log: +I order 7
    App->>DB: UPDATE order 7 status=shipped
    DB->>Log: +U order 7
    App->>DB: DELETE order 3
    DB->>Log: -D order 3
    C->>Log: read changes since last LSN
    C->>T: change events: (7,I),(7,U),(3,D) with sequence numbers
    Note over T: apply in sequence order: upsert 7, delete 3<br/>(SCD1 = overwrite, SCD2 = keep history)
```

A CDC event typically carries: the **key**, the **operation** (insert/update/delete), the **new
values** (and sometimes old values), and a **sequence number or timestamp** (log sequence
number, LSN). The sequence number matters because events can arrive **out of order** — the target
must apply them by sequence, not by arrival. On Databricks:

- **Lakeflow Connect** managed connectors read CDC from SQL Server, MySQL, PostgreSQL, Salesforce,
  etc. (Professional 2.3).
- **AUTO CDC** in declarative pipelines applies change events to a target as SCD Type 1 or 2,
  handling ordering via `SEQUENCE BY` (Professional 1.7, 2.2).

#### Streaming concepts you must know cold

| Concept | Meaning |
|---|---|
| **Event time** | When the event *happened* (timestamp in the record). |
| **Processing time** | When the system *processed* it. |
| **Late data** | Events that arrive after later-timestamped events (network delays, offline phones). |
| **Window** | A time bucket for aggregation: **tumbling** (fixed, non-overlapping, e.g. every 5 min), **sliding** (overlapping, e.g. 10-min window every 5 min), **session** (closes after a gap of inactivity). |
| **Watermark** | "I'll wait this long for late data, then finalize." E.g. `withWatermark("event_time", "10 minutes")` — the engine tracks max event time seen minus 10 minutes; older windows can be finalized and their **state dropped**; even later data is ignored. |
| **State** | What a streaming query must remember between micro-batches (running counts, open windows, dedupe keys). Without a watermark, state grows forever. |
| **Checkpoint** | Durable record of progress (offsets) and state, so a restarted query resumes exactly where it left off. |
| **Output mode** | **Append** (only new final rows), **Update** (rows that changed this batch), **Complete** (whole result each time). |
| **Delivery guarantees** | At-most-once (may lose), at-least-once (may duplicate), **exactly-once** (each record affects the result once — achieved by replayable source + checkpoint + idempotent sink). |
| **Backpressure / rate limiting** | Capping how much is read per batch (`maxFilesPerTrigger`, `maxOffsetsPerTrigger`). |

![Structured Streaming watermark: late data within the watermark threshold updates its window; data later than the watermark is dropped](https://spark.apache.org/docs/latest/img/structured-streaming-watermark-update-mode.png)

*Source: [Spark Structured Streaming Programming Guide](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html). Read the chart left to right: the dashed line is the **watermark** (max event time seen so far minus the 10-minute threshold). A late event whose event time is still **above** the watermark is accepted and updates its window's count; an event whose time is **below** the watermark is too late — it is dropped, because that window's state has already been finalized and cleaned up. This is exactly the tradeoff the Professional exam tests: a longer watermark tolerates more lateness but keeps more state in memory.*

#### Lambda vs Kappa (awareness)

- **Lambda**: separate batch and streaming code paths, merged at serving — double the code.
- **Kappa**: one streaming path, replay the log for reprocessing. Databricks' unified batch/stream
  engine plus Delta make a Kappa-style design natural.

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Structured Streaming's core idea — a stream is a table that keeps growing

![Stream as an unbounded table](https://spark.apache.org/docs/latest/img/structured-streaming-stream-as-a-table.png)

*Source: [Apache Spark docs — getting-started.html](https://spark.apache.org/docs/latest/streaming/getting-started.html)*

**How to read it, step by step**

1. Left: the **data stream** — events arriving over time.
2. Right: the **unbounded input table** — each new event is a new row appended at the bottom.
3. The query you write runs against this table as if it were static; Spark figures out how to process only the new rows each trigger.

**What it means for you:** You write a normal DataFrame/SQL query and Spark runs it incrementally on the new rows — the same code shape for batch and streaming.

**Exam angle:** Associate §2 / Professional §2.

#### Figure 2 — Programming model — input table → query → result table → sink, each trigger

![Structured Streaming programming model](https://spark.apache.org/docs/latest/img/structured-streaming-model.png)

*Source: [Apache Spark docs — getting-started.html](https://spark.apache.org/docs/latest/streaming/getting-started.html)*

**How to read it, step by step**

1. Time runs left → right in **triggers** (1, 2, 3…).
2. At each trigger, new rows enter the **input table**; the **query** updates the **result table**.
3. The **output mode** decides what is written to the sink: **append** (only new result rows), **update** (changed rows), **complete** (whole result).
4. A **checkpoint** location stores progress so a restarted query continues from the last processed offset.

**What it means for you:** Triggers + output modes are the two dials of every streaming write, and the checkpoint is what makes it fault-tolerant (exactly-once to Delta).

**Exam angle:** Associate §2 / Professional §2: `trigger(availableNow=True)` = process everything available then stop (incremental batch); append mode is required for most file/Delta sinks without aggregation.

#### Figure 3 — Reference flow — streaming and change data capture (CDC)

![Spark Structured Streaming architecture on Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-streaming-cdc-05188366dc97a320f5318faacfaf0b1c.png)

*Source: [Databricks docs — lakehouse-architecture/reference#streaming-and-change-data-capture-cdc](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#streaming-and-change-data-capture-cdc)*

**How to read it, step by step**

1. **Left: message queues/streams** — Apache Kafka (or Amazon MSK) and Amazon Kinesis carry events (clicks, IoT readings) and database change events (CDC).
2. **Structured Streaming** (the streaming engine inside Spark, used by both notebooks and Lakeflow pipelines) reads the stream continuously or in micro-batches.
3. **CDC data** flows into **AUTO CDC** (formerly APPLY CHANGES) in a pipeline, which applies inserts/updates/deletes in the right order to a target table (SCD type 1 or 2).
4. **Delta tables in Unity Catalog** are the sink; they are immediately queryable by SQL/BI and can themselves be read as a stream by the next layer.

**What it means for you:** Streaming on Databricks is "the same tables, updated continuously". A Delta table can be both a streaming *sink* and a streaming *source*, which is how bronze → silver → gold stays incremental.

**Exam angle:** Professional §2–3: Kafka/Kinesis → Structured Streaming; ordered upserts from a change feed → AUTO CDC (`SEQUENCE BY`), SCD Type 2 → `STORED AS SCD TYPE 2`.
<!-- visuals:end -->

### Use Cases

| Need | Pattern |
|---|---|
| Finance month-end report | Batch |
| New files land hourly in S3 | Incremental (Auto Loader, availableNow) |
| Fraud detection within seconds | Continuous streaming |
| Mirror the orders table from MySQL incl. deletes | CDC → AUTO CDC SCD1 |
| Keep history of customer attribute changes | CDC → AUTO CDC SCD2 |

### When NOT to stream

- When the business only looks once a day — a scheduled incremental run costs far less than an
  always-on cluster.
- When the source is a small static table — just read it.

### Why It's Important

- **Real world:** choosing incremental instead of full reload often cuts compute cost 10–100×.
- **Exam:** pattern selection is Associate 2.1/2.6; streaming semantics (watermarks, output modes,
  foreachBatch, checkpoints) are Professional 1.12; CDC is Professional 1.7 and 2.2–2.3.

### Hands-on Lab

Run the same Auto Loader stream twice: once with `trigger(availableNow=True)` (observe it stops)
and once with `trigger(processingTime="30 seconds")` (observe it keeps running). Drop a new file
between runs and watch only that file get processed. See Associate
[Domain 2 labs](domain-2-data-ingestion-and-loading/labs.md).

### Exam Tips

- "Only process new data since last run, then shut down to save cost" → **`availableNow`
  trigger** / triggered pipeline.
- "Late events up to 10 minutes must still count; limit state size" → **watermark**.
- "Exactly-once after a failure/restart" → **checkpoint** + replayable source + idempotent sink.
- "Deletes in the source must be reflected" → **CDC**, not a timestamp high-water mark.
- "Events can arrive out of order" → apply by **sequence** column (`SEQUENCE BY`).

### Related Terms

[Structured Streaming](../../01-databricks-fundamentals/streaming/structured-streaming.md) ·
[Auto Loader](../../01-databricks-fundamentals/ingestion/auto-loader.md) ·
[AUTO CDC & SCD](../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) ·
[Lakeflow Connect](../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) ·
[Change Data Feed](../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md)


## Auto Loader (`cloudFiles`) — Incremental File Ingestion, Detection Modes, Schema Inference & Evolution, Rescued Data

> **Appears in:** [Associate](README.md) Sections 2.3 (Auto Loader in batch modes with schema enforcement/evolution), 2.6 (choose ingestion method) · [Professional](../data-engineer-professional/README.md) Sections 1.4 (production streaming with Lakeflow Pipelines and Auto Loader), 2.1 (many formats from cloud storage)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Auto Loader** | Databricks' incremental file ingester (`cloudFiles` source): finds and loads only new files from cloud storage. | Ingesting landing-zone files reliably at any scale, with schema inference and evolution. |
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **Checkpoint** | A folder where a stream records which data it has processed and its state. | Lets a stream restart exactly where it stopped, without duplicates or gaps. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Schema evolution** | Allowing a table's columns to change (e.g. new columns) when new data arrives. | Ingestion keeps working when sources add fields. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
| **Cloud object storage** | Cheap, unlimited file storage in the cloud (Amazon S3 on AWS). | Where all your table data physically lives, in your own cloud account. |
| **External location** | A Unity Catalog object pairing a cloud storage path with a storage credential. | Controls who may read/write files or create tables at that path. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
<!-- terms:end -->

### Definition

**Auto Loader** incrementally and efficiently processes **new files** as they arrive in cloud
storage or UC volumes. It is a Structured Streaming source named **`cloudFiles`** that remembers
which files it has already ingested (in a RocksDB store inside the **checkpoint**), so each file is
processed **exactly once** — whether you run it continuously or as a scheduled batch with
`availableNow`.

### Plain-English Analogy

A **mailroom clerk** with a logbook. Every time mail arrives in the inbox, the clerk logs each
envelope's ID, opens only envelopes not already in the logbook, and files their contents. If new
forms appear with an extra field, the clerk can add a column to the filing system (schema
evolution) — and anything unreadable goes into a "rescued" tray instead of the bin.

### Purpose

Listing a bucket with millions of files on every run and re-reading old files is slow and costly;
hand-tracking "which files did I load?" is error-prone. Auto Loader solves discovery, exactly-once
tracking, schema inference, and schema drift for file sources.

### How It Works

```mermaid
flowchart LR
    subgraph Src["Cloud storage / volume"]
        F1[day1/a.json]
        F2[day1/b.json]
        F3["day2/c.json (new)"]
    end
    subgraph AL["Auto Loader (cloudFiles)"]
        D{"Discovery:<br/>directory listing OR<br/>file notification / file events"}
        CK[("Checkpoint:<br/>RocksDB of seen files<br/>+ stream offsets")]
        SL[("schemaLocation:<br/>inferred schema versions")]
    end
    F3 --> D
    D -->|"only unseen files"| P[Parse + apply schema<br/>+ _rescued_data] --> T[(Delta table: bronze)]
    D <--> CK
    P <--> SL
```

1. **Discovery** finds candidate files: either by **directory listing** (default) or by consuming
   **file events** (file notification mode / managed file events), which avoids listing.
2. The **checkpoint** records which files have been processed → new runs pick up only new files;
   restarts are exactly-once.
3. The first run **infers a schema** from a sample of files and stores it at **`schemaLocation`**;
   later runs reuse it.
4. Files are parsed; values that don't fit the schema go into the **rescued data column**
   (`_rescued_data`) instead of being silently lost.
5. Records are written to a Delta table (usually bronze), with schema evolution behaviour set by
   `cloudFiles.schemaEvolutionMode`.

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Reference flow — batch ingestion and ETL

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

#### Figure 2 — Layers of the ingestion/ETL stack — from fully managed to fully custom

![ETL stack diagram](https://docs.databricks.com/aws/en/assets/images/etl-stack-2654dc0593041b5291eb7434683080c6.png)

*Source: [Databricks docs — ingestion](https://docs.databricks.com/aws/en/ingestion/)*

**How to read it, step by step**

1. **Top (most managed):** Lakeflow Connect managed connectors — point-and-click, Databricks runs it.
2. **Middle:** declarative pipelines (Lakeflow Spark Declarative Pipelines) with Auto Loader / streaming tables — you write the *what*, the engine handles the *how*.
3. **Bottom (most control):** Structured Streaming and Spark code in jobs — you manage checkpoints, retries, scaling.

**What it means for you:** Pick the highest layer that does the job: less code, fewer failure modes, less ops. Drop down a layer only for custom logic the higher one cannot express.

**Exam angle:** Associate §2 / Professional §2: *"minimal operational overhead"* points up the stack; *"custom sink / foreachBatch / fine control"* points down.

#### Figure 3 — Where volumes sit in Unity Catalog

![Unity Catalog object model diagram, focused on volume](https://docs.databricks.com/aws/en/assets/images/object-model-volume-d472dba24dca8002ff629cde896d4753.png)

*Source: [Databricks docs — volumes](https://docs.databricks.com/aws/en/volumes/)*

**How to read it, step by step**

1. Top: **metastore** → **catalog** → **schema** (the same three-level namespace as tables).
2. Inside a schema, a **volume** sits next to tables, views, functions and models.
3. A volume governs **files** (CSV, JSON, images, PDFs, wheels) rather than rows; its path is `/Volumes/<catalog>/<schema>/<volume>/...`.
4. Volumes are *managed* (storage handled by Unity Catalog) or *external* (pointing at an external location you control).

**What it means for you:** Volumes replace DBFS mounts: file access gets the same GRANT-based permissions and auditing as tables. Auto Loader and COPY INTO commonly read landing files from a volume.

**Exam angle:** Associate §1/§2/§7: non-tabular files → **volume**; privileges are `READ VOLUME` / `WRITE VOLUME`; path format `/Volumes/c/s/v/`.
<!-- visuals:end -->

### Key Concepts

#### File detection modes

| Mode | How | Pros | Cons | When |
|---|---|---|---|---|
| **Directory listing** (default) | Lists the input path each micro-batch (optimized incremental listing) | No setup, no extra permissions | Listing cost grows with file count | Few files, POCs, low volume |
| **File notification** | Cloud notifications (S3 → SNS/SQS, Event Grid → Queue, Pub/Sub) consumed by Auto Loader; `cloudFiles.useNotifications = true` | Scales to millions of files; no full listing | Needs cloud permissions to create notification resources | High volume, many files, long-lived streams |
| **Managed file events** (newer) | UC external location tracks file events centrally; `cloudFiles.useManagedFileEvents = true` | Notification-like scalability without per-stream queues | Requires file events enabled on the external location | Recommended for UC external locations |

#### Schema inference & evolution

| Option | Purpose |
|---|---|
| `cloudFiles.format` | `json`, `csv`, `parquet`, `avro`, `orc`, `text`, `binaryFile`, `xml` |
| `cloudFiles.schemaLocation` | Where inferred schema (and its evolution history) is stored — **required for inference** outside pipelines |
| `cloudFiles.inferColumnTypes` | For JSON/CSV infer real types (default: everything as **STRING** for these text formats) |
| `cloudFiles.schemaHints` | Override specific inferred types: `"amount DECIMAL(10,2), ts TIMESTAMP"` |
| `schema(...)` | Provide full schema explicitly (no inference) |
| `cloudFiles.schemaEvolutionMode` | What to do when new columns appear (below) |
| `rescuedDataColumn` | Name of the rescued column (default `_rescued_data`) |

**Schema evolution modes:**

| Mode | New column appears → | Use when |
|---|---|---|
| **`addNewColumns`** (default when no schema provided) | Stream **fails** with `UnknownFieldException`, updates the schema at `schemaLocation`; **on restart** the new column is included | You want new columns automatically, with a restart (jobs auto-retry handles it) |
| **`rescue`** | Schema never evolves; unexpected columns go into `_rescued_data`; stream doesn't fail | Fixed contract, but don't lose data |
| **`failOnNewColumns`** | Stream fails; schema **not** updated until you change it manually | Strict contract; humans must approve |
| **`none`** (default when a schema is provided) | New columns **ignored** (not rescued unless `rescuedDataColumn` set) | Only listed columns matter |

```mermaid
flowchart TD
    N["File arrives with new column 'coupon'"] --> M{"schemaEvolutionMode"}
    M -->|addNewColumns| A["Fail once → schema updated → restart → column added ✅"]
    M -->|rescue| R["No failure; 'coupon' JSON goes to _rescued_data"]
    M -->|failOnNewColumns| F["Fail; manual schema update needed"]
    M -->|none| X["Ignored silently"]
```

**Rescued data column** also captures values with **type mismatches** (e.g. `"abc"` in an INT
column) and **case-mismatched** column names — so bad data is visible, not dropped.

#### Triggers: streaming vs "batch mode" (Associate 2.3)

| Trigger | Behaviour |
|---|---|
| `trigger(availableNow=True)` | Process **all files available now** (in multiple batches, respecting rate limits), then **stop** → incremental batch on a schedule |
| `trigger(processingTime="1 minute")` | Run continuously, micro-batch every minute |
| default (no trigger) | Continuous micro-batches ASAP |

"Auto Loader in batch mode" on the exam = scheduled job with **`availableNow`** (the old
`trigger(once=True)` is deprecated).

#### Rate limiting

`cloudFiles.maxFilesPerTrigger` (default 1000), `cloudFiles.maxBytesPerTrigger` — cap each batch.

#### Other useful options

| Option | Use |
|---|---|
| `cloudFiles.includeExistingFiles` | Default true — process files already in the path at first start |
| `cloudFiles.allowOverwrites` | Re-process files overwritten in place |
| `pathGlobFilter` / glob in path | Only matching files |
| `cloudFiles.cleanSource` | Move/delete source files after processing (retention) |
| `header`, `sep`, `multiLine` | Format options (CSV/JSON) |
| `_metadata` column | `_metadata.file_path`, `file_name`, `file_modification_time` for lineage |

### Code You Should Recognize

```python
(spark.readStream
   .format("cloudFiles")
   .option("cloudFiles.format", "json")
   .option("cloudFiles.schemaLocation", "/Volumes/main/bronze/_schemas/orders")
   .option("cloudFiles.inferColumnTypes", "true")
   .option("cloudFiles.schemaHints", "amount DECIMAL(12,2)")
   .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
   .load("/Volumes/main/raw/landing/orders/")
   .select("*", "_metadata.file_path")
 .writeStream
   .option("checkpointLocation", "/Volumes/main/bronze/_checkpoints/orders")
   .option("mergeSchema", "true")                 # let the Delta sink accept new columns
   .trigger(availableNow=True)
   .toTable("main.bronze.orders"))
```

In a **Lakeflow Spark Declarative Pipeline**, checkpoints and schema locations are managed for you:

```sql
CREATE OR REFRESH STREAMING TABLE bronze_orders
AS SELECT *, _metadata.file_path AS source_file
FROM STREAM read_files('/Volumes/main/raw/landing/orders/', format => 'json',
                        schemaHints => 'amount DECIMAL(12,2)');
```

```python
from pyspark import pipelines as dp

@dp.table(comment="Raw orders")
def bronze_orders():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .load("/Volumes/main/raw/landing/orders/"))
```

### Auto Loader vs COPY INTO vs plain file stream

| | **Auto Loader** | **COPY INTO** | `readStream.format("json")` (plain) |
|---|---|---|---|
| Interface | Streaming (`cloudFiles`) | SQL command | Streaming |
| Scale (files) | Millions+ (notifications) | Thousands | Lists every batch, poor at scale |
| Exactly-once tracking | Checkpoint (RocksDB) | Table-level load history | Checkpoint |
| Schema inference/evolution | ✅ rich, rescue | Basic (`mergeSchema`) | Manual |
| Run style | Continuous or availableNow | Re-runnable batch, idempotent | Streaming |
| Best for | **Default for file ingestion**, growing directories, pipelines | Simple SQL-only ad hoc/scheduled loads, smaller volumes | — |

### Use Cases

- Partner drops thousands of JSON files per hour into S3 → Auto Loader with file events,
  `availableNow` every 15 minutes.
- IoT CSVs with occasional new columns → `addNewColumns` + `_rescued_data` monitoring.
- Production bronze ingestion inside a declarative pipeline.

### When NOT to use

- Database tables or SaaS sources → Lakeflow Connect / JDBC, not file ingestion.
- One-off load of a few files → `COPY INTO`, `read_files`, or upload UI.
- Kafka/Kinesis → Structured Streaming Kafka/Kinesis sources.

### Why It's Important

- **Exam:** Associate 2.3 and 2.6; Professional 1.4. Expect: modes, `schemaLocation`,
  `availableNow`, `_rescued_data`, evolution mode behaviours, Auto Loader vs COPY INTO.

### Pricing

Compute used by the stream/job; file notification mode reduces cloud listing API costs.

### Hands-on Lab

Drop 2 JSON files into a volume, run the Auto Loader code with `availableNow`, add a third file with a
new column, re-run (observe the failure + schema update with `addNewColumns`), re-run again (column
appears). See [Associate Domain 2 labs](domain-2-data-ingestion-and-loading/labs.md).

### Exam Tips

- "Incrementally ingest **new files**, millions of files, exactly-once" → **Auto Loader**.
- "Run on a schedule, process what's there, then stop" → **`trigger(availableNow=True)`**.
- `addNewColumns` → **fails then evolves on restart**. `rescue` → never fails, extras in
  `_rescued_data`. `failOnNewColumns` → fails, manual fix. `none` → ignore.
- JSON/CSV inferred as **strings** unless `inferColumnTypes` or hints.
- Need **schemaLocation** for inference (outside pipelines) and **checkpointLocation** for progress.

### Related Terms

[COPY INTO & file ingestion](../../01-databricks-fundamentals/ingestion/copy-into-and-file-ingestion.md) · [Structured Streaming](../../01-databricks-fundamentals/streaming/structured-streaming.md) ·
[Declarative pipelines](../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [Volumes](../../01-databricks-fundamentals/platform/workspace-notebooks-and-volumes.md)


## COPY INTO, `read_files`, CTAS from Files, and Upload UI — Batch & Idempotent File Loading

> **Appears in:** [Associate](README.md) Sections 2.1 (local files), 2.2 (COPY INTO to incrementally load from cloud storage into UC tables), 2.6 · [Professional](../data-engineer-professional/README.md) Section 2.1 (formats)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **COPY INTO** | A SQL command that loads files from a location into a table, skipping files already loaded. | Simple, idempotent batch file loads (thousands of files) without streaming. |
| **Idempotent** | Safe to run more than once with the same result (no duplicates). | Retries and re-runs don't corrupt data. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **Parquet** | A columnar file format (stores data column by column, compressed). | Fast analytics — queries read only the columns they need. Delta tables are made of Parquet files. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Streaming table** | A Delta table fed by a stream; each run processes only new input rows. | Incremental ingestion (append-only or CDC) with exactly-once guarantees. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Auto Loader** | Databricks' incremental file ingester (`cloudFiles` source): finds and loads only new files from cloud storage. | Ingesting landing-zone files reliably at any scale, with schema inference and evolution. |
| **Checkpoint** | A folder where a stream records which data it has processed and its state. | Lets a stream restart exactly where it stopped, without duplicates or gaps. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Lakeflow Connect** | Managed connectors that ingest from SaaS apps (Salesforce, Workday…) and databases (SQL Server, Postgres…). | No-code/low-code ingestion with incremental loads handled for you. |
<!-- terms:end -->

### Definition

- **`COPY INTO`** is a SQL command that loads files from a cloud/volume path into a Delta table,
  **skipping files it has already loaded** — so re-running it is safe (idempotent) and loads only
  new files.
- **`read_files`** is a SQL table-valued function that reads files (CSV, JSON, Parquet, Avro, ORC,
  XML, text, binary) with schema inference — usable in `SELECT`, CTAS, and (with `STREAM`) in
  streaming tables.
- **Upload data UI** creates a table (or volume file) from a local file.

### Plain-English Analogy

`COPY INTO` is a **receiving dock with a stamped-delivery list**: each delivery run, the dock checks
the list, unloads only crates not already stamped, and stamps them. Run it ten times — nothing
gets unloaded twice.

### How It Works

```mermaid
sequenceDiagram
    participant J as Scheduled job (SQL)
    participant C as COPY INTO
    participant T as Target Delta table
    participant P as /Volumes/.../landing/
    J->>C: run (day 1)
    C->>P: list files a.csv, b.csv
    C->>T: load a, b, record them in table load metadata
    J->>C: run (day 2)
    C->>P: list a, b, c
    C->>T: load only c (a, b already loaded)
    J->>C: re-run day 2 by mistake
    C->>T: nothing to load ✅ idempotent
```

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Layers of the ingestion/ETL stack — from fully managed to fully custom

![ETL stack diagram](https://docs.databricks.com/aws/en/assets/images/etl-stack-2654dc0593041b5291eb7434683080c6.png)

*Source: [Databricks docs — ingestion](https://docs.databricks.com/aws/en/ingestion/)*

**How to read it, step by step**

1. **Top (most managed):** Lakeflow Connect managed connectors — point-and-click, Databricks runs it.
2. **Middle:** declarative pipelines (Lakeflow Spark Declarative Pipelines) with Auto Loader / streaming tables — you write the *what*, the engine handles the *how*.
3. **Bottom (most control):** Structured Streaming and Spark code in jobs — you manage checkpoints, retries, scaling.

**What it means for you:** Pick the highest layer that does the job: less code, fewer failure modes, less ops. Drop down a layer only for custom logic the higher one cannot express.

**Exam angle:** Associate §2 / Professional §2: *"minimal operational overhead"* points up the stack; *"custom sink / foreachBatch / fine control"* points down.

#### Figure 2 — Where volumes sit in Unity Catalog

![Unity Catalog object model diagram, focused on volume](https://docs.databricks.com/aws/en/assets/images/object-model-volume-d472dba24dca8002ff629cde896d4753.png)

*Source: [Databricks docs — volumes](https://docs.databricks.com/aws/en/volumes/)*

**How to read it, step by step**

1. Top: **metastore** → **catalog** → **schema** (the same three-level namespace as tables).
2. Inside a schema, a **volume** sits next to tables, views, functions and models.
3. A volume governs **files** (CSV, JSON, images, PDFs, wheels) rather than rows; its path is `/Volumes/<catalog>/<schema>/<volume>/...`.
4. Volumes are *managed* (storage handled by Unity Catalog) or *external* (pointing at an external location you control).

**What it means for you:** Volumes replace DBFS mounts: file access gets the same GRANT-based permissions and auditing as tables. Auto Loader and COPY INTO commonly read landing files from a volume.

**Exam angle:** Associate §1/§2/§7: non-tabular files → **volume**; privileges are `READ VOLUME` / `WRITE VOLUME`; path format `/Volumes/c/s/v/`.

#### Figure 3 — Storage credentials → external locations → cloud storage paths

![Relationship between storage credentials, external locations, and cloud storage](https://docs.databricks.com/aws/en/assets/images/external-locations-overview-b859ea8737cef28752918431fd816730.png)

*Source: [Databricks docs — connect/unity-catalog/cloud-storage](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/)*

**How to read it, step by step**

1. A **storage credential** wraps an AWS **IAM role** that is allowed to read/write certain S3 buckets.
2. An **external location** = *one S3 path* + *one storage credential*. Several external locations can reuse the same credential.
3. Users never see the IAM role; they are granted privileges on the external location (`READ FILES`, `WRITE FILES`, `CREATE EXTERNAL TABLE`, `CREATE EXTERNAL VOLUME`).
4. External tables and external volumes must live under a path covered by an external location.

**What it means for you:** This two-object design separates *who can authenticate to AWS* (admins manage credentials) from *who can use which folder* (GRANTs on external locations).

**Exam angle:** Associate §7 / Professional §6–7: to create an external table on `s3://bucket/path` you need an **external location** covering that path and `CREATE EXTERNAL TABLE` on it.
<!-- visuals:end -->

### Code You Should Recognize

```sql
-- Target can be created empty; schema evolves from the files with mergeSchema
CREATE TABLE IF NOT EXISTS main.bronze.sales;

COPY INTO main.bronze.sales
FROM '/Volumes/main/raw/landing/sales/'
FILEFORMAT = CSV
PATTERN = '*.csv'
FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true', 'mergeSchema' = 'true')
COPY_OPTIONS ('mergeSchema' = 'true');

-- Transform during load
COPY INTO main.bronze.events
FROM (SELECT *, _metadata.file_path AS src, current_timestamp() AS ingested_at
      FROM '/Volumes/main/raw/landing/events/')
FILEFORMAT = JSON;

-- Reload everything regardless of history (e.g., after truncation)
COPY INTO main.bronze.sales FROM '...' FILEFORMAT = CSV COPY_OPTIONS ('force' = 'true');
```

| Option | Meaning |
|---|---|
| `FILEFORMAT` | CSV, JSON, AVRO, ORC, PARQUET, TEXT, BINARYFILE, XML |
| `PATTERN` / `FILES` | Glob filter / explicit file list |
| `FORMAT_OPTIONS` | Reader options (`header`, `sep`, `inferSchema`, `multiLine`, `mergeSchema`) |
| `COPY_OPTIONS ('mergeSchema'='true')` | Evolve table schema with new columns |
| `COPY_OPTIONS ('force'='true')` | Disable idempotency — reload already-loaded files |
| `VALIDATE n ROWS` / `VALIDATE ALL` | Dry-run parse check without loading |

#### `read_files` and querying files directly

```sql
SELECT * FROM read_files('/Volumes/main/raw/landing/sales/',
                         format => 'csv', header => true, schemaHints => 'amount DOUBLE');

CREATE OR REPLACE TABLE main.bronze.sales_snapshot AS
SELECT * FROM read_files('/Volumes/main/raw/landing/sales/', format => 'csv', header => true);

-- path-based shorthand (no options)
SELECT * FROM parquet.`/Volumes/main/raw/landing/p/`;
SELECT * FROM json.`/Volumes/main/raw/landing/events/`;
SELECT * FROM text.`/Volumes/main/raw/logs/`;
SELECT * FROM binaryFile.`/Volumes/main/raw/pdfs/`;      -- path, modificationTime, length, content
```

Note CTAS from files re-reads **everything** each time (full refresh) — fine for snapshots, not for
growing directories.

#### Upload data (Associate 2.1 — local files)

**New → Add data → Upload files**: drag a CSV/TSV/JSON/Avro/Parquet/text file → preview →
choose catalog/schema/table name → creates a **managed Delta table**. Or upload to a **volume** for
later processing. Size limits apply (meant for small reference files: lookup tables, mappings).

### COPY INTO vs Auto Loader — choose (Associate 2.6)

```mermaid
flowchart TD
    A["Files in cloud storage/volume"] --> B{"Thousands of files or fewer,<br/>SQL-only team, simple schedule?"}
    B -->|yes| C["COPY INTO"]
    B -->|"millions of files / continuous /<br/>schema drift / pipelines"| D["Auto Loader"]
    A --> E{"One-time snapshot<br/>or exploration?"}
    E -->|yes| F["read_files / CTAS / upload UI"]
```

| | COPY INTO | Auto Loader |
|---|---|---|
| Language | SQL | Python/SQL (via streaming tables / `read_files` STREAM) |
| File tracking | In target table's metadata | In stream checkpoint |
| Scale | Thousands of files | Millions (notification/file events) |
| Schema drift | `mergeSchema` | Full evolution modes + rescued data |
| Run model | Batch command | Stream (continuous or availableNow) |

### Use Cases

- Finance team's SQL-only nightly load of ~200 CSVs → `COPY INTO` from a SQL task.
- One-off import of a 5 MB mapping file → Upload UI.
- Ad-hoc exploration of a partner's Parquet export → `read_files`.

### When NOT to use

- Very high file counts or continuous arrival → Auto Loader.
- Database/SaaS sources → Lakeflow Connect.

### Why It's Important

- **Exam:** Associate 2.2 explicitly; idempotency and `force` option are common traps.

### Hands-on Lab

Run `COPY INTO` twice on the same folder (second run loads 0 rows), add a file, run again (loads 1),
then use `VALIDATE 10 ROWS`. See
[Associate Domain 2 labs](domain-2-data-ingestion-and-loading/labs.md).

### Exam Tips

- `COPY INTO` is **idempotent** — re-running skips loaded files; `force = true` reloads.
- New columns → `mergeSchema` in `COPY_OPTIONS`.
- CTAS over a directory = full re-read every time; not incremental.

### Related Terms

[Auto Loader](../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Lakeflow Connect](../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Volumes](../../01-databricks-fundamentals/platform/workspace-notebooks-and-volumes.md)


## Lakeflow Connect — Managed & Standard Connectors, Database CDC (SQL Server, MySQL, PostgreSQL), SaaS, JDBC/REST, Message Buses

> **Appears in:** [Associate](README.md) Sections 2.1, 2.4, 2.5, 2.6, 2.7 · [Professional](../data-engineer-professional/README.md) Sections 2.1 (Kafka/Kinesis/Pub/Sub), 2.3 (CDC from SQL Server, MySQL, PostgreSQL)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Lakeflow Connect** | Managed connectors that ingest from SaaS apps (Salesforce, Workday…) and databases (SQL Server, Postgres…). | No-code/low-code ingestion with incremental loads handled for you. |
| **CDC** | Change data capture — capturing inserts, updates and deletes from a source as a stream of change events. | Keeping a copy in sync without reloading everything. |
| **Kafka / Kinesis** | Message streaming services that carry real-time events. | Common streaming sources for Structured Streaming. |
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Streaming table** | A Delta table fed by a stream; each run processes only new input rows. | Incremental ingestion (append-only or CDC) with exactly-once guarantees. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Schema evolution** | Allowing a table's columns to change (e.g. new columns) when new data arrives. | Ingestion keeps working when sources add fields. |
| **Auto Loader** | Databricks' incremental file ingester (`cloudFiles` source): finds and loads only new files from cloud storage. | Ingesting landing-zone files reliably at any scale, with schema inference and evolution. |
| **Privilege / GRANT** | A permission (e.g. `SELECT`, `MODIFY`, `USE CATALOG`) given to a user, group or service principal with `GRANT`. | Controls who can see or change which data. |
| **SCD Type 1 / Type 2** | Slowly changing dimension: Type 1 overwrites old values; Type 2 keeps history with start/end dates per version. | Type 1 for "current state"; Type 2 when you must know what a value was at a past time. |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **Checkpoint** | A folder where a stream records which data it has processed and its state. | Lets a stream restart exactly where it stopped, without duplicates or gaps. |
<!-- terms:end -->

### Definition

**Lakeflow Connect** is Databricks' family of ingestion connectors that bring data from
enterprise sources into **Unity Catalog tables**:

- **Managed connectors** — fully managed, UI/API-configured ingestion from **SaaS apps**
  (Salesforce, Workday, ServiceNow, Google Analytics, SharePoint, …) and **databases** (SQL
  Server, MySQL, PostgreSQL, Oracle…) including **CDC**; they create and run an ingestion
  **pipeline** that lands streaming tables, handling incremental reads, schema evolution, retries.
- **Standard connectors** — source connectors you use in your own code/pipelines: **Auto Loader**
  and cloud storage, **Kafka**, **Kinesis**, **Pub/Sub**, Event Hubs, **SFTP**, **JDBC**, etc.
- Plus **file upload** and **Partner Connect** integrations (Fivetran etc.).

### Plain-English Analogy

Managed connectors are a **courier subscription** — you say "pick up from Salesforce daily, deliver
to my warehouse" and the courier handles the route, schedule, and lost-package retries. Standard
connectors are **renting a van** — you control the route in your own code.

### Purpose

Hand-written extraction (API pagination, rate limits, auth refresh, CDC log reading, schema drift)
is a huge maintenance burden. Managed connectors move that burden to Databricks; standard
connectors give flexibility where needed.

### How It Works

```mermaid
flowchart LR
    subgraph Sources
        SF[Salesforce / Workday<br/>ServiceNow / GA4]
        DB[(SQL Server / MySQL /<br/>PostgreSQL)]
        MQ[[Kafka / Kinesis /<br/>Pub/Sub / Event Hubs]]
        FS[[S3 / ADLS / GCS /<br/>volumes / SFTP]]
        API[REST APIs / JDBC]
    end
    subgraph Managed["Managed connectors (UI/API, no code)"]
        GW["Ingestion gateway<br/>(DB sources: reads CDC/<br/>change tracking, stages changes)"]
        IP["Ingestion pipeline<br/>(serverless) → streaming tables"]
    end
    subgraph Standard["Standard connectors (your code)"]
        ALo[Auto Loader]
        SS[Structured Streaming<br/>Kafka/Kinesis sources]
        NB[Notebook: JDBC / requests<br/>→ volume or table]
    end
    SF --> IP
    DB --> GW --> IP
    MQ --> SS
    FS --> ALo
    API --> NB
    IP & ALo & SS & NB --> UC[(Unity Catalog<br/>Delta tables)]
```

#### Database CDC with managed connectors (Professional 2.3)

```mermaid
sequenceDiagram
    participant DB as SQL Server / MySQL / Postgres
    participant GW as Ingestion gateway (classic/serverless compute, near source network)
    participant STG as Staging (UC volume)
    participant PL as Ingestion pipeline (serverless)
    participant T as Target streaming tables (SCD1/SCD2)
    Note over DB: Prereqs: SQL Server CDC or change tracking enabled<br/>MySQL binlog (ROW format), Postgres logical replication slot + publication
    GW->>DB: initial snapshot + continuous change capture
    GW->>STG: write change batches
    PL->>STG: read staged changes on schedule
    PL->>T: apply changes (upsert/delete, optional SCD Type 2 history)
```

Key setup points:

| Source | Change capture prerequisite |
|---|---|
| **SQL Server** | Enable **CDC** or **change tracking** on DB/tables; user with required permissions |
| **MySQL** | **Binary log** enabled, `binlog_format=ROW`, `binlog_row_image=FULL`; replication privileges |
| **PostgreSQL** | **Logical replication** (`wal_level=logical`), **replication slot** + **publication**; REPLICA IDENTITY for updates/deletes |
| All | **Connection** object in UC with credentials; network path from the gateway to the DB |

Components: a **UC connection** (credentials), an **ingestion gateway** (continuously extracts
snapshot + changes, stages them), and an **ingestion pipeline** (applies changes to target
streaming tables on a schedule). Targets can keep **SCD Type 1** (current state) or **SCD Type 2**
(history).

#### SaaS managed connectors

Configure in UI (**Data ingestion → connector**) or API/bundles: pick a connection (OAuth), choose
objects/tables, destination catalog/schema, schedule. Incremental reads use the source's cursors
(e.g. `SystemModstamp`). Schema changes are handled automatically (new columns added).

#### Message buses (Professional 2.1)

```python
kafka_df = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "broker1:9092")
    .option("subscribe", "orders")
    .option("startingOffsets", "latest")
    .load()
    .selectExpr("CAST(key AS STRING) k", "CAST(value AS STRING) v", "topic", "partition", "offset", "timestamp"))

parsed = kafka_df.select(F.from_json("v", order_schema).alias("o")).select("o.*")

kinesis_df = (spark.readStream.format("kinesis")
    .option("streamName", "clicks").option("region", "us-east-1")
    .option("initialPosition", "latest").load())          # data column is binary → cast/parse

# Pub/Sub: format("pubsub") with subscriptionId/topicId/projectId options
```

Kafka value is **binary** → `CAST(value AS STRING)` then `from_json` (or Avro decode with schema
registry). Offsets are tracked in the **checkpoint**.

#### JDBC / ODBC / REST in notebooks (Associate 2.5)

```python
jdbc_df = (spark.read.format("jdbc")
    .option("url", "jdbc:postgresql://erp:5432/erp")
    .option("dbtable", "public.invoices")             # or .option("query", "SELECT ...")
    .option("user", dbutils.secrets.get("erp", "user"))
    .option("password", dbutils.secrets.get("erp", "pw"))
    .option("partitionColumn", "invoice_id").option("lowerBound", 1)
    .option("upperBound", 10_000_000).option("numPartitions", 16)   # parallel reads
    .load())
jdbc_df.write.mode("overwrite").saveAsTable("main.bronze.invoices")

import requests, json
resp = requests.get("https://api.example.com/v1/rates", headers={"Authorization": f"Bearer {dbutils.secrets.get('api','token')}"})
dbutils.fs.put(f"/Volumes/main/raw/landing/rates/{run_date}.json", json.dumps(resp.json()), overwrite=True)
# ...then Auto Loader / COPY INTO picks the file up; orchestrate both steps in Lakeflow Jobs
```

Without `partitionColumn/lowerBound/upperBound/numPartitions`, a JDBC read uses **one** connection
— slow for big tables.

#### Choosing an ingestion method (Associate 2.6)

| Source & need | Best choice |
|---|---|
| SaaS app (Salesforce, Workday) with no code, governed | **Lakeflow Connect managed connector** |
| Operational DB with inserts/updates/deletes, near-real-time | **Managed DB connector (CDC)** |
| Files landing continuously in object storage | **Auto Loader** (standard) |
| Occasional SQL-based file loads | **COPY INTO** |
| Kafka/Kinesis/Pub/Sub events | **Structured Streaming** source (or pipelines) |
| Niche API with no connector | **Notebook + REST/JDBC**, orchestrated by Lakeflow Jobs |
| Source supported only by a partner tool already licensed | **Partner connector** (Fivetran, etc.) |
| Query in place, no copy | **Lakehouse Federation** (not ingestion) |
| Small local reference file | **Upload UI** |

Decision factors named by the guide: **volume, frequency, data types, governance needs**.

#### Semi-structured & unstructured (Associate 2.7)

- JSON/nested data from SaaS/managed connectors lands as Delta with `STRUCT`/`ARRAY` or `VARIANT`
  columns; flatten in silver (explode, dot notation, `from_json`).
- Unstructured (PDFs, images) → volumes, `binaryFile` reader, AI functions (`ai_parse_document`)
  for extraction.

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Reference flow — built-in ingestion with Lakeflow Connect

![Ingestion with Lakeflow Connect on Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-lakeflow-56b0ca399d2f5024cc9348ea21dc21b8.png)

*Source: [Databricks docs — lakehouse-architecture/reference#built-in-ingestion-from-saas-apps-and-databases-with-lakeflow-connect](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#built-in-ingestion-from-saas-apps-and-databases-with-lakeflow-connect)*

**How to read it, step by step**

1. **Left: the sources** — enterprise SaaS applications (e.g. Salesforce, Workday, ServiceNow) and operational databases (e.g. SQL Server, PostgreSQL, MySQL).
2. **The Lakeflow Connect box** is the managed connector. For SaaS sources it calls the vendor's API; for databases it reads the change log through an **ingestion gateway** (CDC = change data capture, i.e. "send me only the rows that changed").
3. **Arrow into Delta tables governed by Unity Catalog.** The connector writes *streaming tables* — the landing (bronze) layer — and every table is registered in Unity Catalog, so permissions and lineage exist from the first row.
4. **Downstream** the same tables feed the usual pipeline → SQL/BI → AI path; nothing about the rest of the stack changes because the data came from a connector.

**What it means for you:** Lakeflow Connect replaces "write your own API-polling script" for common sources. You configure a connection and pick objects; Databricks runs and monitors the pipeline, handles incremental loads and schema changes, and you are billed as serverless pipeline compute.

**Exam angle:** Associate §2 / Professional §2: *"ingest from Salesforce/SQL Server with minimal code"* → **Lakeflow Connect** (managed connector), not Auto Loader (files) and not JDBC in a notebook.

#### Figure 2 — Lakeflow Connect — how a SaaS connector pipeline runs

![Pipeline orchestration diagram for SaaS connectors](https://docs.databricks.com/aws/en/assets/images/saas-connector-orchestration-18ab6ef96dab616bb8d5bfb122f33bd9.png)

*Source: [Databricks docs — ingestion/lakeflow-connect](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/)*

**How to read it, step by step**

1. A **connection** in Unity Catalog stores the SaaS credentials (OAuth).
2. An **ingestion pipeline** calls the SaaS API and writes **streaming tables** in a destination catalog/schema.
3. A **job** (schedule) triggers the pipeline; each run pulls only new/changed records.

**What it means for you:** For SaaS sources there is no gateway — the pipeline talks to the vendor API directly on serverless compute.

**Exam angle:** Associate §2: SaaS connector = connection + ingestion pipeline (+ schedule).

#### Figure 3 — Lakeflow Connect — how a database connector runs (gateway + pipeline)

![Pipeline orchestration diagram for database connectors](https://docs.databricks.com/aws/en/assets/images/database-connector-orchestration-d6d9fba6b1a6b61da413e0d800334d40.png)

*Source: [Databricks docs — ingestion/lakeflow-connect](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/)*

**How to read it, step by step**

1. An **ingestion gateway** runs **continuously** as its own task on classic compute near the database; it reads the change log (CDC) and snapshots.
2. It stages changes in a Unity Catalog **volume**.
3. A separate **ingestion pipeline** (scheduled, serverless) applies the staged changes to destination **streaming tables**.

**What it means for you:** Two parts because the database must be read continuously (so no changes are lost from its log) while applying changes can be batched to save cost.

**Exam angle:** Associate §2 / Professional §2: database connectors need a **gateway** (always-on) + **ingestion pipeline**; the source must have CDC/change tracking enabled.

#### Figure 4 — Layers of the ingestion/ETL stack — from fully managed to fully custom

![ETL stack diagram](https://docs.databricks.com/aws/en/assets/images/etl-stack-2654dc0593041b5291eb7434683080c6.png)

*Source: [Databricks docs — ingestion](https://docs.databricks.com/aws/en/ingestion/)*

**How to read it, step by step**

1. **Top (most managed):** Lakeflow Connect managed connectors — point-and-click, Databricks runs it.
2. **Middle:** declarative pipelines (Lakeflow Spark Declarative Pipelines) with Auto Loader / streaming tables — you write the *what*, the engine handles the *how*.
3. **Bottom (most control):** Structured Streaming and Spark code in jobs — you manage checkpoints, retries, scaling.

**What it means for you:** Pick the highest layer that does the job: less code, fewer failure modes, less ops. Drop down a layer only for custom logic the higher one cannot express.

**Exam angle:** Associate §2 / Professional §2: *"minimal operational overhead"* points up the stack; *"custom sink / foreachBatch / fine control"* points down.
<!-- visuals:end -->

### Use Cases

- Salesforce Accounts/Opportunities every 30 min into `bronze_crm` → managed connector.
- Orders DB in PostgreSQL mirrored with deletes → managed CDC connector, SCD1 target.
- Clickstream from Kafka → streaming table.

### When NOT to use

- Managed connector for a source it doesn't support → standard connectors/partners.
- JDBC full-table re-reads of 500M-row tables daily → CDC connector instead.

### Why It's Important

- **Exam:** Associate Section 2 is **21%**; Professional 2.3 names exact DBs.

### Hands-on Lab

Free Edition may not include all managed connectors; practise standard connectors: a REST call →
volume → Auto Loader, and a JDBC read of a public dataset if reachable. See
[Associate Domain 2 labs](domain-2-data-ingestion-and-loading/labs.md).

### Exam Tips

- "No-code, managed, SaaS/DB source, incremental, schema evolution" → **managed connector**.
- DB CDC prerequisites: SQL Server **CDC/change tracking**; MySQL **binlog ROW**; Postgres
  **logical replication slot + publication**.
- Kafka `value` is **binary** — cast/parse.
- JDBC parallelism → `partitionColumn/lowerBound/upperBound/numPartitions`.
- Secrets via `dbutils.secrets.get`, never hard-coded.

### Related Terms

[Auto Loader](../../01-databricks-fundamentals/ingestion/auto-loader.md) · [COPY INTO](../../01-databricks-fundamentals/ingestion/copy-into-and-file-ingestion.md) ·
[Structured Streaming](../../01-databricks-fundamentals/streaming/structured-streaming.md) · [AUTO CDC](../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) ·
[Federation](../../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md)


## Workspace, Notebooks, dbutils, Widgets, Secrets & Unity Catalog Volumes

> **Appears in:** [Associate](README.md) Sections 1, 2.1 (import local files), 2.5 (notebooks with JDBC/REST) · [Professional](../data-engineer-professional/README.md) Sections 1.1, 8.4

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Secret** | A securely stored value (password, token) read in code with `dbutils.secrets.get`. | Keeps credentials out of code and logs. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **Git folder** | A workspace folder linked to a Git repository (formerly Repos). | Version control, branches and pull requests for notebooks and code. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Driver** | The "manager" machine in a cluster: runs your program and splits the work into tasks. | Coordinates the workers. If you pull too much data back to it (e.g. `collect()`), it runs out of memory. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **External location** | A Unity Catalog object pairing a cloud storage path with a storage credential. | Controls who may read/write files or create tables at that path. |
<!-- terms:end -->

### Definition

The **workspace** is the browser-based environment where you organise and run work: **notebooks**
(cells of Python/SQL/Scala/R/Markdown), **workspace files** (`.py`, `.yml`, etc.), **Git folders**,
queries, dashboards, jobs, and pipelines. **Volumes** are Unity Catalog objects that govern
**non-tabular files** (CSV drops, images, PDFs, wheels) in cloud storage under a path like
`/Volumes/<catalog>/<schema>/<volume>/...`.

### Plain-English Analogy

The workspace is your **office**: desks (notebooks), filing cabinets (workspace files and Git
folders), and the intercom to the factory floor (compute). A **volume** is a **locked storeroom
registered with building security** (Unity Catalog) — only people on the access list can open it,
and every entry is logged.

### Purpose

Notebooks make iterative development and collaboration fast; volumes give files the same
governance tables get, replacing the legacy, ungoverned DBFS mounts.

### How It Works

```mermaid
flowchart LR
    subgraph WS["Workspace"]
        NB[Notebook<br/>%python %sql %md]
        WF[Workspace files<br/>.py modules, configs]
        GF[Git folder]
    end
    NB -->|attached to| C[Compute]
    C -->|reads/writes tables| T[(UC tables)]
    C -->|reads/writes files| V[/"/Volumes/main/raw/landing/"/]
    V --> UC{{Unity Catalog checks<br/>READ VOLUME / WRITE VOLUME}}
    UC --> S[(Cloud storage)]
```

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — A Databricks notebook in action (animated)

![Demo of Databricks notebook](https://assets.docs.databricks.com/_static/images/notebooks/notebook-demo.gif)

*Source: [Databricks docs — notebooks](https://docs.databricks.com/aws/en/notebooks/)*

**How to read it, step by step**

1. **Cells** hold code (Python, SQL, Scala, R) or Markdown; each cell runs on the attached compute and shows its result below.
2. **Language magic commands** (`%sql`, `%python`, `%md`, `%run`) let you mix languages in one notebook.
3. **Results** render as tables with built-in charts and download options.
4. The **compute selector** at the top shows what the notebook is attached to (serverless or a cluster).

**What it means for you:** A notebook is your interactive workbench: explore data, build transformations, and later schedule the same notebook as a job task.

**Exam angle:** Associate §1/§3: `%run` includes another notebook; `dbutils.widgets` parameterize notebooks for jobs; notebooks are versioned with Git folders.

#### Figure 2 — Where volumes sit in Unity Catalog

![Unity Catalog object model diagram, focused on volume](https://docs.databricks.com/aws/en/assets/images/object-model-volume-d472dba24dca8002ff629cde896d4753.png)

*Source: [Databricks docs — volumes](https://docs.databricks.com/aws/en/volumes/)*

**How to read it, step by step**

1. Top: **metastore** → **catalog** → **schema** (the same three-level namespace as tables).
2. Inside a schema, a **volume** sits next to tables, views, functions and models.
3. A volume governs **files** (CSV, JSON, images, PDFs, wheels) rather than rows; its path is `/Volumes/<catalog>/<schema>/<volume>/...`.
4. Volumes are *managed* (storage handled by Unity Catalog) or *external* (pointing at an external location you control).

**What it means for you:** Volumes replace DBFS mounts: file access gets the same GRANT-based permissions and auditing as tables. Auto Loader and COPY INTO commonly read landing files from a volume.

**Exam angle:** Associate §1/§2/§7: non-tabular files → **volume**; privileges are `READ VOLUME` / `WRITE VOLUME`; path format `/Volumes/c/s/v/`.
<!-- visuals:end -->

### Key Concepts

#### Notebooks

| Feature | Detail |
|---|---|
| Default language + **magic commands** | `%python`, `%sql`, `%scala`, `%r`, `%md` per cell; `%sh` shell on driver; `%pip` installs libraries; `%run ./other_notebook` inlines another notebook |
| `display(df)` | Rich table/chart output (action) |
| Widgets / parameters | `dbutils.widgets.text("env", "dev")`; `dbutils.widgets.get("env")` — receive job parameters |
| Notebook workflows | `dbutils.notebook.run("path", timeout, {"arg": "v"})` runs another notebook as a separate run; `dbutils.notebook.exit(value)` returns a value |
| Revision history / Git | Built-in versions; Git folders for real source control |
| Serverless or cluster attach | Choose compute in the top bar |

`%run` vs `dbutils.notebook.run`: `%run` executes the other notebook **in the same context**
(variables and functions become available — used for shared setup); `dbutils.notebook.run` starts
a **separate ephemeral run** with parameters and returns only an exit string.

#### dbutils essentials

| Utility | Examples |
|---|---|
| `dbutils.fs` | `ls`, `cp`, `mv`, `rm`, `head`, `mkdirs` on volumes / cloud paths |
| `dbutils.secrets` | `get(scope, key)` — value is **redacted** if printed |
| `dbutils.widgets` | Parameters |
| `dbutils.notebook` | `run`, `exit` |
| `dbutils.jobs.taskValues` | `set(key, value)` / `get(taskKey, key)` — pass small values between job tasks |

#### Secrets

Secret **scopes** (Databricks-backed or Azure Key Vault-backed) hold credentials. Access is
controlled by scope ACLs. Never hard-code passwords in notebooks or Git.

```python
jdbc_pw = dbutils.secrets.get(scope="erp", key="pg_password")
```

#### Volumes

| | Managed volume | External volume |
|---|---|---|
| Storage location | UC-managed storage of the schema/catalog | Path inside a registered **external location** |
| `DROP VOLUME` | **Deletes the files** | Removes registration only; files remain |
| Typical use | Scratch, uploads, landing zone owned by Databricks | Existing bucket that other systems write to |

```sql
CREATE VOLUME main.raw.landing;                                   -- managed
CREATE EXTERNAL VOLUME main.raw.partner_drop
  LOCATION 's3://acme-partner-drop/inbound/';                     -- external
GRANT READ VOLUME, WRITE VOLUME ON VOLUME main.raw.landing TO `data_engineers`;
LIST '/Volumes/main/raw/landing/';
```

Volumes are the recommended place for: local file uploads (**Upload data** UI → volume or table),
Auto Loader source paths, checkpoint locations (for non-pipeline streams), libraries/wheels, and
unstructured data for AI.

#### Importing local files (Associate 2.1)

- **Add data → Upload files** creates a Delta table directly from CSV/TSV/JSON/Avro/Parquet/text
  (small files), or uploads to a **volume**.
- From a notebook: `dbutils.fs.cp("file:/tmp/x.csv", "/Volumes/main/raw/landing/x.csv")`.
- CLI: `databricks fs cp ./x.csv dbfs:/Volumes/main/raw/landing/`.

#### Legacy you'll see in old answers

| Legacy | Modern replacement |
|---|---|
| DBFS root `/FileStore`, `/mnt/...` mounts | UC **volumes** and external locations |
| Hive metastore `hive_metastore.db.table` | UC `catalog.schema.table` |
| Repos | Git folders |

### Use Cases

- Partner uploads a daily CSV to an external volume; Auto Loader ingests from `/Volumes/...`.
- A notebook uses widgets so the same notebook runs for `dev` or `prod` catalogs from a job.
- A REST API is called in a notebook with a secret token, and JSON responses are written to a
  volume, then ingested (Associate 2.5).

### When NOT to

- Don't use notebooks as the only packaging for complex shared logic — put modules in workspace
  files or a wheel and test them (Professional 1.1).
- Don't print secrets or store them in widgets.

### Why It's Important

- **Exam:** volumes, uploads, widgets/parameters, `dbutils.jobs.taskValues`, and `%run` vs
  `dbutils.notebook.run` appear across ingestion and orchestration questions.

### Hands-on Lab

Create a managed volume, upload a CSV via the UI, `LIST` it, read it with `read_files`, and pass a
widget value into a query. See [`../../labs/README.md`](../../labs/README.md).

### Exam Tips

- Governed file storage → **volume** (`/Volumes/c/s/v/`), not DBFS mounts.
- `DROP VOLUME` on a **managed** volume deletes data; on **external** it doesn't.
- Share a value between job tasks → **task values** (`dbutils.jobs.taskValues`).
- `%run` shares context; `dbutils.notebook.run` is a separate run with parameters.

### Related Terms

[UC object model](../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md) · [Auto Loader](../../01-databricks-fundamentals/ingestion/auto-loader.md) ·
[Lakeflow Jobs](../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Git folders](../../01-databricks-fundamentals/devops/git-folders.md)


## Semi-Structured Data (STRUCT/ARRAY/MAP, JSON, VARIANT) & AI Functions (`ai_query`, `ai_classify`, `ai_extract`, `ai_mask`, …)

> **Appears in:** [Associate](README.md) Sections 2.7 (ingest JSON/nested data), 3.3 (explode arrays) · [Professional](../data-engineer-professional/README.md) Sections **3.2** (VARIANT, `parse_json`, `variant_get`), **3.3** (AI functions incl. `ai_query` for enrichment and classification in pipelines), 6.4 (PII masking)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **VARIANT** | A column type that stores semi-structured JSON efficiently. | Ingest JSON with changing shape without breaking the schema; query fields with `:` paths. |
| **AI Functions** | SQL functions that call large language models (e.g. `ai_query`, `ai_classify`, `ai_summarize`). | Enriching text data inside pipelines and queries. |
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **PII** | Personally identifiable information (names, emails, IDs). | Must be protected and deletable on request (GDPR/CCPA). |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **DataFrame** | A table-like object in code (rows and named columns) that Spark processes in parallel. | The main way to transform data in Python/Scala; same engine as SQL. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Streaming table** | A Delta table fed by a stream; each run processes only new input rows. | Incremental ingestion (append-only or CDC) with exactly-once guarantees. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Materialized view** | A table that stores the result of a query and is refreshed (incrementally when possible) as sources change. | Pre-computed joins/aggregates that stay correct, even after upstream updates or deletes. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
<!-- terms:end -->

### Definition

- **Semi-structured data** has structure that varies by record (JSON events with optional/nested
  fields). Databricks represents it with complex types (**STRUCT**, **ARRAY**, **MAP**), JSON
  strings, or the **VARIANT** type — a binary-encoded, flexible column that stores any JSON-like
  value efficiently and lets you query paths without a fixed schema.
- **AI functions** are built-in SQL functions that call large language models / Databricks model
  serving endpoints from SQL or DataFrames: general (`ai_query`) and task-specific
  (`ai_classify`, `ai_extract`, `ai_mask`, `ai_analyze_sentiment`, `ai_summarize`, `ai_translate`,
  `ai_fix_grammar`, `ai_similarity`, `ai_gen`, `ai_parse_document`).

### Plain-English Analogy

A STRUCT is a **form with fixed boxes**; a JSON string is a **handwritten letter** you must read every
time; VARIANT is a **scanned letter with an index** — flexible like a letter, but you can jump straight
to "the address line" quickly. AI functions are hiring a **reading assistant** that can tag, summarize,
or black out names in thousands of letters at once.

### How It Works — VARIANT

```mermaid
flowchart LR
    J["raw JSON strings<br/>{'user':{'id':7,'tags':['a','b']},'amt':12.5}"] -->|"parse_json() / read_files(..., variant)"| V["VARIANT column<br/>(binary, self-describing,<br/>shredded for fast paths)"]
    V -->|"v:user.id::int<br/>variant_get(v,'$.user.id','int')"| Q[Typed columns in silver]
    V -->|"schema drift: new keys<br/>just appear"| Q
```

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Choosing an AI Function — task-specific vs ai_query

![Decision tree for task-specific AI functions and ai_query](https://docs.databricks.com/aws/en/assets/images/ai-function-decision-tree-bf7fdb678c63687921a43d6d73d59725.svg)

*Source: [Databricks docs — large-language-models/ai-functions](https://docs.databricks.com/aws/en/large-language-models/ai-functions)*

**How to read it, step by step**

1. Is your task a common one (classify, extract, summarize, translate, sentiment, mask, fix grammar)? → use the **task-specific function** (`ai_classify`, `ai_extract`, `ai_summarize`, `ai_translate`, `ai_analyze_sentiment`, `ai_mask`…).
2. Need a custom prompt, a specific model, or structured output? → **`ai_query`** with a model endpoint.
3. Both run in SQL/pipelines over whole tables (batch inference) on Databricks-hosted models.

**What it means for you:** LLMs become a SQL function you apply to a column, so enrichment (sentiment, categories, extracted fields) becomes just another pipeline step.

**Exam angle:** Associate §3 / Professional §3: enrich text columns in SQL with AI Functions; `ai_query` for custom prompts/models.

#### Figure 2 — Reference flow — agent (GenAI) applications

![AI application reference architecture for Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-ai-agent-b4a4b90b6e8f613bf386acb8a6e21c52.png)

*Source: [Databricks docs — lakehouse-architecture/reference#agent-applications](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#agent-applications)*

**How to read it, step by step**

1. **Data side:** documents and tables are prepared by pipelines and indexed in **Vector Search** (a search index over embeddings — numeric representations of meaning).
2. **Agent side:** an agent (built with Agent Bricks / the agent framework) retrieves from Vector Search and tables, calls an LLM through **AI Gateway**, and is deployed with **Model Serving**.
3. **Governance:** Unity Catalog governs the source tables, indexes, functions (tools) and the model.

**What it means for you:** GenAI apps are only as good as the governed, fresh data behind them — a pipeline problem. The engineer's job is the left half of this picture.

**Exam angle:** Context only; the DE exams test AI Functions (`ai_query`, `ai_classify`…) inside SQL pipelines, not agent building.
<!-- visuals:end -->

### Key Concepts & Code

#### Complex types

```sql
SELECT
  payload.customer.id            AS customer_id,     -- STRUCT dot access
  payload.items[0].sku           AS first_sku,       -- ARRAY index
  attributes['color']            AS color,           -- MAP key
  size(payload.items)            AS n_items
FROM bronze.orders_struct;

SELECT order_id, item.* FROM bronze.orders_struct LATERAL VIEW explode(payload.items) t AS item;
```

#### JSON strings

```sql
SELECT raw:customer.id::string AS customer_id,                -- colon path syntax on JSON STRING
       from_json(raw, 'customer STRUCT<id STRING>, amount DOUBLE') AS parsed,
       get_json_object(raw, '$.amount') AS amount_str,
       schema_of_json('{"a":1,"b":[1,2]}') AS inferred_schema
FROM bronze.events_json;
```

#### VARIANT (Professional 3.2)

```sql
CREATE TABLE bronze.events_v (id BIGINT, v VARIANT);

INSERT INTO bronze.events_v SELECT id, parse_json(raw) FROM bronze.events_json;   -- error on invalid JSON
-- try_parse_json(raw) returns NULL instead of error

SELECT
  v:user.id::BIGINT                        AS user_id,         -- path + cast
  variant_get(v, '$.amount', 'DECIMAL(10,2)') AS amount,       -- typed extraction (error on bad cast)
  try_variant_get(v, '$.amount', 'INT')    AS amount_int,      -- NULL on bad cast
  v:items[0].sku::STRING                   AS first_sku,
  schema_of_variant(v)                     AS shape,
  is_variant_null(v:coupon)                AS coupon_is_null
FROM bronze.events_v;

-- Expand arrays/objects inside a VARIANT
SELECT id, f.key, f.value FROM bronze.events_v, LATERAL variant_explode(v:attributes) AS f;

-- Ingest JSON straight to VARIANT
SELECT * FROM read_files('/Volumes/main/raw/events/', format => 'json', singleVariantColumn => 'v');
```

| Representation | Schema needed | Query speed | Schema drift | Use |
|---|---|---|---|---|
| JSON **STRING** | No | Slow (parse every query) | Easy | Rarely; temporary |
| **STRUCT/ARRAY** | Yes (fixed) | Fast | Needs evolution | Known, stable schema |
| **VARIANT** | No | Fast (binary + shredding) | Easy | **Evolving/unknown JSON**, bronze/silver for API/event data |

#### AI functions (Professional 3.3)

```sql
-- Task-specific
SELECT ticket_id,
       ai_classify(body, array('billing', 'technical', 'account', 'other')) AS category,
       ai_analyze_sentiment(body)                                          AS sentiment,
       ai_extract(body, array('order_id', 'product'))                      AS entities,
       ai_mask(body, array('email', 'phone', 'person'))                     AS body_redacted,
       ai_summarize(body, 30)                                               AS summary
FROM silver.support_tickets;

-- General-purpose: any serving endpoint (Foundation Model APIs, external, or your own model)
SELECT review_id,
       ai_query('databricks-meta-llama-3-3-70b-instruct',
                concat('Classify this review as POSITIVE, NEGATIVE or NEUTRAL. Answer one word. Review: ', text),
                modelParameters => named_struct('temperature', 0.0)) AS label,
       ai_query('my_churn_model_endpoint', named_struct('tenure', tenure, 'plan', plan)) AS churn_score
FROM silver.reviews;

-- Structured output via responseFormat (JSON schema) for reliable parsing
SELECT ai_query('databricks-claude-sonnet-4',
                concat('Extract fields from: ', body),
                responseFormat => 'STRUCT<company:STRING, amount:DOUBLE>') AS extracted
FROM bronze.invoices_text;

-- Documents
SELECT path, ai_parse_document(content) AS parsed FROM read_files('/Volumes/main/raw/pdfs/', format => 'binaryFile');
```

Using AI functions **in pipelines**:

```sql
CREATE OR REFRESH STREAMING TABLE silver_reviews_enriched
AS SELECT *, ai_classify(text, array('shipping','quality','price','service')) AS topic
FROM STREAM(bronze_reviews);
```

Production considerations: **batch inference** is optimized for throughput (AI functions on tables
run as batch jobs); cost per token; use `temperature 0` for deterministic labels; set `failOnError
=> false` to get error columns rather than failing; cache/enrich once (streaming table processes each
row once — cheaper than MV recomputation); governance via UC on serving endpoints.

| Need | Function |
|---|---|
| Choose among fixed labels | `ai_classify` |
| Pull named fields from text | `ai_extract` (or `ai_query` + `responseFormat`) |
| Remove PII from text | `ai_mask` |
| Any prompt / custom model / own endpoint | **`ai_query`** |
| Sentiment | `ai_analyze_sentiment` |
| PDFs/images to text/structure | `ai_parse_document` |

### Use Cases

- Clickstream JSON with evolving properties stored as VARIANT in bronze; promoted fields to typed silver columns.
- Ticket routing: `ai_classify` in a streaming table, then a job branches on volumes per category.
- PII redaction of chat transcripts with `ai_mask` before silver.

### When NOT to

- VARIANT for a stable, well-known schema queried heavily by BI → typed columns are clearer.
- AI functions for deterministic rules a regex/SQL can do (cheaper, exact).
- `ai_query` on MVs that fully recompute daily over the same rows → re-pays tokens; prefer streaming
  tables for append-only enrichment.

### Why It's Important

- **Exam:** Professional 3.2–3.3 explicitly; Associate 2.7/3.3 for nested JSON and explode.

### Hands-on Lab

Convert a JSON string column to VARIANT, extract with `:` paths and `variant_get`, explode an array;
run `ai_classify` and `ai_query` on 20 sample texts (Free Edition supports Foundation Model API pay-per-token
endpoints with limits). See [Professional Domain 3 labs](../data-engineer-professional/domain-3-data-manipulation/labs.md).

### Exam Tips

- Flexible JSON, fast queries, no fixed schema → **VARIANT** (`parse_json`, `v:path::type`,
  `variant_get`).
- `try_` variants return NULL instead of failing.
- Custom prompt or own model endpoint in SQL → **`ai_query`**; fixed label set → **`ai_classify`**.
- Enrich each new row once, cheaply → AI function inside a **streaming table**.

### Related Terms

[DataFrame API](../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Ingestion](../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) ·
[PII](../../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md) · [File formats](../../00-foundations/02-data-storage-and-file-formats.md)


---

# Part 3 — Section 3: Data Transformation and Modeling (22%)

## Section guide


The **largest** section (~10 questions). It asks: **"Can you turn raw bronze data into trustworthy
silver and consumable gold — cleaning, joining, reshaping, de-duplicating, aggregating, tuning, and
validating — with PySpark or SQL, and pick the right gold object?"** Expect code snippets.

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Broadcast join** | Sending a small table to every worker so a join needs no shuffle of the big table. | Makes joins of big-with-small tables much faster. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Materialized view** | A table that stores the result of a query and is refreshed (incrementally when possible) as sources change. | Pre-computed joins/aggregates that stay correct, even after upstream updates or deletes. |
| **Streaming table** | A Delta table fed by a stream; each run processes only new input rows. | Incremental ingestion (append-only or CDC) with exactly-once guarantees. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Expectation** | A data-quality rule on a pipeline dataset (e.g. `id IS NOT NULL`) with an action: warn, drop row, or fail. | Catching bad data automatically and measuring quality every run. |
| **MERGE** | SQL upsert: update matching rows, insert new ones (and optionally delete) in one atomic command. | Applying changes or deduplicating into a target table. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Schema evolution** | Allowing a table's columns to change (e.g. new columns) when new data arrives. | Ingestion keeps working when sources add fields. |
| **DataFrame** | A table-like object in code (rows and named columns) that Spark processes in parallel. | The main way to transform data in Python/Scala; same engine as SQL. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Spill** | When data doesn't fit in memory and Spark writes it temporarily to disk. | A sign of too-large partitions or skew; slows queries down. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Driver** | The "manager" machine in a cluster: runs your program and splits the work into tasks. | Coordinates the workers. If you pull too much data back to it (e.g. `collect()`), it runs out of memory. |
| **Worker / executor** | The "worker" machines/processes that actually process chunks of data in parallel. | More workers = more data processed at the same time. |
<!-- terms:end -->

### Why this section is shaped the way it is

This is the daily work of a data engineer. Exam questions show a short PySpark or SQL snippet and
ask what it produces, which line fixes a bug, or which approach meets a requirement. Wrong answers
exploit subtle semantics: `union` vs `unionByName`, `explode` dropping empty arrays,
`dropDuplicates` keeping an arbitrary row, `count(col)` ignoring nulls, a view vs a materialized
view's freshness/cost.

### Plain-English analogies

- **Bronze → silver** = washing and sorting vegetables; **silver → gold** = cooking the dish for a
  specific customer.
- **Broadcast join** = photocopying a small menu for every waiter instead of everyone walking to the
  single menu board (shuffle).
- **Materialized view** = a pre-cooked buffet tray refreshed on schedule; **view** = cooked to order
  every time; **streaming table** = a conveyor that only cooks new orders.
- **Expectations** = quality inspectors on the line (warn, bin, or stop the line).

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Medallion architecture — bronze → silver → gold

![Medallion architecture: bronze, silver, gold layers](https://docs.databricks.com/aws/en/assets/images/medallion-architecture-15e2d57ad70d28b1701dda4f7271d862.png)

*Source: [Databricks docs — lakehouse/medallion](https://docs.databricks.com/aws/en/lakehouse/medallion)*

**How to read it, step by step**

1. **Left: sources** (batch files, streams, databases) land in **bronze**: raw data kept as-is, with ingestion metadata, full history.
2. **Silver**: cleaned, de-duplicated, type-cast, joined and conformed — the trustworthy "single version of the facts".
3. **Gold**: business-level aggregates and dimensional models built for a specific use (dashboards, ML features, reports).
4. **Right: consumers** — BI/reporting, data science/ML, streaming analytics — mostly read gold (sometimes silver).

**What it means for you:** Each layer raises quality one step and has one job. Because bronze keeps the raw data, you can always rebuild silver and gold when logic changes — no need to re-extract from the source.

**Exam angle:** Associate §3 / Professional §9: where should de-duplication, type casting and joins happen? → **silver**. Aggregates for BI? → **gold**. Raw, append-only, replayable? → **bronze**.

#### Figure 2 — Lakeflow Spark Declarative Pipelines — core concepts

![How the core concepts of pipelines relate to each other](https://docs.databricks.com/aws/en/assets/images/dlt-core-concepts-6bc9894d3682035cadac19f3980875ae.png)

*Source: [Databricks docs — ldp/concepts](https://docs.databricks.com/aws/en/ldp/concepts)*

**How to read it, step by step**

1. A **pipeline** is the unit you deploy and run; it contains source code files (SQL/Python).
2. Inside, **flows** move data from **sources** to **targets**.
3. Targets are **streaming tables** (incremental, append/CDC), **materialized views** (results kept up to date, recomputed incrementally when possible) and **sinks** (Kafka, external Delta).
4. The engine builds a **dependency graph (DAG)** from your definitions and runs everything in the right order.

**What it means for you:** You declare *what* each dataset is; the pipeline works out *order, incrementality, retries and infrastructure*.

**Exam angle:** Associate §3 / Professional §2–3: streaming table for append-only/CDC ingest; materialized view for aggregates/joins over changing data.

#### Figure 3 — Expectations in the pipeline graph

![Pipeline expectations flow graph](https://docs.databricks.com/aws/en/assets/images/flow-graph-c2f8bac291da88399a8d8d13296b7c38.png)

*Source: [Databricks docs — ldp/expectations](https://docs.databricks.com/aws/en/ldp/expectations)*

**How to read it, step by step**

1. Each dataset node in the pipeline graph shows its **expectations** (data-quality constraints).
2. Selecting a dataset shows **records passed / failed** per expectation in the data quality tab.
3. The **data quality** panel shows, per expectation: name, constraint, action (warn/drop/fail), **records passed**, **records failed**, and % failed.
4. The same numbers are stored in the pipeline **event log** (`flow_progress` events → `details:flow_progress.data_quality.expectations`) so you can chart them over time.

**What it means for you:** Quality rules live next to the transformation and are measured on every update — visible data quality instead of a separate test suite that nobody runs. Because metrics land in the event log, you can alert when the failure rate jumps.

**Exam angle:** Associate §3: `CONSTRAINT name EXPECT (cond)` = warn (keep row, count failure).
<!-- visuals:end -->

### Objective map

| Obj | Concept | Doc |
|---|---|---|
| 3.1–3.4 | Cleaning, joins, unions, columns/rows, explode, dedupe, aggregates | [`dataframe-api-and-spark-sql.md`](../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [`05-sql-for-data-engineering.md`](../../00-foundations/05-sql-for-data-engineering.md) |
| 3.5 | Tuning parameters, re-measure | [`performance-tuning-and-spark-ui.md`](../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [`07-distributed-computing-and-spark.md`](../../00-foundations/07-distributed-computing-and-spark.md) |
| 3.6 | Gold objects: MV, view, streaming table, tables | [`medallion-and-dimensional-modeling.md`](../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [`lakeflow-declarative-pipelines.md`](../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) |
| 3.7 | Quality checks & validation | [`data-quality-expectations.md`](../../01-databricks-fundamentals/pipelines/data-quality-expectations.md) |
| all | Delta writes, MERGE, schema evolution | [`delta-lake-core.md`](../../01-databricks-fundamentals/delta-lake/delta-lake-core.md) |

### 3.1 — Clean bronze into silver

```mermaid
flowchart LR
    B[(bronze)] --> T["types: cast / to_timestamp / try_cast"] --> N["nulls: coalesce / fillna / dropna(subset)"] --> S["standardize: trim / lower / regexp_replace"] --> D["dedupe"] --> V["validate"] --> SV[(silver)]
```

```python
silver = (spark.table("main.bronze.customers")
  .withColumn("email", F.lower(F.trim("email")))
  .withColumn("signup_ts", F.to_timestamp("signup_ts"))
  .withColumn("age", F.col("age").cast("int"))
  .fillna({"country": "UNKNOWN"})
  .dropna(subset=["customer_id"]))
silver.write.mode("overwrite").saveAsTable("main.silver.customers")
```

### 3.2 — Combining DataFrames

| Operation | Key behaviour |
|---|---|
| `join(..., "inner")` | Matches only |
| `join(..., "left")` | All left rows; nulls for unmatched |
| `join(F.broadcast(small), key)` | No shuffle of big side |
| Multi-key | `on=["a","b"]` or combined conditions with `&` |
| `crossJoin` | N×M rows |
| `union` | **UNION ALL by position** (keeps dupes) |
| `unionByName` | By column name; `allowMissingColumns=True` |
| SQL `UNION` | Removes duplicates (expensive) |

### 3.3 — Columns, rows, structure

`withColumn`, `withColumnRenamed`, `drop`, `select`, `F.split(...)[i]`, `filter/where`,
`F.explode` (drops null/empty) vs `explode_outer` (keeps), struct field access `col("a.b")`, `a.*`.

### 3.4 — Dedupe & aggregate

| Need | Use |
|---|---|
| Remove identical rows | `dropDuplicates()` / `DISTINCT` |
| One row per key (any) | `dropDuplicates(["key"])` |
| **Latest** row per key | `row_number()` over `partitionBy(key).orderBy(ts desc)` = 1, or `QUALIFY` |
| Count rows / non-null values | `count("*")` / `count(col)` |
| Distinct count fast at scale | `approx_count_distinct` |
| Quick stats | `describe()` / `summary()` (mean, stddev, min, max, quartiles) |

### 3.5 — Tuning parameters and re-measuring

| Parameter | Raise when | Lower when |
|---|---|---|
| `spark.sql.shuffle.partitions` | Shuffle partitions too big → **spill** | Many tiny tasks on small data |
| `spark.sql.autoBroadcastJoinThreshold` | Small-ish dimension isn't broadcast | Broadcast causing driver/executor OOM |
| `spark.executor.memory` | Executors spill/OOM | — |
| `spark.driver.memory` | Driver OOM from collect/broadcast (better: stop collecting) | — |
| `spark.default.parallelism` | RDD ops underutilize cores | — |

Process: **baseline → change one parameter → re-run same workload → compare** (Spark UI/query
profile/run duration). On serverless these are mostly auto-managed.

### 3.6 — Gold layer objects in UC

```mermaid
flowchart TD
    G["Gold need"] --> A{"Expensive aggregation/join,<br/>read many times?"}
    A -->|yes| B{"Source append-only,<br/>result is incremental by nature?"}
    B -->|yes| ST["STREAMING TABLE"]
    B -->|no / sources update| MV["MATERIALIZED VIEW"]
    A -->|"no: light logic,<br/>always current"| V["VIEW"]
    G --> T{"Custom snapshot logic in a job<br/>(CTAS / MERGE)?"} -->|yes| TB["Managed TABLE (BI table)"]
```

| | View | Materialized view | Streaming table | Table |
|---|---|---|---|---|
| Stores results | ❌ | ✅ | ✅ | ✅ |
| Freshness | Query time | Last refresh | Last incremental run | Last write |
| Compute per read | High (runs query) | Low | Low | Low |
| Refresh | n/a | `REFRESH` / schedule / pipeline; incremental when possible | Pipeline update/`REFRESH` | Your job |
| Handles source updates/deletes | ✅ | ✅ | ❌ (append semantics) | Your logic |

### 3.7 — Quality checks & validation

- In pipelines: **expectations** — warn (default), `DROP ROW`, `FAIL UPDATE`; quarantine via inverted
  rules into a separate table.
- On Delta tables: `CHECK` and `NOT NULL` **constraints** (violating write fails entirely).
- Gold validations: key uniqueness, referential integrity (`left_anti` = 0 rows), reconciliation with
  source counts, freshness, accepted values.

### Worked scenarios

1. **Two sources have the same columns in different order; combine keeping all rows.** →
   `unionByName`.
2. **`orders.items` is an array; need one row per item, but orders with empty items must remain.** →
   `explode_outer`.
3. **Keep the most recent record per `customer_id` deterministically.** → `row_number` window, not
   `dropDuplicates(["customer_id"])`.
4. **Dashboard tile shows unique visitors over 2B rows; ±2% acceptable, must be fast.** →
   `approx_count_distinct`.
5. **Join 3 TB fact to 20 MB dimension; big shuffle observed.** → broadcast the dimension (hint or
   threshold).
6. **Daily revenue aggregate queried by 40 dashboards; silver gets late corrections.** →
   **Materialized view**.
7. **Gold "events per minute" from append-only stream, low latency.** → **Streaming table**.
8. **Rows with null `order_id` must never reach silver, but the pipeline must keep running.** →
   expectation `ON VIOLATION DROP ROW` (or quarantine).
9. **Appending a DataFrame with an extra column fails.** → schema enforcement; use `mergeSchema` if the
   column is intended.
10. **Aggregation spills to disk heavily.** → increase `spark.sql.shuffle.partitions` (or rely on
    AQE) / memory-optimized workers; re-measure.

### Common traps

| Trap | Reality |
|---|---|
| `union` matches by name | **By position** |
| `dropDuplicates(["id"])` keeps the latest | Keeps an **arbitrary** row |
| `count(col)` counts all rows | Skips **nulls** |
| A view is cached | A view re-runs its query every time |
| Streaming tables reflect source deletes | Append semantics; use MV or CDC flows |
| `FAIL UPDATE` drops bad rows | It **stops** the update |

### Must-know checklist

- [ ] Read PySpark/SQL for cleaning, joins (incl. broadcast, multi-key, cross), unions, explode
- [ ] Latest-per-key with windows / QUALIFY
- [ ] approx_count_distinct, describe/summary
- [ ] Four tuning parameters + re-measure loop
- [ ] View vs MV vs streaming table vs table for gold
- [ ] Expectations actions and quarantine; Delta constraints

Labs: [`labs.md`](domain-3-data-transformation-and-modeling/labs.md) · Practice: [`../practice-questions/domain-3-questions.md`](practice-questions/domain-3-questions.md)


## SQL for Data Engineering — Joins, Aggregations, Window Functions, CTEs, MERGE, Nulls

> **Appears in:** Foundation for [Associate](README.md) Section 3 (joins, unions, dedupe, aggregates) and [Professional](../data-engineer-professional/README.md) Section 3.1 (window functions, joins, aggregations at scale). Every SQL snippet on both exams uses this.

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **MERGE** | SQL upsert: update matching rows, insert new ones (and optionally delete) in one atomic command. | Applying changes or deduplicating into a target table. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Databricks SQL** | Databricks' data-warehouse experience: SQL editor, warehouses, dashboards, alerts. | Analytics and BI directly on lakehouse tables. |
| **Materialized view** | A table that stores the result of a query and is refreshed (incrementally when possible) as sources change. | Pre-computed joins/aggregates that stay correct, even after upstream updates or deletes. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **DataFrame** | A table-like object in code (rows and named columns) that Spark processes in parallel. | The main way to transform data in Python/Scala; same engine as SQL. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
<!-- terms:end -->

### Definition

**SQL** (Structured Query Language) is the declarative language for asking questions of tabular
data: you describe *what* result you want, and the engine decides *how* to compute it. On
Databricks, SQL runs on the same engine as PySpark — the two are interchangeable for most
transformations.

### Plain-English Analogy

SQL is ordering at a restaurant: you say "a medium steak with fries, no onions" (the result),
not "light the grill to 230°C, flip at 4 minutes" (the procedure). The kitchen (query
optimizer) picks the procedure.

### Purpose

Most data-engineering transformations — cleaning, joining, aggregating, de-duplicating, upserting
— are expressible in SQL, which analysts, engineers, and tools all understand. The exams show
code and ask what it returns or which statement achieves a goal.

### How It Works — logical order of a SELECT

People write SQL top-down, but the engine evaluates it in this logical order. Knowing it explains
why you can't use a `SELECT` alias inside `WHERE`, and why `QUALIFY` exists.

```mermaid
flowchart LR
    A["1 FROM / JOIN"] --> B["2 WHERE<br/>(row filter)"] --> C["3 GROUP BY"] --> D["4 HAVING<br/>(group filter)"] --> E["5 window functions"] --> F["6 QUALIFY<br/>(window filter)"] --> G["7 SELECT<br/>(projection, aliases)"] --> H["8 DISTINCT"] --> I["9 ORDER BY"] --> J["10 LIMIT"]
```

1. Build the row set (`FROM`, `JOIN`).
2. Drop rows (`WHERE`) — aggregates don't exist yet, so `WHERE SUM(x) > 10` is invalid.
3. Group, then filter groups (`HAVING SUM(x) > 10`).
4. Compute window functions over the remaining rows; filter on them with `QUALIFY`.
5. Project columns, de-duplicate, sort, limit.

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Query history — the query summary panel

![Query execution summary simple view](https://docs.databricks.com/aws/en/assets/images/query-profile-summary-4e219e1124680c6f61b9a3bc426072c9.png)

*Source: [Databricks docs — sql/user/queries/query-profile](https://docs.databricks.com/aws/en/sql/user/queries/query-profile)*

**How to read it, step by step**

1. Open **Query History**, click a query: the panel shows **status, duration, rows returned, bytes read**, and which **warehouse/compute** ran it.
2. The time breakdown splits **scheduling / waiting for compute**, **optimizing**, and **executing** — tells you whether the problem is the query or a queue.
3. Metrics such as *bytes read from cache* and *files/partitions pruned* show whether data skipping worked.

**What it means for you:** First stop when "the dashboard is slow": is time spent queuing (scale the warehouse) or executing (fix the query/table layout)?

**Exam angle:** Associate §6 / Professional §4–5: use **query history + query profile** to diagnose slow SQL; long queue time → increase warehouse size/max clusters.

#### Figure 2 — The query profile — operator-level details

![Query profile details](https://docs.databricks.com/aws/en/assets/images/query-profile-details-432767aba97d9a4a5fb7d5d7c8a396f4.png)

*Source: [Databricks docs — sql/user/queries/query-profile](https://docs.databricks.com/aws/en/sql/user/queries/query-profile)*

**How to read it, step by step**

1. **See query profile** opens a graph (tree) of **operators**: scans, filters, joins, aggregations, exchanges (shuffles).
2. Each node shows **time spent, rows in/out, memory, spill**; the most expensive nodes are highlighted.
3. Click a **scan** node to see files read vs pruned; click a **join** to see the strategy (broadcast vs shuffle hash/sort-merge).

**What it means for you:** This is the SQL-warehouse equivalent of the Spark UI's SQL tab. Look for the fattest node: a full scan (add clustering / filters), a huge shuffle (skew or missing broadcast), or spill to disk (more memory / fix skew).

**Exam angle:** Professional §4–5: identify **spill, skew, exploding joins, missing pruning** from the query profile.
<!-- visuals:end -->

### Key Concepts

#### Joins

```mermaid
flowchart TB
    subgraph J["Join types (L = left, R = right)"]
        I["INNER: rows with a match in both"]
        LJ["LEFT [OUTER]: all L rows, R columns NULL when no match"]
        RJ["RIGHT [OUTER]: all R rows"]
        FJ["FULL [OUTER]: all rows from both"]
        CJ["CROSS: every L × every R (cartesian)"]
        SJ["LEFT SEMI: L rows that HAVE a match (no R columns)"]
        AJ["LEFT ANTI: L rows that have NO match"]
    end
```

| Join | Returns | Typical use |
|---|---|---|
| `INNER` | Matching rows only | Orders with a known customer |
| `LEFT` | All left rows + matches | Keep all orders even if the customer is missing |
| `FULL OUTER` | Everything | Reconciliation between two systems |
| `CROSS` | Cartesian product | Generate every date × store combination (careful: N×M rows) |
| `LEFT SEMI` | Left rows that exist in right | "Customers who ordered" without duplicating per order |
| `LEFT ANTI` | Left rows missing in right | "New records not yet in target", orphan detection |

**Multi-key join**: `ON a.order_id = b.order_id AND a.line_no = b.line_no`.

**Join traps:** duplicate keys on the right side *multiply* left rows (fan-out); `NULL = NULL` is
not true, so NULL keys never match (use `<=>`, the null-safe equal operator, if needed).

#### UNION vs UNION ALL

| | `UNION ALL` | `UNION` (= `UNION DISTINCT`) |
|---|---|---|
| Duplicates | Kept | Removed |
| Cost | Cheap (no shuffle) | Expensive (de-dup shuffle) |
| Column matching | **By position** | By position |

In PySpark, `df1.union(df2)` behaves like **UNION ALL** (keeps duplicates, matches by position);
`unionByName` matches columns **by name** (and `allowMissingColumns=True` fills gaps with NULL).

#### Aggregations

| Function | Note |
|---|---|
| `COUNT(*)` | Counts rows, including NULLs |
| `COUNT(col)` | Counts **non-NULL** values of `col` |
| `COUNT(DISTINCT col)` | Exact distinct — expensive at scale |
| `approx_count_distinct(col)` | HyperLogLog estimate — fast, small error (default rsd ≈ 5%) |
| `SUM`, `AVG`, `MIN`, `MAX` | Ignore NULLs |
| `percentile_approx`, `median` | Approximate quantiles |
| `collect_list` / `collect_set` | Gather values into an array (set = de-duplicated) |
| `count_if(cond)`, `sum(CASE WHEN ...)` | Conditional aggregation |
| `GROUP BY ROLLUP / CUBE / GROUPING SETS` | Subtotals and grand totals |

#### Window functions

A window function computes a value **for each row** using a set of related rows (the window)
**without collapsing rows** like `GROUP BY` does.

```sql
function(...) OVER (
  PARTITION BY <group columns>      -- restart the calculation per group
  ORDER BY <sort columns>           -- order within the group
  ROWS BETWEEN <start> AND <end>    -- optional frame (running totals, moving averages)
)
```

| Function | Result |
|---|---|
| `ROW_NUMBER()` | 1,2,3,4 — unique, no ties (used for **dedupe / latest record**) |
| `RANK()` | 1,2,2,4 — ties share, gaps after |
| `DENSE_RANK()` | 1,2,2,3 — ties share, no gaps |
| `LAG(col, n)` / `LEAD(col, n)` | Previous / next row's value |
| `SUM(x) OVER (... ROWS UNBOUNDED PRECEDING)` | Running total |
| `AVG(x) OVER (... ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)` | 7-row moving average |
| `FIRST_VALUE` / `LAST_VALUE` | First/last in frame |
| `NTILE(n)` | Bucket into n groups |

```mermaid
flowchart LR
    subgraph P1["PARTITION customer=C1 (ORDER BY ts DESC)"]
        a1["ts=10:05 → row_number 1 ✅ keep"]
        a2["ts=09:00 → 2"]
        a3["ts=08:30 → 3"]
    end
    subgraph P2["PARTITION customer=C2"]
        b1["ts=11:00 → 1 ✅ keep"]
        b2["ts=07:10 → 2"]
    end
```

The diagram shows the **"latest record per key"** pattern: partition by the key, order by
timestamp descending, keep `row_number = 1`. This is the most common dedupe pattern on both exams.

#### Common Table Expressions (CTEs)

```sql
WITH latest AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY updated_at DESC) AS rn
  FROM bronze.customers
)
SELECT * EXCEPT (rn) FROM latest WHERE rn = 1;
```

Same with `QUALIFY` (Databricks SQL supports it):

```sql
SELECT * FROM bronze.customers
QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY updated_at DESC) = 1;
```

#### NULL handling

| Need | Expression |
|---|---|
| Replace NULL | `COALESCE(col, 'unknown')`, `ifnull`, `nvl` |
| Test | `col IS NULL` (never `= NULL`) |
| Null-safe equality | `a <=> b` |
| Division safely | `try_divide(a, b)` returns NULL instead of erroring |
| Safe cast | `try_cast('abc' AS INT)` → NULL instead of error |
| Drop rows with NULLs (PySpark) | `df.dropna(subset=[...])`, fill: `df.fillna({...})` |

#### DML for data engineers

| Statement | Purpose |
|---|---|
| `INSERT INTO t SELECT ...` | Append |
| `INSERT OVERWRITE t SELECT ...` | Replace contents (atomic in Delta) |
| `CREATE OR REPLACE TABLE t AS SELECT ...` (CTAS) | Create/replace table from a query |
| `UPDATE t SET ... WHERE ...` | Change rows |
| `DELETE FROM t WHERE ...` | Remove rows |
| `MERGE INTO target USING source ON ... WHEN MATCHED ... WHEN NOT MATCHED ...` | **Upsert** — the core incremental pattern |

```sql
MERGE INTO silver.customers AS t
USING updates AS s
  ON t.customer_id = s.customer_id
WHEN MATCHED AND s.op = 'DELETE' THEN DELETE
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED AND s.op <> 'DELETE' THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;   -- optional: target rows missing from the source
```

`MERGE` fails if **multiple source rows match the same target row** — de-duplicate the source
first (window function above). That exact error is a classic exam scenario.

#### Views

| Object | Stores data? | Refresh |
|---|---|---|
| View | No — query runs every time | Always current |
| Temporary view | No, session-scoped | Disappears with the session |
| Materialized view | **Yes**, pre-computed | Refreshed (incrementally when possible) |

### Use Cases

- Latest record per key (dedupe) → `ROW_NUMBER` / `QUALIFY`.
- Sessionization, gaps → `LAG`.
- Running revenue → windowed `SUM`.
- Upsert daily changes → `MERGE`.
- "Rows in source not yet in target" → `LEFT ANTI JOIN`.

### When NOT to use it

- Don't `COUNT(DISTINCT)` billions of values for a dashboard tile when ±2% is fine — use
  `approx_count_distinct`.
- Don't `UNION` when duplicates are impossible or wanted — `UNION ALL` avoids a shuffle.
- Don't `CROSS JOIN` large tables unless the cartesian product is the goal.

### Why It's Important

- **Real world:** most production transformations on Databricks are SQL (Databricks SQL,
  declarative pipelines in SQL, dbt).
- **Exam:** Associate 3.2–3.4 and Professional 3.1 test these directly with code snippets.

### Hands-on Lab

Use the `samples.tpch` catalog in Databricks Free Edition: write (1) a `LEFT ANTI JOIN` to find
customers without orders, (2) a `ROW_NUMBER` latest-order-per-customer, (3) a 7-day moving
average of order totals, (4) a `MERGE` from a small updates table. Steps:
[`../labs/README.md`](../../labs/README.md).

### Exam Tips

- `union` in PySpark keeps duplicates and matches **by position**; use `unionByName` to match by
  name.
- `COUNT(col)` skips NULLs; `COUNT(*)` doesn't.
- "Approximate distinct users, fast" → `approx_count_distinct`.
- "MERGE fails: multiple source rows matched" → de-duplicate the source.
- Filter on a window function → `QUALIFY` (or a CTE/subquery), not `WHERE`.

### Related Terms

[DataFrame API & Spark SQL on Databricks](../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) ·
[Delta Lake DML](../../01-databricks-fundamentals/delta-lake/delta-lake-core.md) ·
[Data modeling](../../00-foundations/04-data-modeling.md)


## DataFrame API & Spark SQL — Reading, Cleaning, Joining, Reshaping, Deduplicating, Aggregating, Window Functions, Nested Data

> **Appears in:** [Associate](README.md) Sections 3.1–3.4 (clean bronze→silver, joins/unions, column/row manipulation, explode, dedupe, aggregations) · [Professional](../data-engineer-professional/README.md) Section 3.1 (window functions, joins, aggregations at scale), 1.11 (`DataFrame.transform`)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **DataFrame** | A table-like object in code (rows and named columns) that Spark processes in parallel. | The main way to transform data in Python/Scala; same engine as SQL. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **VARIANT** | A column type that stores semi-structured JSON efficiently. | Ingest JSON with changing shape without breaking the schema; query fields with `:` paths. |
| **Skew** | When one key/partition has far more data than the others, so one task runs much longer. | Explains "99% done, one task still running". Fixed with AQE skew handling, salting or broadcasting. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **UDF** | User-defined function — your own function callable in SQL or DataFrames. | Custom logic Spark doesn't have built in (prefer built-ins when possible — they're faster). |
<!-- terms:end -->

### Definition

A **DataFrame** is a distributed table with named, typed columns. You manipulate it with the
**PySpark DataFrame API** or **Spark SQL** — they compile to the same plan. This page is the
practical cookbook of operations both exams show as code.

### Plain-English Analogy

A spreadsheet that's too big for one computer, where every formula you write is applied to all
rows in parallel by a team — and where you describe the formula, not the loop.

### How It Works — a bronze → silver cleaning pipeline

```mermaid
flowchart LR
    B[(bronze.orders_raw<br/>strings, nulls, dupes, nested JSON)] --> C1["cast types<br/>trim/lower"]
    C1 --> C2["handle nulls<br/>(fill / drop / default)"]
    C2 --> C3["explode arrays<br/>flatten structs"]
    C3 --> C4["deduplicate<br/>(latest per key)"]
    C4 --> C5["validate<br/>(filters / expectations)"]
    C5 --> S[(silver.orders)]
```

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Spark UI — SQL / DataFrame tab

![Spark UI SQL tab](https://spark.apache.org/docs/latest/img/webui-sql-tab.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. Lists every SQL/DataFrame query with duration and the jobs it triggered.
2. Each row: query description, submitted time, duration and the job IDs it ran.
3. Click a query to open its **plan visualization** with per-operator metrics.

**What it means for you:** Maps *your query* (rather than a job number) to its execution — the best entry point for DataFrame/SQL performance work.

**Exam angle:** Professional §5.

#### Figure 2 — Spark UI — physical plan with per-operator metrics

![Spark UI SQL plan visualization](https://spark.apache.org/docs/latest/img/webui-sql-dag.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. Boxes are operators (Scan, Filter, Exchange = shuffle, SortMergeJoin/BroadcastHashJoin, HashAggregate).
2. Each box shows rows output, time, data size, spill.
3. **Exchange** nodes are shuffles; **BroadcastExchange** means a small table was sent to every executor.

**What it means for you:** Read bottom-up: where do row counts explode (bad join) or stay high after a filter (no pruning)?

**Exam angle:** Professional §5: identify join strategy and pushed-down filters from the plan (`EXPLAIN` gives the same in text).
<!-- visuals:end -->

### Code You Should Recognize

#### Reading & writing

```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window

df = spark.read.table("main.bronze.orders_raw")              # or spark.table(...)
df = spark.sql("SELECT * FROM main.bronze.orders_raw")

(df.write.mode("append").saveAsTable("main.silver.orders"))      # append | overwrite | error(default) | ignore
(df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("main.silver.orders"))
```

#### Cleaning (Associate 3.1)

```python
silver = (df
  .withColumn("order_id", F.trim("order_id"))
  .withColumn("email", F.lower(F.col("email")))
  .withColumn("amount", F.col("amount").cast("decimal(12,2)"))
  .withColumn("order_ts", F.to_timestamp("order_ts", "yyyy-MM-dd HH:mm:ss"))
  .withColumn("country", F.coalesce(F.col("country"), F.lit("UNKNOWN")))
  .fillna({"discount": 0})
  .dropna(subset=["order_id"])                       # drop rows with null key
  .filter(F.col("amount") >= 0))
```

```sql
SELECT trim(order_id) AS order_id,
       lower(email) AS email,
       CAST(amount AS DECIMAL(12,2)) AS amount,
       to_timestamp(order_ts, 'yyyy-MM-dd HH:mm:ss') AS order_ts,
       coalesce(country, 'UNKNOWN') AS country,
       try_cast(qty AS INT) AS qty          -- NULL instead of error on bad values
FROM main.bronze.orders_raw
WHERE order_id IS NOT NULL;
```

#### Column & row manipulation (Associate 3.3)

| Need | PySpark | SQL |
|---|---|---|
| Add column | `withColumn("x", expr)` / `withColumns({...})` | `SELECT *, expr AS x` |
| Rename | `withColumnRenamed("a","b")` | `a AS b` |
| Drop | `drop("a","b")` | `SELECT * EXCEPT (a, b)` |
| Select subset | `select("a", F.col("b"))` | `SELECT a, b` |
| Split string | `F.split("full_name", " ")[0]` | `split(full_name, ' ')[0]` |
| Filter | `filter(cond)` / `where(cond)` | `WHERE cond` |
| Conditional | `F.when(c, v).otherwise(v2)` | `CASE WHEN c THEN v ELSE v2 END` |
| Explode array → rows | `F.explode("items")` (drops empty/null), `explode_outer` keeps them | `explode(items)`, `LATERAL VIEW explode(...)` |
| Struct field | `F.col("address.city")` | `address.city` |
| JSON string → struct | `F.from_json("payload", schema)` | `from_json(payload, 'a INT, b STRING')` |
| JSON string field | — | `payload:customer.id` (colon syntax on STRING/VARIANT) |
| Flatten all struct fields | `select("addr.*")` | `addr.*` |

```python
# Explode an array of line items into one row per item
lines = (orders
  .select("order_id", F.explode("items").alias("item"))
  .select("order_id", "item.sku", "item.qty", "item.price"))
```

#### Joins and unions (Associate 3.2)

```python
orders.join(customers, on="customer_id", how="inner")
orders.join(customers, on="customer_id", how="left")
orders.join(F.broadcast(dim_store), "store_id")                                # broadcast join
orders.join(shipments, on=["order_id", "line_no"], how="inner")                # multi-key
orders.join(shipments, (orders.order_id == shipments.oid) & (orders.ln == shipments.ln), "left")
dates.crossJoin(stores)                                                         # cartesian
new_rows = incoming.join(target, "id", "left_anti")                             # not yet in target

a.union(b)            # UNION ALL semantics, by POSITION
a.unionByName(b)      # by column NAME
a.unionByName(b, allowMissingColumns=True)
a.union(b).distinct() # UNION (dedupe)
```

> Trap: after `orders.join(customers, orders.id == customers.id)` (expression join) both `id`
> columns remain → ambiguous column errors; joining with `on="id"` keeps one.

#### Deduplication (Associate 3.4)

```python
df.dropDuplicates()                          # exact duplicate rows
df.dropDuplicates(["order_id"])              # one arbitrary row per key (non-deterministic which!)

# Deterministic: keep the latest per key
w = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc())
latest = (df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn"))
```

```sql
SELECT * FROM bronze.orders
QUALIFY row_number() OVER (PARTITION BY order_id ORDER BY updated_at DESC) = 1;
```

#### Aggregations (Associate 3.4)

```python
(df.groupBy("country")
   .agg(F.count("*").alias("orders"),
        F.countDistinct("customer_id").alias("customers_exact"),
        F.approx_count_distinct("customer_id").alias("customers_approx"),   # HyperLogLog, fast
        F.avg("amount").alias("avg_amount"),
        F.sum("amount").alias("revenue")))

df.describe("amount").show()      # count, mean, stddev, min, max
df.summary().show()               # + quartiles (25%, 50%, 75%)
```

#### Window functions (Professional 3.1)

```python
w_cust = Window.partitionBy("customer_id").orderBy("order_ts")
df = (df
  .withColumn("order_seq", F.row_number().over(w_cust))
  .withColumn("prev_amount", F.lag("amount", 1).over(w_cust))
  .withColumn("running_total", F.sum("amount").over(w_cust.rowsBetween(Window.unboundedPreceding, 0)))
  .withColumn("rank_in_country", F.dense_rank().over(Window.partitionBy("country").orderBy(F.desc("amount")))))
```

Performance note at scale: a window **partitioned by a skewed key** (or with no `partitionBy` →
everything into one partition!) is a classic bottleneck — always partition windows.

#### Higher-order functions (arrays without exploding)

```sql
SELECT order_id,
       transform(items, i -> i.qty * i.price) AS line_totals,
       filter(items, i -> i.qty > 0)          AS valid_items,
       aggregate(items, 0D, (acc, i) -> acc + i.qty * i.price) AS order_total,
       exists(items, i -> i.sku = 'X1')       AS has_x1
FROM silver.orders;
```

#### `DataFrame.transform` for composable, testable steps (Professional 1.11)

```python
def clean(df):     return df.dropna(subset=["order_id"])
def enrich(df):    return df.withColumn("order_date", F.to_date("order_ts"))

result = raw.transform(clean).transform(enrich)
```

#### Pivot / unpivot

```python
df.groupBy("store").pivot("month").sum("revenue")
```

```sql
SELECT * FROM monthly UNPIVOT (revenue FOR month IN (jan, feb, mar));
```

### Use Cases

- Bronze JSON with arrays → explode → silver line items.
- Two source systems with different column orders → `unionByName`.
- Customer table with daily snapshots → latest record per customer via `row_number`.

### When NOT to

- `dropDuplicates(["key"])` when you need a **specific** row (e.g. latest) — use a window.
- `countDistinct` on billions for a dashboard → `approx_count_distinct`.
- Window without `partitionBy` on big data.

### Why It's Important

- **Exam:** this is the heart of Associate Section 3 (22%) and Professional Section 3.

### Hands-on Lab

Build silver from a nested JSON bronze table: cast, fill nulls, explode items, dedupe latest,
aggregate — see [Associate Domain 3 labs](domain-3-data-transformation-and-modeling/labs.md).

### Exam Tips

- `union` = by position, keeps dupes; `unionByName` = by name.
- `explode` drops null/empty arrays; `explode_outer` keeps the parent row.
- `dropDuplicates(subset)` keeps an arbitrary row; latest-per-key needs `row_number`.
- `count("*")` vs `count(col)` (nulls).
- `approx_count_distinct` for fast estimates.

### Related Terms

[SQL foundations](../../00-foundations/05-sql-for-data-engineering.md) · [UDFs](../../01-databricks-fundamentals/spark/udfs-and-functions.md) ·
[VARIANT & semi-structured](../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) ·
[Performance](../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md)


## Delta Lake Core — Transaction Log, ACID, Time Travel, Schema Enforcement & Evolution, DML, MERGE, Clones

> **Appears in:** [Associate](README.md) Sections 1.1, 2, 3, 7.1 · [Professional](../data-engineer-professional/README.md) Sections 1.7, 5, 6.5, 9

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Transaction log** | The `_delta_log` folder of JSON/checkpoint files recording every change to a Delta table. | The source of truth for which files make up each table version — enables ACID and time travel. |
| **ACID** | Atomic, Consistent, Isolated, Durable — guarantees that a write fully happens or not at all, and readers never see half-written data. | Reliable tables even with many writers and failures. |
| **Time travel** | Querying a table as it was at an earlier version or timestamp. | Auditing, reproducing reports, recovering from mistakes (with RESTORE). |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **MERGE** | SQL upsert: update matching rows, insert new ones (and optionally delete) in one atomic command. | Applying changes or deduplicating into a target table. |
| **Parquet** | A columnar file format (stores data column by column, compressed). | Fast analytics — queries read only the columns they need. Delta tables are made of Parquet files. |
| **Cloud object storage** | Cheap, unlimited file storage in the cloud (Amazon S3 on AWS). | Where all your table data physically lives, in your own cloud account. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **Checkpoint** | A folder where a stream records which data it has processed and its state. | Lets a stream restart exactly where it stopped, without duplicates or gaps. |
| **Liquid clustering** | Delta's way of physically grouping rows with similar key values, adjustable at any time. | Lets queries skip files that can't match a filter — replaces partitioning and Z-ORDER for most tables. |
| **Data skipping** | Using min/max statistics per file to avoid reading files that can't contain matching rows. | Makes filtered queries read far less data. |
| **Schema evolution** | Allowing a table's columns to change (e.g. new columns) when new data arrives. | Ingestion keeps working when sources add fields. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Audit log** | Records of who did what and when (`system.access.audit`). | Security investigations and compliance. |
<!-- terms:end -->

### Definition

**Delta Lake** is the open-source table format that Databricks uses by default for every table.
A Delta table is a folder of **Parquet data files** plus a **`_delta_log/` transaction log** that
records, commit by commit, which files belong to the table. That log gives plain object storage
**ACID transactions, versioning (time travel), schema enforcement, and fast DML** (`UPDATE`,
`DELETE`, `MERGE`).

### Plain-English Analogy

A **bank account**. The data files are the cash in the vault; the transaction log is the
**ledger**. You never figure out your balance by counting the vault — you read the ledger. A
withdrawal that fails half-way is never written to the ledger, so the balance is never wrong. And
because every ledger line is kept, you can say "what was my balance last Tuesday?" (time travel).

### Purpose

Plain Parquet folders have no transactions: concurrent writers corrupt each other, failed jobs
leave partial files, and updating one row means rewriting folders. Delta fixes this while keeping
the data in open Parquet files in your storage.

### How It Works

```mermaid
flowchart TB
    subgraph Table["s3://.../sales/  (a Delta table)"]
        direction TB
        subgraph Log["_delta_log/"]
            L0["00000.json  — add f1, f2 (CREATE + INSERT)"]
            L1["00001.json  — add f3 (INSERT)"]
            L2["00002.json  — remove f2, add f4 (UPDATE rewrote f2)"]
            CK["00010.checkpoint.parquet — snapshot of state every N commits"]
        end
        F1[part-f1.parquet]
        F2["part-f2.parquet (no longer current)"]
        F3[part-f3.parquet]
        F4[part-f4.parquet]
    end
    R["Reader of version 2"] -->|"replays log: f1,f3,f4"| F1 & F3 & F4
```

1. Every write creates **new** Parquet files and then atomically writes the next numbered JSON
   commit (`00002.json`) listing **add** and **remove** actions. The write "happens" at the
   instant that commit file appears — that's the atomicity.
2. A reader lists the log, replays commits (starting from the latest **checkpoint** Parquet for
   speed), and gets the exact set of current files. It never sees half a write.
3. `UPDATE`/`DELETE`/`MERGE` don't edit files in place (object storage can't); they write
   replacement files and mark old ones **removed** — or, with **deletion vectors**, just mark
   deleted rows (see [layout doc](../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md)).
4. Removed files stay on storage until **`VACUUM`** deletes them after the retention period — so
   old versions remain readable (**time travel**) until then.
5. Concurrent writers use **optimistic concurrency**: each tries to commit; if two commits
   conflict on the same files, one retries or fails with a `ConcurrentModificationException`-type
   error. Row-level concurrency (with deletion vectors / liquid clustering) reduces conflicts.
6. Each commit also stores **per-file column statistics** (min/max/null counts for the first 32
   columns by default), which power **data skipping**.

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Inside a Parquet file — row groups, column chunks, footer

![Parquet file layout](https://parquet.apache.org/images/FileLayout.gif)

*Source: [Apache Parquet docs — ](https://parquet.apache.org/docs/file-format/)*

**How to read it, step by step**

1. A file is split into **row groups** (horizontal slices of rows).
2. Inside each row group, data is stored **column by column** (*column chunks*), each split into **pages**.
3. The **footer** (file metadata) holds the schema and per-column **min/max statistics** for each row group, followed by the magic number `PAR1`.

**What it means for you:** Columnar layout means a query reading 3 of 100 columns reads ~3% of the bytes; min/max stats let engines **skip** row groups that can't match a filter. Delta Lake tables *are* Parquet files plus a transaction log.

**Exam angle:** Associate §1/§3: Delta = Parquet + `_delta_log`; data skipping uses column statistics.

#### Figure 2 — RESTORE output — what Delta reports after rolling back a table

![Restore metrics example](https://docs.databricks.com/aws/en/assets/images/restore-metrics-9e4db0d85102a172c50c84a2cc605d87.png)

*Source: [Databricks docs — delta/history](https://docs.databricks.com/aws/en/delta/history)*

**How to read it, step by step**

1. `RESTORE TABLE t TO VERSION AS OF n` (or `TIMESTAMP AS OF`) returns one row of metrics.
2. Columns include **table size after restore**, **number of files after restore**, **files removed**, **files restored**, and their sizes.
3. The restore itself is a **new commit** in the transaction log — history is not erased, so you can even undo the restore.

**What it means for you:** RESTORE is a metadata operation: Delta re-points the table at the older set of data files. It only works if those files still exist — after VACUUM removes them, the old versions cannot be restored.

**Exam angle:** Associate §3 / Professional §3: RESTORE creates a new version; **VACUUM** limits how far back time travel/restore can go (default retention 7 days).

#### Figure 3 — What a lakehouse is — Delta tables + Unity Catalog on cloud storage

![A diagram of the lakehouse architecture using Unity Catalog and delta tables](https://docs.databricks.com/aws/en/assets/images/lakehouse-diagram-865ba5c041f60df99ff6bee1ebaad26d.png)

*Source: [Databricks docs — lakehouse](https://docs.databricks.com/aws/en/lakehouse/)*

**How to read it, step by step**

1. **Bottom: cloud object storage** — cheap, durable, unlimited (S3). This is the *data lake* part.
2. **Delta Lake tables** on top of the files add warehouse features: ACID transactions, schema enforcement, time travel, MERGE/UPDATE/DELETE.
3. **Unity Catalog** above that governs every table, view, volume, function and model — permissions, lineage, audit, discovery.
4. **Top: workloads** — ETL, streaming, SQL/BI, data science/ML — all reading the *same* tables.

**What it means for you:** A lakehouse = *lake storage* + *warehouse reliability* + *one governance layer*. You stop keeping two copies of data (one in a lake for ML, one in a warehouse for BI).

**Exam angle:** Associate §1.1: the answer to *"benefit of a lakehouse"* is one copy of data in open formats serving BI **and** AI with unified governance.
<!-- visuals:end -->

### Key Concepts

#### ACID on Delta

| Property | Delta mechanism |
|---|---|
| Atomicity | Commit = single log file write |
| Consistency | Schema enforcement, `NOT NULL`, `CHECK` constraints |
| Isolation | Snapshot isolation for reads; serializable/write-serializable for writes |
| Durability | Log and data in durable object storage |

#### Schema enforcement vs schema evolution

| | Schema **enforcement** (default) | Schema **evolution** (opt-in) |
|---|---|---|
| What happens when incoming data has an extra column or wrong type | Write **fails** | New columns are **added** to the table schema |
| How to enable | — | `.option("mergeSchema", "true")` on write; `MERGE WITH SCHEMA EVOLUTION`; `spark.databricks.delta.schema.autoMerge.enabled` |
| Replace schema entirely | — | `.option("overwriteSchema", "true")` with overwrite |

Type changes: widening (e.g. `INT` → `BIGINT`) can be allowed with **type widening**; other type
changes require rewriting (`overwriteSchema`). Column rename/drop requires **column mapping**
(`'delta.columnMapping.mode' = 'name'`).

#### Writes and DML

```sql
-- Create (managed UC table; Delta is default)
CREATE TABLE main.sales.orders (order_id STRING, amount DECIMAL(10,2), order_ts TIMESTAMP);

-- CTAS
CREATE OR REPLACE TABLE main.sales.orders_clean AS
SELECT order_id, CAST(amount AS DECIMAL(10,2)) amount, order_ts FROM main.sales.orders_raw;

INSERT INTO main.sales.orders VALUES ('o1', 10.50, current_timestamp());
INSERT OVERWRITE main.sales.orders SELECT * FROM staging;     -- atomic replace
-- Replace only rows matching a predicate (selective overwrite)
INSERT INTO main.sales.orders REPLACE WHERE order_date = '2026-12-01' SELECT * FROM staging_day;

UPDATE main.sales.orders SET amount = 0 WHERE order_id = 'o9';
DELETE FROM main.sales.orders WHERE order_ts < '2020-01-01';
```

`CREATE OR REPLACE TABLE` vs `DROP` + `CREATE`: replace keeps the table's **history** (time travel
to the old version still works) and is atomic; drop+create loses history and has a window where the
table doesn't exist.

#### MERGE (upsert)

```sql
MERGE INTO main.sales.customers t
USING (SELECT * FROM updates QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) = 1) s
ON t.id = s.id
WHEN MATCHED AND s.is_deleted THEN DELETE
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

- Fails if multiple source rows match one target row → de-duplicate source first (as above).
- `WHEN NOT MATCHED BY SOURCE THEN DELETE` removes target rows absent from the source (full sync).
- Insert-only dedupe (append only unseen records):
  `MERGE INTO t USING s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *`.

#### Time travel, history, restore

```sql
DESCRIBE HISTORY main.sales.orders;                       -- version, timestamp, operation, user, metrics
SELECT * FROM main.sales.orders VERSION AS OF 12;
SELECT * FROM main.sales.orders TIMESTAMP AS OF '2026-12-01T00:00:00';
SELECT * FROM main.sales.orders@v12;                      -- shorthand
RESTORE TABLE main.sales.orders TO VERSION AS OF 12;      -- roll back (new commit)
```

Time travel works only while the old files exist: `VACUUM` removes unreferenced files older than
the retention threshold (**default 7 days**, `delta.deletedFileRetentionDuration`); log entries
are kept per `delta.logRetentionDuration` (**default 30 days**).

#### Clones

| | **Deep clone** | **Shallow clone** |
|---|---|---|
| Copies data files | ✅ full copy | ❌ references source files |
| Independent of source | ✅ | ❌ (source `VACUUM` can break it) |
| Use | Backups, migration, prod→test copies | Quick test/dev experiments |

```sql
CREATE TABLE dev.sales.orders_test SHALLOW CLONE prod.sales.orders;
CREATE TABLE backup.sales.orders DEEP CLONE prod.sales.orders;   -- incremental on re-run
```

#### Constraints and generated columns

```sql
ALTER TABLE main.sales.orders ADD CONSTRAINT positive_amount CHECK (amount >= 0);   -- enforced
ALTER TABLE main.sales.orders ALTER COLUMN order_id SET NOT NULL;                   -- enforced
-- PRIMARY KEY / FOREIGN KEY are informational (not enforced)
CREATE TABLE t (id BIGINT GENERATED ALWAYS AS IDENTITY, d DATE GENERATED ALWAYS AS (CAST(ts AS DATE)), ts TIMESTAMP);
```

#### Inspecting a table

| Command | Shows |
|---|---|
| `DESCRIBE TABLE` / `DESCRIBE EXTENDED` | Columns, types; extended adds owner, location, type (MANAGED/EXTERNAL), properties |
| `DESCRIBE DETAIL` | Format, location, `numFiles`, `sizeInBytes`, partition/clustering columns, features |
| `DESCRIBE HISTORY` | Versions and operation metrics |
| `SHOW TBLPROPERTIES` | Table properties (`delta.enableChangeDataFeed`, retention, etc.) |

### Use Cases

- Nightly upsert of changed customers → `MERGE`.
- Bad deploy corrupted a table → `RESTORE TO VERSION AS OF`.
- Audit "what did the report table contain at quarter close?" → time travel.
- Safe test copy of 5 TB prod table without copying data → shallow clone.

### When NOT to use

- High-frequency single-row OLTP updates → Lakebase/Postgres.
- Relying on time travel as **long-term backup** — `VACUUM` removes history; use deep clones or
  longer retention deliberately.

### Why It's Important

- **Exam:** everything is a Delta table. Questions on schema enforcement vs evolution, MERGE
  behaviour, history/time travel limits, `CREATE OR REPLACE` vs drop/recreate, and `VACUUM`
  retention are recurring.

### Pricing

No separate charge — Delta is the storage format; you pay compute for operations and storage for
files (including old versions until vacuumed).

### Hands-on Lab

Create a table, insert 3 times, update once, `DESCRIBE HISTORY`, time travel to v1, `RESTORE`, then
try appending a DataFrame with an extra column — first without `mergeSchema` (fails), then with
it (succeeds). Steps: [Associate Domain 3 labs](domain-3-data-transformation-and-modeling/labs.md).

### Exam Tips

- Extra column in incoming data and write **fails** → schema **enforcement**; fix with
  `mergeSchema`/schema evolution only if the new column is wanted.
- `VACUUM` default retention **7 days**; after vacuum, time travel to older versions fails.
- `RESTORE` creates a **new version** (history is preserved).
- `CREATE OR REPLACE TABLE` preserves history; `DROP TABLE` on a managed table deletes data
  (recoverable with `UNDROP` within the retention window for UC managed tables).
- PK/FK constraints are **informational**; `CHECK` and `NOT NULL` are **enforced**.

### Related Terms

[Table layout & optimization](../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) ·
[Change Data Feed & UniForm](../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md) ·
[Lakehouse concept](../../00-foundations/03-warehouse-lake-lakehouse.md) ·
[Managed vs external tables](../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md)


## Distributed Computing & Apache Spark Fundamentals — Partitions, Shuffles, Lazy Evaluation, Jobs/Stages/Tasks

> **Appears in:** Foundation for [Associate](README.md) Sections 3.5 (tuning parameters) and 6.3 (skew, shuffle, spill) and [Professional](../data-engineer-professional/README.md) Sections 5.5 (query profile) and 8.1 (Spark UI diagnostics).

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Lazy evaluation / action** | Spark only builds a plan for transformations; real work happens when an *action* (`count`, `write`, `collect`) asks for a result. | Lets Spark optimize the whole plan before running it. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Skew** | When one key/partition has far more data than the others, so one task runs much longer. | Explains "99% done, one task still running". Fixed with AQE skew handling, salting or broadcasting. |
| **Spill** | When data doesn't fit in memory and Spark writes it temporarily to disk. | A sign of too-large partitions or skew; slows queries down. |
| **Query profile** | A visual breakdown of how a SQL query ran: operators, time, rows, spill. | Finding why a SQL query is slow. |
| **Spark UI** | The web pages showing what Spark did: jobs, stages, tasks, memory, shuffles. | Diagnosing slow or failing jobs (skew, spill, OOM). |
| **Worker / executor** | The "worker" machines/processes that actually process chunks of data in parallel. | More workers = more data processed at the same time. |
| **Driver** | The "manager" machine in a cluster: runs your program and splits the work into tasks. | Coordinates the workers. If you pull too much data back to it (e.g. `collect()`), it runs out of memory. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Photon** | Databricks' fast query engine written in C++ that runs SQL and DataFrame work. | Makes queries several times faster; usually lowers total cost even though its DBU rate is higher. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Node** | One machine (virtual server) in a cluster. | Cluster size is counted in nodes; bigger or more nodes = more power and more cost. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
<!-- terms:end -->

### Definition

**Distributed computing** splits one big job across many machines that work in parallel.
**Apache Spark** is the open-source engine Databricks is built on: it splits data into
**partitions**, sends **tasks** to **executor** machines to process those partitions in parallel,
and coordinates everything from a **driver**.

### Plain-English Analogy

You need to count every word in a 10,000-page book.

- **One person** (single machine) takes days.
- **100 people each take 100 pages** (partitions → tasks) and count words on their pages — that
  part needs no talking to each other (**narrow** work).
- Then everyone must send their counts for each word to whoever is responsible for that word
  ("all words starting with A go to Ana") so totals can be added — that **regrouping across
  people is the shuffle** (**wide** work). It's the slow, noisy, expensive part.
- If one person gets 5,000 pages of the word "the" while others get 10 pages — that's **skew**;
  everyone waits for that one person.
- If someone's desk is too small to hold their pile, they have to keep stacking papers on the
  floor and picking them back up — that's **spill** to disk.

### Purpose

Data outgrew single machines. Spark keeps intermediate data in memory where possible, optimizes
whole query plans, and offers the same API for batch, streaming, SQL, and ML — which is why
Databricks (founded by Spark's creators) uses it as its engine, accelerated by **Photon**, a
vectorized C++ engine.

### How It Works

![Spark cluster overview: a driver program with a SparkContext talks to a cluster manager, which allocates executors on worker nodes; executors run tasks and hold cached data](https://spark.apache.org/docs/latest/img/cluster-overview.png)

*Source: [Apache Spark docs — Cluster Mode Overview](https://spark.apache.org/docs/latest/cluster-overview.html). The **driver** runs your program and plans work; the **cluster manager** (on Databricks, the platform itself) provisions machines; each **worker node** runs an **executor** process that executes **tasks** and caches data. On Databricks you never configure the cluster manager — you pick a compute type and size.*

#### From code to tasks

```mermaid
flowchart TB
    Code["df.groupBy('country').sum('amount').write..."] --> LP["Logical plan"]
    LP --> Opt["Catalyst optimizer<br/>(predicate pushdown, column pruning, join choice)"]
    Opt --> PP["Physical plan (+ Photon where supported)"]
    PP --> Job["JOB (one per action)"]
    Job --> S1["STAGE 1: read + filter + partial agg<br/>(narrow, no shuffle)"]
    S1 -->|"SHUFFLE boundary<br/>(exchange by country)"| S2["STAGE 2: final agg + write"]
    S1 --> T1["Task p1"] & T2["Task p2"] & T3["Task pN"]
    S2 --> U1["Task"] & U2["Task"]
```

1. Your code (SQL or PySpark) becomes a **logical plan**.
2. The **Catalyst optimizer** rewrites it: push filters down to the file scan, read only needed
   columns, choose join strategies.
3. A **physical plan** is chosen; on Databricks, **Photon** executes supported operators.
4. Each **action** (`write`, `count`, `display`) triggers a **job**.
5. A job is cut into **stages** at every **shuffle boundary**.
6. Each stage runs **one task per partition**, in parallel across executor cores.

#### Key vocabulary

| Term | Meaning |
|---|---|
| **Driver** | Plans the job, schedules tasks, collects results. One per cluster. |
| **Executor** | JVM process on a worker; runs tasks using its cores and memory. |
| **Core / slot** | One task runs per core at a time → total cores = max parallel tasks. |
| **Partition** | A chunk of the data processed by one task. |
| **Task** | Unit of work: one partition through one stage. |
| **Stage** | Group of tasks with no shuffle between them. |
| **Job** | Everything triggered by one action. |
| **Transformation** | Lazy operation that defines a new DataFrame (`select`, `filter`, `join`). |
| **Action** | Triggers execution (`count`, `collect`, `write`, `display`, `show`). |
| **Lazy evaluation** | Nothing runs until an action — lets Spark optimize the whole chain. |
| **Narrow transformation** | Each output partition depends on one input partition (`filter`, `select`, `withColumn`). No shuffle. |
| **Wide transformation** | Output partitions need data from many input partitions (`groupBy`, `join`, `distinct`, `orderBy`, `repartition`). **Causes a shuffle.** |
| **Shuffle** | Redistributing rows across the network by key; written to disk and read by the next stage. Expensive. |
| **Skew** | Some keys have far more rows than others → a few tasks run much longer. |
| **Spill** | A task's data doesn't fit in memory, so it writes temporarily to disk — slow. |

#### Narrow vs wide

```mermaid
flowchart LR
    subgraph Narrow["Narrow: filter / select"]
        a1[P1] --> b1[P1']
        a2[P2] --> b2[P2']
        a3[P3] --> b3[P3']
    end
    subgraph Wide["Wide: groupBy / join (shuffle)"]
        c1[P1] --> d1[K: A–H]
        c1 --> d2[K: I–Q]
        c2[P2] --> d1
        c2 --> d3[K: R–Z]
        c3[P3] --> d2
        c3 --> d3
    end
```

#### Joins strategies (how Spark physically joins)

| Strategy | When | Shuffle? |
|---|---|---|
| **Broadcast hash join** | One side small (below `spark.sql.autoBroadcastJoinThreshold`, default 10 MB on OSS Spark; Databricks/AQE may broadcast larger) | ❌ the small table is copied to every executor |
| **Shuffle hash join** | Medium sizes | ✅ |
| **Sort-merge join** | Both sides large (default for big joins) | ✅ both sides shuffled and sorted |

```python
from pyspark.sql.functions import broadcast
big.join(broadcast(small_dim), "product_id")     # force a broadcast join
```

#### Adaptive Query Execution (AQE)

AQE (on by default) re-optimizes **during** execution using real runtime statistics:

- **Coalesces** many small shuffle partitions into fewer, right-sized ones.
- **Switches** a sort-merge join to a broadcast join when one side turns out small.
- **Splits skewed partitions** in joins automatically.

#### The tuning parameters the Associate exam names (Section 3.5)

| Parameter | What it controls | Typical lever |
|---|---|---|
| `spark.sql.shuffle.partitions` | Number of partitions after a shuffle (default 200; AQE can auto-tune) | Raise for huge shuffles (avoid spill), lower for small data (avoid tiny tasks) |
| `spark.default.parallelism` | Default partitions for RDD operations | Rarely changed for DataFrames |
| `spark.executor.memory` / `spark.driver.memory` | JVM heap per executor / for the driver | More executor memory reduces spill; more driver memory for big `collect`/broadcast (usually better: don't collect) |
| `spark.sql.autoBroadcastJoinThreshold` | Max table size auto-broadcast in joins (`-1` disables) | Raise to broadcast a moderately sized dimension |
| `spark.sql.adaptive.enabled` | AQE on/off | Leave on |

On **serverless compute**, most of these are managed for you and many can't be set — another
reason exam answers favour serverless for "least tuning effort".

#### Caching

- `df.cache()` / `persist()` keeps a DataFrame in executor memory for reuse in the *same*
  session — useful in iterative work, wasteful otherwise.
- Databricks also has an automatic **disk cache** (formerly "Delta cache") that keeps copies of
  remote Parquet data on local SSDs for repeated reads — see
  [`performance-tuning-and-spark-ui.md`](../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md).

#### Diagnosing the big three — skew, shuffle, spill

```mermaid
flowchart TD
    Q["Stage is slow in Spark UI"] --> A{"Task durations:<br/>max ≫ median?"}
    A -->|yes| SK["SKEW → AQE skew join, salting,<br/>broadcast, filter hot keys"]
    A -->|no| B{"Shuffle read/write<br/>very large?"}
    B -->|yes| SH["SHUFFLE → broadcast small side,<br/>filter/aggregate earlier, cluster data"]
    B -->|no| C{"Spill (memory/disk) > 0?"}
    C -->|yes| SP["SPILL → more partitions,<br/>bigger-memory workers, less data per task"]
    C -->|no| D["Look at I/O: small files,<br/>missing data skipping"]
```

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Spark UI — Jobs tab

![Spark UI All Jobs page](https://spark.apache.org/docs/latest/img/AllJobsPage.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. Each **job** corresponds to an *action* (`count`, `write`, `collect`).
2. The event timeline shows executors added/removed and jobs over time; the table shows status, duration, stages and task progress.
3. Click a job's description to open its detail page (stages, DAG).
4. Failed jobs are listed separately with the failure reason.

**What it means for you:** Start here to find which **action** was slow — each action (`count`, `write`, `display`) becomes one Spark job.

**Exam angle:** Associate §6 / Professional §5: action → job → stages → tasks.

#### Figure 2 — Spark UI — stage detail and task metrics (finding skew and spill)

![Spark UI stage detail](https://spark.apache.org/docs/latest/img/StagePage.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. **Summary metrics** table shows min / 25th / median / 75th / max for task duration, GC time, shuffle read size, **spill (memory/disk)**.
2. If **max ≫ median** for duration or shuffle read → **data skew** (one key much bigger than others).
3. Non-zero **spill** → partitions too big for memory.
4. Task list at the bottom shows each task's executor, locality and errors.
5. **Event timeline** (expand it) shows each task as a bar: one bar much longer than the rest is skew made visible.
6. Compare **Shuffle Read Size / Records** min vs max — a max many times the median confirms the skewed key.

**What it means for you:** This page is how you *prove* skew or spill instead of guessing. Skew → one task holds the job hostage; spill → partitions bigger than executor memory.

**Exam angle:** Professional §5 (heavily tested): skew → AQE skew join / salting / broadcast; spill → more/larger memory, more partitions, fix skew.
<!-- visuals:end -->

### Code You Should Recognize

```python
spark.conf.set("spark.sql.shuffle.partitions", 400)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 50 * 1024 * 1024)   # 50 MB

df.rdd.getNumPartitions()        # how many partitions now
df.repartition(64, "country")    # full shuffle into 64 partitions by key
df.coalesce(8)                   # reduce partitions WITHOUT a full shuffle (merge)
df.explain(True)                 # show logical/physical plans
```

### Use Cases

- A join of a 2 TB fact with a 30 MB dimension → broadcast join.
- One customer has 40% of events → skew handling.
- A daily aggregation spills → more shuffle partitions or memory-optimized workers.

### When NOT to use Spark

- Tiny data (a few MB) — a SQL warehouse query or pandas is simpler.
- Transactional single-row lookups — use an OLTP database.

### Why It's Important

- **Exam:** Associate 6.3 literally names "data skew, shuffling, disk spilling from stage-level
  metrics in the Spark UI"; 3.5 names the tuning parameters; Professional 5.5 and 8.1 extend to
  query profiles and logs.

### Hands-on Lab

Run a `groupBy` on `samples.tpch.lineitem`, open the Spark UI (classic compute) or the **query
profile** (serverless/SQL warehouse), find the shuffle boundary, compare task duration
min/median/max, and re-run with a broadcast hint on a small join. Steps in Associate
[Domain 6 labs](domain-6-troubleshooting-monitoring-optimization/labs.md).

### Exam Tips

- `groupBy`, `join`, `distinct`, `orderBy`, `repartition` → **shuffle** (wide).
- `coalesce` reduces partitions **without** a full shuffle; `repartition` always shuffles.
- Max task time ≫ median → **skew**. "Spill (disk)" metric > 0 → **memory pressure**.
- Small dimension + big fact → **broadcast join**.
- Nothing executes until an **action**.

### Related Terms

[Spark architecture on Databricks](../../01-databricks-fundamentals/spark/spark-architecture.md) ·
[Performance tuning & Spark UI](../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) ·
[Compute options](../../01-databricks-fundamentals/platform/compute-options.md)


## Lakeflow Spark Declarative Pipelines — Streaming Tables, Materialized Views, Views, Flows, Sinks, Modes, Event Log

> **Appears in:** [Associate](README.md) Sections 3.6 (gold objects: MVs, views, streaming tables), 3.7, 4.2 (pipeline task) · [Professional](../data-engineer-professional/README.md) Sections 1.4, 1.6 (ST vs MV), 1.7, 1.8 (Structured Streaming vs SDP), 3.4, 4.3
> *Formerly known as: **Delta Live Tables (DLT)**. Built on open-source **Apache Spark Declarative Pipelines**. Docs also say "Lakeflow pipelines" / "Lakeflow Declarative Pipelines".*

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Streaming table** | A Delta table fed by a stream; each run processes only new input rows. | Incremental ingestion (append-only or CDC) with exactly-once guarantees. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Materialized view** | A table that stores the result of a query and is refreshed (incrementally when possible) as sources change. | Pre-computed joins/aggregates that stay correct, even after upstream updates or deletes. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Checkpoint** | A folder where a stream records which data it has processed and its state. | Lets a stream restart exactly where it stopped, without duplicates or gaps. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **ETL / ELT** | Extract, Transform, Load — get data, clean/reshape it, store it (ELT = load first, transform inside the platform). | Turning raw data into usable tables. |
| **Driver** | The "manager" machine in a cluster: runs your program and splits the work into tasks. | Coordinates the workers. If you pull too much data back to it (e.g. `collect()`), it runs out of memory. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **DAG** | Directed acyclic graph — boxes connected by one-way arrows with no loops. | Represents task dependencies in jobs, pipelines and Spark plans. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **Expectation** | A data-quality rule on a pipeline dataset (e.g. `id IS NOT NULL`) with an action: warn, drop row, or fail. | Catching bad data automatically and measuring quality every run. |
<!-- terms:end -->

### Definition

**Lakeflow Spark Declarative Pipelines (SDP)** is a framework where you **declare the datasets**
you want (in SQL or Python) and how each is derived, and Databricks works out the dependency graph,
orchestration, incremental processing, checkpoints, retries, compute, data-quality enforcement,
and monitoring.

### Plain-English Analogy

Imperative ETL is **giving a taxi driver turn-by-turn directions**. Declarative pipelines are
**telling the driver the destination** — "I want a clean orders table and a daily revenue table" —
and the driver picks the route, handles detours (retries), and remembers where they stopped
(checkpoints).

### Purpose

Hand-built Structured Streaming + jobs require managing checkpoints, ordering, retries, schema
evolution, quality checks, and backfills yourself. SDP makes the common medallion pattern
declarative and production-ready with far less code.

### How It Works

```mermaid
flowchart LR
    subgraph Pipeline["Pipeline: sales_etl (serverless, triggered)"]
        A["bronze_orders<br/>STREAMING TABLE<br/>(Auto Loader)"] --> B["silver_orders<br/>STREAMING TABLE<br/>(expectations)"]
        C["customers_cdc<br/>STREAMING TABLE<br/>(AUTO CDC SCD2)"] --> D
        B --> D["gold_revenue_by_segment<br/>MATERIALIZED VIEW"]
        B --> E["v_orders_ph<br/>VIEW (not persisted)"]
    end
    EL[(Event log:<br/>flow progress, expectations,<br/>lineage, errors)] -.-> Pipeline
```

1. You write **source code files** (SQL or Python) declaring datasets.
2. On **update**, the pipeline **parses all definitions**, builds the **DAG** from references,
   validates, then runs flows in dependency order.
3. **Streaming tables** process only new input (incremental, exactly-once via managed checkpoints).
4. **Materialized views** recompute results — **incrementally when possible** (Enzyme engine on
   serverless), fully otherwise.
5. Every event (progress, row counts, expectation pass/fail, errors) goes to the **event log**.

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Lakeflow Spark Declarative Pipelines — core concepts

![How the core concepts of pipelines relate to each other](https://docs.databricks.com/aws/en/assets/images/dlt-core-concepts-6bc9894d3682035cadac19f3980875ae.png)

*Source: [Databricks docs — ldp/concepts](https://docs.databricks.com/aws/en/ldp/concepts)*

**How to read it, step by step**

1. A **pipeline** is the unit you deploy and run; it contains source code files (SQL/Python).
2. Inside, **flows** move data from **sources** to **targets**.
3. Targets are **streaming tables** (incremental, append/CDC), **materialized views** (results kept up to date, recomputed incrementally when possible) and **sinks** (Kafka, external Delta).
4. The engine builds a **dependency graph (DAG)** from your definitions and runs everything in the right order.

**What it means for you:** You declare *what* each dataset is; the pipeline works out *order, incrementality, retries and infrastructure*.

**Exam angle:** Associate §3 / Professional §2–3: streaming table for append-only/CDC ingest; materialized view for aggregates/joins over changing data.

#### Figure 2 — Reference flow — batch ingestion and ETL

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

#### Figure 3 — Expectations in the pipeline graph

![Pipeline expectations flow graph](https://docs.databricks.com/aws/en/assets/images/flow-graph-c2f8bac291da88399a8d8d13296b7c38.png)

*Source: [Databricks docs — ldp/expectations](https://docs.databricks.com/aws/en/ldp/expectations)*

**How to read it, step by step**

1. Each dataset node in the pipeline graph shows its **expectations** (data-quality constraints).
2. Selecting a dataset shows **records passed / failed** per expectation in the data quality tab.
3. The **data quality** panel shows, per expectation: name, constraint, action (warn/drop/fail), **records passed**, **records failed**, and % failed.
4. The same numbers are stored in the pipeline **event log** (`flow_progress` events → `details:flow_progress.data_quality.expectations`) so you can chart them over time.

**What it means for you:** Quality rules live next to the transformation and are measured on every update — visible data quality instead of a separate test suite that nobody runs. Because metrics land in the event log, you can alert when the failure rate jumps.

**Exam angle:** Associate §3: `CONSTRAINT name EXPECT (cond)` = warn (keep row, count failure).
<!-- visuals:end -->

### Key Concepts

#### Dataset types (Associate 3.6, Professional 1.6)

| Type | Stores data | Processing | Source semantics | Use for |
|---|---|---|---|---|
| **Streaming table** | ✅ Delta | **Incremental**: each input row processed once (append/CDC) | Append-only or CDC streaming sources | Ingestion (bronze), append-style silver, AUTO CDC targets, low latency |
| **Materialized view** | ✅ Delta | **Recomputed** to reflect current source state (incrementally when possible) | Any (batch semantics); handles updates/deletes in sources | Aggregations, joins with changing dims, gold |
| **View** (temporary in pipeline) | ❌ | Computed when referenced | — | Intermediate logic not needed as a table; data quality checks without persistence |
| **Sink** | external | Stream to Kafka/Event Hubs/external Delta | — | Writing outside UC tables |
| **Flow** | — | A query writing into a target (append flow, AUTO CDC flow) | — | Multiple sources into one streaming table; backfills |

Choosing ST vs MV:

```mermaid
flowchart TD
    Q["New dataset"] --> A{"Source is append-only / stream,<br/>each record processed once?"}
    A -->|yes| B{"Need lowest latency &<br/>cost per new record?"}
    B -->|yes| ST["Streaming table"]
    A -->|no: source has updates/deletes,<br/>or aggregations/joins must stay correct| MV["Materialized view"]
    ST -.->|"aggregating a stream with<br/>changing dims → wrong/stale results"| MV
```

| Requirement | Pick |
|---|---|
| Ingest new files every few minutes, lowest cost | **Streaming table** |
| Daily KPIs that must reflect late updates and corrections in silver | **Materialized view** |
| Join a fact stream to a dimension that changes, result must reflect current dimension | **Materialized view** (a stream-static join in an ST uses the dim snapshot at processing time) |
| Huge append-only log, only new rows matter | **Streaming table** |
| Logic used by two downstream tables, no need to persist | **View** |

#### SQL syntax

```sql
-- Bronze: Auto Loader via read_files
CREATE OR REFRESH STREAMING TABLE bronze_orders
COMMENT 'Raw orders'
AS SELECT * FROM STREAM read_files('/Volumes/main/raw/orders/', format => 'json');

-- Silver: streaming transform with expectations
CREATE OR REFRESH STREAMING TABLE silver_orders (
  CONSTRAINT valid_id     EXPECT (order_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT positive_amt EXPECT (amount > 0)            ON VIOLATION FAIL UPDATE,
  CONSTRAINT has_country  EXPECT (country IS NOT NULL)   -- warn only
)
CLUSTER BY (order_date)
AS SELECT order_id, CAST(amount AS DECIMAL(12,2)) amount, country, to_date(order_ts) order_date
   FROM STREAM(bronze_orders);

-- Gold: materialized view
CREATE OR REFRESH MATERIALIZED VIEW gold_daily_revenue
AS SELECT order_date, country, SUM(amount) revenue FROM silver_orders GROUP BY ALL;

-- Temporary view (pipeline-scoped)
CREATE TEMPORARY VIEW v_big_orders AS SELECT * FROM silver_orders WHERE amount > 10000;
```

`STREAM(...)` / `STREAM read_files` means "read incrementally". Reading a table **without**
`STREAM` inside a streaming table definition reads it as a static snapshot (stream-static join).

#### Python syntax

```python
from pyspark import pipelines as dp          # newer module; older code uses `import dlt`
from pyspark.sql import functions as F

@dp.table(comment="Raw orders")              # streaming table when the query is a stream
def bronze_orders():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json").load("/Volumes/main/raw/orders/"))

@dp.table
@dp.expect_or_drop("valid_id", "order_id IS NOT NULL")
@dp.expect_or_fail("positive_amt", "amount > 0")
def silver_orders():
    return spark.readStream.table("bronze_orders").withColumn("order_date", F.to_date("order_ts"))

@dp.materialized_view
def gold_daily_revenue():
    return spark.read.table("silver_orders").groupBy("order_date", "country").agg(F.sum("amount").alias("revenue"))

@dp.temporary_view
def v_big_orders():
    return spark.read.table("silver_orders").where("amount > 10000")
```

(Legacy `dlt` equivalents: `@dlt.table`, `@dlt.view`, `dlt.read_stream("x")`, `dlt.read("x")`,
`@dlt.expect_or_drop`.)

#### Multiple flows into one target (append flows, backfill)

```sql
CREATE OR REFRESH STREAMING TABLE all_events;
CREATE FLOW events_us AS INSERT INTO all_events BY NAME SELECT * FROM STREAM(us_events);
CREATE FLOW events_eu AS INSERT INTO all_events BY NAME SELECT * FROM STREAM(eu_events);
-- one-time backfill flow
CREATE FLOW backfill_2024 AS INSERT INTO ONCE all_events BY NAME SELECT * FROM archive_2024;
```

#### Pipeline settings & modes

| Setting | Options | Notes |
|---|---|---|
| **Pipeline mode** | **Triggered** (runs an update then stops) / **Continuous** (keeps running, low latency) | Triggered + schedule = cheap incremental; continuous = always-on cost |
| **Development vs production mode** | Dev: reuses cluster, **no automatic retries** → fast iteration. Prod: retries on failure, restarts cluster for recoverable errors | Toggle in UI / `development: true` |
| **Compute** | **Serverless** (recommended; performance-optimized or standard) or classic with autoscaling | Serverless enables incremental MV refresh |
| **Edition** (classic) | Core / Pro (adds CDC) / Advanced (adds expectations) | Serverless includes all |
| **Default catalog/schema** | Target for datasets | Pipelines publish to UC |
| **Channel** | Current / Preview runtime | |
| **Full refresh** | Recompute a table from scratch (clears streaming state/checkpoint) | Use after logic changes needing reprocessing; careful: sources may not retain history |
| `pipelines.reset.allowed = false` | Table property preventing full refresh of a table | Protect bronze whose sources expire |

#### Event log (Professional 4.3)

```sql
SELECT timestamp, event_type, message, details
FROM event_log(TABLE(main.sales.silver_orders))      -- or event_log('<pipeline-id>')
WHERE event_type IN ('flow_progress', 'update_progress');

-- Data quality metrics per expectation
SELECT details:flow_progress:data_quality:expectations
FROM event_log('<pipeline-id>') WHERE event_type = 'flow_progress';
```

Event types include `create_update`, `update_progress`, `flow_progress` (rows, backlog, data
quality), `flow_definition` (lineage/schema), `cluster_resources`, `user_action`, plus errors.
It can be published to a UC table for alerting.

#### Structured Streaming vs Declarative Pipelines (Professional 1.8)

| Choose **SDP** when | Choose **Structured Streaming (jobs)** when |
|---|---|
| Standard medallion ETL, many tables, dependencies | Custom sinks/logic: `foreachBatch` to arbitrary systems, complex per-batch side effects |
| Want managed checkpoints, retries, DAG, quality, lineage | Need fine control over triggers, state store, query lifecycle |
| SCD/CDC with AUTO CDC | Advanced stateful processing (`transformWithState`) beyond SDP support |
| Team prefers SQL | Integrating with existing streaming apps/libraries |
| Least operational overhead | Unusual sources/sinks not supported by pipelines |

### Use Cases

- Bronze/silver/gold pipeline in SQL, triggered hourly, serverless.
- Continuous low-latency pipeline from Kafka with expectations.
- CDC from Lakeflow Connect into SCD2 dimension with AUTO CDC.

### When NOT to

- One-off ad hoc transformations → notebook/SQL.
- Complex custom streaming sinks/side effects → Structured Streaming job.
- Continuous mode for data consumed daily → triggered.

### Why It's Important

- **Exam:** Associate 3.6 (ST vs MV vs view), Professional 1.4/1.6/1.8 and 4.3; most "least effort,
  production-ready" answers point here.

### Pricing

Serverless pipeline DBUs (performance or standard mode) or classic pipeline DBUs by edition;
continuous pipelines bill continuously.

### Hands-on Lab

Build the bronze→silver→gold pipeline above in Free Edition (ETL pipeline editor), run in
development mode, break an expectation, read the event log. See
[Associate Domain 3 labs](domain-3-data-transformation-and-modeling/labs.md).

### Exam Tips

- ST = **incremental/append**, each row once; MV = **always-correct result**, recomputed
  (incrementally where possible).
- Dev mode → no retries, cluster reuse; Prod mode → retries.
- Triggered vs continuous = **cost vs latency**.
- Full refresh resets streaming state — dangerous if source data has expired.
- `STREAM(table)` = incremental read; without it = snapshot.

### Related Terms

[AUTO CDC & SCD](../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) · [Expectations](../../01-databricks-fundamentals/pipelines/data-quality-expectations.md) ·
[Auto Loader](../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Structured Streaming](../../01-databricks-fundamentals/streaming/structured-streaming.md) ·
[Event log & monitoring](../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md)


## Medallion Architecture & Dimensional Modeling on Databricks — Bronze/Silver/Gold, Gold Objects, Materialized Views, UC Metric Views, Layout by Grain

> **Appears in:** [Associate](README.md) Sections 3.1, 3.6 (Gold layer objects: MVs, views, streaming tables, BI tables) · [Professional](../data-engineer-professional/README.md) Section **9** (9.1 layouts by grain/access/compaction; 9.2 dimensional models with MVs and UC metric views)
> *Concepts first: [`../../00-foundations/04-data-modeling.md`](../../00-foundations/04-data-modeling.md).*

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Materialized view** | A table that stores the result of a query and is refreshed (incrementally when possible) as sources change. | Pre-computed joins/aggregates that stay correct, even after upstream updates or deletes. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Metric view** | A Unity Catalog object defining business metrics (measures and dimensions) once. | Consistent numbers across dashboards, Genie and SQL. |
| **Streaming table** | A Delta table fed by a stream; each run processes only new input rows. | Incremental ingestion (append-only or CDC) with exactly-once guarantees. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Lakehouse** | Data-lake storage + warehouse reliability (via Delta Lake) + one governance layer (Unity Catalog). | One copy of data serving BI, data engineering and AI together. |
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Genie** | Ask-in-plain-English interface that writes SQL against curated tables. | Self-service answers for non-SQL users. |
| **VARIANT** | A column type that stores semi-structured JSON efficiently. | Ingest JSON with changing shape without breaking the schema; query fields with `:` paths. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Auto Loader** | Databricks' incremental file ingester (`cloudFiles` source): finds and loads only new files from cloud storage. | Ingesting landing-zone files reliably at any scale, with schema inference and evolution. |
| **Lakeflow Connect** | Managed connectors that ingest from SaaS apps (Salesforce, Workday…) and databases (SQL Server, Postgres…). | No-code/low-code ingestion with incremental loads handled for you. |
| **CDC** | Change data capture — capturing inserts, updates and deletes from a source as a stream of change events. | Keeping a copy in sync without reloading everything. |
| **Expectation** | A data-quality rule on a pipeline dataset (e.g. `id IS NOT NULL`) with an action: warn, drop row, or fail. | Catching bad data automatically and measuring quality every run. |
<!-- terms:end -->

### Definition

The **medallion architecture** organises lakehouse data into layers of increasing quality:
**bronze** (raw, as ingested), **silver** (cleaned, conformed, de-duplicated, joined), **gold**
(business-level aggregates and dimensional models for consumption). On top of gold, **UC metric
views** define governed business metrics once for dashboards, Genie, and SQL.

### Plain-English Analogy

**Ore → refined metal → jewellery.** Bronze is the ore exactly as mined (keep it — you may refine it
differently later). Silver is purified metal of known quality. Gold is the finished piece shaped for
a specific buyer.

### How It Works

![Medallion architecture: bronze (raw ingestion and history), silver (filtered, cleaned, augmented), gold (business-level aggregates) layers, feeding BI, ML, and streaming analytics](https://docs.databricks.com/aws/en/assets/images/medallion-architecture-15e2d57ad70d28b1701dda4f7271d862.png)

*Source: [Databricks docs — Medallion architecture](https://docs.databricks.com/aws/en/lakehouse/medallion). Read left to right: sources (batch and streaming) land unchanged in **bronze**, which preserves full history for replay; **silver** applies cleaning, validation, de-duplication, and joins so the data represents an enterprise view of key entities; **gold** shapes silver into project-specific, aggregated, read-optimized tables for reporting, ML, and apps. Quality and structure increase left to right; each layer can be rebuilt from the one before.*

```mermaid
flowchart LR
    subgraph Bronze["BRONZE — raw"]
        b1["append-only, source schema<br/>+ ingest metadata (_metadata.file_path,<br/>ingested_at, _rescued_data)"]
    end
    subgraph Silver["SILVER — cleaned & conformed"]
        s1["typed, deduped, validated (expectations)<br/>CDC applied (SCD1/SCD2)<br/>joined/enriched entities"]
    end
    subgraph Gold["GOLD — consumption"]
        g1["star schemas: facts + dims<br/>materialized-view aggregates<br/>metric views (semantic layer)"]
    end
    Bronze -->|"streaming tables<br/>(incremental)"| Silver -->|"MVs / streaming tables / tables"| Gold
    Gold --> BI[AI/BI dashboards & Genie]
    Gold --> ML[ML features]
    Gold --> SH[Sharing]
```

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Metric views — define a metric once, use it everywhere

![Diagram showing that metric views are defined on source tables and consumed by many interfaces](https://docs.databricks.com/aws/en/assets/images/what-is-e47897bcd7c9a7a16b119c3b1857ee42.png)

*Source: [Databricks docs — metric-views](https://docs.databricks.com/aws/en/metric-views/)*

**How to read it, step by step**

1. **Bottom:** source tables (facts and dimensions).
2. **Middle:** a **metric view** (YAML definition in Unity Catalog) declares *dimensions* (things you group by) and *measures* (aggregations such as `SUM(revenue)`).
3. **Top:** consumers — SQL (`MEASURE(revenue)`), AI/BI dashboards, Genie, external BI tools — all get the same number.

**What it means for you:** Stops the "three dashboards, three definitions of revenue" problem. Measures are aggregated correctly at whatever grain the query asks for.

**Exam angle:** Professional §9: semantic layer → **metric views**, queried with `MEASURE()`.

#### Figure 2 — Reference flow — BI and SQL analytics

![BI and SQL analytics reference architecture for Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-bi-114ee3ddee9652bd81a1f858b753ca0d.png)

*Source: [Databricks docs — lakehouse-architecture/reference#bi-and-sql-analytics](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#bi-and-sql-analytics)*

**How to read it, step by step**

1. **Gold tables** (and metric views) in Unity Catalog are the input.
2. **SQL warehouses** (compute built for SQL, ideally serverless) execute the queries, using Photon and caching.
3. **Consumers:** Databricks **AI/BI dashboards**, **Genie** spaces, the **SQL editor**, and external BI tools such as Tableau, Power BI or Amazon QuickSight over JDBC/ODBC.

**What it means for you:** Analysts never touch clusters — they point a SQL tool at a warehouse. Your gold layer design (clean names, aggregates, metric views) is what they experience.

**Exam angle:** Associate §1.2: *"BI dashboards / ad-hoc SQL"* → **SQL warehouse** (serverless preferred), not an all-purpose cluster.
<!-- visuals:end -->

### Key Concepts

#### Layer responsibilities

| | Bronze | Silver | Gold |
|---|---|---|---|
| Content | Raw records exactly as received (often STRING/VARIANT) | Cleaned, typed, deduped, conformed entities | Aggregates, star schemas, feature tables |
| Typical object | **Streaming table** (Auto Loader / Lakeflow Connect) | Streaming table (append/CDC), sometimes MV | **Materialized views**, tables, views, **metric views** |
| Quality rules | Minimal (keep everything; rescue bad data) | Expectations: drop/quarantine/fail | Business validations, reconciliation |
| Who reads | Data engineers | Engineers, data scientists, analytics engineers | Analysts, BI, executives, apps |
| Retention | Long (replay) unless PII limits | Long | Per use |
| Access | Most restricted (raw PII) | Restricted | Broadest (governed) |

#### Gold layer object choice (Associate 3.6)

| Object | Persisted | Freshness/refresh | Best for |
|---|---|---|---|
| **View** | ❌ | Always current (computed at query) | Light logic, security subsets, low query volume |
| **Materialized view** | ✅ | Refresh on schedule/trigger; incremental when possible | Expensive aggregations/joins read often (dashboards) |
| **Streaming table** | ✅ | Incremental, append | Real-time-ish gold from append streams (e.g., event counts) |
| **Table (BI/analytics table)** | ✅ | You write it (CTAS/MERGE in a job) | Full control, complex logic, snapshots |
| **Metric view** | ❌ (definition) | Query-time over source | Consistent KPIs across tools |

```mermaid
flowchart TD
    Q["Gold dataset needed"] --> A{"Read by many dashboards,<br/>expensive to compute?"}
    A -->|yes| B{"Source append-only and<br/>logic incremental by nature?"}
    B -->|yes| ST["Streaming table"]
    B -->|no| MV["Materialized view"]
    A -->|"no / must be always current<br/>& cheap"| V["View"]
    Q --> C{"Need a reusable governed<br/>KPI definition (Genie, BI)?"}
    C -->|yes| MET["Metric view"]
```

#### UC metric views (Professional 9.2)

A **metric view** is a UC object (defined in YAML) declaring a **source** (table/view/SQL), **dimensions**
(group-by attributes, possibly from joined dimension tables), and **measures** (aggregations like
`SUM(amount) - SUM(returns)`), so every consumer computes the KPI identically. Queried with the
`MEASURE()` function.

```sql
CREATE OR REPLACE VIEW main.gold.sales_metrics
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
source: main.gold.fact_sales
joins:
  - name: store
    source: main.gold.dim_store
    on: source.store_sk = store.store_sk
dimensions:
  - name: Order Month
    expr: DATE_TRUNC('MONTH', order_date)
  - name: Region
    expr: store.region
measures:
  - name: Revenue
    expr: SUM(amount)
  - name: Orders
    expr: COUNT(DISTINCT order_id)
  - name: Avg Order Value
    expr: SUM(amount) / COUNT(DISTINCT order_id)
$$;

SELECT `Region`, `Order Month`, MEASURE(`Revenue`), MEASURE(`Avg Order Value`)
FROM main.gold.sales_metrics
GROUP BY ALL;
```

Why not just a view? A ratio like "Avg Order Value" must be re-aggregated correctly at any grain
(region, month, region×month) — metric views compute measures at query time for the requested
dimensions, avoiding the classic "average of averages" error, and they're governed/discoverable and
used by Genie and AI/BI.

#### Dimensional models with MVs (Professional 9.2)

```sql
CREATE OR REPLACE MATERIALIZED VIEW main.gold.fact_daily_sales
CLUSTER BY (order_date)
AS SELECT o.order_date, s.store_sk, p.product_sk,
          SUM(o.qty) qty, SUM(o.amount) revenue, COUNT(*) lines
   FROM main.silver.order_lines o
   JOIN main.gold.dim_store s   ON o.store_id = s.store_id
   JOIN main.gold.dim_product p ON o.sku = p.sku AND p.is_current
   GROUP BY ALL;
```

- **Facts** pre-aggregated at a declared **grain** (day × store × product).
- **Dims** from silver; SCD2 dims via AUTO CDC.
- MVs keep the aggregates correct as silver changes (incremental refresh when possible).

#### Physical layout by grain & access (Professional 9.1)

| Principle | Practice |
|---|---|
| **Partitions aligned to data grain** (only if partitioning at all) | Partition daily fact tables by **date** (the grain/time key), never by a finer grain or high-cardinality ID; each partition ≥ ~1 GB |
| **Clustering aligned to access patterns** | `CLUSTER BY` the columns most used in filters/joins (e.g. `customer_id`, `event_date`); up to 4 keys; `CLUSTER BY AUTO` if unknown |
| **Compaction for balanced file sizes** | OPTIMIZE / auto compaction / predictive optimization → avoid small files and skewed file sizes |
| Iceberg tables | Same principles: partition transforms (`days(ts)`), sort orders, compaction |

### Use Cases

- Retail: bronze POS events → silver order lines (deduped) → gold daily sales MV + metric view used
  by Genie and dashboards.
- Finance: SCD2 customer dimension + fact table for "revenue by segment at time of sale".

### When NOT to

- Don't skip bronze for "efficiency" — you lose replay ability.
- Don't create gold MVs nobody queries (refresh cost).
- Don't use views for heavy aggregations read hundreds of times a day.

### Why It's Important

- **Exam:** Associate 3.6 (choose gold object), Professional 9.1–9.2 (layout & metric views).

### Hands-on Lab

Build bronze/silver/gold for `samples.tpch`, create a gold MV and a metric view, and query it with
`MEASURE()`. See [Professional Domain 9 labs](../data-engineer-professional/domain-9-data-modeling/labs.md).

### Exam Tips

- Raw + history for replay → **bronze**; clean/conformed → **silver**; aggregated/business → **gold**.
- Frequently read expensive aggregate → **materialized view**.
- One governed KPI definition used everywhere → **metric view** (query with `MEASURE()`).
- Partition by grain (date), cluster by access pattern, compact for balanced files.

### Related Terms

[Declarative pipelines](../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [AUTO CDC](../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) ·
[Layout](../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Databricks SQL](../../01-databricks-fundamentals/platform/databricks-sql.md)


## Data Quality — Pipeline Expectations, Quarantine Pattern, Constraints, Validation Rules, Quality Monitoring

> **Appears in:** [Associate](README.md) Section 3.7 (data quality checks and validation rules for Silver and Gold) · [Professional](../data-engineer-professional/README.md) Sections 3.4 (expectations to quarantine, drop, or fail), 4.3 (event log quality metrics), 4.4 (alerts)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Expectation** | A data-quality rule on a pipeline dataset (e.g. `id IS NOT NULL`) with an action: warn, drop row, or fail. | Catching bad data automatically and measuring quality every run. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Lakehouse** | Data-lake storage + warehouse reliability (via Delta Lake) + one governance layer (Unity Catalog). | One copy of data serving BI, data engineering and AI together. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
<!-- terms:end -->

### Definition

**Expectations** are named data-quality rules (SQL boolean expressions) declared on pipeline
datasets, with an **action on violation**: keep and record (**warn**), **drop** the row, or **fail**
the update. Outside pipelines, Delta **constraints** (`CHECK`, `NOT NULL`) enforce rules at write
time, and **data quality monitoring** tracks freshness/completeness/drift over time.

### Plain-English Analogy

A **factory quality-control line**: each inspector (expectation) checks one rule. Some just write
down defects and let the item pass (warn), some throw defective items in the bin (drop), some stop
the whole conveyor (fail), and a smart factory sends defective items to a **rework station**
(quarantine) instead of the bin.

### How It Works

```mermaid
flowchart LR
    IN[(bronze rows)] --> E1{"EXPECT order_id IS NOT NULL<br/>ON VIOLATION DROP ROW"}
    E1 -->|pass| E2{"EXPECT amount > 0<br/>(warn)"}
    E1 -->|fail| X1[dropped ✗<br/>counted in metrics]
    E2 -->|pass or fail| E3{"EXPECT currency IN ('PHP','USD')<br/>ON VIOLATION FAIL UPDATE"}
    E3 -->|pass| OUT[(silver rows)]
    E3 -->|fail| STOP[🛑 update fails, transaction rolled back]
    M[(event log: per-expectation<br/>passed / failed counts)] -.-> E1 & E2 & E3
```

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Expectations in the pipeline graph

![Pipeline expectations flow graph](https://docs.databricks.com/aws/en/assets/images/flow-graph-c2f8bac291da88399a8d8d13296b7c38.png)

*Source: [Databricks docs — ldp/expectations](https://docs.databricks.com/aws/en/ldp/expectations)*

**How to read it, step by step**

1. Each dataset node in the pipeline graph shows its **expectations** (data-quality constraints).
2. Selecting a dataset shows **records passed / failed** per expectation in the data quality tab.
3. The **data quality** panel shows, per expectation: name, constraint, action (warn/drop/fail), **records passed**, **records failed**, and % failed.
4. The same numbers are stored in the pipeline **event log** (`flow_progress` events → `details:flow_progress.data_quality.expectations`) so you can chart them over time.

**What it means for you:** Quality rules live next to the transformation and are measured on every update — visible data quality instead of a separate test suite that nobody runs. Because metrics land in the event log, you can alert when the failure rate jumps.

**Exam angle:** Associate §3: `CONSTRAINT name EXPECT (cond)` = warn (keep row, count failure).

#### Figure 2 — When an expectation fails the update — ON VIOLATION FAIL UPDATE

![Pipeline flow failure explanation graph](https://docs.databricks.com/aws/en/assets/images/flow-failure-bc56274739638e71c067e8740b190909.png)

*Source: [Databricks docs — ldp/expectations](https://docs.databricks.com/aws/en/ldp/expectations)*

**How to read it, step by step**

1. An expectation declared with `ON VIOLATION FAIL UPDATE` stops the flow at the first bad record.
2. The update fails, the transaction is rolled back, and the error names the expectation and record.
3. Because pipeline updates are transactional, **no partial data** from that update is committed.
4. Fix the data or the rule, then re-run the update (or full refresh the table if needed).

**What it means for you:** Use FAIL for invariants that must never break (e.g. primary key not null, amounts never negative in a finance table) — bad data never lands, at the cost of the pipeline stopping until someone acts.

**Exam angle:** Associate §3: three actions — **warn** (default, keep), **DROP ROW** (discard), **FAIL UPDATE** (stop).

#### Figure 3 — Multiple expectations on one dataset

![Pipeline with multiple expectations flow graph](https://docs.databricks.com/aws/en/assets/images/multiple-expectations-e760f5dee94c9619be11e355f3b3dc17.png)

*Source: [Databricks docs — ldp/expectations](https://docs.databricks.com/aws/en/ldp/expectations)*

**How to read it, step by step**

1. A dataset can carry several expectations, each with its own action.
2. In Python, `@dp.expect_all`, `@dp.expect_all_or_drop`, `@dp.expect_all_or_fail` take a dict of rules.
3. Metrics are reported per expectation.

**What it means for you:** Group related rules; quarantine pattern = one table keeps valid rows (`expect_all_or_drop`), another keeps the inverse for review.

**Exam angle:** Professional §3: quarantine invalid records rather than silently dropping them when auditability matters.
<!-- visuals:end -->

### Key Concepts

#### Expectation actions

| Action | SQL | Python | Effect | Metric |
|---|---|---|---|---|
| **Warn** (default) | `CONSTRAINT c EXPECT (cond)` | `@dp.expect("c", "cond")` | Invalid rows **kept** | Recorded |
| **Drop** | `... ON VIOLATION DROP ROW` | `@dp.expect_or_drop` | Invalid rows removed | Recorded |
| **Fail** | `... ON VIOLATION FAIL UPDATE` | `@dp.expect_or_fail` | Update fails; no partial write for that flow | Error in event log |
| Multiple | — | `@dp.expect_all({...})`, `expect_all_or_drop`, `expect_all_or_fail` | Group of rules | — |

#### Quarantine pattern (Professional 3.4)

Expectations don't natively route bad rows to another table — you implement quarantine by
**inverting the rules**:

```python
rules = {"valid_id": "order_id IS NOT NULL", "positive_amount": "amount > 0"}
quarantine_rule = "NOT({0})".format(" AND ".join(rules.values()))

@dp.table
@dp.expect_all_or_drop(rules)
def silver_orders():
    return spark.readStream.table("bronze_orders")

@dp.table
def quarantine_orders():
    return spark.readStream.table("bronze_orders").where(quarantine_rule)
```

Or tag rows with an `is_quarantined` flag in one table and split downstream (views/partitions).

```mermaid
flowchart LR
    B[(bronze)] --> G["silver_orders<br/>expect_all_or_drop(rules)"]
    B --> Q["quarantine_orders<br/>WHERE NOT(all rules)"]
    Q --> R[Review / fix / replay]
```

#### Delta table constraints (outside pipelines)

```sql
ALTER TABLE silver.orders ADD CONSTRAINT valid_amount CHECK (amount >= 0);
ALTER TABLE silver.orders ALTER COLUMN order_id SET NOT NULL;
```

A write containing **any** violating row **fails entirely** (atomic). Existing data must satisfy
the constraint when adding it.

#### Validation rules in plain Spark/SQL (Associate 3.7)

```python
from pyspark.sql import functions as F
checks = df.agg(
    F.sum(F.col("order_id").isNull().cast("int")).alias("null_ids"),
    (F.count("*") - F.countDistinct("order_id")).alias("dup_ids"),
    F.sum((F.col("amount") < 0).cast("int")).alias("neg_amounts"))
r = checks.first()
assert r.null_ids == 0 and r.dup_ids == 0, f"Quality check failed: {r}"
```

Common gold-layer validations: **uniqueness** of the grain key, **referential integrity** (every
fact key exists in its dimension → `left_anti` join returns 0), **row-count reconciliation** with
source, **freshness** (`max(event_ts)` recent), **accepted values**, **range checks**.

#### Monitoring data quality over time

- **Event log** expectation metrics (pipelines).
- **Data quality monitoring** (formerly Lakehouse Monitoring) in UC: profiles tables, tracks
  freshness/completeness anomalies, drift; results as metric tables + dashboards; alerts.
- **Lakehouse/SQL alerts** on quality queries (Professional 4.4).

### Use Cases

- Drop rows with null keys in silver (unusable), warn on missing optional fields.
- Fail the pipeline if currency codes outside the allowed list appear (contract breach).
- Quarantine malformed records for a data steward to fix.

### When NOT to

- Don't `FAIL UPDATE` on rules that commonly have a few bad rows — the whole pipeline stops.
- Don't silently `DROP` rows that must be accounted for (financial records) — quarantine.

### Why It's Important

- **Exam:** Associate 3.7; Professional 3.4 phrasing "quarantine, drop, or fail" maps 1:1 to the
  patterns above.

### Hands-on Lab

Add three expectations (warn/drop/fail) to a silver table; feed bad rows; inspect the pipeline UI
data-quality tab and the event log; implement the quarantine table. See
[Professional Domain 3 labs](../data-engineer-professional/domain-3-data-manipulation/labs.md).

### Exam Tips

- Default expectation = **warn** (rows kept, metrics recorded).
- `DROP ROW` = remove bad rows; `FAIL UPDATE` = stop.
- Quarantine = **separate table with inverted conditions**.
- Delta `CHECK` constraint violation → **whole write fails**.

### Related Terms

[Declarative pipelines](../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [Monitoring & event logs](../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) ·
[Quality foundations](../../00-foundations/09-data-quality-governance-security.md)


---

# Part 4 — Section 4: Working with Lakeflow Jobs (16%)

## Section guide


~7 questions. It asks: **"Can you orchestrate a multi-step pipeline — right task types, correct
dependencies, retries and conditional branches/loops, and the right trigger (time-based or
data-driven)?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Lakeflow Jobs** | Databricks' orchestrator (formerly Workflows): runs tasks on a schedule or trigger, in dependency order, with retries and alerts. | Automating production pipelines. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
| **DAG** | Directed acyclic graph — boxes connected by one-way arrows with no loops. | Represents task dependencies in jobs, pipelines and Spark plans. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **Idempotent** | Safe to run more than once with the same result (no duplicates). | Retries and re-runs don't corrupt data. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **SQL warehouse** | Compute built specifically for SQL queries and BI dashboards. | Serving analysts and BI tools fast and cheaply, with automatic scaling for many users. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **External location** | A Unity Catalog object pairing a cloud storage path with a storage credential. | Controls who may read/write files or create tables at that path. |
<!-- terms:end -->

### Why this section is shaped the way it is

A correct transformation that runs at the wrong time, in the wrong order, or not at all after a
transient failure is still a broken pipeline. Lakeflow Jobs (formerly Workflows) is the native
orchestrator; the exam tests its building blocks precisely: task types, DAG dependencies and run-if
conditions, retries, If/else and For each tasks, and the trigger types — especially choosing
**file arrival** or **table update** over a cron schedule when data arrival is unpredictable.

### Plain-English analogies

- **Job** = a flight schedule; **task** = a flight; **dependency** = connecting flight that waits for
  the inbound; **retry** = rebooking after a cancellation; **If/else** = weather diversion; **For each**
  = the same route flown to several cities.
- **Scheduled trigger** = the bus leaves at 8:00 whether passengers are there or not; **file arrival**
  = the taxi leaves when the passenger arrives; **table update** = the relay runner starts when the
  previous runner hands over the baton.

Reference doc: [`lakeflow-jobs.md`](../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md)
(+ [`databricks-sql.md`](../../01-databricks-fundamentals/platform/databricks-sql.md) for SQL/dashboard tasks,
[`lakeflow-declarative-pipelines.md`](../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) for pipeline tasks).

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Task dependencies — a four-task example job

![Task dependencies example diagram](https://docs.databricks.com/aws/en/assets/images/task-dependencies-diagram-7330f125a5f294e862dd5223baed4453.png)

*Source: [Databricks docs — jobs/run-if](https://docs.databricks.com/aws/en/jobs/run-if)*

**How to read it, step by step**

1. **Task 1** is the root; **Tasks 2 and 3** depend on it and can run in parallel.
2. **Task 4** depends on both 2 and 3.
3. Each dependent task has a **Run if** condition deciding whether it runs given its parents' outcomes.
4. Tasks without a dependency between them (2 and 3) start at the same time if compute allows — that is free parallelism.
5. A task can depend on several parents; it waits for all of them to finish before its Run-if condition is evaluated.

**What it means for you:** Jobs are DAGs (directed acyclic graphs — arrows only point forward, no loops): dependencies define both the **order** and the **parallelism** of a run. Designing the graph well shortens total run time.

**Exam angle:** Associate §4: run-if options — **All succeeded** (default), **At least one succeeded**, **None failed**, **All done**, **At least one failed**, **All failed**.

#### Figure 2 — Graph view — a run's task DAG

![Jobs graph view](https://docs.databricks.com/aws/en/assets/images/jobs-graph-view-b5531192581a05630243feaa9c52178b.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. Tasks as boxes with arrows for dependencies, coloured by status.
2. Click a failed task to see its error and output; use **Repair run** to rerun only failed tasks and their dependents.
3. Hover a task to see its duration and compute; click it to open output, logs and the Spark UI/query profile.
4. After fixing the cause, **Repair run** lets you choose which failed tasks to rerun; their downstream tasks rerun too, successful tasks keep their results.

**What it means for you:** Repair saves time and money — successful tasks are not rerun, and the repaired run keeps the same run ID with a new attempt number.

**Exam angle:** Associate §4: **Repair run** reruns failed + downstream tasks only.

#### Figure 3 — Matrix view — one job's history, task by task

![Jobs matrix view](https://docs.databricks.com/aws/en/assets/images/jobs-matrix-view-65c38b6a00bc5962ad2ed9548bb9458a.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. Columns = runs (newest on the left), rows = the job total plus each task.
2. Bar colour = status, bar height = duration.
3. Hover a cell to see that task's start time, duration and status for that run.
4. A task that is red in a few columns but green in others is **flaky** — look for timeouts, external dependencies or race conditions.
5. A bar growing taller run after run shows a task slowly degrading (growing data, missing OPTIMIZE).

**What it means for you:** The matrix shows *which task* fails intermittently or is getting slower over time — patterns you can't see by opening one run at a time.

**Exam angle:** Associate §4/§6: diagnose flaky tasks; then repair run.
<!-- visuals:end -->

### 4.1 — Control flow: retries, conditional tasks (branching, looping)

```mermaid
flowchart LR
    A["extract_api<br/>(notebook, retries=3,<br/>min interval 2 min)"] -->|sets task value rows| B{"If/else:<br/>{{tasks.extract_api.values.rows}} > 0"}
    B -->|true| C["For each region in<br/>['PH','SG','ID'] (concurrency 3)<br/>→ notebook load_region({{input}})"]
    B -->|false| D["SQL alert: no data"]
    C --> E["cleanup (run if: ALL_DONE)"]
```

| Feature | Detail |
|---|---|
| **Retries** | Per task: max retries, minimum interval between attempts, retry on timeout; serverless tasks may auto-retry (disable for non-idempotent work) |
| **Timeout** | Per task/job; fails the run if exceeded |
| **If/else condition task** | Compare two operands (`==`, `!=`, `>`, `>=`, `<`, `<=`) — literals, job parameters, task values — route to `true`/`false` branches |
| **For each task** | Runs a nested task once per item in a list (literal JSON array or task value), with configurable concurrency; item available as `{{input}}` |
| **Run-if conditions** | `ALL_SUCCESS` (default), `AT_LEAST_ONE_SUCCESS`, `NONE_FAILED`, `ALL_DONE`, `AT_LEAST_ONE_FAILED`, `ALL_FAILED` |
| **Task values** | `dbutils.jobs.taskValues.set(key, value)` → downstream `{{tasks.<task>.values.<key>}}` |
| **Run Job task** | Call another job (modular orchestration) |

### 4.2 — Task types and DAG dependencies

| Task type | Use for |
|---|---|
| Notebook | PySpark/SQL notebook logic (parameters via widgets) |
| **SQL** (query / file / alert) | SQL on a SQL warehouse; alerts as tasks |
| **Dashboard** | Refresh AI/BI dashboard, send snapshots to subscribers |
| **Pipeline** | Run a declarative pipeline update (option: full refresh) |
| Python script / wheel | Packaged code |
| dbt, JAR, Spark Submit | Other runtimes |
| Run Job | Another job |
| If/else, For each | Control flow |

Dependencies form a **DAG** (no cycles). Tasks without mutual dependencies run **in parallel**. A
failed upstream under `ALL_SUCCESS` marks dependents **Upstream failed** (skipped).

### 4.3 — Schedules and trigger types

| Trigger | Fires when | Config notes |
|---|---|---|
| **Scheduled** | Cron/interval time | Quartz cron + timezone; pause/unpause |
| **File arrival** | New files in a **UC volume or external location** path | Requires UC; checks roughly every minute; optional min time between triggers & wait-after-last-change |
| **Table update** | One or more UC tables updated (any/all) | Good for cross-team dependencies |
| **Continuous** | Always; new run when the previous ends | Streaming workloads |
| Manual / API | On demand | `run-now` |

### 4.4 — Time-based vs data-driven

```mermaid
flowchart TD
    Q["Choose a trigger"] --> A{"Does data arrive at a<br/>predictable time AND the SLA<br/>is clock-based (report by 7am)?"}
    A -->|yes| S["Scheduled"]
    A -->|no| B{"What signals readiness?"}
    B -->|"files land in storage/volume"| F["File arrival"]
    B -->|"another table is refreshed"| T["Table update"]
    B -->|"continuous stream"| C["Continuous"]
```

Data-driven triggers prevent **empty runs** (wasted compute) and **premature runs** (schedule fires
before data lands → incomplete output).

### Worked scenarios

1. **Supplier uploads files at random times 0–3 times per day; process within minutes of arrival.**
   → **File arrival trigger** on the volume/external location path.
2. **Marketing's gold job must run after Finance's `fx_rates` table refreshes (owned by another
   team, unpredictable time).** → **Table update trigger** on that table.
3. **Executive report must be ready by 07:00 Manila time; source loads finish by 05:00 reliably.** →
   **Scheduled** trigger (cron, timezone Asia/Manila).
4. **An API call fails ~5% of the time transiently.** → task **retries** with a minimum retry
   interval.
5. **Run the same notebook for 12 countries in parallel without 12 tasks.** → **For each** task with
   the country list, concurrency set.
6. **Only refresh the dashboard if the ingest task loaded > 0 rows.** → ingest sets a **task value**;
   **If/else** task checks it; dashboard task on the true branch.
7. **A cleanup task must always run, even if previous tasks fail.** → run-if **ALL_DONE**.
8. **A job's ingestion runs in a pipeline, then a SQL quality query, then a dashboard refresh.** →
   pipeline task → SQL task → dashboard task with dependencies.

### Common traps

| Trap | Reality |
|---|---|
| "Use a frequent schedule (every minute) to catch irregular files" | Wasteful/racy — use **file arrival** |
| "Retries fix logic bugs" | Retries fix **transient** failures; bugs fail every attempt |
| "For each = loop in Python inside one notebook" | The **For each task** gives per-iteration runs, retries, and parallelism in the UI |
| "File arrival works on any DBFS path" | Needs a **UC volume or external location** |
| "Dependents run after a failed upstream" | Under default `ALL_SUCCESS`, they're **upstream failed** |

### Must-know checklist

- [ ] Task types: notebook, SQL (query/alert), dashboard, pipeline, Python wheel, Run Job
- [ ] Run-if options, especially ALL_DONE / AT_LEAST_ONE_FAILED
- [ ] Retries, timeouts
- [ ] If/else and For each configuration; `{{input}}`; task values
- [ ] Scheduled vs file arrival vs table update vs continuous; when to choose each

Labs: [`labs.md`](domain-4-working-with-lakeflow-jobs/labs.md) · Practice: [`../practice-questions/domain-4-questions.md`](practice-questions/domain-4-questions.md)


## Lakeflow Jobs — Tasks, Task Types, DAG Dependencies, Triggers, Control Flow (If/Else, For Each), Parameters, Retries, Repair Runs, Notifications, Monitoring

> **Appears in:** [Associate](README.md) **Section 4 (16%)** and 6.1–6.2 · [Professional](../data-engineer-professional/README.md) Sections 1.5 (UI/API/CLI), 1.9 (If/Else, For Each), 1.10, 4.2, 4.5, 8.2 (repairs, parameter overrides)
> *Formerly known as: **Databricks Workflows** / Databricks Jobs.*

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Lakeflow Jobs** | Databricks' orchestrator (formerly Workflows): runs tasks on a schedule or trigger, in dependency order, with retries and alerts. | Automating production pipelines. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **DAG** | Directed acyclic graph — boxes connected by one-way arrows with no loops. | Represents task dependencies in jobs, pipelines and Spark plans. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
| **Repair run** | Re-running only the failed tasks of a job run (and their dependents). | Recover quickly without redoing successful work. |
| **CLI / SDK / REST API** | Ways to control Databricks from code: command line tool, language libraries, HTTP endpoints. | Automation and integration with other systems. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **SQL warehouse** | Compute built specifically for SQL queries and BI dashboards. | Serving analysts and BI tools fast and cheaply, with automatic scaling for many users. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Lakeflow Connect** | Managed connectors that ingest from SaaS apps (Salesforce, Workday…) and databases (SQL Server, Postgres…). | No-code/low-code ingestion with incremental loads handled for you. |
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
<!-- terms:end -->

### Definition

**Lakeflow Jobs** is Databricks' orchestrator: a **job** is a set of **tasks** (notebooks, Python
scripts/wheels, SQL, pipelines, dashboards, dbt, other jobs, …) arranged as a **DAG** of
dependencies, started by a **trigger** (schedule, file arrival, table update, continuous, manual/API),
with **parameters**, **retries**, **timeouts**, **notifications**, **control flow** (If/Else, For
Each, Run Job), and per-task **compute**.

### Plain-English Analogy

An **airport departure board + ground crew**: each flight (task) can't board until its inbound
connections land (dependencies); departures are scheduled (cron) or triggered by events (cargo
arrived); if a flight is cancelled, you rebook **only the affected passengers** (repair run) instead
of re-flying everyone.

### How It Works

![Example Lakeflow job in the UI with four tasks and a daily trigger](https://docs.databricks.com/aws/en/assets/images/example-job-overview-3afc40004602e65c871bd67edfa87f9b.png)

*Source: [Databricks docs — Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/). The Graph view shows tasks as boxes connected by dependency arrows (the DAG); the right panel shows job-level settings — trigger (daily schedule), compute, parameters, notifications. Tasks without dependencies between them run in parallel.*

```mermaid
flowchart LR
    T0(["Trigger: file arrival on<br/>/Volumes/main/raw/orders/"]) --> A
    A["ingest (pipeline task:<br/>bronze/silver)"] --> B{"check_rows<br/>(If/Else: {{tasks.ingest.values.rows}} > 0)"}
    B -->|true| C["For Each country in<br/>[PH, SG, MY]<br/>→ notebook build_gold(country)"]
    B -->|false| N["notify_no_data (SQL alert)"]
    C --> D["refresh_dashboard<br/>(dashboard task)"]
    C --> E["quality_checks (SQL task)"]
    E -. "Run if: AT_LEAST_ONE_FAILED" .-> F["page_oncall (webhook)"]
```

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Task dependencies — a four-task example job

![Task dependencies example diagram](https://docs.databricks.com/aws/en/assets/images/task-dependencies-diagram-7330f125a5f294e862dd5223baed4453.png)

*Source: [Databricks docs — jobs/run-if](https://docs.databricks.com/aws/en/jobs/run-if)*

**How to read it, step by step**

1. **Task 1** is the root; **Tasks 2 and 3** depend on it and can run in parallel.
2. **Task 4** depends on both 2 and 3.
3. Each dependent task has a **Run if** condition deciding whether it runs given its parents' outcomes.
4. Tasks without a dependency between them (2 and 3) start at the same time if compute allows — that is free parallelism.
5. A task can depend on several parents; it waits for all of them to finish before its Run-if condition is evaluated.

**What it means for you:** Jobs are DAGs (directed acyclic graphs — arrows only point forward, no loops): dependencies define both the **order** and the **parallelism** of a run. Designing the graph well shortens total run time.

**Exam angle:** Associate §4: run-if options — **All succeeded** (default), **At least one succeeded**, **None failed**, **All done**, **At least one failed**, **All failed**.

#### Figure 2 — How Run-if conditions play out

![Task dependencies example flow](https://docs.databricks.com/aws/en/assets/images/task-dependencies-flow-34b60644858ce1f6493cad3ebcbade71.png)

*Source: [Databricks docs — jobs/run-if](https://docs.databricks.com/aws/en/jobs/run-if)*

**How to read it, step by step**

1. The flow shows which tasks run or are **skipped/excluded** given each upstream outcome.
2. A cleanup/notification task with *All done* runs even if upstream failed.
3. *Upstream failed* tasks show as skipped when their Run-if is the default **All succeeded**.
4. The job run's final status reflects the outcome of its leaf tasks.

**What it means for you:** Run-if lets you express "always clean up", "send an alert only on failure" or "continue if at least one source loaded" without extra code or a second job.

**Exam angle:** Associate §4: pick **All done** for cleanup, **At least one failed** for failure handlers.

#### Figure 3 — Jobs & Pipelines list

![Jobs list view with callouts](https://docs.databricks.com/aws/en/assets/images/jobs-list-screenshot-9bda7e63ad2514aac69cdc485a2ca54f.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. The **Jobs & pipelines** page lists every job and pipeline you can see.
2. Numbered callouts mark filters: owner, type (job/pipeline/ingestion), tags, favorites, search.
3. Columns show each job's name, last runs (coloured dots), trigger/schedule, owner and tags.
4. Click a job to open its tasks, runs and settings.

**What it means for you:** Your starting screen for monitoring — filter to your team's jobs with tags, and spot recent failures from the run-status dots without opening each job.

**Exam angle:** Associate §4/§6: tag jobs for ownership and cost attribution.

#### Figure 4 — Runs tab — job and pipeline runs together

![Unified runs list](https://docs.databricks.com/aws/en/assets/images/runs-list-unified-4936fbdcf5e61b3d11a0055a02d765e6.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. The **Runs** tab combines job runs and pipeline updates.
2. Filters at the top (status, time, job), a graph of runs over time, and the run list below.
3. Each run row links to the run's graph, output and logs.
4. The graph above the list summarises status over the chosen time range.

**What it means for you:** One place to spot failure spikes across everything that is scheduled — both Lakeflow Jobs runs and pipeline updates — instead of checking jobs one by one.

**Exam angle:** Associate §6: monitor runs and identify failures.

#### Figure 5 — Matrix view — one job's history, task by task

![Jobs matrix view](https://docs.databricks.com/aws/en/assets/images/jobs-matrix-view-65c38b6a00bc5962ad2ed9548bb9458a.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. Columns = runs (newest on the left), rows = the job total plus each task.
2. Bar colour = status, bar height = duration.
3. Hover a cell to see that task's start time, duration and status for that run.
4. A task that is red in a few columns but green in others is **flaky** — look for timeouts, external dependencies or race conditions.
5. A bar growing taller run after run shows a task slowly degrading (growing data, missing OPTIMIZE).

**What it means for you:** The matrix shows *which task* fails intermittently or is getting slower over time — patterns you can't see by opening one run at a time.

**Exam angle:** Associate §4/§6: diagnose flaky tasks; then repair run.

#### Figure 6 — Graph view — a run's task DAG

![Jobs graph view](https://docs.databricks.com/aws/en/assets/images/jobs-graph-view-b5531192581a05630243feaa9c52178b.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. Tasks as boxes with arrows for dependencies, coloured by status.
2. Click a failed task to see its error and output; use **Repair run** to rerun only failed tasks and their dependents.
3. Hover a task to see its duration and compute; click it to open output, logs and the Spark UI/query profile.
4. After fixing the cause, **Repair run** lets you choose which failed tasks to rerun; their downstream tasks rerun too, successful tasks keep their results.

**What it means for you:** Repair saves time and money — successful tasks are not rerun, and the repaired run keeps the same run ID with a new attempt number.

**Exam angle:** Associate §4: **Repair run** reruns failed + downstream tasks only.

#### Figure 7 — Timeline view — when each task started and ended

![Jobs timeline view](https://docs.databricks.com/aws/en/assets/images/jobs-timeline-view-1d4d752cd20e85134bd9b40e3235f8f7.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. Horizontal bars per task on a time axis (a Gantt chart).
2. Gaps reveal waiting (e.g. compute start-up); long bars reveal the critical path.
3. Compare start times of tasks that depend on each other: a gap between a parent ending and a child starting is usually **compute start-up**.
4. Overlapping bars show parallel tasks.

**What it means for you:** Optimise the **critical path** (the longest chain of dependent tasks); speeding up a parallel task that is not on that path doesn't shorten the run. Shared job compute, pools or serverless remove start-up gaps.

**Exam angle:** Professional §5: reduce wall-clock time — shared job compute/pools/serverless to cut start-up gaps.

#### Figure 8 — For each task — iterations table

![Jobs For each task run history](https://docs.databricks.com/aws/en/assets/images/jobs-for-each-task-run-history-43e8013b346eb31d140a0bf392ac5550.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. A **For each** task runs a nested task once per input value (e.g. per table name), with configurable concurrency.
2. The iterations table lists each iteration's status; filter to failed ones.
3. The parent For each task receives an **input list** (static JSON or a task value from an upstream task).
4. **Concurrency** sets how many iterations run at the same time.
5. If iterations fail, repair reruns only the failed ones.

**What it means for you:** For each replaces copy-pasting the same task N times (one per table/region/customer) and keeps one definition to maintain.

**Exam angle:** Associate §4: control flow tasks — **If/else**, **For each**, **Run job**.
<!-- visuals:end -->

### Key Concepts

#### Task types (Associate 4.2)

| Task type | Runs |
|---|---|
| **Notebook** | A notebook (workspace or Git source) with parameters |
| **Python script** / **Python wheel** | `.py` file / entry point of a wheel |
| **SQL** | SQL query, SQL file, **alert**, or legacy dashboard on a SQL warehouse |
| **Dashboard** | Refresh an AI/BI dashboard (and optionally send snapshot to subscribers) |
| **Pipeline** | Trigger an update of a Lakeflow Spark Declarative Pipeline (optionally full refresh) |
| **dbt** | dbt Core project commands |
| **JAR / Spark Submit** | JVM workloads |
| **Run Job** | Trigger another job (modular orchestration) |
| **If/else condition** | Branch on a boolean expression |
| **For each** | Loop a nested task over a list of inputs (parallelism configurable) |
| **Power BI**, Lakeflow Connect ingestion, etc. | Integrations |

#### Dependencies and run-if conditions

Each task lists `depends_on`. **Run if** determines when it runs relative to upstream outcomes:

| Run if | Runs when upstream tasks… |
|---|---|
| `ALL_SUCCESS` (default) | all succeeded |
| `AT_LEAST_ONE_SUCCESS` | ≥1 succeeded |
| `NONE_FAILED` | none failed (some may be skipped) |
| `ALL_DONE` | all finished regardless of result (cleanup tasks) |
| `AT_LEAST_ONE_FAILED` | ≥1 failed (alerting/compensation) |
| `ALL_FAILED` | all failed |

If an upstream fails under ALL_SUCCESS, downstream tasks are **skipped/upstream failed**.

#### Triggers (Associate 4.3–4.4)

| Trigger | Starts the job when | Good for |
|---|---|---|
| **Scheduled** (cron + timezone, or simple interval) | Clock time | Data that lands at known times; SLA reports |
| **File arrival** | New files arrive in a UC **volume** or **external location** path (polled ~every minute; needs file-events/permission) | Irregular partner drops |
| **Table update** | Source UC table(s) are updated (any/all of a set) | Downstream jobs that depend on another team's tables |
| **Continuous** | Always running; new run starts as soon as previous ends | Streaming jobs |
| Manual / API / `Run Job` task | On demand | Ad hoc, external orchestrators |

Time-based vs data-driven:

```mermaid
flowchart TD
    Q["When should the downstream job run?"] --> A{"Data arrival time<br/>predictable & SLA is clock-based?"}
    A -->|yes| S["Scheduled trigger"]
    A -->|no| B{"Depends on files landing?"}
    B -->|yes| F["File arrival trigger"]
    B -->|no| C{"Depends on another team's<br/>UC table being refreshed?"}
    C -->|yes| T["Table update trigger"]
    C -->|"needs constant processing"| K["Continuous"]
```

Data-driven triggers avoid both **wasted runs** (nothing new) and **missed data** (schedule fired
before data arrived).

#### Parameters

| Kind | Detail |
|---|---|
| **Job parameters** | Key/values defined on the job, pushed to every task; override at run time ("Run now with different parameters") |
| **Task parameters** | Per-task values (notebook widgets, script args, SQL parameters) |
| **Dynamic value references** | `{{job.id}}`, `{{job.run_id}}`, `{{job.start_time.iso_date}}`, `{{job.parameters.env}}`, `{{tasks.ingest.values.rows}}`, `{{input}}` inside For Each |
| **Task values** | `dbutils.jobs.taskValues.set("rows", 1234)` in one task; read downstream via `{{tasks.<task>.values.<key>}}` or `taskValues.get` |

In a notebook: `dbutils.widgets.get("env")` reads the parameter.

#### Control flow (Associate 4.1, Professional 1.9)

- **If/else condition task**: compares operands (`==`, `!=`, `>`, `>=`, `<`, `<=`) using literal or
  dynamic values → `true`/`false` branches.
- **For each task**: iterates a nested task over an input list (JSON array literal or a task value
  like `{{tasks.list_files.values.files}}`), with **concurrency** setting; each iteration gets
  `{{input}}`.
- **Run Job task**: compose jobs.
- **Retries**: per task — max retries, min interval between retries, retry on timeout.
- **Timeouts**: per task/job; **duration warning thresholds** for notifications.
- **Conditional tasks via run-if** (cleanup/alerting).

#### Compute for tasks

- **Serverless** jobs compute (default recommendation), optionally performance-optimized.
- **Job clusters** (classic) created for the run; can be **shared across tasks** of the same job
  (one `job_cluster_key`) to avoid repeated startup.
- Existing all-purpose cluster (discouraged for production — cost, isolation).
- SQL tasks use a **SQL warehouse**; pipeline tasks use the pipeline's compute.

#### Repair runs & parameter overrides (Professional 8.2)

When a multi-task run fails, **Repair run** re-runs **only the failed tasks and their dependents**,
reusing successful tasks' results — optionally with **changed parameters**. Each repair is recorded
in run history.

```mermaid
flowchart LR
    A[ingest ✅] --> B[transform ❌] --> C[publish ⏭ skipped]
    A --> D[audit ✅]
    R["Repair run (with new param date=2026-12-09)"] -.re-runs.-> B
    R -.re-runs.-> C
```

```bash
databricks jobs repair-run 1234567 --rerun-tasks transform --job-parameters '{"date":"2026-12-09"}'
databricks jobs run-now 98765 --job-parameters '{"env":"prod","date":"2026-12-10"}'
```

#### Notifications & monitoring (Associate 6.1–6.2, Professional 4.2, 4.5)

- Notifications on **start, success, failure, duration warning, streaming backlog** to email,
  Slack, Teams, webhooks, PagerDuty.
- **Jobs UI**: runs list (status, duration, trigger), **matrix view** (task status across runs — spot
  recurring failures), **Graph** & **Timeline** (Gantt) views — find the **upstream blocker** and the
  longest task.
- **Run statuses**: `Pending`, `Queued`, `Running`, `Succeeded`, `Failed`, `Timed out`, `Canceled`,
  `Skipped`, `Upstream failed`, `Excluded`, `Succeeded with failures` (job-level when leaf failures
  are allowed).
- **Run history baselines**: compare current duration to previous runs to spot regressions
  (Associate 6.1); system table `system.lakeflow.job_run_timeline` / `job_task_run_timeline` for
  SQL trend analysis.
- **Queueing** and **max concurrent runs** settings control overlapping runs.

#### Creating/automating jobs (Professional 1.5)

| Method | Example |
|---|---|
| UI | Jobs & Pipelines → Create job |
| **Bundles** | `resources/jobs/*.yml` → `databricks bundle deploy` (recommended for prod) |
| CLI | `databricks jobs create --json @job.json`, `run-now`, `get-run`, `list-runs` |
| REST API | `POST /api/2.2/jobs/create`, `/jobs/run-now`, `/jobs/runs/get` |
| SDK | `WorkspaceClient().jobs.create(...)` |

```yaml
# resources/daily_sales.job.yml (bundle)
resources:
  jobs:
    daily_sales:
      name: daily_sales_${bundle.target}
      trigger:
        file_arrival: { url: /Volumes/main/raw/orders/ }
      parameters:
        - { name: env, default: ${bundle.target} }
      tasks:
        - task_key: ingest
          pipeline_task: { pipeline_id: ${resources.pipelines.sales_etl.id} }
        - task_key: gold
          depends_on: [{ task_key: ingest }]
          notebook_task: { notebook_path: ../src/build_gold.py }
          max_retries: 2
          min_retry_interval_millis: 60000
      email_notifications:
        on_failure: [oncall@acme.com]
```

### Use Cases

- Nightly: ingest → silver → gold → refresh dashboard → alert.
- Partner drop: file arrival trigger → For Each file group.
- Cross-team: table update trigger when `finance.gold.fx_rates` refreshes.

### When NOT to

- Pipeline-internal dependencies (bronze→silver→gold tables) are better declared **inside** a
  declarative pipeline; the job orchestrates the pipeline as one task plus non-pipeline work.
- Very high-frequency micro-orchestration (seconds) → streaming instead of jobs.

### Why It's Important

- **Exam:** Associate Section 4 = **16%**; Professional 1.5, 1.9, 8.2 and monitoring sections.

### Hands-on Lab

Build a 4-task job with a task value, an If/Else, a For Each over `["PH","SG"]`, a file arrival
trigger on a volume, then force a failure and use **Repair run**. See
[Associate Domain 4 labs](domain-4-working-with-lakeflow-jobs/labs.md).

### Exam Tips

- Re-run only failed tasks → **Repair run** (not "run now").
- Irregular file drops → **file arrival trigger**; depends on another table → **table update trigger**.
- Branching → **If/else task**; looping over a list → **For each task**.
- Pass values between tasks → **task values**.
- Cleanup regardless of outcome → run-if **ALL_DONE**.
- Production compute → **serverless jobs / job clusters**, not all-purpose.

### Related Terms

[Declarative pipelines](../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [Bundles](../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) ·
[CLI/SDK/API](../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md) · [Monitoring](../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md)


---

# Part 5 — Section 5: Implementing CI/CD (10%)

## Section guide


~5 questions. It asks: **"Can you manage code with Git folders and promote the same project through
dev, test, and prod with Declarative Automation Bundles and the Databricks CLI?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
| **Git folder** | A workspace folder linked to a Git repository (formerly Repos). | Version control, branches and pull requests for notebooks and code. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **CLI / SDK / REST API** | Ways to control Databricks from code: command line tool, language libraries, HTTP endpoints. | Automation and integration with other systems. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **Idempotent** | Safe to run more than once with the same result (no duplicates). | Retries and re-runs don't corrupt data. |
| **Principal / service principal** | A principal is any identity (user, group, service principal). A service principal is a non-human identity for automation. | Production jobs should run as a service principal, not a person. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
<!-- terms:end -->

### Why this section is shaped the way it is

Production data platforms fail most often because of unmanaged change. Databricks' answer is two
tools: **Git folders** (source control in the workspace) and **Declarative Automation Bundles**
(formerly Databricks Asset Bundles — IaC for jobs, pipelines, dashboards) driven by the **CLI** in CI
systems. The exam checks you know which tool does what, the Git workflow steps, how
**variables/targets/overrides** keep one codebase across environments, and the CLI verbs.

### Plain-English analogies

- **Git folder** = your working copy of the shared recipe book; **branch** = your draft; **pull
  request** = asking the head chef to approve it (done at the Git provider, not in Databricks).
- **Bundle** = shipping manifest + cargo; **target** = a destination with its own delivery rules;
  **variable** = a blank on the manifest filled per destination.
- **`bundle validate`** = checking the manifest for mistakes before the truck leaves; **`deploy`** =
  delivering; **`run`** = opening the shop; **`destroy`** = clearing out.

Reference docs: [`git-folders.md`](../../01-databricks-fundamentals/devops/git-folders.md) ·
[`declarative-automation-bundles.md`](../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) ·
[`cli-sdk-rest-api.md`](../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md) ·
foundation [`10-devops-and-cicd-for-data.md`](../../00-foundations/10-devops-and-cicd-for-data.md)

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Development → CI/CD with Declarative Automation Bundles

![Declarative Automation Bundles overview](https://docs.databricks.com/aws/en/assets/images/bundles-cicd-53be5f4860e8ebcedc2702f870290cda.png)

*Source: [Databricks docs — dev-tools/bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/)*

**How to read it, step by step**

1. **Develop locally or in a workspace**: code + `databricks.yml` (the bundle definition: jobs, pipelines, targets).
2. **Commit to Git**; a pull request triggers **CI** (e.g. GitHub Actions): `databricks bundle validate`, unit tests.
3. **Deploy** with `databricks bundle deploy -t staging` then `-t prod` — the same definition, different **targets** (workspaces/variables).
4. **Run** with `databricks bundle run <job>`; the deployed resources are owned by a service principal in prod.

**What it means for you:** Bundles make jobs/pipelines *code*: reviewed, versioned, and promoted identically across environments — no clicking in the UI in production.

**Exam angle:** Associate §5 / Professional §8: `databricks.yml`, targets (dev/staging/prod), `bundle validate/deploy/run`, `mode: development` prefixes resources and pauses schedules.

#### Figure 2 — A Databricks notebook in action (animated)

![Demo of Databricks notebook](https://assets.docs.databricks.com/_static/images/notebooks/notebook-demo.gif)

*Source: [Databricks docs — notebooks](https://docs.databricks.com/aws/en/notebooks/)*

**How to read it, step by step**

1. **Cells** hold code (Python, SQL, Scala, R) or Markdown; each cell runs on the attached compute and shows its result below.
2. **Language magic commands** (`%sql`, `%python`, `%md`, `%run`) let you mix languages in one notebook.
3. **Results** render as tables with built-in charts and download options.
4. The **compute selector** at the top shows what the notebook is attached to (serverless or a cluster).

**What it means for you:** A notebook is your interactive workbench: explore data, build transformations, and later schedule the same notebook as a job task.

**Exam angle:** Associate §1/§3: `%run` includes another notebook; `dbutils.widgets` parameterize notebooks for jobs; notebooks are versioned with Git folders.
<!-- visuals:end -->

### 5.1 — Git folders workflow in the workspace UI

```mermaid
flowchart LR
    C["Clone repo into Git folder<br/>(Create → Git folder)"] --> B["Create branch<br/>feature/x (Git dialog)"]
    B --> E["Edit notebooks / files"]
    E --> CM["Commit & push<br/>(select files + message)"]
    CM --> PR["Open pull request<br/>in GitHub/GitLab/ADO"]
    PR --> RV["Review + CI checks"] --> M["Merge to main"]
    M --> PL["Pull in Git folder /<br/>CD deploys"]
    S["Switch branch<br/>(Git dialog dropdown)"] -.-> E
```

| Action | Where |
|---|---|
| Clone, create/switch branch, pull, commit, push, merge/rebase, resolve conflicts | **Workspace Git dialog** |
| Create & review **pull requests**, approvals, CI status | **Git provider** (link from dialog) |
| Credentials | User settings → Linked accounts (PAT or GitHub App OAuth) |

### 5.2 — Variables and overrides across environments

```yaml
variables:
  catalog: { default: dev_catalog }
  min_workers: { default: 1 }

targets:
  dev:
    mode: development
    default: true
  test:
    variables: { catalog: test_catalog }
  prod:
    mode: production
    run_as: { service_principal_name: <sp-application-id> }
    variables: { catalog: prod_catalog, min_workers: 4 }
    resources:
      jobs:
        nightly:
          schedule: { quartz_cron_expression: "0 0 2 * * ?", timezone_id: Asia/Manila }
```

Precedence (highest first): `--var` CLI flag → `BUNDLE_VAR_<name>` env var → target `variables` →
variable `default`. Use `${var.catalog}`, `${bundle.target}`, `${resources.pipelines.p.id}`
substitutions. Target-level `resources` blocks **override/merge** settings for that environment only.

### 5.3 — Deploying bundles

`databricks bundle deploy -t <target>` uploads source files, builds artifacts (wheels), and
creates/updates **jobs, pipelines, dashboards, alerts, schemas, volumes, models, apps…** declared in
the bundle — idempotently, tracking state per target. `mode: development` prefixes names
(`[dev ana] nightly`) and pauses schedules; `mode: production` enforces production checks (e.g.,
`run_as`).

```mermaid
flowchart LR
    Code["One Git repo / bundle"] -->|"deploy -t dev"| Dev["dev workspace<br/>[dev user] job, paused,<br/>dev_catalog"]
    Code -->|"deploy -t test"| Test["test: test_catalog"]
    Code -->|"deploy -t prod (CI, service principal)"| Prod["prod: prod_catalog,<br/>scheduled, run_as SP"]
```

### 5.4 — Databricks CLI in CI/CD

| Command | Purpose |
|---|---|
| `databricks bundle init [template]` | Scaffold a project |
| `databricks bundle validate -t prod` | Check configuration (run on every PR) |
| `databricks bundle deploy -t prod` | Deploy |
| `databricks bundle run -t prod <resource>` | Run a job/pipeline from the bundle |
| `databricks bundle destroy -t dev` | Tear down |
| `databricks bundle summary` | Show deployed resources |
| `databricks bundle generate job --existing-job-id` | Bring an existing UI job into YAML |
| `databricks jobs …`, `workspace …`, `fs …` | Manage other assets |

CI authenticates as a **service principal** using **OAuth M2M** (`DATABRICKS_CLIENT_ID/SECRET`).

### Worked scenarios

1. **Same pipeline must write to `dev_catalog` in dev and `prod_catalog` in prod without code
   changes.** → bundle **variable** `catalog` + **target** overrides.
2. **Detect a YAML mistake before anything changes in prod.** → `databricks bundle validate -t prod`
   in CI.
3. **Promote jobs + pipeline + dashboard together.** → one bundle, `deploy -t prod`.
4. **Developer needs an isolated copy of the job that doesn't run on schedule.** → `mode: development`
   target (`deploy -t dev`).
5. **Where do you create a pull request?** → In the Git provider (link from Git folder dialog).
6. **Prod jobs must not run as an employee who might leave.** → `run_as` **service principal**.
7. **Hotfix needs a different catalog for one CI run.** → `--var="catalog=hotfix_catalog"`.

### Common traps

| Trap | Reality |
|---|---|
| "Git folders deploy jobs to prod" | Git folders sync **code**; job definitions are deployed with **bundles** |
| "Copy the project per environment" | One codebase + targets/variables |
| "PRs are created inside Databricks" | In the Git provider |
| "`bundle deploy` runs the job" | Deploy only creates/updates; `bundle run` runs |
| "Multiple `databricks.yml` per bundle" | Exactly **one**, others via `include` |

### Must-know checklist

- [ ] Git folder operations vs provider operations
- [ ] Bundle anatomy: bundle, include, variables, resources, targets, run_as, mode
- [ ] Variable precedence & substitutions
- [ ] CLI verbs: init, validate, deploy, run, destroy
- [ ] Service principal + OAuth for CI

Labs: [`labs.md`](domain-5-implementing-ci-cd/labs.md) · Practice: [`../practice-questions/domain-5-questions.md`](practice-questions/domain-5-questions.md)


## DevOps & CI/CD for Data — Git, Branching, Environments, Infrastructure as Code, Testing

> **Appears in:** Foundation for [Associate](README.md) Section 5 (CI/CD, 10%) and [Professional](../data-engineer-professional/README.md) Sections 1.1, 1.11 (project structure, tests) and 8.3–8.4 (bundles, Git-based CI/CD).

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Unit test** | Small automated tests of individual functions. | Catch bugs before they reach production. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Principal / service principal** | A principal is any identity (user, group, service principal). A service principal is a non-human identity for automation. | Production jobs should run as a service principal, not a person. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Metastore** | The top-level Unity Catalog container for one region; holds catalogs. | Workspaces in a region attach to it so they share the same governed data. |
<!-- terms:end -->

### Definition

- **Version control (Git)** records every change to code with who/when/why, and lets people work
  in parallel on **branches**.
- **CI (Continuous Integration)** automatically validates every change — runs tests, linting,
  config validation — before it's merged.
- **CD (Continuous Delivery/Deployment)** automatically promotes validated code to environments
  (dev → test/staging → prod).
- **Infrastructure as Code (IaC)** describes jobs, pipelines, clusters, and permissions in text
  files so they're deployed identically every time.

### Plain-English Analogy

Publishing a cookbook. Each chef drafts recipes in their own copy (**branch**). Before a recipe
goes into the official book, a test kitchen cooks it automatically (**CI tests**) and an editor
approves it (**pull request review**). The printing press then produces identical copies for
every restaurant in the chain (**CD + IaC**), so the Manila branch and the Cebu branch cook
exactly the same dish.

### Purpose

Data pipelines are software. Without DevOps, changes are made directly in production notebooks,
nobody knows which version is running, a fix in dev never reaches prod, and one bad edit breaks
the CEO dashboard. DevOps makes changes **reviewed, tested, repeatable, and reversible**.

### How It Works — a typical data CI/CD flow

```mermaid
flowchart LR
    Dev["Engineer edits code<br/>in a feature branch<br/>(Git folder / IDE)"] --> PR["Pull request"]
    PR --> CI["CI pipeline<br/>(GitHub Actions / Azure DevOps)<br/>lint · unit tests · bundle validate"]
    CI -->|pass + review| Main["Merge to main"]
    Main --> CDtest["CD: deploy bundle<br/>target = staging"]
    CDtest --> IT["Integration tests<br/>on staging data"]
    IT -->|pass| CDprod["CD: deploy bundle<br/>target = prod<br/>(service principal)"]
    CDprod --> Run["Jobs & pipelines<br/>run in prod"]
```

1. Work happens on a **feature branch** — never directly on `main`.
2. A **pull request (PR)** proposes merging; teammates review the diff.
3. **CI** runs automatically on the PR: unit tests (pytest), linting, and `databricks bundle
   validate` to catch configuration errors.
4. After merge, **CD** deploys the same code to **staging** with staging settings (catalog, cluster
   sizes, schedules) and runs integration tests.
5. If green, CD deploys to **prod**, typically authenticating as a **service principal**, so
   production doesn't depend on any one person's account.

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Development → CI/CD with Declarative Automation Bundles

![Declarative Automation Bundles overview](https://docs.databricks.com/aws/en/assets/images/bundles-cicd-53be5f4860e8ebcedc2702f870290cda.png)

*Source: [Databricks docs — dev-tools/bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/)*

**How to read it, step by step**

1. **Develop locally or in a workspace**: code + `databricks.yml` (the bundle definition: jobs, pipelines, targets).
2. **Commit to Git**; a pull request triggers **CI** (e.g. GitHub Actions): `databricks bundle validate`, unit tests.
3. **Deploy** with `databricks bundle deploy -t staging` then `-t prod` — the same definition, different **targets** (workspaces/variables).
4. **Run** with `databricks bundle run <job>`; the deployed resources are owned by a service principal in prod.

**What it means for you:** Bundles make jobs/pipelines *code*: reviewed, versioned, and promoted identically across environments — no clicking in the UI in production.

**Exam angle:** Associate §5 / Professional §8: `databricks.yml`, targets (dev/staging/prod), `bundle validate/deploy/run`, `mode: development` prefixes resources and pauses schedules.

#### Figure 2 — Task dependencies — a four-task example job

![Task dependencies example diagram](https://docs.databricks.com/aws/en/assets/images/task-dependencies-diagram-7330f125a5f294e862dd5223baed4453.png)

*Source: [Databricks docs — jobs/run-if](https://docs.databricks.com/aws/en/jobs/run-if)*

**How to read it, step by step**

1. **Task 1** is the root; **Tasks 2 and 3** depend on it and can run in parallel.
2. **Task 4** depends on both 2 and 3.
3. Each dependent task has a **Run if** condition deciding whether it runs given its parents' outcomes.
4. Tasks without a dependency between them (2 and 3) start at the same time if compute allows — that is free parallelism.
5. A task can depend on several parents; it waits for all of them to finish before its Run-if condition is evaluated.

**What it means for you:** Jobs are DAGs (directed acyclic graphs — arrows only point forward, no loops): dependencies define both the **order** and the **parallelism** of a run. Designing the graph well shortens total run time.

**Exam angle:** Associate §4: run-if options — **All succeeded** (default), **At least one succeeded**, **None failed**, **All done**, **At least one failed**, **All failed**.
<!-- visuals:end -->

### Key Concepts

#### Git vocabulary

| Term | Meaning |
|---|---|
| Repository | The project's code + full history |
| Commit | A saved snapshot with a message |
| Branch | An independent line of work (`main`, `feature/add-scd2`) |
| Clone / pull / push | Copy repo locally / fetch remote changes / send your commits |
| Merge | Combine branches |
| Merge conflict | Both branches changed the same lines — resolve manually |
| Pull request (PR) / merge request | Request + review before merging |
| Tag / release | Named version (`v1.4.0`) |

#### Branching strategies

| Strategy | Shape | Fits |
|---|---|---|
| **Trunk-based** | Short-lived feature branches merged to `main` often | Most data teams; works well with bundles |
| **GitFlow** | `develop`, `release/*`, `hotfix/*` branches | Heavier release processes |
| **Environment branches** | `dev`, `staging`, `prod` branches | Simple but drift-prone; prefer one codebase + per-target config |

#### Environments and configuration

The core principle the Associate exam tests (Section 5.2): **one codebase, many environments**,
with differences expressed as **variables and per-target overrides**, never as copied code.

| Thing that differs per environment | Example dev | Example prod |
|---|---|---|
| Catalog / schema | `dev_catalog` | `prod_catalog` |
| Compute size | small / serverless | larger / serverless performance mode |
| Schedules | paused | daily 02:00 |
| Run-as identity | the developer | a service principal |
| Notifications | none | on-call email/Slack |

#### Infrastructure as Code on Databricks

- **Declarative Automation Bundles** (formerly Databricks Asset Bundles, "DABs") — YAML (or
  Python) files describing jobs, pipelines, dashboards, etc., deployed with
  `databricks bundle deploy -t <target>`. The exam's main CD tool.
- **Terraform provider** — for workspace/account infrastructure (workspaces, metastores, networking).
- **Databricks CLI / REST API / SDK** — scripting and automation.

#### Testing pyramid for data

```mermaid
flowchart TB
    E2E["End-to-end / data validation<br/>(few, slow): full pipeline on staging"]
    INT["Integration tests: pipeline + real tables"]
    UNIT["Unit tests (many, fast): pure functions<br/>with small in-memory DataFrames"]
    UNIT --> INT --> E2E
```

Plus **data tests** at runtime (expectations, constraints) — they test the *data*, while unit tests
test the *code*.

#### Secrets

Never hard-code passwords or tokens in notebooks or Git. Use a secret store (Databricks **secret
scopes**, backed by Databricks or a cloud key vault) and reference them:
`dbutils.secrets.get(scope="jdbc", key="password")` — values are redacted in output.

### Use Cases

- Adding a new column to a gold table: branch → change → unit test → PR → CI validates bundle → merge
  → deploy to staging → integration test → prod.
- Hotfix for a failing production job: branch from `main`, fix, fast-track PR, redeploy.
- Spinning up an identical pipeline for a new country by adding a target/variable, not copying code.

### When NOT to (anti-patterns)

- Editing production jobs in the UI by hand ("ClickOps") — they drift from Git.
- One copy of the code per environment.
- Personal access tokens of an individual in production automation — use service principals and
  OAuth.

### Why It's Important

- **Real world:** most data incidents are caused by unreviewed changes.
- **Exam:** Associate 5.1–5.4 (Git folders workflow, bundle variables/overrides, bundle deploy,
  CLI) and Professional 1.1, 1.11, 8.3, 8.4.

### Hands-on Lab

Create a Git folder linked to a personal GitHub repo, create a branch, commit a notebook, open a
PR; then initialise a bundle with `databricks bundle init`, add a `dev` and `prod` target with
different `catalog` variables, and run `databricks bundle validate -t prod`. See Associate
[Domain 5 labs](domain-5-implementing-ci-cd/labs.md).

### Exam Tips

- "Same code, different catalog/cluster per environment" → **bundle variables + target overrides**.
- "Catch config errors before deploying" → **`databricks bundle validate`**.
- "Production jobs shouldn't run as a human" → **service principal** (`run_as`).
- "Pull request" is created in the **Git provider** (GitHub, etc.) — Git folders link out to it.

### Related Terms

[Git folders](../../01-databricks-fundamentals/devops/git-folders.md) ·
[Declarative Automation Bundles](../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) ·
[CLI, SDK & REST API](../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md) ·
[Testing & dependencies](../../01-databricks-fundamentals/devops/testing-and-dependencies.md)


## Databricks Git Folders — Clone, Branch, Commit, Push, Pull, Merge, Pull Requests, Production Deployment

> **Appears in:** [Associate](README.md) Section 5.1 (manage code workflows in the workspace UI with Git folders) · [Professional](../data-engineer-professional/README.md) Section 8.4 (Git-based CI/CD with Git folders)
> *Formerly known as: **Databricks Repos**.*

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Git folder** | A workspace folder linked to a Git repository (formerly Repos). | Version control, branches and pull requests for notebooks and code. |
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
| **Principal / service principal** | A principal is any identity (user, group, service principal). A service principal is a non-human identity for automation. | Production jobs should run as a service principal, not a person. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **CLI / SDK / REST API** | Ways to control Databricks from code: command line tool, language libraries, HTTP endpoints. | Automation and integration with other systems. |
<!-- terms:end -->

### Definition

A **Git folder** is a workspace folder linked to a remote Git repository (GitHub, GitLab, Azure
DevOps, Bitbucket, AWS CodeCommit…). From the workspace UI you can **clone**, **create/switch
branches**, **pull**, **commit and push**, **merge/rebase**, and resolve conflicts — while
**pull requests** are opened and reviewed in the Git provider.

### Plain-English Analogy

A Git folder is a **local working copy of a shared document library**, sitting on your desk in the
workspace. You edit your copy on a branch, "check in" changes (commit + push), and request that
your changes be merged into the official version (pull request) at the library's front desk (the
Git provider).

### How It Works

```mermaid
sequenceDiagram
    participant Dev as Developer (workspace UI)
    participant GF as Git folder (/Workspace/Users/ana/sales-etl)
    participant GH as GitHub
    Dev->>GF: Create Git folder (clone repo URL, using linked Git credential)
    Dev->>GF: Create branch feature/scd2
    Dev->>GF: Edit notebooks/.py files, run tests
    Dev->>GF: Commit & push (Git dialog: select files, message)
    GF->>GH: push feature/scd2
    Dev->>GH: Open pull request feature/scd2 → main (review, CI checks)
    GH->>GH: Merge after approval
    Note over GH: CI/CD (GitHub Actions) deploys bundle / updates prod Git folder
```

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Development → CI/CD with Declarative Automation Bundles

![Declarative Automation Bundles overview](https://docs.databricks.com/aws/en/assets/images/bundles-cicd-53be5f4860e8ebcedc2702f870290cda.png)

*Source: [Databricks docs — dev-tools/bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/)*

**How to read it, step by step**

1. **Develop locally or in a workspace**: code + `databricks.yml` (the bundle definition: jobs, pipelines, targets).
2. **Commit to Git**; a pull request triggers **CI** (e.g. GitHub Actions): `databricks bundle validate`, unit tests.
3. **Deploy** with `databricks bundle deploy -t staging` then `-t prod` — the same definition, different **targets** (workspaces/variables).
4. **Run** with `databricks bundle run <job>`; the deployed resources are owned by a service principal in prod.

**What it means for you:** Bundles make jobs/pipelines *code*: reviewed, versioned, and promoted identically across environments — no clicking in the UI in production.

**Exam angle:** Associate §5 / Professional §8: `databricks.yml`, targets (dev/staging/prod), `bundle validate/deploy/run`, `mode: development` prefixes resources and pauses schedules.

#### Figure 2 — A Databricks notebook in action (animated)

![Demo of Databricks notebook](https://assets.docs.databricks.com/_static/images/notebooks/notebook-demo.gif)

*Source: [Databricks docs — notebooks](https://docs.databricks.com/aws/en/notebooks/)*

**How to read it, step by step**

1. **Cells** hold code (Python, SQL, Scala, R) or Markdown; each cell runs on the attached compute and shows its result below.
2. **Language magic commands** (`%sql`, `%python`, `%md`, `%run`) let you mix languages in one notebook.
3. **Results** render as tables with built-in charts and download options.
4. The **compute selector** at the top shows what the notebook is attached to (serverless or a cluster).

**What it means for you:** A notebook is your interactive workbench: explore data, build transformations, and later schedule the same notebook as a job task.

**Exam angle:** Associate §1/§3: `%run` includes another notebook; `dbutils.widgets` parameterize notebooks for jobs; notebooks are versioned with Git folders.
<!-- visuals:end -->

### Key Concepts

#### Operations available in the Git folder UI

| Operation | Where |
|---|---|
| Clone | Workspace → Create → Git folder (repo URL, provider) |
| Create / switch branch | Git dialog → branch dropdown → **Create branch** / select |
| Pull | Git dialog → **Pull** (bring remote changes) |
| Commit & push | Git dialog → select changed files → message → **Commit & Push** |
| Merge / rebase branches | Git dialog → Merge / Rebase (supported) |
| Resolve conflicts | Conflict UI when pull/merge conflicts |
| Reset / discard changes | Git dialog |
| **Pull request** | **In the Git provider** (the Git dialog can link to create it) |
| Sparse checkout | Clone only some folders of a big monorepo |

#### Credentials

Each user links a **Git credential** (personal access token or OAuth via the Databricks GitHub
App) under **Settings → Linked accounts**. Service principals can have Git credentials for
automation.

#### What is versioned

Notebooks (stored as source `.py`/`.sql`/`.ipynb`), workspace files (`.py` modules, `.yml`,
requirements), folders. **Not** versioned: job configs created in the UI (use **bundles** for that),
cluster settings, data.

#### Production patterns with Git folders (Professional 8.4)

| Pattern | How | Trade-off |
|---|---|---|
| **Jobs use Git source directly** | Job task source = Git provider + branch/tag/commit; each run checks out that ref | Simple; always runs the committed code; no workspace copy drift |
| **Prod Git folder updated by CI** | A Git folder in a restricted prod location; CI calls `databricks repos update --branch main` (Git folder API) after merge | Familiar; must lock down manual edits |
| **Bundles (recommended)** | CI runs `databricks bundle deploy -t prod` from the merged commit | Deploys jobs + pipelines + code consistently; IaC |

```bash
# CI step after merge to main — update the production Git folder to the latest main
databricks repos update /Workspace/Production/sales-etl --branch main
```

#### Best practices

- Never develop directly on `main`; one branch per change; small PRs.
- Keep notebooks thin; put logic in `.py` modules (importable, testable).
- Each developer has **their own Git folder** under their user folder (avoid shared working copies).
- Lock prod folders (permissions) so only CI's service principal can update them.

### Use Cases

- Analyst-engineer pair working on separate branches of the same pipeline repo.
- Hotfix: create branch from `main`, fix, push, PR, merge, CI deploys.

### When NOT to

- Don't treat a Git folder as the deployment mechanism for jobs/pipelines definitions — use bundles
  (job settings aren't in Git otherwise).
- Don't share one Git folder among many developers.

### Why It's Important

- **Exam:** Associate 5.1 lists exactly: branching, switching branches, committing, pushing, creating
  pull requests. Trap: PRs and code review happen in the **Git provider**, not inside Databricks.

### Hands-on Lab

Link GitHub (personal access token), create a Git folder for a personal repo, create a branch, commit
a notebook, push, open a PR on GitHub, merge, then **Pull** in the Git folder. See
[Associate Domain 5 labs](domain-5-implementing-ci-cd/labs.md).

### Exam Tips

- Repos → **Git folders** (same feature, new name).
- Workspace UI supports clone/branch/commit/push/pull/merge; **PR creation and review = Git provider**.
- Jobs can reference **Git source** (branch/tag/commit) for production runs.
- Production deployment of jobs/pipelines → **Declarative Automation Bundles** via CI.

### Related Terms

[Bundles](../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [CLI/SDK/API](../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md) ·
[DevOps foundations](../../00-foundations/10-devops-and-cicd-for-data.md)


## Declarative Automation Bundles — `databricks.yml`, Resources, Targets, Variables & Overrides, Artifacts, Deploy/Run/Destroy

> **Appears in:** [Associate](README.md) Sections 5.2 (variables and overrides across dev/test/prod), 5.3 (deploy bundles to package/promote jobs, pipelines, assets), 5.4 (CLI validate/deploy) · [Professional](../data-engineer-professional/README.md) Sections 1.1 (project structure), 8.3 (deploy resources with bundles)
> *Formerly known as: **Databricks Asset Bundles (DABs)** — renamed March 16, 2026; non-breaking: same `databricks bundle` CLI commands and `databricks.yml` files.*

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **CLI / SDK / REST API** | Ways to control Databricks from code: command line tool, language libraries, HTTP endpoints. | Automation and integration with other systems. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Target (bundle)** | A named deployment environment in a bundle (dev, staging, prod) with its own workspace and variables. | Promoting the same code through environments. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Principal / service principal** | A principal is any identity (user, group, service principal). A service principal is a non-human identity for automation. | Production jobs should run as a service principal, not a person. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Idempotent** | Safe to run more than once with the same result (no duplicates). | Retries and re-runs don't corrupt data. |
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
<!-- terms:end -->

### Definition

A **bundle** is a folder of source code plus YAML (or Python) configuration — rooted at exactly one
**`databricks.yml`** — that declares Databricks **resources** (jobs, pipelines, dashboards, alerts,
models, apps, schemas, volumes…) and **targets** (environments like dev/staging/prod). The
Databricks CLI validates, deploys, runs, and destroys the bundle — infrastructure-as-code for
Databricks.

### Plain-English Analogy

A **shipping manifest plus the cargo**: the manifest (`databricks.yml`) lists every crate (job,
pipeline, notebook) and per-destination instructions (targets: "deliver to Manila warehouse,
use the small truck" vs "deliver to Singapore, use the big truck"). The CLI is the logistics
company that delivers the exact same cargo to each destination according to the manifest.

### How It Works

```mermaid
flowchart LR
    subgraph Repo["Git repo = bundle root"]
        Y["databricks.yml<br/>bundle · include · variables · targets"]
        R["resources/*.yml<br/>jobs, pipelines, dashboards"]
        S["src/ (notebooks, .py, SQL)"]
        A["artifacts (wheel build)"]
    end
    Repo -->|"databricks bundle validate -t prod"| V[Resolved config ✓]
    V -->|"databricks bundle deploy -t prod"| D["Uploads files to workspace<br/>creates/updates resources<br/>(state tracked per target)"]
    D --> WSd["dev workspace:<br/>[dev ana] daily_sales (paused)"]
    D --> WSp["prod workspace:<br/>daily_sales (run_as SP, scheduled)"]
    D -->|"databricks bundle run -t prod daily_sales"| RUN[Job run]
```

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Development → CI/CD with Declarative Automation Bundles

![Declarative Automation Bundles overview](https://docs.databricks.com/aws/en/assets/images/bundles-cicd-53be5f4860e8ebcedc2702f870290cda.png)

*Source: [Databricks docs — dev-tools/bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/)*

**How to read it, step by step**

1. **Develop locally or in a workspace**: code + `databricks.yml` (the bundle definition: jobs, pipelines, targets).
2. **Commit to Git**; a pull request triggers **CI** (e.g. GitHub Actions): `databricks bundle validate`, unit tests.
3. **Deploy** with `databricks bundle deploy -t staging` then `-t prod` — the same definition, different **targets** (workspaces/variables).
4. **Run** with `databricks bundle run <job>`; the deployed resources are owned by a service principal in prod.

**What it means for you:** Bundles make jobs/pipelines *code*: reviewed, versioned, and promoted identically across environments — no clicking in the UI in production.

**Exam angle:** Associate §5 / Professional §8: `databricks.yml`, targets (dev/staging/prod), `bundle validate/deploy/run`, `mode: development` prefixes resources and pauses schedules.
<!-- visuals:end -->

### Key Concepts

#### `databricks.yml` anatomy

```yaml
bundle:
  name: sales_etl

include:
  - resources/*.yml

variables:
  catalog:
    description: Target catalog
    default: dev_catalog
  warehouse_id:
    lookup:
      warehouse: "Shared Serverless"      # resolve an ID by name
  notify_email:
    default: ""

artifacts:
  sales_lib:
    type: whl
    build: uv build --wheel
    path: .

targets:
  dev:
    mode: development          # prefixes resource names with [dev <user>], pauses schedules, deploys per-user
    default: true
    workspace:
      host: https://dev-workspace.cloud.databricks.com
  staging:
    workspace:
      host: https://staging-workspace.cloud.databricks.com
    variables:
      catalog: staging_catalog
  prod:
    mode: production           # validates prod best practices (e.g., run_as, no dev-mode overrides)
    workspace:
      host: https://prod-workspace.cloud.databricks.com
      root_path: /Workspace/Shared/.bundle/${bundle.name}/${bundle.target}
    run_as:
      service_principal_name: 6b1c...-sp-uuid
    variables:
      catalog: prod_catalog
      notify_email: oncall@acme.com
    resources:                 # target-specific override of a resource defined in resources/
      jobs:
        daily_sales:
          schedule:
            quartz_cron_expression: "0 0 2 * * ?"
            timezone_id: Asia/Manila
            pause_status: UNPAUSED
          job_clusters:
            - job_cluster_key: main
              new_cluster: { num_workers: 8 }
```

```yaml
# resources/sales.yml
resources:
  pipelines:
    sales_etl:
      name: sales_etl
      catalog: ${var.catalog}
      schema: sales
      serverless: true
      libraries:
        - glob: { include: ../src/pipelines/** }
  jobs:
    daily_sales:
      name: daily_sales
      tasks:
        - task_key: refresh
          pipeline_task: { pipeline_id: ${resources.pipelines.sales_etl.id} }
        - task_key: gold
          depends_on: [{ task_key: refresh }]
          python_wheel_task: { package_name: sales_lib, entry_point: build_gold }
          libraries: [{ whl: ../dist/*.whl }]
          environment_key: default
      parameters:
        - { name: catalog, default: "${var.catalog}" }
      email_notifications:
        on_failure: ["${var.notify_email}"]
```

#### Variables & overrides (Associate 5.2)

| Mechanism | Example | Priority |
|---|---|---|
| Variable default | `variables.catalog.default` | lowest |
| Target `variables:` | `targets.prod.variables.catalog: prod_catalog` | ↑ |
| Env var | `BUNDLE_VAR_catalog=hotfix_catalog` | ↑ |
| CLI flag | `--var="catalog=qa_catalog"` | highest |
| Target resource override | `targets.prod.resources.jobs.daily_sales.schedule` | merges into base resource |
| Lookup variables | `lookup: { cluster_policy: "Prod policy" }` → resolves ID per workspace |  |
| Substitutions | `${bundle.target}`, `${workspace.current_user.userName}`, `${resources.pipelines.x.id}`, `${var.x}` | |

**One codebase, many environments**: the same job YAML deploys to dev with `dev_catalog` and paused
schedule, and to prod with `prod_catalog`, a service principal, and a live schedule.

#### Deployment modes

| `mode: development` | `mode: production` |
|---|---|
| Resource names prefixed `[dev <user>]` | Real names |
| Schedules/triggers **paused** | Active |
| Deployed under user's folder; concurrent devs don't collide | Shared root path |
| Allows `--compute-id` override to an interactive cluster | Validates `run_as`, disallows certain overrides |
| Pipelines in development mode | Pipelines in production mode |

#### CLI lifecycle (Associate 5.4)

```bash
databricks bundle init                         # from a template (default-python, default-sql, lakeflow-pipelines, custom)
databricks bundle validate -t prod             # syntax + resolution checks — run in CI on every PR
databricks bundle summary -t prod              # show deployed resources & URLs
databricks bundle deploy -t dev                # build artifacts, upload files, create/update resources
databricks bundle run -t dev daily_sales       # run a job or pipeline defined in the bundle
databricks bundle run -t dev sales_etl --full-refresh-all   # pipeline full refresh
databricks bundle destroy -t dev               # remove deployed resources & files
databricks bundle generate job --existing-job-id 123   # import an existing UI job into YAML
databricks bundle deployment bind daily_sales 123      # bind bundle resource to existing job
```

Deployment **state** is tracked per target, so deploy is idempotent: re-deploy updates resources in
place; removing a resource from YAML removes it on next deploy.

#### Typical CI/CD with bundles

```mermaid
flowchart LR
    PR[Pull request] --> CI["CI: pytest + bundle validate -t staging"]
    CI --> M[Merge to main]
    M --> S["CD: bundle deploy -t staging<br/>bundle run integration_tests"]
    S --> P["CD: bundle deploy -t prod<br/>(auth as service principal via OAuth)"]
```

```yaml
# .github/workflows/deploy.yml (sketch)
on: { push: { branches: [main] } }
jobs:
  deploy:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: databricks/setup-cli@main
      - run: databricks bundle validate -t prod
      - run: databricks bundle deploy -t prod
        env:
          DATABRICKS_HOST: ${{ secrets.DATABRICKS_HOST }}
          DATABRICKS_CLIENT_ID: ${{ secrets.SP_CLIENT_ID }}
          DATABRICKS_CLIENT_SECRET: ${{ secrets.SP_CLIENT_SECRET }}
```

#### Python for bundles

Resources can be defined/modified in **Python** (`databricks-bundles` package) — e.g., generate one
job per country from metadata — GA since late 2025.

#### Project structure (Professional 1.1)

```
sales_etl/
├── databricks.yml
├── resources/ (jobs, pipelines yml)
├── src/sales_lib/ (importable package: transforms, io)
├── src/pipelines/ (SDP SQL/Python sources)
├── tests/ (pytest unit tests)
├── pyproject.toml (builds wheel artifact)
└── .github/workflows/ (CI/CD)
```

Modularity: shared code in a package (wheel) imported by notebooks/pipelines/jobs; per-environment
differences only in `targets`/variables.

### Use Cases

- Promote the same pipeline + job from dev → staging → prod with different catalogs and schedules.
- Spin up a per-developer copy of a whole project (`mode: development`) to test safely.
- Recreate a deleted job exactly from Git.

### When NOT to

- Account-level infrastructure (workspaces, metastores, networking) → Terraform.
- One-off exploratory notebooks → no bundle needed.

### Why It's Important

- **Exam:** Associate 5.2–5.4 (~most of the 10% CI/CD section); Professional 1.1 & 8.3.

### Hands-on Lab

`databricks bundle init default-python`, add a `prod` target with a different `catalog` variable,
`validate -t prod`, `deploy -t dev`, `run`, then `destroy`. See
[Associate Domain 5 labs](domain-5-implementing-ci-cd/labs.md).

### Exam Tips

- Exactly **one `databricks.yml`** at the bundle root; other YAML via `include`.
- Per-environment differences → **targets + variables/overrides**, not copied code.
- `validate` (pre-deploy check) → `deploy` (create/update) → `run` → `destroy`.
- `mode: development` pauses schedules and prefixes names; `mode: production` → use `run_as` a
  **service principal**.
- CLI precedence: `--var` > env `BUNDLE_VAR_x` > target vars > default.

### Related Terms

[Git folders](../../01-databricks-fundamentals/devops/git-folders.md) · [CLI/SDK/API](../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md) · [Testing & dependencies](../../01-databricks-fundamentals/devops/testing-and-dependencies.md) ·
[Lakeflow Jobs](../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md)


## Databricks CLI, Python SDK & REST API — Automating and Monitoring Jobs, Pipelines, and Workspace Assets

> **Appears in:** [Associate](README.md) Section 5.4 (CLI to validate, deploy, manage bundles and workspace assets in CI/CD) · [Professional](../data-engineer-professional/README.md) Sections 1.5 (create/automate jobs via UI, API, CLI), 4.2 (REST APIs, CLI, SDK to monitor jobs and pipelines), 4.5 (Jobs API)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **CLI / SDK / REST API** | Ways to control Databricks from code: command line tool, language libraries, HTTP endpoints. | Automation and integration with other systems. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Secret** | A securely stored value (password, token) read in code with `dbutils.secrets.get`. | Keeps credentials out of code and logs. |
| **Principal / service principal** | A principal is any identity (user, group, service principal). A service principal is a non-human identity for automation. | Production jobs should run as a service principal, not a person. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Repair run** | Re-running only the failed tasks of a job run (and their dependents). | Recover quickly without redoing successful work. |
| **System tables** | Read-only tables in the `system` catalog with Databricks' own operational data: billing, audit, lineage, job runs, queries. | Cost analysis, monitoring and auditing with plain SQL. |
| **DAG** | Directed acyclic graph — boxes connected by one-way arrows with no loops. | Represents task dependencies in jobs, pipelines and Spark plans. |
<!-- terms:end -->

### Definition

Three programmatic interfaces to the same platform:

- **REST API** — HTTPS endpoints (`/api/2.x/...`) for every resource (jobs, pipelines, clusters,
  UC, SQL, secrets…).
- **Databricks CLI** (`databricks`) — command-line wrapper over the REST API plus **bundle** commands.
- **Databricks SDKs** (Python, Java, Go, …) — typed client libraries; Python's is `databricks-sdk`
  (`WorkspaceClient`, `AccountClient`).

### Plain-English Analogy

The REST API is the **switchboard**, the CLI is a **speed-dial phone**, and the SDK is a **contact
app with autocomplete** — all ring the same switchboard.

### How It Works

```mermaid
flowchart LR
    CI[CI/CD runner] -->|"databricks bundle deploy"| CLI[Databricks CLI]
    Script[Python monitoring script] --> SDK[databricks-sdk WorkspaceClient]
    Other[Any HTTP client / Airflow] --> REST
    CLI --> REST["REST API<br/>/api/2.2/jobs/... /api/2.0/pipelines/..."]
    SDK --> REST
    REST --> WS[(Workspace resources)]
    Auth["Auth: OAuth (U2M for users, M2M for service principals),<br/>PAT (legacy), Azure/GCP native"] -.-> CLI & SDK & REST
```

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Development → CI/CD with Declarative Automation Bundles

![Declarative Automation Bundles overview](https://docs.databricks.com/aws/en/assets/images/bundles-cicd-53be5f4860e8ebcedc2702f870290cda.png)

*Source: [Databricks docs — dev-tools/bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/)*

**How to read it, step by step**

1. **Develop locally or in a workspace**: code + `databricks.yml` (the bundle definition: jobs, pipelines, targets).
2. **Commit to Git**; a pull request triggers **CI** (e.g. GitHub Actions): `databricks bundle validate`, unit tests.
3. **Deploy** with `databricks bundle deploy -t staging` then `-t prod` — the same definition, different **targets** (workspaces/variables).
4. **Run** with `databricks bundle run <job>`; the deployed resources are owned by a service principal in prod.

**What it means for you:** Bundles make jobs/pipelines *code*: reviewed, versioned, and promoted identically across environments — no clicking in the UI in production.

**Exam angle:** Associate §5 / Professional §8: `databricks.yml`, targets (dev/staging/prod), `bundle validate/deploy/run`, `mode: development` prefixes resources and pauses schedules.

#### Figure 2 — Databricks object hierarchy — account, workspaces and metastore

![Databricks object hierarchy: account, workspaces, metastore](https://docs.databricks.com/aws/en/assets/images/object-hierarchy-966dee8fa239626134ed6b7278beab2c.png)

*Source: [Databricks docs — getting-started/high-level-architecture](https://docs.databricks.com/aws/en/getting-started/high-level-architecture)*

**How to read it, step by step**

1. **Account** at the top: identities, billing, and Unity Catalog metastores are managed here.
2. **Workspaces** belong to the account; several workspaces in the same region attach to the **same metastore**.
3. The **metastore** contains catalogs → schemas → tables/views/volumes/functions/models, visible from every attached workspace (subject to grants and workspace bindings).

**What it means for you:** Data governance lives at the *account* level, not inside one workspace — so dev and prod workspaces can see the same governed data with different permissions.

**Exam angle:** Associate §1.1/§7: one metastore per region; workspaces attach to it; catalogs can be bound to specific workspaces.
<!-- visuals:end -->

### Key Concepts

#### Authentication

| Method | Use |
|---|---|
| **OAuth U2M** (`databricks auth login`) | Humans on laptops |
| **OAuth M2M** (client ID + secret of a **service principal**) | **CI/CD and automation (recommended)** |
| Personal access token (PAT) | Legacy/simple; avoid tying prod to a person |
| Config profiles (`~/.databrickscfg`) / env vars (`DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`, …) | How CLI/SDK find credentials |

#### CLI commands you should recognize

```bash
# Workspace & files
databricks workspace list /Workspace/Users/ana@acme.com
databricks workspace import ./nb.py /Workspace/Shared/nb --language PYTHON --format SOURCE
databricks fs cp ./lookup.csv dbfs:/Volumes/main/raw/landing/lookup.csv

# Jobs (create / run / monitor)
databricks jobs create --json @job.json
databricks jobs list
databricks jobs run-now 123 --job-parameters '{"env":"prod"}'
databricks jobs get-run 456789                  # state, tasks, durations
databricks jobs list-runs --job-id 123 --active-only
databricks jobs repair-run 456789 --rerun-all-failed-tasks
databricks jobs cancel-run 456789

# Pipelines
databricks pipelines start-update <pipeline-id> [--full-refresh]
databricks pipelines get <pipeline-id>
databricks pipelines list-updates <pipeline-id>
databricks pipelines list-pipeline-events <pipeline-id>

# Bundles
databricks bundle validate|deploy|run|destroy -t <target>

# Secrets, clusters, warehouses, UC
databricks secrets create-scope erp && databricks secrets put-secret erp pg_password
databricks clusters list
databricks catalogs list; databricks grants get table main.sales.orders
```

#### REST API essentials (Jobs API 2.2)

| Call | Purpose |
|---|---|
| `POST /api/2.2/jobs/create` | Create a job (JSON settings) |
| `POST /api/2.2/jobs/run-now` | Trigger with `job_parameters` |
| `GET /api/2.2/jobs/runs/get?run_id=` | Run status: `state.life_cycle_state` (`PENDING`, `RUNNING`, `TERMINATED`, `SKIPPED`, `INTERNAL_ERROR`), `state.result_state` (`SUCCESS`, `FAILED`, `TIMEDOUT`, `CANCELED`), per-task states, start/end times |
| `GET /api/2.2/jobs/runs/list?job_id=` | Run history |
| `GET /api/2.2/jobs/runs/get-output?run_id=` | Task output (notebook exit value, error, logs snippet) |
| `POST /api/2.2/jobs/runs/repair` | Repair failed tasks |
| `POST /api/2.2/jobs/reset` / `update` | Overwrite / partially update settings |
| `GET /api/2.0/pipelines/{id}/events` | Pipeline event log entries |
| `POST /api/2.0/pipelines/{id}/updates` | Start a pipeline update |

#### SDK monitoring example (Professional 4.2)

```python
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunResultState

w = WorkspaceClient()                      # picks up auth from env/profile

# Trigger and wait
run = w.jobs.run_now(job_id=123, job_parameters={"env": "prod"}).result()
print(run.state.result_state, run.run_page_url)

# Find recent failures across a job
for r in w.jobs.list_runs(job_id=123, limit=25):
    if r.state.result_state == RunResultState.FAILED:
        print(r.run_id, r.start_time, r.state.state_message)

# Pipeline health
for e in w.pipelines.list_pipeline_events(pipeline_id="abc-123", max_results=50):
    if e.level == "ERROR":
        print(e.timestamp, e.message)
```

#### Which interface when?

| Need | Best interface |
|---|---|
| Deploy jobs/pipelines across environments in CI | **CLI bundle commands** |
| A Python service polls job status and posts to Slack | **SDK** |
| External orchestrator (Airflow, ADF) triggers runs | **REST API** (or provider operators that wrap it) |
| One-off admin task from a terminal | **CLI** |
| Historical/aggregate analysis of runs and cost | **System tables** (SQL) rather than paging the API |

### Use Cases

- GitHub Actions deploys bundle with OAuth M2M.
- Nightly script lists failed runs and opens tickets.
- Airflow DAG triggers a Databricks job via `run-now` and waits.

### When NOT to

- Don't scrape the API for long-term analytics — use `system.lakeflow.*` tables.
- Don't embed PATs of individuals in CI — use service principal OAuth.

### Why It's Important

- **Exam:** Associate 5.4 and Professional 1.5, 4.2, 4.5 test which tool fits, and recognizable
  commands/fields (`run-now`, `get-run`, `result_state`).

### Hands-on Lab

Install the CLI locally, `databricks auth login`, list jobs, trigger one with parameters, poll with
`get-run`, and do the same with the SDK in a notebook. See
[Professional Domain 4 labs](../data-engineer-professional/domain-4-monitoring-and-alerting/labs.md).

### Exam Tips

- CI/CD auth → **service principal + OAuth M2M**.
- Bundles are deployed with the **CLI** (`databricks bundle ...`).
- Run status fields: `life_cycle_state` + `result_state`.
- Re-run failed tasks via API → **runs/repair**.

### Related Terms

[Bundles](../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Lakeflow Jobs](../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) ·
[System tables](../../01-databricks-fundamentals/observability/system-tables.md)


---

# Part 6 — Section 6: Troubleshooting, Monitoring, and Optimization (10%)

## Section guide


~4–5 questions. It asks: **"When a pipeline is slow or failing, can you read the Jobs UI and Spark
UI to find why — and do you know the platform features (liquid clustering, predictive optimization)
that prevent problems?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Liquid clustering** | Delta's way of physically grouping rows with similar key values, adjustable at any time. | Lets queries skip files that can't match a filter — replaces partitioning and Z-ORDER for most tables. |
| **Predictive optimization** | Databricks automatically running OPTIMIZE, VACUUM and statistics collection on Unity Catalog managed tables. | No maintenance jobs to schedule; tables stay fast and cheap. |
| **Skew** | When one key/partition has far more data than the others, so one task runs much longer. | Explains "99% done, one task still running". Fixed with AQE skew handling, salting or broadcasting. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Spill** | When data doesn't fit in memory and Spark writes it temporarily to disk. | A sign of too-large partitions or skew; slows queries down. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **OOM** | Out of memory — a machine needed more RAM than it had and the process failed. | A common failure; fix by processing less data per machine, avoiding `collect()`, or bigger machines. |
| **Worker / executor** | The "worker" machines/processes that actually process chunks of data in parallel. | More workers = more data processed at the same time. |
| **Driver** | The "manager" machine in a cluster: runs your program and splits the work into tasks. | Coordinates the workers. If you pull too much data back to it (e.g. `collect()`), it runs out of memory. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **Spark UI** | The web pages showing what Spark did: jobs, stages, tasks, memory, shuffles. | Diagnosing slow or failing jobs (skew, spill, OOM). |
| **AQE** | Adaptive Query Execution — Spark re-plans a query while it runs, using real data sizes. | Automatically fixes skewed joins, merges tiny partitions and switches to broadcast joins. |
| **Broadcast join** | Sending a small table to every worker so a join needs no shuffle of the big table. | Makes joins of big-with-small tables much faster. |
<!-- terms:end -->

### Why this section is shaped the way it is

The exam names exact symptoms: run-time trends versus baselines, job statuses and upstream
blockers in the task graph, **data skew, shuffling, disk spill** from stage metrics, cluster
startup failures, library conflicts, out-of-memory errors. Wrong answers typically "throw hardware
at it" (more workers for skew), or confuse driver vs executor problems.

### Plain-English analogies

- **Baseline** = your normal commute time; a run taking 3× longer is a traffic jam worth
  investigating.
- **Upstream blocker** = the first domino that fell; everything after shows "upstream failed".
- **Skew** = one checkout lane with all the shoppers; **shuffle** = everyone changing lanes;
  **spill** = a shopping cart so full items go on the floor.
- **Liquid clustering** = a librarian continuously re-shelving by your chosen keys;
  **predictive optimization** = the facilities manager who schedules the librarian.

Reference docs: [`monitoring-alerts-and-event-logs.md`](../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) ·
[`performance-tuning-and-spark-ui.md`](../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) ·
[`table-layout-and-optimization.md`](../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) ·
[`compute-options.md`](../../01-databricks-fundamentals/platform/compute-options.md) ·
[`testing-and-dependencies.md`](../../01-databricks-fundamentals/devops/testing-and-dependencies.md)

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Opening the Spark UI from a Databricks compute resource

![Spark UI](https://docs.databricks.com/aws/en/assets/images/spark-ui-1effb898029c011d46288302118e96ce.png)

*Source: [Databricks docs — compute/troubleshooting/debugging-spark-ui](https://docs.databricks.com/aws/en/compute/troubleshooting/debugging-spark-ui)*

**How to read it, step by step**

1. Go to **Compute → your cluster → Spark UI** tab (for a job run, open the run → *Spark UI*).
2. Tabs across the top: **Jobs, Stages, Storage, Environment, Executors, SQL/DataFrame, Structured Streaming**.
3. Start at **Jobs/SQL** to find the slow query, then drill into its **stages** and **tasks**.

**What it means for you:** The Spark UI is where you *see* what your code did: how many tasks ran, how long each took, how much data was shuffled or spilled.

**Exam angle:** Associate §6 / Professional §4–5, §8: the Spark UI is available for classic compute; serverless shows query profiles instead.

#### Figure 2 — Spark UI — stage detail and task metrics (finding skew and spill)

![Spark UI stage detail](https://spark.apache.org/docs/latest/img/StagePage.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. **Summary metrics** table shows min / 25th / median / 75th / max for task duration, GC time, shuffle read size, **spill (memory/disk)**.
2. If **max ≫ median** for duration or shuffle read → **data skew** (one key much bigger than others).
3. Non-zero **spill** → partitions too big for memory.
4. Task list at the bottom shows each task's executor, locality and errors.
5. **Event timeline** (expand it) shows each task as a bar: one bar much longer than the rest is skew made visible.
6. Compare **Shuffle Read Size / Records** min vs max — a max many times the median confirms the skewed key.

**What it means for you:** This page is how you *prove* skew or spill instead of guessing. Skew → one task holds the job hostage; spill → partitions bigger than executor memory.

**Exam angle:** Professional §5 (heavily tested): skew → AQE skew join / salting / broadcast; spill → more/larger memory, more partitions, fix skew.

#### Figure 3 — The query profile — operator-level details

![Query profile details](https://docs.databricks.com/aws/en/assets/images/query-profile-details-432767aba97d9a4a5fb7d5d7c8a396f4.png)

*Source: [Databricks docs — sql/user/queries/query-profile](https://docs.databricks.com/aws/en/sql/user/queries/query-profile)*

**How to read it, step by step**

1. **See query profile** opens a graph (tree) of **operators**: scans, filters, joins, aggregations, exchanges (shuffles).
2. Each node shows **time spent, rows in/out, memory, spill**; the most expensive nodes are highlighted.
3. Click a **scan** node to see files read vs pruned; click a **join** to see the strategy (broadcast vs shuffle hash/sort-merge).

**What it means for you:** This is the SQL-warehouse equivalent of the Spark UI's SQL tab. Look for the fattest node: a full scan (add clustering / filters), a huge shuffle (skew or missing broadcast), or spill to disk (more memory / fix skew).

**Exam angle:** Professional §4–5: identify **spill, skew, exploding joins, missing pruning** from the query profile.

#### Figure 4 — System tables — how they join together

![Entity relationship diagram of the Databricks system tables](https://docs.databricks.com/aws/en/assets/images/system-tables-erd-690b80220d077015a023f90d59ff7560.svg)

*Source: [Databricks docs — admin/system-tables](https://docs.databricks.com/aws/en/admin/system-tables/)*

**How to read it, step by step**

1. Each box is a system table in the `system` catalog, grouped by schema: `billing`, `access`, `compute`, `lakeflow`, `query`, `storage`…
2. Lines show the **keys** you join on — e.g. `billing.usage.usage_metadata.job_id` → `lakeflow.jobs.job_id`, `cluster_id` → `compute.clusters`, `warehouse_id` → `compute.warehouses`.
3. Primary/foreign keys tell you the grain of each table (one row per usage record, per job run, per query…).

**What it means for you:** System tables are Databricks' own operational data as Delta tables. The ERD is your map for answering *"which job cost the most last month?"* (billing.usage ⨝ list_prices ⨝ lakeflow.jobs).

**Exam angle:** Associate §6 / Professional §4–5: cost → `system.billing.usage` + `list_prices`; audit → `system.access.audit`; lineage → `system.access.*_lineage`; job runs → `system.lakeflow.*`.
<!-- visuals:end -->

### 6.1 — Performance trends vs baselines

- Jobs UI **run list / duration chart** and **matrix view**: compare the current run's duration to
  recent runs (baseline). A sudden jump → data volume change, skew, new code, cluster change.
- At scale: `system.lakeflow.job_run_timeline` for p50/p90 durations by job.

### 6.2 — Monitoring pipeline health in the Jobs UI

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

### 6.3 — Spark UI bottlenecks (stage-level metrics)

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

### 6.4 — Liquid clustering and predictive optimization

| Liquid clustering | Predictive optimization |
|---|---|
| `CLUSTER BY (c1..c4)` or `CLUSTER BY AUTO` | Automatic maintenance for **UC managed tables** |
| Incremental clustering on write/`OPTIMIZE` | Runs `OPTIMIZE`, `VACUUM`, `ANALYZE` when beneficial |
| Change keys anytime without rewriting | No schedules to manage; history in system table |
| Replaces partitioning & ZORDER (not combinable) | Enables `CLUSTER BY AUTO` key selection |
| Handles high-cardinality & skewed keys | Enabled at account/catalog/schema level |

### 6.5 — Cluster startup failures, library conflicts, OOM

| Problem | Typical cause | Fix |
|---|---|---|
| Cluster won't start: instance capacity/quota | Cloud capacity or quota | Other instance type/AZ, pools, quota increase, serverless |
| Start fails: init script | Script error / unreachable package repo | Check init script logs |
| `ModuleNotFoundError` / version conflict | Missing/clashing library versions | Pin compatible versions; notebook-scoped `%pip`; serverless environment spec |
| **Driver OOM** | `collect()`/`toPandas()`, huge broadcast | Write to table instead; reduce broadcast; bigger driver |
| **Executor OOM** | Huge partitions, skew | More partitions, fix skew, memory-optimized workers |

### Worked scenarios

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

### Common traps

| Trap | Reality |
|---|---|
| Add workers to fix skew | One task still has the hot key |
| Predictive optimization works on external tables | **Managed** tables |
| Liquid clustering + PARTITIONED BY | Not compatible |
| Driver OOM fixed by bigger executors | Driver is separate — stop collecting / bigger driver |

### Must-know checklist

- [ ] Baseline comparison in run history
- [ ] Graph/matrix/timeline views; statuses; upstream blocker
- [ ] Skew vs shuffle vs spill signatures in stage metrics
- [ ] Liquid clustering & predictive optimization features
- [ ] Startup failure, library conflict, driver vs executor OOM causes

Labs: [`labs.md`](domain-6-troubleshooting-monitoring-optimization/labs.md) · Practice: [`../practice-questions/domain-6-questions.md`](practice-questions/domain-6-questions.md)


## Monitoring & Alerting — Jobs UI, Run History, Pipeline Event Logs, Lakehouse/SQL Alerts, Notifications, Data Quality Monitoring

> **Appears in:** [Associate](README.md) Sections 6.1 (run history trends vs baselines), 6.2 (Jobs UI: statuses, task graph, upstream blockers, run times, failure rates) · [Professional](../data-engineer-professional/README.md) Sections 4.2–4.5 (APIs/CLI/SDK, event logs, lakehouse alerts, Jobs UI/API)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Lakehouse** | Data-lake storage + warehouse reliability (via Delta Lake) + one governance layer (Unity Catalog). | One copy of data serving BI, data engineering and AI together. |
| **CLI / SDK / REST API** | Ways to control Databricks from code: command line tool, language libraries, HTTP endpoints. | Automation and integration with other systems. |
| **System tables** | Read-only tables in the `system` catalog with Databricks' own operational data: billing, audit, lineage, job runs, queries. | Cost analysis, monitoring and auditing with plain SQL. |
| **Repair run** | Re-running only the failed tasks of a job run (and their dependents). | Recover quickly without redoing successful work. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
| **DAG** | Directed acyclic graph — boxes connected by one-way arrows with no loops. | Represents task dependencies in jobs, pipelines and Spark plans. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Spark UI** | The web pages showing what Spark did: jobs, stages, tasks, memory, shuffles. | Diagnosing slow or failing jobs (skew, spill, OOM). |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Expectation** | A data-quality rule on a pipeline dataset (e.g. `id IS NOT NULL`) with an action: warn, drop row, or fail. | Catching bad data automatically and measuring quality every run. |
| **Audit log** | Records of who did what and when (`system.access.audit`). | Security investigations and compliance. |
<!-- terms:end -->

### Definition

**Monitoring** is continuously observing the health of jobs, pipelines, data, and cost;
**alerting** is notifying people (or triggering actions) when something crosses a threshold. On
Databricks the toolkit is: the **Jobs UI** (runs, matrix, graph, timeline), **job notifications**,
the **pipeline event log** and pipeline UI, **SQL/lakehouse alerts**, **data quality monitoring**,
**system tables**, and the **REST API/CLI/SDK**.

### Plain-English Analogy

A **hospital ward**: the Jobs UI is the nurse's station board (who's in, who's critical); the event
log is each patient's chart; alerts are the beeping monitors; system tables are the hospital's
statistics office; repair runs are the targeted treatment rather than re-admitting everyone.

### How It Works

```mermaid
flowchart TB
    subgraph Signals
        J[Job & task runs]
        P[Pipeline updates & event log]
        D[Table data: freshness, nulls, drift]
        C[Cost & usage]
        S[Security/audit events]
    end
    subgraph Tools
        UI["Jobs UI: runs list · matrix · graph · timeline"]
        EL["Pipeline UI + event_log()"]
        DQM["Data quality monitoring<br/>(profiles, anomaly detection)"]
        SYS["System tables"]
        AL["Lakehouse / SQL alerts"]
        NT["Job notifications:<br/>email · Slack · Teams · webhook · PagerDuty"]
    end
    J --> UI & NT & SYS
    P --> EL --> AL
    D --> DQM --> AL
    C --> SYS --> AL
    S --> SYS
    AL --> Out["Notify / trigger job branch"]
```

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Finished runs graph (last 48 hours, by status)

![Jobs finished runs count graph](https://docs.databricks.com/aws/en/assets/images/jobs-finished-runs-count-graph-53227e11e236134ca1af1086afc1d6d5.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. Bars show runs completed per time bucket, colour-coded by result (succeeded, failed, etc.).
2. Hover a bar to see the count per status at that time.
3. Combine with the status filter to list only the failed runs from that spike.

**What it means for you:** A cluster of failures at the same time is usually something systemic (a source outage, an expired credential or token, a quota limit) rather than one bad job — investigate the shared dependency first.

**Exam angle:** Context for monitoring questions.

#### Figure 2 — Runs list — 60 days of history

![Runs list](https://docs.databricks.com/aws/en/assets/images/job-runs-list-7b350f76a76766c923946e10233cf42a.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. Each row: start time, job, **trigger** (schedule, file arrival, manual, continuous), duration, status.
2. Click a run to open its details and task outputs.
3. Columns: start time, job/pipeline name, run ID, **trigger type**, duration, status, and who/what launched it.
4. Filter by status = Failed to build a triage list; open a run to see the failing task's error and output.

**What it means for you:** The UI keeps 60 days of run history. For longer-term analysis (SLA trends, average durations), query the `system.lakeflow.job_run_timeline` and `job_task_run_timeline` system tables.

**Exam angle:** Professional §4: long-term run analytics → system tables.

#### Figure 3 — List view of a run's tasks

![Jobs list view](https://docs.databricks.com/aws/en/assets/images/jobs-list-view-ba297492289f531b0f4de578675fff74.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. Table of tasks with status, type, resource (compute), duration and dependencies.
2. Sort by duration to find the slowest task in the run.
3. The resource column shows whether each task ran on serverless, job compute or a SQL warehouse.
4. The dependency column lists each task's parents.

**What it means for you:** A quick tabular way to compare task durations and compute choices inside one run — handy when the graph is too big to read.

**Exam angle:** Context.

#### Figure 4 — Spark UI — Structured Streaming query statistics

![Structured Streaming query statistics](https://spark.apache.org/docs/latest/img/webui-structured-streaming-detail.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. Charts: **input rate** (rows/s arriving), **process rate** (rows/s processed), **batch duration**, input rows per batch.
2. If input rate stays above process rate, the query **falls behind** (growing backlog).
3. **Batch duration** close to or above the trigger interval means each micro-batch takes longer than the time between batches — the stream will lag.
4. **State rows / memory** charts (for stateful queries) show whether state is bounded by a watermark or growing forever.

**What it means for you:** The health check for a stream: process rate must keep up with input rate, and state must stay bounded.

**Exam angle:** Professional §4: monitor streaming lag (also via `StreamingQueryListener` / pipeline event log).

#### Figure 5 — Expectations in the pipeline graph

![Pipeline expectations flow graph](https://docs.databricks.com/aws/en/assets/images/flow-graph-c2f8bac291da88399a8d8d13296b7c38.png)

*Source: [Databricks docs — ldp/expectations](https://docs.databricks.com/aws/en/ldp/expectations)*

**How to read it, step by step**

1. Each dataset node in the pipeline graph shows its **expectations** (data-quality constraints).
2. Selecting a dataset shows **records passed / failed** per expectation in the data quality tab.
3. The **data quality** panel shows, per expectation: name, constraint, action (warn/drop/fail), **records passed**, **records failed**, and % failed.
4. The same numbers are stored in the pipeline **event log** (`flow_progress` events → `details:flow_progress.data_quality.expectations`) so you can chart them over time.

**What it means for you:** Quality rules live next to the transformation and are measured on every update — visible data quality instead of a separate test suite that nobody runs. Because metrics land in the event log, you can alert when the failure rate jumps.

**Exam angle:** Associate §3: `CONSTRAINT name EXPECT (cond)` = warn (keep row, count failure).

#### Figure 6 — Query history — the query summary panel

![Query execution summary simple view](https://docs.databricks.com/aws/en/assets/images/query-profile-summary-4e219e1124680c6f61b9a3bc426072c9.png)

*Source: [Databricks docs — sql/user/queries/query-profile](https://docs.databricks.com/aws/en/sql/user/queries/query-profile)*

**How to read it, step by step**

1. Open **Query History**, click a query: the panel shows **status, duration, rows returned, bytes read**, and which **warehouse/compute** ran it.
2. The time breakdown splits **scheduling / waiting for compute**, **optimizing**, and **executing** — tells you whether the problem is the query or a queue.
3. Metrics such as *bytes read from cache* and *files/partitions pruned* show whether data skipping worked.

**What it means for you:** First stop when "the dashboard is slow": is time spent queuing (scale the warehouse) or executing (fix the query/table layout)?

**Exam angle:** Associate §6 / Professional §4–5: use **query history + query profile** to diagnose slow SQL; long queue time → increase warehouse size/max clusters.
<!-- visuals:end -->

### Key Concepts

#### Jobs UI (Associate 6.2, Professional 4.5)

| View | Use |
|---|---|
| **Runs list** | Status, start, duration, trigger, run-as per run |
| **Matrix view** | Grid of tasks × recent runs, colored by status — spot a task that fails intermittently or is getting slower |
| **Graph view** | The DAG for a run — failed task in red, downstream **Upstream failed/skipped** → find the **upstream blocker** |
| **Timeline (Gantt)** | Task durations and overlaps — find the critical path / longest task |
| **Run details** | Task output, error message, logs link, Spark UI link, repair button |
| **Duration chart** | Compare run duration to historical runs — **baseline** for regression detection (6.1) |

Interpreting statuses: `Failed` (task error), `Timed out` (exceeded timeout), `Canceled`,
`Skipped` (condition/run-if not met), `Upstream failed` (dependency failed), `Excluded` (excluded by
repair/selection), `Queued` (waiting for capacity/concurrency limit), `Pending` (starting compute).

Failure rate & trend analysis at scale → `system.lakeflow.job_run_timeline`.

#### Job notifications

Per job or task: `on_start`, `on_success`, `on_failure`, `on_duration_warning_threshold_exceeded`,
`on_streaming_backlog_exceeded`; destinations email/Slack/Teams/webhook/PagerDuty. Options to mute
skipped/canceled runs.

#### Pipeline event log (Professional 4.3)

```sql
-- Latest update status & errors
SELECT timestamp, event_type, level, message
FROM event_log('<pipeline-id>')
WHERE level IN ('ERROR', 'WARN') ORDER BY timestamp DESC;

-- Data quality per dataset/expectation
SELECT origin.flow_name,
       explode(from_json(details:flow_progress:data_quality:expectations,
               'array<struct<name:string,dataset:string,passed_records:int,failed_records:int>>')) AS e
FROM event_log('<pipeline-id>') WHERE event_type = 'flow_progress';

-- Backlog / throughput
SELECT timestamp, details:flow_progress:metrics:num_output_rows, details:flow_progress:metrics:backlog_bytes
FROM event_log(TABLE(main.sales.silver_orders)) WHERE event_type = 'flow_progress';
```

The event log can be published to a UC table (pipeline setting) for dashboards/alerts.

#### Lakehouse / SQL alerts (Professional 4.4)

An **alert** runs a query on a schedule and evaluates a condition (`value > threshold`, `!=`, etc.)
on a result column; when triggered it notifies destinations, and can be a **task in a job** —
letting a job **branch** (with If/Else on the alert outcome) or page on-call.

```sql
-- Alert query: freshness check
SELECT timestampdiff(MINUTE, max(event_ts), current_timestamp()) AS minutes_stale
FROM main.silver.events;
-- Condition: minutes_stale > 60 → notify #data-oncall
```

Monitoring targets named by the guide → example alert query source:

| Target | Query on |
|---|---|
| Business metrics | gold tables (revenue drop vs 7-day avg) |
| Data quality | event log expectations / quality-monitor metric tables |
| Anomalies | data quality monitoring anomaly results |
| Usage & cost | `system.billing.usage` |
| Warehouse health | `system.compute.warehouse_events`, `system.query.history` |
| Audit events | `system.access.audit` |
| AI agent quality | agent evaluation/monitoring tables (MLflow) |
| Job branching | alert task result → If/Else in a job |

#### Data quality monitoring (formerly Lakehouse Monitoring)

Attach to a UC table: **snapshot**, **time series**, or **inference** profiles; computes metrics
(null %, distinct counts, distribution stats, drift) into **profile metrics** and **drift metrics**
tables plus an auto-generated dashboard; schema/catalog-level **anomaly detection** checks
freshness and completeness automatically. Alerts on those metric tables.

#### Monitoring streams

- Spark UI Structured Streaming tab, `query.lastProgress`.
- Job notification **streaming backlog** thresholds.
- Pipeline event log `backlog_bytes`/`backlog_records`.

### Use Cases

- Matrix view shows `gold_refresh` failing every Monday → upstream file arrives late Mondays → switch
  to file arrival trigger.
- Alert when daily cost > ₱X; alert when silver freshness > 60 min.
- Expectation failure counts trending up → upstream data contract break.

### When NOT to

- Don't build custom polling scripts where built-in notifications suffice.
- Don't alert on everything — alert on SLA-relevant signals.

### Why It's Important

- **Exam:** Associate 6.1–6.2; Professional Section 4 (10%) wholly.

### Hands-on Lab

Create a job that fails every other run, observe matrix view, add failure notification, create a SQL
alert on a freshness query, and query a pipeline's event log. See
[Associate Domain 6 labs](domain-6-troubleshooting-monitoring-optimization/labs.md).

### Exam Tips

- Find the root task in a failed DAG → **Graph view**: first **Failed** task; downstream are
  **Upstream failed**.
- Spot intermittent failures/slowdowns across runs → **matrix view** / duration history.
- Pipeline expectation metrics & errors → **event log**.
- Threshold on a query result → **alert** (can be a job task).

### Related Terms

[System tables](../../01-databricks-fundamentals/observability/system-tables.md) · [Lakeflow Jobs](../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) ·
[Expectations](../../01-databricks-fundamentals/pipelines/data-quality-expectations.md) · [CLI/SDK/API](../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md)


## Performance Tuning, Spark UI & Query Profile — Skew, Shuffle, Spill, Joins, Caching, OOM, Diagnostics

> **Appears in:** [Associate](README.md) Sections 3.5 (tuning parameters, re-measure), 6.3 (skew/shuffle/spill from stage metrics), 6.5 (OOM) · [Professional](../data-engineer-professional/README.md) Sections 5.3, 5.5 (query profile: skipping gaps, join strategies, shuffles), 8.1 (Spark UI, cluster logs, system tables, query profiles)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Spark UI** | The web pages showing what Spark did: jobs, stages, tasks, memory, shuffles. | Diagnosing slow or failing jobs (skew, spill, OOM). |
| **Query profile** | A visual breakdown of how a SQL query ran: operators, time, rows, spill. | Finding why a SQL query is slow. |
| **Skew** | When one key/partition has far more data than the others, so one task runs much longer. | Explains "99% done, one task still running". Fixed with AQE skew handling, salting or broadcasting. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Spill** | When data doesn't fit in memory and Spark writes it temporarily to disk. | A sign of too-large partitions or skew; slows queries down. |
| **OOM** | Out of memory — a machine needed more RAM than it had and the process failed. | A common failure; fix by processing less data per machine, avoiding `collect()`, or bigger machines. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **System tables** | Read-only tables in the `system` catalog with Databricks' own operational data: billing, audit, lineage, job runs, queries. | Cost analysis, monitoring and auditing with plain SQL. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **SQL warehouse** | Compute built specifically for SQL queries and BI dashboards. | Serving analysts and BI tools fast and cheaply, with automatic scaling for many users. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **DataFrame** | A table-like object in code (rows and named columns) that Spark processes in parallel. | The main way to transform data in Python/Scala; same engine as SQL. |
| **Worker / executor** | The "worker" machines/processes that actually process chunks of data in parallel. | More workers = more data processed at the same time. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
<!-- terms:end -->

### Definition

Performance tuning is finding **where** a workload spends time (I/O, shuffle, compute, waiting)
and changing data layout, query shape, or configuration to remove that bottleneck. The **Spark
UI** (classic compute) and the **query profile** (serverless, SQL warehouses) are the diagnostic
tools; **cluster logs** and **system tables** add history and errors.

### Plain-English Analogy

A **traffic engineer** doesn't widen every road; they find the one intersection where cars pile
up. Skew is one lane carrying all the trucks; a shuffle is everyone changing highways at once;
spill is a parking lot so full cars circle the block.

### How It Works — the tuning loop (Associate 3.5: "apply ... and re-measure")

```mermaid
flowchart LR
    M["1 Measure<br/>run duration, Spark UI,<br/>query profile"] --> D["2 Diagnose<br/>bottleneck type"]
    D --> C["3 Change ONE thing<br/>(layout, query, config)"]
    C --> R["4 Re-measure<br/>same data, same compute"]
    R -->|"better?"| K[Keep & document]
    R -->|"worse/same"| U[Revert] --> D
```

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Opening the Spark UI from a Databricks compute resource

![Spark UI](https://docs.databricks.com/aws/en/assets/images/spark-ui-1effb898029c011d46288302118e96ce.png)

*Source: [Databricks docs — compute/troubleshooting/debugging-spark-ui](https://docs.databricks.com/aws/en/compute/troubleshooting/debugging-spark-ui)*

**How to read it, step by step**

1. Go to **Compute → your cluster → Spark UI** tab (for a job run, open the run → *Spark UI*).
2. Tabs across the top: **Jobs, Stages, Storage, Environment, Executors, SQL/DataFrame, Structured Streaming**.
3. Start at **Jobs/SQL** to find the slow query, then drill into its **stages** and **tasks**.

**What it means for you:** The Spark UI is where you *see* what your code did: how many tasks ran, how long each took, how much data was shuffled or spilled.

**Exam angle:** Associate §6 / Professional §4–5, §8: the Spark UI is available for classic compute; serverless shows query profiles instead.

#### Figure 2 — Spark UI — Stages tab

![Spark UI stages tab](https://spark.apache.org/docs/latest/img/AllStagesPage.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. All stages grouped by status (active, pending, completed, failed, skipped).
2. Columns for input, output, **shuffle read**, **shuffle write** — large values point to the costly stages.
3. Click a stage to open its detail page with task-level metrics.
4. The *Failure reason* column on failed stages often shows the root error (e.g. OOM, fetch failure).

**What it means for you:** Sort by duration or shuffle read to find the costly stage; a *skipped* stage means its result was reused (cached or already shuffled) — good.

**Exam angle:** Professional §5.

#### Figure 3 — Spark UI — stage detail and task metrics (finding skew and spill)

![Spark UI stage detail](https://spark.apache.org/docs/latest/img/StagePage.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. **Summary metrics** table shows min / 25th / median / 75th / max for task duration, GC time, shuffle read size, **spill (memory/disk)**.
2. If **max ≫ median** for duration or shuffle read → **data skew** (one key much bigger than others).
3. Non-zero **spill** → partitions too big for memory.
4. Task list at the bottom shows each task's executor, locality and errors.
5. **Event timeline** (expand it) shows each task as a bar: one bar much longer than the rest is skew made visible.
6. Compare **Shuffle Read Size / Records** min vs max — a max many times the median confirms the skewed key.

**What it means for you:** This page is how you *prove* skew or spill instead of guessing. Skew → one task holds the job hostage; spill → partitions bigger than executor memory.

**Exam angle:** Professional §5 (heavily tested): skew → AQE skew join / salting / broadcast; spill → more/larger memory, more partitions, fix skew.

#### Figure 4 — Spark UI — Storage tab (cached data)

![Spark UI storage tab](https://spark.apache.org/docs/latest/img/webui-storage-tab.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. Lists persisted DataFrames/RDDs: storage level, fraction cached, size in memory and on disk.
2. Click an entry to see each partition's size and which executor holds it.
3. "Fraction cached" below 100% means not everything fit in memory.

**What it means for you:** Check whether a `cache()` actually materialized (it only fills after an action) and how much memory it uses — and remember to `unpersist()` when done.

**Exam angle:** Professional §5: cache only data reused many times; serverless doesn't support `cache()` on DataFrames the same way.

#### Figure 5 — Spark UI — Executors tab

![Spark UI executors tab](https://spark.apache.org/docs/latest/img/webui-exe-tab.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. One row per executor (and the driver): memory used, disk used, cores, active/failed tasks, **GC time**, shuffle totals.
2. High GC time or failed tasks on one executor → memory pressure there.
3. The **driver** row matters too: high memory there means results are being pulled back to the driver.
4. Click *Thread dump* or *stderr/stdout* logs for a stuck or failing executor.

**What it means for you:** Resource health at a glance: high GC time = memory pressure; failed tasks concentrated on one executor = bad node or skewed partitions landing there.

**Exam angle:** Associate §6 / Professional §5: high GC → memory pressure.

#### Figure 6 — Spark UI — Environment tab

![Spark UI environment tab](https://spark.apache.org/docs/latest/img/webui-env-tab.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. Shows runtime versions and every Spark property in effect.
2. Sections: Runtime information, **Spark properties**, Hadoop properties, system properties, classpath.
3. Search the page for the property you set (e.g. `spark.sql.shuffle.partitions`) to confirm its effective value.

**What it means for you:** Verify a config actually applied — a common debugging step when a setting in code or cluster config seems to have no effect.

**Exam angle:** Professional §8: debugging config issues.

#### Figure 7 — The query profile — operator-level details

![Query profile details](https://docs.databricks.com/aws/en/assets/images/query-profile-details-432767aba97d9a4a5fb7d5d7c8a396f4.png)

*Source: [Databricks docs — sql/user/queries/query-profile](https://docs.databricks.com/aws/en/sql/user/queries/query-profile)*

**How to read it, step by step**

1. **See query profile** opens a graph (tree) of **operators**: scans, filters, joins, aggregations, exchanges (shuffles).
2. Each node shows **time spent, rows in/out, memory, spill**; the most expensive nodes are highlighted.
3. Click a **scan** node to see files read vs pruned; click a **join** to see the strategy (broadcast vs shuffle hash/sort-merge).

**What it means for you:** This is the SQL-warehouse equivalent of the Spark UI's SQL tab. Look for the fattest node: a full scan (add clustering / filters), a huge shuffle (skew or missing broadcast), or spill to disk (more memory / fix skew).

**Exam angle:** Professional §4–5: identify **spill, skew, exploding joins, missing pruning** from the query profile.
<!-- visuals:end -->

### Key Concepts

#### Spark UI map (classic compute)

| Tab | Use it to |
|---|---|
| **Jobs** | See jobs per action, duration, failed jobs |
| **Stages** | Per-stage: duration, input/output, **shuffle read/write**, **spill (memory/disk)**; **task metrics summary (min/25th/median/75th/max)** |
| **SQL / DataFrame** | Visual physical plan per query: scans (files read, pruned), joins (type), exchanges, rows per operator |
| **Executors** | Memory/disk use, GC time, failed tasks, logs (stdout/stderr) |
| **Storage** | Cached DataFrames |
| **Structured Streaming** | Input rate vs processing rate, batch duration, state size |
| **Environment** | Effective Spark configs |

#### Reading stage task metrics

```mermaid
flowchart TB
    subgraph Healthy
        h["Duration: min 4s · median 5s · max 7s<br/>Spill: 0"]
    end
    subgraph Skewed
        s["Duration: min 3s · median 5s · max 14 min ⚠️<br/>Shuffle read: median 120 MB · max 38 GB ⚠️"]
    end
    subgraph Spilling
        p["Spill (memory) 220 GB · Spill (disk) 61 GB ⚠️<br/>task durations uniformly long"]
    end
```

| Symptom (stage metrics) | Diagnosis | Fixes |
|---|---|---|
| **Max task duration ≫ median**; one task's shuffle read huge | **Data skew** (hot key) | AQE skew join (on by default); salting the key; broadcast the other side; filter/handle hot keys separately; liquid clustering for skewed writes |
| Huge **shuffle read/write** sizes | Expensive **shuffle** | Broadcast small side; filter/aggregate before join; select fewer columns; avoid unnecessary `repartition`/`distinct`/`orderBy` |
| **Spill (memory/disk) > 0** | Partitions too big for executor memory | More shuffle partitions (or AQE auto); memory-optimized instances; reduce data per task; avoid huge `collect_list` |
| Many tasks of a few ms | Too many tiny partitions/files | Coalesce partitions (AQE); compact small files (`OPTIMIZE`) |
| Long time before tasks start / driver busy | Driver bottleneck: listing millions of files, big `collect` | Compact files; avoid collect; bigger driver |
| Scan reads all files despite selective filter | **No data skipping** | Liquid clustering / ZORDER on filter columns; ensure stats on those columns |
| High GC time | Memory pressure | Fewer cached objects, larger/memory-optimized workers |

#### Joins (strategy selection)

| Strategy | Trigger | Notes |
|---|---|---|
| Broadcast hash join | Small side < `spark.sql.autoBroadcastJoinThreshold` or `broadcast()` hint / `/*+ BROADCAST(d) */` | No shuffle of big side; small side must fit in executor & driver memory |
| Sort-merge join | Large ⋈ large | Shuffles & sorts both sides |
| Shuffle hash join | Medium; AQE may choose | — |

```sql
SELECT /*+ BROADCAST(s) */ o.*, s.region
FROM silver.orders o JOIN silver.stores s ON o.store_id = s.store_id;
```

#### Configuration knobs (classic compute; many managed automatically on serverless)

| Config | Default (typical) | Lever |
|---|---|---|
| `spark.sql.shuffle.partitions` | 200 (`auto` with AQE on Databricks) | Higher for big shuffles, lower for small data |
| `spark.sql.autoBroadcastJoinThreshold` | 10 MB (`-1` disables) | Raise to broadcast medium dimension |
| `spark.sql.adaptive.enabled` | true | Keep on |
| `spark.sql.adaptive.skewJoin.enabled` | true | Keep on |
| `spark.sql.files.maxPartitionBytes` | 128 MB | Input split size |
| `spark.executor.memory`, `spark.driver.memory` | Instance-based | Usually change **instance type**, not raw configs |
| `spark.default.parallelism` | total cores | RDD ops |

#### Partition operations

| Operation | Shuffle? | Use |
|---|---|---|
| `repartition(n)` / `repartition(n, col)` | ✅ full | Increase parallelism, co-locate by key before heavy ops |
| `coalesce(n)` | ❌ (merges) | Reduce number of output files cheaply |
| AQE coalescing | automatic | Right-size post-shuffle partitions |

#### Caching

| Cache | Behaviour | Use when |
|---|---|---|
| `df.cache()` / `persist()` | Stores DataFrame in executor memory (lazy until action) | Same DataFrame reused many times in one session |
| **Disk cache** (Delta cache) | Automatic SSD cache of remote files | Repeated reads of same tables (BI, iterative) |
| **Query result cache** (SQL warehouses) | Same query + unchanged data → instant | Dashboards |

Don't cache everything — it competes with execution memory and must be unpersisted.

#### Out-of-memory (Associate 6.5)

```mermaid
flowchart TD
    OOM["OutOfMemoryError"] --> W{"Where?"}
    W -->|Driver| D1["collect()/toPandas() on big data<br/>broadcast of a big table<br/>too many files to list/plan"]
    D1 --> D2["Write results to a table instead of collecting;<br/>lower broadcast threshold; compact files;<br/>larger driver / high-memory serverless"]
    W -->|Executor| E1["Huge partitions, skew,<br/>wide aggregations, big explode,<br/>Python UDF memory"]
    E1 --> E2["More partitions; fix skew;<br/>memory-optimized workers;<br/>pandas UDF batch size (maxRecordsPerBatch)"]
```

#### Query profile (serverless & SQL warehouses) — Professional 5.5

Key fields per operator: **time spent**, **rows**, **bytes read**, **files read vs pruned**, **spill**,
**join type**, **peak memory**. Top-level: total time split into scheduling, execution, I/O;
**"Bytes read from cache"** (disk cache hit). Look for: scans with low pruning, exchanges with huge
bytes, `SortMergeJoin` with a tiny side, operators with spill.

#### Diagnostics map (Professional 8.1)

| Question | Where to look |
|---|---|
| Why did this **task/stage** fail or run long? | **Spark UI** (stages, tasks, executors logs) |
| Full error stack trace, library install errors, init script failures | **Cluster/driver logs** (stdout, stderr, log4j), init script logs |
| Which operator in this SQL query is slow? | **Query profile** |
| How long did this job take historically? Which jobs cost most? | **System tables** (`system.lakeflow.job_run_timeline`, `system.billing.usage`) + Jobs UI run history |
| Pipeline data-quality failures, flow progress | **Pipeline event log** |
| Who changed permissions / accessed a table? | `system.access.audit` |

### Use Cases

- Daily join job got 4× slower after a marketing campaign → skew on `campaign_id`.
- Dashboard query scans 2 TB for one day of data → add clustering on `event_date`.
- Notebook crashes on `toPandas()` → write to table, or sample.

### When NOT to

- Don't add workers to fix skew (one task is still the bottleneck).
- Don't hand-tune shuffle partitions on serverless or with AQE without measuring.
- Don't `cache()` a DataFrame used once.

### Why It's Important

- **Exam:** Associate 6.3 is literally "identify bottlenecks such as data skew, shuffling, and disk
  spill from stage-level metrics in the Spark UI". Professional 5.5 and 8.1 extend it.

### Hands-on Lab

Create skew (`withColumn("k", when(rand()<0.6, lit(1)).otherwise((rand()*1000).cast("int")))`),
join to a dimension, inspect stage task-duration percentiles; then enable/verify AQE skew handling
or broadcast and re-measure. See
[Associate Domain 6 labs](domain-6-troubleshooting-monitoring-optimization/labs.md).

### Exam Tips

- Max ≫ median task time → **skew**. Spill > 0 → **memory pressure**. Large shuffle → **wide ops**;
  broadcast/filter earlier.
- Driver OOM → `collect`/`toPandas`/broadcast; executor OOM → partition size/skew.
- Low "files pruned" in query profile → **data skipping gap** → clustering.
- Change one thing and **re-measure**.

### Related Terms

[Distributed computing foundations](../../00-foundations/07-distributed-computing-and-spark.md) ·
[Table layout](../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Compute](../../01-databricks-fundamentals/platform/compute-options.md) ·
[System tables](../../01-databricks-fundamentals/observability/system-tables.md)


## Table Layout & Optimization — Partitioning, Z-Order, Liquid Clustering, CLUSTER BY AUTO, OPTIMIZE, VACUUM, Deletion Vectors, Predictive Optimization, Disk Cache

> **Appears in:** [Associate](README.md) Section 6.4 (liquid clustering, predictive optimization) · [Professional](../data-engineer-professional/README.md) Sections 5.1, 5.2, 5.3, 5.6, 9.1

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Liquid clustering** | Delta's way of physically grouping rows with similar key values, adjustable at any time. | Lets queries skip files that can't match a filter — replaces partitioning and Z-ORDER for most tables. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **OPTIMIZE** | A command that compacts many small files into fewer large ones (and applies clustering). | Faster reads; fixes the "small files problem". |
| **VACUUM** | A command that deletes data files no longer referenced by the table (older than the retention period, 7 days by default). | Saves storage cost and physically removes deleted data (privacy) — but limits time travel. |
| **Predictive optimization** | Databricks automatically running OPTIMIZE, VACUUM and statistics collection on Unity Catalog managed tables. | No maintenance jobs to schedule; tables stay fast and cheap. |
| **Data skipping** | Using min/max statistics per file to avoid reading files that can't contain matching rows. | Makes filtered queries read far less data. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Managed table** | A table whose files Unity Catalog stores and manages; dropping it deletes the data. | Simplest option; gets predictive optimization and other automatic features. |
| **Idempotent** | Safe to run more than once with the same result (no duplicates). | Retries and re-runs don't corrupt data. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Time travel** | Querying a table as it was at an earlier version or timestamp. | Auditing, reproducing reports, recovering from mistakes (with RESTORE). |
| **Parquet** | A columnar file format (stores data column by column, compressed). | Fast analytics — queries read only the columns they need. Delta tables are made of Parquet files. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
<!-- terms:end -->

### Definition

**Table layout** is how a table's rows are physically arranged into files. Good layout lets the
engine **skip** most files for a query and keeps files at healthy sizes. Databricks offers
manual tools (partitioning, Z-order, `OPTIMIZE`, `VACUUM`) and modern automatic ones (**liquid
clustering**, **`CLUSTER BY AUTO`**, **predictive optimization**, **deletion vectors**,
**auto compaction / optimized writes**, the **disk cache**).

### Plain-English Analogy

A **library**. Partitioning is building **separate rooms** per genre — great if every visitor asks
by genre, terrible if you made a room per author (thousands of tiny rooms). Z-ordering is
**re-shelving** books inside the rooms so similar books sit together — but someone must redo it
by hand after new deliveries. Liquid clustering is a **librarian who continuously and
incrementally re-shelves** by whatever keys you choose, and lets you change those keys without
rebuilding the rooms. Predictive optimization is the **facilities manager** who decides when the
librarian should work.

### Purpose

Query cost is dominated by **bytes read**. Data skipping only works if rows with similar values
of the filter columns live in the same files (tight min/max ranges). Meanwhile streaming and
frequent small writes create small files; updates leave stale files. Layout tools fight both.

### How It Works — data skipping

```mermaid
flowchart LR
    Q["SELECT ... WHERE customer_id = 42"] --> Stats["Delta log stats<br/>(min/max per file)"]
    Stats --> A["file A: id 1–900 ✅ read"]
    Stats --> B["file B: id 901–2000 ⛔ skip"]
    Stats --> C["file C: id 2001–3500 ⛔ skip"]
    subgraph Bad["Unclustered: every file spans 1–3500"]
        D["file A: 1–3500 read"]
        E["file B: 1–3490 read"]
        F["file C: 3–3500 read"]
    end
```

Clustering makes min/max ranges narrow → most files skipped. Unclustered data has wide ranges →
every file must be read even with stats.

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Inside a Parquet file — row groups, column chunks, footer

![Parquet file layout](https://parquet.apache.org/images/FileLayout.gif)

*Source: [Apache Parquet docs — ](https://parquet.apache.org/docs/file-format/)*

**How to read it, step by step**

1. A file is split into **row groups** (horizontal slices of rows).
2. Inside each row group, data is stored **column by column** (*column chunks*), each split into **pages**.
3. The **footer** (file metadata) holds the schema and per-column **min/max statistics** for each row group, followed by the magic number `PAR1`.

**What it means for you:** Columnar layout means a query reading 3 of 100 columns reads ~3% of the bytes; min/max stats let engines **skip** row groups that can't match a filter. Delta Lake tables *are* Parquet files plus a transaction log.

**Exam angle:** Associate §1/§3: Delta = Parquet + `_delta_log`; data skipping uses column statistics.

#### Figure 2 — Predictive optimization in a table's History tab

![Catalog Explorer History tab with run-type dropdown showing automatic runs and a skipped VACUUM](https://docs.databricks.com/aws/en/assets/images/po-skip-reasons-run-type-dropdown-690fd44f570ac1a502d866351e6d611f.png)

*Source: [Databricks docs — optimizations/predictive-optimization](https://docs.databricks.com/aws/en/optimizations/predictive-optimization)*

**How to read it, step by step**

1. In **Catalog Explorer → table → History**, the run-type dropdown filters **All runs / Automatic runs / Manual runs**.
2. *Automatic runs* are operations predictive optimization performed for you (OPTIMIZE, VACUUM, ANALYZE).
3. A row marked **Not applied** in the *Operation* column means predictive optimization evaluated the table but skipped the operation.

**What it means for you:** Predictive optimization removes the chore of scheduling OPTIMIZE/VACUUM jobs on Unity Catalog **managed** tables; the History tab is how you audit what it did.

**Exam angle:** Professional §5: predictive optimization = **managed tables only**, runs on serverless, enabled at account/catalog/schema level; check `system.storage.predictive_optimization_operations_history`.

#### Figure 3 — Why predictive optimization skipped a table

![Catalog Explorer history tab showing predictive optimization skip reasons](https://docs.databricks.com/aws/en/assets/images/po-skip-reasons-catalog-explorer-23718dc2b98d310b2e0bc12f210ef318.png)

*Source: [Databricks docs — optimizations/predictive-optimization](https://docs.databricks.com/aws/en/optimizations/predictive-optimization)*

**How to read it, step by step**

1. Click a **Not applied** row to open the skip reason.
2. Typical reasons: the table is too small, nothing changed since the last run, or a setting prevents the operation.
3. Use the reason to decide whether to act (e.g. nothing needed) or change a setting.

**What it means for you:** "Skipped" is usually a sign of health, not failure — predictive optimization only spends compute when it expects a benefit.

**Exam angle:** Professional §4–5: troubleshoot maintenance via the History tab and the predictive optimization system table.
<!-- visuals:end -->

### Key Concepts

#### The layout techniques compared (Professional 5.6)

| | **Hive-style partitioning** | **Z-ORDER** | **Liquid clustering** | **CLUSTER BY AUTO** |
|---|---|---|---|---|
| Declared with | `PARTITIONED BY (col)` | `OPTIMIZE t ZORDER BY (c1,c2)` | `CLUSTER BY (c1, c2)` | `CLUSTER BY AUTO` |
| How it works | Separate folder per value | Rewrites files co-locating values via space-filling curve | Incremental clustering on write/OPTIMIZE; tracks clustered vs unclustered files | Databricks picks & changes clustering keys from query history (needs predictive optimization) |
| Change keys later | Full rewrite | Just run with new columns (full rewrite of affected files) | `ALTER TABLE ... CLUSTER BY (new)` — no rewrite needed immediately | Automatic |
| Incremental | n/a | ❌ re-clusters everything each time | ✅ only new/unclustered data | ✅ |
| High-cardinality keys | ❌ terrible | ✅ | ✅ | ✅ |
| Combine with partitioning | — | ✅ | ❌ **not compatible** with partitioning or ZORDER | ❌ |
| Up to | 1+ columns | several (effect weakens) | **up to 4** clustering keys | auto |
| Recommendation | Only very large tables with low-cardinality, always-filtered column (and ≥1 GB per partition) | Legacy | **Default for new tables** | When access patterns vary/unknown on UC managed tables |

```sql
CREATE TABLE main.sales.events (event_ts TIMESTAMP, customer_id BIGINT, type STRING)
CLUSTER BY (customer_id, event_ts);

ALTER TABLE main.sales.events CLUSTER BY (type);       -- change keys; new writes/OPTIMIZE use them
ALTER TABLE main.sales.events CLUSTER BY NONE;          -- remove
CREATE TABLE main.sales.clicks (...) CLUSTER BY AUTO;   -- let Databricks choose
OPTIMIZE main.sales.events;                             -- clusters unclustered data incrementally
OPTIMIZE main.sales.events FULL;                        -- re-cluster all records (e.g., after key change)
```

```mermaid
flowchart TD
    Q["New table — how to lay it out?"] --> A{"UC managed table with<br/>predictive optimization?"}
    A -->|"yes, access patterns vary"| AUTO["CLUSTER BY AUTO"]
    A -->|"know the filter/join columns"| LC["CLUSTER BY (up to 4 cols)"]
    A -->|"legacy table already partitioned,<br/>huge, filtered by date"| P["Keep partitioning<br/>(maybe add ZORDER within)"]
    LC --> N["Small table < ~1 GB?<br/>→ often no clustering needed"]
```

#### OPTIMIZE (compaction)

`OPTIMIZE` rewrites many small files into fewer large ones (target ~1 GB, auto-tuned by table
size) — **bin-packing**; with ZORDER or liquid clustering it also co-locates data. It is
idempotent and creates a new table version (data unchanged, layout improved).

#### Auto compaction & optimized writes

| Feature | When | Effect |
|---|---|---|
| **Optimized writes** | During the write | Shuffles data before writing so each partition gets fewer, larger files |
| **Auto compaction** | Right after a write succeeds | Synchronously compacts small files in the touched partitions |

Both are on by default for many operations on recent runtimes/UC managed tables; set via
`delta.autoOptimize.optimizeWrite` / `delta.autoOptimize.autoCompact`.

#### VACUUM

```sql
VACUUM main.sales.orders;                    -- remove unreferenced files older than retention (default 7 days)
VACUUM main.sales.orders RETAIN 240 HOURS;   -- 10 days
VACUUM main.sales.orders DRY RUN;            -- list what would be deleted
```

- Deletes **data files no longer referenced** by any version within retention. Doesn't touch the
  log (log cleanup is automatic per `logRetentionDuration`).
- Retention below 7 days is blocked by a safety check (`spark.databricks.delta.retentionDurationCheck.enabled`) because it can break concurrent readers/streams and time travel.
- After `VACUUM`, **time travel beyond the retention window fails**.
- Required for **GDPR**: deleted rows still physically exist in old files until vacuumed.

#### Deletion vectors (Professional 5.2)

Without deletion vectors, deleting/updating one row rewrites the entire Parquet file containing
it (**copy-on-write**). With **deletion vectors**, Delta writes a small bitmap marking which rows
in a file are deleted (**merge-on-read**); readers skip marked rows; files are physically
rewritten later (by `OPTIMIZE`/`REORG` or predictive optimization).

```mermaid
flowchart LR
    subgraph COW["Copy-on-write (no DVs)"]
        a["file1 (1M rows)"] -->|"DELETE 1 row"| b["rewrite file1' (999,999 rows)"]
    end
    subgraph MOR["Merge-on-read (deletion vectors)"]
        c["file1 (1M rows)"] -->|"DELETE 1 row"| d["DV bitmap: row 517 deleted<br/>(tiny write)"]
        d --> e["reader skips row 517"]
    end
```

| Best for | Deletion vectors? |
|---|---|
| Frequent small `UPDATE`/`DELETE`/`MERGE` touching few rows per file | ✅ big win |
| Read-heavy table rarely modified | Neutral |
| GDPR: rows must be **physically** removed | Must purge: `REORG TABLE t APPLY (PURGE)` then `VACUUM` |

```sql
ALTER TABLE t SET TBLPROPERTIES ('delta.enableDeletionVectors' = true);
REORG TABLE t APPLY (PURGE);   -- rewrite files to physically drop soft-deleted rows
```

#### Predictive optimization (Associate 6.4, Professional 5.1)

For **Unity Catalog managed tables**, Databricks automatically decides **when** to run
`OPTIMIZE`, `VACUUM`, `ANALYZE` (statistics), and clustering, based on usage — no schedules to
maintain. Enabled at account/catalog/schema level (default on for many accounts). It's a main
reason the exam says **managed tables reduce maintenance overhead**.

```mermaid
flowchart LR
    U[Query & write telemetry] --> PO{"Predictive optimization<br/>(UC managed tables)"}
    PO --> O[OPTIMIZE when beneficial]
    PO --> V[VACUUM on schedule]
    PO --> A[ANALYZE stats]
    PO --> C[Choose clustering keys<br/>for CLUSTER BY AUTO]
    PO --> SYS["system.storage.predictive_optimization_operations_history"]
```

#### Statistics

- Delta collects min/max/null counts on the **first 32 columns** at write time
  (`delta.dataSkippingNumIndexedCols`, or `delta.dataSkippingStatsColumns` to choose columns) —
  put commonly filtered columns early or configure explicitly.
- `ANALYZE TABLE t COMPUTE STATISTICS` gathers table/column stats for the optimizer.

#### Disk cache (Professional 5.3)

The **disk cache** (formerly **Delta cache**) automatically stores copies of remote Parquet/Delta
data on worker **local SSDs** in a fast decompressed format. Repeated reads of the same data
(dashboards, iterative analysis) come from local disk instead of cloud storage.

| | Disk cache | Spark cache (`df.cache()`) |
|---|---|---|
| Automatic | ✅ (on supported instance types / SQL warehouses) | ❌ manual |
| Storage | Local SSD | Executor memory (+disk) |
| Granularity | File data blocks | Any DataFrame result |
| Invalidation | Automatic when files change | Manual (`unpersist`) |
| Survives across queries/users on the cluster | ✅ | Only in that session |

### Use Cases

| Situation | Choice |
|---|---|
| New 4 TB events table filtered by `customer_id` and time | `CLUSTER BY (customer_id, event_ts)` |
| UC managed table, many teams, unpredictable filters | `CLUSTER BY AUTO` + predictive optimization |
| Streaming writes make 50k tiny files/day | Auto compaction/optimized writes or predictive optimization |
| CDC `MERGE` updates 0.1% of rows hourly | Deletion vectors + liquid clustering on the merge key |
| GDPR erasure | `DELETE` → `REORG ... PURGE` (if DVs) → `VACUUM` |
| BI dashboard repeatedly reads same gold table | Disk cache (SQL warehouse / storage-optimized workers) |

### When NOT to

- Partition tables under ~1 TB or by high-cardinality columns.
- `VACUUM RETAIN 0 HOURS` in production (breaks streams/time travel).
- ZORDER on a liquid-clustered table (not allowed) — use `OPTIMIZE` alone.

### Why It's Important

- **Exam:** Professional Section 5 (15%) is largely this page; Associate 6.4 asks features of
  liquid clustering and predictive optimization.

### Pricing

`OPTIMIZE`/`VACUUM` consume compute (predictive optimization bills serverless DBUs); good layout
reduces query compute far more than it costs.

### Hands-on Lab

Create a 20M-row table (from `samples.tpch.lineitem`) unclustered and clustered by
`l_orderkey`; run the same selective filter on both and compare "files read/pruned" in the query
profile. Steps: [Professional Domain 5 labs](../data-engineer-professional/domain-5-cost-and-performance-optimization/labs.md).

### Exam Tips

- Liquid clustering: **incremental**, keys **changeable without rewrite**, **up to 4 keys**,
  **not with partitioning/ZORDER**.
- `CLUSTER BY AUTO` → needs **UC managed table + predictive optimization**.
- Deletion vectors → speed up **small updates/deletes** (merge-on-read).
- Predictive optimization → automates **OPTIMIZE/VACUUM/ANALYZE** on **managed** tables.
- Disk cache → speeds **repeated reads** of the same remote data via local SSD.
- `VACUUM` default **7 days**; needed to physically delete data.

### Related Terms

[Delta core](../../01-databricks-fundamentals/delta-lake/delta-lake-core.md) · [CDF & UniForm](../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md) ·
[Performance tuning](../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Storage foundations](../../00-foundations/02-data-storage-and-file-formats.md)


---

# Part 7 — Section 7: Governance and Security (15%)

## Section guide


~7 questions. It asks: **"Using Unity Catalog, can you manage table types (managed vs external),
grant exactly the right privileges at the right level, and restrict rows and columns by group —
individually or centrally with ABAC?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Privilege / GRANT** | A permission (e.g. `SELECT`, `MODIFY`, `USE CATALOG`) given to a user, group or service principal with `GRANT`. | Controls who can see or change which data. |
| **ABAC** | Attribute-based access control — policies driven by tags (e.g. any column tagged `pii`). | Secure many tables at once by tagging instead of writing per-table rules. |
| **External table** | A table whose files live at a path you control; dropping it keeps the files. | When data must stay in a specific location or be shared with other tools. |
| **Principal / service principal** | A principal is any identity (user, group, service principal). A service principal is a non-human identity for automation. | Production jobs should run as a service principal, not a person. |
| **Managed table** | A table whose files Unity Catalog stores and manages; dropping it deletes the data. | Simplest option; gets predictive optimization and other automatic features. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Row filter / column mask** | Functions attached to a table that hide rows or mask column values depending on who is querying. | Fine-grained security (e.g. each region sees only its rows; only HR sees salaries). |
| **External location** | A Unity Catalog object pairing a cloud storage path with a storage credential. | Controls who may read/write files or create tables at that path. |
| **Predictive optimization** | Databricks automatically running OPTIMIZE, VACUUM and statistics collection on Unity Catalog managed tables. | No maintenance jobs to schedule; tables stay fast and cheap. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **ETL / ELT** | Extract, Transform, Load — get data, clean/reshape it, store it (ELT = load first, transform inside the platform). | Turning raw data into usable tables. |
| **Metastore** | The top-level Unity Catalog container for one region; holds catalogs. | Workspaces in a region attach to it so they share the same governed data. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
<!-- terms:end -->

### Why this section is shaped the way it is

Every table on Databricks is governed by Unity Catalog. The exam focuses on four concrete skills
named in the guide: managed vs external tables (create, modify, delete, convert); GRANT/REVOKE/DENY
for users, groups, and service principals at the correct hierarchy level; column masking and
row-level security; and UC ABAC policies. Wrong answers: granting too broadly (catalog-level
`ALL PRIVILEGES`), forgetting `USE CATALOG`/`USE SCHEMA`, assuming `DROP` on external tables deletes
data, or using a view-per-table approach where a central ABAC policy is asked for.

### Plain-English analogies

- **Managed table** = library-owned book (withdrawn → pulped); **external table** = book on loan
  from a private collection (remove the catalog card, the book stays with its owner).
- **USE CATALOG / USE SCHEMA / SELECT** = building pass / floor pass / room key.
- **Row filter** = smart glass that hides rows; **column mask** = blurred field; **ABAC** = building
  rule "every window labelled *confidential* gets smart glass automatically".

Reference docs: [`object-model-and-securables.md`](../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md) ·
[`privileges-and-access-control.md`](../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) ·
[`row-filters-column-masks-and-abac.md`](../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) ·
foundation [`09-data-quality-governance-security.md`](../../00-foundations/09-data-quality-governance-security.md)

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Unity Catalog object model

![Unity Catalog object model diagram](https://docs.databricks.com/aws/en/assets/images/object-hierarchy-5ba1e04cccbedd84cddd2e051aa54021.png)

*Source: [Databricks docs — data-governance/unity-catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/)*

**How to read it, step by step**

1. **Metastore** at the top (one per region) — the root container.
2. **Catalogs** → **schemas** → data and AI objects: **tables, views, volumes, functions, models**. Names are `catalog.schema.object`.
3. Beside the hierarchy: **storage credentials**, **external locations**, **connections** (for federation), **shares/recipients** (for OpenSharing) — objects that govern access *to* things outside.
4. Privileges granted on a parent are **inherited** by everything below it.

**What it means for you:** One hierarchy covers files, tables, ML models and functions, so a single `GRANT` model secures all of them.

**Exam angle:** Associate §7: to read `c.s.t` a user needs **USE CATALOG** on `c`, **USE SCHEMA** on `c.s` and **SELECT** on `t`.

#### Figure 2 — Storage credentials → external locations → cloud storage paths

![Relationship between storage credentials, external locations, and cloud storage](https://docs.databricks.com/aws/en/assets/images/external-locations-overview-b859ea8737cef28752918431fd816730.png)

*Source: [Databricks docs — connect/unity-catalog/cloud-storage](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/)*

**How to read it, step by step**

1. A **storage credential** wraps an AWS **IAM role** that is allowed to read/write certain S3 buckets.
2. An **external location** = *one S3 path* + *one storage credential*. Several external locations can reuse the same credential.
3. Users never see the IAM role; they are granted privileges on the external location (`READ FILES`, `WRITE FILES`, `CREATE EXTERNAL TABLE`, `CREATE EXTERNAL VOLUME`).
4. External tables and external volumes must live under a path covered by an external location.

**What it means for you:** This two-object design separates *who can authenticate to AWS* (admins manage credentials) from *who can use which folder* (GRANTs on external locations).

**Exam angle:** Associate §7 / Professional §6–7: to create an external table on `s3://bucket/path` you need an **external location** covering that path and `CREATE EXTERNAL TABLE` on it.

#### Figure 3 — Unity Catalog lineage graph — overview

![Lineage overview](https://docs.databricks.com/aws/en/assets/images/uc-lineage-overview-96ca9004e65531e65b9dfdb4f30473d6.png)

*Source: [Databricks docs — data-governance/unity-catalog/data-lineage](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)*

**How to read it, step by step**

1. Open a table in **Catalog Explorer → Lineage → See lineage graph**.
2. **Nodes** are tables, views, ML model versions, external assets and file paths; **edges** show data flowing from upstream (left) to downstream (right).
3. Expand a node with **+** to walk further up or down the chain.

**What it means for you:** Lineage is captured **automatically** from queries run on Unity Catalog — no annotations needed. It answers "what breaks if I change this table?" and "where did this number come from?"

**Exam angle:** Associate §7 / Professional §7: lineage is automatic for Unity Catalog workloads, down to **column level**; queryable through `system.access.table_lineage` / `column_lineage`.

#### Figure 4 — Reference flow — sharing with third-party tools (OpenSharing open protocol)

![Enterprise data sharing reference architecture for Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-3p-sharing-8de9563e6906406c04b83341104fd90f.png)

*Source: [Databricks docs — lakehouse-architecture/reference#share-data-with-3rd-party-tools](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#share-data-with-3rd-party-tools)*

**How to read it, step by step**

1. The **provider** creates a **share** in Unity Catalog containing tables/views.
2. A **recipient** outside Databricks gets a credential file/token (open sharing).
3. Their tool (pandas, Spark, Power BI, Tableau…) reads the data **directly from the provider's object storage** through the OpenSharing server — no copy, no export.

**What it means for you:** Sharing without copying means the consumer always sees current data and the provider keeps control (revoke the recipient → access ends).

**Exam angle:** Associate §7 / Professional §6–7: share with a partner *not* on Databricks → **open sharing** (token). Delta Sharing was renamed **OpenSharing**.
<!-- visuals:end -->

### 7.1 — Managed vs external tables

| | Managed | External |
|---|---|---|
| Create | `CREATE TABLE c.s.t (...)` | `CREATE TABLE c.s.t (...) LOCATION 's3://…'` (path inside an **external location**) |
| Data lifecycle | Unity Catalog | You / other systems |
| `DROP TABLE` | Data deleted (recoverable with `UNDROP` for a limited window) | Metadata only; files stay |
| Auto-optimization | Predictive optimization, `CLUSTER BY AUTO` | Limited |
| Inspect | `DESCRIBE EXTENDED` → `Type: MANAGED/EXTERNAL`, `Location` | same |
| Modify | `ALTER TABLE … RENAME / ADD COLUMN / SET OWNER / SET TBLPROPERTIES` | same |
| Convert | External → managed: `ALTER TABLE … SET MANAGED` (or CTAS/DEEP CLONE into managed) | Managed → external: CTAS/clone to a `LOCATION` then drop |

```mermaid
flowchart LR
    subgraph M[Managed]
        a["CREATE TABLE t"] --> b["files in UC managed storage"]
        b --> c["DROP → files deleted"]
    end
    subgraph E[External]
        d["CREATE TABLE t LOCATION 's3://raw/t'"] --> e["files at your path"]
        e --> f["DROP → files remain"]
    end
```

### 7.2 — GRANT, REVOKE, DENY at the right level

```mermaid
flowchart TB
    C["CATALOG prod<br/>USE CATALOG"] --> S["SCHEMA prod.sales<br/>USE SCHEMA (+ SELECT here = all tables, incl. future)"]
    S --> T1["TABLE orders<br/>SELECT / MODIFY"]
    S --> T2["TABLE customers"]
    S --> V["VOLUME landing<br/>READ VOLUME / WRITE VOLUME"]
    S --> F["FUNCTION mask_email<br/>EXECUTE"]
```

```sql
GRANT USE CATALOG ON CATALOG prod TO `analysts`;
GRANT USE SCHEMA ON SCHEMA prod.sales TO `analysts`;
GRANT SELECT ON TABLE prod.sales.orders TO `analysts`;          -- one table
GRANT SELECT ON SCHEMA prod.sales TO `analysts`;                -- all current & future tables
GRANT MODIFY, SELECT ON SCHEMA prod.sales TO `etl_sp`;          -- service principal for pipelines
GRANT CREATE TABLE ON SCHEMA prod.sales TO `data_engineers`;
REVOKE SELECT ON TABLE prod.sales.orders FROM `contractors`;
SHOW GRANTS ON SCHEMA prod.sales;
```

Rules of thumb:
- Reading a table needs **USE CATALOG + USE SCHEMA + SELECT** (SELECT can be inherited).
- Grant to **groups** and **service principals**, not individuals; owners should be groups.
- Least privilege: analysts `SELECT` on gold; ETL SP `MODIFY` on its schemas.
- **DENY**: the `DENY` statement applies to **legacy Hive metastore** table ACLs; in UC access is
  default-deny and removed with **REVOKE**; UC also offers **ABAC DENY policies** (Beta). If a question
  is about UC, "remove access" = `REVOKE` / don't grant.

### 7.3 — Column masking & row-level security by group

```sql
CREATE FUNCTION prod.sec.mask_ssn(ssn STRING)
RETURN CASE WHEN is_account_group_member('hr') THEN ssn ELSE concat('***-**-', right(ssn, 4)) END;
ALTER TABLE prod.hr.employees ALTER COLUMN ssn SET MASK prod.sec.mask_ssn;

CREATE FUNCTION prod.sec.only_my_region(region STRING)
RETURN is_account_group_member('global') OR
       (is_account_group_member('apac_team') AND region = 'APAC');
ALTER TABLE prod.sales.orders SET ROW FILTER prod.sec.only_my_region ON (region);
```

Older alternative: **dynamic views** using `is_account_group_member()` in `CASE`/`WHERE` — protects
only the view; users with base-table `SELECT` bypass it.

### 7.4 — Unity Catalog ABAC policies

```mermaid
flowchart LR
    TAG["Governed tag pii=ssn on columns<br/>across many tables"] --> POL["ABAC policy on CATALOG prod:<br/>COLUMN MASK mask_ssn<br/>TO all users EXCEPT hr<br/>MATCH COLUMNS has_tag_value('pii','ssn')"]
    POL --> T1[hr.employees.ssn]
    POL --> T2[payroll.people.national_id]
    POL --> T3["future tables tagged pii=ssn ✅"]
```

ABAC = **centralized**, **tag-driven**, **inherited by scope** (catalog/schema/table), applies to
**future** objects automatically. Choose ABAC when the question says *centrally*, *at scale*,
*based on tags/classification*, *across many tables*.

### Worked scenarios

1. **Dropping a table must not delete files other systems use.** → **External** table.
2. **Analysts get "permission denied" on `prod.sales.orders` despite SELECT on the table.** → Missing
   **USE CATALOG / USE SCHEMA**.
3. **Give analysts read access to all current and future tables in `prod.gold`.** → `GRANT USE
   SCHEMA, SELECT ON SCHEMA prod.gold` (+ USE CATALOG).
4. **Pipeline runs as a service principal and must write to silver.** → `MODIFY` (+ SELECT, USE) on
   the silver schema to the SP.
5. **HR sees full salaries; others see NULL.** → **column mask** with `is_account_group_member('hr')`.
6. **Regional managers see only their region's rows.** → **row filter**.
7. **Mask every column tagged `pii` across 3,000 tables, including new ones.** → **ABAC policy** with
   governed tags.
8. **Convert an external table to managed to get predictive optimization.** → `ALTER TABLE … SET
   MANAGED`.

### Common traps

| Trap | Reality |
|---|---|
| SELECT alone is enough | Need USE CATALOG + USE SCHEMA too |
| Grant on schema then REVOKE on one table to exclude it | REVOKE only removes a grant at that level — restructure or use policies |
| `DROP` external table deletes data | Files remain |
| Dynamic view secures the base table | Only the view |
| `DENY` is the UC way to block | UC: REVOKE / don't grant; ABAC DENY policies; `DENY` statement = legacy HMS |

### Must-know checklist

- [ ] Managed vs external: create, DROP behaviour, UNDROP, SET MANAGED, DESCRIBE EXTENDED
- [ ] Privilege chain & inheritance; grant to groups/SPs; MODIFY for writes
- [ ] Row filter and column mask syntax with `is_account_group_member`
- [ ] When ABAC policy vs per-table mask vs dynamic view

Labs: [`labs.md`](domain-7-governance-and-security/labs.md) · Practice: [`../practice-questions/domain-7-questions.md`](practice-questions/domain-7-questions.md)


## Unity Catalog Object Model — Metastore, Catalogs, Schemas, Managed vs External Tables, Views, Volumes, Functions, Storage Credentials, External Locations

> **Appears in:** [Associate](README.md) Sections 1.1, 7.1 (managed vs external: create, modify, delete, convert) · [Professional](../data-engineer-professional/README.md) Sections 5.1, 6, 7

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Metastore** | The top-level Unity Catalog container for one region; holds catalogs. | Workspaces in a region attach to it so they share the same governed data. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **External table** | A table whose files live at a path you control; dropping it keeps the files. | When data must stay in a specific location or be shared with other tools. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **Storage credential** | A Unity Catalog object wrapping an AWS IAM role that can access S3. | Lets Databricks reach your storage without users ever seeing cloud keys. |
| **External location** | A Unity Catalog object pairing a cloud storage path with a storage credential. | Controls who may read/write files or create tables at that path. |
| **Three-level namespace** | Naming every table as `catalog.schema.table`. | Unambiguous references and permission inheritance. |
| **Lineage** | An automatic record of which tables, columns, jobs and notebooks data flowed through. | Impact analysis, debugging bad data, compliance audits. |
| **Audit log** | Records of who did what and when (`system.access.audit`). | Security investigations and compliance. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Securable** | Any object you can grant permissions on (catalog, schema, table, volume, function…). | The things access control applies to. |
| **Federation** | Querying data that lives in another system (Postgres, Snowflake, Glue) through Unity Catalog without copying it. | Quick access and governance over external data, no pipeline needed. |
| **Materialized view** | A table that stores the result of a query and is refreshed (incrementally when possible) as sources change. | Pre-computed joins/aggregates that stay correct, even after upstream updates or deletes. |
| **Metric view** | A Unity Catalog object defining business metrics (measures and dimensions) once. | Consistent numbers across dashboards, Genie and SQL. |
<!-- terms:end -->

### Definition

**Unity Catalog (UC)** is Databricks' unified governance layer. It registers every data and AI
asset under a **three-level namespace** — `catalog.schema.object` — inside a **metastore**, and
controls who can access them, records lineage and audit logs, and (for **managed** objects)
manages their storage lifecycle.

### Plain-English Analogy

A **national library system**. The **metastore** is the national registry for one region. A
**catalog** is a library branch (e.g. `finance`, `prod`), a **schema** is a section in the branch,
and **tables/volumes/functions/models** are the items on the shelves. **Managed** items are books
the library owns — if a book is withdrawn, it's pulped. **External** items are books on loan from
a private collection — the library catalogs them and controls who reads them, but withdrawing the
catalog card leaves the book with its owner.

### Purpose

The legacy **Hive metastore** was per-workspace, table-level only, and had no lineage, no
cross-workspace governance, and no governance for files. UC centralizes governance across
workspaces, for tables, files, functions, and models.

### How It Works

![Unity Catalog object model: metastore at top; catalogs; schemas; tables, views, volumes, functions, models; plus storage credentials, external locations, connections, shares](https://docs.databricks.com/aws/en/assets/images/object-hierarchy-5ba1e04cccbedd84cddd2e051aa54021.png)

*Source: [Databricks docs — What is Unity Catalog?](https://docs.databricks.com/aws/en/data-governance/unity-catalog/). Read it top-down: the **metastore** contains **catalogs**, which contain **schemas** (a.k.a. databases), which contain the securable data objects — **tables, views, volumes, functions, models**. Separately, directly under the metastore, sit the objects that connect UC to the outside world: **storage credentials** and **external locations** (cloud storage access), **connections** (external databases for federation), and **shares/recipients/providers** (sharing).*

```mermaid
flowchart TB
    M["Metastore (one per region)"] --> C1["Catalog: prod"]
    M --> C2["Catalog: dev"]
    M --> SC["Storage credential<br/>(wraps cloud IAM role)"]
    SC --> EL["External location<br/>s3://acme-raw/"]
    M --> CON["Connection (federation)"]
    M --> SH["Share / Recipient"]
    C1 --> S1["Schema: sales"]
    S1 --> T1["Managed table"]
    S1 --> T2["External table → path in EL"]
    S1 --> V1["View / Materialized view / Metric view"]
    S1 --> VOL["Volume (managed/external)"]
    S1 --> F["Function (UDF)"]
    S1 --> MDL["Registered model"]
```

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Where volumes sit in Unity Catalog

![Unity Catalog object model diagram, focused on volume](https://docs.databricks.com/aws/en/assets/images/object-model-volume-d472dba24dca8002ff629cde896d4753.png)

*Source: [Databricks docs — volumes](https://docs.databricks.com/aws/en/volumes/)*

**How to read it, step by step**

1. Top: **metastore** → **catalog** → **schema** (the same three-level namespace as tables).
2. Inside a schema, a **volume** sits next to tables, views, functions and models.
3. A volume governs **files** (CSV, JSON, images, PDFs, wheels) rather than rows; its path is `/Volumes/<catalog>/<schema>/<volume>/...`.
4. Volumes are *managed* (storage handled by Unity Catalog) or *external* (pointing at an external location you control).

**What it means for you:** Volumes replace DBFS mounts: file access gets the same GRANT-based permissions and auditing as tables. Auto Loader and COPY INTO commonly read landing files from a volume.

**Exam angle:** Associate §1/§2/§7: non-tabular files → **volume**; privileges are `READ VOLUME` / `WRITE VOLUME`; path format `/Volumes/c/s/v/`.

#### Figure 2 — Storage credentials → external locations → cloud storage paths

![Relationship between storage credentials, external locations, and cloud storage](https://docs.databricks.com/aws/en/assets/images/external-locations-overview-b859ea8737cef28752918431fd816730.png)

*Source: [Databricks docs — connect/unity-catalog/cloud-storage](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/)*

**How to read it, step by step**

1. A **storage credential** wraps an AWS **IAM role** that is allowed to read/write certain S3 buckets.
2. An **external location** = *one S3 path* + *one storage credential*. Several external locations can reuse the same credential.
3. Users never see the IAM role; they are granted privileges on the external location (`READ FILES`, `WRITE FILES`, `CREATE EXTERNAL TABLE`, `CREATE EXTERNAL VOLUME`).
4. External tables and external volumes must live under a path covered by an external location.

**What it means for you:** This two-object design separates *who can authenticate to AWS* (admins manage credentials) from *who can use which folder* (GRANTs on external locations).

**Exam angle:** Associate §7 / Professional §6–7: to create an external table on `s3://bucket/path` you need an **external location** covering that path and `CREATE EXTERNAL TABLE` on it.

#### Figure 3 — Databricks object hierarchy — account, workspaces and metastore

![Databricks object hierarchy: account, workspaces, metastore](https://docs.databricks.com/aws/en/assets/images/object-hierarchy-966dee8fa239626134ed6b7278beab2c.png)

*Source: [Databricks docs — getting-started/high-level-architecture](https://docs.databricks.com/aws/en/getting-started/high-level-architecture)*

**How to read it, step by step**

1. **Account** at the top: identities, billing, and Unity Catalog metastores are managed here.
2. **Workspaces** belong to the account; several workspaces in the same region attach to the **same metastore**.
3. The **metastore** contains catalogs → schemas → tables/views/volumes/functions/models, visible from every attached workspace (subject to grants and workspace bindings).

**What it means for you:** Data governance lives at the *account* level, not inside one workspace — so dev and prod workspaces can see the same governed data with different permissions.

**Exam angle:** Associate §1.1/§7: one metastore per region; workspaces attach to it; catalogs can be bound to specific workspaces.
<!-- visuals:end -->

### Key Concepts

#### Securable objects

| Object | What it is | Example name |
|---|---|---|
| Metastore | Top container per region | — |
| **Catalog** | First namespace level; often per environment, business unit, or data product | `prod` |
| **Schema** | Second level (a.k.a. database) | `prod.sales` |
| **Table** | Managed or external; Delta (default) or Iceberg, etc. | `prod.sales.orders` |
| **View** | Saved query; **materialized view**; **metric view**; streaming table | `prod.sales.v_orders_ph` |
| **Volume** | Governed files (managed or external) | `/Volumes/prod/sales/landing` |
| **Function** | SQL/Python UDF registered in UC | `prod.sales.mask_email` |
| **Model** | MLflow registered model | `prod.ml.churn` |
| **Storage credential** | Wraps a cloud identity (IAM role, managed identity) | `cred_raw` |
| **External location** | Storage path + credential; authorizes external tables/volumes there | `loc_raw` → `s3://acme-raw/` |
| **Connection** | Credentials to an external DB for **Lakehouse Federation** | `pg_erp` |
| **Share / recipient / provider** | OpenSharing objects | `share_partner` |

#### Managed vs external tables (Associate 7.1)

```mermaid
flowchart LR
    subgraph Managed["MANAGED table"]
        m1["UC decides location<br/>(metastore/catalog/schema managed storage)"]
        m2["DROP TABLE → data deleted<br/>(UNDROP within 7 days)"]
        m3["Predictive optimization, auto-tuning,<br/>CLUSTER BY AUTO, best performance"]
    end
    subgraph External["EXTERNAL table"]
        e1["You choose LOCATION<br/>inside an external location"]
        e2["DROP TABLE → metadata removed,<br/>files remain"]
        e3["Other tools can write the same files<br/>(UC governs Databricks access only)"]
    end
```

| | **Managed** | **External** |
|---|---|---|
| Created with | `CREATE TABLE t (...)` (no `LOCATION`) | `CREATE TABLE t (...) LOCATION 's3://...'` |
| Who manages files | Unity Catalog | You / other systems |
| `DROP TABLE` | Deletes data (after the UNDROP window, ~7 days) | Removes only the registration; files stay |
| Formats | Delta (and managed Iceberg) | Delta, Parquet, CSV, JSON, Avro, ORC, text, Iceberg… |
| Predictive optimization / auto features | ✅ | Limited |
| Recommended | **Default choice** | When data must live at a specific path or be written by non-Databricks tools |

```sql
-- Managed
CREATE TABLE prod.sales.orders (id STRING, amount DOUBLE);

-- External (requires CREATE EXTERNAL TABLE on the external location)
CREATE TABLE prod.sales.orders_ext (id STRING, amount DOUBLE)
LOCATION 's3://acme-raw/orders/';

-- Inspect type
DESCRIBE EXTENDED prod.sales.orders;          -- "Type: MANAGED" or "EXTERNAL"

-- Modify
ALTER TABLE prod.sales.orders RENAME TO prod.sales.orders_v2;
ALTER TABLE prod.sales.orders_v2 ADD COLUMN channel STRING;
ALTER TABLE prod.sales.orders_v2 SET OWNER TO `sales_admins`;

-- Delete / recover
DROP TABLE prod.sales.orders_v2;
UNDROP TABLE prod.sales.orders_v2;            -- managed tables, within retention

-- Convert external → managed (moves data under UC management)
ALTER TABLE prod.sales.orders_ext SET MANAGED;

-- Copy into a new managed table (alternative approach)
CREATE TABLE prod.sales.orders_m DEEP CLONE prod.sales.orders_ext;   -- or CTAS

-- Upgrade legacy Hive metastore tables into UC
SYNC TABLE prod.sales.legacy FROM hive_metastore.sales.legacy;       -- external tables
-- or CTAS / DEEP CLONE for managed HMS tables
```

> Converting **managed → external** isn't a single command; you'd create an external table at a
> chosen path (e.g. CTAS or `DEEP CLONE ... LOCATION`) and drop the old one.

#### Storage credentials and external locations

```mermaid
sequenceDiagram
    participant Admin
    participant UC as Unity Catalog
    participant Cloud as AWS IAM / S3
    Admin->>UC: CREATE STORAGE CREDENTIAL cred_raw (IAM role ARN)
    Admin->>UC: CREATE EXTERNAL LOCATION loc_raw URL 's3://acme-raw/' WITH (STORAGE CREDENTIAL cred_raw)
    Admin->>UC: GRANT READ FILES, CREATE EXTERNAL TABLE ON EXTERNAL LOCATION loc_raw TO data_engineers
    Note over UC,Cloud: Users never see the IAM role — UC assumes it on their behalf after checking grants
```

#### Views

| Type | Stores data | Refresh | Notes |
|---|---|---|---|
| View | No | Every query | Can implement row/column security via dynamic expressions (legacy pattern) |
| Temporary view | No | Session | Not in UC; disappears at session end |
| Materialized view | Yes | Scheduled / `REFRESH`; incremental when possible | Gold aggregates |
| Streaming table | Yes | Incremental, append/CDC | Ingestion & incremental ETL |
| Metric view | No (semantic definition) | Query-time | Governed measures & dimensions |

#### Default names and context

```sql
USE CATALOG prod; USE SCHEMA sales;
SELECT current_catalog(), current_schema();
SHOW CATALOGS; SHOW SCHEMAS IN prod; SHOW TABLES IN prod.sales;
```

Workspaces have a **default catalog** (often the workspace catalog); three-part names avoid
ambiguity.

#### Hive metastore federation / legacy

`hive_metastore` appears as a catalog for legacy tables. It's not governed with UC fine-grained
controls. Migrate with `SYNC`, CTAS, or `DEEP CLONE`; or use **Hive metastore federation** to
govern it via UC during migration.

### Use Cases

- `dev`, `staging`, `prod` catalogs; bundles switch catalog per target.
- Partner writes Parquet to `s3://acme-partner/` → external location + external table/volume.
- Analytics data products as managed tables with predictive optimization.

### When NOT to

- Don't use external tables "just in case" — managed tables are recommended and get automatic
  optimization.
- Don't grant users access to the storage credential directly — grant on the external location.

### Why It's Important

- **Exam:** Associate 7.1 is one of the most tested objectives: `DROP` behaviour, `LOCATION`,
  `SET MANAGED`, `DESCRIBE EXTENDED`. Professional 5.1 ties managed tables to reduced maintenance.

### Hands-on Lab

Create a managed table, inspect with `DESCRIBE EXTENDED`, drop it, `UNDROP` it. (External tables
need an external location — not available in Free Edition; read the walkthrough instead.) See
[Associate Domain 7 labs](domain-7-governance-and-security/labs.md).

### Exam Tips

- No `LOCATION` → **managed**; `DROP` deletes data (UNDROP possible briefly).
- `LOCATION` → **external**; `DROP` keeps files.
- External tables/volumes must sit inside an **external location**, which uses a **storage
  credential**.
- `ALTER TABLE ... SET MANAGED` converts external → managed.
- Three-level namespace: `catalog.schema.table`.

### Related Terms

[Privileges & access control](../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) ·
[Row filters, masks & ABAC](../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) ·
[Volumes](../../01-databricks-fundamentals/platform/workspace-notebooks-and-volumes.md) ·
[Predictive optimization](../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md)


## Unity Catalog Privileges & Access Control — GRANT, REVOKE, DENY, Inheritance, Ownership, Principals

> **Appears in:** [Associate](README.md) Section 7.2 (GRANT/REVOKE/DENY for users, groups, service principals at the right hierarchy level) · [Professional](../data-engineer-professional/README.md) Sections 6.1 (least privilege), 7.2 (permission inheritance)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Privilege / GRANT** | A permission (e.g. `SELECT`, `MODIFY`, `USE CATALOG`) given to a user, group or service principal with `GRANT`. | Controls who can see or change which data. |
| **Principal / service principal** | A principal is any identity (user, group, service principal). A service principal is a non-human identity for automation. | Production jobs should run as a service principal, not a person. |
| **Securable** | Any object you can grant permissions on (catalog, schema, table, volume, function…). | The things access control applies to. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **External location** | A Unity Catalog object pairing a cloud storage path with a storage credential. | Controls who may read/write files or create tables at that path. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Audit log** | Records of who did what and when (`system.access.audit`). | Security investigations and compliance. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
| **UDF** | User-defined function — your own function callable in SQL or DataFrames. | Custom logic Spark doesn't have built in (prefer built-ins when possible — they're faster). |
| **Materialized view** | A table that stores the result of a query and is refreshed (incrementally when possible) as sources change. | Pre-computed joins/aggregates that stay correct, even after upstream updates or deletes. |
| **Streaming table** | A Delta table fed by a stream; each run processes only new input rows. | Incremental ingestion (append-only or CDC) with exactly-once guarantees. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
<!-- terms:end -->

### Definition

Unity Catalog uses **privileges** granted to **principals** (users, groups, service principals)
on **securable objects** (catalog, schema, table, volume, function, external location…).
Privileges granted on a parent are **inherited** by all current and future children. Object
**owners** and admins can grant privileges.

### Plain-English Analogy

A **hotel key-card system**. To reach room 1204 you need (1) access to the building
(**USE CATALOG**), (2) access to the 12th floor (**USE SCHEMA**), and (3) access to room 1204
(**SELECT** on the table). A master card for the 12th floor (SELECT granted on the schema) opens
every current *and future* room on that floor (inheritance).

### Purpose

Least-privilege, centrally managed access across all workspaces, with an audit trail — instead of
per-workspace table ACLs and cloud bucket policies.

### How It Works — the access check

```mermaid
flowchart TD
    Q["analyst runs: SELECT * FROM prod.sales.orders"] --> A{"USE CATALOG on prod?<br/>(direct or via group)"}
    A -->|no| X1["❌ PERMISSION_DENIED"]
    A -->|yes| B{"USE SCHEMA on prod.sales?"}
    B -->|no| X2["❌ PERMISSION_DENIED"]
    B -->|yes| C{"SELECT on orders —<br/>granted on table, schema, or catalog?"}
    C -->|no| X3["❌ PERMISSION_DENIED"]
    C -->|yes| D["Apply row filter / column masks / ABAC policies"] --> R["✅ rows returned"]
```

Being **owner** of the object, or an admin with the right privileges, also satisfies checks.

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Unity Catalog object model

![Unity Catalog object model diagram](https://docs.databricks.com/aws/en/assets/images/object-hierarchy-5ba1e04cccbedd84cddd2e051aa54021.png)

*Source: [Databricks docs — data-governance/unity-catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/)*

**How to read it, step by step**

1. **Metastore** at the top (one per region) — the root container.
2. **Catalogs** → **schemas** → data and AI objects: **tables, views, volumes, functions, models**. Names are `catalog.schema.object`.
3. Beside the hierarchy: **storage credentials**, **external locations**, **connections** (for federation), **shares/recipients** (for OpenSharing) — objects that govern access *to* things outside.
4. Privileges granted on a parent are **inherited** by everything below it.

**What it means for you:** One hierarchy covers files, tables, ML models and functions, so a single `GRANT` model secures all of them.

**Exam angle:** Associate §7: to read `c.s.t` a user needs **USE CATALOG** on `c`, **USE SCHEMA** on `c.s` and **SELECT** on `t`.

#### Figure 2 — Storage credentials → external locations → cloud storage paths

![Relationship between storage credentials, external locations, and cloud storage](https://docs.databricks.com/aws/en/assets/images/external-locations-overview-b859ea8737cef28752918431fd816730.png)

*Source: [Databricks docs — connect/unity-catalog/cloud-storage](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/)*

**How to read it, step by step**

1. A **storage credential** wraps an AWS **IAM role** that is allowed to read/write certain S3 buckets.
2. An **external location** = *one S3 path* + *one storage credential*. Several external locations can reuse the same credential.
3. Users never see the IAM role; they are granted privileges on the external location (`READ FILES`, `WRITE FILES`, `CREATE EXTERNAL TABLE`, `CREATE EXTERNAL VOLUME`).
4. External tables and external volumes must live under a path covered by an external location.

**What it means for you:** This two-object design separates *who can authenticate to AWS* (admins manage credentials) from *who can use which folder* (GRANTs on external locations).

**Exam angle:** Associate §7 / Professional §6–7: to create an external table on `s3://bucket/path` you need an **external location** covering that path and `CREATE EXTERNAL TABLE` on it.
<!-- visuals:end -->

### Key Concepts

#### Principals

| Principal | Use |
|---|---|
| **User** | A human (email) |
| **Group** | Collection of users/SPs — **grant to groups**, not individuals |
| **Service principal** | Non-human identity for jobs, CI/CD, apps — production should **run as** a service principal |

Account-level groups (synced via SCIM from Okta/Entra ID) are used for UC grants.

#### Common privileges

| Privilege | On | Allows |
|---|---|---|
| `USE CATALOG` | Catalog | Traverse into the catalog (required to access anything inside) |
| `USE SCHEMA` | Schema (or catalog → inherited) | Traverse into the schema |
| `SELECT` | Table/view (or schema/catalog → inherited) | Read |
| `MODIFY` | Table | Insert, update, delete, merge |
| `CREATE TABLE` / `CREATE VIEW` / `CREATE FUNCTION` / `CREATE VOLUME` / `CREATE MATERIALIZED VIEW` | Schema | Create objects in it |
| `CREATE SCHEMA` | Catalog | Create schemas |
| `READ VOLUME` / `WRITE VOLUME` | Volume | Files in volume |
| `EXECUTE` | Function | Call UDF |
| `REFRESH` | Materialized view / streaming table | Trigger refresh |
| `BROWSE` | Catalog/schema | See metadata in Catalog Explorer without data access |
| `READ FILES` / `WRITE FILES` | External location / volume | Direct path access |
| `CREATE EXTERNAL TABLE` / `CREATE EXTERNAL VOLUME` / `CREATE MANAGED STORAGE` | External location | Register objects at that path |
| `MANAGE` | Any | Manage grants/ownership-like operations without being owner |
| `APPLY TAG` | Object | Set governed tags |
| `ALL PRIVILEGES` | Any | All applicable privileges (excluding MANAGE-type/ownership) |

#### Grant syntax

```sql
GRANT USE CATALOG ON CATALOG prod TO `analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA prod.sales TO `analysts`;      -- SELECT inherited by all tables (incl. future)
GRANT SELECT ON TABLE prod.sales.orders TO `partner_sp`;           -- one table only
GRANT MODIFY ON TABLE prod.sales.orders TO `etl_sp`;
GRANT CREATE TABLE ON SCHEMA prod.sales TO `data_engineers`;
GRANT EXECUTE ON FUNCTION prod.sec.mask_email TO `analysts`;

REVOKE SELECT ON SCHEMA prod.sales FROM `analysts`;

SHOW GRANTS ON TABLE prod.sales.orders;
SHOW GRANTS `analysts` ON SCHEMA prod.sales;

ALTER TABLE prod.sales.orders SET OWNER TO `sales_data_owners`;    -- transfer ownership (to a group)
```

#### Inheritance (Professional 7.2)

```mermaid
flowchart TB
    Cat["GRANT SELECT ON CATALOG prod TO g"] --> S1["prod.sales → SELECT inherited"]
    Cat --> S2["prod.hr → SELECT inherited"]
    S1 --> T1["orders ✅"]
    S1 --> T2["customers ✅"]
    S1 --> T3["future table ✅ automatically"]
    S2 --> T4["salaries ✅ — careful!"]
```

- Privileges flow **down**: catalog → schemas → objects, including objects created later.
- They do **not** flow up: `SELECT` on a table doesn't grant `USE SCHEMA` or `USE CATALOG` — users
  still need those to reach it.
- You **cannot** grant on a schema and then "revoke" on one table to carve an exception — a REVOKE
  only removes a grant made at that level. Model exceptions with separate schemas, finer grants, or
  ABAC policies.

#### DENY — the nuance the Associate exam guide hints at

- The SQL statement `DENY privilege ON object TO principal` exists, but in Databricks it applies to
  **legacy `hive_metastore` table ACLs**, not to Unity Catalog grants. In UC, access is **default
  deny**: a principal has nothing unless granted, and you remove access with **`REVOKE`**.
- Unity Catalog adds **ABAC DENY policies** (Beta) — tag-based policies that explicitly deny a
  privilege and always take precedence over grants.
- Exam reading: if an answer says "use `DENY` on a UC table so a group can't read it", prefer
  **not granting / `REVOKE`** or a **policy**, unless the scenario is explicitly about the legacy
  Hive metastore.

#### Ownership and admin roles

| Role | Powers |
|---|---|
| **Account admin** | Manage account, metastores, workspaces, identities |
| **Metastore admin** | Manage everything in the metastore (optional role) |
| **Workspace admin** | Manage workspace settings, compute, workspace-level objects |
| **Object owner** | Full control of the object, can grant others; owner of catalog/schema can manage children |

Best practice: owners should be **groups** (so ownership survives people leaving).

#### Workspace object ACLs (not UC)

Jobs, notebooks, clusters, SQL warehouses, pipelines, dashboards have **workspace permissions**
(e.g. `CAN VIEW`, `CAN RUN`, `CAN MANAGE RUN`, `CAN MANAGE`, `IS OWNER` for jobs; `CAN ATTACH TO`,
`CAN RESTART`, `CAN MANAGE` for clusters; `CAN USE` for warehouses). Professional 6.1 covers
"least-privilege ACLs to Unity Catalog objects **and workspace resources**".

| Need | Least privilege |
|---|---|
| On-call engineer may trigger and cancel a job | `CAN MANAGE RUN` on the job |
| Analyst may view job results only | `CAN VIEW` |
| Team may use a SQL warehouse | `CAN USE` |
| Developer may attach notebooks to a cluster | `CAN ATTACH TO` (not CAN MANAGE) |

#### Workspace-catalog binding

Restrict a catalog to certain workspaces (`prod` catalog only accessible from the prod workspace)
regardless of grants.

### Use Cases

- Analysts: `USE CATALOG` + `USE SCHEMA` + `SELECT` on the `gold` schema.
- ETL service principal: `MODIFY` + `SELECT` on silver/gold, `READ VOLUME` on landing.
- Contractors: `SELECT` on a single view, nothing else.

### When NOT to

- Don't grant `ALL PRIVILEGES` on a catalog to broad groups.
- Don't grant to individual users at scale; don't let individuals own production objects.

### Why It's Important

- **Exam:** Associate 7.2 tests exact grants needed (the three-privilege chain is a favourite);
  Professional 7.2 tests inheritance; 6.1 least privilege across UC and workspace ACLs.

### Hands-on Lab

Create a group-like setup (in Free Edition you may only have yourself — practise syntax and
`SHOW GRANTS`), grant `USE CATALOG`, `USE SCHEMA`, `SELECT`, then revoke and observe. See
[Associate Domain 7 labs](domain-7-governance-and-security/labs.md).

### Exam Tips

- To read `c.s.t` you need **USE CATALOG c + USE SCHEMA c.s + SELECT** on `t` (or inherited).
- Grants on a schema/catalog apply to **future** objects too.
- Remove access in UC with **REVOKE** (DENY statement = legacy HMS; UC has ABAC DENY policies).
- Production jobs → **service principal**; ownership → **group**.
- Write access = **MODIFY** (not "UPDATE"/"INSERT" privileges).

### Related Terms

[Object model](../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md) · [Row filters, masks & ABAC](../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) ·
[Tags & lineage](../../01-databricks-fundamentals/unity-catalog/lineage-tags-and-discovery.md) · [Governance foundations](../../00-foundations/09-data-quality-governance-security.md)


## Row Filters, Column Masks, Dynamic Views & ABAC Policies with Governed Tags

> **Appears in:** [Associate](README.md) Sections 7.3 (column masking, row-level security by group), 7.4 (UC ABAC policies) · [Professional](../data-engineer-professional/README.md) Sections 6.2 (ABAC with governed tags at scale), 6.4 (mask PII in pipelines)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Row filter / column mask** | Functions attached to a table that hide rows or mask column values depending on who is querying. | Fine-grained security (e.g. each region sees only its rows; only HR sees salaries). |
| **ABAC** | Attribute-based access control — policies driven by tags (e.g. any column tagged `pii`). | Secure many tables at once by tagging instead of writing per-table rules. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **PII** | Personally identifiable information (names, emails, IDs). | Must be protected and deletable on request (GDPR/CCPA). |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **UDF** | User-defined function — your own function callable in SQL or DataFrames. | Custom logic Spark doesn't have built in (prefer built-ins when possible — they're faster). |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Principal / service principal** | A principal is any identity (user, group, service principal). A service principal is a non-human identity for automation. | Production jobs should run as a service principal, not a person. |
| **Privilege / GRANT** | A permission (e.g. `SELECT`, `MODIFY`, `USE CATALOG`) given to a user, group or service principal with `GRANT`. | Controls who can see or change which data. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **SQL warehouse** | Compute built specifically for SQL queries and BI dashboards. | Serving analysts and BI tools fast and cheaply, with automatic scaling for many users. |
| **Access mode** | Cluster setting for who can use it and how it's secured: *Standard* (shared, multi-user) or *Dedicated* (one user/group). | Required for Unity Catalog security; decides which features and languages are allowed. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Streaming table** | A Delta table fed by a stream; each run processes only new input rows. | Incremental ingestion (append-only or CDC) with exactly-once guarantees. |
<!-- terms:end -->

### Definition

- A **row filter** is a SQL UDF attached to a table that returns `TRUE` for rows the current user
  may see; other rows are invisible.
- A **column mask** is a SQL UDF attached to a column that returns either the real value or a
  masked value depending on who is querying.
- **ABAC (attribute-based access control) policies** attach row filters and column masks
  **centrally** — at catalog, schema, or table level — to every object or column that carries a
  matching **governed tag** (e.g. `pii=email`), instead of configuring each table by hand.

### Plain-English Analogy

A **one-way mirror with smart glass**. Everyone looks through the same window (table), but the
glass shows each viewer only what their badge allows — some see all the rows, some only their
country's rows, and the salary column appears blurred unless you're in HR. ABAC is the building
rule "**any window labeled 'confidential' gets the smart glass automatically**" — no need to
install it window by window.

### Purpose

Table-level `SELECT` is all-or-nothing. Real requirements are finer: regional analysts see their
region; support sees partial phone numbers; only HR sees salaries. Doing that per table doesn't
scale to thousands of tables — tag-driven ABAC does.

### How It Works

```mermaid
flowchart LR
    U1["user in group 'ph_analysts'"] --> T
    U2["user in group 'hr'"] --> T
    T["SELECT * FROM prod.hr.employees"] --> RF{"Row filter UDF:<br/>is_account_group_member('hr')<br/>OR country = 'PH'"}
    RF --> CM{"Column mask on salary:<br/>CASE WHEN is_account_group_member('hr')<br/>THEN salary ELSE NULL END"}
    CM --> O1["ph_analysts: PH rows,<br/>salary = NULL"]
    CM --> O2["hr: all rows,<br/>real salary"]
```

1. The query reaches the table; UC applies the **row filter** function per row, with the current
   user's identity available via `current_user()` / `is_account_group_member()`.
2. For each masked column, UC applies the **mask** function to the value.
3. Results differ per user, from the same table, with no copies.

#### ABAC flow

```mermaid
flowchart TB
    Tag["Governed tag 'pii' with allowed values<br/>(email, phone, ssn)"] --> Col1["prod.crm.customers.email  tag pii=email"]
    Tag --> Col2["prod.sales.leads.contact_email  tag pii=email"]
    Pol["ABAC policy on CATALOG prod:<br/>COLUMN MASK mask_email<br/>TO `all_users` EXCEPT `pii_readers`<br/>MATCH COLUMNS has_tag_value('pii','email')"] --> Col1
    Pol --> Col2
    New["New table tomorrow with a pii=email column"] -->|"auto-covered"| Pol
```

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Unity Catalog object model

![Unity Catalog object model diagram](https://docs.databricks.com/aws/en/assets/images/object-hierarchy-5ba1e04cccbedd84cddd2e051aa54021.png)

*Source: [Databricks docs — data-governance/unity-catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/)*

**How to read it, step by step**

1. **Metastore** at the top (one per region) — the root container.
2. **Catalogs** → **schemas** → data and AI objects: **tables, views, volumes, functions, models**. Names are `catalog.schema.object`.
3. Beside the hierarchy: **storage credentials**, **external locations**, **connections** (for federation), **shares/recipients** (for OpenSharing) — objects that govern access *to* things outside.
4. Privileges granted on a parent are **inherited** by everything below it.

**What it means for you:** One hierarchy covers files, tables, ML models and functions, so a single `GRANT` model secures all of them.

**Exam angle:** Associate §7: to read `c.s.t` a user needs **USE CATALOG** on `c`, **USE SCHEMA** on `c.s` and **SELECT** on `t`.

#### Figure 2 — Column-level lineage — where a column came from

![Full menu column lineage](https://docs.databricks.com/aws/en/assets/images/uc-column-lineage-c8dfa626d400501fd428b1606ad74e7c.png)

*Source: [Databricks docs — data-governance/unity-catalog/data-lineage](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)*

**How to read it, step by step**

1. Click a **column** (here `revenue`) inside a table node.
2. The graph highlights the **upstream columns** it was derived from, across every intermediate table.
3. Every hop is shown: e.g. `gold.revenue` ← `silver.orders.amount` × `silver.fx.rate` ← `bronze.orders.amount_raw`.
4. Columns produced by expressions (CASE, arithmetic, UDFs) still trace back to their inputs.

**What it means for you:** Column lineage is what auditors and PII reviews need: if `email` is sensitive, you can see every downstream column derived from it and make sure each one is masked or tagged too. It is also the fastest way to answer "where does this dashboard number come from?"

**Exam angle:** Professional §6–7: column lineage supports impact analysis and propagating PII classification.
<!-- visuals:end -->

### Key Concepts & Code

#### Row filter

```sql
CREATE OR REPLACE FUNCTION prod.sec.region_filter(region STRING)
RETURN is_account_group_member('global_admins') OR region = 'PH';

ALTER TABLE prod.sales.orders SET ROW FILTER prod.sec.region_filter ON (region);
ALTER TABLE prod.sales.orders DROP ROW FILTER;
```

A more realistic mapping-table filter:

```sql
CREATE FUNCTION prod.sec.region_filter(region STRING)
RETURN EXISTS (SELECT 1 FROM prod.sec.user_regions m
               WHERE m.user_email = current_user() AND m.region = region);
```

#### Column mask

```sql
CREATE OR REPLACE FUNCTION prod.sec.mask_email(email STRING)
RETURN CASE WHEN is_account_group_member('pii_readers') THEN email
            ELSE concat('***@', split_part(email, '@', 2)) END;

ALTER TABLE prod.crm.customers ALTER COLUMN email SET MASK prod.sec.mask_email;
ALTER TABLE prod.crm.customers ALTER COLUMN email DROP MASK;
```

Masks can take additional columns as arguments (`... SET MASK f USING COLUMNS (country)`).

#### Dynamic views (older pattern, still valid)

```sql
CREATE VIEW prod.hr.v_employees AS
SELECT id, name,
       CASE WHEN is_account_group_member('hr') THEN salary ELSE NULL END AS salary
FROM prod.hr.employees
WHERE is_account_group_member('hr') OR country = 'PH';
```

Users get `SELECT` on the view but **not** on the base table. Downsides: a separate object to
maintain per table; people with base-table access bypass it.

| Approach | Where enforced | Scale | Best for |
|---|---|---|---|
| Dynamic view | View definition | Per view | Legacy, simple, or when exposing a curated subset |
| Row filter / column mask | Table itself (all access paths) | Per table/column | A few sensitive tables |
| **ABAC policy + governed tags** | Catalog/schema/table, by tag | **Org-wide** | Many tables; policies that follow the data |

#### Governed tags and ABAC policies

- **Governed tags** are account-level tag definitions with controlled keys/allowed values and
  permissions on who can apply them (`APPLY TAG`/assign permissions). Regular (ungoverned) tags are
  free-form.
- Tags can be applied manually, or suggested by **data classification** (automatic PII detection).
- An **ABAC policy** defines: scope (catalog/schema/table), principals it applies **TO** and
  **EXCEPT**, a **match condition** on tags (`has_tag`, `has_tag_value`), and the UDF to apply as a
  **ROW FILTER** or **COLUMN MASK**.

```sql
-- Illustrative policy syntax (check current docs; feature evolves)
CREATE POLICY mask_pii_email
ON CATALOG prod
COMMENT 'Mask emails everywhere unless in pii_readers'
COLUMN MASK prod.sec.mask_email
TO `account users` EXCEPT `pii_readers`
FOR TABLES
MATCH COLUMNS has_tag_value('pii', 'email') AS email_col
ON COLUMN email_col;

CREATE POLICY ph_only_rows
ON SCHEMA prod.sales
ROW FILTER prod.sec.region_is_ph
TO `ph_analysts`
FOR TABLES
WHEN has_tag('regional_data')
MATCH COLUMNS has_tag_value('geo', 'region') AS r
USING COLUMNS (r);
```

Plus **ABAC DENY policies** (Beta) that explicitly deny a privilege on objects matching tags.

#### Compute requirements

Row filters/masks are enforced on serverless, SQL warehouses, and standard access mode; dedicated
access mode uses serverless-backed filtering on supported runtimes. Legacy no-isolation clusters
cannot read such tables.

#### Interaction with pipelines and sharing

- Streaming tables and MVs created by pipelines can have row filters/masks.
- Masks/filters affect what a **service principal running a pipeline** reads — make sure ETL
  identities are exempt or in the right groups, or the pipeline processes masked data.

### Use Cases

- Every column tagged `pii=ssn` across 4,000 tables masked except for `compliance` group.
- Country managers see only their country's orders.
- Partners querying a shared view see aggregated data only.

### When NOT to

- Don't use masks as a substitute for **not ingesting** data you don't need (data minimisation).
- Don't build hundreds of dynamic views when a tag + ABAC policy covers them.

### Why It's Important

- **Exam:** Associate 7.3/7.4 and Professional 6.2 — "centrally", "at scale", "based on tags" →
  ABAC; "rows by group" → row filter; "hide column for non-members" → column mask.

### Hands-on Lab

Create `mask_email` and `region_filter` functions, attach them, and query as yourself — then
change the function to test `is_account_group_member` logic. See
[Associate Domain 7 labs](domain-7-governance-and-security/labs.md).

### Exam Tips

- Group-based logic → `is_account_group_member('group')` (account-level groups).
- Row filter = `ALTER TABLE ... SET ROW FILTER f ON (col)`; mask = `ALTER COLUMN c SET MASK f`.
- "Centrally, across many tables, driven by classification tags" → **ABAC policy + governed tags**.
- Dynamic views protect only the view; users with base-table SELECT bypass them.

### Related Terms

[Privileges](../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Tags & discovery](../../01-databricks-fundamentals/unity-catalog/lineage-tags-and-discovery.md) ·
[Data privacy & PII](../../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md) ·
[UDFs](../../01-databricks-fundamentals/spark/udfs-and-functions.md)


## Data Quality, Governance & Security Fundamentals — Trust, Access, PII, Privacy Law

> **Appears in:** Foundation for [Associate](README.md) Sections 3.7 (quality checks) and 7 (governance & security, 15%) and [Professional](../data-engineer-professional/README.md) Sections 3.4 (expectations), 6 (security & compliance), 7 (governance).

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **PII** | Personally identifiable information (names, emails, IDs). | Must be protected and deletable on request (GDPR/CCPA). |
| **Expectation** | A data-quality rule on a pipeline dataset (e.g. `id IS NOT NULL`) with an action: warn, drop row, or fail. | Catching bad data automatically and measuring quality every run. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Lineage** | An automatic record of which tables, columns, jobs and notebooks data flowed through. | Impact analysis, debugging bad data, compliance audits. |
| **ABAC** | Attribute-based access control — policies driven by tags (e.g. any column tagged `pii`). | Secure many tables at once by tagging instead of writing per-table rules. |
| **Privilege / GRANT** | A permission (e.g. `SELECT`, `MODIFY`, `USE CATALOG`) given to a user, group or service principal with `GRANT`. | Controls who can see or change which data. |
| **Principal / service principal** | A principal is any identity (user, group, service principal). A service principal is a non-human identity for automation. | Production jobs should run as a service principal, not a person. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Row filter / column mask** | Functions attached to a table that hide rows or mask column values depending on who is querying. | Fine-grained security (e.g. each region sees only its rows; only HR sees salaries). |
| **Secret** | A securely stored value (password, token) read in code with `dbutils.secrets.get`. | Keeps credentials out of code and logs. |
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Audit log** | Records of who did what and when (`system.access.audit`). | Security investigations and compliance. |
| **System tables** | Read-only tables in the `system` catalog with Databricks' own operational data: billing, audit, lineage, job runs, queries. | Cost analysis, monitoring and auditing with plain SQL. |
<!-- terms:end -->

### Definition

- **Data quality** — how fit data is for its use: accurate, complete, consistent, timely, valid,
  unique.
- **Data governance** — the policies, ownership, metadata, and controls that decide *what* data
  exists, *who* is responsible for it, *who* may use it, and *how* it may be used.
- **Data security** — technical controls enforcing governance: authentication, authorization,
  encryption, masking, auditing.
- **Privacy/compliance** — meeting legal duties about personal data (GDPR, CCPA, HIPAA, PCI-DSS,
  the Philippine Data Privacy Act).

### Plain-English Analogy

A **hospital**: *quality* is making sure each chart has the right patient, the right dosage, and
is up to date; *governance* is the rules about who owns each chart and who may read it;
*security* is the badge doors, the locked cabinets, and the log of who opened which chart;
*privacy compliance* is the law that says a patient can demand their record be deleted or that
receptionists may only see names, not diagnoses.

### Purpose

Data that's wrong is worse than no data — people act on it. Data that's exposed is a legal and
reputational disaster. Governance and quality make data **trustworthy and safe** to use at
scale, and let organisations *open up* access confidently instead of locking everything down.

### How It Works

```mermaid
flowchart LR
    subgraph Q["Quality"]
        q1[Validate at ingest<br/>schema, types]
        q2[Rules / expectations<br/>not null, ranges, uniqueness]
        q3[Quarantine or drop bad rows]
        q4[Monitor drift & freshness]
    end
    subgraph G["Governance"]
        g1[Catalog: names, owners,<br/>descriptions, tags]
        g2[Lineage: upstream/downstream]
        g3[Classification: PII, confidential]
    end
    subgraph S["Security"]
        s1[AuthN: who are you?]
        s2[AuthZ: what may you do?<br/>RBAC / ABAC]
        s3[Row filters / column masks]
        s4[Audit logs]
    end
    Q --> G --> S
    G -. tags drive .-> s3
```

1. **Quality** controls sit in the pipeline: validate on arrival, apply rules in silver, quarantine
   failures for review, monitor over time.
2. **Governance** sits in a **catalog**: every table has an owner, a description, tags
   (`pii=true`), and lineage.
3. **Security** consumes governance metadata: attribute-based policies can say "mask every column
   tagged `pii` for everyone outside the `hr` group".

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Expectations in the pipeline graph

![Pipeline expectations flow graph](https://docs.databricks.com/aws/en/assets/images/flow-graph-c2f8bac291da88399a8d8d13296b7c38.png)

*Source: [Databricks docs — ldp/expectations](https://docs.databricks.com/aws/en/ldp/expectations)*

**How to read it, step by step**

1. Each dataset node in the pipeline graph shows its **expectations** (data-quality constraints).
2. Selecting a dataset shows **records passed / failed** per expectation in the data quality tab.
3. The **data quality** panel shows, per expectation: name, constraint, action (warn/drop/fail), **records passed**, **records failed**, and % failed.
4. The same numbers are stored in the pipeline **event log** (`flow_progress` events → `details:flow_progress.data_quality.expectations`) so you can chart them over time.

**What it means for you:** Quality rules live next to the transformation and are measured on every update — visible data quality instead of a separate test suite that nobody runs. Because metrics land in the event log, you can alert when the failure rate jumps.

**Exam angle:** Associate §3: `CONSTRAINT name EXPECT (cond)` = warn (keep row, count failure).

#### Figure 2 — Unity Catalog lineage graph — overview

![Lineage overview](https://docs.databricks.com/aws/en/assets/images/uc-lineage-overview-96ca9004e65531e65b9dfdb4f30473d6.png)

*Source: [Databricks docs — data-governance/unity-catalog/data-lineage](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)*

**How to read it, step by step**

1. Open a table in **Catalog Explorer → Lineage → See lineage graph**.
2. **Nodes** are tables, views, ML model versions, external assets and file paths; **edges** show data flowing from upstream (left) to downstream (right).
3. Expand a node with **+** to walk further up or down the chain.

**What it means for you:** Lineage is captured **automatically** from queries run on Unity Catalog — no annotations needed. It answers "what breaks if I change this table?" and "where did this number come from?"

**Exam angle:** Associate §7 / Professional §7: lineage is automatic for Unity Catalog workloads, down to **column level**; queryable through `system.access.table_lineage` / `column_lineage`.

#### Figure 3 — Unity Catalog object model

![Unity Catalog object model diagram](https://docs.databricks.com/aws/en/assets/images/object-hierarchy-5ba1e04cccbedd84cddd2e051aa54021.png)

*Source: [Databricks docs — data-governance/unity-catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/)*

**How to read it, step by step**

1. **Metastore** at the top (one per region) — the root container.
2. **Catalogs** → **schemas** → data and AI objects: **tables, views, volumes, functions, models**. Names are `catalog.schema.object`.
3. Beside the hierarchy: **storage credentials**, **external locations**, **connections** (for federation), **shares/recipients** (for OpenSharing) — objects that govern access *to* things outside.
4. Privileges granted on a parent are **inherited** by everything below it.

**What it means for you:** One hierarchy covers files, tables, ML models and functions, so a single `GRANT` model secures all of them.

**Exam angle:** Associate §7: to read `c.s.t` a user needs **USE CATALOG** on `c`, **USE SCHEMA** on `c.s` and **SELECT** on `t`.
<!-- visuals:end -->

### Key Concepts

#### Data quality dimensions

| Dimension | Question | Example check |
|---|---|---|
| Accuracy | Is it correct? | Totals reconcile with source |
| Completeness | Is anything missing? | `customer_id IS NOT NULL` |
| Validity | Does it obey rules/format? | `amount > 0`, email regex |
| Consistency | Do systems agree? | Same customer count in CRM and billing |
| Uniqueness | Any duplicates? | One row per `order_id` |
| Timeliness / freshness | Is it recent enough? | Latest `event_ts` within 1 hour |

What to do with bad rows — the three standard actions (which map 1:1 to Databricks pipeline
**expectations**):

| Action | Effect | Use when |
|---|---|---|
| **Warn / keep** | Record the violation in metrics, keep the row | Monitoring a soft rule |
| **Drop** | Remove the row, keep processing | Bad rows are useless and rare |
| **Fail** | Stop the update | Violation means something is seriously broken |
| **Quarantine** (pattern) | Route bad rows to a separate table for review | You must not lose data but can't pass it on |

#### Access control models

| Model | Idea | Example |
|---|---|---|
| **DAC** (discretionary) | Owners grant access to what they own | Table owner grants `SELECT` |
| **RBAC** (role-based) | Grant to **roles/groups**, put people in groups | `GRANT SELECT ... TO analysts` |
| **ABAC** (attribute-based) | Policies evaluate **attributes/tags** of data and users | "Mask any column tagged `pii` unless user is in `pii_readers`" |
| **Least privilege** | Give the minimum needed, nothing more | Analysts get `SELECT` on gold, not `MODIFY` on bronze |

Best practices: grant to **groups, not individuals**; use **service principals** (non-human
identities) for production jobs; separate dev/prod.

#### Fine-grained controls

- **Row-level security (row filter)**: users only see rows they're entitled to
  (`region = user's region`).
- **Column masking**: users see `***-**-1234` instead of a full ID unless authorized.
- **Dynamic views** (older pattern): a view with `CASE WHEN is_account_group_member(...)` logic.

#### PII and de-identification techniques

**PII** (personally identifiable information): names, emails, phone numbers, government IDs,
addresses, IP addresses, precise location, etc.

| Technique | What it does | Reversible? | Example |
|---|---|---|---|
| **Masking** | Hide part/all of a value on read | n/a (display-time) | `****@gmail.com` |
| **Hashing** | One-way function | ❌ (but guessable for small domains — add a **salt/secret**) | `sha2(concat(email, salt), 256)` |
| **Tokenization** | Replace with a random token; mapping in a secure vault | ✅ by authorized lookup | `tok_8f2a...` |
| **Pseudonymization** | Replace identifiers with consistent pseudonyms; re-identification possible with separate key | ✅ with key | Still **personal data** under GDPR |
| **Anonymization** | Irreversibly remove ability to identify | ❌ | No longer personal data under GDPR |
| **Suppression** | Remove the value/record entirely | ❌ | Drop `ssn` column |
| **Generalization** | Reduce precision | ❌ | Age 37 → "30–39"; ZIP 94107 → "941**" |
| **Encryption** | Ciphertext needing a key | ✅ with key | `aes_encrypt(...)` |

```mermaid
flowchart LR
    Raw["email: ana@ex.com<br/>age: 37<br/>zip: 94107"] --> H["Hash (salted)<br/>9f1c..."]
    Raw --> T["Token<br/>tok_77a1 (vault maps back)"]
    Raw --> G["Generalize<br/>age 30-39, zip 941**"]
    Raw --> S["Suppress<br/>(column removed)"]
    H -.->|"pseudonymous:<br/>still personal data"| L["GDPR scope"]
    T -.-> L
    G -.->|"if truly irreversible:<br/>anonymous"| N["Out of GDPR scope"]
```

#### Privacy law concepts that become engineering requirements

| Requirement | Engineering consequence |
|---|---|
| **Right to erasure** ("right to be forgotten", GDPR Art. 17) | Delete a person's rows from every table **and** physically remove old file versions that still contain them (on Delta: `DELETE` then `VACUUM` after the retention window; deletion vectors must be purged) |
| **Data minimisation** | Don't ingest columns you don't need |
| **Retention limits** | Automatically delete data older than N years |
| **Purpose limitation** | Restrict access by use case (ABAC, separate schemas) |
| **Audit** | Prove who accessed what (audit logs / system tables) |

#### Metadata and lineage

- **Technical metadata**: schema, location, format, size.
- **Business metadata**: descriptions, owners, tags, certifications.
- **Lineage**: column- and table-level graph of where data came from and where it flows — answers
  "if I change this column, what breaks?" and "where did this number come from?".

### Use Cases

- Quarantining malformed IoT readings rather than failing the pipeline.
- Analysts in each country see only their country's customers (row filter).
- Support staff see last 4 digits of phone numbers (column mask).
- A GDPR deletion request processed across bronze/silver/gold with proof.

### When NOT to (pitfalls)

- Don't rely on **unsalted hashes** of low-entropy values (phone numbers) as anonymization — they
  can be brute-forced.
- Don't grant to individual users at scale — grant to groups.
- Don't treat pseudonymized data as anonymous.

### Why It's Important

- **Real world:** fines under GDPR reach 4% of global turnover; bad data breaks trust instantly.
- **Exam:** Associate Section 7 is **15%** (managed vs external tables, GRANT/REVOKE,
  masking/row security, ABAC); Professional Section 6 (8%) is privacy engineering, Section 7 (5%)
  governance metadata and inheritance.

### Hands-on Lab

Create a table with a fake email column, apply a column mask that shows the full email only to
members of a group, and a row filter by region. See Associate
[Domain 7 labs](domain-7-governance-and-security/labs.md).

### Exam Tips

- "Mask/restrict centrally based on tags, at scale" → **ABAC policies with governed tags**.
- "Users must see only their region's rows" → **row filter**.
- "One-way, consistent pseudonym to join on without revealing the email" → **salted hash**.
- "Reversible by authorized team" → **tokenization** (or encryption).
- "Physically remove deleted personal data from storage" → **`DELETE` + `VACUUM`** (and purge
  deletion vectors / respect retention).

### Related Terms

[Data quality expectations](../../01-databricks-fundamentals/pipelines/data-quality-expectations.md) ·
[Unity Catalog privileges](../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) ·
[Row filters, masks & ABAC](../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) ·
[Data privacy, PII & GDPR on Databricks](../../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md)


---

# Final exam-readiness checklist

- [ ] Every section's practice questions ≥ 80% ([index](practice-questions/index.md))
- [ ] All three [exam banks](exam-bank/README.md) reviewed, misses re-studied
- [ ] Both [timed mock exams](practice-questions/full-exams/index.md) ≥ 80% under real time limits
- [ ] Every box in [topics-covered-in-this-exam.md](topics-covered-in-this-exam.md) ticked
- [ ] Renamed products memorized (DLT→Lakeflow pipelines, APPLY CHANGES→AUTO CDC, Workflows→Lakeflow Jobs, Repos→Git folders, DABs→Declarative Automation Bundles, Delta Sharing→OpenSharing)
- [ ] Official exam guide re-checked two weeks before exam day
