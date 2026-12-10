# Databricks Certified Data Engineer Professional — Complete Study Guide

> **One file, every section, every feature.** This merges the cert overview, each section guide, and the knowledge-base docs that teach it (definitions, analogies, explained diagrams, code, use cases, when-not-to-use, exam tips) in exam-outline order. Regenerate with `python3 cache_gen/gen_docs.py`.

> Docs shared by several sections appear once — at the first section that uses them — and later sections link back to them.

## Table of Contents

- [Part 0 — Exam overview](#part-0--exam-overview)
- [Part 1 — Section 1: Developing Code for Data Processing using Python and SQL (23%)](#part-1--section-1-developing-code-for-data-processing-using-python-and-sql-23)
- [Part 2 — Section 2: Data Ingestion & Acquisition (12%)](#part-2--section-2-data-ingestion--acquisition-12)
- [Part 3 — Section 3: Data Manipulation (12%)](#part-3--section-3-data-manipulation-12)
- [Part 4 — Section 4: Monitoring and Alerting (10%)](#part-4--section-4-monitoring-and-alerting-10)
- [Part 5 — Section 5: Cost & Performance Optimization (15%)](#part-5--section-5-cost--performance-optimization-15)
- [Part 6 — Section 6: Ensuring Data Security and Compliance (8%)](#part-6--section-6-ensuring-data-security-and-compliance-8)
- [Part 7 — Section 7: Data Governance (5%)](#part-7--section-7-data-governance-5)
- [Part 8 — Section 8: Debugging and Deploying (10%)](#part-8--section-8-debugging-and-deploying-10)
- [Part 9 — Section 9: Data Modeling (5%)](#part-9--section-9-data-modeling-5)
- [Final exam-readiness checklist](#final-exam-readiness-checklist)

---

# Part 0 — Exam overview


<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Repair run** | Re-running only the failed tasks of a job run (and their dependents). | Recover quickly without redoing successful work. |
| **PII** | Personally identifiable information (names, emails, IDs). | Must be protected and deletable on request (GDPR/CCPA). |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **UDF** | User-defined function — your own function callable in SQL or DataFrames. | Custom logic Spark doesn't have built in (prefer built-ins when possible — they're faster). |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Auto Loader** | Databricks' incremental file ingester (`cloudFiles` source): finds and loads only new files from cloud storage. | Ingesting landing-zone files reliably at any scale, with schema inference and evolution. |
| **ETL / ELT** | Extract, Transform, Load — get data, clean/reshape it, store it (ELT = load first, transform inside the platform). | Turning raw data into usable tables. |
| **Lakeflow Jobs** | Databricks' orchestrator (formerly Workflows): runs tasks on a schedule or trigger, in dependency order, with retries and alerts. | Automating production pipelines. |
<!-- terms:end -->

### Exam Overview

| | |
|---|---|
| Who it's for | Data engineers with ~**1 year** of hands-on experience building, optimizing, and maintaining production-grade data engineering solutions on Databricks |
| Questions | **60 scored** multiple-choice per the Oct 9, 2026 exam guide (the certification landing page has also stated 59 — check the live guide); unscored items may be included, not identified, extra time built in |
| Time | **120 minutes** |
| Format | Multiple choice (single best answer) |
| Passing score | Not published in the current guide; aim for **80%+** on this repo's mocks |
| Cost | **USD 200** + applicable taxes |
| Delivery | Online proctored or test center |
| Languages | English |
| Test aides | None allowed |
| Prerequisites | None required; the Associate is not mandatory but strongly recommended first |
| Valid for | **2 years** — recertify by taking the current live exam |
| Exam version covered | **New exam live October 9, 2026** (guide dated Oct 9, 2026; CertSafari "October 9 onwards") |
| Official guide | <https://www.databricks.com/learn/certification/data-engineer-professional> |

> The Professional exam **changed significantly on October 9, 2026** (new 9-section outline). Older
> dumps and blog posts describe the previous outline (Databricks Tooling / Data Processing / Data
> Modeling / Security & Governance / Monitoring & Logging / Testing & Deployment). This folder follows
> the **new** outline.

### What This Certification Actually Tests

Where the Associate asks *"which feature?"*, the Professional asks *"which feature, configured how,
under these production constraints — and what went wrong?"* Scenarios combine latency, cost,
correctness under late/out-of-order data, governance at scale, privacy law, and operability
(monitoring, repair, deployment). Typical stems: "minimize cost while meeting a 15-minute SLA",
"guarantee exactly-once after restarts", "events arrive out of order", "mask PII across all
tables centrally", "a job failed at task 4 of 9 — recover without re-running everything".

```mermaid
flowchart LR
    C1["latency vs cost"] --> A1["ST vs MV · triggered vs continuous · serverless perf mode"]
    C2["correctness"] --> A2["watermarks · checkpoints · AUTO CDC SEQUENCE BY · MERGE dedupe"]
    C3["scale & speed"] --> A3["liquid clustering · deletion vectors · query profile · disk cache"]
    C4["governance at scale"] --> A4["ABAC + governed tags · inheritance · system tables"]
    C5["privacy law"] --> A5["hash/token/generalize · DELETE→PURGE→VACUUM"]
    C6["operability"] --> A6["event logs · alerts · repair runs · bundles · tests"]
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

#### Figure 2 — Reference flow — streaming and change data capture (CDC)

![Spark Structured Streaming architecture on Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-streaming-cdc-05188366dc97a320f5318faacfaf0b1c.png)

*Source: [Databricks docs — lakehouse-architecture/reference#streaming-and-change-data-capture-cdc](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#streaming-and-change-data-capture-cdc)*

**How to read it, step by step**

1. **Left: message queues/streams** — Apache Kafka (or Amazon MSK) and Amazon Kinesis carry events (clicks, IoT readings) and database change events (CDC).
2. **Structured Streaming** (the streaming engine inside Spark, used by both notebooks and Lakeflow pipelines) reads the stream continuously or in micro-batches.
3. **CDC data** flows into **AUTO CDC** (formerly APPLY CHANGES) in a pipeline, which applies inserts/updates/deletes in the right order to a target table (SCD type 1 or 2).
4. **Delta tables in Unity Catalog** are the sink; they are immediately queryable by SQL/BI and can themselves be read as a stream by the next layer.

**What it means for you:** Streaming on Databricks is "the same tables, updated continuously". A Delta table can be both a streaming *sink* and a streaming *source*, which is how bronze → silver → gold stays incremental.

**Exam angle:** Professional §2–3: Kafka/Kinesis → Structured Streaming; ordered upserts from a change feed → AUTO CDC (`SEQUENCE BY`), SCD Type 2 → `STORED AS SCD TYPE 2`.

#### Figure 3 — Reference flow — machine learning and AI (traditional)

![Machine learning and AI reference architecture for Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-ai-8da92b8e6ce0f7e3f1cb2c0b18b66be2.png)

*Source: [Databricks docs — lakehouse-architecture/reference#machine-learning-and-ai-traditional](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#machine-learning-and-ai-traditional)*

**How to read it, step by step**

1. **Input:** the same curated (silver/gold) Delta tables data engineers produce.
2. **Feature engineering / Feature Store** turns columns into reusable model inputs (features) registered in Unity Catalog.
3. **Training** with ML libraries or **AutoML**; experiments tracked with **MLflow**; models registered in the **Unity Catalog model registry**.
4. **Serving:** batch scoring in jobs, or real-time **Model Serving** endpoints.

**What it means for you:** As a data engineer you are the *supplier* for this path: if your gold tables are late, wrong or ungoverned, every model built on them is too. Lineage in Unity Catalog connects your tables to the models that consume them.

**Exam angle:** Out of scope for deep ML questions, but useful context for §1 "what is the Data Intelligence Platform" and for lineage questions (models appear as lineage nodes).
<!-- visuals:end -->

### Sections & Weights

| # | Section | Weight | ≈ Questions (of 60) | Folder |
|---|---|---|---|---|
| 1 | Developing Code for Data Processing using Python and SQL | **23%** | 14 | [`domain-1-code-development-python-sql/`](domain-1-code-development-python-sql) |
| 2 | Data Ingestion & Acquisition | **12%** | 7 | [`domain-2-data-ingestion-and-acquisition/`](domain-2-data-ingestion-and-acquisition) |
| 3 | Data Manipulation | **12%** | 7 | [`domain-3-data-manipulation/`](domain-3-data-manipulation) |
| 4 | Monitoring and Alerting | **10%** | 6 | [`domain-4-monitoring-and-alerting/`](domain-4-monitoring-and-alerting) |
| 5 | Cost & Performance Optimization | **15%** | 9 | [`domain-5-cost-and-performance-optimization/`](domain-5-cost-and-performance-optimization) |
| 6 | Ensuring Data Security and Compliance | **8%** | 5 | [`domain-6-data-security-and-compliance/`](domain-6-data-security-and-compliance) |
| 7 | Data Governance | **5%** | 3 | [`domain-7-data-governance/`](domain-7-data-governance) |
| 8 | Debugging and Deploying | **10%** | 6 | [`domain-8-debugging-and-deploying/`](domain-8-debugging-and-deploying) |
| 9 | Data Modeling | **5%** | 3 | [`domain-9-data-modeling/`](domain-9-data-modeling) |

```mermaid
pie showData
    title Professional — section weights (%)
    "1 Code (Python & SQL)" : 23
    "2 Ingestion & Acquisition" : 12
    "3 Data Manipulation" : 12
    "4 Monitoring & Alerting" : 10
    "5 Cost & Performance" : 15
    "6 Security & Compliance" : 8
    "7 Governance" : 5
    "8 Debugging & Deploying" : 10
    "9 Data Modeling" : 5
```

### Full exam outline (objective → where it's taught)

#### Section 1: Developing Code for Data Processing using Python and SQL (23%)
- **1.1** Scalable Python project structure for Declarative Automation Bundles (modularity, CI/CD)
- **1.2** Troubleshoot dependency conflicts & install failures (PyPI, local wheels, source archives) across serverless, pipeline, bundle environments
- **1.3** UDFs in Pandas, Python, SQL incl. Unity Catalog functions under constraints
- **1.4** Production streaming pipelines with Lakeflow Pipelines and Auto Loader
- **1.5** Create & automate ETL with Lakeflow Jobs via UI, API, CLI
- **1.6** Streaming table vs materialized view (latency, cost, refresh)
- **1.7** CDC with AUTO CDC APIs incl. SCD Type 1 & 2
- **1.8** Spark Structured Streaming vs Spark Declarative Pipelines under operational constraints
- **1.9** Lakeflow Jobs control flow: If/Else, For Each
- **1.10** Compute & configuration: serverless, high-memory notebook tasks, performance mode, disabling retries/auto-optimization
- **1.11** Unit & integration tests: DataFrame comparison, schema assertions, `DataFrame.transform`, frameworks
- **1.12** Stateful streaming: watermarks, output modes, foreachBatch, checkpoints, exactly-once
→ [Domain 1](domain-1-code-development-python-sql/README.md)

#### Section 2: Data Ingestion & Acquisition (12%)
- **2.1** Ingest Delta, Parquet, JSON, Iceberg, CSV, Binary from Kafka/Kinesis/Pub/Sub and cloud storage
- **2.2** Incremental CDC pipelines in Lakeflow Pipelines with Delta or Iceberg targets
- **2.3** CDC ingestion from SQL Server, MySQL, PostgreSQL via Lakeflow Connect
- **2.4** OpenSharing (D2D, Databricks-to-Open) and Clean Rooms
- **2.5** Lakehouse Federation with UC permissions & connection credentials
→ [Domain 2](domain-2-data-ingestion-and-acquisition/README.md)

#### Section 3: Data Manipulation (12%)
- **3.1** Window functions, joins, aggregations at scale (Spark SQL & PySpark)
- **3.2** VARIANT, `parse_json`, `variant_get`
- **3.3** AI functions incl. `ai_query` for enrichment/classification in pipelines
- **3.4** Expectations to quarantine, drop, or fail
→ [Domain 3](domain-3-data-manipulation/README.md)

#### Section 4: Monitoring and Alerting (10%)
- **4.1** System tables (billing, compute, access, lakeflow)
- **4.2** REST API, CLI, SDK to monitor jobs & pipelines
- **4.3** Pipeline event logs
- **4.4** Lakehouse alerts (business metrics, data quality, anomalies, usage/cost, warehouse health, audit, AI agent quality, job branching)
- **4.5** Lakeflow Jobs UI & Jobs API
→ [Domain 4](domain-4-monitoring-and-alerting/README.md)

#### Section 5: Cost & Performance Optimization (15%)
- **5.1** Managed tables, Predictive Optimization, Liquid Clustering reduce maintenance
- **5.2** Deletion vectors vs Liquid Clustering vs `CLUSTER BY AUTO` by access pattern
- **5.3** Delta (disk) cache for repeated reads
- **5.4** Change Data Feed for incremental downstream processing
- **5.5** Query profile: data-skipping gaps, join strategies, shuffles
- **5.6** Liquid Clustering vs partitioning vs ZORDER
→ [Domain 5](domain-5-cost-and-performance-optimization/README.md)

#### Section 6: Ensuring Data Security and Compliance (8%)
- **6.1** Least-privilege ACLs (UC objects & workspace resources)
- **6.2** ABAC with governed tags for row filters & column masks at scale
- **6.3** Anonymization & pseudonymization (hashing, tokenization, suppression, generalization)
- **6.4** Compliant batch & streaming pipelines detecting and masking PII
- **6.5** Purging for retention/erasure (GDPR) with Delta & UC
→ [Domain 6](domain-6-data-security-and-compliance/README.md)

#### Section 7: Data Governance (5%)
- **7.1** Tags & comments for discoverability
- **7.2** Permission inheritance across catalogs, schemas, objects
→ [Domain 7](domain-7-data-governance/README.md)

#### Section 8: Debugging and Deploying (10%)
- **8.1** Diagnostics in Spark UI, cluster logs, system tables, query profiles
- **8.2** Repair failed runs; parameter overrides
- **8.3** Deploy with Declarative Automation Bundles
- **8.4** Git-based CI/CD with Git folders
→ [Domain 8](domain-8-debugging-and-deploying/README.md)

#### Section 9: Data Modeling (5%)
- **9.1** Delta/Iceberg layouts: partitions by grain, clustering by access, compaction
- **9.2** Dimensional models with materialized views & UC metric views
→ [Domain 9](domain-9-data-modeling/README.md)

### How the sections relate

```mermaid
flowchart TB
    D2["2 Ingest"] --> D1["1 Build pipelines<br/>(streaming, CDC, jobs, tests)"] --> D3["3 Manipulate<br/>(windows, VARIANT, AI, quality)"] --> D9["9 Model<br/>(layout, MVs, metric views)"]
    D5["5 Optimize<br/>(layout, cache, CDF, profile)"] -.-> D1 & D3 & D9
    D6["6 Security/compliance"] -.-> D2 & D3
    D7["7 Governance"] -.-> D6
    D4["4 Monitor & alert"] --> D8["8 Debug & deploy"] --> D1
```

### Recommended preparation (official)

- Instructor-led: **Advanced Data Engineering with Databricks**
- Self-paced (Databricks Academy): Advanced Techniques with Apache Spark Declarative Pipelines ·
  Databricks Data Privacy · Databricks Performance Optimization · Automated Deployment with
  Declarative Automation Bundles
- Hands-on: Databricks Free Edition + (ideally) a trial workspace for system tables, Lakeflow Connect,
  sharing, federation.
- Complete the **Associate** material first — Professional assumes all of it.

### Practice resources in this folder

| Resource | What | When |
|---|---|---|
| [`practice-questions/`](practice-questions/index.md) | 60 domain-split questions, answer + explanation under each | While studying each domain |
| [`exam-bank/`](exam-bank/README.md) | 3 study-mode banks × 60 Q (180), inline explanations of every option, diagrams | Drilling after all domains |
| [`practice-questions/full-exams/`](practice-questions/full-exams/index.md) | 2 timed, blind mock exams × 60 Q with separate answer keys | Final readiness (120 min each) |
| [`COMPLETE-STUDY-GUIDE.md`](COMPLETE-STUDY-GUIDE.md) | Everything for this cert in one file | Read-through & flip reference |
| [`topics-covered-in-this-exam.md`](topics-covered-in-this-exam.md) | Checklist of every feature/term by section | Gap check |

**Total: 360 practice questions** for this cert.

### Exam-day tactics

- 120 minutes / 60 questions = **2 minutes each**; long code stems — read the question line first.
- Underline the constraint words: *exactly-once*, *out of order*, *lowest cost*, *within N minutes*,
  *centrally*, *at scale*, *without reprocessing*, *physically delete*.
- Production answers favour: serverless & managed tables, declarative pipelines, AUTO CDC,
  liquid clustering, ABAC, bundles + service principals, repair runs, system tables.
- Watch for **renamed features** in distractors (DLT, APPLY CHANGES, Repos, DABs, Delta Sharing).


---

# Part 1 — Section 1: Developing Code for Data Processing using Python and SQL (23%)

## Section guide


The largest section (~14 questions) and the broadest: project structure, dependencies, UDFs,
streaming pipelines, Lakeflow Jobs automation and control flow, ST vs MV, AUTO CDC/SCD, Structured
Streaming vs declarative pipelines, compute settings, testing, and stateful streaming semantics.

In plain terms: **"Can you write, package, test, schedule, and run production pipelines that stay
correct under failures, late data, and changing requirements?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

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

### Why this section is shaped the way it is

Professional engineers are judged on what happens on day 300, not day 1: a restart after a crash,
an out-of-order CDC event, a dependency upgrade, a new country to onboard, a non-idempotent API call
that must not repeat. Each objective encodes one of those production realities. Wrong answers are
usually correct-looking code that breaks under one of them (no watermark → unbounded state;
`dropDuplicates` → wrong SCD row; shared checkpoint → corrupted progress; retries on a
non-idempotent task → duplicate side effects).

### Plain-English analogies

- **Bundle project structure** = a restaurant chain's standard kitchen layout — every branch
  (environment) identical except the sign outside (variables).
- **Dependency conflict** = two recipes demanding different brands of the same yeast in one oven.
- **Pandas UDF** = shipping pallets instead of single parcels between buildings.
- **Watermark** = "we wait 10 minutes for latecomers, then close the doors and clean up."
- **Checkpoint** = a bookmark plus the notes you need to resume reading.
- **AUTO CDC `SEQUENCE BY`** = sorting the shuffled transcript pages by line number before reading.
- **Repairable job with For Each** = a relay where only the runner who tripped re-runs their leg.

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Spark UI — physical plan with per-operator metrics

![Spark UI SQL plan visualization](https://spark.apache.org/docs/latest/img/webui-sql-dag.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. Boxes are operators (Scan, Filter, Exchange = shuffle, SortMergeJoin/BroadcastHashJoin, HashAggregate).
2. Each box shows rows output, time, data size, spill.
3. **Exchange** nodes are shuffles; **BroadcastExchange** means a small table was sent to every executor.

**What it means for you:** Read bottom-up: where do row counts explode (bad join) or stay high after a filter (no pruning)?

**Exam angle:** Professional §5: identify join strategy and pushed-down filters from the plan (`EXPLAIN` gives the same in text).

#### Figure 2 — Choosing an AI Function — task-specific vs ai_query

![Decision tree for task-specific AI functions and ai_query](https://docs.databricks.com/aws/en/assets/images/ai-function-decision-tree-bf7fdb678c63687921a43d6d73d59725.svg)

*Source: [Databricks docs — large-language-models/ai-functions](https://docs.databricks.com/aws/en/large-language-models/ai-functions)*

**How to read it, step by step**

1. Is your task a common one (classify, extract, summarize, translate, sentiment, mask, fix grammar)? → use the **task-specific function** (`ai_classify`, `ai_extract`, `ai_summarize`, `ai_translate`, `ai_analyze_sentiment`, `ai_mask`…).
2. Need a custom prompt, a specific model, or structured output? → **`ai_query`** with a model endpoint.
3. Both run in SQL/pipelines over whole tables (batch inference) on Databricks-hosted models.

**What it means for you:** LLMs become a SQL function you apply to a column, so enrichment (sentiment, categories, extracted fields) becomes just another pipeline step.

**Exam angle:** Associate §3 / Professional §3: enrich text columns in SQL with AI Functions; `ai_query` for custom prompts/models.

#### Figure 3 — Lakeflow Spark Declarative Pipelines — core concepts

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

### Objective map

| Obj | Topic | Primary docs |
|---|---|---|
| 1.1 | Bundle project structure | [`declarative-automation-bundles.md`](../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [`06-python…`](../../00-foundations/06-python-for-data-engineering.md) |
| 1.2 | Dependency troubleshooting | [`testing-and-dependencies.md`](../../01-databricks-fundamentals/devops/testing-and-dependencies.md) |
| 1.3 | UDFs (pandas, Python, SQL, UC) | [`udfs-and-functions.md`](../../01-databricks-fundamentals/spark/udfs-and-functions.md) |
| 1.4 | Streaming pipelines with Auto Loader | [`auto-loader.md`](../../01-databricks-fundamentals/ingestion/auto-loader.md) · [`lakeflow-declarative-pipelines.md`](../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) |
| 1.5, 1.9 | Jobs via UI/API/CLI; If/Else, For Each | [`lakeflow-jobs.md`](../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [`cli-sdk-rest-api.md`](../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md) |
| 1.6, 1.8 | ST vs MV; Structured Streaming vs SDP | [`lakeflow-declarative-pipelines.md`](../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) |
| 1.7 | AUTO CDC, SCD 1/2 | [`auto-cdc-and-scd.md`](../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) |
| 1.10 | Compute config | [`compute-options.md`](../../01-databricks-fundamentals/platform/compute-options.md) |
| 1.11 | Testing | [`testing-and-dependencies.md`](../../01-databricks-fundamentals/devops/testing-and-dependencies.md) |
| 1.12 | Stateful streaming | [`structured-streaming.md`](../../01-databricks-fundamentals/streaming/structured-streaming.md) |

### 1.1 — Scalable Python project structure for bundles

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

### 1.2 — Dependency conflicts & install failures

| Symptom | Likely cause | Fix |
|---|---|---|
| `pip ResolutionImpossible` | Two requirements need incompatible versions | Pin a compatible set; upgrade/downgrade one; constraints file |
| Import works in notebook, fails in job | Library installed notebook-scoped (`%pip`) but not in the job's environment | Declare in the task's **environment spec** / task libraries / bundle |
| Old version imported after `%pip install` | Python not restarted / runtime-preinstalled version shadows | `dbutils.library.restartPython()`; pin explicitly; match environment version |
| `Failed building wheel` for a `.tar.gz` | Source archive needs compilers/headers | Use a **prebuilt wheel**; build wheel in CI and deploy as artifact |
| `ModuleNotFoundError: mypkg` in pipeline | Pipeline environment lacks the wheel / wrong path | Add to pipeline `environment.dependencies`; check artifact path |
| Serverless: init script / cluster library ignored | Not supported on serverless | Use **environment** dependencies |
| Can't reach PyPI | Egress restricted | Private mirror / wheels in a UC volume |

### 1.3 — UDF selection under constraints

| Constraint | Choose |
|---|---|
| Fastest custom logic, expressible in SQL | **SQL UDF** (inlined) |
| Must be callable by analysts on SQL warehouses, governed, reusable | **UC function** (SQL or Python) + `GRANT EXECUTE` |
| Needs numpy/pandas/scikit-learn over many rows | **Pandas UDF** (Arrow, vectorized) |
| Load a model once, score many batches | **Iterator pandas UDF** |
| Per-group Python processing | **`applyInPandas`** |
| Tiny data, prototype | Python UDF |

### 1.4 — Production streaming with Lakeflow Pipelines & Auto Loader

```sql
CREATE OR REFRESH STREAMING TABLE bronze_events
AS SELECT *, _metadata.file_path AS src_file
FROM STREAM read_files('/Volumes/prod/raw/events/', format => 'json',
                       schemaEvolutionMode => 'addNewColumns', inferColumnTypes => true);
```

Production checklist: managed checkpoints/schema locations (pipelines), file events/notification mode
for scale, expectations, serverless + triggered schedule (or continuous for low latency), event-log
monitoring, `pipelines.reset.allowed=false` on bronze tables whose sources expire.

### 1.5 / 1.9 — Lakeflow Jobs via UI/API/CLI; If/Else and For Each

```mermaid
flowchart LR
    L["list_new_partitions<br/>(sets task value: ['2026-12-08','2026-12-09'])"] --> FE["For each date<br/>(concurrency 4)<br/>→ reprocess_day({{input}})"]
    FE --> C{"If/else:<br/>{{job.parameters.env}} == 'prod'"}
    C -->|true| P["refresh_dashboard"]
    C -->|false| N["skip"]
```

Automation: define in **bundles** (prod), or `databricks jobs create --json`, `POST /api/2.2/jobs/create`,
SDK `w.jobs.create(...)`; run with `run-now` + `job_parameters`.

### 1.6 — Streaming table vs materialized view

| Requirement | ST | MV |
|---|---|---|
| Append-only source, process each record once | ✅ | |
| Lowest latency/cost per new record | ✅ | |
| Result must reflect updates/deletes in sources | | ✅ |
| Joins with dimensions that change; aggregates must be correct | | ✅ |
| Incremental refresh | native | when possible (serverless) |
| AUTO CDC target | ✅ (required) | |

### 1.7 — AUTO CDC, SCD Type 1/2

Key clauses: `KEYS`, `SEQUENCE BY` (handles out-of-order), `APPLY AS DELETE WHEN`, `COLUMNS … EXCEPT`,
`STORED AS SCD TYPE 1|2`, `TRACK HISTORY ON`. SCD2 adds `__START_AT`/`__END_AT`; current row
`__END_AT IS NULL`. Snapshot sources → `AUTO CDC FROM SNAPSHOT`. Formerly `APPLY CHANGES INTO`.

### 1.8 — Structured Streaming vs Spark Declarative Pipelines

| Operational constraint | Pick |
|---|---|
| Many dependent tables, want managed checkpoints/retries/lineage/quality, SQL team | **SDP** |
| CDC to SCD2 with minimal code | **SDP (AUTO CDC)** |
| Custom per-batch logic / multiple arbitrary sinks / external API calls per batch | **Structured Streaming + foreachBatch** |
| Fine-grained control of state store, custom stateful operators (`transformWithState`) | **Structured Streaming** |
| Least operational overhead | **SDP** |

### 1.10 — Compute & configuration

- **Serverless** default; **performance-optimized** for tight SLAs, **standard** for cost.
- **High-memory** serverless option for memory-hungry notebook tasks (big pandas, ML libs).
- **Disable automatic retries / auto-optimization** for non-idempotent tasks on serverless (e.g. send
  emails, call payment API).
- Environment version & dependencies per task; job clusters shared across tasks on classic.

### 1.11 — Unit & integration tests

`assertDataFrameEqual` (order-insensitive by default, tolerances for floats), `assertSchemaEqual`,
`DataFrame.transform` for composable steps, pytest fixtures for SparkSession (Databricks Connect),
integration tests as a bundle job in staging.

### 1.12 — Stateful streaming semantics

| Concept | Rule |
|---|---|
| Watermark | Bounds state & lateness: `withWatermark("ts","10 minutes")` |
| Append mode + aggregation | Requires watermark; emits only finalized windows |
| Update mode to Delta | `foreachBatch` + `MERGE` |
| Complete mode | Full result each batch — small aggregates only |
| Exactly-once | Replayable source + checkpoint + idempotent sink (Delta / MERGE / `txnAppId`+`txnVersion`) |
| Checkpoint | One per query; changing stateful logic may require a new checkpoint |
| Dedupe | `dropDuplicatesWithinWatermark` to bound state |

### Worked scenarios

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

### Common traps

| Trap | Reality |
|---|---|
| `dropDuplicates` on a stream is free | Unbounded state without watermark |
| Two streams can share a checkpoint | Never — one per query |
| ST handles upstream updates/deletes | Append semantics — use MV or CDF |
| `APPLY CHANGES` is the exam's term | Now **AUTO CDC** |
| Init scripts install libs on serverless | Not supported — use environments |
| Retries are always good | Not for non-idempotent side effects |

### Must-know checklist

- [ ] Bundle project layout & wheel artifacts
- [ ] Six dependency failure patterns and fixes
- [ ] UDF type selection by constraint
- [ ] ST vs MV, SDP vs Structured Streaming decision tables
- [ ] AUTO CDC syntax and SCD2 columns
- [ ] Jobs control flow, API/CLI creation, task values
- [ ] Serverless performance mode, high memory, disabling retries
- [ ] assertDataFrameEqual / assertSchemaEqual / transform
- [ ] Watermarks, output modes, foreachBatch, checkpoints, exactly-once

Labs: [`labs.md`](domain-1-code-development-python-sql/labs.md) · Practice: [`../practice-questions/domain-1-questions.md`](practice-questions/domain-1-questions.md)


## Declarative Automation Bundles — `databricks.yml`, Resources, Targets, Variables & Overrides, Artifacts, Deploy/Run/Destroy

> **Appears in:** [Associate](../data-engineer-associate/README.md) Sections 5.2 (variables and overrides across dev/test/prod), 5.3 (deploy bundles to package/promote jobs, pipelines, assets), 5.4 (CLI validate/deploy) · [Professional](README.md) Sections 1.1 (project structure), 8.3 (deploy resources with bundles)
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
[Associate Domain 5 labs](../data-engineer-associate/domain-5-implementing-ci-cd/labs.md).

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


## Testing Data Pipelines & Managing Dependencies — pytest, assertDataFrameEqual, assertSchemaEqual, DataFrame.transform, Libraries, Wheels, Environments

> **Appears in:** [Professional](README.md) Sections 1.1 (scalable Python projects), 1.2 (troubleshoot dependency conflicts/install failures for PyPI, wheels, source archives across serverless, pipeline, bundle environments), 1.11 (unit and integration tests) · [Associate](../data-engineer-associate/README.md) Section 6.5 (library conflicts)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Unit test** | Small automated tests of individual functions. | Catch bugs before they reach production. |
| **DataFrame** | A table-like object in code (rows and named columns) that Spark processes in parallel. | The main way to transform data in Python/Scala; same engine as SQL. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Expectation** | A data-quality rule on a pipeline dataset (e.g. `id IS NOT NULL`) with an action: warn, drop row, or fail. | Catching bad data automatically and measuring quality every run. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
<!-- terms:end -->

### Definition

- **Testing** verifies transformation code produces expected outputs (unit tests on small in-memory
  DataFrames; integration tests on whole pipelines against test tables).
- **Dependency management** is controlling which external Python packages (PyPI, local wheels,
  source archives) and versions each compute environment installs — and resolving conflicts.

### Plain-English Analogy

Testing is a **taste-test of each recipe step** before the banquet. Dependency management is making
sure every kitchen uses the **same brand and version of each ingredient** — if one kitchen's
"baking powder v2" reacts differently with "flour v1", the cake fails.

### How It Works — testable code layout

```mermaid
flowchart LR
    subgraph Pkg["src/sales_lib (package → wheel)"]
        T1["transforms.py<br/>pure functions: DataFrame → DataFrame"]
        IO["io.py<br/>read/write (side effects)"]
    end
    subgraph Tests["tests/"]
        U["test_transforms.py<br/>small DataFrames + assertDataFrameEqual"]
        I["test_pipeline_integration.py<br/>runs job on staging catalog"]
    end
    NB["Notebook / pipeline / job task"] -->|import| T1
    U -->|import| T1
    CI["CI: pytest + bundle validate"] --> U
    CD["CD staging: bundle run integration_tests"] --> I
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

#### Figure 2 — Creating classic compute — the simple compute form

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

### Key Concepts

#### PySpark testing utilities (Spark 3.5+)

```python
import pytest
from pyspark.sql import SparkSession
from pyspark.testing import assertDataFrameEqual, assertSchemaEqual
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from sales_lib.transforms import add_net_amount

@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder.getOrCreate()      # Databricks Connect or local Spark

def test_add_net_amount(spark):
    src = spark.createDataFrame([("o1", 100.0, 10.0), ("o2", 50.0, None)],
                                "order_id string, amount double, discount double")
    actual = src.transform(add_net_amount)
    expected = spark.createDataFrame([("o1", 100.0, 10.0, 90.0), ("o2", 50.0, None, 50.0)],
                                     "order_id string, amount double, discount double, net double")
    assertDataFrameEqual(actual, expected)          # row order ignored by default; approx for floats via rtol/atol

def test_output_schema(spark):
    expected_schema = StructType([StructField("order_id", StringType()), StructField("net", DoubleType())])
    actual = spark.createDataFrame([("o1", 1.0)], expected_schema)
    assertSchemaEqual(actual.schema, expected_schema)
```

| Utility | Checks |
|---|---|
| `assertDataFrameEqual(actual, expected, checkRowOrder=False, rtol=, atol=)` | Same schema & rows; also accepts lists of Rows |
| `assertSchemaEqual(actual_schema, expected_schema)` | Same column names/types/nullability |
| `DataFrame.transform(f)` | Chains pure functions → each independently unit-testable |
| `chispa`, `pytest`, `nutter` (legacy) | Other frameworks |

#### Where tests run

| Where | How |
|---|---|
| Laptop / CI runner | `pytest` with **Databricks Connect** (runs Spark code on remote serverless/cluster) or local PySpark |
| Notebook | `%pip install pytest` then `pytest.main([...])` or `ipytest` |
| Job task | A test job in the bundle run in staging (integration) |

#### Unit vs integration tests (Professional 1.11)

| | Unit | Integration |
|---|---|---|
| Scope | One function | Pipeline/job end-to-end |
| Data | Tiny, hand-crafted | Realistic sample in staging catalog |
| Speed | Seconds | Minutes |
| Runs | Every PR (CI) | After deploy to staging |
| Asserts | Exact DataFrame equality, schema | Row counts, expectations, uniqueness, reconciliation |

#### Library sources and scopes (Professional 1.2)

| Source | Example |
|---|---|
| **PyPI** | `pandas==2.2.2` |
| **Local / workspace / volume wheel** | `/Volumes/main/libs/whl/sales_lib-1.4.0-py3-none-any.whl` |
| **Source archive** (`.tar.gz` sdist) | Requires build at install → can fail if build tools/compilers are missing |
| Requirements file | `requirements.txt` in workspace/volume |
| Maven/JAR | JVM libs (classic) |

| Environment | How dependencies are declared |
|---|---|
| Notebook (any compute) | `%pip install ...` (notebook-scoped; restarts Python) |
| Classic cluster | Cluster libraries (UI/API), init scripts |
| **Serverless notebook/job** | **Environment** panel/spec: environment version + dependencies list (PyPI, wheel paths, requirements) |
| **Pipelines (SDP)** | Pipeline environment dependencies (`environment: dependencies:` in settings/bundle) |
| **Bundle job tasks** | `environments:` with `environment_key` per task; `libraries: - whl: ...`; `artifacts` builds the wheel at deploy |

```yaml
# bundle: serverless job environment
resources:
  jobs:
    gold:
      environments:
        - environment_key: default
          spec:
            environment_version: "3"
            dependencies:
              - pandas==2.2.2
              - /Volumes/main/libs/whl/sales_lib-1.4.0-py3-none-any.whl
      tasks:
        - task_key: build
          environment_key: default
          spark_python_task: { python_file: ../src/build_gold.py }
```

#### Troubleshooting dependency failures

```mermaid
flowchart TD
    F["Task fails: ImportError / ModuleNotFoundError /<br/>pip ResolutionImpossible / build failed"] --> A{"Error type?"}
    A -->|"ResolutionImpossible / conflicting requirements"| C1["Two packages pin incompatible versions<br/>→ pin compatible set; upgrade one; use constraints file"]
    A -->|"Installed but wrong version used"| C2["Conflict with pre-installed runtime/environment lib<br/>→ pin explicitly; choose matching environment version/DBR;<br/>restart Python after %pip"]
    A -->|"Failed building wheel (sdist)"| C3["Source archive needs compiler/headers<br/>→ use pre-built wheel; build wheel in CI artifact"]
    A -->|"ModuleNotFoundError for own code"| C4["Package not installed in that environment / wrong path<br/>→ add wheel to task env; check bundle artifact path; sys.path for workspace files"]
    A -->|"Can't reach PyPI"| C5["Network egress blocked → private mirror / volume wheels"]
```

- Pin exact versions (`==`) for reproducibility; keep dev and prod environments identical.
- Library install status is visible in the cluster **Libraries** tab or task run output/logs.
- `%pip` installs must come **before** imports; Python restarts.

### Use Cases

- CI runs 200 unit tests via Databricks Connect in 2 minutes on every PR.
- Serverless job fails after a pandas upgrade conflicts with pyarrow → pin compatible versions.

### When NOT to

- Don't test only in production notebooks by eye.
- Don't install unpinned `latest` packages in prod.

### Why It's Important

- **Exam:** Professional 1.1, 1.2, 1.11 combine for a large share of the 23% Section 1.

### Hands-on Lab

Write two tests with `assertDataFrameEqual`/`assertSchemaEqual`, run them in a notebook with pytest,
then create a deliberate version conflict with `%pip install` and resolve it. See
[Professional Domain 1 labs](domain-1-code-development-python-sql/labs.md).

### Exam Tips

- Compare DataFrames ignoring order → `assertDataFrameEqual` (default `checkRowOrder=False`).
- Testable code = **pure functions + `DataFrame.transform`**, kept in modules, not notebooks.
- Serverless dependencies → **environment spec**, not cluster libraries/init scripts.
- sdist build failure → use a **prebuilt wheel**.

### Related Terms

[Bundles](../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Python foundations](../../00-foundations/06-python-for-data-engineering.md) ·
[Compute](../../01-databricks-fundamentals/platform/compute-options.md)


## UDFs — SQL UDFs, Unity Catalog Functions, Python UDFs, Pandas (Vectorized) UDFs, Batch Python UDFs

> **Appears in:** [Professional](README.md) Section 1.3 (develop UDFs in Pandas, Python, and SQL, including Unity Catalog functions, under given constraints) · [Associate](../data-engineer-associate/README.md) Section 7.3 (masks/filters are SQL UDFs)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **UDF** | User-defined function — your own function callable in SQL or DataFrames. | Custom logic Spark doesn't have built in (prefer built-ins when possible — they're faster). |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Privilege / GRANT** | A permission (e.g. `SELECT`, `MODIFY`, `USE CATALOG`) given to a user, group or service principal with `GRANT`. | Controls who can see or change which data. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **SQL warehouse** | Compute built specifically for SQL queries and BI dashboards. | Serving analysts and BI tools fast and cheaply, with automatic scaling for many users. |
| **Lineage** | An automatic record of which tables, columns, jobs and notebooks data flowed through. | Impact analysis, debugging bad data, compliance audits. |
| **Row filter / column mask** | Functions attached to a table that hide rows or mask column values depending on who is querying. | Fine-grained security (e.g. each region sees only its rows; only HR sees salaries). |
| **Photon** | Databricks' fast query engine written in C++ that runs SQL and DataFrame work. | Makes queries several times faster; usually lowers total cost even though its DBU rate is higher. |
| **DataFrame** | A table-like object in code (rows and named columns) that Spark processes in parallel. | The main way to transform data in Python/Scala; same engine as SQL. |
| **AI Functions** | SQL functions that call large language models (e.g. `ai_query`, `ai_classify`, `ai_summarize`). | Enriching text data inside pipelines and queries. |
<!-- terms:end -->

### Definition

A **user-defined function (UDF)** is custom logic you register and call like a built-in function.
Databricks supports **SQL UDFs**, **Python UDFs** (row-at-a-time), **pandas UDFs** (vectorized, on
batches via Apache Arrow), and registering them in **Unity Catalog** as governed, reusable
functions (`catalog.schema.function`) — including UC **Python** functions executed in a secure
sandbox.

### Plain-English Analogy

Built-in functions are the **power tools already wired into the factory line**. A SQL UDF is a
**new jig made from those same power tools** — still on the line, still fast. A Python UDF is
**shipping each part to a craftsman in another building and back** — flexible but slow. A pandas
UDF ships **pallets of parts** at once instead of single parts — much less transport overhead.

### Purpose

When built-in functions can't express logic (a proprietary scoring formula, a Python library call)
— or when you want a reusable, governed, shareable definition (a masking function used by many
tables).

### How It Works — the cost of crossing into Python

```mermaid
flowchart LR
    subgraph JVM["Engine (JVM / Photon)"]
        R[Rows in columnar batches]
    end
    subgraph Py["Python worker process"]
        U1["Python UDF:<br/>called once PER ROW"]
        U2["Pandas UDF:<br/>called once PER BATCH<br/>(pd.Series / pd.DataFrame)"]
    end
    R -->|"serialize row by row (slow)"| U1 --> R
    R -->|"Apache Arrow batches (fast)"| U2 --> R
    S["SQL UDF / built-ins:<br/>inlined into the plan,<br/>optimized, Photon-capable"] --- R
```

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Lineage for a Unity Catalog function (UDF)

![The Lineage tab for a UDF in Catalog Explorer](https://docs.databricks.com/aws/en/assets/images/udf-lineage-tab-2ce6d52961687a3d9029897bf0e8a050.png)

*Source: [Databricks docs — data-governance/unity-catalog/data-lineage](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)*

**How to read it, step by step**

1. Unity Catalog **functions** have their own Lineage tab.
2. It lists the tables/views that use the function and the queries, notebooks and jobs that call it.
3. Upstream: the tables the function reads (if any). Downstream: views/tables whose definitions call it.
4. Queries/notebooks/jobs list *who calls it* — the people to notify before a change.

**What it means for you:** Unity Catalog functions are governed objects like tables: they have owners, GRANTs (`EXECUTE`) and lineage. Before changing a shared function you can see every consumer — the same safety net tables get.

**Exam angle:** Associate §3 / Professional §1: UC functions are governed objects with lineage, unlike session-scoped Python UDFs.

#### Figure 2 — Choosing an AI Function — task-specific vs ai_query

![Decision tree for task-specific AI functions and ai_query](https://docs.databricks.com/aws/en/assets/images/ai-function-decision-tree-bf7fdb678c63687921a43d6d73d59725.svg)

*Source: [Databricks docs — large-language-models/ai-functions](https://docs.databricks.com/aws/en/large-language-models/ai-functions)*

**How to read it, step by step**

1. Is your task a common one (classify, extract, summarize, translate, sentiment, mask, fix grammar)? → use the **task-specific function** (`ai_classify`, `ai_extract`, `ai_summarize`, `ai_translate`, `ai_analyze_sentiment`, `ai_mask`…).
2. Need a custom prompt, a specific model, or structured output? → **`ai_query`** with a model endpoint.
3. Both run in SQL/pipelines over whole tables (batch inference) on Databricks-hosted models.

**What it means for you:** LLMs become a SQL function you apply to a column, so enrichment (sentiment, categories, extracted fields) becomes just another pipeline step.

**Exam angle:** Associate §3 / Professional §3: enrich text columns in SQL with AI Functions; `ai_query` for custom prompts/models.
<!-- visuals:end -->

### Key Concepts & Code

#### Preference order

**Built-in functions → SQL UDF → pandas UDF → Python UDF.** Each step right costs performance.

#### SQL UDF (and UC function)

```sql
CREATE OR REPLACE FUNCTION main.util.net_amount(gross DOUBLE, discount DOUBLE)
RETURNS DOUBLE
COMMENT 'Gross minus discount, floored at 0'
RETURN greatest(gross - coalesce(discount, 0), 0);

SELECT order_id, main.util.net_amount(amount, discount) FROM main.silver.orders;
GRANT EXECUTE ON FUNCTION main.util.net_amount TO `analysts`;
```

- Stored in UC → **governed** (EXECUTE privilege), discoverable, reusable across workspaces and
  SQL warehouses, shown in lineage.
- SQL UDFs are **inlined** into the query plan → optimized like built-ins.
- Table-valued SQL UDFs (`RETURNS TABLE(...)`) return rows.
- Row filters and column masks **are** SQL UDFs.

#### UC Python UDF (governed Python)

```sql
CREATE OR REPLACE FUNCTION main.util.normalize_phone(p STRING)
RETURNS STRING
LANGUAGE PYTHON
AS $$
import re
digits = re.sub(r'\D', '', p or '')
return '+63' + digits[-10:] if len(digits) >= 10 else None
$$;
```

Runs in an isolated sandbox; callable from SQL warehouses; governed like SQL UDFs. Can declare
dependencies (environment) in newer runtimes.

#### Python UDF (session-scoped, row-at-a-time)

```python
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

@udf(returnType=StringType())
def bucket(amount):
    return "high" if amount and amount > 1000 else "low"

df.withColumn("bucket", bucket("amount"))
spark.udf.register("bucket_sql", bucket)       # callable from SQL in this session only
```

#### Pandas UDF (vectorized)

```python
import pandas as pd
from pyspark.sql.functions import pandas_udf

@pandas_udf("double")
def fahrenheit_to_c(f: pd.Series) -> pd.Series:      # Series → Series (scalar)
    return (f - 32) * 5 / 9

df.withColumn("temp_c", fahrenheit_to_c("temp_f"))
```

Pandas UDF flavours (inferred from type hints):

| Hint | Kind | Use |
|---|---|---|
| `pd.Series -> pd.Series` | Scalar | Element-wise math, model scoring |
| `Iterator[pd.Series] -> Iterator[pd.Series]` | Scalar iterator | Expensive one-time setup per batch stream (load a model once) |
| `pd.Series -> scalar` | Grouped aggregate | Custom aggregation in `groupBy().agg()` |
| `groupBy(...).applyInPandas(func, schema)` | Grouped map | Per-group pandas logic (e.g., fit a model per store) |
| `mapInPandas(func, schema)` | Map over batches | Arbitrary batch → batch transforms |

#### Choosing under constraints (Professional 1.3)

| Constraint in the question | Choose |
|---|---|
| Must be usable by analysts in a **SQL warehouse**, governed, reusable | **UC SQL function** (or UC Python function) |
| Logic expressible in SQL; best performance | **SQL UDF** / built-ins |
| Needs a Python library (numpy/scikit-learn), large data | **Pandas UDF** |
| Needs per-group Python processing | **applyInPandas** |
| Load an expensive model once, then score | **Iterator pandas UDF** |
| Quick prototype, small data | Python UDF |
| Mask/filter data by group | SQL UDF attached as **column mask / row filter** |

### Use Cases

- `mask_email` UC function used in 300 table masks.
- Pandas UDF applying a pre-trained sklearn model to 500M rows.
- `applyInPandas` forecasting per store.

### When NOT to

- Don't write a UDF for something `pyspark.sql.functions` already does (`regexp_replace`,
  `date_trunc`, `sha2`, `transform`).
- Don't use session-registered Python UDFs for shared production logic → UC functions.

### Why It's Important

- **Exam:** Professional 1.3 asks you to pick the UDF type "under given constraints" (performance,
  governance, SQL access).

### Hands-on Lab

Implement the same "net amount" logic as a built-in expression, SQL UDF, Python UDF, and pandas UDF
on 50M rows; compare durations. See
[Professional Domain 1 labs](domain-1-code-development-python-sql/labs.md).

### Exam Tips

- Fastest custom logic → **SQL UDF**; Python needed → **pandas UDF** (Arrow, vectorized).
- Row-at-a-time Python UDFs are slowest; also block Photon for that operator.
- Governed, reusable across SQL warehouses/workspaces → **UC function** with `EXECUTE` grants.

### Related Terms

[DataFrame API](../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Row filters & masks](../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) ·
[AI functions](../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md)


## Lakeflow Spark Declarative Pipelines — Streaming Tables, Materialized Views, Views, Flows, Sinks, Modes, Event Log

> **Appears in:** [Associate](../data-engineer-associate/README.md) Sections 3.6 (gold objects: MVs, views, streaming tables), 3.7, 4.2 (pipeline task) · [Professional](README.md) Sections 1.4, 1.6 (ST vs MV), 1.7, 1.8 (Structured Streaming vs SDP), 3.4, 4.3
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
[Associate Domain 3 labs](../data-engineer-associate/domain-3-data-transformation-and-modeling/labs.md).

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


## AUTO CDC (formerly APPLY CHANGES) — CDC Processing, SCD Type 1 & Type 2, Out-of-Order Events, Snapshots

> **Appears in:** [Professional](README.md) Sections 1.7 (AUTO CDC APIs, SCD Type 1 and 2), 2.2 (incremental CDC with Delta or Iceberg targets) · [Associate](../data-engineer-associate/README.md) (awareness)
> *Formerly known as: `APPLY CHANGES INTO` / `dlt.apply_changes()`; now `AUTO CDC` / `dp.create_auto_cdc_flow()`.*

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **AUTO CDC / APPLY CHANGES** | Pipeline API that applies a CDC feed to a target table in the correct order (`SEQUENCE BY`). | Builds SCD Type 1 or Type 2 tables without hand-written MERGE logic. |
| **CDC** | Change data capture — capturing inserts, updates and deletes from a source as a stream of change events. | Keeping a copy in sync without reloading everything. |
| **SCD Type 1 / Type 2** | Slowly changing dimension: Type 1 overwrites old values; Type 2 keeps history with start/end dates per version. | Type 1 for "current state"; Type 2 when you must know what a value was at a past time. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Streaming table** | A Delta table fed by a stream; each run processes only new input rows. | Incremental ingestion (append-only or CDC) with exactly-once guarantees. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Managed table** | A table whose files Unity Catalog stores and manages; dropping it deletes the data. | Simplest option; gets predictive optimization and other automatic features. |
| **Change Data Feed (CDF)** | A Delta feature that records row-level inserts, updates and deletes for each table version. | Lets downstream jobs process only what changed instead of the whole table. |
| **Materialized view** | A table that stores the result of a query and is refreshed (incrementally when possible) as sources change. | Pre-computed joins/aggregates that stay correct, even after upstream updates or deletes. |
| **MERGE** | SQL upsert: update matching rows, insert new ones (and optionally delete) in one atomic command. | Applying changes or deduplicating into a target table. |
| **Lakeflow Connect** | Managed connectors that ingest from SaaS apps (Salesforce, Workday…) and databases (SQL Server, Postgres…). | No-code/low-code ingestion with incremental loads handled for you. |
<!-- terms:end -->

### Definition

**AUTO CDC** is a declarative pipeline API that applies a stream of change events (inserts,
updates, deletes) to a target **streaming table**, maintaining it as **SCD Type 1** (current state
only) or **SCD Type 2** (full history with validity ranges), correctly ordering events with a
**sequence** column — even when events arrive out of order.

### Plain-English Analogy

A **court stenographer's transcript** (CDC feed) arrives in scrambled pages. AUTO CDC re-sorts the
pages by line number (`SEQUENCE BY`), then either keeps only the **latest statement** per witness
(SCD1) or keeps **every statement with its time range** (SCD2).

### Purpose

Hand-writing CDC `MERGE` logic is error-prone: out-of-order events, duplicate events, deletes
arriving before inserts, SCD2 window maintenance, late updates for already-closed rows. AUTO CDC
encapsulates all of it.

### How It Works

```mermaid
flowchart LR
    SRC["CDC source stream<br/>(Lakeflow Connect, Kafka Debezium,<br/>CDF, files)"] --> F["AUTO CDC flow<br/>KEYS (id)<br/>SEQUENCE BY seq<br/>APPLY AS DELETE WHEN op='D'"]
    F -->|"SCD TYPE 1"| T1[(target: latest row per key)]
    F -->|"SCD TYPE 2"| T2[(target: history rows with<br/>__START_AT / __END_AT)]
```

Worked example — events for customer `C1` (arriving out of order):

| arrival | seq | op | segment |
|---|---|---|---|
| 1 | 1 | INSERT | Silver |
| 2 | 3 | UPDATE | Platinum |
| 3 | 2 | UPDATE | Gold |
| 4 | 4 | DELETE | — |

**SCD Type 1 result** (after all events): row deleted (seq 4 is last). Before the delete: segment =
**Platinum** (seq 3 wins even though seq 2 arrived later).

**SCD Type 2 result** (with `APPLY AS DELETE`): 

| id | segment | __START_AT | __END_AT |
|---|---|---|---|
| C1 | Silver | 1 | 2 |
| C1 | Gold | 2 | 3 |
| C1 | Platinum | 3 | 4 |

(The late seq-2 event is slotted into the correct place in history.)

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Reference flow — streaming and change data capture (CDC)

![Spark Structured Streaming architecture on Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-streaming-cdc-05188366dc97a320f5318faacfaf0b1c.png)

*Source: [Databricks docs — lakehouse-architecture/reference#streaming-and-change-data-capture-cdc](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#streaming-and-change-data-capture-cdc)*

**How to read it, step by step**

1. **Left: message queues/streams** — Apache Kafka (or Amazon MSK) and Amazon Kinesis carry events (clicks, IoT readings) and database change events (CDC).
2. **Structured Streaming** (the streaming engine inside Spark, used by both notebooks and Lakeflow pipelines) reads the stream continuously or in micro-batches.
3. **CDC data** flows into **AUTO CDC** (formerly APPLY CHANGES) in a pipeline, which applies inserts/updates/deletes in the right order to a target table (SCD type 1 or 2).
4. **Delta tables in Unity Catalog** are the sink; they are immediately queryable by SQL/BI and can themselves be read as a stream by the next layer.

**What it means for you:** Streaming on Databricks is "the same tables, updated continuously". A Delta table can be both a streaming *sink* and a streaming *source*, which is how bronze → silver → gold stays incremental.

**Exam angle:** Professional §2–3: Kafka/Kinesis → Structured Streaming; ordered upserts from a change feed → AUTO CDC (`SEQUENCE BY`), SCD Type 2 → `STORED AS SCD TYPE 2`.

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
<!-- visuals:end -->

### Code You Should Recognize

```sql
-- Target must be a streaming table
CREATE OR REFRESH STREAMING TABLE dim_customer;

CREATE FLOW customer_cdc AS AUTO CDC INTO dim_customer
FROM STREAM(bronze_customer_changes)
KEYS (customer_id)
APPLY AS DELETE WHEN operation = 'DELETE'
APPLY AS TRUNCATE WHEN operation = 'TRUNCATE'     -- SCD1 only
SEQUENCE BY change_seq                            -- or STRUCT(ts, seq) for tie-breaks
COLUMNS * EXCEPT (operation, change_seq, _rescued_data)
STORED AS SCD TYPE 2
TRACK HISTORY ON * EXCEPT (last_login_ts);        -- changes only to these cols don't create new versions
```

```python
from pyspark import pipelines as dp
from pyspark.sql.functions import col, expr

dp.create_streaming_table("dim_customer")

dp.create_auto_cdc_flow(
    target="dim_customer",
    source="bronze_customer_changes",
    keys=["customer_id"],
    sequence_by=col("change_seq"),
    apply_as_deletes=expr("operation = 'DELETE'"),
    except_column_list=["operation", "change_seq"],
    stored_as_scd_type=2,                 # or 1
    track_history_except_column_list=["last_login_ts"],
)
```

| Clause | Meaning |
|---|---|
| `KEYS` | Business key(s) identifying a row |
| `SEQUENCE BY` | Ordering column (timestamp/LSN); **must be sortable**; ties broken by struct of columns |
| `APPLY AS DELETE WHEN` | Condition marking delete events |
| `APPLY AS TRUNCATE WHEN` | Truncate events (SCD1 only) |
| `COLUMNS` / `EXCEPT` | Which source columns to keep |
| `STORED AS SCD TYPE 1 / 2` | Default 1 |
| `TRACK HISTORY ON` | SCD2: which column changes create new history rows |
| `IGNORE NULL UPDATES` | Updates with NULL keep existing values (partial updates) |

SCD2 targets get `__START_AT` and `__END_AT` columns (type of the sequence column); the current row
has `__END_AT IS NULL`.

#### Snapshot-based CDC (AUTO CDC FROM SNAPSHOT)

When the source gives **full snapshots** (daily dump of a table) rather than change events:

```python
dp.create_auto_cdc_from_snapshot_flow(
    target="dim_product",
    source="product_snapshots",           # or a function returning (df, version) for historical snapshots
    keys=["sku"],
    stored_as_scd_type=2)
```

The pipeline diffs consecutive snapshots to derive inserts/updates/deletes.

#### Tombstones & late deletes

Deletes are kept as tombstones for a period so late-arriving older events for a deleted key are
handled correctly: `pipelines.cdc.tombstoneGCThresholdInSeconds` (default ~2 days).

#### Delta or Iceberg targets (Professional 2.2)

AUTO CDC targets are streaming tables (Delta); for Iceberg consumers, enable Iceberg reads
(UniForm / Iceberg-compatible managed tables) so external Iceberg engines see the CDC result.

#### Reading downstream from an AUTO CDC target

The target has updates/deletes → downstream streaming reads need **CDF** (`readChangeFeed`) or use
a **materialized view** downstream. A plain `STREAM(dim_customer)` would fail on non-append
changes.

### AUTO CDC vs hand-written MERGE

| | AUTO CDC | MERGE in foreachBatch |
|---|---|---|
| Out-of-order handling | ✅ built-in via sequence | Manual |
| SCD2 history maintenance | ✅ built-in | Complex manual logic |
| Duplicate events in a batch | ✅ handled | Must dedupe or MERGE fails |
| Flexibility | Pipeline-bound | Any logic/sink |

### Use Cases

- Mirror Postgres `orders` (SCD1) from Lakeflow Connect.
- Customer dimension with history for point-in-time reporting (SCD2).
- Daily full snapshot from a legacy system → SCD2 via snapshot CDC.

### When NOT to

- Pure append-only events (clicks) → simple streaming table.
- Need custom side effects per change → foreachBatch.

### Why It's Important

- **Exam:** Professional 1.7 directly; expect choosing SCD type, reading `__START_AT/__END_AT`,
  sequence ordering, delete handling, and "formerly APPLY CHANGES".

### Hands-on Lab

Create a small change table with out-of-order sequence numbers and deletes; run AUTO CDC as SCD1 and
SCD2 in a pipeline; compare results. See
[Professional Domain 1 labs](domain-1-code-development-python-sql/labs.md).

### Exam Tips

- History needed → `STORED AS SCD TYPE 2`; current only → SCD TYPE 1 (default).
- Out-of-order events → `SEQUENCE BY` decides, not arrival order.
- Current SCD2 row → `__END_AT IS NULL`.
- Source provides full dumps, not changes → **AUTO CDC FROM SNAPSHOT**.
- Downstream streaming from a CDC target → use **CDF** or an MV.

### Related Terms

[Declarative pipelines](../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [Data modeling (SCD)](../../00-foundations/04-data-modeling.md) ·
[Lakeflow Connect CDC](../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Change Data Feed](../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md)


## Spark Structured Streaming on Databricks — Triggers, Output Modes, Checkpoints, Watermarks, Stateful Ops, foreachBatch, Joins

> **Appears in:** [Associate](../data-engineer-associate/README.md) Section 2.1 (streaming/incremental patterns) · [Professional](README.md) Sections 1.4, 1.8, **1.12** (watermarks, output modes, foreachBatch, checkpoints, exactly-once), 2.1 (Kafka/Kinesis/Pub/Sub)
> *Concepts first: [`../../00-foundations/08-batch-streaming-and-cdc.md`](../../00-foundations/08-batch-streaming-and-cdc.md).*

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
| **Output mode** | What a streaming query writes each batch: append (new rows), update (changed rows), complete (everything). | Must match the query type and sink. |
| **Checkpoint** | A folder where a stream records which data it has processed and its state. | Lets a stream restart exactly where it stopped, without duplicates or gaps. |
| **Watermark** | A moving cut-off (latest event time minus a delay) after which late data is ignored. | Bounds the memory streaming aggregations and joins need. |
| **State / stateful** | Information a stream must remember between batches (running counts, open windows, dedup keys). | Enables aggregations and joins on streams; must be bounded with watermarks. |
| **Kafka / Kinesis** | Message streaming services that carry real-time events. | Common streaming sources for Structured Streaming. |
| **DataFrame** | A table-like object in code (rows and named columns) that Spark processes in parallel. | The main way to transform data in Python/Scala; same engine as SQL. |
| **Idempotent** | Safe to run more than once with the same result (no duplicates). | Retries and re-runs don't corrupt data. |
| **MERGE** | SQL upsert: update matching rows, insert new ones (and optionally delete) in one atomic command. | Applying changes or deduplicating into a target table. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
<!-- terms:end -->

### Definition

**Structured Streaming** is Spark's stream-processing engine: you write the **same DataFrame/SQL
code** as batch, and Spark runs it **incrementally** over an unbounded input, treating the stream as
a table that grows forever. Progress and state are persisted in a **checkpoint** so the query can
restart with **exactly-once** results.

### Plain-English Analogy

A **conveyor-belt sushi bar's ledger**. Plates (records) keep arriving; the bookkeeper processes
them in small batches, updates totals, and writes a bookmark (checkpoint) after each batch. If the
bookkeeper faints, the replacement reads the bookmark and continues — no plate counted twice.

### How It Works

![Structured Streaming programming model: the data stream is treated as an unbounded input table; each trigger, new rows are appended to the input table and the query updates the result table](https://spark.apache.org/docs/latest/img/structured-streaming-stream-as-a-table.png)

*Source: [Spark Structured Streaming Programming Guide](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html). The picture says: every new record in the stream is like a new row appended to an ever-growing input table. Your query is defined on that table as if it were static; each **trigger**, Spark computes only what the new rows change, updates the **result table**, and writes the changed part to the sink according to the **output mode**.*

```mermaid
sequenceDiagram
    participant Src as Source (Kafka / Delta / Auto Loader)
    participant Q as Streaming query
    participant CK as Checkpoint (offsets + commits + state)
    participant Sink as Sink (Delta table)
    loop each trigger (micro-batch N)
        Q->>CK: read last committed offsets
        Q->>Src: fetch records after offsets (bounded by maxFiles/maxOffsets)
        Q->>CK: write offsets for batch N (write-ahead log)
        Q->>Q: process (stateful ops update state store)
        Q->>Sink: write batch N (idempotent per batch id)
        Q->>CK: write commit for batch N
    end
```

Exactly-once = **replayable source** (offsets) + **checkpoint WAL** + **idempotent sink** (Delta
records `txnAppId/txnVersion` per batch so a replayed batch isn't written twice).

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Programming model — input table → query → result table → sink, each trigger

![Structured Streaming programming model](https://spark.apache.org/docs/latest/img/structured-streaming-model.png)

*Source: [Apache Spark docs — getting-started.html](https://spark.apache.org/docs/latest/streaming/getting-started.html)*

**How to read it, step by step**

1. Time runs left → right in **triggers** (1, 2, 3…).
2. At each trigger, new rows enter the **input table**; the **query** updates the **result table**.
3. The **output mode** decides what is written to the sink: **append** (only new result rows), **update** (changed rows), **complete** (whole result).
4. A **checkpoint** location stores progress so a restarted query continues from the last processed offset.

**What it means for you:** Triggers + output modes are the two dials of every streaming write, and the checkpoint is what makes it fault-tolerant (exactly-once to Delta).

**Exam angle:** Associate §2 / Professional §2: `trigger(availableNow=True)` = process everything available then stop (incremental batch); append mode is required for most file/Delta sinks without aggregation.

#### Figure 2 — Worked example — running word counts across triggers

![Word count streaming example](https://spark.apache.org/docs/latest/img/structured-streaming-example-model.png)

*Source: [Apache Spark docs — getting-started.html](https://spark.apache.org/docs/latest/streaming/getting-started.html)*

**How to read it, step by step**

1. Each trigger's new lines are counted and **merged with the previous counts** (state).
2. In complete mode the full updated count table is output each time.
3. Trigger 1 counts "cat dog" → cat 1, dog 1; trigger 2 adds "dog owl" → dog 2, owl 1 (state carried over).

**What it means for you:** Aggregations need **state** carried between micro-batches, stored with the **checkpoint**. Changing the query in ways that alter the state schema can make the old checkpoint unusable.

**Exam angle:** Professional §2: stateful queries require a checkpoint; changing the query can invalidate it.

#### Figure 3 — Event-time windows — counts per 10-minute window sliding every 5 minutes

![Window operations](https://spark.apache.org/docs/latest/img/structured-streaming-window.png)

*Source: [Apache Spark docs — apis-on-dataframes-and-datasets.html](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)*

**How to read it, step by step**

1. Each event is assigned to every window its **event time** falls into (sliding windows overlap).
2. Counts are kept per window × key.
3. With 10-min windows sliding every 5 min, an event at 12:07 falls in both 12:00–12:10 and 12:05–12:15.
4. Result rows are keyed by (window, word).

**What it means for you:** Group by *when the event happened* (event time), not when it arrived (processing time) — so late-arriving events still count in the right window.

**Exam angle:** Professional §3: `window(col, '10 minutes', '5 minutes')`.

#### Figure 4 — Late data — an old event updates an old window

![Handling late data](https://spark.apache.org/docs/latest/img/structured-streaming-late-data.png)

*Source: [Apache Spark docs — apis-on-dataframes-and-datasets.html](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)*

**How to read it, step by step**

1. An event generated at 12:04 arrives at 12:11; Spark still updates the 12:00–12:10 window because it keeps that window's **state**.
2. Without limits the engine would keep every old window's state forever in case more late data arrives.
3. Watermarks (next figures) tell Spark when it may safely drop old state.

**What it means for you:** Late data handling is a trade-off: keep state longer (more correct, more memory) or drop it sooner (less memory, late events ignored).

**Exam angle:** Professional §3.

#### Figure 5 — Watermark in append mode

![Watermarking in append mode](https://spark.apache.org/docs/latest/img/structured-streaming-watermark-append-mode.png)

*Source: [Apache Spark docs — apis-on-dataframes-and-datasets.html](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)*

**How to read it, step by step**

1. A window's count is written **once**, only after the watermark passes the window's end (it can no longer change).
2. Each window appears in the output exactly once, with its final count.
3. Latency = window length + watermark delay, because Spark waits until late data can no longer change the result.

**What it means for you:** Append mode = final results only, at the cost of output latency — required for sinks that can't update rows (files, append-only Delta).

**Exam angle:** Professional §3: windowed aggregation to a Delta table in append mode requires a watermark.

#### Figure 6 — Tumbling vs sliding vs session windows

![Types of time windows](https://spark.apache.org/docs/latest/img/structured-streaming-time-window-types.jpg)

*Source: [Apache Spark docs — apis-on-dataframes-and-datasets.html](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)*

**How to read it, step by step**

1. **Tumbling:** fixed size, no overlap (each event in exactly one window).
2. **Sliding:** fixed size, overlapping (an event can be in several).
3. **Session:** dynamic size — a window stays open while events keep arriving within a gap.

**What it means for you:** Pick by question: hourly totals → tumbling; moving average → sliding; user visits → session.

**Exam angle:** Professional §3: `window()` vs `session_window()`.

#### Figure 7 — Spark UI — Structured Streaming query statistics

![Structured Streaming query statistics](https://spark.apache.org/docs/latest/img/webui-structured-streaming-detail.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. Charts: **input rate** (rows/s arriving), **process rate** (rows/s processed), **batch duration**, input rows per batch.
2. If input rate stays above process rate, the query **falls behind** (growing backlog).
3. **Batch duration** close to or above the trigger interval means each micro-batch takes longer than the time between batches — the stream will lag.
4. **State rows / memory** charts (for stateful queries) show whether state is bounded by a watermark or growing forever.

**What it means for you:** The health check for a stream: process rate must keep up with input rate, and state must stay bounded.

**Exam angle:** Professional §4: monitor streaming lag (also via `StreamingQueryListener` / pipeline event log).

#### Figure 8 — Reference flow — streaming and change data capture (CDC)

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

### Key Concepts & Code

#### Anatomy of a query

```python
from pyspark.sql import functions as F

q = (spark.readStream
       .table("main.bronze.events")                       # Delta source (append-only)
     .withWatermark("event_time", "10 minutes")
     .groupBy(F.window("event_time", "5 minutes"), "device_id")
     .agg(F.count("*").alias("n"), F.avg("temp").alias("avg_temp"))
     .writeStream
       .outputMode("append")                              # with watermark: emit finalized windows
       .option("checkpointLocation", "/Volumes/main/silver/_chk/device_5min")
       .trigger(processingTime="1 minute")
       .toTable("main.silver.device_5min"))
```

#### Triggers

| Trigger | Behaviour | Use |
|---|---|---|
| default (unspecified) | Next micro-batch as soon as previous finishes | Low latency |
| `processingTime="1 minute"` | Fixed interval micro-batches | Steady near-real-time |
| `availableNow=True` | Process all available data in batches, then **stop** | Scheduled incremental batch (cost-efficient) |
| `once=True` | (deprecated) single batch | Use availableNow |
| `continuous="1 second"` | Experimental continuous processing | Rare |
| **Real-time mode** (Databricks) | Sub-second latency for supported queries | Ultra-low-latency use cases |

#### Output modes

| Mode | Emits | Allowed with |
|---|---|---|
| **Append** (default) | Only new rows that will **never change** | Stateless queries; aggregations **only with a watermark** (emit window when finalized) |
| **Update** | Rows changed in this batch | Aggregations (state updates) — sink must support upserts (use `foreachBatch` + MERGE for Delta) |
| **Complete** | Entire result table every batch | Aggregations only; small results (state grows) |

#### Watermarks & late data

- `withWatermark("event_time", "10 minutes")`: watermark = max(event_time seen) − 10 min.
- Windows whose end < watermark are **finalized** (emitted in append mode) and their **state
  dropped**.
- Records older than the watermark are **dropped** (may be ignored).
- Longer threshold = more tolerance to lateness, **more state & latency**; shorter = less state,
  more dropped data.

![Windowed aggregation with watermark in update mode: late data within the threshold updates older windows; data older than the watermark is ignored](https://spark.apache.org/docs/latest/img/structured-streaming-watermark-update-mode.png)

*Source: [Spark Structured Streaming Programming Guide — Handling late data and watermarking](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html#handling-late-data-and-watermarking). Follow the dashed watermark line rising as event time advances: a late event that lands above the line updates its (older) window; one below the line is dropped because that window's state has been cleaned up.*

#### Windows

```python
F.window("event_time", "10 minutes")                       # tumbling
F.window("event_time", "10 minutes", "5 minutes")          # sliding (10-min windows every 5 min)
F.session_window("event_time", "30 minutes")               # session (gap-based)
```

#### Stateful operations

| Operation | State | Bound it with |
|---|---|---|
| Windowed aggregation | Per window × key | Watermark |
| `dropDuplicates(["id"])` streaming | All seen ids | `withWatermark` + `dropDuplicatesWithinWatermark(["id"])` or include event time in keys |
| Stream-stream join | Buffered rows from both sides | Watermarks on both + time-range join condition |
| `transformWithState` / `applyInPandasWithState` | Custom | Timeouts/TTL |

State lives in a **state store** (RocksDB recommended on Databricks:
`spark.sql.streaming.stateStore.providerClass` → RocksDB) inside the checkpoint.

#### Joins

| Join | Notes |
|---|---|
| **Stream–static** | Each micro-batch joins to the **latest version** of the static Delta table at that batch; no state; static table updates aren't retroactively applied to past results |
| **Stream–stream** | Needs watermarks + time constraints to bound state; inner/outer (outer needs watermark) |

#### foreachBatch (Professional 1.12)

Runs arbitrary **batch** code on each micro-batch DataFrame — the way to **MERGE/upsert** into Delta,
write to multiple sinks, or call non-streaming APIs.

```python
def upsert_to_gold(batch_df, batch_id):
    latest = (batch_df.withColumn("rn", F.row_number().over(
                 Window.partitionBy("id").orderBy(F.col("ts").desc()))).filter("rn = 1").drop("rn"))
    (DeltaTable.forName(spark, "main.gold.status").alias("t")
        .merge(latest.alias("s"), "t.id = s.id")
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())

(spark.readStream.option("readChangeFeed", "true").table("main.silver.status_events")
   .writeStream.foreachBatch(upsert_to_gold)
   .option("checkpointLocation", "/Volumes/main/gold/_chk/status")
   .trigger(availableNow=True).start())
```

Idempotency note: foreachBatch gives **at-least-once** for arbitrary sinks; make writes idempotent
(MERGE on keys, or Delta `txnAppId`/`txnVersion` options keyed by `batch_id`) for exactly-once.

#### Checkpoints — rules

- **One checkpoint per query**, never shared; store in a UC volume or cloud path.
- Deleting/changing the checkpoint = the query **starts over** (reprocess or skip data depending on
  starting position).
- Some query changes are incompatible with an existing checkpoint (changing aggregation keys,
  stateful ops, number of shuffle partitions for stateful queries) → new checkpoint/full refresh.
- Changing **filters/projections** of stateless queries is generally allowed.

#### Reading Delta tables as streams

| Option | Purpose |
|---|---|
| `readStream.table(t)` | Append-only source; fails on update/delete commits |
| `skipChangeCommits=true` | Ignore update/delete commits |
| `readChangeFeed=true` | Consume CDF (inserts/updates/deletes) |
| `startingVersion` / `startingTimestamp` | Where to begin |
| `maxFilesPerTrigger` / `maxBytesPerTrigger` | Rate limits |

#### Monitoring

`q.status`, `q.lastProgress`, `q.recentProgress` (inputRowsPerSecond vs processedRowsPerSecond,
batch duration, state rows), Spark UI **Structured Streaming** tab, `StreamingQueryListener`, and
for pipelines the event log. **Backlog growing** (input rate > processing rate) → scale or
optimize.

### Use Cases

- 5-minute device aggregations with 10-minute lateness tolerance.
- Kafka → bronze → silver with dedupe within watermark.
- CDF-driven gold upserts with foreachBatch.

### When NOT to

- Standard medallion with no custom sinks → declarative pipelines (less to manage).
- Huge `complete` mode results → state/memory blow-up.

### Why It's Important

- **Exam:** Professional 1.12 is a dense objective; Associate expects streaming vs batch vs
  incremental literacy.

### Hands-on Lab

Write a windowed aggregation with a watermark using `rate` source or files; try append vs update
output; kill and restart the query to observe checkpoint recovery. See
[Professional Domain 1 labs](domain-1-code-development-python-sql/labs.md).

### Exam Tips

- Aggregation + **append** mode requires a **watermark**.
- **Update** mode to Delta needs **foreachBatch + MERGE**.
- **Complete** mode rewrites full result — only for small aggregates.
- Exactly-once = checkpoint + replayable source + idempotent sink.
- `availableNow` = incremental batch then stop.
- Stream-static join uses the **current** static snapshot each batch.
- Each stream must have its **own checkpoint**.

### Related Terms

[Auto Loader](../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Declarative pipelines](../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) ·
[CDF](../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md) · [Lakeflow Connect message buses](../../01-databricks-fundamentals/ingestion/lakeflow-connect.md)


## Lakeflow Jobs — Tasks, Task Types, DAG Dependencies, Triggers, Control Flow (If/Else, For Each), Parameters, Retries, Repair Runs, Notifications, Monitoring

> **Appears in:** [Associate](../data-engineer-associate/README.md) **Section 4 (16%)** and 6.1–6.2 · [Professional](README.md) Sections 1.5 (UI/API/CLI), 1.9 (If/Else, For Each), 1.10, 4.2, 4.5, 8.2 (repairs, parameter overrides)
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
[Associate Domain 4 labs](../data-engineer-associate/domain-4-working-with-lakeflow-jobs/labs.md).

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


## Compute Options — Serverless, All-Purpose, Jobs Compute, SQL Warehouses, Pools, Photon, Access Modes, Cost

> **Appears in:** [Associate](../data-engineer-associate/README.md) Section 1.2 (characteristics, limitations, cost models; choose by workload), 6.5 (startup failures, OOM) · [Professional](README.md) Section 1.10 (serverless, performance mode, high-memory, disabling retries), 5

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
[Associate Domain 1 labs](../data-engineer-associate/domain-1-databricks-intelligence-platform/labs.md).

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


## Auto Loader (`cloudFiles`) — Incremental File Ingestion, Detection Modes, Schema Inference & Evolution, Rescued Data

> **Appears in:** [Associate](../data-engineer-associate/README.md) Sections 2.3 (Auto Loader in batch modes with schema enforcement/evolution), 2.6 (choose ingestion method) · [Professional](README.md) Sections 1.4 (production streaming with Lakeflow Pipelines and Auto Loader), 2.1 (many formats from cloud storage)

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
appears). See [Associate Domain 2 labs](../data-engineer-associate/domain-2-data-ingestion-and-loading/labs.md).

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


---

# Part 2 — Section 2: Data Ingestion & Acquisition (12%)

## Section guide


~7 questions. It asks: **"Can you acquire data from any source — files of any format, message
buses, operational databases via CDC, other organizations via sharing, and external databases via
federation — with the right incremental, governed mechanism?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **CDC** | Change data capture — capturing inserts, updates and deletes from a source as a stream of change events. | Keeping a copy in sync without reloading everything. |
| **Federation** | Querying data that lives in another system (Postgres, Snowflake, Glue) through Unity Catalog without copying it. | Quick access and governance over external data, no pipeline needed. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Checkpoint** | A folder where a stream records which data it has processed and its state. | Lets a stream restart exactly where it stopped, without duplicates or gaps. |
| **OpenSharing (Delta Sharing)** | An open protocol for sharing live tables with other organizations without copying them. | Partners read current data directly; you can revoke access any time. |
| **Clean room** | A secure space where organizations run approved analysis on combined data without seeing each other's raw rows. | Privacy-safe collaboration (e.g. ad measurement). |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **Parquet** | A columnar file format (stores data column by column, compressed). | Fast analytics — queries read only the columns they need. Delta tables are made of Parquet files. |
| **Auto Loader** | Databricks' incremental file ingester (`cloudFiles` source): finds and loads only new files from cloud storage. | Ingesting landing-zone files reliably at any scale, with schema inference and evolution. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Change Data Feed (CDF)** | A Delta feature that records row-level inserts, updates and deletes for each table version. | Lets downstream jobs process only what changed instead of the whole table. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Kafka / Kinesis** | Message streaming services that carry real-time events. | Common streaming sources for Structured Streaming. |
| **Secret** | A securely stored value (password, token) read in code with `dbutils.secrets.get`. | Keeps credentials out of code and logs. |
<!-- terms:end -->

### Why this section is shaped the way it is

At Professional level ingestion is about **acquisition strategy**: copy vs share vs federate;
snapshot vs CDC; Delta vs Iceberg targets; per-source prerequisites (binlog, logical replication,
CDC tables); and governance of credentials. Distractors are usually workable-but-wrong strategies:
JDBC full reloads instead of CDC, copying data a partner could share live, federating a source that
needs heavy repeated analytics.

### Plain-English analogies

- **Message bus** = a conveyor belt that keeps moving whether you're watching or not — you track your
  position (offsets) in a notebook (checkpoint).
- **CDC connector** = reading the bank's transaction journal instead of re-counting the vault.
- **OpenSharing** = giving a partner a live window, not photocopies. **D2D** = window between two
  Databricks houses; **D2O** = window anyone can look through with a key.
- **Federation** = a universal remote for other people's TVs. **Clean room** = a sealed kitchen.

Docs: [`lakeflow-connect.md`](../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) ·
[`auto-loader.md`](../../01-databricks-fundamentals/ingestion/auto-loader.md) ·
[`structured-streaming.md`](../../01-databricks-fundamentals/streaming/structured-streaming.md) ·
[`auto-cdc-and-scd.md`](../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) ·
[`change-data-feed-and-uniform.md`](../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md) ·
[`sharing-federation-and-clean-rooms.md`](../../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md)

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Reference flow — streaming and change data capture (CDC)

![Spark Structured Streaming architecture on Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-streaming-cdc-05188366dc97a320f5318faacfaf0b1c.png)

*Source: [Databricks docs — lakehouse-architecture/reference#streaming-and-change-data-capture-cdc](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#streaming-and-change-data-capture-cdc)*

**How to read it, step by step**

1. **Left: message queues/streams** — Apache Kafka (or Amazon MSK) and Amazon Kinesis carry events (clicks, IoT readings) and database change events (CDC).
2. **Structured Streaming** (the streaming engine inside Spark, used by both notebooks and Lakeflow pipelines) reads the stream continuously or in micro-batches.
3. **CDC data** flows into **AUTO CDC** (formerly APPLY CHANGES) in a pipeline, which applies inserts/updates/deletes in the right order to a target table (SCD type 1 or 2).
4. **Delta tables in Unity Catalog** are the sink; they are immediately queryable by SQL/BI and can themselves be read as a stream by the next layer.

**What it means for you:** Streaming on Databricks is "the same tables, updated continuously". A Delta table can be both a streaming *sink* and a streaming *source*, which is how bronze → silver → gold stays incremental.

**Exam angle:** Professional §2–3: Kafka/Kinesis → Structured Streaming; ordered upserts from a change feed → AUTO CDC (`SEQUENCE BY`), SCD Type 2 → `STORED AS SCD TYPE 2`.

#### Figure 2 — Lakeflow Connect — how a database connector runs (gateway + pipeline)

![Pipeline orchestration diagram for database connectors](https://docs.databricks.com/aws/en/assets/images/database-connector-orchestration-d6d9fba6b1a6b61da413e0d800334d40.png)

*Source: [Databricks docs — ingestion/lakeflow-connect](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/)*

**How to read it, step by step**

1. An **ingestion gateway** runs **continuously** as its own task on classic compute near the database; it reads the change log (CDC) and snapshots.
2. It stages changes in a Unity Catalog **volume**.
3. A separate **ingestion pipeline** (scheduled, serverless) applies the staged changes to destination **streaming tables**.

**What it means for you:** Two parts because the database must be read continuously (so no changes are lost from its log) while applying changes can be batched to save cost.

**Exam angle:** Associate §2 / Professional §2: database connectors need a **gateway** (always-on) + **ingestion pipeline**; the source must have CDC/change tracking enabled.

#### Figure 3 — Programming model — input table → query → result table → sink, each trigger

![Structured Streaming programming model](https://spark.apache.org/docs/latest/img/structured-streaming-model.png)

*Source: [Apache Spark docs — getting-started.html](https://spark.apache.org/docs/latest/streaming/getting-started.html)*

**How to read it, step by step**

1. Time runs left → right in **triggers** (1, 2, 3…).
2. At each trigger, new rows enter the **input table**; the **query** updates the **result table**.
3. The **output mode** decides what is written to the sink: **append** (only new result rows), **update** (changed rows), **complete** (whole result).
4. A **checkpoint** location stores progress so a restarted query continues from the last processed offset.

**What it means for you:** Triggers + output modes are the two dials of every streaming write, and the checkpoint is what makes it fault-tolerant (exactly-once to Delta).

**Exam angle:** Associate §2 / Professional §2: `trigger(availableNow=True)` = process everything available then stop (incremental batch); append mode is required for most file/Delta sinks without aggregation.
<!-- visuals:end -->

### 2.1 — Many formats, message buses, cloud storage

| Source | Mechanism | Notes |
|---|---|---|
| Files: JSON/CSV/Parquet/Avro/ORC/XML/text/**binaryFile** | Auto Loader (`cloudFiles.format`) / `read_files` | Binary → `path, modificationTime, length, content` |
| Delta tables | `readStream.table()` / CDF (`readChangeFeed`) | Updates/deletes need CDF or `skipChangeCommits` |
| **Iceberg** tables | UC managed/foreign Iceberg; read like tables | Federation of Iceberg catalogs |
| **Kafka** | `format("kafka")`, `subscribe`, `startingOffsets` | `value` binary → cast + `from_json`/Avro |
| **Kinesis** | `format("kinesis")`, `streamName`, `initialPosition` | `data` binary |
| **Pub/Sub** | `format("pubsub")`, subscription/topic/project | Credentials via secrets/service credentials |
| Event Hubs | Kafka-compatible endpoint | — |

```mermaid
flowchart LR
    K[[Kafka topic]] -->|"offsets in checkpoint"| B1[("bronze_kafka<br/>key, value (binary), topic,<br/>partition, offset, timestamp")]
    B1 -->|"from_json(CAST(value AS STRING), schema)"| S1[(silver_events)]
    F[[S3: *.parquet, *.json, *.pdf]] -->|"Auto Loader per format"| B2[(bronze tables)]
```

### 2.2 — Incremental CDC pipelines with Delta or Iceberg targets

```mermaid
flowchart LR
    CDCsrc["CDC feed:<br/>Lakeflow Connect staging /<br/>Debezium on Kafka /<br/>Delta CDF"] --> AC["AUTO CDC flow<br/>KEYS · SEQUENCE BY ·<br/>APPLY AS DELETE"]
    AC --> T[("target streaming table<br/>SCD1 or SCD2")]
    T -->|"UniForm / Iceberg-compatible"| ICE["Iceberg readers<br/>(Snowflake, Trino, …)"]
```

- Debezium-style envelopes: extract `op` (`c`,`u`,`d`), `after` fields, `ts_ms`/LSN as sequence.
- Delta CDF from an upstream table: `_change_type`, `_commit_version` as sequence.
- Iceberg consumers: enable UniForm/Iceberg compatibility on targets or use managed Iceberg tables.

### 2.3 — CDC from SQL Server, MySQL, PostgreSQL via Lakeflow Connect

| Database | Prerequisite on source | Connector components |
|---|---|---|
| **SQL Server** | Enable **CDC** (or **change tracking**) on database & tables | UC **connection** → **ingestion gateway** (continuous extraction, staging volume) → **ingestion pipeline** (applies to streaming tables on schedule) |
| **MySQL** | **binlog** on, `binlog_format=ROW`, `binlog_row_image=FULL`, retention long enough | same |
| **PostgreSQL** | `wal_level=logical`, **publication** + **replication slot**, REPLICA IDENTITY (FULL for some tables) | same |

Design points: gateway runs continuously near the source network; pipeline frequency sets freshness
vs cost; targets SCD1 (default) or SCD2 history; schema changes propagate; initial snapshot then
incremental; binlog/WAL retention must exceed gateway downtime or a full re-snapshot is needed.

### 2.4 — OpenSharing (D2D & Databricks-to-Open) and Clean Rooms

| Need | Choose |
|---|---|
| Recipient on Databricks; share tables, views, volumes, notebooks, models | **D2D** (recipient metastore ID → catalog from share) |
| Recipient uses pandas/Power BI/Tableau/Spark/Iceberg client, not Databricks | **D2O** (bearer token credential file or OIDC federation) |
| Recipient wants to stream / read CDF of shared table | Share `WITH HISTORY` |
| Share only one region's rows | Partition filter on share / share a view |
| Joint analysis without exposing raw data | **Clean Room** (approved notebooks, output tables) |

### 2.5 — Lakehouse Federation with governance

- `CREATE CONNECTION` (type, host, credentials via `secret()`), `CREATE FOREIGN CATALOG … USING
  CONNECTION`; grant `USE CATALOG/USE SCHEMA/SELECT` on the foreign catalog; restrict `USE CONNECTION`.
- Credentials live at the **connection level** — users never see them; queries push down filters.
- Lineage & audit apply. Use for ad hoc/POC/low-volume or migration; ingest for heavy production.

### Worked scenarios

1. **Orders in MySQL must be mirrored with deletes every 15 minutes, minimal ops.** → Lakeflow Connect
   managed MySQL connector (binlog ROW), pipeline scheduled every 15 min, SCD1 target.
2. **Postgres connector fails after a 3-day gateway outage: "requested WAL segment removed".** → WAL
   retention shorter than outage → full re-snapshot; increase retention / slot monitoring.
3. **Partner on Snowflake needs live read access to a Delta table.** → **D2O** (or Iceberg via
   UniForm/IRC) — not CSV exports.
4. **Subsidiary on Databricks needs tables + a notebook + a model.** → **D2D**.
5. **Recipient must incrementally stream changes from your shared table.** → share **WITH HISTORY**.
6. **Analysts occasionally need to join a SQL Server reference table, governed, no pipeline.** →
   **Lakehouse Federation** foreign catalog.
7. **Kafka JSON payloads appear as binary.** → `CAST(value AS STRING)` + `from_json`.
8. **Debezium events must produce an SCD2 dimension, events may be out of order.** → AUTO CDC SCD2,
   `SEQUENCE BY` source LSN/`ts_ms`, `APPLY AS DELETE WHEN op = 'd'`.

### Common traps

| Trap | Reality |
|---|---|
| D2O can share notebooks/volumes | D2O is tables (and Iceberg via IRC); notebooks/volumes/models are D2D |
| Federation = copy | Queries data **in place** |
| CDC from Postgres needs only a JDBC user | Needs logical replication slot + publication |
| Streaming a shared table always works | Provider must share **WITH HISTORY** |

### Must-know checklist

- [ ] Reader options for Kafka/Kinesis/Pub/Sub, binary formats
- [ ] DB CDC prerequisites per engine; gateway vs pipeline roles
- [ ] AUTO CDC from Debezium/CDF feeds; Iceberg consumers
- [ ] D2D vs D2O; WITH HISTORY; partition filters; Clean Rooms
- [ ] Federation objects and grants

Labs: [`labs.md`](domain-2-data-ingestion-and-acquisition/labs.md) · Practice: [`../practice-questions/domain-2-questions.md`](practice-questions/domain-2-questions.md)


## Lakeflow Connect — Managed & Standard Connectors, Database CDC (SQL Server, MySQL, PostgreSQL), SaaS, JDBC/REST, Message Buses

> **Appears in:** [Associate](../data-engineer-associate/README.md) Sections 2.1, 2.4, 2.5, 2.6, 2.7 · [Professional](README.md) Sections 2.1 (Kafka/Kinesis/Pub/Sub), 2.3 (CDC from SQL Server, MySQL, PostgreSQL)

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
[Associate Domain 2 labs](../data-engineer-associate/domain-2-data-ingestion-and-loading/labs.md).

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


## Change Data Feed (CDF), UniForm & Apache Iceberg on Databricks

> **Appears in:** [Professional](README.md) Sections 5.4 (Change Data Feed), 2.1–2.2 (Iceberg sources/targets), 9.1 (Delta/Iceberg layouts) · [Associate](../data-engineer-associate/README.md) (awareness)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Change Data Feed (CDF)** | A Delta feature that records row-level inserts, updates and deletes for each table version. | Lets downstream jobs process only what changed instead of the whole table. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Parquet** | A columnar file format (stores data column by column, compressed). | Fast analytics — queries read only the columns they need. Delta tables are made of Parquet files. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **CDC** | Change data capture — capturing inserts, updates and deletes from a source as a stream of change events. | Keeping a copy in sync without reloading everything. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **AUTO CDC / APPLY CHANGES** | Pipeline API that applies a CDC feed to a target table in the correct order (`SEQUENCE BY`). | Builds SCD Type 1 or Type 2 tables without hand-written MERGE logic. |
| **MERGE** | SQL upsert: update matching rows, insert new ones (and optionally delete) in one atomic command. | Applying changes or deduplicating into a target table. |
| **Audit log** | Records of who did what and when (`system.access.audit`). | Security investigations and compliance. |
| **System tables** | Read-only tables in the `system` catalog with Databricks' own operational data: billing, audit, lineage, job runs, queries. | Cost analysis, monitoring and auditing with plain SQL. |
<!-- terms:end -->

### Definition

- **Change Data Feed (CDF)** makes a Delta table record **row-level changes** — inserts, updates
  (pre- and post-image), and deletes — per commit, so downstream jobs can read *only what
  changed* instead of the whole table.
- **UniForm** (Universal Format) writes **Apache Iceberg** (and historically Hudi) metadata
  alongside a Delta table's log, so Iceberg clients can read the same Parquet files.
- **Managed Iceberg tables** are Iceberg-format tables managed by Unity Catalog; **foreign Iceberg
  tables** are registered from other catalogs.

### Plain-English Analogy

CDF is a **"changes since last time" report** your bank prints instead of a full statement — you
reconcile only the new lines. UniForm is a **bilingual label** on the same box: Delta readers read
the English label, Iceberg readers read the French one, but there's one box of contents.

### Purpose

- Without CDF, propagating changes from silver to gold means re-reading full tables or comparing
  snapshots. CDF gives an efficient, ordered change stream — the Delta-native form of CDC.
- Without UniForm, sharing with Iceberg-based engines (Snowflake, Trino, BigQuery, Athena) means
  copying data.

### How It Works — CDF

```mermaid
sequenceDiagram
    participant W as Writers
    participant T as silver.customers (CDF on)
    participant R as Downstream job
    W->>T: v5 INSERT id=1 (Ana, PH)
    W->>T: v6 UPDATE id=1 country=SG
    W->>T: v7 DELETE id=1
    R->>T: table_changes('silver.customers', 5)
    T-->>R: id=1 insert @v5
    T-->>R: id=1 update_preimage (PH) @v6
    T-->>R: id=1 update_postimage (SG) @v6
    T-->>R: id=1 delete @v7
```

Each change row carries metadata columns:

| Column | Values |
|---|---|
| `_change_type` | `insert`, `update_preimage`, `update_postimage`, `delete` |
| `_commit_version` | Delta version of the change |
| `_commit_timestamp` | Commit time |

```sql
ALTER TABLE silver.customers SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
-- or for all new tables in a session: SET spark.databricks.delta.properties.defaults.enableChangeDataFeed = true;

-- Batch read of changes between versions (or timestamps)
SELECT * FROM table_changes('silver.customers', 5, 10);
SELECT * FROM table_changes('silver.customers', '2026-12-01');
```

```python
# Streaming read of changes (incremental downstream processing)
changes = (spark.readStream
    .option("readChangeFeed", "true")
    .option("startingVersion", 5)          # optional
    .table("silver.customers"))
```

Important properties:

- CDF records changes **only from when it was enabled** forward.
- Change data is stored in `_change_data/` files (for updates/deletes) and is subject to
  **`VACUUM` retention** like other files.
- Overhead is small: inserts and full-file deletes reuse data files; only updates/MERGEs write
  extra change files.

#### CDF vs streaming a Delta table without CDF

| Reading pattern | Sees inserts | Sees updates/deletes |
|---|---|---|
| `spark.readStream.table(t)` (no CDF) | ✅ appends | ❌ fails on updates/deletes unless `skipChangeCommits` (then ignores them) |
| `readStream` with `readChangeFeed` | ✅ | ✅ as change rows |

So: **append-only source → plain stream; source with updates/deletes → CDF** (or declarative
pipelines' AUTO CDC from the change feed).

#### A typical CDF downstream pattern

```mermaid
flowchart LR
    S[(silver.orders<br/>CDF enabled)] -->|"readChangeFeed<br/>since last checkpoint"| FB["foreachBatch:<br/>dedupe latest per key<br/>MERGE into gold"]
    FB --> G[(gold.order_status)]
```

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Reference flow — streaming and change data capture (CDC)

![Spark Structured Streaming architecture on Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-streaming-cdc-05188366dc97a320f5318faacfaf0b1c.png)

*Source: [Databricks docs — lakehouse-architecture/reference#streaming-and-change-data-capture-cdc](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#streaming-and-change-data-capture-cdc)*

**How to read it, step by step**

1. **Left: message queues/streams** — Apache Kafka (or Amazon MSK) and Amazon Kinesis carry events (clicks, IoT readings) and database change events (CDC).
2. **Structured Streaming** (the streaming engine inside Spark, used by both notebooks and Lakeflow pipelines) reads the stream continuously or in micro-batches.
3. **CDC data** flows into **AUTO CDC** (formerly APPLY CHANGES) in a pipeline, which applies inserts/updates/deletes in the right order to a target table (SCD type 1 or 2).
4. **Delta tables in Unity Catalog** are the sink; they are immediately queryable by SQL/BI and can themselves be read as a stream by the next layer.

**What it means for you:** Streaming on Databricks is "the same tables, updated continuously". A Delta table can be both a streaming *sink* and a streaming *source*, which is how bronze → silver → gold stays incremental.

**Exam angle:** Professional §2–3: Kafka/Kinesis → Structured Streaming; ordered upserts from a change feed → AUTO CDC (`SEQUENCE BY`), SCD Type 2 → `STORED AS SCD TYPE 2`.

#### Figure 2 — Recommended: delete in source and target, read with skipChangeCommits

![Record deletion method that uses skipChangeCommits](https://docs.databricks.com/aws/en/assets/images/gdpr-get-started-streaming-update-76972933f9b61e77e8c1ce96c8974caf.png)

*Source: [Databricks docs — security/privacy/gdpr-delta](https://docs.databricks.com/aws/en/security/privacy/gdpr-delta)*

**How to read it, step by step**

1. Delete the user's rows from the **source** table and from the **streaming target** table directly.
2. Set `skipChangeCommits = true` on the streaming read so the stream ignores commits that only update/delete existing rows.
3. Order matters: delete downstream copies too, otherwise the target still holds the person's data.
4. After deleting, run **VACUUM** on each table so the old data files containing the rows are physically removed.

**What it means for you:** The stream keeps running uninterrupted; deletes are applied explicitly on both sides — the recommended approach when you can't afford to reprocess everything.

**Exam angle:** Professional §6: **skipChangeCommits** ignores non-append commits in a streaming source.

#### Figure 3 — The Data Intelligence Platform — layers at a glance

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
<!-- visuals:end -->

### How It Works — UniForm & Iceberg

```mermaid
flowchart TB
    subgraph One["One set of Parquet data files"]
        P[(part-*.parquet)]
    end
    DL["_delta_log/ (Delta metadata)"] --> P
    IM["metadata/ (Iceberg metadata,<br/>generated async by UniForm)"] --> P
    DBX[Databricks / Delta readers] --> DL
    ICE["Iceberg clients via<br/>UC Iceberg REST catalog<br/>(Snowflake, Trino, Spark, …)"] --> IM
```

```sql
CREATE TABLE main.share.orders (...)
TBLPROPERTIES ('delta.universalFormat.enabledFormats' = 'iceberg',
               'delta.enableIcebergCompatV2' = 'true');
```

| Option | What it is | When |
|---|---|---|
| **Delta + UniForm** | Delta table readable as Iceberg | Databricks writes, external engines read |
| **Managed Iceberg table** (UC) | Native Iceberg table managed by UC (`USING ICEBERG`) | Iceberg is your standard; external engines also write via the Iceberg REST catalog |
| **Foreign Iceberg table** | Iceberg table governed by another catalog, federated into UC | Read data owned by Glue/Snowflake/etc. |

Professional 2.2 mentions **CDC pipelines with Delta or Iceberg target tables** — Lakeflow
pipelines can write to Iceberg-compatible targets (e.g., managed Iceberg / UniForm-enabled
tables) so downstream Iceberg engines see the changes.

### Use Cases

- Propagate silver → gold changes incrementally (CDF + MERGE).
- Audit "what changed in this table yesterday" (`table_changes` by timestamp).
- Feed a downstream system (search index, cache) only with changed rows.
- Let a partner's Snowflake read your Delta table without a copy (UniForm).

### When NOT to use

- **Append-only** tables don't need CDF — a plain stream of the table works.
- CDF is not a long-term audit log — it is vacuumed with the table; use system tables or archive.
- Don't enable UniForm where no Iceberg reader exists (small metadata overhead).

### Why It's Important

- **Exam:** Professional 5.4 states "apply Change Data Feed to expose row-level updates and
  deletes for incremental downstream processing". Expect `_change_type` values, `readChangeFeed`,
  and "CDF only captures changes after enabling" traps.

### Hands-on Lab

Enable CDF on a table, perform insert/update/delete, query `table_changes`, then stream the change
feed into a gold table with `foreachBatch` + `MERGE`. See
[Professional Domain 5 labs](domain-5-cost-and-performance-optimization/labs.md).

### Exam Tips

- Updates appear as **two** rows: `update_preimage` + `update_postimage`.
- CDF captures changes **only after** `delta.enableChangeDataFeed = true`.
- Streaming a table that has updates/deletes **without** CDF fails (or skips them with
  `skipChangeCommits`).
- "Iceberg clients must read our Delta tables" → **UniForm** (or managed Iceberg).

### Related Terms

[Delta core](../../01-databricks-fundamentals/delta-lake/delta-lake-core.md) · [Structured Streaming](../../01-databricks-fundamentals/streaming/structured-streaming.md) ·
[AUTO CDC](../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) · [Batch/streaming/CDC concepts](../../00-foundations/08-batch-streaming-and-cdc.md)


## OpenSharing (Delta Sharing), Lakehouse Federation & Clean Rooms

> **Appears in:** [Professional](README.md) Sections 2.4 (OpenSharing D2D and Databricks-to-Open; Clean Rooms) and 2.5 (Lakehouse Federation with UC permissions and connection credentials)
> *Formerly known as: Delta Sharing (renamed/evolved into **OpenSharing** in June 2026)*

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **OpenSharing (Delta Sharing)** | An open protocol for sharing live tables with other organizations without copying them. | Partners read current data directly; you can revoke access any time. |
| **Lakehouse** | Data-lake storage + warehouse reliability (via Delta Lake) + one governance layer (Unity Catalog). | One copy of data serving BI, data engineering and AI together. |
| **Federation** | Querying data that lives in another system (Postgres, Snowflake, Glue) through Unity Catalog without copying it. | Quick access and governance over external data, no pipeline needed. |
| **Clean room** | A secure space where organizations run approved analysis on combined data without seeing each other's raw rows. | Privacy-safe collaboration (e.g. ad measurement). |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Metastore** | The top-level Unity Catalog container for one region; holds catalogs. | Workspaces in a region attach to it so they share the same governed data. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Secret** | A securely stored value (password, token) read in code with `dbutils.secrets.get`. | Keeps credentials out of code and logs. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Change Data Feed (CDF)** | A Delta feature that records row-level inserts, updates and deletes for each table version. | Lets downstream jobs process only what changed instead of the whole table. |
| **Securable** | Any object you can grant permissions on (catalog, schema, table, volume, function…). | The things access control applies to. |
| **Privilege / GRANT** | A permission (e.g. `SELECT`, `MODIFY`, `USE CATALOG`) given to a user, group or service principal with `GRANT`. | Controls who can see or change which data. |
<!-- terms:end -->

### Definition

- **OpenSharing** is the open protocol (Linux Foundation) for sharing **live** data and AI assets
  — tables, views, volumes, models, notebooks — with other organizations **without copying**.
  Two flavours: **Databricks-to-Databricks (D2D)** between UC metastores, and
  **Databricks-to-Open (D2O)** to any client (pandas, Spark, Power BI, Tableau, Snowflake, Iceberg
  clients) using a bearer-token credential file or OIDC federation.
- **Lakehouse Federation** lets you **query external databases in place** (PostgreSQL, MySQL, SQL
  Server, Snowflake, Redshift, BigQuery, Oracle, Teradata, other catalogs like Hive/Glue)
  through **connections** and **foreign catalogs** in Unity Catalog — governed by UC permissions.
- **Clean Rooms** are secure, privacy-safe environments where two or more parties run **approved
  code** on their combined data **without seeing each other's raw data**.

### Plain-English Analogy

- **OpenSharing**: giving a partner a **live window** into one room of your house — they see
  what's there now, can't change it, and you can close the window any time. No photocopies.
- **Federation**: a **universal remote** that controls the TV, the soundbar, and the AC without
  moving them into one cabinet.
- **Clean room**: two chefs each bring secret ingredients to a **sealed kitchen**; an agreed
  recipe runs; only the finished dish (aggregate results) comes out — neither sees the other's
  ingredients.

### Purpose

Copy-based sharing (FTP, CSV exports, replicated databases) is stale, costly, and leaks control.
Federation avoids migrating data just to query it. Clean rooms enable joint analysis (ad
measurement, healthcare research) under privacy constraints.

### How It Works

#### OpenSharing

```mermaid
flowchart LR
    subgraph Provider["Provider (your metastore)"]
        T[(prod.sales.orders)]
        V[(view: orders_ph)]
        SH["SHARE partner_share<br/>(tables, views, volumes, models,<br/>optional partitions/history)"]
        R["RECIPIENT acme"]
        T --> SH
        V --> SH
        SH -->|"GRANT SELECT ON SHARE"| R
    end
    R -->|"D2D: recipient's metastore ID<br/>→ appears as a CATALOG"| D2D["Recipient Databricks<br/>(UC catalog from provider)"]
    R -->|"D2O: credential file / OIDC token"| D2O["Any client: pandas, Spark,<br/>Power BI, Tableau, Iceberg clients"]
```

```sql
-- Provider side
CREATE SHARE partner_share COMMENT 'Orders for ACME';
ALTER SHARE partner_share ADD TABLE prod.sales.orders
  PARTITION (region = 'PH')           -- optional: share subset
  WITH HISTORY;                        -- optional: allow time travel / streaming / CDF by recipient
ALTER SHARE partner_share ADD VIEW prod.sales.orders_ph_v;
CREATE RECIPIENT acme USING ID 'aws:us-west-2:<metastore-uuid>';   -- D2D
CREATE RECIPIENT ext_partner;                                       -- D2O (token-based)
GRANT SELECT ON SHARE partner_share TO RECIPIENT acme;

-- Recipient side (D2D)
CREATE CATALOG acme_from_provider USING SHARE provider_name.partner_share;
SELECT * FROM acme_from_provider.sales.orders;
```

| | **D2D** | **D2O (open)** |
|---|---|---|
| Recipient | Databricks workspace with UC | Any OpenSharing client |
| Auth | Metastore-to-metastore trust | Bearer token in credential file, or OIDC federation |
| Assets | Tables, views, volumes, notebooks, models, (AI assets) | Tables (Delta; Iceberg clients via IRC) — notebooks/volumes/models not available |
| Recipient governance | Shared data mounted as a UC catalog, re-grantable inside recipient | Client-side |
| Cost | Recipient pays its own compute; provider pays storage; cross-region/cloud egress may apply | Same |

Key properties: **read-only** for recipients; **live** (recipients see latest version); provider
can share with **history** to allow recipients to stream or use CDF; revocable instantly.

#### Lakehouse Federation

```mermaid
sequenceDiagram
    participant Admin
    participant UC as Unity Catalog
    participant User
    participant PG as External PostgreSQL
    Admin->>UC: CREATE CONNECTION pg_erp TYPE postgresql OPTIONS (host, port, user, password=secret(...))
    Admin->>UC: CREATE FOREIGN CATALOG erp USING CONNECTION pg_erp OPTIONS (database 'erp')
    Admin->>UC: GRANT USE CATALOG, USE SCHEMA, SELECT ON CATALOG erp TO analysts
    User->>UC: SELECT * FROM erp.public.invoices WHERE ...
    UC->>PG: pushed-down query (filters, projections, some aggregates)
    PG-->>UC: rows
    UC-->>User: results (UC permissions + lineage + audit applied)
```

```sql
CREATE CONNECTION pg_erp TYPE postgresql
OPTIONS (host 'erp-db.internal', port '5432',
         user secret('erp', 'pg_user'), password secret('erp', 'pg_password'));
CREATE FOREIGN CATALOG erp USING CONNECTION pg_erp OPTIONS (database 'erp');
GRANT USE CONNECTION ON CONNECTION pg_erp TO `platform_admins`;
GRANT USE CATALOG ON CATALOG erp TO `analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA erp.public TO `analysts`;
```

- **Connection** = securable holding credentials (connection-level credentials; users never see
  them). `CREATE CONNECTION` requires metastore admin or the `CREATE CONNECTION` privilege.
- **Foreign catalog** = mirrors the external database's schemas/tables as read-only UC objects.
- Queries **push down** filters/projections where possible; data stays in the source.
- **Catalog federation** (for Hive metastore, AWS Glue, Snowflake Horizon…) federates whole
  external catalogs, sometimes reading the underlying files directly.

| Federation vs ingestion | Federation | Ingestion (Lakeflow Connect) |
|---|---|---|
| Data movement | None | Copied into Delta |
| Freshness | Live | As of last sync |
| Performance at scale | Limited by source | Lakehouse-scale |
| Load on source | Every query hits it | Once per sync |
| Best for | Ad hoc / exploratory / POC / small lookups / migration period | Production pipelines, heavy analytics |

#### Clean Rooms

```mermaid
flowchart TB
    A["Party A: customer table<br/>(shared into clean room)"] --> CR
    B["Party B: ad impressions<br/>(shared into clean room)"] --> CR
    CR["Clean room<br/>(serverless, isolated)<br/>• approved notebooks only<br/>• output tables only"] --> OUT["Aggregated outputs<br/>(e.g. overlap counts ≥ 50)"]
    A -.no raw access.-> B
```

Built on OpenSharing + serverless compute; each collaborator adds assets and approved notebooks;
runs produce **output tables** visible to designated parties. Collaborators don't need to be on the
same cloud.

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Reference flow — sharing with third-party tools (OpenSharing open protocol)

![Enterprise data sharing reference architecture for Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-3p-sharing-8de9563e6906406c04b83341104fd90f.png)

*Source: [Databricks docs — lakehouse-architecture/reference#share-data-with-3rd-party-tools](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#share-data-with-3rd-party-tools)*

**How to read it, step by step**

1. The **provider** creates a **share** in Unity Catalog containing tables/views.
2. A **recipient** outside Databricks gets a credential file/token (open sharing).
3. Their tool (pandas, Spark, Power BI, Tableau…) reads the data **directly from the provider's object storage** through the OpenSharing server — no copy, no export.

**What it means for you:** Sharing without copying means the consumer always sees current data and the provider keeps control (revoke the recipient → access ends).

**Exam angle:** Associate §7 / Professional §6–7: share with a partner *not* on Databricks → **open sharing** (token). Delta Sharing was renamed **OpenSharing**.

#### Figure 2 — Reference flow — Databricks-to-Databricks sharing

![Consume shared data from Databricks for Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-d2d-sharing-c6f63bc6e5f9e0a005d4e57f619cba31.png)

*Source: [Databricks docs — lakehouse-architecture/reference#consume-shared-data-from-databricks](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#consume-shared-data-from-databricks)*

**How to read it, step by step**

1. Provider and recipient are both Unity Catalog-enabled workspaces — possibly different accounts, regions or clouds.
2. The recipient is identified by its **metastore sharing identifier** (no token file).
3. The recipient mounts the share as a **catalog** and queries it like local tables; notebooks, volumes and models can be shared too.

**What it means for you:** D2D sharing is the most secure form: identity-based, auditable on both sides, and supports more asset types.

**Exam angle:** Exam keyword: *"recipient also uses Databricks with Unity Catalog"* → **Databricks-to-Databricks** sharing (sharing identifier), and cross-region sharing may incur egress cost.

#### Figure 3 — How a Databricks Clean Room works

![Clean rooms simple architecture and flow, with output tables](https://docs.databricks.com/aws/en/assets/images/clean-rooms-flow-output-e68cf079658e82c4fee80501d998a4ce.png)

*Source: [Databricks docs — clean-rooms](https://docs.databricks.com/aws/en/clean-rooms/)*

**How to read it, step by step**

1. Two (or more) **collaborators** each add their own data assets to a shared **clean room** — neither sees the other's raw rows.
2. Approved **notebooks** run inside the clean room on serverless compute against the combined data.
3. Results are written to **output tables** that are shared back only to the designated collaborator.

**What it means for you:** Clean rooms answer *"we want to join our customer lists to measure overlap, but neither side may see the other's data"* — privacy-safe collaboration built on OpenSharing.

**Exam angle:** Associate §7 / Professional §6: privacy-preserving joint analysis → **Clean Rooms**; plain read-only distribution → **OpenSharing**.

#### Figure 4 — Reference flow — Lakehouse Federation (query in place)

![Lakehouse federation reference architecture for Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-lh-federation-61f3ad4b493bfa2a733bd4ad8f875060.png)

*Source: [Databricks docs — lakehouse-architecture/reference#lakehouse-federation](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#lakehouse-federation)*

**How to read it, step by step**

1. **External databases** (MySQL, PostgreSQL, Amazon Redshift, Snowflake…) stay where they are.
2. A **connection** (stored credentials) and a **foreign catalog** in Unity Catalog mirror their databases/tables as read-only objects.
3. Queries from SQL warehouses or notebooks are **pushed down** to the external system where possible; results come back without an ETL copy.

**What it means for you:** Federation is for *exploration, occasional joins and migration* — no pipeline to build. For heavy, repeated analytics you still ingest the data (Lakeflow Connect) so it runs at lakehouse speed.

**Exam angle:** Associate §7 / Professional §7: *"query a Postgres table from Databricks without copying it, governed by Unity Catalog"* → **Lakehouse Federation** (CREATE CONNECTION + CREATE FOREIGN CATALOG).

#### Figure 5 — Reference flow — catalog federation (Hive Metastore / AWS Glue)

![Catalog federation reference architecture for Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-cat-federation-d40d2234423c48e8f3025c65b96ba429.png)

*Source: [Databricks docs — lakehouse-architecture/reference#catalog-federation](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#catalog-federation)*

**How to read it, step by step**

1. **External catalogs** (a legacy Hive Metastore or the AWS Glue Data Catalog) already describe tables in S3.
2. **Catalog federation** exposes them as a foreign catalog in Unity Catalog; Databricks reads the files directly from object storage (no query pushdown to another engine).
3. Unity Catalog permissions and lineage now apply on top — a common step in migrating to Unity Catalog.

**What it means for you:** Lets you govern and query tables registered elsewhere while you migrate, instead of a big-bang move.

**Exam angle:** Recognise the difference: **query federation** pushes queries to another database; **catalog federation** reads files described by another catalog.
<!-- visuals:end -->

### Use Cases

| Scenario | Tool |
|---|---|
| Share daily inventory with a supplier who also uses Databricks | **OpenSharing D2D** |
| Share with a partner using pandas/Power BI, no Databricks | **OpenSharing D2O** |
| Analysts need to join a Postgres table occasionally without building a pipeline | **Lakehouse Federation** |
| Retailer + brand measure campaign overlap without exchanging customer lists | **Clean Rooms** |
| Sell datasets publicly | **Databricks Marketplace** (built on OpenSharing) |

### When NOT to

- Federation for heavy, repeated production transforms over big data → ingest instead.
- OpenSharing for write-back collaboration → recipients are read-only.
- Clean rooms when parties can legally exchange data and no privacy constraint exists → simpler
  sharing.

### Why It's Important

- **Exam:** Professional 2.4–2.5 directly. Expect D2D vs D2O choice, `WITH HISTORY`, partition
  filters, connection credentials, UC permissions on foreign catalogs.

### Hands-on Lab

Free Edition supports creating shares to yourself in limited forms and federation only to reachable
sources; walk through the SQL in a notebook against your own catalog and read the docs. See
[Professional Domain 2 labs](domain-2-data-ingestion-and-acquisition/labs.md).

### Exam Tips

- Recipient **is on Databricks** → **D2D** (appears as a catalog; supports volumes, notebooks,
  models). Recipient **is not** → **D2O** (token/credential file or OIDC).
- Recipient needs to stream/CDF from a shared table → share **`WITH HISTORY`**.
- Query an external DB **in place** with UC governance → **Lakehouse Federation** (connection +
  foreign catalog).
- Credentials for federation live in the **connection**, not with users.
- Joint analysis without exposing raw data → **Clean Rooms**.

### Related Terms

[UC object model](../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md) · [Lakeflow Connect](../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) ·
[Privileges](../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md)


---

# Part 3 — Section 3: Data Manipulation (12%)

## Section guide


~7 questions. It asks: **"Can you transform large datasets correctly and efficiently — windows,
joins, aggregations at scale; semi-structured data with VARIANT; AI-powered enrichment; and
quality enforcement with expectations?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **VARIANT** | A column type that stores semi-structured JSON efficiently. | Ingest JSON with changing shape without breaking the schema; query fields with `:` paths. |
| **Expectation** | A data-quality rule on a pipeline dataset (e.g. `id IS NOT NULL`) with an action: warn, drop row, or fail. | Catching bad data automatically and measuring quality every run. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Skew** | When one key/partition has far more data than the others, so one task runs much longer. | Explains "99% done, one task still running". Fixed with AQE skew handling, salting or broadcasting. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **AQE** | Adaptive Query Execution — Spark re-plans a query while it runs, using real data sizes. | Automatically fixes skewed joins, merges tiny partitions and switches to broadcast joins. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Broadcast join** | Sending a small table to every worker so a join needs no shuffle of the big table. | Makes joins of big-with-small tables much faster. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **AI Functions** | SQL functions that call large language models (e.g. `ai_query`, `ai_classify`, `ai_summarize`). | Enriching text data inside pipelines and queries. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Streaming table** | A Delta table fed by a stream; each run processes only new input rows. | Incremental ingestion (append-only or CDC) with exactly-once guarantees. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Materialized view** | A table that stores the result of a query and is refreshed (incrementally when possible) as sources change. | Pre-computed joins/aggregates that stay correct, even after upstream updates or deletes. |
<!-- terms:end -->

### Why this section is shaped the way it is

These are the transformation tools beyond the Associate basics. At scale, a window without a
partition key or a skewed join takes hours; flexible JSON needs VARIANT rather than brittle schemas;
enrichment that once required ML teams is now an SQL function; and quality enforcement must choose
between quarantine, drop, or fail deliberately.

### Plain-English analogies

- **Window function** = each student's rank within their own class, without merging classes.
- **VARIANT** = a scanned letter with an index — flexible but fast to look up.
- **`ai_query`** = a reading assistant you can give any instruction; **`ai_classify`** = one that
  sorts into fixed bins.
- **Quarantine** = a rework station instead of the bin.

Docs: [`dataframe-api-and-spark-sql.md`](../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) ·
[`performance-tuning-and-spark-ui.md`](../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) ·
[`semi-structured-variant-and-ai-functions.md`](../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) ·
[`data-quality-expectations.md`](../../01-databricks-fundamentals/pipelines/data-quality-expectations.md)

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Watermark in update mode

![Watermarking in update mode](https://spark.apache.org/docs/latest/img/structured-streaming-watermark-update-mode.png)

*Source: [Apache Spark docs — apis-on-dataframes-and-datasets.html](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)*

**How to read it, step by step**

1. **Watermark = max event time seen − threshold** (dashed line), recalculated each trigger.
2. Late events *above* the watermark still update their window; events *below* it are dropped.
3. In update mode, changed window counts are emitted each trigger.
4. Example: threshold 10 min; max event time seen 12:21 → watermark 12:11; a late event at 12:04 for window 12:00–12:10 is dropped, one at 12:13 is accepted.

**What it means for you:** The watermark trades completeness for bounded state/memory. In update mode results can be revised every trigger until the watermark passes the window.

**Exam angle:** Professional §3: `withWatermark('event_time', '10 minutes')` bounds state for aggregations and stream-stream joins.

#### Figure 2 — Tumbling vs sliding vs session windows

![Types of time windows](https://spark.apache.org/docs/latest/img/structured-streaming-time-window-types.jpg)

*Source: [Apache Spark docs — apis-on-dataframes-and-datasets.html](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)*

**How to read it, step by step**

1. **Tumbling:** fixed size, no overlap (each event in exactly one window).
2. **Sliding:** fixed size, overlapping (an event can be in several).
3. **Session:** dynamic size — a window stays open while events keep arriving within a gap.

**What it means for you:** Pick by question: hourly totals → tumbling; moving average → sliding; user visits → session.

**Exam angle:** Professional §3: `window()` vs `session_window()`.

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

### 3.1 — Window functions, joins, aggregations at scale

```sql
-- Sessionize clicks: new session when gap > 30 min
WITH g AS (
  SELECT *, CASE WHEN timestampdiff(MINUTE, lag(ts) OVER (PARTITION BY user_id ORDER BY ts), ts) > 30
                 OR lag(ts) OVER (PARTITION BY user_id ORDER BY ts) IS NULL THEN 1 ELSE 0 END AS new_sess
  FROM silver.clicks)
SELECT *, sum(new_sess) OVER (PARTITION BY user_id ORDER BY ts ROWS UNBOUNDED PRECEDING) AS session_no
FROM g;

-- Top 3 products per category
SELECT * FROM gold.product_sales
QUALIFY dense_rank() OVER (PARTITION BY category ORDER BY revenue DESC) <= 3;

-- 7-day moving average per store
SELECT store_id, d, avg(revenue) OVER (PARTITION BY store_id ORDER BY d
       ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS rev_7d FROM gold.daily_store;
```

Scale considerations:

| Pattern | Risk | Mitigation |
|---|---|---|
| Window **without** `PARTITION BY` | All rows to one task | Always partition |
| Window/aggregation on skewed key | One giant task | Salting, two-stage aggregation, AQE |
| Large ⋈ small | Shuffle | Broadcast hint |
| Large ⋈ large on same key repeatedly | Repeated shuffles | Cluster both tables on the join key; filter early |
| Exact `COUNT(DISTINCT)` on billions | Memory/shuffle | `approx_count_distinct` if tolerance allowed |
| `RANGE` frames on timestamps | Correctness | Know `ROWS` vs `RANGE` semantics |

### 3.2 — VARIANT, `parse_json`, `variant_get`

```sql
SELECT v:device.id::STRING AS device_id,
       variant_get(v, '$.reading.temp', 'DOUBLE') AS temp,
       try_variant_get(v, '$.reading.humidity', 'INT') AS humidity,
       v:tags[0]::STRING AS first_tag
FROM bronze.iot_v;
```

| Function | Behaviour |
|---|---|
| `parse_json(str)` | String → VARIANT; **error** on malformed JSON |
| `try_parse_json(str)` | NULL on malformed |
| `v:path::type` | Path extraction + cast |
| `variant_get(v, '$.path', 'type')` | Typed extraction; error on invalid cast |
| `try_variant_get` | NULL on invalid cast |
| `schema_of_variant` / `schema_of_variant_agg` | Inspect shapes |
| `variant_explode` | Expand arrays/objects to rows |

### 3.3 — AI functions in pipelines

```sql
CREATE OR REFRESH STREAMING TABLE silver_reviews AS
SELECT *,
  ai_classify(text, array('delivery','quality','price','support')) AS topic,
  ai_analyze_sentiment(text) AS sentiment,
  ai_query('databricks-meta-llama-3-3-70b-instruct',
           concat('Extract the product name only: ', text)) AS product
FROM STREAM(bronze_reviews);
```

Design choices: **streaming table** so each row is enriched once (MV full recomputes re-pay tokens);
fixed label set → `ai_classify`; custom prompt/custom model endpoint → `ai_query` (with
`responseFormat` for structured output, `temperature 0`); PII removal → `ai_mask`; batch inference
is throughput-optimized; `failOnError => false` to keep the pipeline flowing and capture errors.

### 3.4 — Expectations: quarantine, drop, fail

| Requirement | Implementation |
|---|---|
| Keep rows but measure violations | `EXPECT (cond)` (warn) |
| Remove invalid rows | `ON VIOLATION DROP ROW` / `expect_or_drop` |
| Stop on contract breach | `ON VIOLATION FAIL UPDATE` / `expect_or_fail` |
| Keep invalid rows separately for review | **Quarantine**: valid table with `expect_all_or_drop(rules)` + quarantine table with `WHERE NOT(all rules)` |

```mermaid
flowchart LR
    B[(bronze)] --> V["silver_valid<br/>@expect_all_or_drop(rules)"]
    B --> Q["silver_quarantine<br/>WHERE NOT(rule1 AND rule2 …)"]
    V --> G[(gold)]
    Q --> R[steward review / replay]
```

### Worked scenarios

1. **"Latest 3 orders per customer" on 4B rows.** → `row_number()` window partitioned by customer,
   `QUALIFY ≤ 3`.
2. **A window with no `PARTITION BY` runs on a single task for hours.** → Add a partition key or
   restructure.
3. **Device JSON adds keys weekly; queries must be fast and robust.** → Store as **VARIANT**; extract
   with `:` / `variant_get`.
4. **Malformed JSON rows crash `parse_json`.** → `try_parse_json` + expectation/quarantine on NULL.
5. **Route support tickets into 5 known categories inside the pipeline.** → `ai_classify` in a
   streaming table.
6. **Use a custom fine-tuned model endpoint for enrichment from SQL.** → `ai_query('<endpoint>', …)`.
7. **Bad records must not reach silver but must be kept for audit.** → Quarantine pattern.
8. **Pipeline must halt if any currency code is unknown.** → `ON VIOLATION FAIL UPDATE`.

### Common traps

| Trap | Reality |
|---|---|
| `variant_get` returns NULL on bad cast | That's `try_variant_get`; `variant_get` errors |
| Expectations have a built-in "quarantine" action | Implement via inverted-rule table |
| AI enrichment in an MV is cheapest | Re-computation re-pays — prefer ST for append data |
| `RANK` = `ROW_NUMBER` | RANK ties share & gaps; ROW_NUMBER unique |

### Must-know checklist

- [ ] Window frames, ranking functions, QUALIFY, sessionization
- [ ] Scale pitfalls: unpartitioned windows, skew, broadcast
- [ ] VARIANT functions incl. try_ variants
- [ ] AI functions selection & pipeline cost considerations
- [ ] Expectation actions and quarantine

Labs: [`labs.md`](domain-3-data-manipulation/labs.md) · Practice: [`../practice-questions/domain-3-questions.md`](practice-questions/domain-3-questions.md)


## DataFrame API & Spark SQL — Reading, Cleaning, Joining, Reshaping, Deduplicating, Aggregating, Window Functions, Nested Data

> **Appears in:** [Associate](../data-engineer-associate/README.md) Sections 3.1–3.4 (clean bronze→silver, joins/unions, column/row manipulation, explode, dedupe, aggregations) · [Professional](README.md) Section 3.1 (window functions, joins, aggregations at scale), 1.11 (`DataFrame.transform`)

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
aggregate — see [Associate Domain 3 labs](../data-engineer-associate/domain-3-data-transformation-and-modeling/labs.md).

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


## Semi-Structured Data (STRUCT/ARRAY/MAP, JSON, VARIANT) & AI Functions (`ai_query`, `ai_classify`, `ai_extract`, `ai_mask`, …)

> **Appears in:** [Associate](../data-engineer-associate/README.md) Sections 2.7 (ingest JSON/nested data), 3.3 (explode arrays) · [Professional](README.md) Sections **3.2** (VARIANT, `parse_json`, `variant_get`), **3.3** (AI functions incl. `ai_query` for enrichment and classification in pipelines), 6.4 (PII masking)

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
endpoints with limits). See [Professional Domain 3 labs](domain-3-data-manipulation/labs.md).

### Exam Tips

- Flexible JSON, fast queries, no fixed schema → **VARIANT** (`parse_json`, `v:path::type`,
  `variant_get`).
- `try_` variants return NULL instead of failing.
- Custom prompt or own model endpoint in SQL → **`ai_query`**; fixed label set → **`ai_classify`**.
- Enrich each new row once, cheaply → AI function inside a **streaming table**.

### Related Terms

[DataFrame API](../../01-databricks-fundamentals/spark/dataframe-api-and-spark-sql.md) · [Ingestion](../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) ·
[PII](../../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md) · [File formats](../../00-foundations/02-data-storage-and-file-formats.md)


## Data Quality — Pipeline Expectations, Quarantine Pattern, Constraints, Validation Rules, Quality Monitoring

> **Appears in:** [Associate](../data-engineer-associate/README.md) Section 3.7 (data quality checks and validation rules for Silver and Gold) · [Professional](README.md) Sections 3.4 (expectations to quarantine, drop, or fail), 4.3 (event log quality metrics), 4.4 (alerts)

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
[Professional Domain 3 labs](domain-3-data-manipulation/labs.md).

### Exam Tips

- Default expectation = **warn** (rows kept, metrics recorded).
- `DROP ROW` = remove bad rows; `FAIL UPDATE` = stop.
- Quarantine = **separate table with inverted conditions**.
- Delta `CHECK` constraint violation → **whole write fails**.

### Related Terms

[Declarative pipelines](../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [Monitoring & event logs](../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) ·
[Quality foundations](../../00-foundations/09-data-quality-governance-security.md)


---

# Part 4 — Section 4: Monitoring and Alerting (10%)

## Section guide


~6 questions. It asks: **"Can you observe cost, reliability, audit, data quality, and performance of
your workloads — using system tables, APIs/CLI/SDK, pipeline event logs, Lakehouse alerts, and the
Jobs UI/API — and alert the right people automatically?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Audit log** | Records of who did what and when (`system.access.audit`). | Security investigations and compliance. |
| **System tables** | Read-only tables in the `system` catalog with Databricks' own operational data: billing, audit, lineage, job runs, queries. | Cost analysis, monitoring and auditing with plain SQL. |
| **CLI / SDK / REST API** | Ways to control Databricks from code: command line tool, language libraries, HTTP endpoints. | Automation and integration with other systems. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Lakehouse** | Data-lake storage + warehouse reliability (via Delta Lake) + one governance layer (Unity Catalog). | One copy of data serving BI, data engineering and AI together. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Expectation** | A data-quality rule on a pipeline dataset (e.g. `id IS NOT NULL`) with an action: warn, drop row, or fail. | Catching bad data automatically and measuring quality every run. |
| **DBU** | Databricks Unit — Databricks' billing unit of processing per hour; each compute type has its own DBU price. | Estimating and comparing cost: total cost = DBUs used × DBU price (+ the cloud VM cost on classic compute). |
| **Auto-termination** | A setting that shuts a cluster down after N idle minutes. | Stops you paying for a cluster nobody is using. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
| **Lineage** | An automatic record of which tables, columns, jobs and notebooks data flowed through. | Impact analysis, debugging bad data, compliance audits. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
<!-- terms:end -->

### Why this section is shaped the way it is

Production means someone notices problems before the CEO does. Each objective is one observability
surface. Distractors use the wrong surface for the question: scraping the API for 6 months of cost
trends (use system tables), reading Spark logs for expectation counts (use the event log), building
a custom poller where a notification/alert exists.

### Plain-English analogies

- **System tables** = the building's meter readings and CCTV archive, as spreadsheets.
- **Event log** = each pipeline's medical chart.
- **Lakehouse alert** = a smoke detector you wire to any query.
- **Jobs UI matrix view** = a classroom attendance grid — spot who's always absent.

Docs: [`system-tables.md`](../../01-databricks-fundamentals/observability/system-tables.md) ·
[`monitoring-alerts-and-event-logs.md`](../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) ·
[`cli-sdk-rest-api.md`](../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md) ·
[`lakeflow-jobs.md`](../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md)

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — System tables — how they join together

![Entity relationship diagram of the Databricks system tables](https://docs.databricks.com/aws/en/assets/images/system-tables-erd-690b80220d077015a023f90d59ff7560.svg)

*Source: [Databricks docs — admin/system-tables](https://docs.databricks.com/aws/en/admin/system-tables/)*

**How to read it, step by step**

1. Each box is a system table in the `system` catalog, grouped by schema: `billing`, `access`, `compute`, `lakeflow`, `query`, `storage`…
2. Lines show the **keys** you join on — e.g. `billing.usage.usage_metadata.job_id` → `lakeflow.jobs.job_id`, `cluster_id` → `compute.clusters`, `warehouse_id` → `compute.warehouses`.
3. Primary/foreign keys tell you the grain of each table (one row per usage record, per job run, per query…).

**What it means for you:** System tables are Databricks' own operational data as Delta tables. The ERD is your map for answering *"which job cost the most last month?"* (billing.usage ⨝ list_prices ⨝ lakeflow.jobs).

**Exam angle:** Associate §6 / Professional §4–5: cost → `system.billing.usage` + `list_prices`; audit → `system.access.audit`; lineage → `system.access.*_lineage`; job runs → `system.lakeflow.*`.

#### Figure 2 — Spark UI — Structured Streaming query statistics

![Structured Streaming query statistics](https://spark.apache.org/docs/latest/img/webui-structured-streaming-detail.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. Charts: **input rate** (rows/s arriving), **process rate** (rows/s processed), **batch duration**, input rows per batch.
2. If input rate stays above process rate, the query **falls behind** (growing backlog).
3. **Batch duration** close to or above the trigger interval means each micro-batch takes longer than the time between batches — the stream will lag.
4. **State rows / memory** charts (for stateful queries) show whether state is bounded by a watermark or growing forever.

**What it means for you:** The health check for a stream: process rate must keep up with input rate, and state must stay bounded.

**Exam angle:** Professional §4: monitor streaming lag (also via `StreamingQueryListener` / pipeline event log).

#### Figure 3 — Runs tab — job and pipeline runs together

![Unified runs list](https://docs.databricks.com/aws/en/assets/images/runs-list-unified-4936fbdcf5e61b3d11a0055a02d765e6.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. The **Runs** tab combines job runs and pipeline updates.
2. Filters at the top (status, time, job), a graph of runs over time, and the run list below.
3. Each run row links to the run's graph, output and logs.
4. The graph above the list summarises status over the chosen time range.

**What it means for you:** One place to spot failure spikes across everything that is scheduled — both Lakeflow Jobs runs and pipeline updates — instead of checking jobs one by one.

**Exam angle:** Associate §6: monitor runs and identify failures.
<!-- visuals:end -->

### Which surface answers which question?

```mermaid
flowchart TD
    Q["Monitoring question"] --> A{"Historical, aggregate,<br/>cross-workspace?"}
    A -->|cost| B["system.billing.usage + list_prices"]
    A -->|who did what| C["system.access.audit"]
    A -->|job reliability trends| D["system.lakeflow.job_run_timeline"]
    A -->|cluster/warehouse config| E["system.compute.*"]
    Q --> F{"One pipeline's health / data quality?"} --> G["Pipeline event log"]
    Q --> H{"Programmatic status in CI/scripts?"} --> I["REST API / CLI / SDK"]
    Q --> J{"Notify when a condition holds?"} --> K["Lakehouse/SQL alert (or job notification)"]
    Q --> L{"Why did THIS run fail/slow?"} --> M["Jobs UI: graph, timeline, matrix; run output"]
```

### 4.1 — System tables

| Table | Use |
|---|---|
| `system.billing.usage` (+ `list_prices`) | DBUs & $ by job, warehouse, pipeline, tag, user (`usage_metadata`, `custom_tags`, `identity_metadata`) |
| `system.compute.clusters`, `warehouses`, `warehouse_events` | Config drift, missing auto-termination, warehouse scaling |
| `system.access.audit` | Permission changes, data access, logins, deletes |
| `system.access.table_lineage` / `column_lineage` | Impact analysis |
| `system.lakeflow.jobs`, `job_tasks`, `job_run_timeline`, `job_task_run_timeline`, pipelines tables | Failure rates, durations, SLA misses, trigger types |
| `system.query.history` | Slow/expensive SQL |

### 4.2 — REST API, CLI, SDK

`databricks jobs list-runs --job-id`, `get-run`; `GET /api/2.2/jobs/runs/get` (`life_cycle_state`,
`result_state`); SDK `w.jobs.list_runs(...)`, `w.pipelines.list_pipeline_events(...)`. Use for
**operational automation** (CI gates, chatops, ticket creation), not long-term analytics.

### 4.3 — Pipeline event logs

`event_log('<pipeline-id>')` or `event_log(TABLE(catalog.schema.table))`; event types
`flow_progress` (rows, backlog, **data quality expectations**), `update_progress`, `flow_definition`
(lineage/schema), `user_action`, errors. Publish the event log to a UC table for dashboards/alerts.

### 4.4 — Lakehouse alerts

An alert evaluates a query result on a schedule and notifies (email/Slack/webhook/PagerDuty); can run
as a **job task** whose outcome drives **job branching** (If/else).

| Monitor | Alert query on |
|---|---|
| Business metrics | gold KPIs vs baseline |
| Data quality | event log expectation failures / quality monitoring metric tables |
| Anomalies | data quality monitoring anomaly outputs (freshness/completeness) |
| Usage & cost | `system.billing.usage` |
| SQL warehouse health | `system.query.history`, warehouse events (queueing, errors) |
| Audit/security events | `system.access.audit` (e.g., grants on PII tables) |
| AI agent quality | MLflow/agent monitoring evaluation tables |
| Job branching | alert task result → If/else |

### 4.5 — Lakeflow Jobs UI & Jobs API

Runs list, **matrix view** (task status across runs), **graph** (blockers), **timeline** (critical
path), duration history (baselines), task output & logs; notifications (failure, duration warning,
streaming backlog); API equivalents for automation.

### Worked scenarios

1. **FinOps wants monthly DBU cost per team.** → `system.billing.usage` grouped by `custom_tags`
   (team) joined to `list_prices`.
2. **Security asks who granted SELECT on a PII table last week.** → `system.access.audit`
   (`unityCatalog`, `updatePermissions`).
3. **Silver expectation failure counts must be charted daily.** → Pipeline **event log**
   `flow_progress` data_quality metrics (published to a table) → dashboard/alert.
4. **Page on-call if gold freshness > 60 min.** → **Alert** on `max(event_ts)` freshness query.
5. **GitHub Action must block deploy if the last integration-test run failed.** → Jobs **API/CLI**
   `list-runs` / `get-run` result_state.
6. **Which task in a 12-task job usually takes the longest?** → **Timeline** view / `job_task_run_timeline`.
7. **Find jobs with failure rate > 10% across all workspaces.** → `system.lakeflow.job_run_timeline`.

### Common traps

| Trap | Reality |
|---|---|
| Use the API for 6-month trends | System tables |
| Expectation metrics are in Spark driver logs | Pipeline event log |
| Alerts only notify | They can also drive job branching as tasks |
| System tables are real-time | They lag; use notifications for immediate events |

### Must-know checklist

- [ ] System table names & columns for cost, audit, jobs, lineage, queries
- [ ] API/CLI/SDK run status fields
- [ ] Event log functions & event types
- [ ] Alert targets & job-branching use
- [ ] Jobs UI views

Labs: [`labs.md`](domain-4-monitoring-and-alerting/labs.md) · Practice: [`../practice-questions/domain-4-questions.md`](practice-questions/domain-4-questions.md)


## System Tables — Billing, Compute, Access/Audit, Lineage, Lakeflow (Jobs & Pipelines), Query History, Storage

> **Appears in:** [Professional](README.md) Sections **4.1** (system tables: billing, compute, access, lakeflow for cost, audit, workload monitoring), 8.1 (diagnostics) · [Associate](../data-engineer-associate/README.md) Section 6.1 (run-time trends — awareness)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **System tables** | Read-only tables in the `system` catalog with Databricks' own operational data: billing, audit, lineage, job runs, queries. | Cost analysis, monitoring and auditing with plain SQL. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Audit log** | Records of who did what and when (`system.access.audit`). | Security investigations and compliance. |
| **Lineage** | An automatic record of which tables, columns, jobs and notebooks data flowed through. | Impact analysis, debugging bad data, compliance audits. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Predictive optimization** | Databricks automatically running OPTIMIZE, VACUUM and statistics collection on Unity Catalog managed tables. | No maintenance jobs to schedule; tables stay fast and cheap. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Privilege / GRANT** | A permission (e.g. `SELECT`, `MODIFY`, `USE CATALOG`) given to a user, group or service principal with `GRANT`. | Controls who can see or change which data. |
| **DBU** | Databricks Unit — Databricks' billing unit of processing per hour; each compute type has its own DBU price. | Estimating and comparing cost: total cost = DBUs used × DBU price (+ the cloud VM cost on classic compute). |
| **Databricks Runtime (DBR)** | The pre-built software image a cluster boots with: Spark, Delta Lake, Python, libraries, all versioned together. | Guarantees the same versions every run. Pick an LTS (long-term support) version for production. |
| **Auto-termination** | A setting that shuts a cluster down after N idle minutes. | Stops you paying for a cluster nobody is using. |
<!-- terms:end -->

### Definition

**System tables** are Databricks-hosted, read-only Delta tables in the **`system` catalog** that
record your account's operational data — billable usage, prices, clusters and warehouses, audit
events, lineage, job and pipeline runs, query history, predictive optimization operations — queryable
with SQL like any other table (governed by Unity Catalog).

### Plain-English Analogy

The building's **utility meters, security-camera logs, and maintenance records**, delivered as
spreadsheets you can query — instead of asking the landlord for screenshots.

### How It Works

```mermaid
flowchart LR
    Platform["Databricks platform<br/>(all workspaces in the region/account)"] --> SYS[("system catalog")]
    SYS --> B["billing: usage, list_prices"]
    SYS --> C["compute: clusters, node_types, warehouses, warehouse_events"]
    SYS --> A["access: audit, table_lineage, column_lineage"]
    SYS --> L["lakeflow: jobs, job_tasks, job_run_timeline, job_task_run_timeline, pipelines"]
    SYS --> Q["query: history"]
    SYS --> S["storage: predictive_optimization_operations_history"]
    B & C & A & L & Q --> DASH["Cost & ops dashboards, alerts,<br/>chargeback, audits"]
```

Admins enable system schemas and grant access (e.g. `GRANT USE SCHEMA, SELECT ON SCHEMA
system.billing TO finops`). Data typically lands with a delay (minutes to hours) and is retained
for a fixed period (often ~1 year for many tables).

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — System tables — how they join together

![Entity relationship diagram of the Databricks system tables](https://docs.databricks.com/aws/en/assets/images/system-tables-erd-690b80220d077015a023f90d59ff7560.svg)

*Source: [Databricks docs — admin/system-tables](https://docs.databricks.com/aws/en/admin/system-tables/)*

**How to read it, step by step**

1. Each box is a system table in the `system` catalog, grouped by schema: `billing`, `access`, `compute`, `lakeflow`, `query`, `storage`…
2. Lines show the **keys** you join on — e.g. `billing.usage.usage_metadata.job_id` → `lakeflow.jobs.job_id`, `cluster_id` → `compute.clusters`, `warehouse_id` → `compute.warehouses`.
3. Primary/foreign keys tell you the grain of each table (one row per usage record, per job run, per query…).

**What it means for you:** System tables are Databricks' own operational data as Delta tables. The ERD is your map for answering *"which job cost the most last month?"* (billing.usage ⨝ list_prices ⨝ lakeflow.jobs).

**Exam angle:** Associate §6 / Professional §4–5: cost → `system.billing.usage` + `list_prices`; audit → `system.access.audit`; lineage → `system.access.*_lineage`; job runs → `system.lakeflow.*`.

#### Figure 2 — Predictive optimization in a table's History tab

![Catalog Explorer History tab with run-type dropdown showing automatic runs and a skipped VACUUM](https://docs.databricks.com/aws/en/assets/images/po-skip-reasons-run-type-dropdown-690fd44f570ac1a502d866351e6d611f.png)

*Source: [Databricks docs — optimizations/predictive-optimization](https://docs.databricks.com/aws/en/optimizations/predictive-optimization)*

**How to read it, step by step**

1. In **Catalog Explorer → table → History**, the run-type dropdown filters **All runs / Automatic runs / Manual runs**.
2. *Automatic runs* are operations predictive optimization performed for you (OPTIMIZE, VACUUM, ANALYZE).
3. A row marked **Not applied** in the *Operation* column means predictive optimization evaluated the table but skipped the operation.

**What it means for you:** Predictive optimization removes the chore of scheduling OPTIMIZE/VACUUM jobs on Unity Catalog **managed** tables; the History tab is how you audit what it did.

**Exam angle:** Professional §5: predictive optimization = **managed tables only**, runs on serverless, enabled at account/catalog/schema level; check `system.storage.predictive_optimization_operations_history`.
<!-- visuals:end -->

### Key Concepts — the tables you must know

| Table | What it holds | Typical question it answers |
|---|---|---|
| `system.billing.usage` | One row per billable usage record: `usage_date`, `sku_name`, `usage_quantity` (DBUs), `usage_metadata` (job_id, cluster_id, warehouse_id, pipeline_id…), `custom_tags`, `identity_metadata` (run_as) | Which jobs/teams cost most? |
| `system.billing.list_prices` | List price per SKU over time | Convert DBUs → $ |
| `system.compute.clusters` | Cluster configs over time (owner, size, DBR, policy, tags) | Which clusters lack auto-termination? |
| `system.compute.node_types` | Instance types | — |
| `system.compute.warehouses` / `warehouse_events` | SQL warehouse configs; scale/start/stop events | Is the warehouse thrashing? |
| `system.access.audit` | Audit log: who did what (`action_name`, `service_name`, `user_identity`, `request_params`, `response`) | Who granted access / read this table / deleted a job? |
| `system.access.table_lineage` / `column_lineage` | Read/write lineage events | What depends on this table? |
| `system.lakeflow.jobs` / `job_tasks` | Job & task definitions (SCD-style history) | Which jobs exist, owners |
| `system.lakeflow.job_run_timeline` / `job_task_run_timeline` | Run start/end, `result_state`, trigger type | Failure rates, duration trends, SLA misses |
| `system.lakeflow.pipelines` (and pipeline update timelines where available) | Pipeline metadata/updates | Pipeline inventory/health |
| `system.query.history` | SQL warehouse/serverless query records: duration, rows, bytes, user, statement | Slowest/most expensive queries |
| `system.storage.predictive_optimization_operations_history` | OPTIMIZE/VACUUM/ANALYZE done automatically | Is PO running, what did it cost? |
| `system.information_schema.*` | Metadata across catalogs | Inventory, tags, privileges |

### Code You Should Recognize

```sql
-- Cost per job in the last 30 days (DBUs × list price)
SELECT u.usage_metadata.job_id,
       SUM(u.usage_quantity * p.pricing.default) AS est_cost_usd
FROM system.billing.usage u
JOIN system.billing.list_prices p
  ON u.sku_name = p.sku_name
 AND u.usage_start_time >= p.price_start_time
 AND (p.price_end_time IS NULL OR u.usage_start_time < p.price_end_time)
WHERE u.usage_date >= current_date() - INTERVAL 30 DAYS
  AND u.usage_metadata.job_id IS NOT NULL
GROUP BY 1 ORDER BY est_cost_usd DESC;

-- Chargeback by tag
SELECT custom_tags['cost_center'] AS cost_center, SUM(usage_quantity) AS dbus
FROM system.billing.usage WHERE usage_date >= '2026-11-01' GROUP BY ALL;

-- Job failure rate and p90 duration per job (last 14 days)
SELECT job_id,
       count_if(result_state = 'FAILED') / count(*) AS failure_rate,
       percentile(timestampdiff(SECOND, period_start_time, period_end_time), 0.9) AS p90_seconds
FROM system.lakeflow.job_run_timeline
WHERE period_start_time >= current_date() - INTERVAL 14 DAYS
GROUP BY job_id ORDER BY failure_rate DESC;

-- Who changed permissions on a table?
SELECT event_time, user_identity.email, action_name, request_params
FROM system.access.audit
WHERE service_name = 'unityCatalog' AND action_name IN ('updatePermissions')
  AND request_params.securable_full_name = 'prod.sales.orders'
ORDER BY event_time DESC;

-- Slowest queries yesterday
SELECT statement_id, executed_by, total_duration_ms, read_bytes, statement_text
FROM system.query.history
WHERE start_time >= current_date() - INTERVAL 1 DAY
ORDER BY total_duration_ms DESC LIMIT 20;
```

### Use Cases

- FinOps dashboard: daily DBUs by SKU, team (tags), and job; alert on spikes.
- Security audit: list every `getTable`/`commandSubmit` on PII tables.
- Reliability: SLA report from job run timelines; alert when failure rate > 5%.
- Optimization: verify predictive optimization activity.

### When NOT to

- Real-time alerting within seconds → use job notifications/webhooks (system tables lag).
- Per-row data-quality checks → expectations/quality monitoring.

### Why It's Important

- **Exam:** Professional 4.1 names billing, compute, access, lakeflow explicitly; 8.1 includes system
  tables as a diagnostics source.

### Pricing

Querying system tables uses your compute; data itself is provided by Databricks.

### Hands-on Lab

Query `system.billing.usage` and `system.lakeflow.job_run_timeline` (if enabled in your edition),
build a small AI/BI dashboard, and add an alert on daily DBUs. See
[Professional Domain 4 labs](domain-4-monitoring-and-alerting/labs.md).

### Exam Tips

- Cost → `system.billing.usage` (+ `list_prices` for $); attribution via `usage_metadata` & `custom_tags`.
- Audit "who did what" → `system.access.audit`.
- Job/task run history & durations → `system.lakeflow.job_run_timeline` / `job_task_run_timeline`.
- Lineage → `system.access.table_lineage` / `column_lineage`.
- Slow SQL → `system.query.history` (then query profile).

### Related Terms

[Monitoring & alerts](../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Lineage & tags](../../01-databricks-fundamentals/unity-catalog/lineage-tags-and-discovery.md) ·
[Compute & cost](../../01-databricks-fundamentals/platform/compute-options.md)


## Monitoring & Alerting — Jobs UI, Run History, Pipeline Event Logs, Lakehouse/SQL Alerts, Notifications, Data Quality Monitoring

> **Appears in:** [Associate](../data-engineer-associate/README.md) Sections 6.1 (run history trends vs baselines), 6.2 (Jobs UI: statuses, task graph, upstream blockers, run times, failure rates) · [Professional](README.md) Sections 4.2–4.5 (APIs/CLI/SDK, event logs, lakehouse alerts, Jobs UI/API)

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
[Associate Domain 6 labs](../data-engineer-associate/domain-6-troubleshooting-monitoring-optimization/labs.md).

### Exam Tips

- Find the root task in a failed DAG → **Graph view**: first **Failed** task; downstream are
  **Upstream failed**.
- Spot intermittent failures/slowdowns across runs → **matrix view** / duration history.
- Pipeline expectation metrics & errors → **event log**.
- Threshold on a query result → **alert** (can be a job task).

### Related Terms

[System tables](../../01-databricks-fundamentals/observability/system-tables.md) · [Lakeflow Jobs](../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) ·
[Expectations](../../01-databricks-fundamentals/pipelines/data-quality-expectations.md) · [CLI/SDK/API](../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md)


## Databricks CLI, Python SDK & REST API — Automating and Monitoring Jobs, Pipelines, and Workspace Assets

> **Appears in:** [Associate](../data-engineer-associate/README.md) Section 5.4 (CLI to validate, deploy, manage bundles and workspace assets in CI/CD) · [Professional](README.md) Sections 1.5 (create/automate jobs via UI, API, CLI), 4.2 (REST APIs, CLI, SDK to monitor jobs and pipelines), 4.5 (Jobs API)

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
[Professional Domain 4 labs](domain-4-monitoring-and-alerting/labs.md).

### Exam Tips

- CI/CD auth → **service principal + OAuth M2M**.
- Bundles are deployed with the **CLI** (`databricks bundle ...`).
- Run status fields: `life_cycle_state` + `result_state`.
- Re-run failed tasks via API → **runs/repair**.

### Related Terms

[Bundles](../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Lakeflow Jobs](../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) ·
[System tables](../../01-databricks-fundamentals/observability/system-tables.md)


---

# Part 5 — Section 5: Cost & Performance Optimization (15%)

## Section guide


~9 questions — second-largest. It asks: **"Can you make tables and queries fast and cheap by
choosing the right Delta features (managed tables, predictive optimization, liquid clustering,
deletion vectors, CLUSTER BY AUTO, disk cache, Change Data Feed) and by reading query profiles?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Managed table** | A table whose files Unity Catalog stores and manages; dropping it deletes the data. | Simplest option; gets predictive optimization and other automatic features. |
| **Predictive optimization** | Databricks automatically running OPTIMIZE, VACUUM and statistics collection on Unity Catalog managed tables. | No maintenance jobs to schedule; tables stay fast and cheap. |
| **Liquid clustering** | Delta's way of physically grouping rows with similar key values, adjustable at any time. | Lets queries skip files that can't match a filter — replaces partitioning and Z-ORDER for most tables. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Change Data Feed (CDF)** | A Delta feature that records row-level inserts, updates and deletes for each table version. | Lets downstream jobs process only what changed instead of the whole table. |
| **OPTIMIZE** | A command that compacts many small files into fewer large ones (and applies clustering). | Faster reads; fixes the "small files problem". |
| **VACUUM** | A command that deletes data files no longer referenced by the table (older than the retention period, 7 days by default). | Saves storage cost and physically removes deleted data (privacy) — but limits time travel. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Query profile** | A visual breakdown of how a SQL query ran: operators, time, rows, spill. | Finding why a SQL query is slow. |
| **Data skipping** | Using min/max statistics per file to avoid reading files that can't contain matching rows. | Makes filtered queries read far less data. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Parquet** | A columnar file format (stores data column by column, compressed). | Fast analytics — queries read only the columns they need. Delta tables are made of Parquet files. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **SQL warehouse** | Compute built specifically for SQL queries and BI dashboards. | Serving analysts and BI tools fast and cheaply, with automatic scaling for many users. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Broadcast join** | Sending a small table to every worker so a join needs no shuffle of the big table. | Makes joins of big-with-small tables much faster. |
<!-- terms:end -->

### Why this section is shaped the way it is

Performance on Databricks is mostly about **bytes read and bytes shuffled**, and maintenance cost is
mostly about **people scheduling OPTIMIZE/VACUUM**. The exam wants the modern, automatic answer:
managed tables + predictive optimization + liquid clustering, deletion vectors for update-heavy
tables, CDF for incremental downstream, and a query-profile-driven diagnosis. Distractors are legacy
or manual (Hive partitioning on high-cardinality keys, scheduled ZORDER jobs, full table re-reads).

### Plain-English analogies

- **Liquid clustering** = a librarian continuously re-shelving by your chosen keys; you can change
  the keys any time.
- **Deletion vectors** = sticky notes saying "ignore line 517" instead of reprinting the page.
- **Disk cache** = keeping a photocopy of frequently read pages at your desk.
- **CDF** = the bank's "changes since last statement" report.
- **Query profile** = an X-ray of the query.

Docs: [`table-layout-and-optimization.md`](../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) ·
[`change-data-feed-and-uniform.md`](../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md) ·
[`performance-tuning-and-spark-ui.md`](../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) ·
[`databricks-sql.md`](../../01-databricks-fundamentals/platform/databricks-sql.md) ·
[`object-model-and-securables.md`](../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md)

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Spark UI — stage detail and task metrics (finding skew and spill)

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

#### Figure 2 — The query profile — operator-level details

![Query profile details](https://docs.databricks.com/aws/en/assets/images/query-profile-details-432767aba97d9a4a5fb7d5d7c8a396f4.png)

*Source: [Databricks docs — sql/user/queries/query-profile](https://docs.databricks.com/aws/en/sql/user/queries/query-profile)*

**How to read it, step by step**

1. **See query profile** opens a graph (tree) of **operators**: scans, filters, joins, aggregations, exchanges (shuffles).
2. Each node shows **time spent, rows in/out, memory, spill**; the most expensive nodes are highlighted.
3. Click a **scan** node to see files read vs pruned; click a **join** to see the strategy (broadcast vs shuffle hash/sort-merge).

**What it means for you:** This is the SQL-warehouse equivalent of the Spark UI's SQL tab. Look for the fattest node: a full scan (add clustering / filters), a huge shuffle (skew or missing broadcast), or spill to disk (more memory / fix skew).

**Exam angle:** Professional §4–5: identify **spill, skew, exploding joins, missing pruning** from the query profile.

#### Figure 3 — Predictive optimization in a table's History tab

![Catalog Explorer History tab with run-type dropdown showing automatic runs and a skipped VACUUM](https://docs.databricks.com/aws/en/assets/images/po-skip-reasons-run-type-dropdown-690fd44f570ac1a502d866351e6d611f.png)

*Source: [Databricks docs — optimizations/predictive-optimization](https://docs.databricks.com/aws/en/optimizations/predictive-optimization)*

**How to read it, step by step**

1. In **Catalog Explorer → table → History**, the run-type dropdown filters **All runs / Automatic runs / Manual runs**.
2. *Automatic runs* are operations predictive optimization performed for you (OPTIMIZE, VACUUM, ANALYZE).
3. A row marked **Not applied** in the *Operation* column means predictive optimization evaluated the table but skipped the operation.

**What it means for you:** Predictive optimization removes the chore of scheduling OPTIMIZE/VACUUM jobs on Unity Catalog **managed** tables; the History tab is how you audit what it did.

**Exam angle:** Professional §5: predictive optimization = **managed tables only**, runs on serverless, enabled at account/catalog/schema level; check `system.storage.predictive_optimization_operations_history`.

#### Figure 4 — Creating classic compute — the simple compute form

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

### 5.1 — Managed tables + Predictive Optimization + Liquid Clustering reduce maintenance

```mermaid
flowchart LR
    MT["UC managed table"] --> PO["Predictive optimization<br/>auto OPTIMIZE · VACUUM · ANALYZE"]
    MT --> LC["Liquid clustering / CLUSTER BY AUTO<br/>incremental, keys changeable"]
    PO --> R["No maintenance jobs to write,<br/>schedule, or monitor"]
    LC --> R
    PO --> H["system.storage.predictive_optimization_operations_history"]
```

### 5.2 — Choose an optimization for an access pattern

| Access pattern | Choose | Why |
|---|---|---|
| Frequent small `UPDATE`/`DELETE`/`MERGE` touching few rows per file | **Deletion vectors** | Avoid rewriting whole files (merge-on-read) |
| Known frequent filters/joins on 1–4 columns (incl. high cardinality) | **Liquid clustering** `CLUSTER BY (cols)` | Data skipping, incremental, changeable |
| Filters vary / unknown / many teams; UC managed table | **`CLUSTER BY AUTO`** | Keys chosen & evolved from workload (needs PO) |
| Upserts by key + selective reads by key | Liquid clustering on key **+** deletion vectors | Both |
| Small table (< ~1 GB) | Nothing special | Overhead > benefit |

### 5.3 — Delta (disk) cache

Automatic local-SSD caching of remote Parquet/Delta data for **repeated reads** of the same data
(dashboards, iterative analysis). Different from `df.cache()` (memory, manual, session-scoped) and
from the SQL **result cache** (identical query results). Best on storage-optimized/SSD instances and
SQL warehouses; invalidated automatically when files change.

### 5.4 — Change Data Feed for incremental downstream

```mermaid
flowchart LR
    S[(silver.orders<br/>delta.enableChangeDataFeed=true)] -->|"readChangeFeed / table_changes<br/>_change_type: insert, update_preimage,<br/>update_postimage, delete"| P["incremental MERGE into gold<br/>(only changed keys)"]
    P --> G[(gold.order_status)]
```

Process only changed rows instead of re-reading the full table; captures updates **and deletes**;
starts recording **after** enabling; retained per VACUUM.

### 5.5 — Query profile: data-skipping gaps, join strategies, shuffles

| Profile signal | Meaning | Action |
|---|---|---|
| Scan: files read ≈ total, **pruned ≈ 0** for a selective filter | Data-skipping gap | Cluster on filter columns; ensure stats on those columns; avoid functions on filter columns |
| `SortMergeJoin` with a tiny side | Missed broadcast | Broadcast hint / threshold; check stats (`ANALYZE`) |
| Large **Exchange** bytes | Shuffle-heavy | Filter/aggregate earlier, broadcast, cluster both sides on join key |
| Spill on aggregate/sort/join | Memory pressure | Bigger warehouse/instances, more partitions |
| One task/partition dominating | Skew | AQE skew handling, salting |
| High "bytes read from cache" | Disk cache working | — |

### 5.6 — Liquid clustering vs partitioning vs ZORDER

| | Partitioning | ZORDER | Liquid clustering |
|---|---|---|---|
| Good for | Huge tables, low-cardinality, always-filtered column (≥1 GB/partition) | Multi-column skipping on legacy tables | **Default for new tables** of any size where filters are known |
| High-cardinality | ❌ | ✅ | ✅ |
| Change keys | Rewrite | Re-run (full) | `ALTER TABLE … CLUSTER BY` |
| Incremental | — | ❌ | ✅ |
| Combinable | with ZORDER | with partitions | ❌ neither |
| Small files risk | High if over-partitioned | — | Low |

### Worked scenarios

1. **400 managed tables; team spends hours scheduling OPTIMIZE/VACUUM.** → Enable **predictive
   optimization** (managed tables).
2. **Hourly MERGE updates 0.05% of rows; each MERGE rewrites many files.** → **Deletion vectors** (+
   liquid clustering on merge key).
3. **Ad-hoc analysts filter by different columns every week on a UC managed table.** → **`CLUSTER BY
   AUTO`**.
4. **Table partitioned by `customer_id` (2M partitions) is slow.** → Re-create with **liquid
   clustering** on `customer_id`.
5. **Dashboard reads the same 200 GB gold table 1,000 times a day.** → Benefit from **disk cache**
   (SQL warehouse) / result cache.
6. **Gold must be updated with only rows that changed in silver, including deletes.** → **CDF** +
   MERGE.
7. **Query profile shows files pruned 3 of 9,000 for `WHERE event_date = …`.** → Data-skipping gap →
   cluster by `event_date`.
8. **Profile shows SortMergeJoin with a 5 MB dimension.** → Broadcast.

### Common traps

| Trap | Reality |
|---|---|
| ZORDER a liquid-clustered table | Not allowed |
| CLUSTER BY AUTO on external tables | Requires managed + PO |
| Deletion vectors physically delete | They mark; purge with REORG/OPTIMIZE, then VACUUM |
| CDF backfills history | Only from enable time |
| Disk cache = `df.cache()` | Different mechanisms |

### Must-know checklist

- [ ] PO operations & scope (managed tables)
- [ ] DV vs LC vs AUTO decision table
- [ ] Disk cache vs Spark cache vs result cache
- [ ] CDF metadata columns & usage
- [ ] Query profile signals → actions
- [ ] LC vs partitioning vs ZORDER comparison

Labs: [`labs.md`](domain-5-cost-and-performance-optimization/labs.md) · Practice: [`../practice-questions/domain-5-questions.md`](practice-questions/domain-5-questions.md)


## Table Layout & Optimization — Partitioning, Z-Order, Liquid Clustering, CLUSTER BY AUTO, OPTIMIZE, VACUUM, Deletion Vectors, Predictive Optimization, Disk Cache

> **Appears in:** [Associate](../data-engineer-associate/README.md) Section 6.4 (liquid clustering, predictive optimization) · [Professional](README.md) Sections 5.1, 5.2, 5.3, 5.6, 9.1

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
profile. Steps: [Professional Domain 5 labs](domain-5-cost-and-performance-optimization/labs.md).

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


> See also **Change Data Feed (CDF), UniForm & Apache Iceberg on Databricks** (included earlier in this guide) — [`change-data-feed-and-uniform.md`](../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md)

## Performance Tuning, Spark UI & Query Profile — Skew, Shuffle, Spill, Joins, Caching, OOM, Diagnostics

> **Appears in:** [Associate](../data-engineer-associate/README.md) Sections 3.5 (tuning parameters, re-measure), 6.3 (skew/shuffle/spill from stage metrics), 6.5 (OOM) · [Professional](README.md) Sections 5.3, 5.5 (query profile: skipping gaps, join strategies, shuffles), 8.1 (Spark UI, cluster logs, system tables, query profiles)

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
[Associate Domain 6 labs](../data-engineer-associate/domain-6-troubleshooting-monitoring-optimization/labs.md).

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


---

# Part 6 — Section 6: Ensuring Data Security and Compliance (8%)

## Section guide


~5 questions. It asks: **"Can you enforce least privilege, apply tag-driven ABAC at scale,
de-identify personal data with the right technique, build pipelines that detect and mask PII in
batch and streaming, and physically purge data to meet retention and erasure rules?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Privilege / GRANT** | A permission (e.g. `SELECT`, `MODIFY`, `USE CATALOG`) given to a user, group or service principal with `GRANT`. | Controls who can see or change which data. |
| **ABAC** | Attribute-based access control — policies driven by tags (e.g. any column tagged `pii`). | Secure many tables at once by tagging instead of writing per-table rules. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **PII** | Personally identifiable information (names, emails, IDs). | Must be protected and deletable on request (GDPR/CCPA). |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Change Data Feed (CDF)** | A Delta feature that records row-level inserts, updates and deletes for each table version. | Lets downstream jobs process only what changed instead of the whole table. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Principal / service principal** | A principal is any identity (user, group, service principal). A service principal is a non-human identity for automation. | Production jobs should run as a service principal, not a person. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **External location** | A Unity Catalog object pairing a cloud storage path with a storage credential. | Controls who may read/write files or create tables at that path. |
| **Repair run** | Re-running only the failed tasks of a job run (and their dependents). | Recover quickly without redoing successful work. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
<!-- terms:end -->

### Why this section is shaped the way it is

Privacy law turns into engineering requirements: who can see what, what form identifiers take, and
when data must physically disappear. Distractors confuse pseudonymization with anonymization, think
`DELETE` alone satisfies erasure, or solve "at scale" with per-table views.

### Plain-English analogies

- **Least privilege** = staff badges that open only the rooms their job needs.
- **ABAC with governed tags** = "every drawer labelled *confidential* locks automatically for
  everyone outside Legal".
- **Salted hash** = a nickname everyone can use consistently, nobody can reverse.
- **Token vault** = a coat check — the ticket means nothing without the counter.
- **Generalization** = saying "30s, Metro Manila" instead of "37, 1634 Taguig".
- **Erasure** = shredding every copy, including the archive boxes (old versions) and the photocopy
  tray (CDF).

Docs: [`privileges-and-access-control.md`](../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) ·
[`row-filters-column-masks-and-abac.md`](../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) ·
[`data-privacy-pii-and-compliance.md`](../../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md) ·
[`table-layout-and-optimization.md`](../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) ·
foundation [`09-data-quality-governance-security.md`](../../00-foundations/09-data-quality-governance-security.md)

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Blueprint — deleting a person's records across bronze/silver/gold

![How to delete records across a medallion architecture](https://docs.databricks.com/aws/en/assets/images/gdpr-get-started-blueprint-a8da55507f99ccdab28552fc3f6ed641.png)

*Source: [Databricks docs — security/privacy/gdpr-delta](https://docs.databricks.com/aws/en/security/privacy/gdpr-delta)*

**How to read it, step by step**

1. **Find:** identify every table containing the user's data (use lineage and tags such as `pii`).
2. **Delete at the source layer** (`DELETE FROM bronze WHERE user_id = …`).
3. **Propagate:** downstream tables must also lose the rows — materialized views recompute; streaming tables need special handling.
4. **Purge physically:** Delta deletes are logical until **VACUUM** removes the old data files (and deletion vectors are purged with `REORG … APPLY (PURGE)`).

**What it means for you:** A right-to-be-forgotten request is only complete when the bytes are gone from storage — not merely hidden from the latest version via time travel.

**Exam angle:** Professional §6: DELETE + **VACUUM** (respect retention) to physically remove data; consider shorter retention for PII tables.

#### Figure 2 — How a Databricks Clean Room works

![Clean rooms simple architecture and flow, with output tables](https://docs.databricks.com/aws/en/assets/images/clean-rooms-flow-output-e68cf079658e82c4fee80501d998a4ce.png)

*Source: [Databricks docs — clean-rooms](https://docs.databricks.com/aws/en/clean-rooms/)*

**How to read it, step by step**

1. Two (or more) **collaborators** each add their own data assets to a shared **clean room** — neither sees the other's raw rows.
2. Approved **notebooks** run inside the clean room on serverless compute against the combined data.
3. Results are written to **output tables** that are shared back only to the designated collaborator.

**What it means for you:** Clean rooms answer *"we want to join our customer lists to measure overlap, but neither side may see the other's data"* — privacy-safe collaboration built on OpenSharing.

**Exam angle:** Associate §7 / Professional §6: privacy-preserving joint analysis → **Clean Rooms**; plain read-only distribution → **OpenSharing**.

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

### 6.1 — Least-privilege ACLs (UC objects & workspace resources)

| Principal | Least privilege |
|---|---|
| Analysts | `USE CATALOG`, `USE SCHEMA`, `SELECT` on gold schema |
| Ingestion SP | `USE`, `MODIFY`, `SELECT` on bronze; `READ VOLUME` on landing; `READ FILES` on external location |
| Transform SP | `SELECT` bronze/silver, `MODIFY` silver/gold |
| On-call engineer | Job: `CAN MANAGE RUN` (run/cancel/repair) — not `CAN MANAGE` |
| Report viewers | Job/dashboard: `CAN VIEW`; warehouse: `CAN USE` |
| Developers | Cluster: `CAN ATTACH TO`/`CAN RESTART`; no prod catalog MODIFY |

### 6.2 — ABAC with governed tags

```mermaid
flowchart LR
    CL["Data classification<br/>(auto PII detection)"] --> TG["Governed tags<br/>pii=email|phone|ssn"]
    TG --> POL["Policies at catalog/schema:<br/>COLUMN MASK fn TO users EXCEPT pii_readers<br/>ROW FILTER fn TO regional groups"]
    POL --> ALL["All matching tables/columns —<br/>current & future"]
```

Governed tags (controlled keys/values, permissioned assignment) are required for policies; policies
inherit by scope; new objects with matching tags are covered automatically.

### 6.3 — Anonymization & pseudonymization

| Need | Technique | Reversible | GDPR status |
|---|---|---|---|
| Consistent join key, not reversible | **Salted hash** (`sha2(concat(x, secret_salt),256)`) | ❌ (but linkable) | Pseudonymous → still personal data |
| Authorized re-identification | **Tokenization** (vault) / encryption | ✅ | Pseudonymous |
| Remove field entirely | **Suppression** | ❌ | Minimisation |
| Reduce precision | **Generalization** (age bands, ZIP prefix, month of birth) | ❌ | Toward anonymous (with k-anonymity) |
| Hide at query time by role | **Masking** (column mask / ABAC) | n/a | Access control |

### 6.4 — Compliant pipelines that detect & mask PII (batch and streaming)

```mermaid
flowchart LR
    B["bronze (restricted)"] -->|"streaming table:<br/>hash ids, ai_mask free text,<br/>drop raw PII columns"| S["silver (pseudonymous)"]
    S --> G["gold (aggregated)"]
    X["expectation:<br/>NOT body RLIKE email-regex<br/>→ DROP / quarantine"] -.-> S
    U["UC functions for masking logic<br/>(shared by batch & streaming)"] -.-> S
```

- Same masking functions (UC functions) used in streaming tables and batch jobs.
- Expectations assert no raw PII leaks downstream.
- Classification tags + ABAC as defence in depth.

### 6.5 — Purging for retention & erasure

Sequence: **DELETE** rows in every table (bronze/silver/gold, feature tables, vault) → **`REORG TABLE
… APPLY (PURGE)`** if deletion vectors → **`VACUUM`** after retention (default 7 days; configure so
total time meets legal deadline) → verify; remember **CDF files**, **shallow clones**, **deep-clone
backups**, **shares/exports**. Retention: scheduled `DELETE WHERE date < cutoff` + vacuum (predictive
optimization can run VACUUM for managed tables). Crypto-shredding: delete a per-user key/token mapping.

### Worked scenarios

1. **Marketing must join customers across systems without seeing emails.** → Salted **hash** of
   normalized email as join key.
2. **Fraud team occasionally needs original card holder for confirmed cases.** → **Tokenization** with
   restricted vault.
3. **Publish dataset with ages and ZIPs but reduce re-identification risk.** → **Generalize** age bands
   & ZIP prefixes; suppress rare combinations.
4. **Mask all PII columns across 5,000 tables, including ones created next month.** → Governed tags +
   **ABAC** policy at catalog level.
5. **Erasure request; table has deletion vectors and CDF.** → DELETE → REORG PURGE → VACUUM; account for
   CDF files and downstream copies.
6. **On-call engineer must restart failed runs but not edit job config.** → `CAN MANAGE RUN`.
7. **Free-text support notes contain phone numbers; must be removed in streaming silver.** → `ai_mask`
   / regex redaction in a streaming table + expectation.

### Common traps

| Trap | Reality |
|---|---|
| Hashing = anonymization | Pseudonymization (still personal data) |
| DELETE satisfies erasure | Old files remain until VACUUM (and DVs need purge) |
| ABAC uses any tag | Requires **governed** tags |
| CAN MANAGE for on-call | Too broad — CAN MANAGE RUN |

### Must-know checklist

- [ ] Least-privilege grants for each persona (UC + workspace ACLs)
- [ ] ABAC + governed tags mechanics
- [ ] Hash vs token vs encryption vs generalize vs suppress vs mask
- [ ] PII-safe streaming patterns
- [ ] DELETE → PURGE → VACUUM; CDF/clones/backups considerations

Labs: [`labs.md`](domain-6-data-security-and-compliance/labs.md) · Practice: [`../practice-questions/domain-6-questions.md`](practice-questions/domain-6-questions.md)


## Unity Catalog Privileges & Access Control — GRANT, REVOKE, DENY, Inheritance, Ownership, Principals

> **Appears in:** [Associate](../data-engineer-associate/README.md) Section 7.2 (GRANT/REVOKE/DENY for users, groups, service principals at the right hierarchy level) · [Professional](README.md) Sections 6.1 (least privilege), 7.2 (permission inheritance)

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
[Associate Domain 7 labs](../data-engineer-associate/domain-7-governance-and-security/labs.md).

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

> **Appears in:** [Associate](../data-engineer-associate/README.md) Sections 7.3 (column masking, row-level security by group), 7.4 (UC ABAC policies) · [Professional](README.md) Sections 6.2 (ABAC with governed tags at scale), 6.4 (mask PII in pipelines)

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
[Associate Domain 7 labs](../data-engineer-associate/domain-7-governance-and-security/labs.md).

### Exam Tips

- Group-based logic → `is_account_group_member('group')` (account-level groups).
- Row filter = `ALTER TABLE ... SET ROW FILTER f ON (col)`; mask = `ALTER COLUMN c SET MASK f`.
- "Centrally, across many tables, driven by classification tags" → **ABAC policy + governed tags**.
- Dynamic views protect only the view; users with base-table SELECT bypass them.

### Related Terms

[Privileges](../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Tags & discovery](../../01-databricks-fundamentals/unity-catalog/lineage-tags-and-discovery.md) ·
[Data privacy & PII](../../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md) ·
[UDFs](../../01-databricks-fundamentals/spark/udfs-and-functions.md)


## Data Privacy, PII & Compliance on Databricks — Anonymization, Pseudonymization, PII Detection & Masking in Pipelines, GDPR Erasure, Retention & Purging

> **Appears in:** [Professional](README.md) Sections **6.3** (hashing, tokenization, suppression, generalization), **6.4** (compliant batch & streaming pipelines that detect and mask PII), **6.5** (purging strategies for retention/deletion e.g. GDPR erasure using Delta Lake and UC) · [Associate](../data-engineer-associate/README.md) Section 7 (context)
> *Concepts first: [`../../00-foundations/09-data-quality-governance-security.md`](../../00-foundations/09-data-quality-governance-security.md).*

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **PII** | Personally identifiable information (names, emails, IDs). | Must be protected and deletable on request (GDPR/CCPA). |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **ABAC** | Attribute-based access control — policies driven by tags (e.g. any column tagged `pii`). | Secure many tables at once by tagging instead of writing per-table rules. |
| **Change Data Feed (CDF)** | A Delta feature that records row-level inserts, updates and deletes for each table version. | Lets downstream jobs process only what changed instead of the whole table. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Databricks SQL** | Databricks' data-warehouse experience: SQL editor, warehouses, dashboards, alerts. | Analytics and BI directly on lakehouse tables. |
| **Secret** | A securely stored value (password, token) read in code with `dbutils.secrets.get`. | Keeps credentials out of code and logs. |
| **Row filter / column mask** | Functions attached to a table that hide rows or mask column values depending on who is querying. | Fine-grained security (e.g. each region sees only its rows; only HR sees salaries). |
| **UDF** | User-defined function — your own function callable in SQL or DataFrames. | Custom logic Spark doesn't have built in (prefer built-ins when possible — they're faster). |
| **AI Functions** | SQL functions that call large language models (e.g. `ai_query`, `ai_classify`, `ai_summarize`). | Enriching text data inside pipelines and queries. |
| **Expectation** | A data-quality rule on a pipeline dataset (e.g. `id IS NOT NULL`) with an action: warn, drop row, or fail. | Catching bad data automatically and measuring quality every run. |
| **Streaming table** | A Delta table fed by a stream; each run processes only new input rows. | Incremental ingestion (append-only or CDC) with exactly-once guarantees. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
<!-- terms:end -->

### Definition

Privacy engineering on Databricks combines **transformations** that de-identify data (hash, token,
generalize, suppress, encrypt), **governance** that restricts access (UC masks/filters/ABAC,
classification tags), and **lifecycle operations** that physically delete data to honour
retention and erasure requests (Delta `DELETE` → deletion-vector purge → `VACUUM`, across all
layers, plus CDF/history considerations).

### Plain-English Analogy

Shredding a customer's file isn't done when you remove it from the **index card** (logical delete).
Copies sit in the **archive boxes** (old Delta file versions), the **photocopy tray** (change data
feed), and other **departments** (silver, gold, shares). GDPR erasure means finding and shredding
every copy — and being able to prove it.

### How It Works — PII-aware medallion

```mermaid
flowchart LR
    SRC[Sources] --> BR["bronze (restricted)<br/>raw incl. PII<br/>short retention"]
    BR -->|"detect & classify PII<br/>(tags / ai_mask / regex)"| SV["silver<br/>pseudonymized keys (salted hash / token)<br/>generalized quasi-identifiers"]
    SV --> GD["gold<br/>aggregates; no direct identifiers"]
    VAULT[("token vault / lookup<br/>(highly restricted)")] -.-> SV
    ABAC["UC ABAC: mask columns tagged pii<br/>except pii_readers"] -.-> BR & SV
    ER["Erasure request"] --> DEL["DELETE in bronze/silver/gold + vault<br/>→ REORG PURGE (DVs) → VACUUM"]
```

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Blueprint — deleting a person's records across bronze/silver/gold

![How to delete records across a medallion architecture](https://docs.databricks.com/aws/en/assets/images/gdpr-get-started-blueprint-a8da55507f99ccdab28552fc3f6ed641.png)

*Source: [Databricks docs — security/privacy/gdpr-delta](https://docs.databricks.com/aws/en/security/privacy/gdpr-delta)*

**How to read it, step by step**

1. **Find:** identify every table containing the user's data (use lineage and tags such as `pii`).
2. **Delete at the source layer** (`DELETE FROM bronze WHERE user_id = …`).
3. **Propagate:** downstream tables must also lose the rows — materialized views recompute; streaming tables need special handling.
4. **Purge physically:** Delta deletes are logical until **VACUUM** removes the old data files (and deletion vectors are purged with `REORG … APPLY (PURGE)`).

**What it means for you:** A right-to-be-forgotten request is only complete when the bytes are gone from storage — not merely hidden from the latest version via time travel.

**Exam angle:** Professional §6: DELETE + **VACUUM** (respect retention) to physically remove data; consider shorter retention for PII tables.

#### Figure 2 — Deletions flow through materialized views automatically

![Automatically handle deletions in materialized views](https://docs.databricks.com/aws/en/assets/images/gdpr-get-started-materialized-views-49ef8d8558e80e352f01c13905c91cd1.png)

*Source: [Databricks docs — security/privacy/gdpr-delta](https://docs.databricks.com/aws/en/security/privacy/gdpr-delta)*

**How to read it, step by step**

1. Delete rows in the source table.
2. On the next refresh the **materialized view** recomputes (incrementally or fully) and the rows disappear — no change to its definition.
3. No `skipChangeCommits`, no manual delete in the MV — the refresh handles it.
4. If the MV can be refreshed incrementally, only affected groups are recomputed; otherwise it fully recomputes.

**What it means for you:** MVs always reflect the current state of their sources, so upstream deletes flow through automatically — the easy case in a privacy deletion.

**Exam angle:** Professional §6: MVs handle upstream deletes; streaming tables do not.

#### Figure 3 — Why streaming tables need extra care

![Handle deletions in streaming tables](https://docs.databricks.com/aws/en/assets/images/gdpr-get-started-streaming-652c414cbfbbd63f66d68232609ef50d.png)

*Source: [Databricks docs — security/privacy/gdpr-delta](https://docs.databricks.com/aws/en/security/privacy/gdpr-delta)*

**How to read it, step by step**

1. A streaming table processes each source row **once** and appends; a later delete in the source is a *change*, not a new row.
2. A plain streaming read fails on non-append changes in its source.
3. The streaming read sees a commit that *removed* rows; by default it raises an error because it can't express a delete as an append.
4. You must choose: ignore those commits (`skipChangeCommits`) and delete downstream yourself, or full refresh.

**What it means for you:** Streaming tables assume append-only sources; deletes and updates break that assumption, so privacy deletions need a deliberate strategy.

**Exam angle:** Professional §2–3, §6: source has updates/deletes → `skipChangeCommits` or read the change data feed.

#### Figure 4 — Recommended: delete in source and target, read with skipChangeCommits

![Record deletion method that uses skipChangeCommits](https://docs.databricks.com/aws/en/assets/images/gdpr-get-started-streaming-update-76972933f9b61e77e8c1ce96c8974caf.png)

*Source: [Databricks docs — security/privacy/gdpr-delta](https://docs.databricks.com/aws/en/security/privacy/gdpr-delta)*

**How to read it, step by step**

1. Delete the user's rows from the **source** table and from the **streaming target** table directly.
2. Set `skipChangeCommits = true` on the streaming read so the stream ignores commits that only update/delete existing rows.
3. Order matters: delete downstream copies too, otherwise the target still holds the person's data.
4. After deleting, run **VACUUM** on each table so the old data files containing the rows are physically removed.

**What it means for you:** The stream keeps running uninterrupted; deletes are applied explicitly on both sides — the recommended approach when you can't afford to reprocess everything.

**Exam angle:** Professional §6: **skipChangeCommits** ignores non-append commits in a streaming source.

#### Figure 5 — Alternative: delete in source and fully refresh the streaming table

![Record deletion method that performs a full refresh on the streaming table](https://docs.databricks.com/aws/en/assets/images/gdpr-get-started-streaming-full-refresh-c9fea88bb8b364a2894e0241c2af1ca1.png)

*Source: [Databricks docs — security/privacy/gdpr-delta](https://docs.databricks.com/aws/en/security/privacy/gdpr-delta)*

**How to read it, step by step**

1. Delete from the source, then **full refresh** the streaming table — it reprocesses all source data from scratch.
2. A full refresh truncates the streaming table and resets its checkpoint, then reads the entire source again.
3. Because the source no longer contains the deleted rows, the rebuilt table doesn't either.
4. Downstream tables then need refreshing too.

**What it means for you:** Simple, but expensive for large tables and impossible if the source doesn't keep all history (e.g. Kafka retention has expired) — that's why the docs prefer `skipChangeCommits`.

**Exam angle:** Professional §6: full refresh only when reprocessing is affordable and the source is complete.

#### Figure 6 — End-to-end example — e-commerce medallion with a deletion request

![Example of deleting user records for an e-commerce company](https://docs.databricks.com/aws/en/assets/images/gdpr-get-started-example-85cf67f13fc0daf9181dc38bc59080ab.png)

*Source: [Databricks docs — security/privacy/gdpr-delta](https://docs.databricks.com/aws/en/security/privacy/gdpr-delta)*

**How to read it, step by step**

1. Bronze: raw orders/users; silver: cleaned users and orders; gold: aggregates.
2. The request flows: delete user in bronze/silver → refresh gold MVs → VACUUM.
3. Find the customer's rows via the `customer_id` key in every layer (lineage helps find all tables).
4. Delete in bronze and silver; streaming tables use `skipChangeCommits`; gold MVs refresh automatically.
5. Finally VACUUM to physically remove the files.

**What it means for you:** Shows the blueprint applied to a realistic set of tables — exactly the shape of a Professional scenario question.

**Exam angle:** Professional §6: recognise each step in a scenario question.
<!-- visuals:end -->

### Key Concepts

#### De-identification techniques in Databricks SQL / PySpark (Professional 6.3)

| Technique | SQL | Reversible | Notes |
|---|---|---|---|
| **Hashing (salted)** | `sha2(concat(lower(email), secret('pii','salt')), 256)` | ❌ | Deterministic → joinable pseudonym; salt prevents dictionary attacks; still personal data (pseudonymous) |
| **Tokenization** | Join to a token vault table / external tokenization service; `uuid()` tokens stored with mapping | ✅ via vault | Vault tightly restricted; erasure = delete vault entry (crypto-shredding style) |
| **Encryption** | `aes_encrypt(col, key)` / `aes_decrypt` with key from secrets | ✅ with key | Key management critical |
| **Masking (display)** | Column mask UDF; `mask(col)` function; `concat('***', right(phone,4))` | n/a | Query-time; data unchanged |
| **Suppression** | Drop column; `NULL` it; remove rare records | ❌ | Data minimisation |
| **Generalization** | `floor(age/10)*10`, `date_trunc('month', dob)`, `left(zip,3)` | ❌ | Reduces re-identification (k-anonymity) |
| **Redaction in text** | `regexp_replace(note, '[\\w.]+@[\\w.]+', '[EMAIL]')`, `ai_mask(text, array('email','phone'))` | ❌ | Unstructured fields |

```sql
SELECT
  sha2(concat(lower(trim(email)), secret('pii', 'salt')), 256) AS customer_key,     -- pseudonym
  concat(floor(age / 10) * 10, '-', floor(age / 10) * 10 + 9)  AS age_band,         -- generalization
  left(postal_code, 3)                                          AS postal_prefix,    -- generalization
  date_trunc('MONTH', birth_date)                               AS birth_month,
  ai_mask(support_note, array('person', 'email', 'phone'))     AS note_redacted,     -- AI function
  amount
FROM bronze.customers_raw;            -- name/email/phone columns suppressed (not selected)
```

#### Detecting PII (Professional 6.4)

| Method | How |
|---|---|
| **UC data classification** | Automatically scans tables, suggests/applies classification **tags** (email, phone, national ID…) → ABAC policies mask them |
| Regex rules | `rlike` patterns for emails, phone numbers, card numbers (Luhn) |
| AI functions | `ai_classify`, `ai_extract`, `ai_mask` on free text |
| Expectations | Fail/quarantine if PII appears where it must not (`EXPECT (NOT note RLIKE '<email-regex>')`) |

**Batch and streaming**: the same transformation functions apply in streaming tables (per
micro-batch) — e.g., a streaming silver table that hashes and redacts on the way in, so PII never
reaches downstream layers. Make masking logic a **UC function** reused by batch and streaming code.

```sql
CREATE OR REFRESH STREAMING TABLE silver_tickets (
  CONSTRAINT no_raw_email EXPECT (NOT body RLIKE '[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+') ON VIOLATION DROP ROW
)
AS SELECT ticket_id,
          main.sec.pseudonymize(email) AS customer_key,
          ai_mask(body, array('email','phone','person')) AS body
   FROM STREAM(bronze_tickets);
```

#### Purging & right to erasure (Professional 6.5)

```mermaid
sequenceDiagram
    participant Req as Erasure request (customer C42)
    participant Eng as Erasure job
    participant T as Delta tables (bronze/silver/gold)
    participant FS as Storage
    Req->>Eng: id = C42 (and its pseudonym key)
    Eng->>T: DELETE FROM each table WHERE customer_id/customer_key = ... (also vault)
    Note over T: Rows logically removed in new version<br/>old versions + DVs still contain data
    Eng->>T: REORG TABLE ... APPLY (PURGE)  (if deletion vectors enabled)
    Eng->>FS: VACUUM (after retention period, e.g. 7 days)
    Note over FS: Unreferenced files with C42 physically deleted
    Eng->>Eng: Record proof (audit table / system.access.audit)
```

Key considerations:

| Consideration | Why |
|---|---|
| Delete in **every** layer and derived table | Bronze, silver, gold, feature tables, snapshots, exports, shares |
| **Deletion vectors** | `DELETE` only marks rows; run `REORG TABLE t APPLY (PURGE)` to rewrite files |
| **VACUUM** retention | Data remains in old files until vacuum after `delta.deletedFileRetentionDuration` (default 7 days) — set retention to meet the legal deadline (e.g. ≤ 30 days total) |
| **Time travel / clones** | Shallow clones reference source files; deep clones/backups need their own deletes |
| **Change Data Feed** | `_change_data` files keep deleted values until vacuumed |
| **Streaming downstream** | Streams reading a table that receives deletes need CDF or `skipChangeCommits` — plan propagation (e.g., CDF-driven deletes to gold) |
| **Token vault / crypto-shredding** | Deleting the token mapping or encryption key makes pseudonymized data unlinkable |
| **Retention policies** | Scheduled `DELETE WHERE event_date < current_date() - INTERVAL 3 YEARS` + vacuum |
| Managed tables + predictive optimization | PO runs VACUUM automatically (on its schedule) — still verify retention window meets policy |

```sql
DELETE FROM main.silver.customers WHERE customer_id = 'C42';
DELETE FROM main.gold.customer_ltv WHERE customer_key = sha2(concat('c42@email.com', secret('pii','salt')), 256);
REORG TABLE main.silver.customers APPLY (PURGE);
VACUUM main.silver.customers;                    -- default retention 7 days
-- Retention policy
DELETE FROM main.bronze.web_logs WHERE event_date < current_date() - INTERVAL 13 MONTHS;
```

#### Governance side

- **Classification tags + ABAC** to mask PII everywhere by default.
- **Least privilege**: bronze PII schema restricted to the ingestion service principal.
- **Audit**: `system.access.audit` proves who accessed PII.
- **Clean Rooms / aggregated shares** for partner analysis without raw PII.

### Use Cases

- Marketing analytics on pseudonymous `customer_key` with no direct identifiers.
- Support ticket text redacted in a streaming pipeline.
- Monthly retention job deleting logs > 13 months, plus vacuum.
- GDPR erasure workflow orchestrated by a job with per-table deletes and verification queries.

### When NOT to

- Don't rely on unsalted hashes of low-entropy values (phone numbers) — brute-forceable.
- Don't consider data erased after `DELETE` alone.
- Don't set `VACUUM RETAIN 0 HOURS` casually — breaks concurrent readers; plan retention instead.

### Why It's Important

- **Exam:** Professional Section 6 (8%) is mostly this page; questions test technique selection and
  the DELETE → PURGE → VACUUM sequence.

### Hands-on Lab

Build a silver table with salted-hash keys and generalized ages, attach an email mask via ABAC-like
UDF, then perform an erasure: `DELETE`, `REORG ... PURGE`, `DESCRIBE HISTORY`, and try time travel
before/after `VACUUM` (with a short retention only in a sandbox). See
[Professional Domain 6 labs](domain-6-data-security-and-compliance/labs.md).

### Exam Tips

- Consistent, non-reversible join key → **salted hash**; reversible by authorized team → **token
  vault** or encryption.
- Reduce precision (age bands, ZIP prefix) → **generalization**; remove → **suppression**.
- Physically erase → `DELETE` + (`REORG PURGE` if DVs) + **`VACUUM`** after retention.
- Detect PII at scale → **data classification tags**; mask centrally → **ABAC**.

### Related Terms

[ABAC & masks](../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [Table maintenance](../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) ·
[CDF](../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md) · [AI functions](../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md)


---

# Part 7 — Section 7: Data Governance (5%)

## Section guide


~3 questions. It asks: **"Can you make data discoverable and understandable with Unity Catalog
metadata (tags, comments), and do you understand exactly how permissions inherit down the
catalog → schema → object hierarchy?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Privilege / GRANT** | A permission (e.g. `SELECT`, `MODIFY`, `USE CATALOG`) given to a user, group or service principal with `GRANT`. | Controls who can see or change which data. |
| **Genie** | Ask-in-plain-English interface that writes SQL against curated tables. | Self-service answers for non-SQL users. |
| **ABAC** | Attribute-based access control — policies driven by tags (e.g. any column tagged `pii`). | Secure many tables at once by tagging instead of writing per-table rules. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
<!-- terms:end -->

### Why this section is shaped the way it is

Governance at Professional level is less about syntax and more about **predicting effects**: if I
grant here, who can see what — today and for tables created tomorrow? And how do people *find* the
right, trusted table among thousands? Distractors over-grant (catalog-level SELECT exposing HR data),
under-grant (forgetting USE privileges), or confuse ungoverned tags with access control.

### Plain-English analogies

- **Inheritance** = a master key for a floor opens every room on that floor, including rooms built
  next year.
- **Comments & tags** = shelf labels and colored stickers in a supermarket; **certification** = the
  "staff pick" badge.

Docs: [`lineage-tags-and-discovery.md`](../../01-databricks-fundamentals/unity-catalog/lineage-tags-and-discovery.md) ·
[`privileges-and-access-control.md`](../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) ·
[`object-model-and-securables.md`](../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md)

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Unity Catalog lineage graph — overview

![Lineage overview](https://docs.databricks.com/aws/en/assets/images/uc-lineage-overview-96ca9004e65531e65b9dfdb4f30473d6.png)

*Source: [Databricks docs — data-governance/unity-catalog/data-lineage](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)*

**How to read it, step by step**

1. Open a table in **Catalog Explorer → Lineage → See lineage graph**.
2. **Nodes** are tables, views, ML model versions, external assets and file paths; **edges** show data flowing from upstream (left) to downstream (right).
3. Expand a node with **+** to walk further up or down the chain.

**What it means for you:** Lineage is captured **automatically** from queries run on Unity Catalog — no annotations needed. It answers "what breaks if I change this table?" and "where did this number come from?"

**Exam angle:** Associate §7 / Professional §7: lineage is automatic for Unity Catalog workloads, down to **column level**; queryable through `system.access.table_lineage` / `column_lineage`.

#### Figure 2 — Reference flow — Databricks-to-Databricks sharing

![Consume shared data from Databricks for Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-d2d-sharing-c6f63bc6e5f9e0a005d4e57f619cba31.png)

*Source: [Databricks docs — lakehouse-architecture/reference#consume-shared-data-from-databricks](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#consume-shared-data-from-databricks)*

**How to read it, step by step**

1. Provider and recipient are both Unity Catalog-enabled workspaces — possibly different accounts, regions or clouds.
2. The recipient is identified by its **metastore sharing identifier** (no token file).
3. The recipient mounts the share as a **catalog** and queries it like local tables; notebooks, volumes and models can be shared too.

**What it means for you:** D2D sharing is the most secure form: identity-based, auditable on both sides, and supports more asset types.

**Exam angle:** Exam keyword: *"recipient also uses Databricks with Unity Catalog"* → **Databricks-to-Databricks** sharing (sharing identifier), and cross-region sharing may incur egress cost.

#### Figure 3 — Reference flow — Lakehouse Federation (query in place)

![Lakehouse federation reference architecture for Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-lh-federation-61f3ad4b493bfa2a733bd4ad8f875060.png)

*Source: [Databricks docs — lakehouse-architecture/reference#lakehouse-federation](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#lakehouse-federation)*

**How to read it, step by step**

1. **External databases** (MySQL, PostgreSQL, Amazon Redshift, Snowflake…) stay where they are.
2. A **connection** (stored credentials) and a **foreign catalog** in Unity Catalog mirror their databases/tables as read-only objects.
3. Queries from SQL warehouses or notebooks are **pushed down** to the external system where possible; results come back without an ETL copy.

**What it means for you:** Federation is for *exploration, occasional joins and migration* — no pipeline to build. For heavy, repeated analytics you still ingest the data (Lakeflow Connect) so it runs at lakehouse speed.

**Exam angle:** Associate §7 / Professional §7: *"query a Postgres table from Databricks without copying it, governed by Unity Catalog"* → **Lakehouse Federation** (CREATE CONNECTION + CREATE FOREIGN CATALOG).
<!-- visuals:end -->

### 7.1 — Tags and comments for discoverability

```sql
COMMENT ON TABLE prod.sales.orders IS 'One row per order line. Source: ERP. Owner: Revenue Eng. Refreshed hourly.';
ALTER TABLE prod.sales.orders ALTER COLUMN net_amount COMMENT 'PHP, after discounts and returns';
ALTER TABLE prod.sales.orders SET TAGS ('domain'='sales', 'tier'='gold', 'certified'='true');
ALTER TABLE prod.crm.customers ALTER COLUMN email SET TAGS ('pii'='email');
SELECT * FROM prod.information_schema.table_tags WHERE tag_name = 'domain';
```

- Comments power Catalog Explorer search, Genie/AI assistance, and AI-generated docs suggestions.
- Tags enable filtering/search, cost attribution, classification, and (if **governed**) ABAC.
- Certified/deprecated badges steer users to trusted tables.

### 7.2 — Permission inheritance

```mermaid
flowchart TB
    C["GRANT SELECT ON CATALOG prod TO analysts"] --> S1["prod.sales.* (all tables, views)"]
    C --> S2["prod.hr.* ⚠️ also inherited"]
    C --> F["future schemas & tables ⚠️ automatically"]
    U["Still required to query: USE CATALOG prod + USE SCHEMA prod.sales<br/>(USE SCHEMA can also be granted at catalog level → inherited)"]
```

| Rule | Consequence |
|---|---|
| Privileges granted on a container apply to all **current and future** children | Grant at the narrowest container that matches the need |
| Inheritance flows **down only** | Table SELECT doesn't imply USE SCHEMA/CATALOG |
| You can't revoke an inherited privilege on a child | Restructure (separate schema/catalog) or use ABAC/DENY policies |
| Ownership confers full control of the object (and children for containers) | Owners should be groups |
| `BROWSE` lets users discover metadata without data access | Good for discoverability without exposure |
| Workspace-catalog bindings restrict where a catalog is visible | Environment isolation |

### Worked scenarios

1. **New analysts should automatically see every gold table created in future.** → Grant `USE SCHEMA,
   SELECT` on the **gold schema** (not each table).
2. **Granting SELECT at catalog level exposed HR tables.** → Inheritance; move HR to a separate
   catalog/schema and grant narrower.
3. **Users can't find the right revenue table among 40 similar ones.** → Comments, `tier`/`certified`
   tags, deprecate old ones.
4. **Let everyone see what tables exist without reading data.** → `BROWSE` privilege.
5. **Analyst has table SELECT but still gets denied.** → Missing USE CATALOG/USE SCHEMA.

### Common traps

| Trap | Reality |
|---|---|
| Revoke on one table carves an exception to a schema grant | Can't revoke inherited privilege |
| Tags restrict access | Only via ABAC policies with governed tags |
| SELECT implies USE | No |

### Must-know checklist

- [ ] COMMENT/TAG syntax & information_schema queries
- [ ] Inheritance rules incl. future objects
- [ ] BROWSE, ownership to groups, catalog bindings

Labs: [`labs.md`](domain-7-data-governance/labs.md) · Practice: [`../practice-questions/domain-7-questions.md`](practice-questions/domain-7-questions.md)


## Lineage, Tags, Comments & Discovery in Unity Catalog

> **Appears in:** [Professional](README.md) Section 7.1 (tags and comments for discoverability), 4.1 (lineage system tables) · [Associate](../data-engineer-associate/README.md) Section 7 (governance context)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Lineage** | An automatic record of which tables, columns, jobs and notebooks data flowed through. | Impact analysis, debugging bad data, compliance audits. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **System tables** | Read-only tables in the `system` catalog with Databricks' own operational data: billing, audit, lineage, job runs, queries. | Cost analysis, monitoring and auditing with plain SQL. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Securable** | Any object you can grant permissions on (catalog, schema, table, volume, function…). | The things access control applies to. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **ABAC** | Attribute-based access control — policies driven by tags (e.g. any column tagged `pii`). | Secure many tables at once by tagging instead of writing per-table rules. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Privilege / GRANT** | A permission (e.g. `SELECT`, `MODIFY`, `USE CATALOG`) given to a user, group or service principal with `GRANT`. | Controls who can see or change which data. |
| **Metastore** | The top-level Unity Catalog container for one region; holds catalogs. | Workspaces in a region attach to it so they share the same governed data. |
| **PII** | Personally identifiable information (names, emails, IDs). | Must be protected and deletable on request (GDPR/CCPA). |
<!-- terms:end -->

### Definition

- **Comments** are human-readable descriptions on catalogs, schemas, tables, and columns.
- **Tags** are key/value labels (e.g. `domain=finance`, `pii=email`, `certified=true`) on
  securable objects and columns; **governed tags** have centrally controlled keys/values and
  assignment permissions.
- **Lineage** is the automatically captured graph of which tables/columns, notebooks, jobs,
  pipelines, and dashboards read from and write to which others.
- **Discovery** is finding trustworthy data — via **Catalog Explorer** search, tags, comments,
  popularity, certifications, and AI-generated descriptions.

### Plain-English Analogy

A **supermarket**: comments are the product descriptions on the shelf label; tags are the
colored stickers ("organic", "contains nuts", "store brand"); lineage is the **supply-chain
record** — which farm, which factory, which truck; discovery is the store directory and search
kiosk that lets you find "organic, gluten-free pasta" in seconds.

### Purpose

Without metadata, people can't find data, don't trust it, and duplicate it. Lineage answers impact
analysis ("what breaks if I drop this column?") and root-cause ("why is this number wrong?").
Tags also drive **policy** (ABAC) and **cost attribution**.

### How It Works

```mermaid
flowchart LR
    src[(bronze.orders_raw)] -->|"pipeline: sales_etl"| s[(silver.orders)]
    cust[(silver.customers)] -->|"notebook: build_gold"| g[(gold.revenue_by_segment)]
    s -->|"notebook: build_gold"| g
    g --> d[AI/BI dashboard:<br/>Exec Revenue]
    g --> m[Model: churn_v3]
    classDef t fill:#eef,stroke:#88a
```

Lineage is captured **automatically** at runtime for queries running on UC-enabled compute —
table-level and **column-level** — across SQL, Python, Scala, pipelines, and jobs. It's visible in
Catalog Explorer's **Lineage** tab and queryable in system tables
(`system.access.table_lineage`, `system.access.column_lineage`).

<!-- visuals:start -->
### What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

#### Figure 1 — Unity Catalog lineage graph — overview

![Lineage overview](https://docs.databricks.com/aws/en/assets/images/uc-lineage-overview-96ca9004e65531e65b9dfdb4f30473d6.png)

*Source: [Databricks docs — data-governance/unity-catalog/data-lineage](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)*

**How to read it, step by step**

1. Open a table in **Catalog Explorer → Lineage → See lineage graph**.
2. **Nodes** are tables, views, ML model versions, external assets and file paths; **edges** show data flowing from upstream (left) to downstream (right).
3. Expand a node with **+** to walk further up or down the chain.

**What it means for you:** Lineage is captured **automatically** from queries run on Unity Catalog — no annotations needed. It answers "what breaks if I change this table?" and "where did this number come from?"

**Exam angle:** Associate §7 / Professional §7: lineage is automatic for Unity Catalog workloads, down to **column level**; queryable through `system.access.table_lineage` / `column_lineage`.

#### Figure 2 — Lineage details panel for a connection

![Lineage graph](https://docs.databricks.com/aws/en/assets/images/uc-lineage-details-598f25ffcce29065c3f5e9117f01e62d.png)

*Source: [Databricks docs — data-governance/unity-catalog/data-lineage](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)*

**How to read it, step by step**

1. Click an **edge** (arrow) between two nodes.
2. The **Lineage details** panel lists the source and target, and the notebooks, jobs, pipelines or queries that created the connection.
3. The panel also shows **when** the connection was last observed, so you can tell a live dependency from an old one-off query.
4. From the panel you can jump straight to the notebook/job/pipeline that wrote the data.

**What it means for you:** This is how you find *which job* writes a table — essential for impact analysis ("if I change this job, who is affected?") and incident response ("which job loaded bad data into this table?"). Lineage is only recorded for work that runs through Unity Catalog, so legacy `hive_metastore` tables don't appear.

**Exam angle:** Professional §4/§7: trace a bad downstream table back to the job that produced it.

#### Figure 3 — Column-level lineage — where a column came from

![Full menu column lineage](https://docs.databricks.com/aws/en/assets/images/uc-column-lineage-c8dfa626d400501fd428b1606ad74e7c.png)

*Source: [Databricks docs — data-governance/unity-catalog/data-lineage](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)*

**How to read it, step by step**

1. Click a **column** (here `revenue`) inside a table node.
2. The graph highlights the **upstream columns** it was derived from, across every intermediate table.
3. Every hop is shown: e.g. `gold.revenue` ← `silver.orders.amount` × `silver.fx.rate` ← `bronze.orders.amount_raw`.
4. Columns produced by expressions (CASE, arithmetic, UDFs) still trace back to their inputs.

**What it means for you:** Column lineage is what auditors and PII reviews need: if `email` is sensitive, you can see every downstream column derived from it and make sure each one is masked or tagged too. It is also the fastest way to answer "where does this dashboard number come from?"

**Exam angle:** Professional §6–7: column lineage supports impact analysis and propagating PII classification.

#### Figure 4 — Lineage for a Unity Catalog function (UDF)

![The Lineage tab for a UDF in Catalog Explorer](https://docs.databricks.com/aws/en/assets/images/udf-lineage-tab-2ce6d52961687a3d9029897bf0e8a050.png)

*Source: [Databricks docs — data-governance/unity-catalog/data-lineage](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)*

**How to read it, step by step**

1. Unity Catalog **functions** have their own Lineage tab.
2. It lists the tables/views that use the function and the queries, notebooks and jobs that call it.
3. Upstream: the tables the function reads (if any). Downstream: views/tables whose definitions call it.
4. Queries/notebooks/jobs list *who calls it* — the people to notify before a change.

**What it means for you:** Unity Catalog functions are governed objects like tables: they have owners, GRANTs (`EXECUTE`) and lineage. Before changing a shared function you can see every consumer — the same safety net tables get.

**Exam angle:** Associate §3 / Professional §1: UC functions are governed objects with lineage, unlike session-scoped Python UDFs.

#### Figure 5 — A UDF on a lineage edge

![A UDF shown in the Lineage details panel of the lineage graph](https://docs.databricks.com/aws/en/assets/images/udf-lineage-graph-details-17f4b6e1ac0d73c3c25749b2550e5886.png)

*Source: [Databricks docs — data-governance/unity-catalog/data-lineage](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)*

**How to read it, step by step**

1. The edge between a source table and a view lists the **function** that transformed the data.
2. Click the arrow between `customers` and `customer_profiles_view` in the lineage graph.
3. The details panel lists `normalize_email` as the function applied on that hop.
4. Clicking the function opens its own page (definition, owner, permissions, lineage).

**What it means for you:** Lineage records *how* data was transformed, not just *that* it moved — so a bug in a shared function can be traced to every table it touched.

**Exam angle:** Context for lineage questions.

#### Figure 6 — Asking the assistant about lineage in natural language

![Genie Code provides table lineage and insights](https://docs.databricks.com/aws/en/assets/images/ai-assistant-data-lineage-59805c2d5fc60d4324eec18d19c99d82.png)

*Source: [Databricks docs — data-governance/unity-catalog/data-lineage](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)*

**How to read it, step by step**

1. In the assistant, ask *"show me downstream lineages"* for a table.
2. It answers from Unity Catalog lineage metadata and summarizes affected assets.
3. Ask questions such as "what tables are downstream of `sales.orders`?" or "what does this table feed?".
4. The answer lists affected tables, dashboards and jobs with links.

**What it means for you:** The "Data Intelligence" idea in practice: Unity Catalog metadata (lineage, comments, tags) becomes something you can ask questions of in plain language instead of clicking through graphs.

**Exam angle:** Context only.

#### Figure 7 — System tables — how they join together

![Entity relationship diagram of the Databricks system tables](https://docs.databricks.com/aws/en/assets/images/system-tables-erd-690b80220d077015a023f90d59ff7560.svg)

*Source: [Databricks docs — admin/system-tables](https://docs.databricks.com/aws/en/admin/system-tables/)*

**How to read it, step by step**

1. Each box is a system table in the `system` catalog, grouped by schema: `billing`, `access`, `compute`, `lakeflow`, `query`, `storage`…
2. Lines show the **keys** you join on — e.g. `billing.usage.usage_metadata.job_id` → `lakeflow.jobs.job_id`, `cluster_id` → `compute.clusters`, `warehouse_id` → `compute.warehouses`.
3. Primary/foreign keys tell you the grain of each table (one row per usage record, per job run, per query…).

**What it means for you:** System tables are Databricks' own operational data as Delta tables. The ERD is your map for answering *"which job cost the most last month?"* (billing.usage ⨝ list_prices ⨝ lakeflow.jobs).

**Exam angle:** Associate §6 / Professional §4–5: cost → `system.billing.usage` + `list_prices`; audit → `system.access.audit`; lineage → `system.access.*_lineage`; job runs → `system.lakeflow.*`.
<!-- visuals:end -->

### Key Concepts & Code

#### Comments

```sql
COMMENT ON TABLE prod.sales.orders IS 'One row per order line; source: ERP; refreshed hourly';
ALTER TABLE prod.sales.orders ALTER COLUMN amount COMMENT 'Net amount in PHP, after discounts';
CREATE TABLE prod.sales.t (id INT COMMENT 'Order id') COMMENT 'Example';
COMMENT ON SCHEMA prod.sales IS 'Sales data product owned by Revenue Eng';
```

AI-generated comments can be suggested in Catalog Explorer and accepted/edited — the "data
intelligence" part.

#### Tags

```sql
ALTER TABLE prod.sales.orders SET TAGS ('domain' = 'sales', 'tier' = 'gold');
ALTER TABLE prod.crm.customers ALTER COLUMN email SET TAGS ('pii' = 'email');
ALTER SCHEMA prod.sales SET TAGS ('owner_team' = 'revenue');
ALTER TABLE prod.sales.orders UNSET TAGS ('tier');

-- Find tagged objects
SELECT * FROM system.information_schema.column_tags WHERE tag_name = 'pii';
SELECT * FROM prod.information_schema.table_tags;
```

| Tag type | Who defines keys/values | Can drive ABAC policies |
|---|---|---|
| Ungoverned tag | Anyone with `APPLY TAG` on the object | ❌ |
| **Governed tag** | Account admins/tag policy owners define allowed keys & values and who may assign | ✅ |

Tags propagate meaning, not permissions, unless an ABAC policy matches them.

#### Information schema

Every catalog has `information_schema` (tables, columns, views, privileges, tags), plus
`system.information_schema` across the metastore — SQL-queryable metadata for discovery and audits.

```sql
SELECT table_name, comment FROM prod.information_schema.tables WHERE table_schema = 'sales';
SELECT * FROM prod.information_schema.table_privileges WHERE grantee = 'analysts';
```

#### Certification and deprecation

Objects can be marked **certified** (trusted) or **deprecated** (via system tags/badges) so users
choose the right table in search.

#### Data classification / PII detection

UC can scan tables and **suggest or apply** classification tags for sensitive data types (emails,
phone numbers, IDs) — feeding governed tags and ABAC (Professional 6.4).

#### Lineage queries

```sql
SELECT source_table_full_name, target_table_full_name, entity_type, event_time
FROM system.access.table_lineage
WHERE target_table_full_name = 'prod.sales.revenue_by_segment'
ORDER BY event_time DESC;
```

### Use Cases

- Impact analysis before renaming a column → column lineage.
- New analyst finds "certified revenue table" via search filtered by tag `tier=gold`.
- Chargeback: tag jobs/compute with `cost_center` and join to `system.billing.usage`.

### When NOT to

- Don't encode access rules only as ungoverned tags — they don't enforce anything.
- Don't rely on lineage for non-UC paths (legacy HMS, direct file paths outside UC have limited
  lineage).

### Why It's Important

- **Exam:** Professional 7.1 ("tags and comments to improve discoverability") and 7.2; lineage
  system tables in 4.1.

### Hands-on Lab

Add comments and tags to a table and a column, search for them in Catalog Explorer, query
`information_schema.column_tags`, and open the Lineage tab after creating a derived table. See
[Professional Domain 7 labs](domain-7-data-governance/labs.md).

### Exam Tips

- "Improve discoverability / help users understand the table" → **COMMENT** + **tags**.
- "Automatically captured, column-level, across notebooks/jobs/pipelines" → **UC lineage**.
- Tags that **drive masking policies** must be **governed tags**.

### Related Terms

[ABAC](../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [System tables](../../01-databricks-fundamentals/observability/system-tables.md) ·
[Privileges](../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md)


---

# Part 8 — Section 8: Debugging and Deploying (10%)

## Section guide


~6 questions. It asks: **"When something fails, do you know where the diagnostic evidence lives and
how to recover efficiently — and do you deploy changes safely with bundles and Git-based CI/CD?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Spark UI** | The web pages showing what Spark did: jobs, stages, tasks, memory, shuffles. | Diagnosing slow or failing jobs (skew, spill, OOM). |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **System tables** | Read-only tables in the `system` catalog with Databricks' own operational data: billing, audit, lineage, job runs, queries. | Cost analysis, monitoring and auditing with plain SQL. |
| **Repair run** | Re-running only the failed tasks of a job run (and their dependents). | Recover quickly without redoing successful work. |
| **Git folder** | A workspace folder linked to a Git repository (formerly Repos). | Version control, branches and pull requests for notebooks and code. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Query profile** | A visual breakdown of how a SQL query ran: operators, time, rows, spill. | Finding why a SQL query is slow. |
| **Skew** | When one key/partition has far more data than the others, so one task runs much longer. | Explains "99% done, one task still running". Fixed with AQE skew handling, salting or broadcasting. |
| **Spill** | When data doesn't fit in memory and Spark writes it temporarily to disk. | A sign of too-large partitions or skew; slows queries down. |
| **Worker / executor** | The "worker" machines/processes that actually process chunks of data in parallel. | More workers = more data processed at the same time. |
| **Driver** | The "manager" machine in a cluster: runs your program and splits the work into tasks. | Coordinates the workers. If you pull too much data back to it (e.g. `collect()`), it runs out of memory. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **Data skipping** | Using min/max statistics per file to avoid reading files that can't contain matching rows. | Makes filtered queries read far less data. |
<!-- terms:end -->

### Why this section is shaped the way it is

Two halves of operations: **debug** (Spark UI, cluster logs, system tables, query profiles → root
cause; repair runs and parameter overrides → recovery) and **deploy** (bundles, Git folders, CI/CD).
Distractors pick the wrong evidence source or recover wastefully (re-run the whole job instead of
repairing).

### Plain-English analogies

- **Spark UI** = the factory floor camera; **cluster logs** = the machine's error printouts;
  **system tables** = the maintenance records archive; **query profile** = an X-ray of one query.
- **Repair run** = re-shooting only the failed scenes, not the whole movie.
- **Bundle deploy from CI** = the publisher printing the approved edition, not authors editing printed
  books.

Docs: [`performance-tuning-and-spark-ui.md`](../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) ·
[`system-tables.md`](../../01-databricks-fundamentals/observability/system-tables.md) ·
[`lakeflow-jobs.md`](../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) ·
[`declarative-automation-bundles.md`](../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) ·
[`git-folders.md`](../../01-databricks-fundamentals/devops/git-folders.md)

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

#### Figure 3 — Opening the Spark UI from a Databricks compute resource

![Spark UI](https://docs.databricks.com/aws/en/assets/images/spark-ui-1effb898029c011d46288302118e96ce.png)

*Source: [Databricks docs — compute/troubleshooting/debugging-spark-ui](https://docs.databricks.com/aws/en/compute/troubleshooting/debugging-spark-ui)*

**How to read it, step by step**

1. Go to **Compute → your cluster → Spark UI** tab (for a job run, open the run → *Spark UI*).
2. Tabs across the top: **Jobs, Stages, Storage, Environment, Executors, SQL/DataFrame, Structured Streaming**.
3. Start at **Jobs/SQL** to find the slow query, then drill into its **stages** and **tasks**.

**What it means for you:** The Spark UI is where you *see* what your code did: how many tasks ran, how long each took, how much data was shuffled or spilled.

**Exam angle:** Associate §6 / Professional §4–5, §8: the Spark UI is available for classic compute; serverless shows query profiles instead.
<!-- visuals:end -->

### 8.1 — Where diagnostics live

| Question | Look in |
|---|---|
| Which stage/task is slow or failing; skew; spill; executor lost | **Spark UI** (Jobs/Stages/Executors/SQL tabs) |
| Full stack trace, `OutOfMemoryError`, library install failures, init script errors, driver crash | **Cluster logs** (driver stdout/stderr/log4j, init script logs; delivered logs) |
| Historical failure rates, durations, cost, who changed what | **System tables** (`lakeflow`, `billing`, `access.audit`, `compute`) |
| Which operator in a SQL/serverless query is slow; pruning; join type | **Query profile** |
| Declarative pipeline errors & expectation failures | **Event log** |
| Notebook task error summary | Job run output |

```mermaid
flowchart TD
    F["Job run failed"] --> O["Run output / error message"]
    O --> A{"Error type"}
    A -->|"OOM / executor lost / slow stage"| SU["Spark UI + driver/executor logs"]
    A -->|"ModuleNotFound / pip error / init script"| CL["Cluster logs / library status"]
    A -->|"SQL query slow"| QP["Query profile"]
    A -->|"Pipeline expectation / flow failure"| EL["Event log"]
    A -->|"Is this new? how often?"| ST["system.lakeflow.* history"]
```

### 8.2 — Repair failed runs & parameter overrides

- **Repair run**: re-runs only **failed and skipped (upstream-failed)** tasks, reusing successful
  tasks' outputs; can change **job parameters** for the repair.
- **Run now with different parameters**: new full run with overrides (e.g., backfill a date).
- API: `POST /api/2.2/jobs/runs/repair` (`rerun_tasks` or `rerun_all_failed_tasks`, `job_parameters`);
  CLI `databricks jobs repair-run`.

```mermaid
flowchart LR
    A[extract ✅] --> B[transform ❌] --> C[load ⏭]
    A --> D[audit ✅]
    R["Repair (param date=2026-12-09)"] -.-> B
    R -.-> C
```

### 8.3 — Deploy with Declarative Automation Bundles

`databricks bundle validate/deploy/run -t <target>`; targets with variables/overrides; `mode:
production` with `run_as` service principal; artifacts (wheels) built at deploy; deployment state
per target; `bundle generate`/`deployment bind` to adopt existing resources.

### 8.4 — Git-based CI/CD with Git folders

| Pattern | Notes |
|---|---|
| Developers work in personal Git folders on feature branches; PRs in Git provider | Standard |
| CI on PR: unit tests + `bundle validate` | Gate |
| CD on merge: `bundle deploy -t staging` → tests → `-t prod` | Recommended |
| Jobs referencing **Git source** (branch/tag/commit) | Runs committed code directly |
| Prod Git folder updated by CI (`databricks repos update --branch main`) | Lock manual edits |

### Worked scenarios

1. **Task fails with `java.lang.OutOfMemoryError: GC overhead` on executors.** → Spark UI executors &
   stage metrics + executor logs; fix partition size/skew/instance type.
2. **Job fails at startup: `ModuleNotFoundError`.** → Cluster/library logs; check task environment.
3. **Step 6 of 9 failed due to a transient API error.** → **Repair run** (only failed + downstream).
4. **Reprocess yesterday with `date=2026-12-09` after a fix.** → Repair with parameter override, or
   run-now with parameters.
5. **How often has this job failed this quarter?** → `system.lakeflow.job_run_timeline`.
6. **A SQL warehouse query regressed.** → `system.query.history` → **query profile**.
7. **Promote pipeline+jobs to prod reproducibly from main.** → CI runs `bundle deploy -t prod` as SP.

### Common traps

| Trap | Reality |
|---|---|
| Re-run the entire job after partial failure | Repair run |
| Look for expectation failures in Spark UI | Event log |
| Deploy by editing prod notebooks | Bundles from CI |

### Must-know checklist

- [ ] Evidence source per symptom
- [ ] Repair vs run-now; parameter overrides; API/CLI
- [ ] Bundle deploy lifecycle & targets
- [ ] Git folder CI/CD patterns

Labs: [`labs.md`](domain-8-debugging-and-deploying/labs.md) · Practice: [`../practice-questions/domain-8-questions.md`](practice-questions/domain-8-questions.md)


## Databricks Git Folders — Clone, Branch, Commit, Push, Pull, Merge, Pull Requests, Production Deployment

> **Appears in:** [Associate](../data-engineer-associate/README.md) Section 5.1 (manage code workflows in the workspace UI with Git folders) · [Professional](README.md) Section 8.4 (Git-based CI/CD with Git folders)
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
[Associate Domain 5 labs](../data-engineer-associate/domain-5-implementing-ci-cd/labs.md).

### Exam Tips

- Repos → **Git folders** (same feature, new name).
- Workspace UI supports clone/branch/commit/push/pull/merge; **PR creation and review = Git provider**.
- Jobs can reference **Git source** (branch/tag/commit) for production runs.
- Production deployment of jobs/pipelines → **Declarative Automation Bundles** via CI.

### Related Terms

[Bundles](../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [CLI/SDK/API](../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md) ·
[DevOps foundations](../../00-foundations/10-devops-and-cicd-for-data.md)


---

# Part 9 — Section 9: Data Modeling (5%)

## Section guide


~3 questions. It asks: **"Can you design physical layouts (Delta/Iceberg) that scale, and dimensional
models that serve BI efficiently and consistently using materialized views and Unity Catalog metric
views?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Materialized view** | A table that stores the result of a query and is refreshed (incrementally when possible) as sources change. | Pre-computed joins/aggregates that stay correct, even after upstream updates or deletes. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Liquid clustering** | Delta's way of physically grouping rows with similar key values, adjustable at any time. | Lets queries skip files that can't match a filter — replaces partitioning and Z-ORDER for most tables. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Metric view** | A Unity Catalog object defining business metrics (measures and dimensions) once. | Consistent numbers across dashboards, Genie and SQL. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Genie** | Ask-in-plain-English interface that writes SQL against curated tables. | Self-service answers for non-SQL users. |
| **Predictive optimization** | Databricks automatically running OPTIMIZE, VACUUM and statistics collection on Unity Catalog managed tables. | No maintenance jobs to schedule; tables stay fast and cheap. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
<!-- terms:end -->

### Why this section is shaped the way it is

Modeling at Professional level joins **logical** design (grain, facts, dimensions, SCDs, governed
metrics) with **physical** design (partition by grain, cluster by access pattern, compact for
balanced files). Distractors partition by high-cardinality keys, define KPIs separately in every
dashboard, or pre-aggregate with views that recompute on every read.

### Plain-English analogies

- **Grain** = deciding whether a receipt line or a whole receipt is "one row".
- **Clustering by access pattern** = shelving books the way people actually search for them.
- **Metric view** = the company's official dictionary of KPIs — everyone uses the same definition.

Docs: [`medallion-and-dimensional-modeling.md`](../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) ·
[`table-layout-and-optimization.md`](../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) ·
[`change-data-feed-and-uniform.md`](../../01-databricks-fundamentals/delta-lake/change-data-feed-and-uniform.md) ·
foundation [`04-data-modeling.md`](../../00-foundations/04-data-modeling.md)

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

#### Figure 2 — Metric views — define a metric once, use it everywhere

![Diagram showing that metric views are defined on source tables and consumed by many interfaces](https://docs.databricks.com/aws/en/assets/images/what-is-e47897bcd7c9a7a16b119c3b1857ee42.png)

*Source: [Databricks docs — metric-views](https://docs.databricks.com/aws/en/metric-views/)*

**How to read it, step by step**

1. **Bottom:** source tables (facts and dimensions).
2. **Middle:** a **metric view** (YAML definition in Unity Catalog) declares *dimensions* (things you group by) and *measures* (aggregations such as `SUM(revenue)`).
3. **Top:** consumers — SQL (`MEASURE(revenue)`), AI/BI dashboards, Genie, external BI tools — all get the same number.

**What it means for you:** Stops the "three dashboards, three definitions of revenue" problem. Measures are aggregated correctly at whatever grain the query asks for.

**Exam angle:** Professional §9: semantic layer → **metric views**, queried with `MEASURE()`.
<!-- visuals:end -->

### 9.1 — Scalable Delta/Iceberg layouts

```mermaid
flowchart TD
    T["Design a large table"] --> G["1. Declare grain<br/>(e.g., one row per event)"]
    G --> P{"2. Partition?"}
    P -->|"very large, low-cardinality time column always filtered,<br/>≥1 GB per partition"| PD["Partition by date (the grain's time key)"]
    P -->|"otherwise"| NP["No partitioning"]
    NP --> C["3. CLUSTER BY the top filter/join columns (≤4)<br/>or CLUSTER BY AUTO"]
    PD --> Z["(legacy) ZORDER within partitions"]
    C & Z --> K["4. Compaction: auto compaction / OPTIMIZE / predictive optimization<br/>→ balanced ~100MB–1GB files"]
```

| Principle | Good | Bad |
|---|---|---|
| Partition aligned to grain | Daily events partitioned by `event_date` | Partitioned by `event_ts` (per second) or `user_id` |
| Cluster aligned to access | `CLUSTER BY (customer_id, event_date)` for customer lookups | Clustering on rarely filtered columns |
| Compaction | Balanced file sizes | Thousands of KB-sized files from streaming |
| Iceberg | Partition transforms (`days(ts)`), sort order, compaction | Over-partitioning |

### 9.2 — Dimensional models with materialized views & metric views

```mermaid
flowchart LR
    SV[(silver order lines)] --> F["MV fact_daily_sales<br/>(grain: day × store × product)"]
    D1[(dim_store)] --> F
    D2[(dim_product SCD2)] --> F
    F --> MV2["metric view sales_metrics<br/>measures: Revenue, Orders, AOV<br/>dimensions: Month, Region, Category"]
    MV2 --> BI[AI/BI dashboards]
    MV2 --> GN[Genie]
    MV2 --> SQL["SQL: MEASURE(Revenue)"]
```

- **Materialized views** pre-compute aggregate facts; refreshed incrementally when possible; correct
  when silver changes.
- **Metric views** (UC) define measures once; queried with `MEASURE()`; ratios re-aggregate correctly
  at any grain; governed and used by Genie/dashboards.

### Worked scenarios

1. **Event table (40 TB) queried by date range and customer.** → Partition by `event_date` only if
   needed (or none), **cluster by `customer_id`** (+date), compaction via predictive optimization.
2. **Table partitioned by `order_id` has 80M tiny files.** → Remove partitioning; liquid clustering.
3. **Five dashboards compute "Average Order Value" differently.** → **Metric view** with AOV measure.
4. **Daily sales aggregate scanned by 300 dashboard queries/day; must reflect late silver
   corrections.** → **Materialized view** fact.
5. **Iceberg consumers need efficient reads.** → Iceberg partition transforms + compaction (or UniForm
   on a well-clustered Delta table).

### Common traps

| Trap | Reality |
|---|---|
| Partition by high-cardinality key | Small-file explosion |
| Average of averages across grains | Use metric views / re-aggregate from base measures |
| Views for heavy, frequently read aggregates | Use MVs |

### Must-know checklist

- [ ] Grain-aligned partitioning rules
- [ ] Clustering by access pattern; compaction mechanisms
- [ ] Star schema with MV facts; SCD2 dims
- [ ] Metric view YAML & `MEASURE()`

Labs: [`labs.md`](domain-9-data-modeling/labs.md) · Practice: [`../practice-questions/domain-9-questions.md`](practice-questions/domain-9-questions.md)


## Medallion Architecture & Dimensional Modeling on Databricks — Bronze/Silver/Gold, Gold Objects, Materialized Views, UC Metric Views, Layout by Grain

> **Appears in:** [Associate](../data-engineer-associate/README.md) Sections 3.1, 3.6 (Gold layer objects: MVs, views, streaming tables, BI tables) · [Professional](README.md) Section **9** (9.1 layouts by grain/access/compaction; 9.2 dimensional models with MVs and UC metric views)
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
`MEASURE()`. See [Professional Domain 9 labs](domain-9-data-modeling/labs.md).

### Exam Tips

- Raw + history for replay → **bronze**; clean/conformed → **silver**; aggregated/business → **gold**.
- Frequently read expensive aggregate → **materialized view**.
- One governed KPI definition used everywhere → **metric view** (query with `MEASURE()`).
- Partition by grain (date), cluster by access pattern, compact for balanced files.

### Related Terms

[Declarative pipelines](../../01-databricks-fundamentals/pipelines/lakeflow-declarative-pipelines.md) · [AUTO CDC](../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) ·
[Layout](../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Databricks SQL](../../01-databricks-fundamentals/platform/databricks-sql.md)


## Data Modeling Fundamentals — Normalization, Star Schemas, Facts & Dimensions, Grain, SCDs

> **Appears in:** Foundation for [Associate](../data-engineer-associate/README.md) Section 3 (silver/gold modeling) and [Professional](README.md) Sections 1.7 (SCD Type 1/2) and 9 (dimensional models, metric views).

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **SCD Type 1 / Type 2** | Slowly changing dimension: Type 1 overwrites old values; Type 2 keeps history with start/end dates per version. | Type 1 for "current state"; Type 2 when you must know what a value was at a past time. |
| **Metric view** | A Unity Catalog object defining business metrics (measures and dimensions) once. | Consistent numbers across dashboards, Genie and SQL. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Materialized view** | A table that stores the result of a query and is refreshed (incrementally when possible) as sources change. | Pre-computed joins/aggregates that stay correct, even after upstream updates or deletes. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **AUTO CDC / APPLY CHANGES** | Pipeline API that applies a CDC feed to a target table in the correct order (`SEQUENCE BY`). | Builds SCD Type 1 or Type 2 tables without hand-written MERGE logic. |
| **CDC** | Change data capture — capturing inserts, updates and deletes from a source as a stream of change events. | Keeping a copy in sync without reloading everything. |
| **Genie** | Ask-in-plain-English interface that writes SQL against curated tables. | Self-service answers for non-SQL users. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
<!-- terms:end -->

### Definition

**Data modeling** is deciding how data is split into tables, what each row represents, how
tables relate through keys, and how history is kept — so that queries are correct, fast, and
easy to write.

### Plain-English Analogy

A **receipt** is a fact: *on this date, this customer bought this product at this store for this
amount*. The **customer card**, **product catalog**, and **store directory** are dimensions —
descriptive context you look the receipt's codes up in. A star schema is a shoebox of receipts
(fact table) surrounded by the reference binders (dimension tables).

### Purpose

Operational databases are modeled to make **writes** safe and fast (normalized — no duplicated
data). Analytics needs **reads** to be simple and fast (fewer joins, pre-computed aggregates,
history preserved). Data engineers reshape from the first style into the second, layer by layer.

### How It Works — from normalized OLTP to a star schema

```mermaid
erDiagram
    DIM_CUSTOMER ||--o{ FACT_SALES : "customer_sk"
    DIM_PRODUCT  ||--o{ FACT_SALES : "product_sk"
    DIM_STORE    ||--o{ FACT_SALES : "store_sk"
    DIM_DATE     ||--o{ FACT_SALES : "date_sk"
    FACT_SALES {
        bigint sale_id
        int date_sk
        bigint customer_sk
        bigint product_sk
        int store_sk
        int quantity
        decimal amount
    }
    DIM_CUSTOMER {
        bigint customer_sk PK
        string customer_id "natural/business key"
        string name
        string segment
        date valid_from
        date valid_to
        boolean is_current
    }
    DIM_PRODUCT {
        bigint product_sk PK
        string sku
        string category
    }
    DIM_STORE {
        int store_sk PK
        string city
        string region
    }
    DIM_DATE {
        int date_sk PK
        date calendar_date
        int fiscal_quarter
    }
```

1. The **fact table** (`FACT_SALES`) holds one row per sale line — measurable numbers
   (`quantity`, `amount`) plus foreign keys to dimensions. It is long and narrow and grows fast.
2. Each **dimension** holds descriptive attributes (`segment`, `category`, `region`) used to
   filter and group. They are wide and comparatively small.
3. Queries join the fact to a few dimensions and aggregate:
   `SUM(amount) GROUP BY region, fiscal_quarter`.
4. `DIM_CUSTOMER` carries `valid_from / valid_to / is_current` — it is an **SCD Type 2**
   dimension that keeps the history of each customer's changes (explained below).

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

#### Figure 2 — Metric views — define a metric once, use it everywhere

![Diagram showing that metric views are defined on source tables and consumed by many interfaces](https://docs.databricks.com/aws/en/assets/images/what-is-e47897bcd7c9a7a16b119c3b1857ee42.png)

*Source: [Databricks docs — metric-views](https://docs.databricks.com/aws/en/metric-views/)*

**How to read it, step by step**

1. **Bottom:** source tables (facts and dimensions).
2. **Middle:** a **metric view** (YAML definition in Unity Catalog) declares *dimensions* (things you group by) and *measures* (aggregations such as `SUM(revenue)`).
3. **Top:** consumers — SQL (`MEASURE(revenue)`), AI/BI dashboards, Genie, external BI tools — all get the same number.

**What it means for you:** Stops the "three dashboards, three definitions of revenue" problem. Measures are aggregated correctly at whatever grain the query asks for.

**Exam angle:** Professional §9: semantic layer → **metric views**, queried with `MEASURE()`.
<!-- visuals:end -->

### Key Concepts

#### Normalization vs denormalization

| | Normalized (3NF) | Denormalized (star / wide tables) |
|---|---|---|
| Duplicate data | Avoided | Accepted |
| Joins per query | Many | Few |
| Best for | OLTP writes, integrity | Analytics reads, BI |
| Where in medallion | Sources / sometimes silver | Gold |

#### Grain

The **grain** is *what one row means*. "One row per order line", "one row per customer per
day". Declare it before anything else — mixing grains (daily rows and monthly rows in one table)
causes double-counting. The Professional exam's Section 9.1 explicitly says *align partitions to
data grain*.

#### Keys

| Key | Meaning |
|---|---|
| **Natural / business key** | The ID from the source system (`customer_id = 'C-1001'`). |
| **Surrogate key** | A warehouse-generated ID (`customer_sk = 58`) — needed when one business key has several historical rows (SCD2). On Databricks often an `IDENTITY` column or a hash. |
| **Primary / foreign key constraints** | On Databricks they are **informational** (not enforced) but help BI tools and the optimizer. |
| **Composite key** | Uniqueness defined by several columns (`order_id, line_no`). |

#### Star vs snowflake

- **Star**: dimensions are flat (city and region both in `DIM_STORE`). Fewer joins → preferred
  for BI.
- **Snowflake**: dimensions normalized further (`DIM_STORE → DIM_CITY → DIM_REGION`). Less
  redundancy, more joins.

#### Slowly Changing Dimensions (SCD)

Dimension attributes change: a customer moves from "Silver" to "Gold" segment. How do you
record it?

| Type | Behaviour | History kept? | Example |
|---|---|---|---|
| **Type 0** | Never change | — | Date of birth |
| **Type 1** | **Overwrite** the old value | ❌ | Fix a typo in a name; "current segment only" |
| **Type 2** | **Add a new row**; close the old one (`valid_to`, `is_current=false`) | ✅ full | Report revenue by the segment the customer had *at the time of the sale* |
| **Type 3** | Add a "previous value" column | Only one prior value | `segment`, `previous_segment` |

```mermaid
sequenceDiagram
    participant Src as Source CDC feed
    participant D as dim_customer (SCD2)
    Src->>D: C-1001 segment=Silver @ 2026-01-05
    Note over D: row1: Silver, valid_from 01-05, valid_to NULL, current
    Src->>D: C-1001 segment=Gold @ 2026-06-10
    Note over D: row1: Silver, valid_to 06-10, not current
    Note over D: row2: Gold, valid_from 06-10, valid_to NULL, current
    Src->>D: C-1001 name typo fix (Type 1 column)
    Note over D: name overwritten on row2 only
```

On Databricks you rarely hand-write SCD logic: Lakeflow Spark Declarative Pipelines'
**`AUTO CDC ... STORED AS SCD TYPE 1 | 2`** does it, handling out-of-order events. See
[`auto-cdc-and-scd.md`](../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md).

#### Fact table types

| Type | One row per | Example |
|---|---|---|
| Transaction fact | event | each sale line |
| Periodic snapshot | entity per period | account balance per day |
| Accumulating snapshot | process instance, updated as it progresses | order with placed/shipped/delivered timestamps |

#### Aggregates, materialized views, and metric views

- **Pre-computed aggregates** (daily revenue by region) make dashboards fast. On Databricks,
  build them as **materialized views**, which refresh incrementally.
- A **semantic / metric layer** defines a business metric *once* ("net revenue = gross − returns −
  discounts") so every dashboard and AI agent computes it identically. On Databricks: **Unity
  Catalog metric views** (Professional 9.2).

#### Data Vault and One Big Table (awareness)

- **Data Vault** (hubs, links, satellites) — auditable, insert-only modeling for complex
  enterprises; sometimes used in silver.
- **One Big Table (OBT)** — fully denormalized wide table; easy for BI, expensive to maintain.

### Code You Should Recognize

```sql
-- A gold fact + dimension join with aggregation
SELECT d.region, dt.fiscal_quarter, SUM(f.amount) AS revenue
FROM gold.fact_sales f
JOIN gold.dim_store d  ON f.store_sk = d.store_sk
JOIN gold.dim_date  dt ON f.date_sk  = dt.date_sk
GROUP BY d.region, dt.fiscal_quarter;

-- Point-in-time join to an SCD2 dimension: the segment the customer had WHEN the sale happened
SELECT f.sale_id, c.segment
FROM silver.sales f
JOIN gold.dim_customer c
  ON f.customer_id = c.customer_id
 AND f.sale_ts >= c.valid_from
 AND (f.sale_ts < c.valid_to OR c.valid_to IS NULL);

-- Surrogate key with an identity column
CREATE TABLE gold.dim_product (
  product_sk BIGINT GENERATED ALWAYS AS IDENTITY,
  sku STRING NOT NULL,
  category STRING,
  CONSTRAINT pk_product PRIMARY KEY (product_sk)   -- informational
);
```

### Use Cases

- **Finance reporting by historical segment** → SCD Type 2 customer dimension.
- **"Show me the current address"** → SCD Type 1.
- **Executive KPI dashboard used by 300 people** → materialized-view aggregates + metric view.

### When NOT to use it

- Don't build a full star schema for an exploratory one-off analysis — a view is enough.
- Don't use SCD Type 2 for attributes nobody analyses historically — it multiplies rows for no
  benefit; use Type 1.

### Why It's Important

- **Real world:** wrong grain and wrong SCD type are the most common causes of "the dashboard
  numbers don't match finance".
- **Exam:** Professional 1.7 (AUTO CDC SCD Type 1 vs 2) and 9.2 (dimensional models with
  materialized views and metric views); Associate 3.6 (gold layer objects).

### Hands-on Lab

Build `dim_customer` as SCD Type 1 and Type 2 from the same three-version change feed, then run
the point-in-time join above. Steps in the Professional
[Domain 1 labs](domain-1-code-development-python-sql/labs.md).

### Exam Tips

- "Keep history of changes / report as-of the time of the event" → **SCD Type 2**.
- "Only the latest value matters, overwrite" → **SCD Type 1**.
- "Define a KPI once, reuse consistently across dashboards and AI/BI Genie" → **metric view**.
- "Pre-compute expensive aggregates, refresh incrementally" → **materialized view**.

### Related Terms

[Medallion & dimensional modeling on Databricks](../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) ·
[AUTO CDC & SCD](../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) ·
[SQL for data engineering](../../00-foundations/05-sql-for-data-engineering.md)


---

# Final exam-readiness checklist

- [ ] Every section's practice questions ≥ 80% ([index](practice-questions/index.md))
- [ ] All three [exam banks](exam-bank/README.md) reviewed, misses re-studied
- [ ] Both [timed mock exams](practice-questions/full-exams/index.md) ≥ 80% under real time limits
- [ ] Every box in [topics-covered-in-this-exam.md](topics-covered-in-this-exam.md) ticked
- [ ] Renamed products memorized (DLT→Lakeflow pipelines, APPLY CHANGES→AUTO CDC, Workflows→Lakeflow Jobs, Repos→Git folders, DABs→Declarative Automation Bundles, Delta Sharing→OpenSharing)
- [ ] Official exam guide re-checked two weeks before exam day
