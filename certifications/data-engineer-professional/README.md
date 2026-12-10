# Databricks Certified Data Engineer Professional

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

## Exam Overview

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

## What This Certification Actually Tests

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

### Figure 2 — Reference flow — streaming and change data capture (CDC)

![Spark Structured Streaming architecture on Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-streaming-cdc-05188366dc97a320f5318faacfaf0b1c.png)

*Source: [Databricks docs — lakehouse-architecture/reference#streaming-and-change-data-capture-cdc](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#streaming-and-change-data-capture-cdc)*

**How to read it, step by step**

1. **Left: message queues/streams** — Apache Kafka (or Amazon MSK) and Amazon Kinesis carry events (clicks, IoT readings) and database change events (CDC).
2. **Structured Streaming** (the streaming engine inside Spark, used by both notebooks and Lakeflow pipelines) reads the stream continuously or in micro-batches.
3. **CDC data** flows into **AUTO CDC** (formerly APPLY CHANGES) in a pipeline, which applies inserts/updates/deletes in the right order to a target table (SCD type 1 or 2).
4. **Delta tables in Unity Catalog** are the sink; they are immediately queryable by SQL/BI and can themselves be read as a stream by the next layer.

**What it means for you:** Streaming on Databricks is "the same tables, updated continuously". A Delta table can be both a streaming *sink* and a streaming *source*, which is how bronze → silver → gold stays incremental.

**Exam angle:** Professional §2–3: Kafka/Kinesis → Structured Streaming; ordered upserts from a change feed → AUTO CDC (`SEQUENCE BY`), SCD Type 2 → `STORED AS SCD TYPE 2`.

### Figure 3 — Reference flow — machine learning and AI (traditional)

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

## Sections & Weights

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

## Full exam outline (objective → where it's taught)

### Section 1: Developing Code for Data Processing using Python and SQL (23%)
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

### Section 2: Data Ingestion & Acquisition (12%)
- **2.1** Ingest Delta, Parquet, JSON, Iceberg, CSV, Binary from Kafka/Kinesis/Pub/Sub and cloud storage
- **2.2** Incremental CDC pipelines in Lakeflow Pipelines with Delta or Iceberg targets
- **2.3** CDC ingestion from SQL Server, MySQL, PostgreSQL via Lakeflow Connect
- **2.4** OpenSharing (D2D, Databricks-to-Open) and Clean Rooms
- **2.5** Lakehouse Federation with UC permissions & connection credentials
→ [Domain 2](domain-2-data-ingestion-and-acquisition/README.md)

### Section 3: Data Manipulation (12%)
- **3.1** Window functions, joins, aggregations at scale (Spark SQL & PySpark)
- **3.2** VARIANT, `parse_json`, `variant_get`
- **3.3** AI functions incl. `ai_query` for enrichment/classification in pipelines
- **3.4** Expectations to quarantine, drop, or fail
→ [Domain 3](domain-3-data-manipulation/README.md)

### Section 4: Monitoring and Alerting (10%)
- **4.1** System tables (billing, compute, access, lakeflow)
- **4.2** REST API, CLI, SDK to monitor jobs & pipelines
- **4.3** Pipeline event logs
- **4.4** Lakehouse alerts (business metrics, data quality, anomalies, usage/cost, warehouse health, audit, AI agent quality, job branching)
- **4.5** Lakeflow Jobs UI & Jobs API
→ [Domain 4](domain-4-monitoring-and-alerting/README.md)

### Section 5: Cost & Performance Optimization (15%)
- **5.1** Managed tables, Predictive Optimization, Liquid Clustering reduce maintenance
- **5.2** Deletion vectors vs Liquid Clustering vs `CLUSTER BY AUTO` by access pattern
- **5.3** Delta (disk) cache for repeated reads
- **5.4** Change Data Feed for incremental downstream processing
- **5.5** Query profile: data-skipping gaps, join strategies, shuffles
- **5.6** Liquid Clustering vs partitioning vs ZORDER
→ [Domain 5](domain-5-cost-and-performance-optimization/README.md)

### Section 6: Ensuring Data Security and Compliance (8%)
- **6.1** Least-privilege ACLs (UC objects & workspace resources)
- **6.2** ABAC with governed tags for row filters & column masks at scale
- **6.3** Anonymization & pseudonymization (hashing, tokenization, suppression, generalization)
- **6.4** Compliant batch & streaming pipelines detecting and masking PII
- **6.5** Purging for retention/erasure (GDPR) with Delta & UC
→ [Domain 6](domain-6-data-security-and-compliance/README.md)

### Section 7: Data Governance (5%)
- **7.1** Tags & comments for discoverability
- **7.2** Permission inheritance across catalogs, schemas, objects
→ [Domain 7](domain-7-data-governance/README.md)

### Section 8: Debugging and Deploying (10%)
- **8.1** Diagnostics in Spark UI, cluster logs, system tables, query profiles
- **8.2** Repair failed runs; parameter overrides
- **8.3** Deploy with Declarative Automation Bundles
- **8.4** Git-based CI/CD with Git folders
→ [Domain 8](domain-8-debugging-and-deploying/README.md)

### Section 9: Data Modeling (5%)
- **9.1** Delta/Iceberg layouts: partitions by grain, clustering by access, compaction
- **9.2** Dimensional models with materialized views & UC metric views
→ [Domain 9](domain-9-data-modeling/README.md)

## How the sections relate

```mermaid
flowchart TB
    D2["2 Ingest"] --> D1["1 Build pipelines<br/>(streaming, CDC, jobs, tests)"] --> D3["3 Manipulate<br/>(windows, VARIANT, AI, quality)"] --> D9["9 Model<br/>(layout, MVs, metric views)"]
    D5["5 Optimize<br/>(layout, cache, CDF, profile)"] -.-> D1 & D3 & D9
    D6["6 Security/compliance"] -.-> D2 & D3
    D7["7 Governance"] -.-> D6
    D4["4 Monitor & alert"] --> D8["8 Debug & deploy"] --> D1
```

## Recommended preparation (official)

- Instructor-led: **Advanced Data Engineering with Databricks**
- Self-paced (Databricks Academy): Advanced Techniques with Apache Spark Declarative Pipelines ·
  Databricks Data Privacy · Databricks Performance Optimization · Automated Deployment with
  Declarative Automation Bundles
- Hands-on: Databricks Free Edition + (ideally) a trial workspace for system tables, Lakeflow Connect,
  sharing, federation.
- Complete the **Associate** material first — Professional assumes all of it.

## Practice resources in this folder

| Resource | What | When |
|---|---|---|
| [`practice-questions/`](practice-questions/index.md) | 60 domain-split questions, answer + explanation under each | While studying each domain |
| [`exam-bank/`](exam-bank/README.md) | 3 study-mode banks × 60 Q (180), inline explanations of every option, diagrams | Drilling after all domains |
| [`practice-questions/full-exams/`](practice-questions/full-exams/index.md) | 2 timed, blind mock exams × 60 Q with separate answer keys | Final readiness (120 min each) |
| [`COMPLETE-STUDY-GUIDE.md`](COMPLETE-STUDY-GUIDE.md) | Everything for this cert in one file | Read-through & flip reference |
| [`topics-covered-in-this-exam.md`](topics-covered-in-this-exam.md) | Checklist of every feature/term by section | Gap check |

**Total: 360 practice questions** for this cert.

## Exam-day tactics

- 120 minutes / 60 questions = **2 minutes each**; long code stems — read the question line first.
- Underline the constraint words: *exactly-once*, *out of order*, *lowest cost*, *within N minutes*,
  *centrally*, *at scale*, *without reprocessing*, *physically delete*.
- Production answers favour: serverless & managed tables, declarative pipelines, AUTO CDC,
  liquid clustering, ABAC, bundles + service principals, repair runs, system tables.
- Watch for **renamed features** in distractors (DLT, APPLY CHANGES, Repos, DABs, Delta Sharing).
