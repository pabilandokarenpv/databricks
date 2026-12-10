# Study Plan — En's Path: Foundations → Data Engineer Associate → Data Engineer Professional

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Watermark** | A moving cut-off (latest event time minus a delay) after which late data is ignored. | Bounds the memory streaming aggregations and joins need. |
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **CDC** | Change data capture — capturing inserts, updates and deletes from a source as a stream of change events. | Keeping a copy in sync without reloading everything. |
| **Lakehouse** | Data-lake storage + warehouse reliability (via Delta Lake) + one governance layer (Unity Catalog). | One copy of data serving BI, data engineering and AI together. |
| **MERGE** | SQL upsert: update matching rows, insert new ones (and optionally delete) in one atomic command. | Applying changes or deduplicating into a target table. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Skew** | When one key/partition has far more data than the others, so one task runs much longer. | Explains "99% done, one task still running". Fixed with AQE skew handling, salting or broadcasting. |
| **Spill** | When data doesn't fit in memory and Spark writes it temporarily to disk. | A sign of too-large partitions or skew; slows queries down. |
| **Broadcast join** | Sending a small table to every worker so a join needs no shuffle of the big table. | Makes joins of big-with-small tables much faster. |
| **Lazy evaluation / action** | Spark only builds a plan for transformations; real work happens when an *action* (`count`, `write`, `collect`) asks for a result. | Lets Spark optimize the whole plan before running it. |
| **Checkpoint** | A folder where a stream records which data it has processed and its state. | Lets a stream restart exactly where it stopped, without duplicates or gaps. |
| **PII** | Personally identifiable information (names, emails, IDs). | Must be protected and deletable on request (GDPR/CCPA). |
| **Principal / service principal** | A principal is any identity (user, group, service principal). A service principal is a non-human identity for automation. | Production jobs should run as a service principal, not a person. |
| **DBU** | Databricks Unit — Databricks' billing unit of processing per hour; each compute type has its own DBU price. | Estimating and comparing cost: total cost = DBUs used × DBU price (+ the cloud VM cost on classic compute). |
<!-- terms:end -->

## Why this order

1. **Foundations first.** Both exams assume vendor-neutral data-engineering literacy (columnar
   formats, shuffles, SCDs, watermarks, CI/CD). Learning those inside Databricks feature docs is
   slower and shakier.
2. **Associate before Professional.** The Professional exam (new outline since Oct 9, 2026) assumes
   everything in the Associate and goes deeper on streaming semantics, CDC, optimization, privacy,
   monitoring, and deployment. Associate content is ~60% of what you need for Professional.

```mermaid
flowchart LR
    P0["Phase 0<br/>Foundations<br/>(1–2 wks)"] --> P1["Phase 1<br/>Databricks KB core<br/>(1–2 wks)"] --> P2["Phase 2<br/>Associate<br/>(5–6 wks)"] --> X1{{"Sit Associate"}} --> P3["Phase 3<br/>Professional<br/>(7–8 wks)"] --> X2{{"Sit Professional"}}
```

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — The whole platform on one page — Data Intelligence Platform reference architecture (AWS)

![Databricks Data Intelligence Platform reference architecture on AWS: sources, ingest, transform, query/process, serve, analyse, integrate](diagrams/assets/databricks-reference-architecture-aws.png)

*Source: [Databricks docs — Reference architecture (AWS)](https://docs.databricks.com/aws/en/lakehouse-architecture/reference). Local copy in this repo: [`diagrams/assets/databricks-reference-architecture-aws.png`](diagrams/assets/databricks-reference-architecture-aws.png); official image: [link](https://docs.databricks.com/aws/en/assets/images/ref-arch-overview-aws-ac9ab19c5534d2f74eea7e38734be4cb.png).*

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

## The three practice resources per cert — use them in this order

1. **`practice-questions/` (domain-split)** — right after studying each section; answer under each
   question. Target ≥ 80% per section before moving on.
2. **`exam-bank/` (bank-1/2/3)** — study mode, full exam length, mixed sections, every option
   explained, with diagrams. Bank 1 after your first pass, bank 2 after fixing gaps, bank 3 as final
   review.
3. **`practice-questions/full-exams/` (exam-1/2)** — timed and blind (answers in separate files).
   Do these last under real conditions (Associate 90 min / 45 Q; Professional 120 min / 60 Q).

## Phase 0 — Foundations (1–2 weeks)

| Day(s) | Read | Done when |
|---|---|---|
| 1–2 | [01 What is DE](00-foundations/01-what-is-data-engineering.md), [02 Storage & formats](00-foundations/02-data-storage-and-file-formats.md), [03 Lakehouse](00-foundations/03-warehouse-lake-lakehouse.md) | You can explain columnar vs row, small-file problem, what a table format adds |
| 3–4 | [04 Modeling](00-foundations/04-data-modeling.md), [05 SQL](00-foundations/05-sql-for-data-engineering.md) | You can write latest-per-key, MERGE, and explain SCD1 vs SCD2 |
| 5–6 | [06 Python](00-foundations/06-python-for-data-engineering.md), [07 Spark](00-foundations/07-distributed-computing-and-spark.md) | You can explain shuffle, skew, spill, broadcast join, lazy evaluation |
| 7–8 | [08 Batch/streaming/CDC](00-foundations/08-batch-streaming-and-cdc.md), [09 Governance](00-foundations/09-data-quality-governance-security.md) | You can explain watermarks, checkpoints, exactly-once, PII techniques |
| 9–10 | [10 DevOps](00-foundations/10-devops-and-cicd-for-data.md), [11 Cloud](00-foundations/11-cloud-fundamentals-for-databricks.md) | You can explain environments, IaC, service principals, DBUs |

Also: create your **Databricks Free Edition** workspace and run the setup in [`labs/README.md`](labs/README.md).

## Phase 1 — Databricks knowledge base core (1–2 weeks)

Read the platform, Delta Lake, Unity Catalog, and Spark docs in
[`01-databricks-fundamentals/`](01-databricks-fundamentals/README.md) first (they're used by every
section), then skim the rest — you'll read them properly from the section guides. Memorize the
**renamed products** table in that README.

## Phase 2 — Data Engineer Associate (5–6 weeks)

Work section by section, weight-ranked (heaviest first, but Section 1 is quick and foundational):

| Week | Section | What "done" looks like |
|---|---|---|
| 1 | [S1 Platform (6%)](certifications/data-engineer-associate/domain-1-databricks-intelligence-platform) + [S2 Ingestion (21%)](certifications/data-engineer-associate/domain-2-data-ingestion-and-loading) | Guides + linked docs read, labs run, practice ≥ 80% |
| 2 | [S3 Transformation & Modeling (22%)](certifications/data-engineer-associate/domain-3-data-transformation-and-modeling) | Same |
| 3 | [S4 Lakeflow Jobs (16%)](certifications/data-engineer-associate/domain-4-working-with-lakeflow-jobs) + [S7 Governance (15%)](certifications/data-engineer-associate/domain-7-governance-and-security) | Same |
| 4 | [S5 CI/CD (10%)](certifications/data-engineer-associate/domain-5-implementing-ci-cd) + [S6 Troubleshooting (10%)](certifications/data-engineer-associate/domain-6-troubleshooting-monitoring-optimization) | Same |
| 5 | Exam banks 1–3 | Every miss re-studied; ≥ 80% on bank 3 |
| 6 | Mock exams 1 & 2 (timed) + [topics checklist](certifications/data-engineer-associate/topics-covered-in-this-exam.md) | ≥ 80–85% on both → book the exam |

## Phase 3 — Data Engineer Professional (7–8 weeks)

| Week | Section | Notes |
|---|---|---|
| 1–2 | [S1 Code (23%)](certifications/data-engineer-professional/domain-1-code-development-python-sql) | Biggest section: streaming semantics, AUTO CDC, UDFs, tests, dependencies, Jobs control flow |
| 3 | [S5 Cost & Performance (15%)](certifications/data-engineer-professional/domain-5-cost-and-performance-optimization) | Liquid clustering vs DVs vs AUTO; query profile; CDF |
| 4 | [S2 Ingestion (12%)](certifications/data-engineer-professional/domain-2-data-ingestion-and-acquisition) + [S3 Manipulation (12%)](certifications/data-engineer-professional/domain-3-data-manipulation) | Kafka/CDC prerequisites, sharing, federation; windows, VARIANT, AI functions |
| 5 | [S4 Monitoring (10%)](certifications/data-engineer-professional/domain-4-monitoring-and-alerting) + [S8 Debug & Deploy (10%)](certifications/data-engineer-professional/domain-8-debugging-and-deploying) | System tables, event logs, alerts, repair runs, bundles |
| 6 | [S6 Security (8%)](certifications/data-engineer-professional/domain-6-data-security-and-compliance) + [S7 Governance (5%)](certifications/data-engineer-professional/domain-7-data-governance) + [S9 Modeling (5%)](certifications/data-engineer-professional/domain-9-data-modeling) | Privacy techniques, GDPR purge, inheritance, metric views |
| 7 | Exam banks 1–3 | ≥ 80% on bank 3 |
| 8 | Mock exams 1 & 2 (timed) | ≥ 80–85% → book |

## Rules across all phases

- **Read → lab → practice → only then mark done.** Passive reading doesn't stick.
- **Every wrong answer is a link, not a dead end** — each explanation links the exact doc; re-read
  that, not the whole section.
- **Track misses by section.** A section below 70% isn't done.
- **Re-check the official exam guide two weeks before exam day** — Databricks updates outlines and
  product names often ([Associate](https://www.databricks.com/learn/certification/data-engineer-associate),
  [Professional](https://www.databricks.com/learn/certification/data-engineer-professional)).
- **Certifications are valid 2 years** — the Associate has a shorter Renewal Exam; the Professional
  is renewed by retaking the current exam.
