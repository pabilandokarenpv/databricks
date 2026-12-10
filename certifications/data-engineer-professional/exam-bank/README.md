# Data Engineer Professional — Exam Bank (Study Mode)

Three full-length, **study-mode** practice exams (180 questions total). Unlike the
[timed mock exams](../practice-questions/full-exams/index.md), the answer and a full explanation sit
right under each question — built for active drilling.

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
<!-- terms:end -->

## How this differs from the other question resources

| | [Domain practice](../practice-questions/index.md) | **Exam bank (this folder)** | [Full mock exams](../practice-questions/full-exams/index.md) |
|---|---|---|---|
| Answer placement | Under each question | **Under each question** | Separate answer-key file |
| Order | Grouped by section | **Mixed, like the real exam** | Mixed |
| Length | Per section | **60 per bank** | 60 per exam |
| Timing | Untimed | **Untimed** | Timed (120 min) |
| Diagrams | Some | **Many, each explained** | In answer keys where useful |
| Purpose | Learn one section | **Deep review & drilling** | Dress rehearsal |

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — The whole platform on one page — Data Intelligence Platform reference architecture (AWS)

![Databricks Data Intelligence Platform reference architecture on AWS: sources, ingest, transform, query/process, serve, analyse, integrate](../../../diagrams/assets/databricks-reference-architecture-aws.png)

*Source: [Databricks docs — Reference architecture (AWS)](https://docs.databricks.com/aws/en/lakehouse-architecture/reference). Local copy in this repo: [`diagrams/assets/databricks-reference-architecture-aws.png`](../../../diagrams/assets/databricks-reference-architecture-aws.png); official image: [link](https://docs.databricks.com/aws/en/assets/images/ref-arch-overview-aws-ac9ab19c5534d2f74eea7e38734be4cb.png).*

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

## Banks

| Bank | Questions | Explained diagrams | Best used |
|---|---|---|---|
| [bank-1.md](bank-1.md) | 60 | 14 | After your first pass through all sections |
| [bank-2.md](bank-2.md) | 60 | 13 | After fixing what bank 1 exposed |
| [bank-3.md](bank-3.md) | 60 | 13 | Final review before the timed mocks |

Each bank follows the official section weighting:

| Section | Weight | Questions |
|---|---|---|
| [1. Developing Code for Data Processing using Python and SQL](../domain-1-code-development-python-sql/README.md) | 23% | 14 |
| [2. Data Ingestion & Acquisition](../domain-2-data-ingestion-and-acquisition/README.md) | 12% | 7 |
| [3. Data Manipulation](../domain-3-data-manipulation/README.md) | 12% | 7 |
| [4. Monitoring and Alerting](../domain-4-monitoring-and-alerting/README.md) | 10% | 6 |
| [5. Cost & Performance Optimization](../domain-5-cost-and-performance-optimization/README.md) | 15% | 9 |
| [6. Ensuring Data Security and Compliance](../domain-6-data-security-and-compliance/README.md) | 8% | 5 |
| [7. Data Governance](../domain-7-data-governance/README.md) | 5% | 3 |
| [8. Debugging and Deploying](../domain-8-debugging-and-deploying/README.md) | 10% | 6 |
| [9. Data Modeling](../domain-9-data-modeling/README.md) | 5% | 3 |
| **Total** | **100%** | **60** |

## What every question includes

1. A realistic scenario (company, constraint, ask) and 4–5 options — one best answer.
2. **Correct answer** in bold.
3. **Why correct** — the feature/behaviour that satisfies the stated requirement.
4. **Why each other option is wrong** — the specific misconception, not just "incorrect".
5. Links to the knowledge-base doc and the section guide.
6. Many include a **Mermaid diagram with a walkthrough**.

## Suggested workflow

- Do one bank per sitting; mark every question you got wrong **or guessed**.
- For each mark, read the linked doc section, then redo the question tomorrow without looking.
- Track your misses by section; if one section is consistently < 75%, revisit its guide and labs.
