# 00 — Foundations: General Data Engineering (Learn These First)

These docs teach the **vendor-neutral** ideas that both Databricks exams silently assume. They
don't teach Databricks features — they teach the concepts the features implement. If you already
work as a data engineer, skim each "Exam Tips" section and move on; if you don't, read them in
order before opening anything in [`01-databricks-fundamentals/`](../01-databricks-fundamentals/README.md).

```mermaid
flowchart LR
    F1[01 What is DE] --> F2[02 Storage & formats] --> F3[03 Warehouse / lake / lakehouse]
    F3 --> F4[04 Data modeling]
    F1 --> F5[05 SQL] --> F6[06 Python] --> F7[07 Distributed computing & Spark]
    F7 --> F8[08 Batch, streaming & CDC]
    F4 --> F9[09 Quality, governance & security]
    F6 --> F10[10 DevOps & CI/CD]
    F3 --> F11[11 Cloud fundamentals]
    F8 & F9 & F10 & F11 --> KB[01-databricks-fundamentals]
```

Read top to bottom: each arrow means "the right-hand doc uses terms defined in the left-hand doc".

| # | Doc | You'll be able to… | Feeds exam sections |
|---|---|---|---|
| 01 | [What is data engineering](01-what-is-data-engineering.md) | Speak the vocabulary: ETL/ELT, incremental, idempotent, freshness, lineage | All |
| 02 | [Data storage & file formats](02-data-storage-and-file-formats.md) | Explain columnar vs row, Parquet internals, small files, partitioning | Assoc 2, 6 · Pro 2, 5, 9 |
| 03 | [Warehouse vs lake vs lakehouse](03-warehouse-lake-lakehouse.md) | Explain what a table format adds; ACID; Delta vs Iceberg | Assoc 1 · Pro 2, 9 |
| 04 | [Data modeling](04-data-modeling.md) | Design star schemas, pick grain, choose SCD Type 1 vs 2 | Assoc 3 · Pro 1.7, 9 |
| 05 | [SQL for data engineering](05-sql-for-data-engineering.md) | Read/write joins, unions, window functions, MERGE, null handling | Assoc 3 · Pro 3 |
| 06 | [Python for data engineering](06-python-for-data-engineering.md) | Read PySpark, know driver vs executor, structure a testable project | Assoc 2–3 · Pro 1 |
| 07 | [Distributed computing & Spark](07-distributed-computing-and-spark.md) | Explain partitions, shuffles, skew, spill, broadcast joins, AQE | Assoc 3.5, 6 · Pro 5, 8 |
| 08 | [Batch, streaming & CDC](08-batch-streaming-and-cdc.md) | Pick an ingestion pattern; explain watermarks, checkpoints, CDC | Assoc 2 · Pro 1, 2 |
| 09 | [Quality, governance & security](09-data-quality-governance-security.md) | Explain quality actions, RBAC vs ABAC, PII techniques, GDPR erasure | Assoc 3.7, 7 · Pro 3.4, 6, 7 |
| 10 | [DevOps & CI/CD for data](10-devops-and-cicd-for-data.md) | Explain branching, PRs, environments, IaC, test pyramid | Assoc 5 · Pro 1, 8 |
| 11 | [Cloud fundamentals](11-cloud-fundamentals-for-databricks.md) | Map S3/ADLS/GCS, IAM, VPC, DBUs to Databricks concepts | Assoc 1, 7 · Pro 2, 5 |

**Done with foundations when:** you can explain, without notes, (1) why a shuffle is expensive,
(2) what a watermark does, (3) the difference between SCD Type 1 and 2, (4) why Parquet beats CSV
for analytics, and (5) why production code should never be edited directly in prod.

Next: [`01-databricks-fundamentals/`](../01-databricks-fundamentals/README.md).

<!-- visuals:start -->
<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **ETL / ELT** | Extract, Transform, Load — get data, clean/reshape it, store it (ELT = load first, transform inside the platform). | Turning raw data into usable tables. |
| **Idempotent** | Safe to run more than once with the same result (no duplicates). | Retries and re-runs don't corrupt data. |
| **Lineage** | An automatic record of which tables, columns, jobs and notebooks data flowed through. | Impact analysis, debugging bad data, compliance audits. |
| **Parquet** | A columnar file format (stores data column by column, compressed). | Fast analytics — queries read only the columns they need. Delta tables are made of Parquet files. |
| **Lakehouse** | Data-lake storage + warehouse reliability (via Delta Lake) + one governance layer (Unity Catalog). | One copy of data serving BI, data engineering and AI together. |
| **ACID** | Atomic, Consistent, Isolated, Durable — guarantees that a write fully happens or not at all, and readers never see half-written data. | Reliable tables even with many writers and failures. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **SCD Type 1 / Type 2** | Slowly changing dimension: Type 1 overwrites old values; Type 2 keeps history with start/end dates per version. | Type 1 for "current state"; Type 2 when you must know what a value was at a past time. |
| **MERGE** | SQL upsert: update matching rows, insert new ones (and optionally delete) in one atomic command. | Applying changes or deduplicating into a target table. |
| **Driver** | The "manager" machine in a cluster: runs your program and splits the work into tasks. | Coordinates the workers. If you pull too much data back to it (e.g. `collect()`), it runs out of memory. |
| **Worker / executor** | The "worker" machines/processes that actually process chunks of data in parallel. | More workers = more data processed at the same time. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
| **Skew** | When one key/partition has far more data than the others, so one task runs much longer. | Explains "99% done, one task still running". Fixed with AQE skew handling, salting or broadcasting. |
| **Spill** | When data doesn't fit in memory and Spark writes it temporarily to disk. | A sign of too-large partitions or skew; slows queries down. |
<!-- terms:end -->

## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — The whole platform on one page — Data Intelligence Platform reference architecture (AWS)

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
