# 01 — Databricks Fundamentals: the Databricks-Wide Knowledge Base

This folder is the **single source of truth per Databricks feature** — the equivalent of the AWS
repo's `services/` folder. A feature like Auto Loader or Unity Catalog privileges is tested on
**both** certifications; instead of repeating it in each cert folder, the cert domain docs link
here. Read [`00-foundations/`](../00-foundations/README.md) first.

Every doc follows [`CONTENT_TEMPLATE.md`](../CONTENT_TEMPLATE.md): Definition → Analogy → Purpose →
How it works (explained diagram) → Key concepts → Code → Use cases → When NOT to use → Why it
matters → Cost → Lab → Exam tips → Related terms.

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Auto Loader** | Databricks' incremental file ingester (`cloudFiles` source): finds and loads only new files from cloud storage. | Ingesting landing-zone files reliably at any scale, with schema inference and evolution. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Privilege / GRANT** | A permission (e.g. `SELECT`, `MODIFY`, `USE CATALOG`) given to a user, group or service principal with `GRANT`. | Controls who can see or change which data. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Compute plane** | Where the machines that process your data run — in your AWS account (classic) or Databricks' (serverless). | Separates processing (and data) from the management layer for security. |
| **Access mode** | Cluster setting for who can use it and how it's secured: *Standard* (shared, multi-user) or *Dedicated* (one user/group). | Required for Unity Catalog security; decides which features and languages are allowed. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Secret** | A securely stored value (password, token) read in code with `dbutils.secrets.get`. | Keeps credentials out of code and logs. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **Databricks SQL** | Databricks' data-warehouse experience: SQL editor, warehouses, dashboards, alerts. | Analytics and BI directly on lakehouse tables. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Query profile** | A visual breakdown of how a SQL query ran: operators, time, rows, spill. | Finding why a SQL query is slow. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **ACID** | Atomic, Consistent, Isolated, Durable — guarantees that a write fully happens or not at all, and readers never see half-written data. | Reliable tables even with many writers and failures. |
<!-- terms:end -->

## Map of the platform

```mermaid
flowchart TB
    subgraph Ingest["ingestion/"]
        AL[Auto Loader] --- CI[COPY INTO / read_files] --- LC[Lakeflow Connect]
    end
    subgraph Process["pipelines/ · streaming/ · spark/"]
        SDP[Declarative pipelines] --- CDC[AUTO CDC / SCD] --- DQ[Expectations]
        SS[Structured Streaming] --- DF[DataFrame & SQL] --- UDF[UDFs] --- PERF[Performance]
    end
    subgraph Store["delta-lake/ · modeling/"]
        DL[Delta core] --- LAY[Layout & optimization] --- CDF[CDF & UniForm] --- MED[Medallion & metric views]
    end
    subgraph Gov["unity-catalog/ · security/"]
        OM[Object model] --- PRIV[Privileges] --- ABAC[Masks, filters, ABAC] --- LIN[Lineage & tags] --- SHARE[Sharing, federation, clean rooms] --- PII[Privacy & GDPR]
    end
    subgraph Ops["orchestration/ · devops/ · observability/"]
        JOBS[Lakeflow Jobs] --- GIT[Git folders] --- DAB[Bundles] --- CLI[CLI/SDK/API] --- TEST[Testing & deps] --- SYS[System tables] --- MON[Monitoring & alerts]
    end
    PLAT["platform/: architecture · compute · workspace & volumes · Databricks SQL"] --> Ingest & Process & Store & Gov & Ops
```

<!-- visuals:start -->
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
<!-- visuals:end -->

## Contents

| Area | Doc | Associate sections | Professional sections |
|---|---|---|---|
| **Platform** | [Data Intelligence Platform & product names](platform/lakehouse-and-data-intelligence-platform.md) | 1.1 | all |
| | [Architecture: account, workspace, control & compute plane](platform/architecture-control-and-compute-plane.md) | 1.1, 1.2 | 1.10, 8.1 |
| | [Compute options, access modes, cost](platform/compute-options.md) | 1.2, 6.5 | 1.10, 5 |
| | [Workspace, notebooks, dbutils, secrets, volumes](platform/workspace-notebooks-and-volumes.md) | 2.1, 2.5 | 1.1 |
| | [Databricks SQL: warehouses, dashboards, alerts, query profile](platform/databricks-sql.md) | 1.2, 4.2 | 4.4, 5.5 |
| **Delta Lake** | [Delta core: log, ACID, time travel, schema, DML, MERGE, clones](delta-lake/delta-lake-core.md) | 1.1, 2, 3, 7.1 | 1.7, 5, 6.5 |
| | [Layout: partitioning, Z-order, liquid clustering, OPTIMIZE, VACUUM, DVs, PO, disk cache](delta-lake/table-layout-and-optimization.md) | 6.4 | 5.1–5.3, 5.6, 9.1 |
| | [Change Data Feed, UniForm, Iceberg](delta-lake/change-data-feed-and-uniform.md) | — | 2.1–2.2, 5.4, 9.1 |
| **Unity Catalog** | [Object model, managed vs external, locations](unity-catalog/object-model-and-securables.md) | 1.1, **7.1** | 5.1, 6, 7 |
| | [Privileges, GRANT/REVOKE/DENY, inheritance](unity-catalog/privileges-and-access-control.md) | **7.2** | 6.1, **7.2** |
| | [Row filters, column masks, ABAC, governed tags](unity-catalog/row-filters-column-masks-and-abac.md) | **7.3, 7.4** | **6.2**, 6.4 |
| | [Lineage, tags, comments, discovery](unity-catalog/lineage-tags-and-discovery.md) | 7 | **7.1**, 4.1 |
| | [OpenSharing, Lakehouse Federation, Clean Rooms](unity-catalog/sharing-federation-and-clean-rooms.md) | — | **2.4, 2.5** |
| **Spark** | [Spark architecture on Databricks](spark/spark-architecture.md) | 3.5, 6.3 | 5.5, 8.1 |
| | [DataFrame API & Spark SQL cookbook](spark/dataframe-api-and-spark-sql.md) | **3.1–3.4** | **3.1**, 1.11 |
| | [UDFs: SQL, UC, Python, pandas](spark/udfs-and-functions.md) | 7.3 | **1.3** |
| | [Performance tuning, Spark UI, query profile](spark/performance-tuning-and-spark-ui.md) | **3.5, 6.3**, 6.5 | **5.5, 8.1** |
| **Ingestion** | [Auto Loader](ingestion/auto-loader.md) | **2.3**, 2.6 | **1.4**, 2.1 |
| | [COPY INTO, read_files, uploads](ingestion/copy-into-and-file-ingestion.md) | 2.1, **2.2**, 2.6 | 2.1 |
| | [Lakeflow Connect, DB CDC, message buses, JDBC/REST](ingestion/lakeflow-connect.md) | **2.1, 2.4–2.7** | 2.1, **2.3** |
| **Pipelines** | [Lakeflow Spark Declarative Pipelines](pipelines/lakeflow-declarative-pipelines.md) | **3.6**, 4.2 | **1.4, 1.6, 1.8**, 4.3 |
| | [AUTO CDC & SCD Type 1/2](pipelines/auto-cdc-and-scd.md) | — | **1.7, 2.2** |
| | [Data quality expectations & quarantine](pipelines/data-quality-expectations.md) | **3.7** | **3.4** |
| **Streaming** | [Structured Streaming](streaming/structured-streaming.md) | 2.1 | **1.12**, 1.8, 2.1 |
| **Orchestration** | [Lakeflow Jobs](orchestration/lakeflow-jobs.md) | **4.1–4.4**, 6.1–6.2 | **1.5, 1.9, 8.2**, 4.5 |
| **DevOps** | [Git folders](devops/git-folders.md) | **5.1** | **8.4** |
| | [Declarative Automation Bundles](devops/declarative-automation-bundles.md) | **5.2, 5.3** | **1.1, 8.3** |
| | [CLI, SDK, REST API](devops/cli-sdk-rest-api.md) | **5.4** | 1.5, **4.2** |
| | [Testing & dependencies](devops/testing-and-dependencies.md) | 6.5 | **1.1, 1.2, 1.11** |
| **Observability** | [System tables](observability/system-tables.md) | 6.1 | **4.1**, 8.1 |
| | [Monitoring, alerts, event logs](observability/monitoring-alerts-and-event-logs.md) | **6.1, 6.2** | **4.2–4.5** |
| **Security** | [Data privacy, PII & GDPR](security/data-privacy-pii-and-compliance.md) | 7 | **6.3–6.5** |
| **Modeling** | [Medallion, gold objects, metric views](modeling/medallion-and-dimensional-modeling.md) | **3.6** | **9.1, 9.2** |
| **Advanced** | [VARIANT & AI functions](advanced/semi-structured-variant-and-ai-functions.md) | 2.7, 3.3 | **3.2, 3.3** |

**Bold** = primary home of that exam objective.

## Renamed products cheat sheet (memorize)

| Current name (exam) | Formerly |
|---|---|
| Lakeflow Spark Declarative Pipelines / Lakeflow pipelines | Delta Live Tables (DLT) |
| AUTO CDC (`create_auto_cdc_flow`) | APPLY CHANGES INTO (`apply_changes`) |
| Lakeflow Jobs | Databricks Workflows / Jobs |
| Git folders | Repos |
| Declarative Automation Bundles | Databricks Asset Bundles (DABs) |
| OpenSharing | Delta Sharing |
| Standard / Dedicated access mode | Shared / Single user access mode |
| Disk cache | Delta cache |
| Data quality monitoring | Lakehouse Monitoring |
| AI/BI dashboards; Genie Agents | Lakeview dashboards; Genie spaces |
| Unity Catalog volumes | DBFS mounts / FileStore |
