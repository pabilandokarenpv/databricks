# Databricks Architecture — Account, Workspaces, Control Plane, Compute Plane, Storage

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 1.1–1.2 · [Professional](../../certifications/data-engineer-professional/README.md) Sections 1.10, 4, 8 (where logs and compute live)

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

## Definition

Databricks splits into a **control plane** — the backend services Databricks runs (web app,
APIs, job scheduler, Unity Catalog service, notebook storage) — and a **compute plane** — where
your data is actually processed. The compute plane is either **serverless** (in Databricks'
cloud account) or **classic** (VMs launched inside your own cloud account and VPC). Your
table data lives in **cloud object storage**.

## Plain-English Analogy

A **ride-hailing company**. The app, dispatch, and billing (control plane) are run by the
company. The cars (compute) are either the company's own fleet waiting nearby — you tap and it's
there (**serverless**) — or your own car that the company's driver drives for you on your
property (**classic**). Your luggage (data) always stays in your own garage (your storage).

## Purpose

Separating control from compute lets Databricks manage the hard platform pieces centrally while
data processing happens close to your data — either fully managed (serverless) or inside your
network boundary (classic) when compliance demands it.

## How It Works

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
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Databricks object hierarchy — account, workspaces and metastore

![Databricks object hierarchy: account, workspaces, metastore](https://docs.databricks.com/aws/en/assets/images/object-hierarchy-966dee8fa239626134ed6b7278beab2c.png)

*Source: [Databricks docs — getting-started/high-level-architecture](https://docs.databricks.com/aws/en/getting-started/high-level-architecture)*

**How to read it, step by step**

1. **Account** at the top: identities, billing, and Unity Catalog metastores are managed here.
2. **Workspaces** belong to the account; several workspaces in the same region attach to the **same metastore**.
3. The **metastore** contains catalogs → schemas → tables/views/volumes/functions/models, visible from every attached workspace (subject to grants and workspace bindings).

**What it means for you:** Data governance lives at the *account* level, not inside one workspace — so dev and prod workspaces can see the same governed data with different permissions.

**Exam angle:** Associate §1.1/§7: one metastore per region; workspaces attach to it; catalogs can be bound to specific workspaces.

### Figure 2 — The whole platform on one page — Data Intelligence Platform reference architecture (AWS)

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

## Key Concepts / Components

### Account vs workspace vs metastore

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

### Serverless vs classic compute plane

| | Serverless | Classic |
|---|---|---|
| Where VMs run | Databricks' account | Your cloud account/VPC |
| Startup | Seconds | Minutes (VM provisioning) |
| Management | None (no instance types, no autoscaling config) | You pick instance types, workers, autoscaling, policies |
| Billing | DBUs (VM cost included) | DBUs + your cloud VM bill |
| Network control | Network connectivity configurations, private connectivity | Full VPC control |
| Customization | Limited (environment versions, dependency lists; no init scripts/Spark configs for most) | Full (init scripts, Spark configs, Docker, GPUs) |

### Workspace storage vs your data

| Storage | Holds | Notes |
|---|---|---|
| Workspace storage (system) | Query results, job run results, notebook revisions, cluster logs (when delivered) | Classic workspaces: an S3 bucket you provide — **don't modify it** |
| Workspace file system | Notebooks, workspace files, Git folders | Browsable in the workspace |
| **UC managed storage** | Managed tables & managed volumes | Location set at metastore/catalog/schema |
| **External locations** | External tables & volumes | Your existing buckets/containers |
| **DBFS** (Databricks File System) | Legacy file abstraction (`dbfs:/`) | **Legacy/deprecated pattern** — use UC volumes instead |

### Serverless workspaces

Newer **serverless workspaces** come with fully managed default storage — no customer bucket
required for workspace or default catalog storage — and can still connect your own storage via
external locations. **Databricks Free Edition** is a serverless workspace.

![Databricks serverless workspace architecture with default storage managed by Databricks](https://docs.databricks.com/aws/en/assets/images/serverless-workspaces-1634da84fc840966875dfee6e9f613e0.png)

*Source: [Databricks docs — High-level architecture](https://docs.databricks.com/aws/en/getting-started/high-level-architecture). Compared with the classic diagram above, the customer-account box is optional here: compute and default storage are both Databricks-managed, which is why Free Edition needs no cloud account at all.*

## Use Cases

| Requirement | Architecture choice |
|---|---|
| Fast interactive notebooks, no infra team | Serverless workspace / serverless compute |
| Regulator demands processing inside our VPC with our security agents | Classic compute in customer VPC |
| Same governed data visible in dev, analytics, and ML workspaces | One UC metastore, multiple workspaces, catalog bindings |
| Logs must be retained for audit | Cluster log delivery + `system.access.audit` |

## When NOT to (pitfalls)

- Don't store production data in **DBFS root** or workspace storage — use UC managed/external
  locations.
- Don't create one metastore per workspace in the same region — one metastore per region is the
  model.

## Why It's Important

- **Exam:** Associate 1.1 ("core components ... architecture") and 1.2 ("compute services ...
  limitations ... cost models"). Professional 8.1 asks where diagnostics live (Spark UI, cluster
  logs, system tables, query profile) — knowing the planes tells you.

## Pricing / Cost Model

Control plane is not billed separately; you pay DBUs for compute (serverless DBUs include VMs) and
your cloud provider for classic VMs and storage. See [`compute-options.md`](compute-options.md).

## Hands-on Lab

In Free Edition, open **Settings → Workspace** and **Catalog Explorer → Metastore details** (if
visible) to identify the metastore/region; create a catalog-less test by running
`SELECT current_metastore(), current_catalog(), current_schema();`.

## Exam Tips

- Control plane = **Databricks-managed services**; compute plane = **where data is processed**.
- Serverless compute plane runs in **Databricks' account**; classic in **yours**.
- **One metastore per region**, shared by many workspaces.
- DBFS root/mounts = legacy → prefer **UC volumes** and external locations.

## Related Terms

[Compute options](compute-options.md) · [UC object model](../unity-catalog/object-model-and-securables.md) ·
[Cloud fundamentals](../../00-foundations/11-cloud-fundamentals-for-databricks.md)
