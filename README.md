# Databricks — Complete Data Engineering Certification Documentation & Learning Compilation

A single, organized, from-scratch-to-professional reference for **data engineering on Databricks** —
built to **understand data engineering and the Databricks Data Intelligence Platform deeply** and to
**pass the Data Engineer Associate and Professional certifications**, not just memorize answers.

Written for technical and non-technical readers: every topic starts with a plain-English definition
and analogy before going deep into architecture, explained diagrams, code, and exam-level detail.

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Lakehouse** | Data-lake storage + warehouse reliability (via Delta Lake) + one governance layer (Unity Catalog). | One copy of data serving BI, data engineering and AI together. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **CDC** | Change data capture — capturing inserts, updates and deletes from a source as a stream of change events. | Keeping a copy in sync without reloading everything. |
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **AUTO CDC / APPLY CHANGES** | Pipeline API that applies a CDC feed to a target table in the correct order (`SEQUENCE BY`). | Builds SCD Type 1 or Type 2 tables without hand-written MERGE logic. |
| **Lakeflow Jobs** | Databricks' orchestrator (formerly Workflows): runs tasks on a schedule or trigger, in dependency order, with retries and alerts. | Automating production pipelines. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Git folder** | A workspace folder linked to a Git repository (formerly Repos). | Version control, branches and pull requests for notebooks and code. |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **OpenSharing (Delta Sharing)** | An open protocol for sharing live tables with other organizations without copying them. | Partners read current data directly; you can revoke access any time. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Parquet** | A columnar file format (stores data column by column, compressed). | Fast analytics — queries read only the columns they need. Delta tables are made of Parquet files. |
| **Lakeflow Connect** | Managed connectors that ingest from SaaS apps (Salesforce, Workday…) and databases (SQL Server, Postgres…). | No-code/low-code ingestion with incremental loads handled for you. |
<!-- terms:end -->

## 🎯 Goals

1. Teach the **general data-engineering foundations** first (storage formats, lakehouse, modeling,
   SQL, Spark, streaming/CDC, governance, CI/CD, cloud) — vendor-neutral.
2. Build a **Databricks-wide knowledge base** — one canonical doc per feature — that both certs link to.
3. Cover **every section, objective, and key term** of both exams, mapped to the official exam guides
   and cross-checked against CertSafari's topic and term lists.
4. Give everything a visual — Mermaid diagrams (all parsed/validated) and official Databricks/Spark
   images — and **explain every diagram**.
5. Provide **hands-on labs** on the free **Databricks Free Edition** and **630 practice questions**
   with every option explained.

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

## 🏆 Target Certifications

| Certification | Level | Exam version covered | Format | Folder |
|---|---|---|---|---|
| Databricks Certified **Data Engineer Associate** | Associate | Exam published May 4, 2026 (guide Aug 2026) — 7 sections | 45 scored Q · 90 min · USD 200 | [`certifications/data-engineer-associate`](certifications/data-engineer-associate) |
| Databricks Certified **Data Engineer Professional** | Professional | **New exam live Oct 9, 2026** — 9 sections | 60 scored Q · 120 min · USD 200 | [`certifications/data-engineer-professional`](certifications/data-engineer-professional) |

> Each cert README holds the full official outline, weights, and format. Re-check the official guide two
> weeks before your exam — Databricks updates outlines and renames products often (Delta Live Tables →
> Lakeflow Spark Declarative Pipelines, APPLY CHANGES → AUTO CDC, Workflows → Lakeflow Jobs, Repos → Git
> folders, Databricks Asset Bundles → Declarative Automation Bundles, Delta Sharing → OpenSharing).

## 📁 Repository Structure

```
databricks/
├── 00-foundations/                ← START HERE: vendor-neutral data engineering (11 docs)
│                                    storage formats, warehouse/lake/lakehouse, modeling & SCDs, SQL,
│                                    Python, distributed computing & Spark, batch/streaming/CDC,
│                                    quality/governance/security & privacy, DevOps/CI-CD, cloud
├── 01-databricks-fundamentals/    ← Databricks-wide knowledge base (31 docs), one feature per doc
│   ├── platform/                    architecture, compute & cost, workspace/volumes, Databricks SQL
│   ├── delta-lake/                  core (ACID, time travel, MERGE), layout & optimization, CDF/UniForm
│   ├── unity-catalog/               object model, privileges, masks/filters/ABAC, lineage/tags, sharing/federation
│   ├── spark/                       architecture, DataFrame & SQL cookbook, UDFs, performance & Spark UI
│   ├── ingestion/                   Auto Loader, COPY INTO/read_files, Lakeflow Connect
│   ├── pipelines/                   declarative pipelines, AUTO CDC & SCD, expectations
│   ├── streaming/                   Structured Streaming
│   ├── orchestration/               Lakeflow Jobs
│   ├── devops/                      Git folders, bundles, CLI/SDK/API, testing & dependencies
│   ├── observability/               system tables, monitoring/alerts/event logs
│   ├── security/                    privacy, PII, GDPR erasure
│   ├── modeling/                    medallion, gold objects, metric views
│   └── advanced/                    VARIANT, AI functions
├── certifications/
│   ├── data-engineer-associate/
│   │   ├── README.md                        ← exam overview, outline, weights, tactics
│   │   ├── topics-covered-in-this-exam.md   ← checklist: section → docs → key terms
│   │   ├── COMPLETE-STUDY-GUIDE.md          ← everything for this cert in one file
│   │   ├── domain-1 … domain-7/             ← section guide (README) + labs.md each
│   │   ├── practice-questions/              ← 45 domain-split Q (answer under each)
│   │   │   └── full-exams/                  ← 2 timed, blind 45-Q mocks + separate answer keys
│   │   └── exam-bank/                       ← 3 study-mode 45-Q banks, every option explained, diagrams
│   └── data-engineer-professional/          ← same pattern: 9 sections, 60-Q sets
├── glossary/                      ← A–Z: every doc's Definition (auto-generated) + 90+ exam terms
├── labs/                          ← Databricks Free Edition setup + lab index
├── diagrams/                      ← diagram & image conventions (Mermaid validation rules, image credits)
├── cache_gen/                     ← generators: questions (gen_exams.py) and glossary/guides (gen_docs.py)
├── CONTENT_TEMPLATE.md            ← the structure every topic doc follows
├── STUDY-PLAN.md                  ← phased plan: Foundations → Associate → Professional
└── RESOURCES.md                   ← official guides, CertSafari, Academy courses, docs entry points
```

## 🧩 How every topic is documented

Every foundation and knowledge-base doc follows [`CONTENT_TEMPLATE.md`](CONTENT_TEMPLATE.md):

**Definition → Plain-English analogy → Purpose → How it works (diagram + walkthrough) → Key concepts →
Code you should recognize → Use cases → When NOT to use / alternatives → Why it's important → Cost →
Hands-on lab → Exam tips → Related terms**

Each cert section guide adds: why the section is shaped the way it is, analogies per objective, an
objective → doc map, decision diagrams, worked exam-style scenarios, common traps, and a must-know
checklist.

## 🖼️ Diagrams & images

- **343 Mermaid diagrams** across the repo (architecture, decision trees, sequence flows, ER/star
  schemas, exam weights) — every one parsed with the official Mermaid library, every one explained.
- **87 official images** from the Databricks, Apache Spark and Apache Parquet docs — the Data Intelligence
  Platform reference architecture, Lakeflow Connect/batch/streaming reference flows, Unity Catalog object
  model, lineage graphs, Jobs UI views, pipeline expectations, query profile, Spark UI, Structured
  Streaming model and watermarks, privacy-deletion blueprints and more. **Every file** has relevant ones,
  each followed by a step-by-step walkthrough, what it means, and the exam angle.
- **Plain-English word box** at the top of every file: each technical term on that page (compute,
  cluster, DBU, driver, checkpoint, shuffle…) explained as *what it is* and *what it's for*.
  See [`diagrams/README.md`](diagrams/README.md).

## 🧪 Hands-on: Databricks Free Edition

Every section has a `labs.md` runnable on the free, serverless **Databricks Free Edition** — no cloud
account or bill. Labs needing features outside Free Edition are marked and include walkthroughs. See
[`labs/README.md`](labs/README.md).

## 📝 Practice questions — 630 total

| Resource (per cert) | Associate | Professional | Format |
|---|---|---|---|
| Domain-split practice (`practice-questions/`) | 45 | 60 | Answer + why right + why each option wrong, under each question |
| Full mock exams (`practice-questions/full-exams/`) | 2 × 45 | 2 × 60 | **Timed & blind**, separate answer-key files, score tracker |
| Exam banks (`exam-bank/`) | 3 × 45 | 3 × 60 | **Study mode**, mixed sections, every option explained, 11–14 explained diagrams per bank |
| **Total** | **270** | **360** | All scenarios distinct; section counts follow official weights |

Questions are authored once in `cache_gen/qdata/` and rendered by `cache_gen/gen_exams.py`, which
shuffles option order deterministically (balanced answer letters), interleaves sections like the real
exam, checks counts per section, and rejects duplicate scenarios.

## 📊 Build status

| Layer | Status |
|---|---|
| Repo structure, content template, diagram/image conventions | ✅ Complete |
| `00-foundations/` (11 docs, general data engineering) | ✅ Complete |
| `01-databricks-fundamentals/` (31 docs, Databricks-wide knowledge base) | ✅ Complete |
| Associate: overview + 7 section guides + 7 labs | ✅ Complete |
| Professional (Oct 9, 2026 outline): overview + 9 section guides + 9 labs | ✅ Complete |
| Topics checklists per cert | ✅ Complete |
| `COMPLETE-STUDY-GUIDE.md` per cert (single-file, generated) | ✅ Complete |
| Practice questions: 630 (domain sets, 4 timed mocks, 6 study banks) | ✅ Complete |
| Glossary (45 topic docs + 90+ terms, renamed-products table) | ✅ Complete |
| Official images in every file (87, each with walkthrough) + plain-English term boxes | ✅ Complete |
| `STUDY-PLAN.md`, `RESOURCES.md` | ✅ Complete |

Keep it living: when Databricks renames a feature or updates an outline, edit the one canonical doc in
`01-databricks-fundamentals/`, then run `python3 cache_gen/gen_exams.py` (questions), `python3 cache_gen/inject_visuals.py`
(images + plain-English boxes), `python3 cache_gen/gen_docs.py` (glossary + study guides), and
`inject_visuals.py` once more.

## 📚 Start here

1. New to data engineering → [`00-foundations/`](00-foundations/README.md)
2. Know DE, new to Databricks → [`01-databricks-fundamentals/`](01-databricks-fundamentals/README.md)
3. Have an exam target → [`STUDY-PLAN.md`](STUDY-PLAN.md)
4. Studying a cert → its `README.md` (outline & weights) → section by section → `practice-questions/` →
   `exam-bank/` → `full-exams/`
5. Looking up a term → [`glossary/`](glossary/README.md)
6. Want to practice hands-on for free → [`labs/`](labs/README.md)
