# Databricks Certified Data Engineer Associate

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
