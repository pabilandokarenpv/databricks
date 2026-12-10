# Databricks Certified Data Engineer Professional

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
