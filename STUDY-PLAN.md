# Study Plan — En's Path: Foundations → Data Engineer Associate → Data Engineer Professional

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
