# Databricks — Complete Data Engineering Certification Documentation & Learning Compilation

A single, organized, from-scratch-to-professional reference for **data engineering on Databricks** —
built to **understand data engineering and the Databricks Data Intelligence Platform deeply** and to
**pass the Data Engineer Associate and Professional certifications**, not just memorize answers.

Written for technical and non-technical readers: every topic starts with a plain-English definition
and analogy before going deep into architecture, explained diagrams, code, and exam-level detail.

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
- **Official images** from Databricks and Apache Spark docs (architecture, Unity Catalog object model,
  medallion, Jobs UI, Spark cluster, Structured Streaming model, watermarks) — credited and explained.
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
| `STUDY-PLAN.md`, `RESOURCES.md` | ✅ Complete |

Keep it living: when Databricks renames a feature or updates an outline, edit the one canonical doc in
`01-databricks-fundamentals/`, then run `python3 cache_gen/gen_docs.py` (glossary + study guides) and
`python3 cache_gen/gen_exams.py` (questions).

## 📚 Start here

1. New to data engineering → [`00-foundations/`](00-foundations/README.md)
2. Know DE, new to Databricks → [`01-databricks-fundamentals/`](01-databricks-fundamentals/README.md)
3. Have an exam target → [`STUDY-PLAN.md`](STUDY-PLAN.md)
4. Studying a cert → its `README.md` (outline & weights) → section by section → `practice-questions/` →
   `exam-bank/` → `full-exams/`
5. Looking up a term → [`glossary/`](glossary/README.md)
6. Want to practice hands-on for free → [`labs/`](labs/README.md)
