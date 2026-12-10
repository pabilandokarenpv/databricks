# Section 6: Ensuring Data Security and Compliance (8%)

~5 questions. It asks: **"Can you enforce least privilege, apply tag-driven ABAC at scale,
de-identify personal data with the right technique, build pipelines that detect and mask PII in
batch and streaming, and physically purge data to meet retention and erasure rules?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Privilege / GRANT** | A permission (e.g. `SELECT`, `MODIFY`, `USE CATALOG`) given to a user, group or service principal with `GRANT`. | Controls who can see or change which data. |
| **ABAC** | Attribute-based access control — policies driven by tags (e.g. any column tagged `pii`). | Secure many tables at once by tagging instead of writing per-table rules. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **PII** | Personally identifiable information (names, emails, IDs). | Must be protected and deletable on request (GDPR/CCPA). |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Change Data Feed (CDF)** | A Delta feature that records row-level inserts, updates and deletes for each table version. | Lets downstream jobs process only what changed instead of the whole table. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Principal / service principal** | A principal is any identity (user, group, service principal). A service principal is a non-human identity for automation. | Production jobs should run as a service principal, not a person. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **External location** | A Unity Catalog object pairing a cloud storage path with a storage credential. | Controls who may read/write files or create tables at that path. |
| **Repair run** | Re-running only the failed tasks of a job run (and their dependents). | Recover quickly without redoing successful work. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
<!-- terms:end -->

## Why this section is shaped the way it is

Privacy law turns into engineering requirements: who can see what, what form identifiers take, and
when data must physically disappear. Distractors confuse pseudonymization with anonymization, think
`DELETE` alone satisfies erasure, or solve "at scale" with per-table views.

## Plain-English analogies

- **Least privilege** = staff badges that open only the rooms their job needs.
- **ABAC with governed tags** = "every drawer labelled *confidential* locks automatically for
  everyone outside Legal".
- **Salted hash** = a nickname everyone can use consistently, nobody can reverse.
- **Token vault** = a coat check — the ticket means nothing without the counter.
- **Generalization** = saying "30s, Metro Manila" instead of "37, 1634 Taguig".
- **Erasure** = shredding every copy, including the archive boxes (old versions) and the photocopy
  tray (CDF).

Docs: [`privileges-and-access-control.md`](../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) ·
[`row-filters-column-masks-and-abac.md`](../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) ·
[`data-privacy-pii-and-compliance.md`](../../../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md) ·
[`table-layout-and-optimization.md`](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) ·
foundation [`09-data-quality-governance-security.md`](../../../00-foundations/09-data-quality-governance-security.md)

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Blueprint — deleting a person's records across bronze/silver/gold

![How to delete records across a medallion architecture](https://docs.databricks.com/aws/en/assets/images/gdpr-get-started-blueprint-a8da55507f99ccdab28552fc3f6ed641.png)

*Source: [Databricks docs — security/privacy/gdpr-delta](https://docs.databricks.com/aws/en/security/privacy/gdpr-delta)*

**How to read it, step by step**

1. **Find:** identify every table containing the user's data (use lineage and tags such as `pii`).
2. **Delete at the source layer** (`DELETE FROM bronze WHERE user_id = …`).
3. **Propagate:** downstream tables must also lose the rows — materialized views recompute; streaming tables need special handling.
4. **Purge physically:** Delta deletes are logical until **VACUUM** removes the old data files (and deletion vectors are purged with `REORG … APPLY (PURGE)`).

**What it means for you:** A right-to-be-forgotten request is only complete when the bytes are gone from storage — not merely hidden from the latest version via time travel.

**Exam angle:** Professional §6: DELETE + **VACUUM** (respect retention) to physically remove data; consider shorter retention for PII tables.

### Figure 2 — How a Databricks Clean Room works

![Clean rooms simple architecture and flow, with output tables](https://docs.databricks.com/aws/en/assets/images/clean-rooms-flow-output-e68cf079658e82c4fee80501d998a4ce.png)

*Source: [Databricks docs — clean-rooms](https://docs.databricks.com/aws/en/clean-rooms/)*

**How to read it, step by step**

1. Two (or more) **collaborators** each add their own data assets to a shared **clean room** — neither sees the other's raw rows.
2. Approved **notebooks** run inside the clean room on serverless compute against the combined data.
3. Results are written to **output tables** that are shared back only to the designated collaborator.

**What it means for you:** Clean rooms answer *"we want to join our customer lists to measure overlap, but neither side may see the other's data"* — privacy-safe collaboration built on OpenSharing.

**Exam angle:** Associate §7 / Professional §6: privacy-preserving joint analysis → **Clean Rooms**; plain read-only distribution → **OpenSharing**.

### Figure 3 — Storage credentials → external locations → cloud storage paths

![Relationship between storage credentials, external locations, and cloud storage](https://docs.databricks.com/aws/en/assets/images/external-locations-overview-b859ea8737cef28752918431fd816730.png)

*Source: [Databricks docs — connect/unity-catalog/cloud-storage](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/)*

**How to read it, step by step**

1. A **storage credential** wraps an AWS **IAM role** that is allowed to read/write certain S3 buckets.
2. An **external location** = *one S3 path* + *one storage credential*. Several external locations can reuse the same credential.
3. Users never see the IAM role; they are granted privileges on the external location (`READ FILES`, `WRITE FILES`, `CREATE EXTERNAL TABLE`, `CREATE EXTERNAL VOLUME`).
4. External tables and external volumes must live under a path covered by an external location.

**What it means for you:** This two-object design separates *who can authenticate to AWS* (admins manage credentials) from *who can use which folder* (GRANTs on external locations).

**Exam angle:** Associate §7 / Professional §6–7: to create an external table on `s3://bucket/path` you need an **external location** covering that path and `CREATE EXTERNAL TABLE` on it.
<!-- visuals:end -->

## 6.1 — Least-privilege ACLs (UC objects & workspace resources)

| Principal | Least privilege |
|---|---|
| Analysts | `USE CATALOG`, `USE SCHEMA`, `SELECT` on gold schema |
| Ingestion SP | `USE`, `MODIFY`, `SELECT` on bronze; `READ VOLUME` on landing; `READ FILES` on external location |
| Transform SP | `SELECT` bronze/silver, `MODIFY` silver/gold |
| On-call engineer | Job: `CAN MANAGE RUN` (run/cancel/repair) — not `CAN MANAGE` |
| Report viewers | Job/dashboard: `CAN VIEW`; warehouse: `CAN USE` |
| Developers | Cluster: `CAN ATTACH TO`/`CAN RESTART`; no prod catalog MODIFY |

## 6.2 — ABAC with governed tags

```mermaid
flowchart LR
    CL["Data classification<br/>(auto PII detection)"] --> TG["Governed tags<br/>pii=email|phone|ssn"]
    TG --> POL["Policies at catalog/schema:<br/>COLUMN MASK fn TO users EXCEPT pii_readers<br/>ROW FILTER fn TO regional groups"]
    POL --> ALL["All matching tables/columns —<br/>current & future"]
```

Governed tags (controlled keys/values, permissioned assignment) are required for policies; policies
inherit by scope; new objects with matching tags are covered automatically.

## 6.3 — Anonymization & pseudonymization

| Need | Technique | Reversible | GDPR status |
|---|---|---|---|
| Consistent join key, not reversible | **Salted hash** (`sha2(concat(x, secret_salt),256)`) | ❌ (but linkable) | Pseudonymous → still personal data |
| Authorized re-identification | **Tokenization** (vault) / encryption | ✅ | Pseudonymous |
| Remove field entirely | **Suppression** | ❌ | Minimisation |
| Reduce precision | **Generalization** (age bands, ZIP prefix, month of birth) | ❌ | Toward anonymous (with k-anonymity) |
| Hide at query time by role | **Masking** (column mask / ABAC) | n/a | Access control |

## 6.4 — Compliant pipelines that detect & mask PII (batch and streaming)

```mermaid
flowchart LR
    B["bronze (restricted)"] -->|"streaming table:<br/>hash ids, ai_mask free text,<br/>drop raw PII columns"| S["silver (pseudonymous)"]
    S --> G["gold (aggregated)"]
    X["expectation:<br/>NOT body RLIKE email-regex<br/>→ DROP / quarantine"] -.-> S
    U["UC functions for masking logic<br/>(shared by batch & streaming)"] -.-> S
```

- Same masking functions (UC functions) used in streaming tables and batch jobs.
- Expectations assert no raw PII leaks downstream.
- Classification tags + ABAC as defence in depth.

## 6.5 — Purging for retention & erasure

Sequence: **DELETE** rows in every table (bronze/silver/gold, feature tables, vault) → **`REORG TABLE
… APPLY (PURGE)`** if deletion vectors → **`VACUUM`** after retention (default 7 days; configure so
total time meets legal deadline) → verify; remember **CDF files**, **shallow clones**, **deep-clone
backups**, **shares/exports**. Retention: scheduled `DELETE WHERE date < cutoff` + vacuum (predictive
optimization can run VACUUM for managed tables). Crypto-shredding: delete a per-user key/token mapping.

## Worked scenarios

1. **Marketing must join customers across systems without seeing emails.** → Salted **hash** of
   normalized email as join key.
2. **Fraud team occasionally needs original card holder for confirmed cases.** → **Tokenization** with
   restricted vault.
3. **Publish dataset with ages and ZIPs but reduce re-identification risk.** → **Generalize** age bands
   & ZIP prefixes; suppress rare combinations.
4. **Mask all PII columns across 5,000 tables, including ones created next month.** → Governed tags +
   **ABAC** policy at catalog level.
5. **Erasure request; table has deletion vectors and CDF.** → DELETE → REORG PURGE → VACUUM; account for
   CDF files and downstream copies.
6. **On-call engineer must restart failed runs but not edit job config.** → `CAN MANAGE RUN`.
7. **Free-text support notes contain phone numbers; must be removed in streaming silver.** → `ai_mask`
   / regex redaction in a streaming table + expectation.

## Common traps

| Trap | Reality |
|---|---|
| Hashing = anonymization | Pseudonymization (still personal data) |
| DELETE satisfies erasure | Old files remain until VACUUM (and DVs need purge) |
| ABAC uses any tag | Requires **governed** tags |
| CAN MANAGE for on-call | Too broad — CAN MANAGE RUN |

## Must-know checklist

- [ ] Least-privilege grants for each persona (UC + workspace ACLs)
- [ ] ABAC + governed tags mechanics
- [ ] Hash vs token vs encryption vs generalize vs suppress vs mask
- [ ] PII-safe streaming patterns
- [ ] DELETE → PURGE → VACUUM; CDF/clones/backups considerations

Labs: [`labs.md`](labs.md) · Practice: [`../practice-questions/domain-6-questions.md`](../practice-questions/domain-6-questions.md)
