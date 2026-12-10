# Professional — Section 6: Ensuring Data Security and Compliance — Practice Questions (5)

Covers [Section 6 (8%)](../domain-6-data-security-and-compliance/README.md). Each question is followed immediately by the correct answer, why it's right, and why every other option is wrong. Work them right after studying the section; a miss means re-read the linked doc.

---

## Question 1

*(Section 6: Ensuring Data Security and Compliance (8%))*

An on-call engineer must be able to view, trigger, cancel, and repair runs of the production `orders_etl` job, but must not edit its definition or permissions. Which permission should be granted on the job?

A) CAN MANAGE
B) CAN VIEW
C) CAN MANAGE RUN
D) IS OWNER

**Correct Answer: C**

**Why correct:** CAN MANAGE RUN allows running, cancelling, and repairing without editing configuration.

**Why the others are wrong:**
- **A** — CAN MANAGE allows editing and permission changes — too broad.
- **B** — CAN VIEW can't run or repair.
- **D** — Ownership is the broadest control.

Reference: [privileges-and-access-control.md](../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 6 guide](../domain-6-data-security-and-compliance/README.md)

---

## Question 2

*(Section 6: Ensuring Data Security and Compliance (8%))*

A retailer must mask all columns classified as national ID numbers across 7,000 tables in the `prod` catalog for everyone except the `compliance` group, including tables created in future. The classification is already applied as governed tags. Which approach meets this at scale?

A) Per-table column masks applied by each table owner
B) Encrypt all national IDs with a single shared key and give the key to compliance
C) A catalog-level ABAC column-mask policy matching the governed tag value, applied TO all users EXCEPT compliance
D) Dynamic views per table

**Correct Answer: C**

**Why correct:** ABAC policies centrally apply masks to all matching tagged columns in scope, including future ones.

**Why the others are wrong:**
- **A** — Per-table masks don't scale and miss new tables.
- **B** — Shared-key encryption isn't role-aware masking and complicates key management.
- **D** — Views multiply objects and can be bypassed.

Reference: [row-filters-column-masks-and-abac.md](../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [Section 6 guide](../domain-6-data-security-and-compliance/README.md)

---

## Question 3

*(Section 6: Ensuring Data Security and Compliance (8%))*

Marketing must join customer behavior across three systems using email as the key, without any analyst ever seeing raw emails, and the key must not be reversible by analysts. Which technique fits?

A) Generalize emails to their domain only
B) A keyed/salted hash (e.g., `sha2(concat(lower(email), secret_salt), 256)`) used as a pseudonymous join key
C) Suppress the email column
D) Tokenize with a vault accessible to all analysts

**Correct Answer: B**

**Why correct:** A salted hash is deterministic (joinable) and not reversible without the secret; it's pseudonymization.

**Why the others are wrong:**
- **A** — Domains aren't unique keys.
- **C** — Suppression removes the join key.
- **D** — A vault accessible to analysts allows re-identification.

Reference: [data-privacy-pii-and-compliance.md](../../../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md) · [Section 6 guide](../domain-6-data-security-and-compliance/README.md)

---

## Question 4

*(Section 6: Ensuring Data Security and Compliance (8%))*

A streaming pipeline ingests chat transcripts containing names, phone numbers, and emails. Silver must contain no raw PII, and the pipeline should prevent any leak from reaching silver. Which design fits?

A) Store transcripts unchanged and restrict SELECT on silver
B) Mask PII only in gold dashboards
C) In the streaming silver table, apply PII redaction (e.g., `ai_mask` or regex replacement in a shared UC function) and add expectations that drop/quarantine rows still matching PII patterns
D) Run a monthly batch job to clean silver

**Correct Answer: C**

**Why correct:** Redacting in-stream with reusable functions plus expectations provides defense in depth before data lands in silver.

**Why the others are wrong:**
- **A** — Access restriction doesn't remove PII from silver.
- **B** — PII would persist in silver.
- **D** — Monthly cleanup leaves PII in silver for weeks.

Reference: [data-privacy-pii-and-compliance.md](../../../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md) · [Section 6 guide](../domain-6-data-security-and-compliance/README.md)

---

## Question 5

*(Section 6: Ensuring Data Security and Compliance (8%))*

A customer invokes the right to erasure. Their rows exist in bronze, silver, and gold Delta tables (deletion vectors enabled; CDF enabled on silver). Which sequence ensures the data is physically removed?

A) DELETE the rows, then rely on time travel being disabled
B) DELETE the rows in every table → `REORG TABLE ... APPLY (PURGE)` on DV-enabled tables → VACUUM after the retention period (which also cleans CDF files), and verify
C) DELETE the rows in gold only
D) Run OPTIMIZE once

**Correct Answer: B**

**Why correct:** DELETE is logical; purging DVs rewrites files; VACUUM physically removes unreferenced files including old data and change data after retention.

**Why the others are wrong:**
- **A** — Time travel isn't 'disabled' by default; old files remain until VACUUM.
- **C** — Data remains in bronze/silver.
- **D** — OPTIMIZE alone doesn't delete old files.

Reference: [data-privacy-pii-and-compliance.md](../../../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md) · [Section 6 guide](../domain-6-data-security-and-compliance/README.md)

---

<!-- visuals:start -->
---

## Visual review — official images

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
<!-- visuals:end -->

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
| **Repair run** | Re-running only the failed tasks of a job run (and their dependents). | Recover quickly without redoing successful work. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Privilege / GRANT** | A permission (e.g. `SELECT`, `MODIFY`, `USE CATALOG`) given to a user, group or service principal with `GRANT`. | Controls who can see or change which data. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Row filter / column mask** | Functions attached to a table that hide rows or mask column values depending on who is querying. | Fine-grained security (e.g. each region sees only its rows; only HR sees salaries). |
| **ABAC** | Attribute-based access control — policies driven by tags (e.g. any column tagged `pii`). | Secure many tables at once by tagging instead of writing per-table rules. |
| **Secret** | A securely stored value (password, token) read in code with `dbutils.secrets.get`. | Keeps credentials out of code and logs. |
| **PII** | Personally identifiable information (names, emails, IDs). | Must be protected and deletable on request (GDPR/CCPA). |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
<!-- terms:end -->
