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
