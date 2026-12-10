# Data Privacy, PII & Compliance on Databricks — Anonymization, Pseudonymization, PII Detection & Masking in Pipelines, GDPR Erasure, Retention & Purging

> **Appears in:** [Professional](../../certifications/data-engineer-professional/README.md) Sections **6.3** (hashing, tokenization, suppression, generalization), **6.4** (compliant batch & streaming pipelines that detect and mask PII), **6.5** (purging strategies for retention/deletion e.g. GDPR erasure using Delta Lake and UC) · [Associate](../../certifications/data-engineer-associate/README.md) Section 7 (context)
> *Concepts first: [`../../00-foundations/09-data-quality-governance-security.md`](../../00-foundations/09-data-quality-governance-security.md).*

## Definition

Privacy engineering on Databricks combines **transformations** that de-identify data (hash, token,
generalize, suppress, encrypt), **governance** that restricts access (UC masks/filters/ABAC,
classification tags), and **lifecycle operations** that physically delete data to honour
retention and erasure requests (Delta `DELETE` → deletion-vector purge → `VACUUM`, across all
layers, plus CDF/history considerations).

## Plain-English Analogy

Shredding a customer's file isn't done when you remove it from the **index card** (logical delete).
Copies sit in the **archive boxes** (old Delta file versions), the **photocopy tray** (change data
feed), and other **departments** (silver, gold, shares). GDPR erasure means finding and shredding
every copy — and being able to prove it.

## How It Works — PII-aware medallion

```mermaid
flowchart LR
    SRC[Sources] --> BR["bronze (restricted)<br/>raw incl. PII<br/>short retention"]
    BR -->|"detect & classify PII<br/>(tags / ai_mask / regex)"| SV["silver<br/>pseudonymized keys (salted hash / token)<br/>generalized quasi-identifiers"]
    SV --> GD["gold<br/>aggregates; no direct identifiers"]
    VAULT[("token vault / lookup<br/>(highly restricted)")] -.-> SV
    ABAC["UC ABAC: mask columns tagged pii<br/>except pii_readers"] -.-> BR & SV
    ER["Erasure request"] --> DEL["DELETE in bronze/silver/gold + vault<br/>→ REORG PURGE (DVs) → VACUUM"]
```

## Key Concepts

### De-identification techniques in Databricks SQL / PySpark (Professional 6.3)

| Technique | SQL | Reversible | Notes |
|---|---|---|---|
| **Hashing (salted)** | `sha2(concat(lower(email), secret('pii','salt')), 256)` | ❌ | Deterministic → joinable pseudonym; salt prevents dictionary attacks; still personal data (pseudonymous) |
| **Tokenization** | Join to a token vault table / external tokenization service; `uuid()` tokens stored with mapping | ✅ via vault | Vault tightly restricted; erasure = delete vault entry (crypto-shredding style) |
| **Encryption** | `aes_encrypt(col, key)` / `aes_decrypt` with key from secrets | ✅ with key | Key management critical |
| **Masking (display)** | Column mask UDF; `mask(col)` function; `concat('***', right(phone,4))` | n/a | Query-time; data unchanged |
| **Suppression** | Drop column; `NULL` it; remove rare records | ❌ | Data minimisation |
| **Generalization** | `floor(age/10)*10`, `date_trunc('month', dob)`, `left(zip,3)` | ❌ | Reduces re-identification (k-anonymity) |
| **Redaction in text** | `regexp_replace(note, '[\\w.]+@[\\w.]+', '[EMAIL]')`, `ai_mask(text, array('email','phone'))` | ❌ | Unstructured fields |

```sql
SELECT
  sha2(concat(lower(trim(email)), secret('pii', 'salt')), 256) AS customer_key,     -- pseudonym
  concat(floor(age / 10) * 10, '-', floor(age / 10) * 10 + 9)  AS age_band,         -- generalization
  left(postal_code, 3)                                          AS postal_prefix,    -- generalization
  date_trunc('MONTH', birth_date)                               AS birth_month,
  ai_mask(support_note, array('person', 'email', 'phone'))     AS note_redacted,     -- AI function
  amount
FROM bronze.customers_raw;            -- name/email/phone columns suppressed (not selected)
```

### Detecting PII (Professional 6.4)

| Method | How |
|---|---|
| **UC data classification** | Automatically scans tables, suggests/applies classification **tags** (email, phone, national ID…) → ABAC policies mask them |
| Regex rules | `rlike` patterns for emails, phone numbers, card numbers (Luhn) |
| AI functions | `ai_classify`, `ai_extract`, `ai_mask` on free text |
| Expectations | Fail/quarantine if PII appears where it must not (`EXPECT (NOT note RLIKE '<email-regex>')`) |

**Batch and streaming**: the same transformation functions apply in streaming tables (per
micro-batch) — e.g., a streaming silver table that hashes and redacts on the way in, so PII never
reaches downstream layers. Make masking logic a **UC function** reused by batch and streaming code.

```sql
CREATE OR REFRESH STREAMING TABLE silver_tickets (
  CONSTRAINT no_raw_email EXPECT (NOT body RLIKE '[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+') ON VIOLATION DROP ROW
)
AS SELECT ticket_id,
          main.sec.pseudonymize(email) AS customer_key,
          ai_mask(body, array('email','phone','person')) AS body
   FROM STREAM(bronze_tickets);
```

### Purging & right to erasure (Professional 6.5)

```mermaid
sequenceDiagram
    participant Req as Erasure request (customer C42)
    participant Eng as Erasure job
    participant T as Delta tables (bronze/silver/gold)
    participant FS as Storage
    Req->>Eng: id = C42 (and its pseudonym key)
    Eng->>T: DELETE FROM each table WHERE customer_id/customer_key = ... (also vault)
    Note over T: Rows logically removed in new version;<br/>old versions + DVs still contain data
    Eng->>T: REORG TABLE ... APPLY (PURGE)  (if deletion vectors enabled)
    Eng->>FS: VACUUM (after retention period, e.g. 7 days)
    Note over FS: Unreferenced files with C42 physically deleted
    Eng->>Eng: Record proof (audit table / system.access.audit)
```

Key considerations:

| Consideration | Why |
|---|---|
| Delete in **every** layer and derived table | Bronze, silver, gold, feature tables, snapshots, exports, shares |
| **Deletion vectors** | `DELETE` only marks rows; run `REORG TABLE t APPLY (PURGE)` to rewrite files |
| **VACUUM** retention | Data remains in old files until vacuum after `delta.deletedFileRetentionDuration` (default 7 days) — set retention to meet the legal deadline (e.g. ≤ 30 days total) |
| **Time travel / clones** | Shallow clones reference source files; deep clones/backups need their own deletes |
| **Change Data Feed** | `_change_data` files keep deleted values until vacuumed |
| **Streaming downstream** | Streams reading a table that receives deletes need CDF or `skipChangeCommits` — plan propagation (e.g., CDF-driven deletes to gold) |
| **Token vault / crypto-shredding** | Deleting the token mapping or encryption key makes pseudonymized data unlinkable |
| **Retention policies** | Scheduled `DELETE WHERE event_date < current_date() - INTERVAL 3 YEARS` + vacuum |
| Managed tables + predictive optimization | PO runs VACUUM automatically (on its schedule) — still verify retention window meets policy |

```sql
DELETE FROM main.silver.customers WHERE customer_id = 'C42';
DELETE FROM main.gold.customer_ltv WHERE customer_key = sha2(concat('c42@email.com', secret('pii','salt')), 256);
REORG TABLE main.silver.customers APPLY (PURGE);
VACUUM main.silver.customers;                    -- default retention 7 days
-- Retention policy
DELETE FROM main.bronze.web_logs WHERE event_date < current_date() - INTERVAL 13 MONTHS;
```

### Governance side

- **Classification tags + ABAC** to mask PII everywhere by default.
- **Least privilege**: bronze PII schema restricted to the ingestion service principal.
- **Audit**: `system.access.audit` proves who accessed PII.
- **Clean Rooms / aggregated shares** for partner analysis without raw PII.

## Use Cases

- Marketing analytics on pseudonymous `customer_key` with no direct identifiers.
- Support ticket text redacted in a streaming pipeline.
- Monthly retention job deleting logs > 13 months, plus vacuum.
- GDPR erasure workflow orchestrated by a job with per-table deletes and verification queries.

## When NOT to

- Don't rely on unsalted hashes of low-entropy values (phone numbers) — brute-forceable.
- Don't consider data erased after `DELETE` alone.
- Don't set `VACUUM RETAIN 0 HOURS` casually — breaks concurrent readers; plan retention instead.

## Why It's Important

- **Exam:** Professional Section 6 (8%) is mostly this page; questions test technique selection and
  the DELETE → PURGE → VACUUM sequence.

## Hands-on Lab

Build a silver table with salted-hash keys and generalized ages, attach an email mask via ABAC-like
UDF, then perform an erasure: `DELETE`, `REORG ... PURGE`, `DESCRIBE HISTORY`, and try time travel
before/after `VACUUM` (with a short retention only in a sandbox). See
[Professional Domain 6 labs](../../certifications/data-engineer-professional/domain-6-data-security-and-compliance/labs.md).

## Exam Tips

- Consistent, non-reversible join key → **salted hash**; reversible by authorized team → **token
  vault** or encryption.
- Reduce precision (age bands, ZIP prefix) → **generalization**; remove → **suppression**.
- Physically erase → `DELETE` + (`REORG PURGE` if DVs) + **`VACUUM`** after retention.
- Detect PII at scale → **data classification tags**; mask centrally → **ABAC**.

## Related Terms

[ABAC & masks](../unity-catalog/row-filters-column-masks-and-abac.md) · [Table maintenance](../delta-lake/table-layout-and-optimization.md) ·
[CDF](../delta-lake/change-data-feed-and-uniform.md) · [AI functions](../advanced/semi-structured-variant-and-ai-functions.md)
