# Data Privacy, PII & Compliance on Databricks — Anonymization, Pseudonymization, PII Detection & Masking in Pipelines, GDPR Erasure, Retention & Purging

> **Appears in:** [Professional](../../certifications/data-engineer-professional/README.md) Sections **6.3** (hashing, tokenization, suppression, generalization), **6.4** (compliant batch & streaming pipelines that detect and mask PII), **6.5** (purging strategies for retention/deletion e.g. GDPR erasure using Delta Lake and UC) · [Associate](../../certifications/data-engineer-associate/README.md) Section 7 (context)
> *Concepts first: [`../../00-foundations/09-data-quality-governance-security.md`](../../00-foundations/09-data-quality-governance-security.md).*

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **PII** | Personally identifiable information (names, emails, IDs). | Must be protected and deletable on request (GDPR/CCPA). |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **ABAC** | Attribute-based access control — policies driven by tags (e.g. any column tagged `pii`). | Secure many tables at once by tagging instead of writing per-table rules. |
| **Change Data Feed (CDF)** | A Delta feature that records row-level inserts, updates and deletes for each table version. | Lets downstream jobs process only what changed instead of the whole table. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Databricks SQL** | Databricks' data-warehouse experience: SQL editor, warehouses, dashboards, alerts. | Analytics and BI directly on lakehouse tables. |
| **Secret** | A securely stored value (password, token) read in code with `dbutils.secrets.get`. | Keeps credentials out of code and logs. |
| **Row filter / column mask** | Functions attached to a table that hide rows or mask column values depending on who is querying. | Fine-grained security (e.g. each region sees only its rows; only HR sees salaries). |
| **UDF** | User-defined function — your own function callable in SQL or DataFrames. | Custom logic Spark doesn't have built in (prefer built-ins when possible — they're faster). |
| **AI Functions** | SQL functions that call large language models (e.g. `ai_query`, `ai_classify`, `ai_summarize`). | Enriching text data inside pipelines and queries. |
| **Expectation** | A data-quality rule on a pipeline dataset (e.g. `id IS NOT NULL`) with an action: warn, drop row, or fail. | Catching bad data automatically and measuring quality every run. |
| **Streaming table** | A Delta table fed by a stream; each run processes only new input rows. | Incremental ingestion (append-only or CDC) with exactly-once guarantees. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
<!-- terms:end -->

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

### Figure 2 — Deletions flow through materialized views automatically

![Automatically handle deletions in materialized views](https://docs.databricks.com/aws/en/assets/images/gdpr-get-started-materialized-views-49ef8d8558e80e352f01c13905c91cd1.png)

*Source: [Databricks docs — security/privacy/gdpr-delta](https://docs.databricks.com/aws/en/security/privacy/gdpr-delta)*

**How to read it, step by step**

1. Delete rows in the source table.
2. On the next refresh the **materialized view** recomputes (incrementally or fully) and the rows disappear — no change to its definition.
3. No `skipChangeCommits`, no manual delete in the MV — the refresh handles it.
4. If the MV can be refreshed incrementally, only affected groups are recomputed; otherwise it fully recomputes.

**What it means for you:** MVs always reflect the current state of their sources, so upstream deletes flow through automatically — the easy case in a privacy deletion.

**Exam angle:** Professional §6: MVs handle upstream deletes; streaming tables do not.

### Figure 3 — Why streaming tables need extra care

![Handle deletions in streaming tables](https://docs.databricks.com/aws/en/assets/images/gdpr-get-started-streaming-652c414cbfbbd63f66d68232609ef50d.png)

*Source: [Databricks docs — security/privacy/gdpr-delta](https://docs.databricks.com/aws/en/security/privacy/gdpr-delta)*

**How to read it, step by step**

1. A streaming table processes each source row **once** and appends; a later delete in the source is a *change*, not a new row.
2. A plain streaming read fails on non-append changes in its source.
3. The streaming read sees a commit that *removed* rows; by default it raises an error because it can't express a delete as an append.
4. You must choose: ignore those commits (`skipChangeCommits`) and delete downstream yourself, or full refresh.

**What it means for you:** Streaming tables assume append-only sources; deletes and updates break that assumption, so privacy deletions need a deliberate strategy.

**Exam angle:** Professional §2–3, §6: source has updates/deletes → `skipChangeCommits` or read the change data feed.

### Figure 4 — Recommended: delete in source and target, read with skipChangeCommits

![Record deletion method that uses skipChangeCommits](https://docs.databricks.com/aws/en/assets/images/gdpr-get-started-streaming-update-76972933f9b61e77e8c1ce96c8974caf.png)

*Source: [Databricks docs — security/privacy/gdpr-delta](https://docs.databricks.com/aws/en/security/privacy/gdpr-delta)*

**How to read it, step by step**

1. Delete the user's rows from the **source** table and from the **streaming target** table directly.
2. Set `skipChangeCommits = true` on the streaming read so the stream ignores commits that only update/delete existing rows.
3. Order matters: delete downstream copies too, otherwise the target still holds the person's data.
4. After deleting, run **VACUUM** on each table so the old data files containing the rows are physically removed.

**What it means for you:** The stream keeps running uninterrupted; deletes are applied explicitly on both sides — the recommended approach when you can't afford to reprocess everything.

**Exam angle:** Professional §6: **skipChangeCommits** ignores non-append commits in a streaming source.

### Figure 5 — Alternative: delete in source and fully refresh the streaming table

![Record deletion method that performs a full refresh on the streaming table](https://docs.databricks.com/aws/en/assets/images/gdpr-get-started-streaming-full-refresh-c9fea88bb8b364a2894e0241c2af1ca1.png)

*Source: [Databricks docs — security/privacy/gdpr-delta](https://docs.databricks.com/aws/en/security/privacy/gdpr-delta)*

**How to read it, step by step**

1. Delete from the source, then **full refresh** the streaming table — it reprocesses all source data from scratch.
2. A full refresh truncates the streaming table and resets its checkpoint, then reads the entire source again.
3. Because the source no longer contains the deleted rows, the rebuilt table doesn't either.
4. Downstream tables then need refreshing too.

**What it means for you:** Simple, but expensive for large tables and impossible if the source doesn't keep all history (e.g. Kafka retention has expired) — that's why the docs prefer `skipChangeCommits`.

**Exam angle:** Professional §6: full refresh only when reprocessing is affordable and the source is complete.

### Figure 6 — End-to-end example — e-commerce medallion with a deletion request

![Example of deleting user records for an e-commerce company](https://docs.databricks.com/aws/en/assets/images/gdpr-get-started-example-85cf67f13fc0daf9181dc38bc59080ab.png)

*Source: [Databricks docs — security/privacy/gdpr-delta](https://docs.databricks.com/aws/en/security/privacy/gdpr-delta)*

**How to read it, step by step**

1. Bronze: raw orders/users; silver: cleaned users and orders; gold: aggregates.
2. The request flows: delete user in bronze/silver → refresh gold MVs → VACUUM.
3. Find the customer's rows via the `customer_id` key in every layer (lineage helps find all tables).
4. Delete in bronze and silver; streaming tables use `skipChangeCommits`; gold MVs refresh automatically.
5. Finally VACUUM to physically remove the files.

**What it means for you:** Shows the blueprint applied to a realistic set of tables — exactly the shape of a Professional scenario question.

**Exam angle:** Professional §6: recognise each step in a scenario question.
<!-- visuals:end -->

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
    Note over T: Rows logically removed in new version<br/>old versions + DVs still contain data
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
