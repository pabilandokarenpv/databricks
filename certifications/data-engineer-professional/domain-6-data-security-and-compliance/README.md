# Section 6: Ensuring Data Security and Compliance (8%)

~5 questions. It asks: **"Can you enforce least privilege, apply tag-driven ABAC at scale,
de-identify personal data with the right technique, build pipelines that detect and mask PII in
batch and streaming, and physically purge data to meet retention and erasure rules?"**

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
