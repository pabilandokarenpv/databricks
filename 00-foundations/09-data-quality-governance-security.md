# Data Quality, Governance & Security Fundamentals — Trust, Access, PII, Privacy Law

> **Appears in:** Foundation for [Associate](../certifications/data-engineer-associate/README.md) Sections 3.7 (quality checks) and 7 (governance & security, 15%) and [Professional](../certifications/data-engineer-professional/README.md) Sections 3.4 (expectations), 6 (security & compliance), 7 (governance).

## Definition

- **Data quality** — how fit data is for its use: accurate, complete, consistent, timely, valid,
  unique.
- **Data governance** — the policies, ownership, metadata, and controls that decide *what* data
  exists, *who* is responsible for it, *who* may use it, and *how* it may be used.
- **Data security** — technical controls enforcing governance: authentication, authorization,
  encryption, masking, auditing.
- **Privacy/compliance** — meeting legal duties about personal data (GDPR, CCPA, HIPAA, PCI-DSS,
  the Philippine Data Privacy Act).

## Plain-English Analogy

A **hospital**: *quality* is making sure each chart has the right patient, the right dosage, and
is up to date; *governance* is the rules about who owns each chart and who may read it;
*security* is the badge doors, the locked cabinets, and the log of who opened which chart;
*privacy compliance* is the law that says a patient can demand their record be deleted or that
receptionists may only see names, not diagnoses.

## Purpose

Data that's wrong is worse than no data — people act on it. Data that's exposed is a legal and
reputational disaster. Governance and quality make data **trustworthy and safe** to use at
scale, and let organisations *open up* access confidently instead of locking everything down.

## How It Works

```mermaid
flowchart LR
    subgraph Q["Quality"]
        q1[Validate at ingest<br/>schema, types]
        q2[Rules / expectations<br/>not null, ranges, uniqueness]
        q3[Quarantine or drop bad rows]
        q4[Monitor drift & freshness]
    end
    subgraph G["Governance"]
        g1[Catalog: names, owners,<br/>descriptions, tags]
        g2[Lineage: upstream/downstream]
        g3[Classification: PII, confidential]
    end
    subgraph S["Security"]
        s1[AuthN: who are you?]
        s2[AuthZ: what may you do?<br/>RBAC / ABAC]
        s3[Row filters / column masks]
        s4[Audit logs]
    end
    Q --> G --> S
    G -. tags drive .-> s3
```

1. **Quality** controls sit in the pipeline: validate on arrival, apply rules in silver, quarantine
   failures for review, monitor over time.
2. **Governance** sits in a **catalog**: every table has an owner, a description, tags
   (`pii=true`), and lineage.
3. **Security** consumes governance metadata: attribute-based policies can say "mask every column
   tagged `pii` for everyone outside the `hr` group".

## Key Concepts

### Data quality dimensions

| Dimension | Question | Example check |
|---|---|---|
| Accuracy | Is it correct? | Totals reconcile with source |
| Completeness | Is anything missing? | `customer_id IS NOT NULL` |
| Validity | Does it obey rules/format? | `amount > 0`, email regex |
| Consistency | Do systems agree? | Same customer count in CRM and billing |
| Uniqueness | Any duplicates? | One row per `order_id` |
| Timeliness / freshness | Is it recent enough? | Latest `event_ts` within 1 hour |

What to do with bad rows — the three standard actions (which map 1:1 to Databricks pipeline
**expectations**):

| Action | Effect | Use when |
|---|---|---|
| **Warn / keep** | Record the violation in metrics, keep the row | Monitoring a soft rule |
| **Drop** | Remove the row, keep processing | Bad rows are useless and rare |
| **Fail** | Stop the update | Violation means something is seriously broken |
| **Quarantine** (pattern) | Route bad rows to a separate table for review | You must not lose data but can't pass it on |

### Access control models

| Model | Idea | Example |
|---|---|---|
| **DAC** (discretionary) | Owners grant access to what they own | Table owner grants `SELECT` |
| **RBAC** (role-based) | Grant to **roles/groups**, put people in groups | `GRANT SELECT ... TO analysts` |
| **ABAC** (attribute-based) | Policies evaluate **attributes/tags** of data and users | "Mask any column tagged `pii` unless user is in `pii_readers`" |
| **Least privilege** | Give the minimum needed, nothing more | Analysts get `SELECT` on gold, not `MODIFY` on bronze |

Best practices: grant to **groups, not individuals**; use **service principals** (non-human
identities) for production jobs; separate dev/prod.

### Fine-grained controls

- **Row-level security (row filter)**: users only see rows they're entitled to
  (`region = user's region`).
- **Column masking**: users see `***-**-1234` instead of a full ID unless authorized.
- **Dynamic views** (older pattern): a view with `CASE WHEN is_account_group_member(...)` logic.

### PII and de-identification techniques

**PII** (personally identifiable information): names, emails, phone numbers, government IDs,
addresses, IP addresses, precise location, etc.

| Technique | What it does | Reversible? | Example |
|---|---|---|---|
| **Masking** | Hide part/all of a value on read | n/a (display-time) | `****@gmail.com` |
| **Hashing** | One-way function | ❌ (but guessable for small domains — add a **salt/secret**) | `sha2(concat(email, salt), 256)` |
| **Tokenization** | Replace with a random token; mapping in a secure vault | ✅ by authorized lookup | `tok_8f2a...` |
| **Pseudonymization** | Replace identifiers with consistent pseudonyms; re-identification possible with separate key | ✅ with key | Still **personal data** under GDPR |
| **Anonymization** | Irreversibly remove ability to identify | ❌ | No longer personal data under GDPR |
| **Suppression** | Remove the value/record entirely | ❌ | Drop `ssn` column |
| **Generalization** | Reduce precision | ❌ | Age 37 → "30–39"; ZIP 94107 → "941**" |
| **Encryption** | Ciphertext needing a key | ✅ with key | `aes_encrypt(...)` |

```mermaid
flowchart LR
    Raw["email: ana@ex.com<br/>age: 37<br/>zip: 94107"] --> H["Hash (salted)<br/>9f1c..."]
    Raw --> T["Token<br/>tok_77a1 (vault maps back)"]
    Raw --> G["Generalize<br/>age 30-39, zip 941**"]
    Raw --> S["Suppress<br/>(column removed)"]
    H -.->|"pseudonymous:<br/>still personal data"| L["GDPR scope"]
    T -.-> L
    G -.->|"if truly irreversible:<br/>anonymous"| N["Out of GDPR scope"]
```

### Privacy law concepts that become engineering requirements

| Requirement | Engineering consequence |
|---|---|
| **Right to erasure** ("right to be forgotten", GDPR Art. 17) | Delete a person's rows from every table **and** physically remove old file versions that still contain them (on Delta: `DELETE` then `VACUUM` after the retention window; deletion vectors must be purged) |
| **Data minimisation** | Don't ingest columns you don't need |
| **Retention limits** | Automatically delete data older than N years |
| **Purpose limitation** | Restrict access by use case (ABAC, separate schemas) |
| **Audit** | Prove who accessed what (audit logs / system tables) |

### Metadata and lineage

- **Technical metadata**: schema, location, format, size.
- **Business metadata**: descriptions, owners, tags, certifications.
- **Lineage**: column- and table-level graph of where data came from and where it flows — answers
  "if I change this column, what breaks?" and "where did this number come from?".

## Use Cases

- Quarantining malformed IoT readings rather than failing the pipeline.
- Analysts in each country see only their country's customers (row filter).
- Support staff see last 4 digits of phone numbers (column mask).
- A GDPR deletion request processed across bronze/silver/gold with proof.

## When NOT to (pitfalls)

- Don't rely on **unsalted hashes** of low-entropy values (phone numbers) as anonymization — they
  can be brute-forced.
- Don't grant to individual users at scale — grant to groups.
- Don't treat pseudonymized data as anonymous.

## Why It's Important

- **Real world:** fines under GDPR reach 4% of global turnover; bad data breaks trust instantly.
- **Exam:** Associate Section 7 is **15%** (managed vs external tables, GRANT/REVOKE,
  masking/row security, ABAC); Professional Section 6 (8%) is privacy engineering, Section 7 (5%)
  governance metadata and inheritance.

## Hands-on Lab

Create a table with a fake email column, apply a column mask that shows the full email only to
members of a group, and a row filter by region. See Associate
[Domain 7 labs](../certifications/data-engineer-associate/domain-7-governance-and-security/labs.md).

## Exam Tips

- "Mask/restrict centrally based on tags, at scale" → **ABAC policies with governed tags**.
- "Users must see only their region's rows" → **row filter**.
- "One-way, consistent pseudonym to join on without revealing the email" → **salted hash**.
- "Reversible by authorized team" → **tokenization** (or encryption).
- "Physically remove deleted personal data from storage" → **`DELETE` + `VACUUM`** (and purge
  deletion vectors / respect retention).

## Related Terms

[Data quality expectations](../01-databricks-fundamentals/pipelines/data-quality-expectations.md) ·
[Unity Catalog privileges](../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) ·
[Row filters, masks & ABAC](../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) ·
[Data privacy, PII & GDPR on Databricks](../01-databricks-fundamentals/security/data-privacy-pii-and-compliance.md)
