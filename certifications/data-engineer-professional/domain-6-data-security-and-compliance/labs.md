# Section 6 Labs — Security & Compliance

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **PII** | Personally identifiable information (names, emails, IDs). | Must be protected and deletable on request (GDPR/CCPA). |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Change Data Feed (CDF)** | A Delta feature that records row-level inserts, updates and deletes for each table version. | Lets downstream jobs process only what changed instead of the whole table. |
| **Audit log** | Records of who did what and when (`system.access.audit`). | Security investigations and compliance. |
| **Privilege / GRANT** | A permission (e.g. `SELECT`, `MODIFY`, `USE CATALOG`) given to a user, group or service principal with `GRANT`. | Controls who can see or change which data. |
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
<!-- terms:end -->

## Lab 6.1 — Pseudonymize, generalize, suppress

```python
dbutils.secrets  # in a real workspace: create scope 'pii' with key 'salt'; in Free Edition use a constant for practice
```

```sql
CREATE OR REPLACE TABLE lab.pro.people_raw AS SELECT * FROM VALUES
 (1,'Ana Cruz','ana@ex.com','0917-555-1234',37,'1634','2026-01-05'),
 (2,'Ben Uy','ben@ex.com','0918-555-9876',52,'1200','2026-02-11')
AS t(id, name, email, phone, age, zip, signup);

CREATE OR REPLACE TABLE lab.pro.people_silver AS
SELECT sha2(concat(lower(email), 'LAB_ONLY_SALT'), 256) AS person_key,      -- pseudonymous key
       concat(floor(age/10)*10, '-', floor(age/10)*10+9) AS age_band,          -- generalization
       left(zip, 2) AS zip_prefix,                                             -- generalization
       date_trunc('MONTH', signup) AS signup_month
FROM lab.pro.people_raw;                                                       -- name/phone suppressed
```

## Lab 6.2 — PII detection in streaming

```sql
CREATE OR REFRESH STREAMING TABLE silver_notes (
  CONSTRAINT no_email EXPECT (NOT note RLIKE '[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]+') ON VIOLATION DROP ROW
) AS SELECT id, regexp_replace(note, '\\d{4}-\\d{3}-\\d{4}', '[PHONE]') AS note
FROM STREAM(bronze_notes);
```

## Lab 6.3 — Erasure workflow

```sql
CREATE OR REPLACE TABLE lab.pro.erase_demo TBLPROPERTIES ('delta.enableDeletionVectors'=true, 'delta.enableChangeDataFeed'=true)
AS SELECT * FROM lab.pro.people_raw;
DELETE FROM lab.pro.erase_demo WHERE email = 'ana@ex.com';
SELECT * FROM lab.pro.erase_demo VERSION AS OF 0;          -- Ana still visible in history!
REORG TABLE lab.pro.erase_demo APPLY (PURGE);
-- In production: VACUUM after the retention window (default 7 days). In a sandbox only:
-- SET spark.databricks.delta.retentionDurationCheck.enabled = false; VACUUM lab.pro.erase_demo RETAIN 0 HOURS;
DESCRIBE HISTORY lab.pro.erase_demo;
```

Write the full runbook: tables to scan, order of deletes, purge, vacuum timing vs legal deadline,
CDF/backups/shares, and the audit record.

## Lab 6.4 — Least-privilege design (paper)

For personas: analyst, ingestion SP, on-call engineer, auditor — list exact UC privileges and
workspace ACLs (job/warehouse/cluster).

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Recommended: delete in source and target, read with skipChangeCommits

![Record deletion method that uses skipChangeCommits](https://docs.databricks.com/aws/en/assets/images/gdpr-get-started-streaming-update-76972933f9b61e77e8c1ce96c8974caf.png)

*Source: [Databricks docs — security/privacy/gdpr-delta](https://docs.databricks.com/aws/en/security/privacy/gdpr-delta)*

**How to read it, step by step**

1. Delete the user's rows from the **source** table and from the **streaming target** table directly.
2. Set `skipChangeCommits = true` on the streaming read so the stream ignores commits that only update/delete existing rows.
3. Order matters: delete downstream copies too, otherwise the target still holds the person's data.
4. After deleting, run **VACUUM** on each table so the old data files containing the rows are physically removed.

**What it means for you:** The stream keeps running uninterrupted; deletes are applied explicitly on both sides — the recommended approach when you can't afford to reprocess everything.

**Exam angle:** Professional §6: **skipChangeCommits** ignores non-append commits in a streaming source.

### Figure 2 — Alternative: delete in source and fully refresh the streaming table

![Record deletion method that performs a full refresh on the streaming table](https://docs.databricks.com/aws/en/assets/images/gdpr-get-started-streaming-full-refresh-c9fea88bb8b364a2894e0241c2af1ca1.png)

*Source: [Databricks docs — security/privacy/gdpr-delta](https://docs.databricks.com/aws/en/security/privacy/gdpr-delta)*

**How to read it, step by step**

1. Delete from the source, then **full refresh** the streaming table — it reprocesses all source data from scratch.
2. A full refresh truncates the streaming table and resets its checkpoint, then reads the entire source again.
3. Because the source no longer contains the deleted rows, the rebuilt table doesn't either.
4. Downstream tables then need refreshing too.

**What it means for you:** Simple, but expensive for large tables and impossible if the source doesn't keep all history (e.g. Kafka retention has expired) — that's why the docs prefer `skipChangeCommits`.

**Exam angle:** Professional §6: full refresh only when reprocessing is affordable and the source is complete.
<!-- visuals:end -->
