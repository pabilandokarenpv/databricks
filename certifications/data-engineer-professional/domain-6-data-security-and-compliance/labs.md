# Section 6 Labs — Security & Compliance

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
