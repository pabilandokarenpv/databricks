# Section 7 Labs — Data Governance

## Lab 7.1 — Comments & tags for discoverability

```sql
COMMENT ON TABLE lab.pro.people_silver IS 'Pseudonymized people; one row per person; refreshed daily';
ALTER TABLE lab.pro.people_silver ALTER COLUMN person_key COMMENT 'sha256(lower(email)+salt)';
ALTER TABLE lab.pro.people_silver SET TAGS ('domain'='crm', 'tier'='silver');
ALTER TABLE lab.pro.people_raw ALTER COLUMN email SET TAGS ('pii'='email');

SELECT table_name, comment FROM lab.information_schema.tables WHERE table_schema = 'pro';
SELECT * FROM lab.information_schema.table_tags WHERE schema_name = 'pro';
SELECT * FROM lab.information_schema.column_tags WHERE schema_name = 'pro';
```

Search Catalog Explorer for `crm` and `pii` — note how comments/tags surface results.

## Lab 7.2 — Inheritance experiment

```sql
GRANT USE CATALOG ON CATALOG lab TO `account users`;
GRANT USE SCHEMA, SELECT ON SCHEMA lab.pro TO `account users`;
CREATE OR REPLACE TABLE lab.pro.new_table_after_grant AS SELECT 1 AS x;
SHOW GRANTS ON TABLE lab.pro.new_table_after_grant;   -- shows inherited SELECT from schema
REVOKE SELECT ON TABLE lab.pro.new_table_after_grant FROM `account users`;  -- no direct grant to revoke
```

Explain why the revoke didn't remove access and how you'd restructure to exclude that table.

## Lab 7.3 — Lineage

Create `lab.pro.people_gold AS SELECT age_band, count(*) n FROM lab.pro.people_silver GROUP BY ALL`,
open Lineage tab, then (if available) query `system.access.table_lineage` for it.
