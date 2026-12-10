# Section 7 Labs — Unity Catalog Governance & Security

Setup: [`../../../labs/README.md`](../../../labs/README.md). Free Edition is single-user, so you
practice the syntax and observe behaviour as yourself; group logic is tested by toggling the
function to check a group you are / aren't in (`is_account_group_member('admins')` is a handy test).

## Lab 7.1 — Managed table lifecycle

```sql
CREATE SCHEMA IF NOT EXISTS lab.gov;
CREATE OR REPLACE TABLE lab.gov.customers (id INT, name STRING, email STRING, ssn STRING, region STRING);
INSERT INTO lab.gov.customers VALUES
 (1,'Ana','ana@ex.com','123-45-6789','APAC'), (2,'Ben','ben@ex.com','987-65-4321','EMEA');
DESCRIBE EXTENDED lab.gov.customers;      -- Type: MANAGED
ALTER TABLE lab.gov.customers ADD COLUMN tier STRING;
ALTER TABLE lab.gov.customers RENAME TO lab.gov.customers2;
DROP TABLE lab.gov.customers2;
SHOW TABLES DROPPED IN lab.gov;           -- if supported
UNDROP TABLE lab.gov.customers2;
ALTER TABLE lab.gov.customers2 RENAME TO lab.gov.customers;
```

External tables need an **external location** (not available in Free Edition). Read the walkthrough
in [`object-model-and-securables.md`](../../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md)
and write the statements you'd use (`CREATE TABLE … LOCATION`, `ALTER TABLE … SET MANAGED`).

## Lab 7.2 — Grants

```sql
GRANT USE CATALOG ON CATALOG lab TO `account users`;
GRANT USE SCHEMA, SELECT ON SCHEMA lab.gov TO `account users`;
SHOW GRANTS ON SCHEMA lab.gov;
REVOKE SELECT ON SCHEMA lab.gov FROM `account users`;
SHOW GRANTS ON SCHEMA lab.gov;
```

Write (don't need to run) the minimal grants for: analysts reading one table; an ETL service
principal writing to `lab.gov`; engineers creating tables in `lab.gov`.

## Lab 7.3 — Column mask & row filter

```sql
CREATE OR REPLACE FUNCTION lab.gov.mask_ssn(ssn STRING)
RETURN CASE WHEN is_account_group_member('hr') THEN ssn ELSE concat('***-**-', right(ssn, 4)) END;
ALTER TABLE lab.gov.customers ALTER COLUMN ssn SET MASK lab.gov.mask_ssn;
SELECT * FROM lab.gov.customers;                -- you're not in 'hr' → masked

CREATE OR REPLACE FUNCTION lab.gov.apac_only(region STRING)
RETURN is_account_group_member('global_admins') OR region = 'APAC';
ALTER TABLE lab.gov.customers SET ROW FILTER lab.gov.apac_only ON (region);
SELECT * FROM lab.gov.customers;                -- only APAC row
ALTER TABLE lab.gov.customers DROP ROW FILTER;
ALTER TABLE lab.gov.customers ALTER COLUMN ssn DROP MASK;
```

## Lab 7.4 — Tags → ABAC (where available)

```sql
ALTER TABLE lab.gov.customers ALTER COLUMN email SET TAGS ('pii' = 'email');
SELECT * FROM lab.information_schema.column_tags WHERE schema_name = 'gov';
```

If ABAC policies are enabled in your workspace (Catalog Explorer → Policies), create a column-mask
policy on schema `lab.gov` matching `has_tag_value('pii','email')` using a `mask_email` function and
verify it applies to a **new** table with a tagged column.

**Self-check:** What does `DROP` do to a managed vs external table? What three privileges does a
reader need? When is ABAC better than a per-table mask?
