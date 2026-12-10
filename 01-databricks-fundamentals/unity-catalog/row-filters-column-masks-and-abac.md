# Row Filters, Column Masks, Dynamic Views & ABAC Policies with Governed Tags

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 7.3 (column masking, row-level security by group), 7.4 (UC ABAC policies) · [Professional](../../certifications/data-engineer-professional/README.md) Sections 6.2 (ABAC with governed tags at scale), 6.4 (mask PII in pipelines)

## Definition

- A **row filter** is a SQL UDF attached to a table that returns `TRUE` for rows the current user
  may see; other rows are invisible.
- A **column mask** is a SQL UDF attached to a column that returns either the real value or a
  masked value depending on who is querying.
- **ABAC (attribute-based access control) policies** attach row filters and column masks
  **centrally** — at catalog, schema, or table level — to every object or column that carries a
  matching **governed tag** (e.g. `pii=email`), instead of configuring each table by hand.

## Plain-English Analogy

A **one-way mirror with smart glass**. Everyone looks through the same window (table), but the
glass shows each viewer only what their badge allows — some see all the rows, some only their
country's rows, and the salary column appears blurred unless you're in HR. ABAC is the building
rule "**any window labeled 'confidential' gets the smart glass automatically**" — no need to
install it window by window.

## Purpose

Table-level `SELECT` is all-or-nothing. Real requirements are finer: regional analysts see their
region; support sees partial phone numbers; only HR sees salaries. Doing that per table doesn't
scale to thousands of tables — tag-driven ABAC does.

## How It Works

```mermaid
flowchart LR
    U1["user in group 'ph_analysts'"] --> T
    U2["user in group 'hr'"] --> T
    T["SELECT * FROM prod.hr.employees"] --> RF{"Row filter UDF:<br/>is_account_group_member('hr')<br/>OR country = 'PH'"}
    RF --> CM{"Column mask on salary:<br/>CASE WHEN is_account_group_member('hr')<br/>THEN salary ELSE NULL END"}
    CM --> O1["ph_analysts: PH rows,<br/>salary = NULL"]
    CM --> O2["hr: all rows,<br/>real salary"]
```

1. The query reaches the table; UC applies the **row filter** function per row, with the current
   user's identity available via `current_user()` / `is_account_group_member()`.
2. For each masked column, UC applies the **mask** function to the value.
3. Results differ per user, from the same table, with no copies.

### ABAC flow

```mermaid
flowchart TB
    Tag["Governed tag 'pii' with allowed values<br/>(email, phone, ssn)"] --> Col1["prod.crm.customers.email  tag pii=email"]
    Tag --> Col2["prod.sales.leads.contact_email  tag pii=email"]
    Pol["ABAC policy on CATALOG prod:<br/>COLUMN MASK mask_email<br/>TO `all_users` EXCEPT `pii_readers`<br/>MATCH COLUMNS has_tag_value('pii','email')"] --> Col1
    Pol --> Col2
    New["New table tomorrow with a pii=email column"] -->|"auto-covered"| Pol
```

## Key Concepts & Code

### Row filter

```sql
CREATE OR REPLACE FUNCTION prod.sec.region_filter(region STRING)
RETURN is_account_group_member('global_admins') OR region = 'PH';

ALTER TABLE prod.sales.orders SET ROW FILTER prod.sec.region_filter ON (region);
ALTER TABLE prod.sales.orders DROP ROW FILTER;
```

A more realistic mapping-table filter:

```sql
CREATE FUNCTION prod.sec.region_filter(region STRING)
RETURN EXISTS (SELECT 1 FROM prod.sec.user_regions m
               WHERE m.user_email = current_user() AND m.region = region);
```

### Column mask

```sql
CREATE OR REPLACE FUNCTION prod.sec.mask_email(email STRING)
RETURN CASE WHEN is_account_group_member('pii_readers') THEN email
            ELSE concat('***@', split_part(email, '@', 2)) END;

ALTER TABLE prod.crm.customers ALTER COLUMN email SET MASK prod.sec.mask_email;
ALTER TABLE prod.crm.customers ALTER COLUMN email DROP MASK;
```

Masks can take additional columns as arguments (`... SET MASK f USING COLUMNS (country)`).

### Dynamic views (older pattern, still valid)

```sql
CREATE VIEW prod.hr.v_employees AS
SELECT id, name,
       CASE WHEN is_account_group_member('hr') THEN salary ELSE NULL END AS salary
FROM prod.hr.employees
WHERE is_account_group_member('hr') OR country = 'PH';
```

Users get `SELECT` on the view but **not** on the base table. Downsides: a separate object to
maintain per table; people with base-table access bypass it.

| Approach | Where enforced | Scale | Best for |
|---|---|---|---|
| Dynamic view | View definition | Per view | Legacy, simple, or when exposing a curated subset |
| Row filter / column mask | Table itself (all access paths) | Per table/column | A few sensitive tables |
| **ABAC policy + governed tags** | Catalog/schema/table, by tag | **Org-wide** | Many tables; policies that follow the data |

### Governed tags and ABAC policies

- **Governed tags** are account-level tag definitions with controlled keys/allowed values and
  permissions on who can apply them (`APPLY TAG`/assign permissions). Regular (ungoverned) tags are
  free-form.
- Tags can be applied manually, or suggested by **data classification** (automatic PII detection).
- An **ABAC policy** defines: scope (catalog/schema/table), principals it applies **TO** and
  **EXCEPT**, a **match condition** on tags (`has_tag`, `has_tag_value`), and the UDF to apply as a
  **ROW FILTER** or **COLUMN MASK**.

```sql
-- Illustrative policy syntax (check current docs; feature evolves)
CREATE POLICY mask_pii_email
ON CATALOG prod
COMMENT 'Mask emails everywhere unless in pii_readers'
COLUMN MASK prod.sec.mask_email
TO `account users` EXCEPT `pii_readers`
FOR TABLES
MATCH COLUMNS has_tag_value('pii', 'email') AS email_col
ON COLUMN email_col;

CREATE POLICY ph_only_rows
ON SCHEMA prod.sales
ROW FILTER prod.sec.region_is_ph
TO `ph_analysts`
FOR TABLES
WHEN has_tag('regional_data')
MATCH COLUMNS has_tag_value('geo', 'region') AS r
USING COLUMNS (r);
```

Plus **ABAC DENY policies** (Beta) that explicitly deny a privilege on objects matching tags.

### Compute requirements

Row filters/masks are enforced on serverless, SQL warehouses, and standard access mode; dedicated
access mode uses serverless-backed filtering on supported runtimes. Legacy no-isolation clusters
cannot read such tables.

### Interaction with pipelines and sharing

- Streaming tables and MVs created by pipelines can have row filters/masks.
- Masks/filters affect what a **service principal running a pipeline** reads — make sure ETL
  identities are exempt or in the right groups, or the pipeline processes masked data.

## Use Cases

- Every column tagged `pii=ssn` across 4,000 tables masked except for `compliance` group.
- Country managers see only their country's orders.
- Partners querying a shared view see aggregated data only.

## When NOT to

- Don't use masks as a substitute for **not ingesting** data you don't need (data minimisation).
- Don't build hundreds of dynamic views when a tag + ABAC policy covers them.

## Why It's Important

- **Exam:** Associate 7.3/7.4 and Professional 6.2 — "centrally", "at scale", "based on tags" →
  ABAC; "rows by group" → row filter; "hide column for non-members" → column mask.

## Hands-on Lab

Create `mask_email` and `region_filter` functions, attach them, and query as yourself — then
change the function to test `is_account_group_member` logic. See
[Associate Domain 7 labs](../../certifications/data-engineer-associate/domain-7-governance-and-security/labs.md).

## Exam Tips

- Group-based logic → `is_account_group_member('group')` (account-level groups).
- Row filter = `ALTER TABLE ... SET ROW FILTER f ON (col)`; mask = `ALTER COLUMN c SET MASK f`.
- "Centrally, across many tables, driven by classification tags" → **ABAC policy + governed tags**.
- Dynamic views protect only the view; users with base-table SELECT bypass them.

## Related Terms

[Privileges](privileges-and-access-control.md) · [Tags & discovery](lineage-tags-and-discovery.md) ·
[Data privacy & PII](../security/data-privacy-pii-and-compliance.md) ·
[UDFs](../spark/udfs-and-functions.md)
