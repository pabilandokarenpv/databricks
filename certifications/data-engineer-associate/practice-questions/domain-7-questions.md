# Associate — Section 7: Governance and Security — Practice Questions (7)

Covers [Section 7 (15%)](../domain-7-governance-and-security/README.md). Each question is followed immediately by the correct answer, why it's right, and why every other option is wrong. Work them right after studying the section; a miss means re-read the linked doc.

---

## Question 1

*(Section 7: Governance and Security (15%))*

Several systems outside Databricks write Parquet files to `s3://acme-shared/orders/`. The team wants to query them as a Unity Catalog table, and dropping the table must never delete those files. How should the table be created?

A) As a temporary view over the path
B) As an external table with `LOCATION 's3://acme-shared/orders/'` inside a registered external location
C) As a managed table and copy the files into it
D) As a managed table with `TBLPROPERTIES ('external' = 'true')`

**Correct Answer: B**

**Why correct:** External tables register data at a path you control; `DROP TABLE` removes only metadata, leaving files for other systems.

**Why the others are wrong:**
- **A** — Temporary views are session-scoped and not governed tables.
- **C** — Managed tables' files are deleted on drop, and copying creates a second copy that drifts.
- **D** — There's no such property that makes a managed table external.

Reference: [object-model-and-securables.md](../../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 2

*(Section 7: Governance and Security (15%))*

A data engineer accidentally runs `DROP TABLE prod.sales.orders` on a Unity Catalog managed table. What is true?

A) Dropping a managed table only hides it from Catalog Explorer
B) The underlying data is deleted, but the table can be restored with `UNDROP TABLE` within the retention window
C) Only the metadata is removed; the files stay forever
D) The table cannot be recovered under any circumstances

**Correct Answer: B**

**Why correct:** Dropping a managed table removes it and schedules its data for deletion; UC supports `UNDROP` for a limited period (typically 7 days).

**Why the others are wrong:**
- **A** — The table is actually dropped, not hidden.
- **C** — Files remaining after a drop is behaviour of external tables.
- **D** — UNDROP exists precisely for this case within the retention window.

Reference: [object-model-and-securables.md](../../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 3

*(Section 7: Governance and Security (15%))*

An analyst was granted `SELECT` on `prod.sales.orders` but still receives a permission error when querying it. What is the most likely missing grant?

A) `READ VOLUME` on the schema
B) `USE CATALOG` on `prod` and `USE SCHEMA` on `prod.sales`
C) `ALL PRIVILEGES` on the metastore
D) `MODIFY` on `prod.sales.orders`

**Correct Answer: B**

**Why correct:** To reach a table, a principal needs USE CATALOG on its catalog and USE SCHEMA on its schema in addition to SELECT.

**Why the others are wrong:**
- **A** — READ VOLUME applies to volumes, not tables.
- **C** — Metastore-wide ALL PRIVILEGES is massively over-privileged and unnecessary.
- **D** — MODIFY grants write access; it isn't needed to read.

Reference: [privileges-and-access-control.md](../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 4

*(Section 7: Governance and Security (15%))*

The analyst group should be able to read every current table in `prod.gold` and any table created there in the future, without anyone having to update grants. What should be granted (in addition to USE CATALOG on `prod`)?

A) `GRANT USE SCHEMA, SELECT ON SCHEMA prod.gold TO analysts`
B) `GRANT ALL PRIVILEGES ON SCHEMA prod.gold TO analysts`
C) `GRANT SELECT ON CATALOG prod TO analysts`
D) `GRANT SELECT` on each existing table to each analyst

**Correct Answer: A**

**Why correct:** Privileges granted on a schema are inherited by all current and future objects in it — and granting to the group is the least-privilege, low-maintenance option.

**Why the others are wrong:**
- **B** — ALL PRIVILEGES includes write and create rights beyond reading.
- **C** — Catalog-level SELECT also exposes every other schema in `prod`.
- **D** — Per-table grants to individuals don't cover future tables and don't scale.

Reference: [privileges-and-access-control.md](../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 5

*(Section 7: Governance and Security (15%))*

HR must see full salaries in `prod.hr.employees`, while everyone else should see NULL in the `salary` column — when querying the table directly, not through a separate view. What should be implemented?

A) A dynamic view and grant SELECT on the base table to everyone
B) A column mask function using `is_account_group_member('hr')` attached with `ALTER TABLE ... ALTER COLUMN salary SET MASK`
C) Revoke SELECT on the table from non-HR users
D) A row filter on the table

**Correct Answer: B**

**Why correct:** Column masks are applied whenever the column is read from the table, returning the real value or a masked value based on the caller's group membership.

**Why the others are wrong:**
- **A** — If everyone has SELECT on the base table, they can bypass the view and see salaries.
- **C** — Revoking SELECT blocks the whole table, not just the salary column.
- **D** — Row filters hide rows, not column values.

Reference: [row-filters-column-masks-and-abac.md](../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 6

*(Section 7: Governance and Security (15%))*

Regional sales managers in the `apac_managers` group should see only rows where `region = 'APAC'` in `prod.sales.orders`, while the `global_admins` group sees all rows. Which feature should be used?

A) Partitioning the table by `region`
B) A row filter function attached to the table with `SET ROW FILTER ... ON (region)`
C) A column mask on the `region` column
D) Separate tables per region with duplicated data

**Correct Answer: B**

**Why correct:** A row filter function evaluates per row using the caller's identity/group, returning only the permitted rows from the same table.

**Why the others are wrong:**
- **A** — Partitioning is a physical layout, not access control.
- **C** — Masking changes column values; it doesn't hide rows.
- **D** — Duplicating data per region multiplies storage and maintenance and is error-prone.

Reference: [row-filters-column-masks-and-abac.md](../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---

## Question 7

*(Section 7: Governance and Security (15%))*

A company has 3,000 tables across many schemas. Any column classified as an email address (tagged with the governed tag `pii=email`) must be masked for everyone except the `pii_readers` group, including tables created in the future. What is the most scalable approach?

A) Ask table owners to remember to mask emails in their pipelines
B) Attach a column mask to each email column individually
C) Create a dynamic view for each table
D) Create a Unity Catalog ABAC policy at the catalog level that applies a masking function to columns matching `has_tag_value('pii','email')`

**Correct Answer: D**

**Why correct:** ABAC policies apply row filters and column masks centrally based on governed tags, cover all matching objects in scope, and automatically include new tagged columns.

**Why the others are wrong:**
- **A** — Relying on people isn't enforceable governance.
- **B** — Per-column masks require manual work for every current and future table.
- **C** — Thousands of dynamic views are unmaintainable, and base-table access bypasses them.

Reference: [row-filters-column-masks-and-abac.md](../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) · [Section 7 guide](../domain-7-governance-and-security/README.md)

---
