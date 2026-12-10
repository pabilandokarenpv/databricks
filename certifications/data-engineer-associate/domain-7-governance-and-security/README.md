# Section 7: Governance and Security (15%)

~7 questions. It asks: **"Using Unity Catalog, can you manage table types (managed vs external),
grant exactly the right privileges at the right level, and restrict rows and columns by group —
individually or centrally with ABAC?"**

## Why this section is shaped the way it is

Every table on Databricks is governed by Unity Catalog. The exam focuses on four concrete skills
named in the guide: managed vs external tables (create, modify, delete, convert); GRANT/REVOKE/DENY
for users, groups, and service principals at the correct hierarchy level; column masking and
row-level security; and UC ABAC policies. Wrong answers: granting too broadly (catalog-level
`ALL PRIVILEGES`), forgetting `USE CATALOG`/`USE SCHEMA`, assuming `DROP` on external tables deletes
data, or using a view-per-table approach where a central ABAC policy is asked for.

## Plain-English analogies

- **Managed table** = library-owned book (withdrawn → pulped); **external table** = book on loan
  from a private collection (remove the catalog card, the book stays with its owner).
- **USE CATALOG / USE SCHEMA / SELECT** = building pass / floor pass / room key.
- **Row filter** = smart glass that hides rows; **column mask** = blurred field; **ABAC** = building
  rule "every window labelled *confidential* gets smart glass automatically".

Reference docs: [`object-model-and-securables.md`](../../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md) ·
[`privileges-and-access-control.md`](../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) ·
[`row-filters-column-masks-and-abac.md`](../../../01-databricks-fundamentals/unity-catalog/row-filters-column-masks-and-abac.md) ·
foundation [`09-data-quality-governance-security.md`](../../../00-foundations/09-data-quality-governance-security.md)

## 7.1 — Managed vs external tables

| | Managed | External |
|---|---|---|
| Create | `CREATE TABLE c.s.t (...)` | `CREATE TABLE c.s.t (...) LOCATION 's3://…'` (path inside an **external location**) |
| Data lifecycle | Unity Catalog | You / other systems |
| `DROP TABLE` | Data deleted (recoverable with `UNDROP` for a limited window) | Metadata only; files stay |
| Auto-optimization | Predictive optimization, `CLUSTER BY AUTO` | Limited |
| Inspect | `DESCRIBE EXTENDED` → `Type: MANAGED/EXTERNAL`, `Location` | same |
| Modify | `ALTER TABLE … RENAME / ADD COLUMN / SET OWNER / SET TBLPROPERTIES` | same |
| Convert | External → managed: `ALTER TABLE … SET MANAGED` (or CTAS/DEEP CLONE into managed) | Managed → external: CTAS/clone to a `LOCATION` then drop |

```mermaid
flowchart LR
    subgraph M[Managed]
        a["CREATE TABLE t"] --> b["files in UC managed storage"]
        b --> c["DROP → files deleted"]
    end
    subgraph E[External]
        d["CREATE TABLE t LOCATION 's3://raw/t'"] --> e["files at your path"]
        e --> f["DROP → files remain"]
    end
```

## 7.2 — GRANT, REVOKE, DENY at the right level

```mermaid
flowchart TB
    C["CATALOG prod<br/>USE CATALOG"] --> S["SCHEMA prod.sales<br/>USE SCHEMA (+ SELECT here = all tables, incl. future)"]
    S --> T1["TABLE orders<br/>SELECT / MODIFY"]
    S --> T2["TABLE customers"]
    S --> V["VOLUME landing<br/>READ VOLUME / WRITE VOLUME"]
    S --> F["FUNCTION mask_email<br/>EXECUTE"]
```

```sql
GRANT USE CATALOG ON CATALOG prod TO `analysts`;
GRANT USE SCHEMA ON SCHEMA prod.sales TO `analysts`;
GRANT SELECT ON TABLE prod.sales.orders TO `analysts`;          -- one table
GRANT SELECT ON SCHEMA prod.sales TO `analysts`;                -- all current & future tables
GRANT MODIFY, SELECT ON SCHEMA prod.sales TO `etl_sp`;          -- service principal for pipelines
GRANT CREATE TABLE ON SCHEMA prod.sales TO `data_engineers`;
REVOKE SELECT ON TABLE prod.sales.orders FROM `contractors`;
SHOW GRANTS ON SCHEMA prod.sales;
```

Rules of thumb:
- Reading a table needs **USE CATALOG + USE SCHEMA + SELECT** (SELECT can be inherited).
- Grant to **groups** and **service principals**, not individuals; owners should be groups.
- Least privilege: analysts `SELECT` on gold; ETL SP `MODIFY` on its schemas.
- **DENY**: the `DENY` statement applies to **legacy Hive metastore** table ACLs; in UC access is
  default-deny and removed with **REVOKE**; UC also offers **ABAC DENY policies** (Beta). If a question
  is about UC, "remove access" = `REVOKE` / don't grant.

## 7.3 — Column masking & row-level security by group

```sql
CREATE FUNCTION prod.sec.mask_ssn(ssn STRING)
RETURN CASE WHEN is_account_group_member('hr') THEN ssn ELSE concat('***-**-', right(ssn, 4)) END;
ALTER TABLE prod.hr.employees ALTER COLUMN ssn SET MASK prod.sec.mask_ssn;

CREATE FUNCTION prod.sec.only_my_region(region STRING)
RETURN is_account_group_member('global') OR
       (is_account_group_member('apac_team') AND region = 'APAC');
ALTER TABLE prod.sales.orders SET ROW FILTER prod.sec.only_my_region ON (region);
```

Older alternative: **dynamic views** using `is_account_group_member()` in `CASE`/`WHERE` — protects
only the view; users with base-table `SELECT` bypass it.

## 7.4 — Unity Catalog ABAC policies

```mermaid
flowchart LR
    TAG["Governed tag pii=ssn on columns<br/>across many tables"] --> POL["ABAC policy on CATALOG prod:<br/>COLUMN MASK mask_ssn<br/>TO all users EXCEPT hr<br/>MATCH COLUMNS has_tag_value('pii','ssn')"]
    POL --> T1[hr.employees.ssn]
    POL --> T2[payroll.people.national_id]
    POL --> T3["future tables tagged pii=ssn ✅"]
```

ABAC = **centralized**, **tag-driven**, **inherited by scope** (catalog/schema/table), applies to
**future** objects automatically. Choose ABAC when the question says *centrally*, *at scale*,
*based on tags/classification*, *across many tables*.

## Worked scenarios

1. **Dropping a table must not delete files other systems use.** → **External** table.
2. **Analysts get "permission denied" on `prod.sales.orders` despite SELECT on the table.** → Missing
   **USE CATALOG / USE SCHEMA**.
3. **Give analysts read access to all current and future tables in `prod.gold`.** → `GRANT USE
   SCHEMA, SELECT ON SCHEMA prod.gold` (+ USE CATALOG).
4. **Pipeline runs as a service principal and must write to silver.** → `MODIFY` (+ SELECT, USE) on
   the silver schema to the SP.
5. **HR sees full salaries; others see NULL.** → **column mask** with `is_account_group_member('hr')`.
6. **Regional managers see only their region's rows.** → **row filter**.
7. **Mask every column tagged `pii` across 3,000 tables, including new ones.** → **ABAC policy** with
   governed tags.
8. **Convert an external table to managed to get predictive optimization.** → `ALTER TABLE … SET
   MANAGED`.

## Common traps

| Trap | Reality |
|---|---|
| SELECT alone is enough | Need USE CATALOG + USE SCHEMA too |
| Grant on schema then REVOKE on one table to exclude it | REVOKE only removes a grant at that level — restructure or use policies |
| `DROP` external table deletes data | Files remain |
| Dynamic view secures the base table | Only the view |
| `DENY` is the UC way to block | UC: REVOKE / don't grant; ABAC DENY policies; `DENY` statement = legacy HMS |

## Must-know checklist

- [ ] Managed vs external: create, DROP behaviour, UNDROP, SET MANAGED, DESCRIBE EXTENDED
- [ ] Privilege chain & inheritance; grant to groups/SPs; MODIFY for writes
- [ ] Row filter and column mask syntax with `is_account_group_member`
- [ ] When ABAC policy vs per-table mask vs dynamic view

Labs: [`labs.md`](labs.md) · Practice: [`../practice-questions/domain-7-questions.md`](../practice-questions/domain-7-questions.md)
