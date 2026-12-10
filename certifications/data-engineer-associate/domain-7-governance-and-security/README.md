# Section 7: Governance and Security (15%)

~7 questions. It asks: **"Using Unity Catalog, can you manage table types (managed vs external),
grant exactly the right privileges at the right level, and restrict rows and columns by group —
individually or centrally with ABAC?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Privilege / GRANT** | A permission (e.g. `SELECT`, `MODIFY`, `USE CATALOG`) given to a user, group or service principal with `GRANT`. | Controls who can see or change which data. |
| **ABAC** | Attribute-based access control — policies driven by tags (e.g. any column tagged `pii`). | Secure many tables at once by tagging instead of writing per-table rules. |
| **External table** | A table whose files live at a path you control; dropping it keeps the files. | When data must stay in a specific location or be shared with other tools. |
| **Principal / service principal** | A principal is any identity (user, group, service principal). A service principal is a non-human identity for automation. | Production jobs should run as a service principal, not a person. |
| **Managed table** | A table whose files Unity Catalog stores and manages; dropping it deletes the data. | Simplest option; gets predictive optimization and other automatic features. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Row filter / column mask** | Functions attached to a table that hide rows or mask column values depending on who is querying. | Fine-grained security (e.g. each region sees only its rows; only HR sees salaries). |
| **External location** | A Unity Catalog object pairing a cloud storage path with a storage credential. | Controls who may read/write files or create tables at that path. |
| **Predictive optimization** | Databricks automatically running OPTIMIZE, VACUUM and statistics collection on Unity Catalog managed tables. | No maintenance jobs to schedule; tables stay fast and cheap. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **ETL / ELT** | Extract, Transform, Load — get data, clean/reshape it, store it (ELT = load first, transform inside the platform). | Turning raw data into usable tables. |
| **Metastore** | The top-level Unity Catalog container for one region; holds catalogs. | Workspaces in a region attach to it so they share the same governed data. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
<!-- terms:end -->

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

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Unity Catalog object model

![Unity Catalog object model diagram](https://docs.databricks.com/aws/en/assets/images/object-hierarchy-5ba1e04cccbedd84cddd2e051aa54021.png)

*Source: [Databricks docs — data-governance/unity-catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/)*

**How to read it, step by step**

1. **Metastore** at the top (one per region) — the root container.
2. **Catalogs** → **schemas** → data and AI objects: **tables, views, volumes, functions, models**. Names are `catalog.schema.object`.
3. Beside the hierarchy: **storage credentials**, **external locations**, **connections** (for federation), **shares/recipients** (for OpenSharing) — objects that govern access *to* things outside.
4. Privileges granted on a parent are **inherited** by everything below it.

**What it means for you:** One hierarchy covers files, tables, ML models and functions, so a single `GRANT` model secures all of them.

**Exam angle:** Associate §7: to read `c.s.t` a user needs **USE CATALOG** on `c`, **USE SCHEMA** on `c.s` and **SELECT** on `t`.

### Figure 2 — Storage credentials → external locations → cloud storage paths

![Relationship between storage credentials, external locations, and cloud storage](https://docs.databricks.com/aws/en/assets/images/external-locations-overview-b859ea8737cef28752918431fd816730.png)

*Source: [Databricks docs — connect/unity-catalog/cloud-storage](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/)*

**How to read it, step by step**

1. A **storage credential** wraps an AWS **IAM role** that is allowed to read/write certain S3 buckets.
2. An **external location** = *one S3 path* + *one storage credential*. Several external locations can reuse the same credential.
3. Users never see the IAM role; they are granted privileges on the external location (`READ FILES`, `WRITE FILES`, `CREATE EXTERNAL TABLE`, `CREATE EXTERNAL VOLUME`).
4. External tables and external volumes must live under a path covered by an external location.

**What it means for you:** This two-object design separates *who can authenticate to AWS* (admins manage credentials) from *who can use which folder* (GRANTs on external locations).

**Exam angle:** Associate §7 / Professional §6–7: to create an external table on `s3://bucket/path` you need an **external location** covering that path and `CREATE EXTERNAL TABLE` on it.

### Figure 3 — Unity Catalog lineage graph — overview

![Lineage overview](https://docs.databricks.com/aws/en/assets/images/uc-lineage-overview-96ca9004e65531e65b9dfdb4f30473d6.png)

*Source: [Databricks docs — data-governance/unity-catalog/data-lineage](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)*

**How to read it, step by step**

1. Open a table in **Catalog Explorer → Lineage → See lineage graph**.
2. **Nodes** are tables, views, ML model versions, external assets and file paths; **edges** show data flowing from upstream (left) to downstream (right).
3. Expand a node with **+** to walk further up or down the chain.

**What it means for you:** Lineage is captured **automatically** from queries run on Unity Catalog — no annotations needed. It answers "what breaks if I change this table?" and "where did this number come from?"

**Exam angle:** Associate §7 / Professional §7: lineage is automatic for Unity Catalog workloads, down to **column level**; queryable through `system.access.table_lineage` / `column_lineage`.

### Figure 4 — Reference flow — sharing with third-party tools (OpenSharing open protocol)

![Enterprise data sharing reference architecture for Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-3p-sharing-8de9563e6906406c04b83341104fd90f.png)

*Source: [Databricks docs — lakehouse-architecture/reference#share-data-with-3rd-party-tools](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#share-data-with-3rd-party-tools)*

**How to read it, step by step**

1. The **provider** creates a **share** in Unity Catalog containing tables/views.
2. A **recipient** outside Databricks gets a credential file/token (open sharing).
3. Their tool (pandas, Spark, Power BI, Tableau…) reads the data **directly from the provider's object storage** through the OpenSharing server — no copy, no export.

**What it means for you:** Sharing without copying means the consumer always sees current data and the provider keeps control (revoke the recipient → access ends).

**Exam angle:** Associate §7 / Professional §6–7: share with a partner *not* on Databricks → **open sharing** (token). Delta Sharing was renamed **OpenSharing**.
<!-- visuals:end -->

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
