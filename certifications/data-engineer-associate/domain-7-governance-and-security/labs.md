# Section 7 Labs — Unity Catalog Governance & Security

Setup: [`../../../labs/README.md`](../../../labs/README.md). Free Edition is single-user, so you
practice the syntax and observe behaviour as yourself; group logic is tested by toggling the
function to check a group you are / aren't in (`is_account_group_member('admins')` is a handy test).

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Managed table** | A table whose files Unity Catalog stores and manages; dropping it deletes the data. | Simplest option; gets predictive optimization and other automatic features. |
| **External table** | A table whose files live at a path you control; dropping it keeps the files. | When data must stay in a specific location or be shared with other tools. |
| **External location** | A Unity Catalog object pairing a cloud storage path with a storage credential. | Controls who may read/write files or create tables at that path. |
| **ETL / ELT** | Extract, Transform, Load — get data, clean/reshape it, store it (ELT = load first, transform inside the platform). | Turning raw data into usable tables. |
| **Principal / service principal** | A principal is any identity (user, group, service principal). A service principal is a non-human identity for automation. | Production jobs should run as a service principal, not a person. |
| **Row filter / column mask** | Functions attached to a table that hide rows or mask column values depending on who is querying. | Fine-grained security (e.g. each region sees only its rows; only HR sees salaries). |
| **ABAC** | Attribute-based access control — policies driven by tags (e.g. any column tagged `pii`). | Secure many tables at once by tagging instead of writing per-table rules. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Privilege / GRANT** | A permission (e.g. `SELECT`, `MODIFY`, `USE CATALOG`) given to a user, group or service principal with `GRANT`. | Controls who can see or change which data. |
<!-- terms:end -->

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

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Column-level lineage — where a column came from

![Full menu column lineage](https://docs.databricks.com/aws/en/assets/images/uc-column-lineage-c8dfa626d400501fd428b1606ad74e7c.png)

*Source: [Databricks docs — data-governance/unity-catalog/data-lineage](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)*

**How to read it, step by step**

1. Click a **column** (here `revenue`) inside a table node.
2. The graph highlights the **upstream columns** it was derived from, across every intermediate table.
3. Every hop is shown: e.g. `gold.revenue` ← `silver.orders.amount` × `silver.fx.rate` ← `bronze.orders.amount_raw`.
4. Columns produced by expressions (CASE, arithmetic, UDFs) still trace back to their inputs.

**What it means for you:** Column lineage is what auditors and PII reviews need: if `email` is sensitive, you can see every downstream column derived from it and make sure each one is masked or tagged too. It is also the fastest way to answer "where does this dashboard number come from?"

**Exam angle:** Professional §6–7: column lineage supports impact analysis and propagating PII classification.

### Figure 2 — Where volumes sit in Unity Catalog

![Unity Catalog object model diagram, focused on volume](https://docs.databricks.com/aws/en/assets/images/object-model-volume-d472dba24dca8002ff629cde896d4753.png)

*Source: [Databricks docs — volumes](https://docs.databricks.com/aws/en/volumes/)*

**How to read it, step by step**

1. Top: **metastore** → **catalog** → **schema** (the same three-level namespace as tables).
2. Inside a schema, a **volume** sits next to tables, views, functions and models.
3. A volume governs **files** (CSV, JSON, images, PDFs, wheels) rather than rows; its path is `/Volumes/<catalog>/<schema>/<volume>/...`.
4. Volumes are *managed* (storage handled by Unity Catalog) or *external* (pointing at an external location you control).

**What it means for you:** Volumes replace DBFS mounts: file access gets the same GRANT-based permissions and auditing as tables. Auto Loader and COPY INTO commonly read landing files from a volume.

**Exam angle:** Associate §1/§2/§7: non-tabular files → **volume**; privileges are `READ VOLUME` / `WRITE VOLUME`; path format `/Volumes/c/s/v/`.
<!-- visuals:end -->
