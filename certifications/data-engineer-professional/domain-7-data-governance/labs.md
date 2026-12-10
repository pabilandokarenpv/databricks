# Section 7 Labs — Data Governance

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Lineage** | An automatic record of which tables, columns, jobs and notebooks data flowed through. | Impact analysis, debugging bad data, compliance audits. |
<!-- terms:end -->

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

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Lineage details panel for a connection

![Lineage graph](https://docs.databricks.com/aws/en/assets/images/uc-lineage-details-598f25ffcce29065c3f5e9117f01e62d.png)

*Source: [Databricks docs — data-governance/unity-catalog/data-lineage](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)*

**How to read it, step by step**

1. Click an **edge** (arrow) between two nodes.
2. The **Lineage details** panel lists the source and target, and the notebooks, jobs, pipelines or queries that created the connection.
3. The panel also shows **when** the connection was last observed, so you can tell a live dependency from an old one-off query.
4. From the panel you can jump straight to the notebook/job/pipeline that wrote the data.

**What it means for you:** This is how you find *which job* writes a table — essential for impact analysis ("if I change this job, who is affected?") and incident response ("which job loaded bad data into this table?"). Lineage is only recorded for work that runs through Unity Catalog, so legacy `hive_metastore` tables don't appear.

**Exam angle:** Professional §4/§7: trace a bad downstream table back to the job that produced it.

### Figure 2 — Unity Catalog object model

![Unity Catalog object model diagram](https://docs.databricks.com/aws/en/assets/images/object-hierarchy-5ba1e04cccbedd84cddd2e051aa54021.png)

*Source: [Databricks docs — data-governance/unity-catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/)*

**How to read it, step by step**

1. **Metastore** at the top (one per region) — the root container.
2. **Catalogs** → **schemas** → data and AI objects: **tables, views, volumes, functions, models**. Names are `catalog.schema.object`.
3. Beside the hierarchy: **storage credentials**, **external locations**, **connections** (for federation), **shares/recipients** (for OpenSharing) — objects that govern access *to* things outside.
4. Privileges granted on a parent are **inherited** by everything below it.

**What it means for you:** One hierarchy covers files, tables, ML models and functions, so a single `GRANT` model secures all of them.

**Exam angle:** Associate §7: to read `c.s.t` a user needs **USE CATALOG** on `c`, **USE SCHEMA** on `c.s` and **SELECT** on `t`.
<!-- visuals:end -->
