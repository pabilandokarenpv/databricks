# Section 7: Data Governance (5%)

~3 questions. It asks: **"Can you make data discoverable and understandable with Unity Catalog
metadata (tags, comments), and do you understand exactly how permissions inherit down the
catalog → schema → object hierarchy?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Privilege / GRANT** | A permission (e.g. `SELECT`, `MODIFY`, `USE CATALOG`) given to a user, group or service principal with `GRANT`. | Controls who can see or change which data. |
| **Genie** | Ask-in-plain-English interface that writes SQL against curated tables. | Self-service answers for non-SQL users. |
| **ABAC** | Attribute-based access control — policies driven by tags (e.g. any column tagged `pii`). | Secure many tables at once by tagging instead of writing per-table rules. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
<!-- terms:end -->

## Why this section is shaped the way it is

Governance at Professional level is less about syntax and more about **predicting effects**: if I
grant here, who can see what — today and for tables created tomorrow? And how do people *find* the
right, trusted table among thousands? Distractors over-grant (catalog-level SELECT exposing HR data),
under-grant (forgetting USE privileges), or confuse ungoverned tags with access control.

## Plain-English analogies

- **Inheritance** = a master key for a floor opens every room on that floor, including rooms built
  next year.
- **Comments & tags** = shelf labels and colored stickers in a supermarket; **certification** = the
  "staff pick" badge.

Docs: [`lineage-tags-and-discovery.md`](../../../01-databricks-fundamentals/unity-catalog/lineage-tags-and-discovery.md) ·
[`privileges-and-access-control.md`](../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) ·
[`object-model-and-securables.md`](../../../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md)

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Unity Catalog lineage graph — overview

![Lineage overview](https://docs.databricks.com/aws/en/assets/images/uc-lineage-overview-96ca9004e65531e65b9dfdb4f30473d6.png)

*Source: [Databricks docs — data-governance/unity-catalog/data-lineage](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)*

**How to read it, step by step**

1. Open a table in **Catalog Explorer → Lineage → See lineage graph**.
2. **Nodes** are tables, views, ML model versions, external assets and file paths; **edges** show data flowing from upstream (left) to downstream (right).
3. Expand a node with **+** to walk further up or down the chain.

**What it means for you:** Lineage is captured **automatically** from queries run on Unity Catalog — no annotations needed. It answers "what breaks if I change this table?" and "where did this number come from?"

**Exam angle:** Associate §7 / Professional §7: lineage is automatic for Unity Catalog workloads, down to **column level**; queryable through `system.access.table_lineage` / `column_lineage`.

### Figure 2 — Reference flow — Databricks-to-Databricks sharing

![Consume shared data from Databricks for Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-d2d-sharing-c6f63bc6e5f9e0a005d4e57f619cba31.png)

*Source: [Databricks docs — lakehouse-architecture/reference#consume-shared-data-from-databricks](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#consume-shared-data-from-databricks)*

**How to read it, step by step**

1. Provider and recipient are both Unity Catalog-enabled workspaces — possibly different accounts, regions or clouds.
2. The recipient is identified by its **metastore sharing identifier** (no token file).
3. The recipient mounts the share as a **catalog** and queries it like local tables; notebooks, volumes and models can be shared too.

**What it means for you:** D2D sharing is the most secure form: identity-based, auditable on both sides, and supports more asset types.

**Exam angle:** Exam keyword: *"recipient also uses Databricks with Unity Catalog"* → **Databricks-to-Databricks** sharing (sharing identifier), and cross-region sharing may incur egress cost.

### Figure 3 — Reference flow — Lakehouse Federation (query in place)

![Lakehouse federation reference architecture for Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-lh-federation-61f3ad4b493bfa2a733bd4ad8f875060.png)

*Source: [Databricks docs — lakehouse-architecture/reference#lakehouse-federation](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#lakehouse-federation)*

**How to read it, step by step**

1. **External databases** (MySQL, PostgreSQL, Amazon Redshift, Snowflake…) stay where they are.
2. A **connection** (stored credentials) and a **foreign catalog** in Unity Catalog mirror their databases/tables as read-only objects.
3. Queries from SQL warehouses or notebooks are **pushed down** to the external system where possible; results come back without an ETL copy.

**What it means for you:** Federation is for *exploration, occasional joins and migration* — no pipeline to build. For heavy, repeated analytics you still ingest the data (Lakeflow Connect) so it runs at lakehouse speed.

**Exam angle:** Associate §7 / Professional §7: *"query a Postgres table from Databricks without copying it, governed by Unity Catalog"* → **Lakehouse Federation** (CREATE CONNECTION + CREATE FOREIGN CATALOG).
<!-- visuals:end -->

## 7.1 — Tags and comments for discoverability

```sql
COMMENT ON TABLE prod.sales.orders IS 'One row per order line. Source: ERP. Owner: Revenue Eng. Refreshed hourly.';
ALTER TABLE prod.sales.orders ALTER COLUMN net_amount COMMENT 'PHP, after discounts and returns';
ALTER TABLE prod.sales.orders SET TAGS ('domain'='sales', 'tier'='gold', 'certified'='true');
ALTER TABLE prod.crm.customers ALTER COLUMN email SET TAGS ('pii'='email');
SELECT * FROM prod.information_schema.table_tags WHERE tag_name = 'domain';
```

- Comments power Catalog Explorer search, Genie/AI assistance, and AI-generated docs suggestions.
- Tags enable filtering/search, cost attribution, classification, and (if **governed**) ABAC.
- Certified/deprecated badges steer users to trusted tables.

## 7.2 — Permission inheritance

```mermaid
flowchart TB
    C["GRANT SELECT ON CATALOG prod TO analysts"] --> S1["prod.sales.* (all tables, views)"]
    C --> S2["prod.hr.* ⚠️ also inherited"]
    C --> F["future schemas & tables ⚠️ automatically"]
    U["Still required to query: USE CATALOG prod + USE SCHEMA prod.sales<br/>(USE SCHEMA can also be granted at catalog level → inherited)"]
```

| Rule | Consequence |
|---|---|
| Privileges granted on a container apply to all **current and future** children | Grant at the narrowest container that matches the need |
| Inheritance flows **down only** | Table SELECT doesn't imply USE SCHEMA/CATALOG |
| You can't revoke an inherited privilege on a child | Restructure (separate schema/catalog) or use ABAC/DENY policies |
| Ownership confers full control of the object (and children for containers) | Owners should be groups |
| `BROWSE` lets users discover metadata without data access | Good for discoverability without exposure |
| Workspace-catalog bindings restrict where a catalog is visible | Environment isolation |

## Worked scenarios

1. **New analysts should automatically see every gold table created in future.** → Grant `USE SCHEMA,
   SELECT` on the **gold schema** (not each table).
2. **Granting SELECT at catalog level exposed HR tables.** → Inheritance; move HR to a separate
   catalog/schema and grant narrower.
3. **Users can't find the right revenue table among 40 similar ones.** → Comments, `tier`/`certified`
   tags, deprecate old ones.
4. **Let everyone see what tables exist without reading data.** → `BROWSE` privilege.
5. **Analyst has table SELECT but still gets denied.** → Missing USE CATALOG/USE SCHEMA.

## Common traps

| Trap | Reality |
|---|---|
| Revoke on one table carves an exception to a schema grant | Can't revoke inherited privilege |
| Tags restrict access | Only via ABAC policies with governed tags |
| SELECT implies USE | No |

## Must-know checklist

- [ ] COMMENT/TAG syntax & information_schema queries
- [ ] Inheritance rules incl. future objects
- [ ] BROWSE, ownership to groups, catalog bindings

Labs: [`labs.md`](labs.md) · Practice: [`../practice-questions/domain-7-questions.md`](../practice-questions/domain-7-questions.md)
