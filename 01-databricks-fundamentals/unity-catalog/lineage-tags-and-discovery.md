# Lineage, Tags, Comments & Discovery in Unity Catalog

> **Appears in:** [Professional](../../certifications/data-engineer-professional/README.md) Section 7.1 (tags and comments for discoverability), 4.1 (lineage system tables) · [Associate](../../certifications/data-engineer-associate/README.md) Section 7 (governance context)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Lineage** | An automatic record of which tables, columns, jobs and notebooks data flowed through. | Impact analysis, debugging bad data, compliance audits. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **System tables** | Read-only tables in the `system` catalog with Databricks' own operational data: billing, audit, lineage, job runs, queries. | Cost analysis, monitoring and auditing with plain SQL. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Securable** | Any object you can grant permissions on (catalog, schema, table, volume, function…). | The things access control applies to. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **ABAC** | Attribute-based access control — policies driven by tags (e.g. any column tagged `pii`). | Secure many tables at once by tagging instead of writing per-table rules. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Privilege / GRANT** | A permission (e.g. `SELECT`, `MODIFY`, `USE CATALOG`) given to a user, group or service principal with `GRANT`. | Controls who can see or change which data. |
| **Metastore** | The top-level Unity Catalog container for one region; holds catalogs. | Workspaces in a region attach to it so they share the same governed data. |
| **PII** | Personally identifiable information (names, emails, IDs). | Must be protected and deletable on request (GDPR/CCPA). |
<!-- terms:end -->

## Definition

- **Comments** are human-readable descriptions on catalogs, schemas, tables, and columns.
- **Tags** are key/value labels (e.g. `domain=finance`, `pii=email`, `certified=true`) on
  securable objects and columns; **governed tags** have centrally controlled keys/values and
  assignment permissions.
- **Lineage** is the automatically captured graph of which tables/columns, notebooks, jobs,
  pipelines, and dashboards read from and write to which others.
- **Discovery** is finding trustworthy data — via **Catalog Explorer** search, tags, comments,
  popularity, certifications, and AI-generated descriptions.

## Plain-English Analogy

A **supermarket**: comments are the product descriptions on the shelf label; tags are the
colored stickers ("organic", "contains nuts", "store brand"); lineage is the **supply-chain
record** — which farm, which factory, which truck; discovery is the store directory and search
kiosk that lets you find "organic, gluten-free pasta" in seconds.

## Purpose

Without metadata, people can't find data, don't trust it, and duplicate it. Lineage answers impact
analysis ("what breaks if I drop this column?") and root-cause ("why is this number wrong?").
Tags also drive **policy** (ABAC) and **cost attribution**.

## How It Works

```mermaid
flowchart LR
    src[(bronze.orders_raw)] -->|"pipeline: sales_etl"| s[(silver.orders)]
    cust[(silver.customers)] -->|"notebook: build_gold"| g[(gold.revenue_by_segment)]
    s -->|"notebook: build_gold"| g
    g --> d[AI/BI dashboard:<br/>Exec Revenue]
    g --> m[Model: churn_v3]
    classDef t fill:#eef,stroke:#88a
```

Lineage is captured **automatically** at runtime for queries running on UC-enabled compute —
table-level and **column-level** — across SQL, Python, Scala, pipelines, and jobs. It's visible in
Catalog Explorer's **Lineage** tab and queryable in system tables
(`system.access.table_lineage`, `system.access.column_lineage`).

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

### Figure 2 — Lineage details panel for a connection

![Lineage graph](https://docs.databricks.com/aws/en/assets/images/uc-lineage-details-598f25ffcce29065c3f5e9117f01e62d.png)

*Source: [Databricks docs — data-governance/unity-catalog/data-lineage](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)*

**How to read it, step by step**

1. Click an **edge** (arrow) between two nodes.
2. The **Lineage details** panel lists the source and target, and the notebooks, jobs, pipelines or queries that created the connection.
3. The panel also shows **when** the connection was last observed, so you can tell a live dependency from an old one-off query.
4. From the panel you can jump straight to the notebook/job/pipeline that wrote the data.

**What it means for you:** This is how you find *which job* writes a table — essential for impact analysis ("if I change this job, who is affected?") and incident response ("which job loaded bad data into this table?"). Lineage is only recorded for work that runs through Unity Catalog, so legacy `hive_metastore` tables don't appear.

**Exam angle:** Professional §4/§7: trace a bad downstream table back to the job that produced it.

### Figure 3 — Column-level lineage — where a column came from

![Full menu column lineage](https://docs.databricks.com/aws/en/assets/images/uc-column-lineage-c8dfa626d400501fd428b1606ad74e7c.png)

*Source: [Databricks docs — data-governance/unity-catalog/data-lineage](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)*

**How to read it, step by step**

1. Click a **column** (here `revenue`) inside a table node.
2. The graph highlights the **upstream columns** it was derived from, across every intermediate table.
3. Every hop is shown: e.g. `gold.revenue` ← `silver.orders.amount` × `silver.fx.rate` ← `bronze.orders.amount_raw`.
4. Columns produced by expressions (CASE, arithmetic, UDFs) still trace back to their inputs.

**What it means for you:** Column lineage is what auditors and PII reviews need: if `email` is sensitive, you can see every downstream column derived from it and make sure each one is masked or tagged too. It is also the fastest way to answer "where does this dashboard number come from?"

**Exam angle:** Professional §6–7: column lineage supports impact analysis and propagating PII classification.

### Figure 4 — Lineage for a Unity Catalog function (UDF)

![The Lineage tab for a UDF in Catalog Explorer](https://docs.databricks.com/aws/en/assets/images/udf-lineage-tab-2ce6d52961687a3d9029897bf0e8a050.png)

*Source: [Databricks docs — data-governance/unity-catalog/data-lineage](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)*

**How to read it, step by step**

1. Unity Catalog **functions** have their own Lineage tab.
2. It lists the tables/views that use the function and the queries, notebooks and jobs that call it.
3. Upstream: the tables the function reads (if any). Downstream: views/tables whose definitions call it.
4. Queries/notebooks/jobs list *who calls it* — the people to notify before a change.

**What it means for you:** Unity Catalog functions are governed objects like tables: they have owners, GRANTs (`EXECUTE`) and lineage. Before changing a shared function you can see every consumer — the same safety net tables get.

**Exam angle:** Associate §3 / Professional §1: UC functions are governed objects with lineage, unlike session-scoped Python UDFs.

### Figure 5 — A UDF on a lineage edge

![A UDF shown in the Lineage details panel of the lineage graph](https://docs.databricks.com/aws/en/assets/images/udf-lineage-graph-details-17f4b6e1ac0d73c3c25749b2550e5886.png)

*Source: [Databricks docs — data-governance/unity-catalog/data-lineage](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)*

**How to read it, step by step**

1. The edge between a source table and a view lists the **function** that transformed the data.
2. Click the arrow between `customers` and `customer_profiles_view` in the lineage graph.
3. The details panel lists `normalize_email` as the function applied on that hop.
4. Clicking the function opens its own page (definition, owner, permissions, lineage).

**What it means for you:** Lineage records *how* data was transformed, not just *that* it moved — so a bug in a shared function can be traced to every table it touched.

**Exam angle:** Context for lineage questions.

### Figure 6 — Asking the assistant about lineage in natural language

![Genie Code provides table lineage and insights](https://docs.databricks.com/aws/en/assets/images/ai-assistant-data-lineage-59805c2d5fc60d4324eec18d19c99d82.png)

*Source: [Databricks docs — data-governance/unity-catalog/data-lineage](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)*

**How to read it, step by step**

1. In the assistant, ask *"show me downstream lineages"* for a table.
2. It answers from Unity Catalog lineage metadata and summarizes affected assets.
3. Ask questions such as "what tables are downstream of `sales.orders`?" or "what does this table feed?".
4. The answer lists affected tables, dashboards and jobs with links.

**What it means for you:** The "Data Intelligence" idea in practice: Unity Catalog metadata (lineage, comments, tags) becomes something you can ask questions of in plain language instead of clicking through graphs.

**Exam angle:** Context only.

### Figure 7 — System tables — how they join together

![Entity relationship diagram of the Databricks system tables](https://docs.databricks.com/aws/en/assets/images/system-tables-erd-690b80220d077015a023f90d59ff7560.svg)

*Source: [Databricks docs — admin/system-tables](https://docs.databricks.com/aws/en/admin/system-tables/)*

**How to read it, step by step**

1. Each box is a system table in the `system` catalog, grouped by schema: `billing`, `access`, `compute`, `lakeflow`, `query`, `storage`…
2. Lines show the **keys** you join on — e.g. `billing.usage.usage_metadata.job_id` → `lakeflow.jobs.job_id`, `cluster_id` → `compute.clusters`, `warehouse_id` → `compute.warehouses`.
3. Primary/foreign keys tell you the grain of each table (one row per usage record, per job run, per query…).

**What it means for you:** System tables are Databricks' own operational data as Delta tables. The ERD is your map for answering *"which job cost the most last month?"* (billing.usage ⨝ list_prices ⨝ lakeflow.jobs).

**Exam angle:** Associate §6 / Professional §4–5: cost → `system.billing.usage` + `list_prices`; audit → `system.access.audit`; lineage → `system.access.*_lineage`; job runs → `system.lakeflow.*`.
<!-- visuals:end -->

## Key Concepts & Code

### Comments

```sql
COMMENT ON TABLE prod.sales.orders IS 'One row per order line; source: ERP; refreshed hourly';
ALTER TABLE prod.sales.orders ALTER COLUMN amount COMMENT 'Net amount in PHP, after discounts';
CREATE TABLE prod.sales.t (id INT COMMENT 'Order id') COMMENT 'Example';
COMMENT ON SCHEMA prod.sales IS 'Sales data product owned by Revenue Eng';
```

AI-generated comments can be suggested in Catalog Explorer and accepted/edited — the "data
intelligence" part.

### Tags

```sql
ALTER TABLE prod.sales.orders SET TAGS ('domain' = 'sales', 'tier' = 'gold');
ALTER TABLE prod.crm.customers ALTER COLUMN email SET TAGS ('pii' = 'email');
ALTER SCHEMA prod.sales SET TAGS ('owner_team' = 'revenue');
ALTER TABLE prod.sales.orders UNSET TAGS ('tier');

-- Find tagged objects
SELECT * FROM system.information_schema.column_tags WHERE tag_name = 'pii';
SELECT * FROM prod.information_schema.table_tags;
```

| Tag type | Who defines keys/values | Can drive ABAC policies |
|---|---|---|
| Ungoverned tag | Anyone with `APPLY TAG` on the object | ❌ |
| **Governed tag** | Account admins/tag policy owners define allowed keys & values and who may assign | ✅ |

Tags propagate meaning, not permissions, unless an ABAC policy matches them.

### Information schema

Every catalog has `information_schema` (tables, columns, views, privileges, tags), plus
`system.information_schema` across the metastore — SQL-queryable metadata for discovery and audits.

```sql
SELECT table_name, comment FROM prod.information_schema.tables WHERE table_schema = 'sales';
SELECT * FROM prod.information_schema.table_privileges WHERE grantee = 'analysts';
```

### Certification and deprecation

Objects can be marked **certified** (trusted) or **deprecated** (via system tags/badges) so users
choose the right table in search.

### Data classification / PII detection

UC can scan tables and **suggest or apply** classification tags for sensitive data types (emails,
phone numbers, IDs) — feeding governed tags and ABAC (Professional 6.4).

### Lineage queries

```sql
SELECT source_table_full_name, target_table_full_name, entity_type, event_time
FROM system.access.table_lineage
WHERE target_table_full_name = 'prod.sales.revenue_by_segment'
ORDER BY event_time DESC;
```

## Use Cases

- Impact analysis before renaming a column → column lineage.
- New analyst finds "certified revenue table" via search filtered by tag `tier=gold`.
- Chargeback: tag jobs/compute with `cost_center` and join to `system.billing.usage`.

## When NOT to

- Don't encode access rules only as ungoverned tags — they don't enforce anything.
- Don't rely on lineage for non-UC paths (legacy HMS, direct file paths outside UC have limited
  lineage).

## Why It's Important

- **Exam:** Professional 7.1 ("tags and comments to improve discoverability") and 7.2; lineage
  system tables in 4.1.

## Hands-on Lab

Add comments and tags to a table and a column, search for them in Catalog Explorer, query
`information_schema.column_tags`, and open the Lineage tab after creating a derived table. See
[Professional Domain 7 labs](../../certifications/data-engineer-professional/domain-7-data-governance/labs.md).

## Exam Tips

- "Improve discoverability / help users understand the table" → **COMMENT** + **tags**.
- "Automatically captured, column-level, across notebooks/jobs/pipelines" → **UC lineage**.
- Tags that **drive masking policies** must be **governed tags**.

## Related Terms

[ABAC](row-filters-column-masks-and-abac.md) · [System tables](../observability/system-tables.md) ·
[Privileges](privileges-and-access-control.md)
