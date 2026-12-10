# Lineage, Tags, Comments & Discovery in Unity Catalog

> **Appears in:** [Professional](../../certifications/data-engineer-professional/README.md) Section 7.1 (tags and comments for discoverability), 4.1 (lineage system tables) · [Associate](../../certifications/data-engineer-associate/README.md) Section 7 (governance context)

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
