# Section 7: Data Governance (5%)

~3 questions. It asks: **"Can you make data discoverable and understandable with Unity Catalog
metadata (tags, comments), and do you understand exactly how permissions inherit down the
catalog → schema → object hierarchy?"**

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
