# Unity Catalog Privileges & Access Control — GRANT, REVOKE, DENY, Inheritance, Ownership, Principals

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Section 7.2 (GRANT/REVOKE/DENY for users, groups, service principals at the right hierarchy level) · [Professional](../../certifications/data-engineer-professional/README.md) Sections 6.1 (least privilege), 7.2 (permission inheritance)

## Definition

Unity Catalog uses **privileges** granted to **principals** (users, groups, service principals)
on **securable objects** (catalog, schema, table, volume, function, external location…).
Privileges granted on a parent are **inherited** by all current and future children. Object
**owners** and admins can grant privileges.

## Plain-English Analogy

A **hotel key-card system**. To reach room 1204 you need (1) access to the building
(**USE CATALOG**), (2) access to the 12th floor (**USE SCHEMA**), and (3) access to room 1204
(**SELECT** on the table). A master card for the 12th floor (SELECT granted on the schema) opens
every current *and future* room on that floor (inheritance).

## Purpose

Least-privilege, centrally managed access across all workspaces, with an audit trail — instead of
per-workspace table ACLs and cloud bucket policies.

## How It Works — the access check

```mermaid
flowchart TD
    Q["analyst runs: SELECT * FROM prod.sales.orders"] --> A{"USE CATALOG on prod?<br/>(direct or via group)"}
    A -->|no| X1["❌ PERMISSION_DENIED"]
    A -->|yes| B{"USE SCHEMA on prod.sales?"}
    B -->|no| X2["❌ PERMISSION_DENIED"]
    B -->|yes| C{"SELECT on orders —<br/>granted on table, schema, or catalog?"}
    C -->|no| X3["❌ PERMISSION_DENIED"]
    C -->|yes| D["Apply row filter / column masks / ABAC policies"] --> R["✅ rows returned"]
```

Being **owner** of the object, or an admin with the right privileges, also satisfies checks.

## Key Concepts

### Principals

| Principal | Use |
|---|---|
| **User** | A human (email) |
| **Group** | Collection of users/SPs — **grant to groups**, not individuals |
| **Service principal** | Non-human identity for jobs, CI/CD, apps — production should **run as** a service principal |

Account-level groups (synced via SCIM from Okta/Entra ID) are used for UC grants.

### Common privileges

| Privilege | On | Allows |
|---|---|---|
| `USE CATALOG` | Catalog | Traverse into the catalog (required to access anything inside) |
| `USE SCHEMA` | Schema (or catalog → inherited) | Traverse into the schema |
| `SELECT` | Table/view (or schema/catalog → inherited) | Read |
| `MODIFY` | Table | Insert, update, delete, merge |
| `CREATE TABLE` / `CREATE VIEW` / `CREATE FUNCTION` / `CREATE VOLUME` / `CREATE MATERIALIZED VIEW` | Schema | Create objects in it |
| `CREATE SCHEMA` | Catalog | Create schemas |
| `READ VOLUME` / `WRITE VOLUME` | Volume | Files in volume |
| `EXECUTE` | Function | Call UDF |
| `REFRESH` | Materialized view / streaming table | Trigger refresh |
| `BROWSE` | Catalog/schema | See metadata in Catalog Explorer without data access |
| `READ FILES` / `WRITE FILES` | External location / volume | Direct path access |
| `CREATE EXTERNAL TABLE` / `CREATE EXTERNAL VOLUME` / `CREATE MANAGED STORAGE` | External location | Register objects at that path |
| `MANAGE` | Any | Manage grants/ownership-like operations without being owner |
| `APPLY TAG` | Object | Set governed tags |
| `ALL PRIVILEGES` | Any | All applicable privileges (excluding MANAGE-type/ownership) |

### Grant syntax

```sql
GRANT USE CATALOG ON CATALOG prod TO `analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA prod.sales TO `analysts`;      -- SELECT inherited by all tables (incl. future)
GRANT SELECT ON TABLE prod.sales.orders TO `partner_sp`;           -- one table only
GRANT MODIFY ON TABLE prod.sales.orders TO `etl_sp`;
GRANT CREATE TABLE ON SCHEMA prod.sales TO `data_engineers`;
GRANT EXECUTE ON FUNCTION prod.sec.mask_email TO `analysts`;

REVOKE SELECT ON SCHEMA prod.sales FROM `analysts`;

SHOW GRANTS ON TABLE prod.sales.orders;
SHOW GRANTS `analysts` ON SCHEMA prod.sales;

ALTER TABLE prod.sales.orders SET OWNER TO `sales_data_owners`;    -- transfer ownership (to a group)
```

### Inheritance (Professional 7.2)

```mermaid
flowchart TB
    Cat["GRANT SELECT ON CATALOG prod TO g"] --> S1["prod.sales → SELECT inherited"]
    Cat --> S2["prod.hr → SELECT inherited"]
    S1 --> T1["orders ✅"]
    S1 --> T2["customers ✅"]
    S1 --> T3["future table ✅ automatically"]
    S2 --> T4["salaries ✅ — careful!"]
```

- Privileges flow **down**: catalog → schemas → objects, including objects created later.
- They do **not** flow up: `SELECT` on a table doesn't grant `USE SCHEMA` or `USE CATALOG` — users
  still need those to reach it.
- You **cannot** grant on a schema and then "revoke" on one table to carve an exception — a REVOKE
  only removes a grant made at that level. Model exceptions with separate schemas, finer grants, or
  ABAC policies.

### DENY — the nuance the Associate exam guide hints at

- The SQL statement `DENY privilege ON object TO principal` exists, but in Databricks it applies to
  **legacy `hive_metastore` table ACLs**, not to Unity Catalog grants. In UC, access is **default
  deny**: a principal has nothing unless granted, and you remove access with **`REVOKE`**.
- Unity Catalog adds **ABAC DENY policies** (Beta) — tag-based policies that explicitly deny a
  privilege and always take precedence over grants.
- Exam reading: if an answer says "use `DENY` on a UC table so a group can't read it", prefer
  **not granting / `REVOKE`** or a **policy**, unless the scenario is explicitly about the legacy
  Hive metastore.

### Ownership and admin roles

| Role | Powers |
|---|---|
| **Account admin** | Manage account, metastores, workspaces, identities |
| **Metastore admin** | Manage everything in the metastore (optional role) |
| **Workspace admin** | Manage workspace settings, compute, workspace-level objects |
| **Object owner** | Full control of the object, can grant others; owner of catalog/schema can manage children |

Best practice: owners should be **groups** (so ownership survives people leaving).

### Workspace object ACLs (not UC)

Jobs, notebooks, clusters, SQL warehouses, pipelines, dashboards have **workspace permissions**
(e.g. `CAN VIEW`, `CAN RUN`, `CAN MANAGE RUN`, `CAN MANAGE`, `IS OWNER` for jobs; `CAN ATTACH TO`,
`CAN RESTART`, `CAN MANAGE` for clusters; `CAN USE` for warehouses). Professional 6.1 covers
"least-privilege ACLs to Unity Catalog objects **and workspace resources**".

| Need | Least privilege |
|---|---|
| On-call engineer may trigger and cancel a job | `CAN MANAGE RUN` on the job |
| Analyst may view job results only | `CAN VIEW` |
| Team may use a SQL warehouse | `CAN USE` |
| Developer may attach notebooks to a cluster | `CAN ATTACH TO` (not CAN MANAGE) |

### Workspace-catalog binding

Restrict a catalog to certain workspaces (`prod` catalog only accessible from the prod workspace)
regardless of grants.

## Use Cases

- Analysts: `USE CATALOG` + `USE SCHEMA` + `SELECT` on the `gold` schema.
- ETL service principal: `MODIFY` + `SELECT` on silver/gold, `READ VOLUME` on landing.
- Contractors: `SELECT` on a single view, nothing else.

## When NOT to

- Don't grant `ALL PRIVILEGES` on a catalog to broad groups.
- Don't grant to individual users at scale; don't let individuals own production objects.

## Why It's Important

- **Exam:** Associate 7.2 tests exact grants needed (the three-privilege chain is a favourite);
  Professional 7.2 tests inheritance; 6.1 least privilege across UC and workspace ACLs.

## Hands-on Lab

Create a group-like setup (in Free Edition you may only have yourself — practise syntax and
`SHOW GRANTS`), grant `USE CATALOG`, `USE SCHEMA`, `SELECT`, then revoke and observe. See
[Associate Domain 7 labs](../../certifications/data-engineer-associate/domain-7-governance-and-security/labs.md).

## Exam Tips

- To read `c.s.t` you need **USE CATALOG c + USE SCHEMA c.s + SELECT** on `t` (or inherited).
- Grants on a schema/catalog apply to **future** objects too.
- Remove access in UC with **REVOKE** (DENY statement = legacy HMS; UC has ABAC DENY policies).
- Production jobs → **service principal**; ownership → **group**.
- Write access = **MODIFY** (not "UPDATE"/"INSERT" privileges).

## Related Terms

[Object model](object-model-and-securables.md) · [Row filters, masks & ABAC](row-filters-column-masks-and-abac.md) ·
[Tags & lineage](lineage-tags-and-discovery.md) · [Governance foundations](../../00-foundations/09-data-quality-governance-security.md)
