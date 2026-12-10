# Unity Catalog Object Model — Metastore, Catalogs, Schemas, Managed vs External Tables, Views, Volumes, Functions, Storage Credentials, External Locations

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 1.1, 7.1 (managed vs external: create, modify, delete, convert) · [Professional](../../certifications/data-engineer-professional/README.md) Sections 5.1, 6, 7

## Definition

**Unity Catalog (UC)** is Databricks' unified governance layer. It registers every data and AI
asset under a **three-level namespace** — `catalog.schema.object` — inside a **metastore**, and
controls who can access them, records lineage and audit logs, and (for **managed** objects)
manages their storage lifecycle.

## Plain-English Analogy

A **national library system**. The **metastore** is the national registry for one region. A
**catalog** is a library branch (e.g. `finance`, `prod`), a **schema** is a section in the branch,
and **tables/volumes/functions/models** are the items on the shelves. **Managed** items are books
the library owns — if a book is withdrawn, it's pulped. **External** items are books on loan from
a private collection — the library catalogs them and controls who reads them, but withdrawing the
catalog card leaves the book with its owner.

## Purpose

The legacy **Hive metastore** was per-workspace, table-level only, and had no lineage, no
cross-workspace governance, and no governance for files. UC centralizes governance across
workspaces, for tables, files, functions, and models.

## How It Works

![Unity Catalog object model: metastore at top; catalogs; schemas; tables, views, volumes, functions, models; plus storage credentials, external locations, connections, shares](https://docs.databricks.com/aws/en/assets/images/object-hierarchy-5ba1e04cccbedd84cddd2e051aa54021.png)

*Source: [Databricks docs — What is Unity Catalog?](https://docs.databricks.com/aws/en/data-governance/unity-catalog/). Read it top-down: the **metastore** contains **catalogs**, which contain **schemas** (a.k.a. databases), which contain the securable data objects — **tables, views, volumes, functions, models**. Separately, directly under the metastore, sit the objects that connect UC to the outside world: **storage credentials** and **external locations** (cloud storage access), **connections** (external databases for federation), and **shares/recipients/providers** (sharing).*

```mermaid
flowchart TB
    M["Metastore (one per region)"] --> C1["Catalog: prod"]
    M --> C2["Catalog: dev"]
    M --> SC["Storage credential<br/>(wraps cloud IAM role)"]
    SC --> EL["External location<br/>s3://acme-raw/"]
    M --> CON["Connection (federation)"]
    M --> SH["Share / Recipient"]
    C1 --> S1["Schema: sales"]
    S1 --> T1["Managed table"]
    S1 --> T2["External table → path in EL"]
    S1 --> V1["View / Materialized view / Metric view"]
    S1 --> VOL["Volume (managed/external)"]
    S1 --> F["Function (UDF)"]
    S1 --> MDL["Registered model"]
```

## Key Concepts

### Securable objects

| Object | What it is | Example name |
|---|---|---|
| Metastore | Top container per region | — |
| **Catalog** | First namespace level; often per environment, business unit, or data product | `prod` |
| **Schema** | Second level (a.k.a. database) | `prod.sales` |
| **Table** | Managed or external; Delta (default) or Iceberg, etc. | `prod.sales.orders` |
| **View** | Saved query; **materialized view**; **metric view**; streaming table | `prod.sales.v_orders_ph` |
| **Volume** | Governed files (managed or external) | `/Volumes/prod/sales/landing` |
| **Function** | SQL/Python UDF registered in UC | `prod.sales.mask_email` |
| **Model** | MLflow registered model | `prod.ml.churn` |
| **Storage credential** | Wraps a cloud identity (IAM role, managed identity) | `cred_raw` |
| **External location** | Storage path + credential; authorizes external tables/volumes there | `loc_raw` → `s3://acme-raw/` |
| **Connection** | Credentials to an external DB for **Lakehouse Federation** | `pg_erp` |
| **Share / recipient / provider** | OpenSharing objects | `share_partner` |

### Managed vs external tables (Associate 7.1)

```mermaid
flowchart LR
    subgraph Managed["MANAGED table"]
        m1["UC decides location<br/>(metastore/catalog/schema managed storage)"]
        m2["DROP TABLE → data deleted<br/>(UNDROP within 7 days)"]
        m3["Predictive optimization, auto-tuning,<br/>CLUSTER BY AUTO, best performance"]
    end
    subgraph External["EXTERNAL table"]
        e1["You choose LOCATION<br/>inside an external location"]
        e2["DROP TABLE → metadata removed,<br/>files remain"]
        e3["Other tools can write the same files<br/>(UC governs Databricks access only)"]
    end
```

| | **Managed** | **External** |
|---|---|---|
| Created with | `CREATE TABLE t (...)` (no `LOCATION`) | `CREATE TABLE t (...) LOCATION 's3://...'` |
| Who manages files | Unity Catalog | You / other systems |
| `DROP TABLE` | Deletes data (after the UNDROP window, ~7 days) | Removes only the registration; files stay |
| Formats | Delta (and managed Iceberg) | Delta, Parquet, CSV, JSON, Avro, ORC, text, Iceberg… |
| Predictive optimization / auto features | ✅ | Limited |
| Recommended | **Default choice** | When data must live at a specific path or be written by non-Databricks tools |

```sql
-- Managed
CREATE TABLE prod.sales.orders (id STRING, amount DOUBLE);

-- External (requires CREATE EXTERNAL TABLE on the external location)
CREATE TABLE prod.sales.orders_ext (id STRING, amount DOUBLE)
LOCATION 's3://acme-raw/orders/';

-- Inspect type
DESCRIBE EXTENDED prod.sales.orders;          -- "Type: MANAGED" or "EXTERNAL"

-- Modify
ALTER TABLE prod.sales.orders RENAME TO prod.sales.orders_v2;
ALTER TABLE prod.sales.orders_v2 ADD COLUMN channel STRING;
ALTER TABLE prod.sales.orders_v2 SET OWNER TO `sales_admins`;

-- Delete / recover
DROP TABLE prod.sales.orders_v2;
UNDROP TABLE prod.sales.orders_v2;            -- managed tables, within retention

-- Convert external → managed (moves data under UC management)
ALTER TABLE prod.sales.orders_ext SET MANAGED;

-- Copy into a new managed table (alternative approach)
CREATE TABLE prod.sales.orders_m DEEP CLONE prod.sales.orders_ext;   -- or CTAS

-- Upgrade legacy Hive metastore tables into UC
SYNC TABLE prod.sales.legacy FROM hive_metastore.sales.legacy;       -- external tables
-- or CTAS / DEEP CLONE for managed HMS tables
```

> Converting **managed → external** isn't a single command; you'd create an external table at a
> chosen path (e.g. CTAS or `DEEP CLONE ... LOCATION`) and drop the old one.

### Storage credentials and external locations

```mermaid
sequenceDiagram
    participant Admin
    participant UC as Unity Catalog
    participant Cloud as AWS IAM / S3
    Admin->>UC: CREATE STORAGE CREDENTIAL cred_raw (IAM role ARN)
    Admin->>UC: CREATE EXTERNAL LOCATION loc_raw URL 's3://acme-raw/' WITH (STORAGE CREDENTIAL cred_raw)
    Admin->>UC: GRANT READ FILES, CREATE EXTERNAL TABLE ON EXTERNAL LOCATION loc_raw TO data_engineers
    Note over UC,Cloud: Users never see the IAM role — UC assumes it on their behalf after checking grants
```

### Views

| Type | Stores data | Refresh | Notes |
|---|---|---|---|
| View | No | Every query | Can implement row/column security via dynamic expressions (legacy pattern) |
| Temporary view | No | Session | Not in UC; disappears at session end |
| Materialized view | Yes | Scheduled / `REFRESH`; incremental when possible | Gold aggregates |
| Streaming table | Yes | Incremental, append/CDC | Ingestion & incremental ETL |
| Metric view | No (semantic definition) | Query-time | Governed measures & dimensions |

### Default names and context

```sql
USE CATALOG prod; USE SCHEMA sales;
SELECT current_catalog(), current_schema();
SHOW CATALOGS; SHOW SCHEMAS IN prod; SHOW TABLES IN prod.sales;
```

Workspaces have a **default catalog** (often the workspace catalog); three-part names avoid
ambiguity.

### Hive metastore federation / legacy

`hive_metastore` appears as a catalog for legacy tables. It's not governed with UC fine-grained
controls. Migrate with `SYNC`, CTAS, or `DEEP CLONE`; or use **Hive metastore federation** to
govern it via UC during migration.

## Use Cases

- `dev`, `staging`, `prod` catalogs; bundles switch catalog per target.
- Partner writes Parquet to `s3://acme-partner/` → external location + external table/volume.
- Analytics data products as managed tables with predictive optimization.

## When NOT to

- Don't use external tables "just in case" — managed tables are recommended and get automatic
  optimization.
- Don't grant users access to the storage credential directly — grant on the external location.

## Why It's Important

- **Exam:** Associate 7.1 is one of the most tested objectives: `DROP` behaviour, `LOCATION`,
  `SET MANAGED`, `DESCRIBE EXTENDED`. Professional 5.1 ties managed tables to reduced maintenance.

## Hands-on Lab

Create a managed table, inspect with `DESCRIBE EXTENDED`, drop it, `UNDROP` it. (External tables
need an external location — not available in Free Edition; read the walkthrough instead.) See
[Associate Domain 7 labs](../../certifications/data-engineer-associate/domain-7-governance-and-security/labs.md).

## Exam Tips

- No `LOCATION` → **managed**; `DROP` deletes data (UNDROP possible briefly).
- `LOCATION` → **external**; `DROP` keeps files.
- External tables/volumes must sit inside an **external location**, which uses a **storage
  credential**.
- `ALTER TABLE ... SET MANAGED` converts external → managed.
- Three-level namespace: `catalog.schema.table`.

## Related Terms

[Privileges & access control](privileges-and-access-control.md) ·
[Row filters, masks & ABAC](row-filters-column-masks-and-abac.md) ·
[Volumes](../platform/workspace-notebooks-and-volumes.md) ·
[Predictive optimization](../delta-lake/table-layout-and-optimization.md)
