# OpenSharing (Delta Sharing), Lakehouse Federation & Clean Rooms

> **Appears in:** [Professional](../../certifications/data-engineer-professional/README.md) Sections 2.4 (OpenSharing D2D and Databricks-to-Open; Clean Rooms) and 2.5 (Lakehouse Federation with UC permissions and connection credentials)
> *Formerly known as: Delta Sharing (renamed/evolved into **OpenSharing** in June 2026)*

## Definition

- **OpenSharing** is the open protocol (Linux Foundation) for sharing **live** data and AI assets
  — tables, views, volumes, models, notebooks — with other organizations **without copying**.
  Two flavours: **Databricks-to-Databricks (D2D)** between UC metastores, and
  **Databricks-to-Open (D2O)** to any client (pandas, Spark, Power BI, Tableau, Snowflake, Iceberg
  clients) using a bearer-token credential file or OIDC federation.
- **Lakehouse Federation** lets you **query external databases in place** (PostgreSQL, MySQL, SQL
  Server, Snowflake, Redshift, BigQuery, Oracle, Teradata, other catalogs like Hive/Glue)
  through **connections** and **foreign catalogs** in Unity Catalog — governed by UC permissions.
- **Clean Rooms** are secure, privacy-safe environments where two or more parties run **approved
  code** on their combined data **without seeing each other's raw data**.

## Plain-English Analogy

- **OpenSharing**: giving a partner a **live window** into one room of your house — they see
  what's there now, can't change it, and you can close the window any time. No photocopies.
- **Federation**: a **universal remote** that controls the TV, the soundbar, and the AC without
  moving them into one cabinet.
- **Clean room**: two chefs each bring secret ingredients to a **sealed kitchen**; an agreed
  recipe runs; only the finished dish (aggregate results) comes out — neither sees the other's
  ingredients.

## Purpose

Copy-based sharing (FTP, CSV exports, replicated databases) is stale, costly, and leaks control.
Federation avoids migrating data just to query it. Clean rooms enable joint analysis (ad
measurement, healthcare research) under privacy constraints.

## How It Works

### OpenSharing

```mermaid
flowchart LR
    subgraph Provider["Provider (your metastore)"]
        T[(prod.sales.orders)]
        V[(view: orders_ph)]
        SH["SHARE partner_share<br/>(tables, views, volumes, models,<br/>optional partitions/history)"]
        R["RECIPIENT acme"]
        T --> SH
        V --> SH
        SH -->|"GRANT SELECT ON SHARE"| R
    end
    R -->|"D2D: recipient's metastore ID<br/>→ appears as a CATALOG"| D2D["Recipient Databricks<br/>(UC catalog from provider)"]
    R -->|"D2O: credential file / OIDC token"| D2O["Any client: pandas, Spark,<br/>Power BI, Tableau, Iceberg clients"]
```

```sql
-- Provider side
CREATE SHARE partner_share COMMENT 'Orders for ACME';
ALTER SHARE partner_share ADD TABLE prod.sales.orders
  PARTITION (region = 'PH')           -- optional: share subset
  WITH HISTORY;                        -- optional: allow time travel / streaming / CDF by recipient
ALTER SHARE partner_share ADD VIEW prod.sales.orders_ph_v;
CREATE RECIPIENT acme USING ID 'aws:us-west-2:<metastore-uuid>';   -- D2D
CREATE RECIPIENT ext_partner;                                       -- D2O (token-based)
GRANT SELECT ON SHARE partner_share TO RECIPIENT acme;

-- Recipient side (D2D)
CREATE CATALOG acme_from_provider USING SHARE provider_name.partner_share;
SELECT * FROM acme_from_provider.sales.orders;
```

| | **D2D** | **D2O (open)** |
|---|---|---|
| Recipient | Databricks workspace with UC | Any OpenSharing client |
| Auth | Metastore-to-metastore trust | Bearer token in credential file, or OIDC federation |
| Assets | Tables, views, volumes, notebooks, models, (AI assets) | Tables (Delta; Iceberg clients via IRC) — notebooks/volumes/models not available |
| Recipient governance | Shared data mounted as a UC catalog, re-grantable inside recipient | Client-side |
| Cost | Recipient pays its own compute; provider pays storage; cross-region/cloud egress may apply | Same |

Key properties: **read-only** for recipients; **live** (recipients see latest version); provider
can share with **history** to allow recipients to stream or use CDF; revocable instantly.

### Lakehouse Federation

```mermaid
sequenceDiagram
    participant Admin
    participant UC as Unity Catalog
    participant User
    participant PG as External PostgreSQL
    Admin->>UC: CREATE CONNECTION pg_erp TYPE postgresql OPTIONS (host, port, user, password=secret(...))
    Admin->>UC: CREATE FOREIGN CATALOG erp USING CONNECTION pg_erp OPTIONS (database 'erp')
    Admin->>UC: GRANT USE CATALOG, USE SCHEMA, SELECT ON CATALOG erp TO analysts
    User->>UC: SELECT * FROM erp.public.invoices WHERE ...
    UC->>PG: pushed-down query (filters, projections, some aggregates)
    PG-->>UC: rows
    UC-->>User: results (UC permissions + lineage + audit applied)
```

```sql
CREATE CONNECTION pg_erp TYPE postgresql
OPTIONS (host 'erp-db.internal', port '5432',
         user secret('erp', 'pg_user'), password secret('erp', 'pg_password'));
CREATE FOREIGN CATALOG erp USING CONNECTION pg_erp OPTIONS (database 'erp');
GRANT USE CONNECTION ON CONNECTION pg_erp TO `platform_admins`;
GRANT USE CATALOG ON CATALOG erp TO `analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA erp.public TO `analysts`;
```

- **Connection** = securable holding credentials (connection-level credentials; users never see
  them). `CREATE CONNECTION` requires metastore admin or the `CREATE CONNECTION` privilege.
- **Foreign catalog** = mirrors the external database's schemas/tables as read-only UC objects.
- Queries **push down** filters/projections where possible; data stays in the source.
- **Catalog federation** (for Hive metastore, AWS Glue, Snowflake Horizon…) federates whole
  external catalogs, sometimes reading the underlying files directly.

| Federation vs ingestion | Federation | Ingestion (Lakeflow Connect) |
|---|---|---|
| Data movement | None | Copied into Delta |
| Freshness | Live | As of last sync |
| Performance at scale | Limited by source | Lakehouse-scale |
| Load on source | Every query hits it | Once per sync |
| Best for | Ad hoc / exploratory / POC / small lookups / migration period | Production pipelines, heavy analytics |

### Clean Rooms

```mermaid
flowchart TB
    A["Party A: customer table<br/>(shared into clean room)"] --> CR
    B["Party B: ad impressions<br/>(shared into clean room)"] --> CR
    CR["Clean room<br/>(serverless, isolated)<br/>• approved notebooks only<br/>• output tables only"] --> OUT["Aggregated outputs<br/>(e.g. overlap counts ≥ 50)"]
    A -.no raw access.-> B
```

Built on OpenSharing + serverless compute; each collaborator adds assets and approved notebooks;
runs produce **output tables** visible to designated parties. Collaborators don't need to be on the
same cloud.

## Use Cases

| Scenario | Tool |
|---|---|
| Share daily inventory with a supplier who also uses Databricks | **OpenSharing D2D** |
| Share with a partner using pandas/Power BI, no Databricks | **OpenSharing D2O** |
| Analysts need to join a Postgres table occasionally without building a pipeline | **Lakehouse Federation** |
| Retailer + brand measure campaign overlap without exchanging customer lists | **Clean Rooms** |
| Sell datasets publicly | **Databricks Marketplace** (built on OpenSharing) |

## When NOT to

- Federation for heavy, repeated production transforms over big data → ingest instead.
- OpenSharing for write-back collaboration → recipients are read-only.
- Clean rooms when parties can legally exchange data and no privacy constraint exists → simpler
  sharing.

## Why It's Important

- **Exam:** Professional 2.4–2.5 directly. Expect D2D vs D2O choice, `WITH HISTORY`, partition
  filters, connection credentials, UC permissions on foreign catalogs.

## Hands-on Lab

Free Edition supports creating shares to yourself in limited forms and federation only to reachable
sources; walk through the SQL in a notebook against your own catalog and read the docs. See
[Professional Domain 2 labs](../../certifications/data-engineer-professional/domain-2-data-ingestion-and-acquisition/labs.md).

## Exam Tips

- Recipient **is on Databricks** → **D2D** (appears as a catalog; supports volumes, notebooks,
  models). Recipient **is not** → **D2O** (token/credential file or OIDC).
- Recipient needs to stream/CDF from a shared table → share **`WITH HISTORY`**.
- Query an external DB **in place** with UC governance → **Lakehouse Federation** (connection +
  foreign catalog).
- Credentials for federation live in the **connection**, not with users.
- Joint analysis without exposing raw data → **Clean Rooms**.

## Related Terms

[UC object model](object-model-and-securables.md) · [Lakeflow Connect](../ingestion/lakeflow-connect.md) ·
[Privileges](privileges-and-access-control.md)
