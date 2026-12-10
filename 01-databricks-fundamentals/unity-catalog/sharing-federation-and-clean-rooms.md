# OpenSharing (Delta Sharing), Lakehouse Federation & Clean Rooms

> **Appears in:** [Professional](../../certifications/data-engineer-professional/README.md) Sections 2.4 (OpenSharing D2D and Databricks-to-Open; Clean Rooms) and 2.5 (Lakehouse Federation with UC permissions and connection credentials)
> *Formerly known as: Delta Sharing (renamed/evolved into **OpenSharing** in June 2026)*

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **OpenSharing (Delta Sharing)** | An open protocol for sharing live tables with other organizations without copying them. | Partners read current data directly; you can revoke access any time. |
| **Lakehouse** | Data-lake storage + warehouse reliability (via Delta Lake) + one governance layer (Unity Catalog). | One copy of data serving BI, data engineering and AI together. |
| **Federation** | Querying data that lives in another system (Postgres, Snowflake, Glue) through Unity Catalog without copying it. | Quick access and governance over external data, no pipeline needed. |
| **Clean room** | A secure space where organizations run approved analysis on combined data without seeing each other's raw rows. | Privacy-safe collaboration (e.g. ad measurement). |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Metastore** | The top-level Unity Catalog container for one region; holds catalogs. | Workspaces in a region attach to it so they share the same governed data. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Secret** | A securely stored value (password, token) read in code with `dbutils.secrets.get`. | Keeps credentials out of code and logs. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Change Data Feed (CDF)** | A Delta feature that records row-level inserts, updates and deletes for each table version. | Lets downstream jobs process only what changed instead of the whole table. |
| **Securable** | Any object you can grant permissions on (catalog, schema, table, volume, function…). | The things access control applies to. |
| **Privilege / GRANT** | A permission (e.g. `SELECT`, `MODIFY`, `USE CATALOG`) given to a user, group or service principal with `GRANT`. | Controls who can see or change which data. |
<!-- terms:end -->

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

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Reference flow — sharing with third-party tools (OpenSharing open protocol)

![Enterprise data sharing reference architecture for Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-3p-sharing-8de9563e6906406c04b83341104fd90f.png)

*Source: [Databricks docs — lakehouse-architecture/reference#share-data-with-3rd-party-tools](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#share-data-with-3rd-party-tools)*

**How to read it, step by step**

1. The **provider** creates a **share** in Unity Catalog containing tables/views.
2. A **recipient** outside Databricks gets a credential file/token (open sharing).
3. Their tool (pandas, Spark, Power BI, Tableau…) reads the data **directly from the provider's object storage** through the OpenSharing server — no copy, no export.

**What it means for you:** Sharing without copying means the consumer always sees current data and the provider keeps control (revoke the recipient → access ends).

**Exam angle:** Associate §7 / Professional §6–7: share with a partner *not* on Databricks → **open sharing** (token). Delta Sharing was renamed **OpenSharing**.

### Figure 2 — Reference flow — Databricks-to-Databricks sharing

![Consume shared data from Databricks for Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-d2d-sharing-c6f63bc6e5f9e0a005d4e57f619cba31.png)

*Source: [Databricks docs — lakehouse-architecture/reference#consume-shared-data-from-databricks](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#consume-shared-data-from-databricks)*

**How to read it, step by step**

1. Provider and recipient are both Unity Catalog-enabled workspaces — possibly different accounts, regions or clouds.
2. The recipient is identified by its **metastore sharing identifier** (no token file).
3. The recipient mounts the share as a **catalog** and queries it like local tables; notebooks, volumes and models can be shared too.

**What it means for you:** D2D sharing is the most secure form: identity-based, auditable on both sides, and supports more asset types.

**Exam angle:** Exam keyword: *"recipient also uses Databricks with Unity Catalog"* → **Databricks-to-Databricks** sharing (sharing identifier), and cross-region sharing may incur egress cost.

### Figure 3 — How a Databricks Clean Room works

![Clean rooms simple architecture and flow, with output tables](https://docs.databricks.com/aws/en/assets/images/clean-rooms-flow-output-e68cf079658e82c4fee80501d998a4ce.png)

*Source: [Databricks docs — clean-rooms](https://docs.databricks.com/aws/en/clean-rooms/)*

**How to read it, step by step**

1. Two (or more) **collaborators** each add their own data assets to a shared **clean room** — neither sees the other's raw rows.
2. Approved **notebooks** run inside the clean room on serverless compute against the combined data.
3. Results are written to **output tables** that are shared back only to the designated collaborator.

**What it means for you:** Clean rooms answer *"we want to join our customer lists to measure overlap, but neither side may see the other's data"* — privacy-safe collaboration built on OpenSharing.

**Exam angle:** Associate §7 / Professional §6: privacy-preserving joint analysis → **Clean Rooms**; plain read-only distribution → **OpenSharing**.

### Figure 4 — Reference flow — Lakehouse Federation (query in place)

![Lakehouse federation reference architecture for Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-lh-federation-61f3ad4b493bfa2a733bd4ad8f875060.png)

*Source: [Databricks docs — lakehouse-architecture/reference#lakehouse-federation](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#lakehouse-federation)*

**How to read it, step by step**

1. **External databases** (MySQL, PostgreSQL, Amazon Redshift, Snowflake…) stay where they are.
2. A **connection** (stored credentials) and a **foreign catalog** in Unity Catalog mirror their databases/tables as read-only objects.
3. Queries from SQL warehouses or notebooks are **pushed down** to the external system where possible; results come back without an ETL copy.

**What it means for you:** Federation is for *exploration, occasional joins and migration* — no pipeline to build. For heavy, repeated analytics you still ingest the data (Lakeflow Connect) so it runs at lakehouse speed.

**Exam angle:** Associate §7 / Professional §7: *"query a Postgres table from Databricks without copying it, governed by Unity Catalog"* → **Lakehouse Federation** (CREATE CONNECTION + CREATE FOREIGN CATALOG).

### Figure 5 — Reference flow — catalog federation (Hive Metastore / AWS Glue)

![Catalog federation reference architecture for Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-cat-federation-d40d2234423c48e8f3025c65b96ba429.png)

*Source: [Databricks docs — lakehouse-architecture/reference#catalog-federation](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#catalog-federation)*

**How to read it, step by step**

1. **External catalogs** (a legacy Hive Metastore or the AWS Glue Data Catalog) already describe tables in S3.
2. **Catalog federation** exposes them as a foreign catalog in Unity Catalog; Databricks reads the files directly from object storage (no query pushdown to another engine).
3. Unity Catalog permissions and lineage now apply on top — a common step in migrating to Unity Catalog.

**What it means for you:** Lets you govern and query tables registered elsewhere while you migrate, instead of a big-bang move.

**Exam angle:** Recognise the difference: **query federation** pushes queries to another database; **catalog federation** reads files described by another catalog.
<!-- visuals:end -->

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
