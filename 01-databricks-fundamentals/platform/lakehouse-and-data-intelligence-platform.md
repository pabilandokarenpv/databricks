# The Databricks Data Intelligence Platform — What's in the Box

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Section 1.1 · [Professional](../../certifications/data-engineer-professional/README.md) (assumed everywhere)

## Definition

The **Databricks Data Intelligence Platform** is Databricks' name for its whole product: a
**lakehouse** (open Delta/Iceberg tables in your cloud storage) governed by **Unity Catalog**,
processed by **Spark/Photon-based compute**, with built-in tools for ingestion (**Lakeflow
Connect**), pipelines (**Lakeflow Spark Declarative Pipelines**), orchestration (**Lakeflow
Jobs**), SQL analytics (**Databricks SQL**, AI/BI dashboards and Genie), ML and AI (**Mosaic AI**,
MLflow, model serving, agents), an operational Postgres database (**Lakebase**), and data
sharing (**OpenSharing**, Marketplace, Clean Rooms). "Intelligence" refers to AI applied to the
platform itself — e.g. predictive optimization, AI-generated documentation, natural-language
query.

## Plain-English Analogy

A **modern airport**. The runways and terminals are the lakehouse storage (Delta Lake). Air
traffic control and passport checks are Unity Catalog — one authority deciding who goes where.
Airlines are the workloads (BI, ETL, streaming, ML), all sharing the same infrastructure instead
of each building its own airport.

## Purpose

Before platforms like this, companies stitched together a dozen tools: one for ingestion, one for
the warehouse, one for orchestration, one for ML, each with its own copy of data and its own
permissions. The platform's thesis: **one copy of data, one governance layer, many workloads**.

## How It Works — the layer cake

```mermaid
flowchart TB
    subgraph Apps["Workloads"]
        direction LR
        A1["Lakeflow<br/>Connect · Pipelines · Jobs<br/>(data engineering)"]
        A2["Databricks SQL<br/>AI/BI dashboards · Genie"]
        A3["Mosaic AI<br/>MLflow · serving · agents"]
        A4["Lakebase<br/>(OLTP Postgres)"]
        A5["OpenSharing · Marketplace<br/>Clean Rooms"]
    end
    subgraph Intel["Data intelligence engine"]
        I1["Understands your data's semantics & usage:<br/>predictive optimization, AI docs, NL query"]
    end
    subgraph Gov["Unity Catalog — unified governance"]
        G1["Access control · lineage · audit · discovery · tags · quality monitoring"]
    end
    subgraph Store["Open storage"]
        S1[("Delta Lake / Iceberg tables + volumes<br/>in your cloud object storage")]
    end
    Compute["Compute: serverless · classic clusters · SQL warehouses<br/>(Spark + Photon)"]
    Apps --> Intel --> Gov --> Store
    Compute --- Apps
```

Read bottom-up:

1. **Open storage** — tables (Delta by default) and **volumes** (governed folders for any files)
   in cloud object storage.
2. **Unity Catalog** — every table, volume, model, and function is registered here with a
   three-level name `catalog.schema.object`; every access is checked and audited here.
3. **Data intelligence engine** — uses metadata and usage to automate tuning (e.g. **predictive
   optimization** runs `OPTIMIZE`/`VACUUM` for managed tables automatically) and to power
   natural-language features.
4. **Workloads** — all run on the same compute engines and read the same governed tables.

![Databricks object hierarchy: account → workspaces; Unity Catalog metastore → catalogs → schemas → tables, views, volumes, functions, models](https://docs.databricks.com/aws/en/assets/images/object-hierarchy-966dee8fa239626134ed6b7278beab2c.png)

*Source: [Databricks docs — High-level architecture](https://docs.databricks.com/aws/en/getting-started/high-level-architecture). The diagram shows two hierarchies to keep separate in your head: the **account** (billing/identity, one per company) contains **workspaces** (where people work); independently, a **Unity Catalog metastore** (one per region) contains **catalogs → schemas → data objects**. Several workspaces in the same region attach to the same metastore — which is why governance is consistent across workspaces.*

## Key Concepts / Components — the product name map

| Component | What it does | Formerly / also known as | Exam section |
|---|---|---|---|
| **Delta Lake** | ACID table format on Parquet | — | Assoc 1.1, everywhere |
| **Unity Catalog (UC)** | Governance, catalog, lineage, audit | Hive metastore (legacy, per-workspace) | Assoc 1.1, 7 · Pro 6, 7 |
| **Lakeflow Connect** | Managed and standard ingestion connectors (SaaS, databases, files) | Arcion-based CDC, partner connectors | Assoc 2 · Pro 2.3 |
| **Lakeflow Spark Declarative Pipelines** (SDP, "Lakeflow pipelines") | Declarative ETL with streaming tables, MVs, expectations, AUTO CDC | **Delta Live Tables (DLT)** | Assoc 3.6 · Pro 1, 3.4 |
| **Lakeflow Jobs** | Orchestration (tasks, DAGs, triggers, control flow) | **Databricks Workflows / Jobs** | Assoc 4 · Pro 1.5, 1.9, 8.2 |
| **Auto Loader** | Incremental file ingestion (`cloudFiles`) | — | Assoc 2.3 · Pro 1.4 |
| **Databricks SQL** | SQL warehouses, queries, dashboards, alerts | DBSQL, SQL Analytics | Assoc 1.2 |
| **AI/BI** | Dashboards + **Genie** (natural-language analytics) | Lakeview dashboards; Genie spaces → **Genie Agents** | awareness |
| **Photon** | Vectorized C++ query engine | — | Assoc 1.2 |
| **Serverless compute** | Databricks-managed compute for notebooks, jobs, pipelines, SQL | — | Assoc 1.2 · Pro 1.10 |
| **Git folders** | Git integration in the workspace | **Repos** | Assoc 5.1 · Pro 8.4 |
| **Declarative Automation Bundles** | IaC/CI-CD packaging of jobs, pipelines, etc. | **Databricks Asset Bundles (DABs)** | Assoc 5.2–5.4 · Pro 1.1, 8.3 |
| **OpenSharing** | Open protocol to share data/AI assets across orgs and platforms | **Delta Sharing** | Pro 2.4 |
| **Lakehouse Federation** | Query external databases in place, governed by UC | Query federation | Pro 2.5 |
| **Clean Rooms** | Privacy-safe joint analysis with partners | — | Pro 2.4 |
| **System tables** | Operational data (billing, audit, jobs, lineage) as tables in `system` catalog | — | Pro 4.1 |
| **Lakebase** | Managed Postgres (OLTP) integrated with the lakehouse | — | awareness |
| **Mosaic AI / MLflow** | ML lifecycle, model serving, agents, AI functions | — | Pro 3.3 (AI functions) |

## Use Cases — how a data engineer uses the platform end to end

```mermaid
flowchart LR
    SF[Salesforce] -->|Lakeflow Connect<br/>managed connector| BR[(bronze)]
    PG[(Postgres CDC)] -->|Lakeflow Connect| BR
    S3[[Files in S3]] -->|Auto Loader| BR
    BR -->|Declarative pipeline:<br/>expectations, AUTO CDC| SV[(silver)]
    SV -->|materialized views,<br/>metric views| GD[(gold)]
    GD --> DASH[AI/BI dashboard]
    GD --> GEN[Genie]
    GD --> ML[ML features]
    GD -->|OpenSharing| PARTNER[Partner]
    JOBS[Lakeflow Jobs<br/>orchestrates all] -.-> BR & SV & GD
    UC[Unity Catalog<br/>governs all] -.-> BR & SV & GD
```

## When NOT to use (or what's outside the platform)

- Transactional app backends → **Lakebase** (Postgres) or an external OLTP DB, not Delta tables.
- Heavy custom streaming apps with millisecond SLAs → dedicated stream processors may fit better
  (though Structured Streaming's real-time mode narrows the gap).

## Why It's Important

- **Exam:** Associate Section 1 (6%) is small but foundational; product-name confusion (DLT vs
  pipelines vs jobs, Repos vs Git folders, DABs vs bundles) costs points everywhere else.

## Pricing / Cost Model (summary)

Everything is billed in **DBUs** per second, at rates depending on the product (jobs, all-purpose,
SQL, serverless, pipelines edition/tier), plus cloud VM costs for classic compute. See
[`compute-options.md`](compute-options.md) and <https://www.databricks.com/product/pricing>.

## Hands-on Lab

Sign up for **Databricks Free Edition** (<https://www.databricks.com/learn/free-edition>), open
**Catalog Explorer**, browse `samples` and `system` catalogs, and identify: a catalog, a schema, a
table, a volume, and a function. Then open **Jobs & Pipelines** and **SQL Warehouses**. See
[`../../labs/README.md`](../../labs/README.md).

## Exam Tips

- Old names in answer options are not automatically wrong — but the exam uses **current** names.
  Map: DLT → Lakeflow Spark Declarative Pipelines; Workflows → Lakeflow Jobs; Repos → Git folders;
  DABs → Declarative Automation Bundles; APPLY CHANGES → AUTO CDC; Delta Sharing → OpenSharing.
- "ACID" → Delta Lake. "Governance/lineage/audit/fine-grained access" → Unity Catalog. "Fast
  vectorized execution" → Photon.

## Related Terms

[Architecture](architecture-control-and-compute-plane.md) · [Compute](compute-options.md) ·
[Workspace & notebooks](workspace-notebooks-and-volumes.md) · [Databricks SQL](databricks-sql.md) ·
[Lakehouse concept](../../00-foundations/03-warehouse-lake-lakehouse.md)
