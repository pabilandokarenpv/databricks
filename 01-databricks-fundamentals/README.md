# 01 — Databricks Fundamentals: the Databricks-Wide Knowledge Base

This folder is the **single source of truth per Databricks feature** — the equivalent of the AWS
repo's `services/` folder. A feature like Auto Loader or Unity Catalog privileges is tested on
**both** certifications; instead of repeating it in each cert folder, the cert domain docs link
here. Read [`00-foundations/`](../00-foundations/README.md) first.

Every doc follows [`CONTENT_TEMPLATE.md`](../CONTENT_TEMPLATE.md): Definition → Analogy → Purpose →
How it works (explained diagram) → Key concepts → Code → Use cases → When NOT to use → Why it
matters → Cost → Lab → Exam tips → Related terms.

## Map of the platform

```mermaid
flowchart TB
    subgraph Ingest["ingestion/"]
        AL[Auto Loader] --- CI[COPY INTO / read_files] --- LC[Lakeflow Connect]
    end
    subgraph Process["pipelines/ · streaming/ · spark/"]
        SDP[Declarative pipelines] --- CDC[AUTO CDC / SCD] --- DQ[Expectations]
        SS[Structured Streaming] --- DF[DataFrame & SQL] --- UDF[UDFs] --- PERF[Performance]
    end
    subgraph Store["delta-lake/ · modeling/"]
        DL[Delta core] --- LAY[Layout & optimization] --- CDF[CDF & UniForm] --- MED[Medallion & metric views]
    end
    subgraph Gov["unity-catalog/ · security/"]
        OM[Object model] --- PRIV[Privileges] --- ABAC[Masks, filters, ABAC] --- LIN[Lineage & tags] --- SHARE[Sharing, federation, clean rooms] --- PII[Privacy & GDPR]
    end
    subgraph Ops["orchestration/ · devops/ · observability/"]
        JOBS[Lakeflow Jobs] --- GIT[Git folders] --- DAB[Bundles] --- CLI[CLI/SDK/API] --- TEST[Testing & deps] --- SYS[System tables] --- MON[Monitoring & alerts]
    end
    PLAT["platform/: architecture · compute · workspace & volumes · Databricks SQL"] --> Ingest & Process & Store & Gov & Ops
```

## Contents

| Area | Doc | Associate sections | Professional sections |
|---|---|---|---|
| **Platform** | [Data Intelligence Platform & product names](platform/lakehouse-and-data-intelligence-platform.md) | 1.1 | all |
| | [Architecture: account, workspace, control & compute plane](platform/architecture-control-and-compute-plane.md) | 1.1, 1.2 | 1.10, 8.1 |
| | [Compute options, access modes, cost](platform/compute-options.md) | 1.2, 6.5 | 1.10, 5 |
| | [Workspace, notebooks, dbutils, secrets, volumes](platform/workspace-notebooks-and-volumes.md) | 2.1, 2.5 | 1.1 |
| | [Databricks SQL: warehouses, dashboards, alerts, query profile](platform/databricks-sql.md) | 1.2, 4.2 | 4.4, 5.5 |
| **Delta Lake** | [Delta core: log, ACID, time travel, schema, DML, MERGE, clones](delta-lake/delta-lake-core.md) | 1.1, 2, 3, 7.1 | 1.7, 5, 6.5 |
| | [Layout: partitioning, Z-order, liquid clustering, OPTIMIZE, VACUUM, DVs, PO, disk cache](delta-lake/table-layout-and-optimization.md) | 6.4 | 5.1–5.3, 5.6, 9.1 |
| | [Change Data Feed, UniForm, Iceberg](delta-lake/change-data-feed-and-uniform.md) | — | 2.1–2.2, 5.4, 9.1 |
| **Unity Catalog** | [Object model, managed vs external, locations](unity-catalog/object-model-and-securables.md) | 1.1, **7.1** | 5.1, 6, 7 |
| | [Privileges, GRANT/REVOKE/DENY, inheritance](unity-catalog/privileges-and-access-control.md) | **7.2** | 6.1, **7.2** |
| | [Row filters, column masks, ABAC, governed tags](unity-catalog/row-filters-column-masks-and-abac.md) | **7.3, 7.4** | **6.2**, 6.4 |
| | [Lineage, tags, comments, discovery](unity-catalog/lineage-tags-and-discovery.md) | 7 | **7.1**, 4.1 |
| | [OpenSharing, Lakehouse Federation, Clean Rooms](unity-catalog/sharing-federation-and-clean-rooms.md) | — | **2.4, 2.5** |
| **Spark** | [Spark architecture on Databricks](spark/spark-architecture.md) | 3.5, 6.3 | 5.5, 8.1 |
| | [DataFrame API & Spark SQL cookbook](spark/dataframe-api-and-spark-sql.md) | **3.1–3.4** | **3.1**, 1.11 |
| | [UDFs: SQL, UC, Python, pandas](spark/udfs-and-functions.md) | 7.3 | **1.3** |
| | [Performance tuning, Spark UI, query profile](spark/performance-tuning-and-spark-ui.md) | **3.5, 6.3**, 6.5 | **5.5, 8.1** |
| **Ingestion** | [Auto Loader](ingestion/auto-loader.md) | **2.3**, 2.6 | **1.4**, 2.1 |
| | [COPY INTO, read_files, uploads](ingestion/copy-into-and-file-ingestion.md) | 2.1, **2.2**, 2.6 | 2.1 |
| | [Lakeflow Connect, DB CDC, message buses, JDBC/REST](ingestion/lakeflow-connect.md) | **2.1, 2.4–2.7** | 2.1, **2.3** |
| **Pipelines** | [Lakeflow Spark Declarative Pipelines](pipelines/lakeflow-declarative-pipelines.md) | **3.6**, 4.2 | **1.4, 1.6, 1.8**, 4.3 |
| | [AUTO CDC & SCD Type 1/2](pipelines/auto-cdc-and-scd.md) | — | **1.7, 2.2** |
| | [Data quality expectations & quarantine](pipelines/data-quality-expectations.md) | **3.7** | **3.4** |
| **Streaming** | [Structured Streaming](streaming/structured-streaming.md) | 2.1 | **1.12**, 1.8, 2.1 |
| **Orchestration** | [Lakeflow Jobs](orchestration/lakeflow-jobs.md) | **4.1–4.4**, 6.1–6.2 | **1.5, 1.9, 8.2**, 4.5 |
| **DevOps** | [Git folders](devops/git-folders.md) | **5.1** | **8.4** |
| | [Declarative Automation Bundles](devops/declarative-automation-bundles.md) | **5.2, 5.3** | **1.1, 8.3** |
| | [CLI, SDK, REST API](devops/cli-sdk-rest-api.md) | **5.4** | 1.5, **4.2** |
| | [Testing & dependencies](devops/testing-and-dependencies.md) | 6.5 | **1.1, 1.2, 1.11** |
| **Observability** | [System tables](observability/system-tables.md) | 6.1 | **4.1**, 8.1 |
| | [Monitoring, alerts, event logs](observability/monitoring-alerts-and-event-logs.md) | **6.1, 6.2** | **4.2–4.5** |
| **Security** | [Data privacy, PII & GDPR](security/data-privacy-pii-and-compliance.md) | 7 | **6.3–6.5** |
| **Modeling** | [Medallion, gold objects, metric views](modeling/medallion-and-dimensional-modeling.md) | **3.6** | **9.1, 9.2** |
| **Advanced** | [VARIANT & AI functions](advanced/semi-structured-variant-and-ai-functions.md) | 2.7, 3.3 | **3.2, 3.3** |

**Bold** = primary home of that exam objective.

## Renamed products cheat sheet (memorize)

| Current name (exam) | Formerly |
|---|---|
| Lakeflow Spark Declarative Pipelines / Lakeflow pipelines | Delta Live Tables (DLT) |
| AUTO CDC (`create_auto_cdc_flow`) | APPLY CHANGES INTO (`apply_changes`) |
| Lakeflow Jobs | Databricks Workflows / Jobs |
| Git folders | Repos |
| Declarative Automation Bundles | Databricks Asset Bundles (DABs) |
| OpenSharing | Delta Sharing |
| Standard / Dedicated access mode | Shared / Single user access mode |
| Disk cache | Delta cache |
| Data quality monitoring | Lakehouse Monitoring |
| AI/BI dashboards; Genie Agents | Lakeview dashboards; Genie spaces |
| Unity Catalog volumes | DBFS mounts / FileStore |
