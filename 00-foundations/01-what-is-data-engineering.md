# What Is Data Engineering? — The Job, the Pipeline, and the Vocabulary

> **Appears in:** Foundation for both [Associate](../certifications/data-engineer-associate/README.md) and [Professional](../certifications/data-engineer-professional/README.md) — every exam question assumes this vocabulary.

## Definition

**Data engineering** is the work of moving data from where it is produced (apps, databases,
devices, SaaS tools, files) to where it is useful (reports, dashboards, ML models, AI agents,
other applications) — reliably, on time, at scale, securely, and in a shape people can trust.
A **data engineer** builds and runs the **pipelines** that do this moving and reshaping.

## Plain-English Analogy

Think of a city's **water system**. Rain falls everywhere (data is produced everywhere). A water
utility collects it from reservoirs and rivers (**ingestion**), filters and treats it in stages —
remove rocks, remove sediment, disinfect (**transformation / cleaning**), stores it in tanks
(**storage**), and pipes it to homes on demand (**serving**). Meters track usage (**monitoring**),
inspectors test quality (**data quality**), and only authorised workers can open the valves
(**governance / security**). Nobody drinks from the river directly — and nobody should run a
CEO dashboard on raw, unfiltered application logs either.

## Purpose — why this job exists

Every company now produces far more data than any person can read, in many incompatible
formats, spread across dozens of systems. Analysts, data scientists, and AI applications all need
that data **combined, cleaned, de-duplicated, historically tracked, and governed** before it is
useful. Doing that by hand (exporting CSVs, pasting into spreadsheets) does not scale, is not
repeatable, and is not auditable. Data engineering turns that one-off manual effort into
**automated, tested, monitored software**.

## How It Works — the data lifecycle

```mermaid
flowchart LR
    subgraph Sources["1. Sources"]
        A1[(OLTP databases<br/>MySQL, Postgres, SQL Server)]
        A2[SaaS apps<br/>Salesforce, Workday]
        A3[Event streams<br/>Kafka, Kinesis]
        A4[Files<br/>CSV, JSON, Parquet]
    end
    subgraph Ingest["2. Ingestion"]
        B[Batch / incremental / streaming<br/>connectors, file loaders]
    end
    subgraph Store["3. Storage"]
        C[(Object storage<br/>open table format)]
    end
    subgraph Transform["4. Transformation"]
        D[Clean → conform → aggregate<br/>SQL / Python / Spark]
    end
    subgraph Serve["5. Serving"]
        E1[BI dashboards]
        E2[ML / AI]
        E3[Apps / APIs / sharing]
    end
    Sources --> Ingest --> Store --> Transform --> Serve
    G[Orchestration · Monitoring · Governance · CI/CD · Security] -.-> Ingest
    G -.-> Transform
    G -.-> Serve
```

Walking through it:

1. **Sources** — data is born in operational systems: a checkout service writes an order row
   into Postgres, a mobile app emits click events to Kafka, HR lives in Workday, a partner drops
   CSV files in a bucket every night. Each source has its own format, schema, and rate.
2. **Ingestion** — getting the data out of the source and into your platform. Three patterns:
   **batch** (copy everything or a slice on a schedule), **incremental** (copy only what is new
   or changed since last time), and **streaming** (process each record continuously within
   seconds). Choosing the right pattern for the right source is *the* core Associate-exam skill
   (see [`08-batch-streaming-and-cdc.md`](08-batch-streaming-and-cdc.md)).
3. **Storage** — data lands in cheap, durable **object storage** (S3, ADLS, GCS), stored in
   **columnar files** (Parquet) wrapped by an **open table format** (Delta Lake / Iceberg) that
   adds database features like transactions and history. See
   [`02-data-storage-and-file-formats.md`](02-data-storage-and-file-formats.md) and
   [`03-warehouse-lake-lakehouse.md`](03-warehouse-lake-lakehouse.md).
4. **Transformation** — raw data is cleaned (fix types, handle nulls, de-duplicate), conformed
   (join customers from three systems into one customer record), and aggregated (daily revenue
   per region). Usually done in layers — on Databricks, the **medallion architecture** (bronze →
   silver → gold).
5. **Serving** — the finished data is consumed: dashboards, ML feature tables, AI agents,
   reverse-ETL back into apps, or shared with partners.
6. **The cross-cutting concerns** (the dotted line) are what separate a hobby script from
   production engineering: **orchestration** (run things in the right order on the right
   trigger), **monitoring/alerting**, **governance and security** (who can see what, lineage,
   PII), **testing and CI/CD** (code goes through review and automated deployment), and **cost
   control**.

## Key Concepts / Vocabulary

| Term | Plain meaning |
|---|---|
| **Pipeline** | An automated sequence of steps that moves/reshapes data from A to B. |
| **ETL** (Extract → Transform → Load) | Transform *before* loading into the target. Classic warehouse pattern when storage/compute in the warehouse was expensive. |
| **ELT** (Extract → Load → Transform) | Load raw data first, transform *inside* the platform. The lakehouse default — raw data is kept, so you can re-transform later. |
| **Batch** | Process a bounded chunk of data (yesterday's orders) at once, on a schedule. |
| **Streaming** | Process an unbounded, never-ending flow of records continuously. |
| **Incremental processing** | Process only new/changed data since the last run, instead of everything. The single biggest cost lever in data engineering. |
| **Idempotent** | Running the same job twice produces the same result as running it once (no duplicates). Required for safe retries. |
| **Schema** | The column names and data types of a dataset. |
| **Schema drift / evolution** | The source adds/renames/changes columns over time; the pipeline must detect and handle it. |
| **Data lineage** | The record of where each dataset came from and what consumed it. |
| **SLA / freshness** | How old the data is allowed to be when someone reads it ("dashboard updated by 7am", "under 5 minutes"). |
| **Backfill** | Re-processing historical data (e.g., after a bug fix or a new column). |
| **Orchestration** | Scheduling and ordering tasks with dependencies, retries, and alerts. |
| **Upstream / downstream** | Upstream = sources and earlier steps feeding you; downstream = consumers depending on you. |
| **OLTP vs OLAP** | Online *Transaction* Processing (many tiny reads/writes — an app database) vs Online *Analytical* Processing (few huge scans/aggregations — a warehouse). Different storage layouts suit each. |

### ETL vs ELT — side by side

```mermaid
flowchart TB
    subgraph ETL["ETL (traditional warehouse)"]
        direction LR
        S1[Source] --> T1[Transform on a<br/>separate ETL server] --> W1[(Warehouse<br/>only clean data)]
    end
    subgraph ELT["ELT (lakehouse)"]
        direction LR
        S2[Source] --> L2[(Raw / bronze<br/>kept forever)] --> T2[Transform inside<br/>the platform] --> W2[(Silver / Gold)]
    end
```

In ETL, if the transformation had a bug, the raw data may already be gone — you must re-extract
from the source (which may not keep history). In ELT, the raw copy is retained in cheap storage,
so you fix the logic and **replay**. That replay-ability is a big reason the lakehouse and the
medallion architecture keep a **bronze** layer.

## The roles around a data engineer

| Role | What they need from you |
|---|---|
| **Data analyst** | Clean, well-named, documented gold tables; fast SQL; dashboards that refresh on time. |
| **Data scientist / ML engineer** | Feature tables with full history, point-in-time correctness, reproducibility. |
| **Analytics engineer** | Reliable silver tables to model on top of. |
| **Platform/infra engineer** | Pipelines that don't waste compute, are deployed via CI/CD, and are observable. |
| **Security / compliance** | PII masked, access least-privileged, deletions honoured (GDPR), everything auditable. |
| **AI application developer** | Governed, fresh data and documents to ground agents and RAG systems. |

## Use Cases — what data engineers actually build

1. **Nightly sales reporting** — ingest yesterday's orders from Postgres, join to products and
   stores, write a gold "daily revenue by region" table that a dashboard reads at 7am.
2. **Real-time fraud signals** — stream card transactions from Kafka, compute per-card rolling
   counts in 5-minute windows, flag anomalies within seconds.
3. **Customer 360** — merge customer records from CRM, billing, and support into one
   de-duplicated profile with full change history (an SCD Type 2 dimension).
4. **IoT telemetry** — land millions of JSON sensor readings per hour, explode nested arrays,
   aggregate per device per minute.
5. **Regulatory reporting / GDPR** — guarantee a deleted customer disappears from every table and
   every file within 30 days, with proof.
6. **Data sharing with partners** — publish a governed, live dataset to a supplier without
   copying files around.

## When NOT to build a pipeline (alternatives)

- **A one-off question** — just query the source (or a federated connection) directly; don't
  build a nightly job for something asked once.
- **Tiny data that fits in one spreadsheet** — distributed engines add overhead; a SQL view may be
  all you need.
- **Data you're not allowed to copy** — use federation or sharing rather than duplicating
  regulated data into a new system.

## Why It's Important

- **Real world:** every downstream use — finance reports, ML models, AI agents — is only as
  trustworthy as the pipeline feeding it. "Garbage in, garbage out" is a data-engineering problem.
- **Exam:** Both Databricks DE exams are scenario questions phrased in this vocabulary
  ("incremental", "idempotent", "freshness", "schema evolution", "upstream task"). If a word in
  this table is fuzzy for you, the question becomes a guess.

## Hands-on Lab (no Databricks needed yet)

Sketch, on paper, a pipeline for something you use daily (e.g., your bank app's spending
summary): list the sources, the ingestion pattern for each (batch/incremental/streaming), the
transformations, and the final consumers. Then mark which steps must be idempotent and why. You
will redo this exact exercise in Databricks terms after reading
[`../01-databricks-fundamentals/`](../01-databricks-fundamentals/README.md).

## Exam Tips

- "Process only new files/records since the last run" → **incremental** (Auto Loader,
  `COPY INTO`, streaming tables, Change Data Feed).
- "Re-run the job safely after a failure without creating duplicates" → **idempotency**
  (checkpoints, `MERGE`, `COPY INTO`'s file tracking).
- "Keep the raw data so logic can be fixed and replayed" → the **bronze** layer / ELT.
- Both exams favour the **managed, declarative, least-operational-overhead** answer when two
  options technically work.

## Related Terms

[Medallion architecture](../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) ·
[Batch vs streaming vs CDC](08-batch-streaming-and-cdc.md) ·
[Lakehouse](03-warehouse-lake-lakehouse.md) ·
[Lakeflow Jobs](../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) ·
[Glossary](../glossary/README.md)
