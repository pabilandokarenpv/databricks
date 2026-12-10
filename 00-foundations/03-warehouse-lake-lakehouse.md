# Data Warehouse vs Data Lake vs Lakehouse — and Open Table Formats

> **Appears in:** Foundation for [Associate](../certifications/data-engineer-associate/README.md) Section 1 (core components: architecture, Delta Lake, Unity Catalog) and [Professional](../certifications/data-engineer-professional/README.md) Sections 2 and 9 (Delta/Iceberg).

## Definition

- A **data warehouse** is a database built for analytics: data is loaded into proprietary,
  highly optimized storage with a fixed schema, and queried with SQL.
- A **data lake** is cheap object storage holding files of any type (CSV, JSON, Parquet, images)
  in their raw form, read by many engines, with no transactions.
- A **lakehouse** keeps data as open files in object storage (like a lake) but adds a
  **transaction log and governance layer** that gives warehouse-grade reliability, performance,
  and security — one copy of data serving BI, data engineering, streaming, ML, and AI.

## Plain-English Analogy

- **Warehouse** = a **high-end department store**: everything is unpacked, labeled, shelved, and
  priced — fast and pleasant to shop, but expensive, and only goods that fit the shelves get in.
- **Lake** = a **giant storage unit**: everything gets thrown in cheaply, in original boxes. Great
  capacity, but finding something, knowing what's current, or stopping two people from
  rearranging the same box at once is a mess — the infamous **data swamp**.
- **Lakehouse** = the storage unit **with an inventory system, a check-in/check-out desk, and
  security guards**. Boxes stay cheap and open, but every change is logged, nobody sees a
  half-moved box, and access is controlled.

## Purpose — the history in three steps

```mermaid
timeline
    title How analytics architecture evolved
    1990s-2000s : Data warehouses (Teradata, Oracle) : structured BI, expensive, proprietary
    2010s : Data lakes (Hadoop, S3 + Hive) : cheap, any data, ML-friendly : but no ACID, swamps
    2010s pattern : Two-tier "lake + warehouse" : copy data twice, stale, two security models
    2020s : Lakehouse (Delta Lake, Iceberg, Hudi) : ACID on open files, one copy, one governance
```

The two-tier pattern (raw data in a lake, a cleaned **copy** loaded into a warehouse for BI)
caused stale data, double storage cost, two security models, and ML teams working on different
data than BI. The lakehouse removes the second copy.

## How It Works

```mermaid
flowchart TB
    subgraph WH["Data warehouse"]
        direction TB
        W1[Proprietary storage + engine tightly coupled]
        W2[Structured only · SQL only]
    end
    subgraph DL["Data lake"]
        direction TB
        L1[(Object storage: CSV/JSON/Parquet/images)]
        L2[Many engines read files directly]
        L3[❌ no transactions ❌ no fine-grained governance]
    end
    subgraph LH["Lakehouse"]
        direction TB
        H1[(Object storage: open Parquet files)]
        H2[Open table format: Delta Lake / Iceberg<br/>transaction log · schema · history]
        H3[Unified governance: Unity Catalog<br/>permissions · lineage · audit]
        H4[Engines: SQL warehouses · Spark · streaming · ML · AI]
        H1 --> H2 --> H3 --> H4
    end
```

1. Data files stay in **your** cloud object storage in an **open** format (Parquet) — no lock-in;
   other engines can read them.
2. A **table format** (Delta Lake on Databricks; Iceberg also supported) keeps a **transaction
   log** listing exactly which files make up each version of the table. Readers consult the log,
   so they always see a consistent snapshot — never a half-written state.
3. A **catalog/governance layer** (Unity Catalog) maps table names to storage, enforces
   permissions down to rows and columns, and records lineage and audit logs.
4. Many **engines** (SQL for BI, Spark for ETL, streaming, ML training, AI agents) work on the
   **same single copy** of the data.

![Databricks lakehouse architecture on AWS — control plane and compute plane, with data in the customer's cloud storage](https://docs.databricks.com/aws/en/assets/images/architecture-c2c83d23e2f7870f30137e97aaadea0b.png)

*Source: [Databricks docs — High-level architecture](https://docs.databricks.com/aws/en/getting-started/high-level-architecture). Read it as: the Databricks **control plane** (web app, job scheduler, Unity Catalog services) runs in Databricks' account; the **compute plane** — either serverless (in Databricks' account) or classic (in your VPC) — does the processing; and your data lives in **your** object storage. Detailed in [`architecture-control-and-compute-plane.md`](../01-databricks-fundamentals/platform/architecture-control-and-compute-plane.md).*

## Key Concepts — what a table format adds over plain files

| Problem with plain Parquet folders | What a table format (Delta/Iceberg) adds |
|---|---|
| A job fails half-way → readers see partial output | **Atomic commits** — all-or-nothing |
| Two writers overwrite each other | **Concurrency control** (optimistic) |
| Someone writes a string into an int column | **Schema enforcement** |
| "What did this table look like last Tuesday?" | **Time travel** / version history |
| Updating one row means rewriting folders by hand | **UPDATE / DELETE / MERGE** |
| Listing millions of files to plan a query | **File list + statistics in metadata** → data skipping |
| Can't tell what changed | **Change Data Feed / row-level changes** |

### ACID in one minute

| Letter | Meaning | Lakehouse example |
|---|---|---|
| **A**tomicity | All of a write happens, or none | A failed `MERGE` leaves the table at the previous version |
| **C**onsistency | Data always obeys the rules | Schema enforcement and `CHECK` constraints reject bad writes |
| **I**solation | Concurrent operations don't see each other's partial work | Readers read a snapshot version while a writer commits a new one |
| **D**urability | Once committed, it stays | Commit is a file in durable object storage |

### Delta Lake vs Iceberg vs Hudi

| | Delta Lake | Apache Iceberg | Apache Hudi |
|---|---|---|---|
| Origin | Databricks (Linux Foundation) | Netflix (Apache) | Uber (Apache) |
| Metadata | `_delta_log/` JSON commits + Parquet checkpoints | Metadata JSON → manifest lists → manifests | Timeline in `.hoodie/` |
| Databricks support | Default, deepest integration | Managed & foreign Iceberg tables in Unity Catalog; **UniForm** lets Delta tables be read as Iceberg | Read via UniForm historically |
| Exam relevance | Core everywhere | Professional 2.1/2.2/9.1 (Delta **or** Iceberg targets) | Not tested |

## Use Cases — when each architecture fits

| Situation | Best fit |
|---|---|
| Small company, only SQL dashboards on structured data | Warehouse *or* a lakehouse SQL warehouse — either works |
| Petabytes of logs, images, ML training data, plus BI | **Lakehouse** |
| Must avoid vendor lock-in, multiple engines reading the same data | **Lakehouse with open format** |
| Archive of raw files nobody queries yet | Lake storage (it becomes bronze when you need it) |

## When NOT to use a lakehouse (alternatives)

- **Operational/transactional app database** (thousands of single-row updates per second for a
  web app) — use an OLTP database (Postgres, or Databricks **Lakebase**, a managed Postgres), not
  a Delta table.
- **Sub-millisecond key lookups** — use a key-value store or a serving layer.

## Why It's Important

- **Real world:** the lakehouse is the reason Databricks exists; every feature in this repo is
  part of making open files behave like a governed warehouse.
- **Exam:** Associate 1.1 explicitly tests "core components of the platform: architecture,
  Delta Lake, and Unity Catalog". Expect questions like "which component provides ACID
  transactions?" (Delta Lake) vs "which provides centralized access control and lineage?"
  (Unity Catalog).

## Hands-on Lab

Create a Delta table, run three `INSERT`s, then `DESCRIBE HISTORY` it and `SELECT ... VERSION AS
OF 1`. Then look at the files: `LIST` the table location (or inspect `DESCRIBE DETAIL`) and notice
the `_delta_log` folder of numbered JSON commits. Steps in
[`../labs/README.md`](../labs/README.md).

## Exam Tips

- "ACID transactions on cloud object storage" → **Delta Lake**.
- "Centralized governance, fine-grained access, lineage, audit across workspaces" → **Unity
  Catalog**.
- "Open format, avoid lock-in, other engines can read it" → Delta/Parquet (+ **UniForm** for
  Iceberg readers).
- "One copy of data for BI and ML" → lakehouse (vs two-tier lake + warehouse).

## Related Terms

[File formats](02-data-storage-and-file-formats.md) ·
[Delta Lake core](../01-databricks-fundamentals/delta-lake/delta-lake-core.md) ·
[Unity Catalog object model](../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md) ·
[Data Intelligence Platform](../01-databricks-fundamentals/platform/lakehouse-and-data-intelligence-platform.md)
