# COPY INTO, `read_files`, CTAS from Files, and Upload UI — Batch & Idempotent File Loading

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 2.1 (local files), 2.2 (COPY INTO to incrementally load from cloud storage into UC tables), 2.6 · [Professional](../../certifications/data-engineer-professional/README.md) Section 2.1 (formats)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **COPY INTO** | A SQL command that loads files from a location into a table, skipping files already loaded. | Simple, idempotent batch file loads (thousands of files) without streaming. |
| **Idempotent** | Safe to run more than once with the same result (no duplicates). | Retries and re-runs don't corrupt data. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **Parquet** | A columnar file format (stores data column by column, compressed). | Fast analytics — queries read only the columns they need. Delta tables are made of Parquet files. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Streaming table** | A Delta table fed by a stream; each run processes only new input rows. | Incremental ingestion (append-only or CDC) with exactly-once guarantees. |
| **Structured Streaming** | Spark's engine for processing data continuously as it arrives, treating a stream as an ever-growing table. | Low-latency and incremental processing with the same DataFrame/SQL code as batch. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Auto Loader** | Databricks' incremental file ingester (`cloudFiles` source): finds and loads only new files from cloud storage. | Ingesting landing-zone files reliably at any scale, with schema inference and evolution. |
| **Checkpoint** | A folder where a stream records which data it has processed and its state. | Lets a stream restart exactly where it stopped, without duplicates or gaps. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Lakeflow Connect** | Managed connectors that ingest from SaaS apps (Salesforce, Workday…) and databases (SQL Server, Postgres…). | No-code/low-code ingestion with incremental loads handled for you. |
<!-- terms:end -->

## Definition

- **`COPY INTO`** is a SQL command that loads files from a cloud/volume path into a Delta table,
  **skipping files it has already loaded** — so re-running it is safe (idempotent) and loads only
  new files.
- **`read_files`** is a SQL table-valued function that reads files (CSV, JSON, Parquet, Avro, ORC,
  XML, text, binary) with schema inference — usable in `SELECT`, CTAS, and (with `STREAM`) in
  streaming tables.
- **Upload data UI** creates a table (or volume file) from a local file.

## Plain-English Analogy

`COPY INTO` is a **receiving dock with a stamped-delivery list**: each delivery run, the dock checks
the list, unloads only crates not already stamped, and stamps them. Run it ten times — nothing
gets unloaded twice.

## How It Works

```mermaid
sequenceDiagram
    participant J as Scheduled job (SQL)
    participant C as COPY INTO
    participant T as Target Delta table
    participant P as /Volumes/.../landing/
    J->>C: run (day 1)
    C->>P: list files a.csv, b.csv
    C->>T: load a, b, record them in table load metadata
    J->>C: run (day 2)
    C->>P: list a, b, c
    C->>T: load only c (a, b already loaded)
    J->>C: re-run day 2 by mistake
    C->>T: nothing to load ✅ idempotent
```

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Layers of the ingestion/ETL stack — from fully managed to fully custom

![ETL stack diagram](https://docs.databricks.com/aws/en/assets/images/etl-stack-2654dc0593041b5291eb7434683080c6.png)

*Source: [Databricks docs — ingestion](https://docs.databricks.com/aws/en/ingestion/)*

**How to read it, step by step**

1. **Top (most managed):** Lakeflow Connect managed connectors — point-and-click, Databricks runs it.
2. **Middle:** declarative pipelines (Lakeflow Spark Declarative Pipelines) with Auto Loader / streaming tables — you write the *what*, the engine handles the *how*.
3. **Bottom (most control):** Structured Streaming and Spark code in jobs — you manage checkpoints, retries, scaling.

**What it means for you:** Pick the highest layer that does the job: less code, fewer failure modes, less ops. Drop down a layer only for custom logic the higher one cannot express.

**Exam angle:** Associate §2 / Professional §2: *"minimal operational overhead"* points up the stack; *"custom sink / foreachBatch / fine control"* points down.

### Figure 2 — Where volumes sit in Unity Catalog

![Unity Catalog object model diagram, focused on volume](https://docs.databricks.com/aws/en/assets/images/object-model-volume-d472dba24dca8002ff629cde896d4753.png)

*Source: [Databricks docs — volumes](https://docs.databricks.com/aws/en/volumes/)*

**How to read it, step by step**

1. Top: **metastore** → **catalog** → **schema** (the same three-level namespace as tables).
2. Inside a schema, a **volume** sits next to tables, views, functions and models.
3. A volume governs **files** (CSV, JSON, images, PDFs, wheels) rather than rows; its path is `/Volumes/<catalog>/<schema>/<volume>/...`.
4. Volumes are *managed* (storage handled by Unity Catalog) or *external* (pointing at an external location you control).

**What it means for you:** Volumes replace DBFS mounts: file access gets the same GRANT-based permissions and auditing as tables. Auto Loader and COPY INTO commonly read landing files from a volume.

**Exam angle:** Associate §1/§2/§7: non-tabular files → **volume**; privileges are `READ VOLUME` / `WRITE VOLUME`; path format `/Volumes/c/s/v/`.

### Figure 3 — Storage credentials → external locations → cloud storage paths

![Relationship between storage credentials, external locations, and cloud storage](https://docs.databricks.com/aws/en/assets/images/external-locations-overview-b859ea8737cef28752918431fd816730.png)

*Source: [Databricks docs — connect/unity-catalog/cloud-storage](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/)*

**How to read it, step by step**

1. A **storage credential** wraps an AWS **IAM role** that is allowed to read/write certain S3 buckets.
2. An **external location** = *one S3 path* + *one storage credential*. Several external locations can reuse the same credential.
3. Users never see the IAM role; they are granted privileges on the external location (`READ FILES`, `WRITE FILES`, `CREATE EXTERNAL TABLE`, `CREATE EXTERNAL VOLUME`).
4. External tables and external volumes must live under a path covered by an external location.

**What it means for you:** This two-object design separates *who can authenticate to AWS* (admins manage credentials) from *who can use which folder* (GRANTs on external locations).

**Exam angle:** Associate §7 / Professional §6–7: to create an external table on `s3://bucket/path` you need an **external location** covering that path and `CREATE EXTERNAL TABLE` on it.
<!-- visuals:end -->

## Code You Should Recognize

```sql
-- Target can be created empty; schema evolves from the files with mergeSchema
CREATE TABLE IF NOT EXISTS main.bronze.sales;

COPY INTO main.bronze.sales
FROM '/Volumes/main/raw/landing/sales/'
FILEFORMAT = CSV
PATTERN = '*.csv'
FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true', 'mergeSchema' = 'true')
COPY_OPTIONS ('mergeSchema' = 'true');

-- Transform during load
COPY INTO main.bronze.events
FROM (SELECT *, _metadata.file_path AS src, current_timestamp() AS ingested_at
      FROM '/Volumes/main/raw/landing/events/')
FILEFORMAT = JSON;

-- Reload everything regardless of history (e.g., after truncation)
COPY INTO main.bronze.sales FROM '...' FILEFORMAT = CSV COPY_OPTIONS ('force' = 'true');
```

| Option | Meaning |
|---|---|
| `FILEFORMAT` | CSV, JSON, AVRO, ORC, PARQUET, TEXT, BINARYFILE, XML |
| `PATTERN` / `FILES` | Glob filter / explicit file list |
| `FORMAT_OPTIONS` | Reader options (`header`, `sep`, `inferSchema`, `multiLine`, `mergeSchema`) |
| `COPY_OPTIONS ('mergeSchema'='true')` | Evolve table schema with new columns |
| `COPY_OPTIONS ('force'='true')` | Disable idempotency — reload already-loaded files |
| `VALIDATE n ROWS` / `VALIDATE ALL` | Dry-run parse check without loading |

### `read_files` and querying files directly

```sql
SELECT * FROM read_files('/Volumes/main/raw/landing/sales/',
                         format => 'csv', header => true, schemaHints => 'amount DOUBLE');

CREATE OR REPLACE TABLE main.bronze.sales_snapshot AS
SELECT * FROM read_files('/Volumes/main/raw/landing/sales/', format => 'csv', header => true);

-- path-based shorthand (no options)
SELECT * FROM parquet.`/Volumes/main/raw/landing/p/`;
SELECT * FROM json.`/Volumes/main/raw/landing/events/`;
SELECT * FROM text.`/Volumes/main/raw/logs/`;
SELECT * FROM binaryFile.`/Volumes/main/raw/pdfs/`;      -- path, modificationTime, length, content
```

Note CTAS from files re-reads **everything** each time (full refresh) — fine for snapshots, not for
growing directories.

### Upload data (Associate 2.1 — local files)

**New → Add data → Upload files**: drag a CSV/TSV/JSON/Avro/Parquet/text file → preview →
choose catalog/schema/table name → creates a **managed Delta table**. Or upload to a **volume** for
later processing. Size limits apply (meant for small reference files: lookup tables, mappings).

## COPY INTO vs Auto Loader — choose (Associate 2.6)

```mermaid
flowchart TD
    A["Files in cloud storage/volume"] --> B{"Thousands of files or fewer,<br/>SQL-only team, simple schedule?"}
    B -->|yes| C["COPY INTO"]
    B -->|"millions of files / continuous /<br/>schema drift / pipelines"| D["Auto Loader"]
    A --> E{"One-time snapshot<br/>or exploration?"}
    E -->|yes| F["read_files / CTAS / upload UI"]
```

| | COPY INTO | Auto Loader |
|---|---|---|
| Language | SQL | Python/SQL (via streaming tables / `read_files` STREAM) |
| File tracking | In target table's metadata | In stream checkpoint |
| Scale | Thousands of files | Millions (notification/file events) |
| Schema drift | `mergeSchema` | Full evolution modes + rescued data |
| Run model | Batch command | Stream (continuous or availableNow) |

## Use Cases

- Finance team's SQL-only nightly load of ~200 CSVs → `COPY INTO` from a SQL task.
- One-off import of a 5 MB mapping file → Upload UI.
- Ad-hoc exploration of a partner's Parquet export → `read_files`.

## When NOT to use

- Very high file counts or continuous arrival → Auto Loader.
- Database/SaaS sources → Lakeflow Connect.

## Why It's Important

- **Exam:** Associate 2.2 explicitly; idempotency and `force` option are common traps.

## Hands-on Lab

Run `COPY INTO` twice on the same folder (second run loads 0 rows), add a file, run again (loads 1),
then use `VALIDATE 10 ROWS`. See
[Associate Domain 2 labs](../../certifications/data-engineer-associate/domain-2-data-ingestion-and-loading/labs.md).

## Exam Tips

- `COPY INTO` is **idempotent** — re-running skips loaded files; `force = true` reloads.
- New columns → `mergeSchema` in `COPY_OPTIONS`.
- CTAS over a directory = full re-read every time; not incremental.

## Related Terms

[Auto Loader](auto-loader.md) · [Lakeflow Connect](lakeflow-connect.md) · [Volumes](../platform/workspace-notebooks-and-volumes.md)
