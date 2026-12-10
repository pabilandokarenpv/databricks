# COPY INTO, `read_files`, CTAS from Files, and Upload UI — Batch & Idempotent File Loading

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 2.1 (local files), 2.2 (COPY INTO to incrementally load from cloud storage into UC tables), 2.6 · [Professional](../../certifications/data-engineer-professional/README.md) Section 2.1 (formats)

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
    C->>T: load a, b; record them in table's load metadata
    J->>C: run (day 2)
    C->>P: list a, b, c
    C->>T: load only c (a, b already loaded)
    J->>C: re-run day 2 by mistake
    C->>T: nothing to load ✅ idempotent
```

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
