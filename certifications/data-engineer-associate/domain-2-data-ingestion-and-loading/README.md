# Section 2: Data Ingestion and Loading (21%)

The second-largest section (~9 questions). It asks: **"Given a source (files, database, SaaS app,
API, stream), its volume and frequency, and governance needs — which Databricks ingestion method
should land it in a Unity Catalog table, and how do you configure it?"**

## Why this section is shaped the way it is

Ingestion is where most pipeline cost and fragility comes from: re-reading data you already loaded,
silently losing records on schema drift, or hand-coding connectors you'll maintain forever.
Databricks offers a ladder from fully managed (Lakeflow Connect managed connectors) to code you
write (JDBC/REST in notebooks). Wrong answers usually: (a) re-read everything when only new data is
needed, (b) choose code where a managed connector exists, (c) mix up Auto Loader and COPY INTO
behaviours, or (d) mishandle schema evolution.

## Plain-English analogies

- **Auto Loader** = a mailroom clerk with a logbook — opens only new envelopes, never twice.
- **COPY INTO** = a receiving dock's stamped-delivery list — re-run it and nothing is unloaded twice.
- **Lakeflow Connect managed connector** = a courier subscription — you name pickup and drop-off; they
  handle routes, retries, and schedule.
- **JDBC/REST in a notebook** = driving your own van — full control, full responsibility.
- **Schema evolution** = adding a new column to the filing cabinet when forms gain a field;
  **rescued data** = the "couldn't file this" tray.

## Objective map

| Obj | Concept | Doc |
|---|---|---|
| 2.1 | Batch vs incremental vs streaming (concepts) | [`08-batch-streaming-and-cdc.md`](../../../00-foundations/08-batch-streaming-and-cdc.md) |
| 2.1 | Local file upload, volumes | [`workspace-notebooks-and-volumes.md`](../../../01-databricks-fundamentals/platform/workspace-notebooks-and-volumes.md) |
| 2.2 | COPY INTO | [`copy-into-and-file-ingestion.md`](../../../01-databricks-fundamentals/ingestion/copy-into-and-file-ingestion.md) |
| 2.3 | Auto Loader modes, schema evolution, availableNow | [`auto-loader.md`](../../../01-databricks-fundamentals/ingestion/auto-loader.md) |
| 2.4, 2.6, 2.7 | Lakeflow Connect managed/standard, choosing methods, semi-structured | [`lakeflow-connect.md`](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) |
| 2.5 | JDBC/ODBC/REST in notebooks + Jobs | [`lakeflow-connect.md`](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md#jdbc--odbc--rest-in-notebooks-associate-25) · [`lakeflow-jobs.md`](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) |
| 2.7 | Nested JSON, VARIANT, explode | [`semi-structured-variant-and-ai-functions.md`](../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) |

## 2.1 — Ingestion patterns

```mermaid
flowchart LR
    subgraph Pattern
        B["Batch (full)<br/>read everything"]
        I["Incremental batch<br/>new since bookmark,<br/>then stop (availableNow)"]
        S["Streaming<br/>continuous micro-batches"]
    end
    subgraph Sources
        L["Local file"] -->|Upload UI / volume| B
        F["Cloud files"] -->|Auto Loader / COPY INTO| I
        F -->|Auto Loader continuous| S
        DB[("Database")] -->|"Managed connector (CDC)"| I
        SA["SaaS"] -->|Managed connector| I
        K[["Kafka/Kinesis"]] -->|Structured Streaming| S
    end
```

Key idea: on Databricks, **incremental batch and streaming are the same engine** — Auto Loader with
`trigger(availableNow=True)` is "streaming code run as a scheduled batch". Exam phrase "Auto Loader
in batch mode" means this.

## 2.2 — COPY INTO

- SQL command, **idempotent**: tracks loaded files in the target table's metadata; re-runs skip them.
- `FORMAT_OPTIONS` for reader options; `COPY_OPTIONS ('mergeSchema'='true')` for evolution;
  `('force'='true')` to reload.
- Good for thousands of files, SQL-centric teams, scheduled SQL tasks.

```sql
COPY INTO main.bronze.sales FROM '/Volumes/main/raw/landing/sales/'
FILEFORMAT = CSV FORMAT_OPTIONS ('header'='true','inferSchema'='true')
COPY_OPTIONS ('mergeSchema'='true');
```

## 2.3 — Auto Loader (batch modes, schema enforcement & evolution)

| You need… | Setting |
|---|---|
| Discover files cheaply at small scale | Directory listing (default) |
| Millions of files / avoid listing | File notification (`cloudFiles.useNotifications`) or managed file events |
| Run on a schedule then stop | `trigger(availableNow=True)` |
| Infer & persist schema | `cloudFiles.schemaLocation` (outside pipelines) |
| Real types for JSON/CSV | `cloudFiles.inferColumnTypes=true` or `schemaHints` |
| New columns added automatically | `schemaEvolutionMode = addNewColumns` (fails once, evolves on restart) |
| Never fail, keep unexpected data | `rescue` → `_rescued_data` |
| Strict contract | `failOnNewColumns` |
| Ignore extra columns | `none` |
| Exactly-once progress | `checkpointLocation` |

```mermaid
sequenceDiagram
    participant Job as Scheduled job (availableNow)
    participant AL as Auto Loader
    participant T as bronze table
    Job->>AL: run 1: files a,b
    AL->>T: load a,b (schema v1 saved)
    Job->>AL: run 2: new file c has extra column 'coupon'
    AL-->>Job: fails: UnknownFieldException (addNewColumns) — schema v2 saved
    Job->>AL: automatic retry
    AL->>T: load c with 'coupon' column ✅ (sink needs mergeSchema)
```

## 2.4 / 2.6 — Lakeflow Connect and choosing a method

| Source / need | Pick | Why |
|---|---|---|
| Salesforce, Workday, ServiceNow, GA4 — no code, governed, incremental | **Managed connector** | Handles auth, pagination, incremental cursors, schema changes |
| SQL Server/MySQL/Postgres with updates & deletes | **Managed DB connector (CDC)** | Gateway reads change logs; applies to UC tables |
| Files arriving in S3/ADLS/GCS/volume | **Auto Loader** (standard connector) | Scales, exactly-once, schema evolution |
| SQL team, periodic small file batches | **COPY INTO** | Simple, idempotent SQL |
| Source only supported by a partner tool you already use | **Partner connector** (Fivetran etc. via Partner Connect) | Avoid custom code |
| Proprietary REST API | **Notebook + REST** → volume → Auto Loader, orchestrated by Jobs | No connector exists |
| Kafka/Kinesis events | **Structured Streaming** source | Message bus |
| Tiny reference CSV from laptop | **Upload UI** | One-off |

Decision factors named by the guide: **volume, frequency, data types, governance needs**.

## 2.5 — JDBC/ODBC/REST in notebooks

- JDBC read with `partitionColumn`, `lowerBound`, `upperBound`, `numPartitions` for parallelism;
  credentials via `dbutils.secrets.get`.
- REST: `requests` → write JSON to a **volume** (landing) → Auto Loader/COPY INTO to Delta; or create a
  DataFrame directly and `saveAsTable`.
- Orchestrate as job tasks (e.g., task 1 API extract → task 2 pipeline update).

## 2.7 — Semi-structured & unstructured

- JSON with nested structs/arrays: keep raw in bronze (STRUCT/ARRAY or VARIANT), flatten in silver
  using dot notation, `explode`, `from_json`, `:` path syntax.
- Managed connectors land nested SaaS objects as structured/VARIANT columns.
- Unstructured (PDF/images) → volumes; `binaryFile` reader; AI parsing.

## Worked scenarios

1. **Partner drops ~50k JSON files/day into S3; ingest only new ones, cheaply, every 30 minutes.** →
   Auto Loader with file notification/managed file events, `availableNow` in a job scheduled every
   30 minutes (or file-arrival trigger).
2. **Finance analysts (SQL-only) load ~20 CSVs nightly; re-runs must not duplicate.** → `COPY INTO`.
3. **New column `coupon_code` appears; pipeline must pick it up automatically.** → Auto Loader
   `addNewColumns` (expect one failure + restart; jobs retry) with sink `mergeSchema`.
4. **Data contract: unexpected columns must not be loaded, but don't lose them.** → `rescue` mode;
   monitor `_rescued_data`.
5. **Mirror a PostgreSQL orders table including deletes, near-real-time, minimal code.** → Lakeflow
   Connect managed PostgreSQL connector (logical replication).
6. **Ingest Salesforce Opportunities into UC with no code.** → Managed Salesforce connector.
7. **Daily FX rates from a REST API with no connector.** → Notebook task calling API (token from
   secrets) → volume/table; orchestrated by Lakeflow Jobs.
8. **Upload a 2 MB product-mapping CSV once.** → Upload UI → managed table.
9. **Reading a 300M-row table over JDBC takes hours on one connection.** → set `partitionColumn`,
   bounds, `numPartitions` (or use CDC connector for incremental).

## Common traps

| Trap | Reality |
|---|---|
| "COPY INTO reloads all files each run" | It skips already loaded files (unless `force`) |
| "Auto Loader needs streaming 24/7" | `availableNow` runs as scheduled batch |
| "addNewColumns never fails" | It **fails once**, updates schema, succeeds on restart |
| "Auto Loader infers JSON numbers as numbers" | Defaults to **strings** for JSON/CSV unless `inferColumnTypes`/hints |
| "Use JDBC full reload daily for a huge OLTP table" | Use CDC connector (incremental) |
| "Store files in DBFS root" | Use UC **volumes** |

## Must-know checklist

- [ ] Auto Loader vs COPY INTO: scale, tracking, schema handling
- [ ] Four schema evolution modes and their behaviour
- [ ] `availableNow` meaning
- [ ] Directory listing vs file notification
- [ ] When managed connector vs standard connector vs partner vs custom code
- [ ] JDBC parallel read options & secrets
- [ ] Flatten nested JSON (explode, dot, from_json, VARIANT)

Labs: [`labs.md`](labs.md) · Practice: [`../practice-questions/domain-2-questions.md`](../practice-questions/domain-2-questions.md)
