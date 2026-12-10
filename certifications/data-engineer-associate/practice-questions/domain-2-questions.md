# Associate — Section 2: Data Ingestion and Loading — Practice Questions (9)

Covers [Section 2 (21%)](../domain-2-data-ingestion-and-loading/README.md). Each question is followed immediately by the correct answer, why it's right, and why every other option is wrong. Work them right after studying the section; a miss means re-read the linked doc.

---

## Question 1

*(Section 2: Data Ingestion and Loading (21%))*

A logistics company receives roughly 80,000 small JSON files per day in an S3 bucket from thousands of trucks. They must ingest only new files into a bronze Delta table every 15 minutes, exactly once, and the directory already holds 40 million historical files. Which approach is most appropriate?

A) Auto Loader using file notification mode (or managed file events) with `trigger(availableNow=True)` in a job scheduled every 15 minutes
B) `COPY INTO` in a SQL task scheduled every 15 minutes
C) A CTAS statement over the bucket path every 15 minutes
D) `spark.read.json()` on the bucket every 15 minutes followed by `dropDuplicates()`

**Correct Answer: A**

**Why correct:** Auto Loader tracks processed files in its checkpoint for exactly-once ingestion, and notification/file-event mode avoids repeatedly listing a directory with tens of millions of files; `availableNow` processes what's new and stops, fitting a 15-minute schedule.

**Why the others are wrong:**
- **B** — `COPY INTO` is idempotent but designed for thousands of files; at tens of millions it must list the path each run and scales poorly.
- **C** — CTAS re-reads the entire directory each run and replaces the table — not incremental.
- **D** — Re-reading all files every run is expensive and `dropDuplicates` doesn't provide file-level exactly-once tracking.

Reference: [auto-loader.md](../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 2

*(Section 2: Data Ingestion and Loading (21%))*

A finance team that only writes SQL loads about 30 CSV files that land nightly in a Unity Catalog volume. Occasionally the job is re-run by mistake, and they've been getting duplicate rows. Which command should they use to load the files so re-runs never duplicate data?

A) `COPY INTO main.fin.gl ... COPY_OPTIONS ('force' = 'true')`
B) `COPY INTO main.fin.gl FROM '/Volumes/main/fin/landing/' FILEFORMAT = CSV FORMAT_OPTIONS ('header'='true')`
C) `CREATE OR REPLACE TABLE main.fin.gl AS SELECT * FROM read_files('/Volumes/main/fin/landing/', format => 'csv')`
D) `INSERT INTO main.fin.gl SELECT * FROM read_files('/Volumes/main/fin/landing/', format => 'csv')`

**Correct Answer: B**

**Why correct:** `COPY INTO` records which files it has loaded into the target table and skips them on subsequent runs, so accidental re-runs load nothing new.

**Why the others are wrong:**
- **A** — `force = true` disables COPY INTO's idempotency and reloads already-loaded files — exactly the duplicate problem.
- **C** — CTAS replaces the table with a full re-read each time — no duplicates, but it is not incremental and reprocesses everything nightly.
- **D** — `INSERT ... SELECT` from the folder appends every file again on each run, producing duplicates.

Reference: [copy-into-and-file-ingestion.md](../../../01-databricks-fundamentals/ingestion/copy-into-and-file-ingestion.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 3

*(Section 2: Data Ingestion and Loading (21%))*

An Auto Loader stream uses `cloudFiles.schemaEvolutionMode = 'addNewColumns'`. A new file arrives containing an extra column `loyalty_tier`. What happens?

A) The stream fails with an unknown-field error, the new schema is recorded in the schema location, and after a restart the column is included
B) The value is written to the `_rescued_data` column and the stream keeps running without schema changes
C) The column is silently ignored and the stream keeps running
D) The stream stops permanently until an engineer edits the schema manually

**Correct Answer: A**

**Why correct:** In `addNewColumns` mode Auto Loader deliberately fails the stream when it detects a new column, persists the evolved schema at `schemaLocation`, and on restart (e.g., automatic job retry) processes data with the new column.

**Why the others are wrong:**
- **B** — Capturing unexpected columns in `_rescued_data` without evolving is the `rescue` mode behaviour.
- **C** — Ignoring new columns is the `none` mode behaviour.
- **D** — Requiring a manual schema update is `failOnNewColumns`, not `addNewColumns`.

Reference: [auto-loader.md](../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 4

*(Section 2: Data Ingestion and Loading (21%))*

A data contract says the bronze `payments` table must keep exactly the agreed columns, but the team must not lose any unexpected fields that providers occasionally send, and ingestion must never stop because of them. How should Auto Loader be configured?

A) Provide an explicit schema and set `cloudFiles.schemaEvolutionMode` to `none` without a rescued data column
B) Set `cloudFiles.schemaEvolutionMode` to `rescue` so unexpected fields land in `_rescued_data`
C) Set `cloudFiles.schemaEvolutionMode` to `failOnNewColumns`
D) Set `cloudFiles.schemaEvolutionMode` to `addNewColumns`

**Correct Answer: B**

**Why correct:** `rescue` never evolves the schema and never fails on new columns; instead it puts the unexpected data into the rescued data column, so nothing is lost and the contract's columns stay fixed.

**Why the others are wrong:**
- **A** — With `none` and no rescued column, unexpected fields are dropped — data is lost.
- **C** — `failOnNewColumns` stops ingestion when a new column appears.
- **D** — `addNewColumns` changes the table schema (and fails once), violating the fixed-column contract.

Reference: [auto-loader.md](../../../01-databricks-fundamentals/ingestion/auto-loader.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 5

*(Section 2: Data Ingestion and Loading (21%))*

A retailer wants Salesforce Accounts and Opportunities ingested into Unity Catalog every hour. They have no engineers to maintain API pagination, OAuth token refresh, or schema changes. Which option fits best?

A) A Lakeflow Connect managed Salesforce connector writing to UC streaming tables on an hourly schedule
B) Lakehouse Federation to query Salesforce live from dashboards
C) Exporting CSVs from Salesforce and loading them with COPY INTO
D) A notebook using the `requests` library against the Salesforce REST API, scheduled hourly

**Correct Answer: A**

**Why correct:** Managed connectors handle authentication, incremental reads, pagination, retries, and schema evolution with no custom code, and land governed UC tables — the least-maintenance option.

**Why the others are wrong:**
- **B** — Federation queries supported databases in place; it isn't a SaaS ingestion mechanism, and live queries would hit Salesforce on every dashboard load.
- **C** — Manual CSV exports add a human step and lose incremental/automated behaviour.
- **D** — Custom API code is exactly the maintenance burden the team wants to avoid.

Reference: [lakeflow-connect.md](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 6

*(Section 2: Data Ingestion and Loading (21%))*

A notebook reads a 400-million-row `invoices` table from PostgreSQL over JDBC. The read takes hours and the Spark UI shows a single task doing all the work. What change will parallelize the read?

A) Switch the table name option from `dbtable` to `query`
B) Increase `spark.sql.shuffle.partitions` to 2000
C) Call `repartition(64)` immediately after `.load()`
D) Specify `partitionColumn`, `lowerBound`, `upperBound`, and `numPartitions` on the JDBC reader

**Correct Answer: D**

**Why correct:** Without partitioning options, Spark opens one JDBC connection and reads the whole table in one task. Providing a numeric partition column with bounds and a partition count makes Spark issue parallel range queries.

**Why the others are wrong:**
- **A** — `query` vs `dbtable` changes what is read, not how many parallel connections are used.
- **B** — Shuffle partitions affect post-shuffle stages, not the number of JDBC connections used to read.
- **C** — Repartitioning happens after the single-task read has already completed, so it doesn't speed up extraction.

Reference: [lakeflow-connect.md](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 7

*(Section 2: Data Ingestion and Loading (21%))*

An exchange-rate provider exposes only a REST API with a bearer token; no connector exists. The data must land in a UC table daily and be governed and auditable. What is the recommended pattern?

A) Ask analysts to download the JSON daily and upload it through the UI
B) A notebook task that reads the token with `dbutils.secrets.get`, calls the API, writes JSON to a UC volume, followed by a task that ingests it into a Delta table, orchestrated by Lakeflow Jobs
C) Create a Lakehouse Federation connection to the REST API
D) Hard-code the token in the notebook and write the JSON directly to the DBFS root

**Correct Answer: B**

**Why correct:** When no connector exists, a notebook can call the API using secrets for credentials, land raw files in a governed volume, and load them incrementally into a table — with both steps scheduled and monitored as job tasks.

**Why the others are wrong:**
- **A** — Manual uploads aren't automated, reliable, or repeatable.
- **C** — Federation connects to databases and catalogs, not arbitrary REST APIs.
- **D** — Hard-coded secrets leak through notebooks/Git, and the DBFS root is a legacy, ungoverned location.

Reference: [lakeflow-connect.md](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 8

*(Section 2: Data Ingestion and Loading (21%))*

A bronze table `events` has a column `payload` of type STRUCT containing an array field `items` (array of structs with `sku` and `qty`). Analysts need one row per item in silver, and orders whose `items` array is empty must still appear with null item fields. Which expression should be used?

A) `df.select('order_id', F.explode('payload.items').alias('item'))`
B) `df.select('order_id', F.col('payload.items')[0].alias('item'))`
C) `df.select('order_id', F.flatten('payload.items'))`
D) `df.select('order_id', F.explode_outer('payload.items').alias('item'))`

**Correct Answer: D**

**Why correct:** `explode_outer` produces one row per array element and keeps the parent row (with null) when the array is empty or null.

**Why the others are wrong:**
- **A** — `explode` drops rows whose array is empty or null, so those orders would disappear.
- **B** — Indexing `[0]` returns only the first item, not one row per item.
- **C** — `flatten` turns an array of arrays into one array; it doesn't create a row per element.

Reference: [semi-structured-variant-and-ai-functions.md](../../../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

## Question 9

*(Section 2: Data Ingestion and Loading (21%))*

A marketing team needs website click events available within seconds for a real-time campaign monitor, while a separate finance report only needs yesterday's orders by 7 AM. Which pairing of ingestion patterns is most appropriate?

A) Continuous streaming for both workloads
B) Full batch reload of both every hour
C) Streaming (continuous micro-batches) for clicks; scheduled incremental batch for orders
D) Scheduled incremental batch for clicks; streaming for orders

**Correct Answer: C**

**Why correct:** Seconds-level freshness requires continuous streaming; a daily report only needs incremental batch on a schedule, which avoids paying for always-on compute.

**Why the others are wrong:**
- **A** — Continuous streaming for a once-a-day report wastes always-on compute.
- **B** — Hourly full reloads miss the seconds-level requirement and re-read all data needlessly.
- **D** — This reverses the latency needs of the two workloads.

Reference: [08-batch-streaming-and-cdc.md](../../../00-foundations/08-batch-streaming-and-cdc.md) · [Section 2 guide](../domain-2-data-ingestion-and-loading/README.md)

---

<!-- visuals:start -->
---

## Visual review — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Reference flow — batch ingestion and ETL

![Batch ETL reference architecture on Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-batch-e6006665ff04c22ec9c4a4248da33805.png)

*Source: [Databricks docs — lakehouse-architecture/reference#batch-ingestion-and-etl](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#batch-ingestion-and-etl)*

**How to read it, step by step**

1. **Source adapters** (AWS tools, partner tools, or app exports) copy files into **cloud object storage** (an S3 bucket / Unity Catalog volume). This is the *landing zone*.
2. **Auto Loader** watches that location and ingests **only new files** each run (it remembers which files it has already processed in a *checkpoint*).
3. **Lakeflow Spark Declarative Pipelines** transform the data through the medallion layers — bronze (raw copy) → silver (cleaned, de-duplicated, joined) → gold (business aggregates) — with **expectations** (data-quality rules) on the way.
4. **Lakeflow Jobs** schedules and orchestrates the whole thing (run every hour, retry on failure, alert on error).
5. **Unity Catalog** governs every table produced; results are served to Databricks SQL, dashboards, or ML.

**What it means for you:** This is the default "files arrive → clean tables come out" design that most exam scenarios describe. Each product has one job: Auto Loader = *find new files*, Pipelines = *transform declaratively*, Jobs = *when and in what order*.

**Exam angle:** Associate §2.1–2.3, §3, §4: match each verb in the question to the box — *incrementally ingest new files* → Auto Loader; *declarative transformations with quality checks* → Pipelines; *schedule / dependencies / retries* → Lakeflow Jobs.

### Figure 2 — Layers of the ingestion/ETL stack — from fully managed to fully custom

![ETL stack diagram](https://docs.databricks.com/aws/en/assets/images/etl-stack-2654dc0593041b5291eb7434683080c6.png)

*Source: [Databricks docs — ingestion](https://docs.databricks.com/aws/en/ingestion/)*

**How to read it, step by step**

1. **Top (most managed):** Lakeflow Connect managed connectors — point-and-click, Databricks runs it.
2. **Middle:** declarative pipelines (Lakeflow Spark Declarative Pipelines) with Auto Loader / streaming tables — you write the *what*, the engine handles the *how*.
3. **Bottom (most control):** Structured Streaming and Spark code in jobs — you manage checkpoints, retries, scaling.

**What it means for you:** Pick the highest layer that does the job: less code, fewer failure modes, less ops. Drop down a layer only for custom logic the higher one cannot express.

**Exam angle:** Associate §2 / Professional §2: *"minimal operational overhead"* points up the stack; *"custom sink / foreachBatch / fine control"* points down.
<!-- visuals:end -->

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **Cloud object storage** | Cheap, unlimited file storage in the cloud (Amazon S3 on AWS). | Where all your table data physically lives, in your own cloud account. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Auto Loader** | Databricks' incremental file ingester (`cloudFiles` source): finds and loads only new files from cloud storage. | Ingesting landing-zone files reliably at any scale, with schema inference and evolution. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Checkpoint** | A folder where a stream records which data it has processed and its state. | Lets a stream restart exactly where it stopped, without duplicates or gaps. |
| **Idempotent** | Safe to run more than once with the same result (no duplicates). | Retries and re-runs don't corrupt data. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
<!-- terms:end -->
