# Data Storage & File Formats — Rows vs Columns, Parquet, JSON, CSV, Avro, Compression, Small Files

> **Appears in:** Foundation for [Associate](../certifications/data-engineer-associate/README.md) Section 2 (ingestion formats) and [Professional](../certifications/data-engineer-professional/README.md) Sections 2, 5, 9 (formats, layout, compaction).

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Parquet** | A columnar file format (stores data column by column, compressed). | Fast analytics — queries read only the columns they need. Delta tables are made of Parquet files. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **Ingestion** | Bringing data from a source (files, databases, apps, streams) into your platform. | The first step of every pipeline. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Data skipping** | Using min/max statistics per file to avoid reading files that can't contain matching rows. | Makes filtered queries read far less data. |
| **Liquid clustering** | Delta's way of physically grouping rows with similar key values, adjustable at any time. | Lets queries skip files that can't match a filter — replaces partitioning and Z-ORDER for most tables. |
| **Photon** | Databricks' fast query engine written in C++ that runs SQL and DataFrame work. | Makes queries several times faster; usually lowers total cost even though its DBU rate is higher. |
| **Kafka / Kinesis** | Message streaming services that carry real-time events. | Common streaming sources for Structured Streaming. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Transaction log** | The `_delta_log` folder of JSON/checkpoint files recording every change to a Delta table. | The source of truth for which files make up each table version — enables ACID and time travel. |
| **ACID** | Atomic, Consistent, Isolated, Durable — guarantees that a write fully happens or not at all, and readers never see half-written data. | Reliable tables even with many writers and failures. |
| **Lakehouse** | Data-lake storage + warehouse reliability (via Delta Lake) + one governance layer (Unity Catalog). | One copy of data serving BI, data engineering and AI together. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **AI Functions** | SQL functions that call large language models (e.g. `ai_query`, `ai_classify`, `ai_summarize`). | Enriching text data inside pipelines and queries. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Shuffle** | Moving data between machines over the network so rows with the same key end up together (needed for joins, GROUP BY). | Unavoidable for some operations, but the most expensive step — reducing shuffles speeds jobs up. |
<!-- terms:end -->

## Definition

A **file format** is the agreed layout of bytes inside a file — how columns, rows, types, and
metadata are written to disk. The format you choose decides how fast data can be read, how much
it costs to store, whether a schema travels with the data, and whether it can be split across
many machines.

## Plain-English Analogy

Imagine storing a company phone book.

- **Row-oriented (CSV, JSON, Avro)** is a stack of **index cards, one per person** — perfect for
  "add a new person" or "show me everything about Maria", terrible for "what's the average age
  of all 10 million people?" because you have to flip through every card.
- **Column-oriented (Parquet, ORC)** is **one long sheet per field** — a sheet of all names, a
  sheet of all ages. "Average age" reads one sheet and ignores the rest. Adding one person means
  appending to every sheet, which is clumsier.

Analytics is overwhelmingly "average age of everyone" — which is why lakehouses store data in
columnar formats.

## Purpose

Analytical engines read **billions of rows but usually only a few columns** (`SELECT region,
SUM(amount) ... GROUP BY region`). Columnar formats, compression, and file-level statistics exist
so the engine reads as few bytes as possible. Every performance concept later in this repo
(data skipping, Z-order, liquid clustering, Photon) builds on this.

## How It Works — row vs columnar layout

```mermaid
flowchart TB
    subgraph Table["Logical table"]
        T["id | name  | country | amount<br/>1  | Ana   | PH      | 10<br/>2  | Ben   | US      | 25<br/>3  | Chen  | PH      | 7"]
    end
    subgraph Row["Row-oriented on disk (CSV/JSON/Avro)"]
        R["1,Ana,PH,10 ⏎ 2,Ben,US,25 ⏎ 3,Chen,PH,7"]
    end
    subgraph Col["Column-oriented on disk (Parquet/ORC)"]
        C1["id: 1,2,3"]
        C2["name: Ana,Ben,Chen"]
        C3["country: PH,US,PH"]
        C4["amount: 10,25,7"]
    end
    Table --> Row
    Table --> Col
```

For `SELECT SUM(amount) WHERE country = 'PH'`:

1. **Row format** must read every byte of every row (names included) and parse each line.
2. **Columnar format** reads only the `country` and `amount` column chunks. Same-type values sit
   together, so they compress extremely well (`PH,US,PH` → dictionary/RLE encoding), and the
   engine can process them in vectorized batches.
3. Parquet also stores **min/max statistics per column chunk**. If a chunk's `country` min/max is
   `US..US`, the engine **skips** it without reading it — the root idea behind *data skipping*.

### Inside a Parquet file

```mermaid
flowchart TB
    F["Parquet file"] --> RG1["Row group 1 (~128 MB)"]
    F --> RG2["Row group 2"]
    F --> Footer["Footer: schema + per-column min/max/null-count stats"]
    RG1 --> CC1["Column chunk: id"]
    RG1 --> CC2["Column chunk: country"]
    RG1 --> CC3["Column chunk: amount"]
    CC2 --> P["Pages (encoded + compressed)"]
```

The **footer** carries the schema and statistics, so a reader can decide which row groups to
touch before reading data. This is why Parquet is called **self-describing**.

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Inside a Parquet file — row groups, column chunks, footer

![Parquet file layout](https://parquet.apache.org/images/FileLayout.gif)

*Source: [Apache Parquet docs — ](https://parquet.apache.org/docs/file-format/)*

**How to read it, step by step**

1. A file is split into **row groups** (horizontal slices of rows).
2. Inside each row group, data is stored **column by column** (*column chunks*), each split into **pages**.
3. The **footer** (file metadata) holds the schema and per-column **min/max statistics** for each row group, followed by the magic number `PAR1`.

**What it means for you:** Columnar layout means a query reading 3 of 100 columns reads ~3% of the bytes; min/max stats let engines **skip** row groups that can't match a filter. Delta Lake tables *are* Parquet files plus a transaction log.

**Exam angle:** Associate §1/§3: Delta = Parquet + `_delta_log`; data skipping uses column statistics.

### Figure 2 — What a lakehouse is — Delta tables + Unity Catalog on cloud storage

![A diagram of the lakehouse architecture using Unity Catalog and delta tables](https://docs.databricks.com/aws/en/assets/images/lakehouse-diagram-865ba5c041f60df99ff6bee1ebaad26d.png)

*Source: [Databricks docs — lakehouse](https://docs.databricks.com/aws/en/lakehouse/)*

**How to read it, step by step**

1. **Bottom: cloud object storage** — cheap, durable, unlimited (S3). This is the *data lake* part.
2. **Delta Lake tables** on top of the files add warehouse features: ACID transactions, schema enforcement, time travel, MERGE/UPDATE/DELETE.
3. **Unity Catalog** above that governs every table, view, volume, function and model — permissions, lineage, audit, discovery.
4. **Top: workloads** — ETL, streaming, SQL/BI, data science/ML — all reading the *same* tables.

**What it means for you:** A lakehouse = *lake storage* + *warehouse reliability* + *one governance layer*. You stop keeping two copies of data (one in a lake for ML, one in a warehouse for BI).

**Exam angle:** Associate §1.1: the answer to *"benefit of a lakehouse"* is one copy of data in open formats serving BI **and** AI with unified governance.
<!-- visuals:end -->

## Key Concepts / Components

### The formats you must recognise

| Format | Layout | Schema with data? | Splittable? | Typical use | Weakness |
|---|---|---|---|---|---|
| **CSV** | Row, text | ❌ (header only, no types) | ✅ if uncompressed | Exports, partner drops | No types, quoting/delimiter bugs, slow, large |
| **JSON** (incl. JSON Lines) | Row, text, nested | ❌ (inferred) | ✅ for JSON Lines | APIs, events, logs | Verbose, schema drift, slow parsing |
| **XML** | Row, text, nested | via XSD | ⚠️ | Legacy enterprise feeds | Very verbose |
| **Avro** | Row, binary | ✅ embedded | ✅ | Kafka messages, write-heavy ingestion, schema registry | Slow for analytics scans |
| **Parquet** | Columnar, binary | ✅ embedded | ✅ | **The analytics default**; underlying file of Delta & Iceberg | Not designed for single-row updates |
| **ORC** | Columnar, binary | ✅ | ✅ | Hive ecosystem | Less common outside Hive |
| **Delta Lake** | Parquet files + transaction log | ✅ | ✅ | **Databricks default table format** | — |
| **Apache Iceberg** | Parquet files + metadata tree | ✅ | ✅ | Open table format, multi-engine | — |
| **Binary / image / PDF** | Unstructured | ❌ | per file | Documents, images for AI | Needs special parsing |
| **Text** | Lines | ❌ | ✅ | Raw logs | No structure |

> **Delta and Iceberg are not new file formats** — they are **table formats**: a metadata layer
> (log/manifest) on top of plain Parquet files that adds ACID transactions, history, and schema
> enforcement. See [`03-warehouse-lake-lakehouse.md`](03-warehouse-lake-lakehouse.md).

### Structured vs semi-structured vs unstructured

| Kind | Example | How the lakehouse handles it |
|---|---|---|
| **Structured** | Database table, CSV with fixed columns | Typed columns in Delta tables |
| **Semi-structured** | JSON events with nested objects/arrays, varying keys | `STRUCT`/`ARRAY`/`MAP` types, `explode`, or the `VARIANT` type |
| **Unstructured** | PDFs, images, audio | Stored as files in **volumes**; parsed with AI functions or binary readers |

### Compression codecs

| Codec | Ratio | Speed | Splittable inside a text file? |
|---|---|---|---|
| **Snappy** | Medium | Very fast | Used *inside* Parquet pages (default) |
| **ZSTD** | High | Fast | Increasingly the default for Parquet/Delta |
| **GZIP** | High | Slow | ❌ a `.csv.gz` file cannot be split → one task reads it |
| **LZ4** | Medium | Very fast | Used in shuffles |

Trap: a single 20 GB `data.csv.gz` is read by **one** task because gzip isn't splittable —
parallelism comes from **many files**, not one huge compressed file.

### The small-file problem

Object storage and distributed engines pay a fixed cost **per file** (list it, open it, read the
footer, schedule a task). 100,000 files of 10 KB each are dramatically slower than 10 files of
100 MB each holding the same data.

```mermaid
flowchart LR
    A["Streaming writes every 10s<br/>→ thousands of tiny files"] --> B{"Query"}
    B -->|"many opens, many tasks,<br/>tiny reads"| C["Slow + expensive"]
    A --> D["Compaction<br/>(OPTIMIZE / auto compaction)"]
    D --> E["Fewer ~100MB–1GB files"] --> F["Fast scans"]
```

Causes: frequent small streaming micro-batches, over-partitioning (a partition per user per
hour), many tiny source drops. Fixes (on Databricks): **auto compaction, optimized writes,
`OPTIMIZE`, predictive optimization**, and avoiding over-partitioning — all covered in
[`table-layout-and-optimization.md`](../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md).

### Partitioning (directory layout)

Classic Hive-style partitioning splits a table into folders by a column value:
`/sales/date=2026-12-01/part-0001.parquet`. A query `WHERE date = '2026-12-01'` reads only that
folder (**partition pruning**).

Rules of thumb (vendor-neutral):

- Partition only on **low-cardinality** columns that are **almost always filtered** on (date,
  region).
- Each partition should hold **at least ~1 GB** of data; otherwise you create the small-file
  problem.
- **Never** partition on high-cardinality IDs (`customer_id`) — millions of folders.

On modern Databricks, **liquid clustering** usually replaces manual partitioning; the Professional
exam asks you to compare them.

### Object storage basics

| Property | Meaning for a data engineer |
|---|---|
| Cheap and effectively unlimited | Keep raw history (bronze) forever if you want |
| Immutable objects | You can't edit a file in place — you write a new file. Table formats track which files are "current". |
| Eventually listed | Listing millions of files is slow and costs API calls → file-notification ingestion exists for this |
| Separate from compute | Any number of clusters can read the same data — the root of the lakehouse |

## Code You Should Recognize

```python
# Read a CSV with a header and an explicit schema (fast, safe)
df = (spark.read.format("csv")
      .option("header", "true")
      .schema("id INT, name STRING, country STRING, amount DOUBLE")
      .load("/Volumes/main/raw/files/sales/"))

# Read JSON Lines (one JSON object per line) and let Spark infer the schema
events = spark.read.json("/Volumes/main/raw/files/events/")

# Write as Parquet vs as a Delta table
df.write.mode("overwrite").parquet("/tmp/sales_parquet")      # just files, no transactions
df.write.mode("overwrite").saveAsTable("main.sales.orders")    # Delta table (default format on Databricks)
```

```sql
-- Query files directly without creating a table (Databricks SQL)
SELECT * FROM read_files('/Volumes/main/raw/files/sales/', format => 'csv', header => true);
SELECT * FROM json.`/Volumes/main/raw/files/events/`;
```

## Use Cases

- **Partner drops CSV nightly** → land as-is in bronze (keep the raw file for replay), then cast
  types into a Delta silver table.
- **Kafka events in Avro** → decode with the schema, write to Delta.
- **API returns nested JSON** → store raw JSON (or `VARIANT`) in bronze, flatten in silver.
- **Analytics on 5 years of history** → columnar Delta, clustered on the common filter column.

## When NOT to use a given format

- Don't use **CSV/JSON as your analytics storage** — convert to Delta at the first hop.
- Don't use **one giant gzip file** — split into many files or use a splittable codec.
- Don't use **plain Parquet directories as tables** when you need updates/deletes/concurrency — use
  a table format (Delta/Iceberg).

## Why It's Important

- **Real world:** format and file sizing are usually the #1 and #2 causes of slow, expensive
  queries.
- **Exam:** Associate Section 2 (ingest JSON/nested/semi-structured, CSV) and Section 6 (skew,
  spill); Professional Sections 2.1 (ingest Delta/Parquet/JSON/Iceberg/CSV/Binary), 5 (layout), 9
  (compaction and balanced file sizes).

## Hands-on Lab

In Databricks Free Edition: upload a small CSV to a volume, read it once with `inferSchema` and
once with an explicit schema, write it as a Delta table, then run `DESCRIBE DETAIL` on the table
and note `numFiles` and `sizeInBytes`. Full steps: [`../labs/README.md`](../labs/README.md).

## Exam Tips

- "Columnar", "only reads the needed columns", "min/max statistics" → **Parquet** (and therefore
  Delta/Iceberg).
- "Schema travels with each record, common in Kafka" → **Avro**.
- "Thousands of tiny files are slowing reads" → **compaction** (`OPTIMIZE`, auto compaction,
  predictive optimization), not "add more workers".
- "Partition by `user_id`" is almost always a wrong answer (high cardinality).

## Related Terms

[Lakehouse & table formats](03-warehouse-lake-lakehouse.md) ·
[Delta Lake core](../01-databricks-fundamentals/delta-lake/delta-lake-core.md) ·
[Table layout & optimization](../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) ·
[VARIANT](../01-databricks-fundamentals/advanced/semi-structured-variant-and-ai-functions.md)
