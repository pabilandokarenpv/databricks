# Workspace, Notebooks, dbutils, Widgets, Secrets & Unity Catalog Volumes

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 1, 2.1 (import local files), 2.5 (notebooks with JDBC/REST) · [Professional](../../certifications/data-engineer-professional/README.md) Sections 1.1, 8.4

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Secret** | A securely stored value (password, token) read in code with `dbutils.secrets.get`. | Keeps credentials out of code and logs. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **Git folder** | A workspace folder linked to a Git repository (formerly Repos). | Version control, branches and pull requests for notebooks and code. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Driver** | The "manager" machine in a cluster: runs your program and splits the work into tasks. | Coordinates the workers. If you pull too much data back to it (e.g. `collect()`), it runs out of memory. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **External location** | A Unity Catalog object pairing a cloud storage path with a storage credential. | Controls who may read/write files or create tables at that path. |
<!-- terms:end -->

## Definition

The **workspace** is the browser-based environment where you organise and run work: **notebooks**
(cells of Python/SQL/Scala/R/Markdown), **workspace files** (`.py`, `.yml`, etc.), **Git folders**,
queries, dashboards, jobs, and pipelines. **Volumes** are Unity Catalog objects that govern
**non-tabular files** (CSV drops, images, PDFs, wheels) in cloud storage under a path like
`/Volumes/<catalog>/<schema>/<volume>/...`.

## Plain-English Analogy

The workspace is your **office**: desks (notebooks), filing cabinets (workspace files and Git
folders), and the intercom to the factory floor (compute). A **volume** is a **locked storeroom
registered with building security** (Unity Catalog) — only people on the access list can open it,
and every entry is logged.

## Purpose

Notebooks make iterative development and collaboration fast; volumes give files the same
governance tables get, replacing the legacy, ungoverned DBFS mounts.

## How It Works

```mermaid
flowchart LR
    subgraph WS["Workspace"]
        NB[Notebook<br/>%python %sql %md]
        WF[Workspace files<br/>.py modules, configs]
        GF[Git folder]
    end
    NB -->|attached to| C[Compute]
    C -->|reads/writes tables| T[(UC tables)]
    C -->|reads/writes files| V[/"/Volumes/main/raw/landing/"/]
    V --> UC{{Unity Catalog checks<br/>READ VOLUME / WRITE VOLUME}}
    UC --> S[(Cloud storage)]
```

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — A Databricks notebook in action (animated)

![Demo of Databricks notebook](https://assets.docs.databricks.com/_static/images/notebooks/notebook-demo.gif)

*Source: [Databricks docs — notebooks](https://docs.databricks.com/aws/en/notebooks/)*

**How to read it, step by step**

1. **Cells** hold code (Python, SQL, Scala, R) or Markdown; each cell runs on the attached compute and shows its result below.
2. **Language magic commands** (`%sql`, `%python`, `%md`, `%run`) let you mix languages in one notebook.
3. **Results** render as tables with built-in charts and download options.
4. The **compute selector** at the top shows what the notebook is attached to (serverless or a cluster).

**What it means for you:** A notebook is your interactive workbench: explore data, build transformations, and later schedule the same notebook as a job task.

**Exam angle:** Associate §1/§3: `%run` includes another notebook; `dbutils.widgets` parameterize notebooks for jobs; notebooks are versioned with Git folders.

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
<!-- visuals:end -->

## Key Concepts

### Notebooks

| Feature | Detail |
|---|---|
| Default language + **magic commands** | `%python`, `%sql`, `%scala`, `%r`, `%md` per cell; `%sh` shell on driver; `%pip` installs libraries; `%run ./other_notebook` inlines another notebook |
| `display(df)` | Rich table/chart output (action) |
| Widgets / parameters | `dbutils.widgets.text("env", "dev")`; `dbutils.widgets.get("env")` — receive job parameters |
| Notebook workflows | `dbutils.notebook.run("path", timeout, {"arg": "v"})` runs another notebook as a separate run; `dbutils.notebook.exit(value)` returns a value |
| Revision history / Git | Built-in versions; Git folders for real source control |
| Serverless or cluster attach | Choose compute in the top bar |

`%run` vs `dbutils.notebook.run`: `%run` executes the other notebook **in the same context**
(variables and functions become available — used for shared setup); `dbutils.notebook.run` starts
a **separate ephemeral run** with parameters and returns only an exit string.

### dbutils essentials

| Utility | Examples |
|---|---|
| `dbutils.fs` | `ls`, `cp`, `mv`, `rm`, `head`, `mkdirs` on volumes / cloud paths |
| `dbutils.secrets` | `get(scope, key)` — value is **redacted** if printed |
| `dbutils.widgets` | Parameters |
| `dbutils.notebook` | `run`, `exit` |
| `dbutils.jobs.taskValues` | `set(key, value)` / `get(taskKey, key)` — pass small values between job tasks |

### Secrets

Secret **scopes** (Databricks-backed or Azure Key Vault-backed) hold credentials. Access is
controlled by scope ACLs. Never hard-code passwords in notebooks or Git.

```python
jdbc_pw = dbutils.secrets.get(scope="erp", key="pg_password")
```

### Volumes

| | Managed volume | External volume |
|---|---|---|
| Storage location | UC-managed storage of the schema/catalog | Path inside a registered **external location** |
| `DROP VOLUME` | **Deletes the files** | Removes registration only; files remain |
| Typical use | Scratch, uploads, landing zone owned by Databricks | Existing bucket that other systems write to |

```sql
CREATE VOLUME main.raw.landing;                                   -- managed
CREATE EXTERNAL VOLUME main.raw.partner_drop
  LOCATION 's3://acme-partner-drop/inbound/';                     -- external
GRANT READ VOLUME, WRITE VOLUME ON VOLUME main.raw.landing TO `data_engineers`;
LIST '/Volumes/main/raw/landing/';
```

Volumes are the recommended place for: local file uploads (**Upload data** UI → volume or table),
Auto Loader source paths, checkpoint locations (for non-pipeline streams), libraries/wheels, and
unstructured data for AI.

### Importing local files (Associate 2.1)

- **Add data → Upload files** creates a Delta table directly from CSV/TSV/JSON/Avro/Parquet/text
  (small files), or uploads to a **volume**.
- From a notebook: `dbutils.fs.cp("file:/tmp/x.csv", "/Volumes/main/raw/landing/x.csv")`.
- CLI: `databricks fs cp ./x.csv dbfs:/Volumes/main/raw/landing/`.

### Legacy you'll see in old answers

| Legacy | Modern replacement |
|---|---|
| DBFS root `/FileStore`, `/mnt/...` mounts | UC **volumes** and external locations |
| Hive metastore `hive_metastore.db.table` | UC `catalog.schema.table` |
| Repos | Git folders |

## Use Cases

- Partner uploads a daily CSV to an external volume; Auto Loader ingests from `/Volumes/...`.
- A notebook uses widgets so the same notebook runs for `dev` or `prod` catalogs from a job.
- A REST API is called in a notebook with a secret token, and JSON responses are written to a
  volume, then ingested (Associate 2.5).

## When NOT to

- Don't use notebooks as the only packaging for complex shared logic — put modules in workspace
  files or a wheel and test them (Professional 1.1).
- Don't print secrets or store them in widgets.

## Why It's Important

- **Exam:** volumes, uploads, widgets/parameters, `dbutils.jobs.taskValues`, and `%run` vs
  `dbutils.notebook.run` appear across ingestion and orchestration questions.

## Hands-on Lab

Create a managed volume, upload a CSV via the UI, `LIST` it, read it with `read_files`, and pass a
widget value into a query. See [`../../labs/README.md`](../../labs/README.md).

## Exam Tips

- Governed file storage → **volume** (`/Volumes/c/s/v/`), not DBFS mounts.
- `DROP VOLUME` on a **managed** volume deletes data; on **external** it doesn't.
- Share a value between job tasks → **task values** (`dbutils.jobs.taskValues`).
- `%run` shares context; `dbutils.notebook.run` is a separate run with parameters.

## Related Terms

[UC object model](../unity-catalog/object-model-and-securables.md) · [Auto Loader](../ingestion/auto-loader.md) ·
[Lakeflow Jobs](../orchestration/lakeflow-jobs.md) · [Git folders](../devops/git-folders.md)
