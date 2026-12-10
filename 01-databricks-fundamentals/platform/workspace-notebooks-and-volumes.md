# Workspace, Notebooks, dbutils, Widgets, Secrets & Unity Catalog Volumes

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 1, 2.1 (import local files), 2.5 (notebooks with JDBC/REST) · [Professional](../../certifications/data-engineer-professional/README.md) Sections 1.1, 8.4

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
