# Databricks CLI, Python SDK & REST API — Automating and Monitoring Jobs, Pipelines, and Workspace Assets

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Section 5.4 (CLI to validate, deploy, manage bundles and workspace assets in CI/CD) · [Professional](../../certifications/data-engineer-professional/README.md) Sections 1.5 (create/automate jobs via UI, API, CLI), 4.2 (REST APIs, CLI, SDK to monitor jobs and pipelines), 4.5 (Jobs API)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **CLI / SDK / REST API** | Ways to control Databricks from code: command line tool, language libraries, HTTP endpoints. | Automation and integration with other systems. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Secret** | A securely stored value (password, token) read in code with `dbutils.secrets.get`. | Keeps credentials out of code and logs. |
| **Principal / service principal** | A principal is any identity (user, group, service principal). A service principal is a non-human identity for automation. | Production jobs should run as a service principal, not a person. |
| **JSON** | A text format of nested key-value data (`{"id": 1}`). | Common format for events and APIs — semi-structured data. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Repair run** | Re-running only the failed tasks of a job run (and their dependents). | Recover quickly without redoing successful work. |
| **System tables** | Read-only tables in the `system` catalog with Databricks' own operational data: billing, audit, lineage, job runs, queries. | Cost analysis, monitoring and auditing with plain SQL. |
| **DAG** | Directed acyclic graph — boxes connected by one-way arrows with no loops. | Represents task dependencies in jobs, pipelines and Spark plans. |
<!-- terms:end -->

## Definition

Three programmatic interfaces to the same platform:

- **REST API** — HTTPS endpoints (`/api/2.x/...`) for every resource (jobs, pipelines, clusters,
  UC, SQL, secrets…).
- **Databricks CLI** (`databricks`) — command-line wrapper over the REST API plus **bundle** commands.
- **Databricks SDKs** (Python, Java, Go, …) — typed client libraries; Python's is `databricks-sdk`
  (`WorkspaceClient`, `AccountClient`).

## Plain-English Analogy

The REST API is the **switchboard**, the CLI is a **speed-dial phone**, and the SDK is a **contact
app with autocomplete** — all ring the same switchboard.

## How It Works

```mermaid
flowchart LR
    CI[CI/CD runner] -->|"databricks bundle deploy"| CLI[Databricks CLI]
    Script[Python monitoring script] --> SDK[databricks-sdk WorkspaceClient]
    Other[Any HTTP client / Airflow] --> REST
    CLI --> REST["REST API<br/>/api/2.2/jobs/... /api/2.0/pipelines/..."]
    SDK --> REST
    REST --> WS[(Workspace resources)]
    Auth["Auth: OAuth (U2M for users, M2M for service principals),<br/>PAT (legacy), Azure/GCP native"] -.-> CLI & SDK & REST
```

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Development → CI/CD with Declarative Automation Bundles

![Declarative Automation Bundles overview](https://docs.databricks.com/aws/en/assets/images/bundles-cicd-53be5f4860e8ebcedc2702f870290cda.png)

*Source: [Databricks docs — dev-tools/bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/)*

**How to read it, step by step**

1. **Develop locally or in a workspace**: code + `databricks.yml` (the bundle definition: jobs, pipelines, targets).
2. **Commit to Git**; a pull request triggers **CI** (e.g. GitHub Actions): `databricks bundle validate`, unit tests.
3. **Deploy** with `databricks bundle deploy -t staging` then `-t prod` — the same definition, different **targets** (workspaces/variables).
4. **Run** with `databricks bundle run <job>`; the deployed resources are owned by a service principal in prod.

**What it means for you:** Bundles make jobs/pipelines *code*: reviewed, versioned, and promoted identically across environments — no clicking in the UI in production.

**Exam angle:** Associate §5 / Professional §8: `databricks.yml`, targets (dev/staging/prod), `bundle validate/deploy/run`, `mode: development` prefixes resources and pauses schedules.

### Figure 2 — Databricks object hierarchy — account, workspaces and metastore

![Databricks object hierarchy: account, workspaces, metastore](https://docs.databricks.com/aws/en/assets/images/object-hierarchy-966dee8fa239626134ed6b7278beab2c.png)

*Source: [Databricks docs — getting-started/high-level-architecture](https://docs.databricks.com/aws/en/getting-started/high-level-architecture)*

**How to read it, step by step**

1. **Account** at the top: identities, billing, and Unity Catalog metastores are managed here.
2. **Workspaces** belong to the account; several workspaces in the same region attach to the **same metastore**.
3. The **metastore** contains catalogs → schemas → tables/views/volumes/functions/models, visible from every attached workspace (subject to grants and workspace bindings).

**What it means for you:** Data governance lives at the *account* level, not inside one workspace — so dev and prod workspaces can see the same governed data with different permissions.

**Exam angle:** Associate §1.1/§7: one metastore per region; workspaces attach to it; catalogs can be bound to specific workspaces.
<!-- visuals:end -->

## Key Concepts

### Authentication

| Method | Use |
|---|---|
| **OAuth U2M** (`databricks auth login`) | Humans on laptops |
| **OAuth M2M** (client ID + secret of a **service principal**) | **CI/CD and automation (recommended)** |
| Personal access token (PAT) | Legacy/simple; avoid tying prod to a person |
| Config profiles (`~/.databrickscfg`) / env vars (`DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`, …) | How CLI/SDK find credentials |

### CLI commands you should recognize

```bash
# Workspace & files
databricks workspace list /Workspace/Users/ana@acme.com
databricks workspace import ./nb.py /Workspace/Shared/nb --language PYTHON --format SOURCE
databricks fs cp ./lookup.csv dbfs:/Volumes/main/raw/landing/lookup.csv

# Jobs (create / run / monitor)
databricks jobs create --json @job.json
databricks jobs list
databricks jobs run-now 123 --job-parameters '{"env":"prod"}'
databricks jobs get-run 456789                  # state, tasks, durations
databricks jobs list-runs --job-id 123 --active-only
databricks jobs repair-run 456789 --rerun-all-failed-tasks
databricks jobs cancel-run 456789

# Pipelines
databricks pipelines start-update <pipeline-id> [--full-refresh]
databricks pipelines get <pipeline-id>
databricks pipelines list-updates <pipeline-id>
databricks pipelines list-pipeline-events <pipeline-id>

# Bundles
databricks bundle validate|deploy|run|destroy -t <target>

# Secrets, clusters, warehouses, UC
databricks secrets create-scope erp && databricks secrets put-secret erp pg_password
databricks clusters list
databricks catalogs list; databricks grants get table main.sales.orders
```

### REST API essentials (Jobs API 2.2)

| Call | Purpose |
|---|---|
| `POST /api/2.2/jobs/create` | Create a job (JSON settings) |
| `POST /api/2.2/jobs/run-now` | Trigger with `job_parameters` |
| `GET /api/2.2/jobs/runs/get?run_id=` | Run status: `state.life_cycle_state` (`PENDING`, `RUNNING`, `TERMINATED`, `SKIPPED`, `INTERNAL_ERROR`), `state.result_state` (`SUCCESS`, `FAILED`, `TIMEDOUT`, `CANCELED`), per-task states, start/end times |
| `GET /api/2.2/jobs/runs/list?job_id=` | Run history |
| `GET /api/2.2/jobs/runs/get-output?run_id=` | Task output (notebook exit value, error, logs snippet) |
| `POST /api/2.2/jobs/runs/repair` | Repair failed tasks |
| `POST /api/2.2/jobs/reset` / `update` | Overwrite / partially update settings |
| `GET /api/2.0/pipelines/{id}/events` | Pipeline event log entries |
| `POST /api/2.0/pipelines/{id}/updates` | Start a pipeline update |

### SDK monitoring example (Professional 4.2)

```python
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunResultState

w = WorkspaceClient()                      # picks up auth from env/profile

# Trigger and wait
run = w.jobs.run_now(job_id=123, job_parameters={"env": "prod"}).result()
print(run.state.result_state, run.run_page_url)

# Find recent failures across a job
for r in w.jobs.list_runs(job_id=123, limit=25):
    if r.state.result_state == RunResultState.FAILED:
        print(r.run_id, r.start_time, r.state.state_message)

# Pipeline health
for e in w.pipelines.list_pipeline_events(pipeline_id="abc-123", max_results=50):
    if e.level == "ERROR":
        print(e.timestamp, e.message)
```

### Which interface when?

| Need | Best interface |
|---|---|
| Deploy jobs/pipelines across environments in CI | **CLI bundle commands** |
| A Python service polls job status and posts to Slack | **SDK** |
| External orchestrator (Airflow, ADF) triggers runs | **REST API** (or provider operators that wrap it) |
| One-off admin task from a terminal | **CLI** |
| Historical/aggregate analysis of runs and cost | **System tables** (SQL) rather than paging the API |

## Use Cases

- GitHub Actions deploys bundle with OAuth M2M.
- Nightly script lists failed runs and opens tickets.
- Airflow DAG triggers a Databricks job via `run-now` and waits.

## When NOT to

- Don't scrape the API for long-term analytics — use `system.lakeflow.*` tables.
- Don't embed PATs of individuals in CI — use service principal OAuth.

## Why It's Important

- **Exam:** Associate 5.4 and Professional 1.5, 4.2, 4.5 test which tool fits, and recognizable
  commands/fields (`run-now`, `get-run`, `result_state`).

## Hands-on Lab

Install the CLI locally, `databricks auth login`, list jobs, trigger one with parameters, poll with
`get-run`, and do the same with the SDK in a notebook. See
[Professional Domain 4 labs](../../certifications/data-engineer-professional/domain-4-monitoring-and-alerting/labs.md).

## Exam Tips

- CI/CD auth → **service principal + OAuth M2M**.
- Bundles are deployed with the **CLI** (`databricks bundle ...`).
- Run status fields: `life_cycle_state` + `result_state`.
- Re-run failed tasks via API → **runs/repair**.

## Related Terms

[Bundles](declarative-automation-bundles.md) · [Lakeflow Jobs](../orchestration/lakeflow-jobs.md) ·
[System tables](../observability/system-tables.md)
