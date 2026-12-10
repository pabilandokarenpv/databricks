# Declarative Automation Bundles — `databricks.yml`, Resources, Targets, Variables & Overrides, Artifacts, Deploy/Run/Destroy

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 5.2 (variables and overrides across dev/test/prod), 5.3 (deploy bundles to package/promote jobs, pipelines, assets), 5.4 (CLI validate/deploy) · [Professional](../../certifications/data-engineer-professional/README.md) Sections 1.1 (project structure), 8.3 (deploy resources with bundles)
> *Formerly known as: **Databricks Asset Bundles (DABs)** — renamed March 16, 2026; non-breaking: same `databricks bundle` CLI commands and `databricks.yml` files.*

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **CLI / SDK / REST API** | Ways to control Databricks from code: command line tool, language libraries, HTTP endpoints. | Automation and integration with other systems. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Target (bundle)** | A named deployment environment in a bundle (dev, staging, prod) with its own workspace and variables. | Promoting the same code through environments. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Principal / service principal** | A principal is any identity (user, group, service principal). A service principal is a non-human identity for automation. | Production jobs should run as a service principal, not a person. |
| **Micro-batch / trigger** | A stream is processed in small batches; the *trigger* decides when each batch runs (e.g. every minute, or `availableNow` = everything now then stop). In Jobs, a trigger is what starts a run (schedule, file arrival). | Controls latency vs cost. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Idempotent** | Safe to run more than once with the same result (no duplicates). | Retries and re-runs don't corrupt data. |
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
<!-- terms:end -->

## Definition

A **bundle** is a folder of source code plus YAML (or Python) configuration — rooted at exactly one
**`databricks.yml`** — that declares Databricks **resources** (jobs, pipelines, dashboards, alerts,
models, apps, schemas, volumes…) and **targets** (environments like dev/staging/prod). The
Databricks CLI validates, deploys, runs, and destroys the bundle — infrastructure-as-code for
Databricks.

## Plain-English Analogy

A **shipping manifest plus the cargo**: the manifest (`databricks.yml`) lists every crate (job,
pipeline, notebook) and per-destination instructions (targets: "deliver to Manila warehouse,
use the small truck" vs "deliver to Singapore, use the big truck"). The CLI is the logistics
company that delivers the exact same cargo to each destination according to the manifest.

## How It Works

```mermaid
flowchart LR
    subgraph Repo["Git repo = bundle root"]
        Y["databricks.yml<br/>bundle · include · variables · targets"]
        R["resources/*.yml<br/>jobs, pipelines, dashboards"]
        S["src/ (notebooks, .py, SQL)"]
        A["artifacts (wheel build)"]
    end
    Repo -->|"databricks bundle validate -t prod"| V[Resolved config ✓]
    V -->|"databricks bundle deploy -t prod"| D["Uploads files to workspace<br/>creates/updates resources<br/>(state tracked per target)"]
    D --> WSd["dev workspace:<br/>[dev ana] daily_sales (paused)"]
    D --> WSp["prod workspace:<br/>daily_sales (run_as SP, scheduled)"]
    D -->|"databricks bundle run -t prod daily_sales"| RUN[Job run]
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
<!-- visuals:end -->

## Key Concepts

### `databricks.yml` anatomy

```yaml
bundle:
  name: sales_etl

include:
  - resources/*.yml

variables:
  catalog:
    description: Target catalog
    default: dev_catalog
  warehouse_id:
    lookup:
      warehouse: "Shared Serverless"      # resolve an ID by name
  notify_email:
    default: ""

artifacts:
  sales_lib:
    type: whl
    build: uv build --wheel
    path: .

targets:
  dev:
    mode: development          # prefixes resource names with [dev <user>], pauses schedules, deploys per-user
    default: true
    workspace:
      host: https://dev-workspace.cloud.databricks.com
  staging:
    workspace:
      host: https://staging-workspace.cloud.databricks.com
    variables:
      catalog: staging_catalog
  prod:
    mode: production           # validates prod best practices (e.g., run_as, no dev-mode overrides)
    workspace:
      host: https://prod-workspace.cloud.databricks.com
      root_path: /Workspace/Shared/.bundle/${bundle.name}/${bundle.target}
    run_as:
      service_principal_name: 6b1c...-sp-uuid
    variables:
      catalog: prod_catalog
      notify_email: oncall@acme.com
    resources:                 # target-specific override of a resource defined in resources/
      jobs:
        daily_sales:
          schedule:
            quartz_cron_expression: "0 0 2 * * ?"
            timezone_id: Asia/Manila
            pause_status: UNPAUSED
          job_clusters:
            - job_cluster_key: main
              new_cluster: { num_workers: 8 }
```

```yaml
# resources/sales.yml
resources:
  pipelines:
    sales_etl:
      name: sales_etl
      catalog: ${var.catalog}
      schema: sales
      serverless: true
      libraries:
        - glob: { include: ../src/pipelines/** }
  jobs:
    daily_sales:
      name: daily_sales
      tasks:
        - task_key: refresh
          pipeline_task: { pipeline_id: ${resources.pipelines.sales_etl.id} }
        - task_key: gold
          depends_on: [{ task_key: refresh }]
          python_wheel_task: { package_name: sales_lib, entry_point: build_gold }
          libraries: [{ whl: ../dist/*.whl }]
          environment_key: default
      parameters:
        - { name: catalog, default: "${var.catalog}" }
      email_notifications:
        on_failure: ["${var.notify_email}"]
```

### Variables & overrides (Associate 5.2)

| Mechanism | Example | Priority |
|---|---|---|
| Variable default | `variables.catalog.default` | lowest |
| Target `variables:` | `targets.prod.variables.catalog: prod_catalog` | ↑ |
| Env var | `BUNDLE_VAR_catalog=hotfix_catalog` | ↑ |
| CLI flag | `--var="catalog=qa_catalog"` | highest |
| Target resource override | `targets.prod.resources.jobs.daily_sales.schedule` | merges into base resource |
| Lookup variables | `lookup: { cluster_policy: "Prod policy" }` → resolves ID per workspace |  |
| Substitutions | `${bundle.target}`, `${workspace.current_user.userName}`, `${resources.pipelines.x.id}`, `${var.x}` | |

**One codebase, many environments**: the same job YAML deploys to dev with `dev_catalog` and paused
schedule, and to prod with `prod_catalog`, a service principal, and a live schedule.

### Deployment modes

| `mode: development` | `mode: production` |
|---|---|
| Resource names prefixed `[dev <user>]` | Real names |
| Schedules/triggers **paused** | Active |
| Deployed under user's folder; concurrent devs don't collide | Shared root path |
| Allows `--compute-id` override to an interactive cluster | Validates `run_as`, disallows certain overrides |
| Pipelines in development mode | Pipelines in production mode |

### CLI lifecycle (Associate 5.4)

```bash
databricks bundle init                         # from a template (default-python, default-sql, lakeflow-pipelines, custom)
databricks bundle validate -t prod             # syntax + resolution checks — run in CI on every PR
databricks bundle summary -t prod              # show deployed resources & URLs
databricks bundle deploy -t dev                # build artifacts, upload files, create/update resources
databricks bundle run -t dev daily_sales       # run a job or pipeline defined in the bundle
databricks bundle run -t dev sales_etl --full-refresh-all   # pipeline full refresh
databricks bundle destroy -t dev               # remove deployed resources & files
databricks bundle generate job --existing-job-id 123   # import an existing UI job into YAML
databricks bundle deployment bind daily_sales 123      # bind bundle resource to existing job
```

Deployment **state** is tracked per target, so deploy is idempotent: re-deploy updates resources in
place; removing a resource from YAML removes it on next deploy.

### Typical CI/CD with bundles

```mermaid
flowchart LR
    PR[Pull request] --> CI["CI: pytest + bundle validate -t staging"]
    CI --> M[Merge to main]
    M --> S["CD: bundle deploy -t staging<br/>bundle run integration_tests"]
    S --> P["CD: bundle deploy -t prod<br/>(auth as service principal via OAuth)"]
```

```yaml
# .github/workflows/deploy.yml (sketch)
on: { push: { branches: [main] } }
jobs:
  deploy:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: databricks/setup-cli@main
      - run: databricks bundle validate -t prod
      - run: databricks bundle deploy -t prod
        env:
          DATABRICKS_HOST: ${{ secrets.DATABRICKS_HOST }}
          DATABRICKS_CLIENT_ID: ${{ secrets.SP_CLIENT_ID }}
          DATABRICKS_CLIENT_SECRET: ${{ secrets.SP_CLIENT_SECRET }}
```

### Python for bundles

Resources can be defined/modified in **Python** (`databricks-bundles` package) — e.g., generate one
job per country from metadata — GA since late 2025.

### Project structure (Professional 1.1)

```
sales_etl/
├── databricks.yml
├── resources/ (jobs, pipelines yml)
├── src/sales_lib/ (importable package: transforms, io)
├── src/pipelines/ (SDP SQL/Python sources)
├── tests/ (pytest unit tests)
├── pyproject.toml (builds wheel artifact)
└── .github/workflows/ (CI/CD)
```

Modularity: shared code in a package (wheel) imported by notebooks/pipelines/jobs; per-environment
differences only in `targets`/variables.

## Use Cases

- Promote the same pipeline + job from dev → staging → prod with different catalogs and schedules.
- Spin up a per-developer copy of a whole project (`mode: development`) to test safely.
- Recreate a deleted job exactly from Git.

## When NOT to

- Account-level infrastructure (workspaces, metastores, networking) → Terraform.
- One-off exploratory notebooks → no bundle needed.

## Why It's Important

- **Exam:** Associate 5.2–5.4 (~most of the 10% CI/CD section); Professional 1.1 & 8.3.

## Hands-on Lab

`databricks bundle init default-python`, add a `prod` target with a different `catalog` variable,
`validate -t prod`, `deploy -t dev`, `run`, then `destroy`. See
[Associate Domain 5 labs](../../certifications/data-engineer-associate/domain-5-implementing-ci-cd/labs.md).

## Exam Tips

- Exactly **one `databricks.yml`** at the bundle root; other YAML via `include`.
- Per-environment differences → **targets + variables/overrides**, not copied code.
- `validate` (pre-deploy check) → `deploy` (create/update) → `run` → `destroy`.
- `mode: development` pauses schedules and prefixes names; `mode: production` → use `run_as` a
  **service principal**.
- CLI precedence: `--var` > env `BUNDLE_VAR_x` > target vars > default.

## Related Terms

[Git folders](git-folders.md) · [CLI/SDK/API](cli-sdk-rest-api.md) · [Testing & dependencies](testing-and-dependencies.md) ·
[Lakeflow Jobs](../orchestration/lakeflow-jobs.md)
