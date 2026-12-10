# Section 5: Implementing CI/CD (10%)

~5 questions. It asks: **"Can you manage code with Git folders and promote the same project through
dev, test, and prod with Declarative Automation Bundles and the Databricks CLI?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
| **Git folder** | A workspace folder linked to a Git repository (formerly Repos). | Version control, branches and pull requests for notebooks and code. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **CLI / SDK / REST API** | Ways to control Databricks from code: command line tool, language libraries, HTTP endpoints. | Automation and integration with other systems. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
| **Idempotent** | Safe to run more than once with the same result (no duplicates). | Retries and re-runs don't corrupt data. |
| **Principal / service principal** | A principal is any identity (user, group, service principal). A service principal is a non-human identity for automation. | Production jobs should run as a service principal, not a person. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
<!-- terms:end -->

## Why this section is shaped the way it is

Production data platforms fail most often because of unmanaged change. Databricks' answer is two
tools: **Git folders** (source control in the workspace) and **Declarative Automation Bundles**
(formerly Databricks Asset Bundles — IaC for jobs, pipelines, dashboards) driven by the **CLI** in CI
systems. The exam checks you know which tool does what, the Git workflow steps, how
**variables/targets/overrides** keep one codebase across environments, and the CLI verbs.

## Plain-English analogies

- **Git folder** = your working copy of the shared recipe book; **branch** = your draft; **pull
  request** = asking the head chef to approve it (done at the Git provider, not in Databricks).
- **Bundle** = shipping manifest + cargo; **target** = a destination with its own delivery rules;
  **variable** = a blank on the manifest filled per destination.
- **`bundle validate`** = checking the manifest for mistakes before the truck leaves; **`deploy`** =
  delivering; **`run`** = opening the shop; **`destroy`** = clearing out.

Reference docs: [`git-folders.md`](../../../01-databricks-fundamentals/devops/git-folders.md) ·
[`declarative-automation-bundles.md`](../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) ·
[`cli-sdk-rest-api.md`](../../../01-databricks-fundamentals/devops/cli-sdk-rest-api.md) ·
foundation [`10-devops-and-cicd-for-data.md`](../../../00-foundations/10-devops-and-cicd-for-data.md)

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

### Figure 2 — A Databricks notebook in action (animated)

![Demo of Databricks notebook](https://assets.docs.databricks.com/_static/images/notebooks/notebook-demo.gif)

*Source: [Databricks docs — notebooks](https://docs.databricks.com/aws/en/notebooks/)*

**How to read it, step by step**

1. **Cells** hold code (Python, SQL, Scala, R) or Markdown; each cell runs on the attached compute and shows its result below.
2. **Language magic commands** (`%sql`, `%python`, `%md`, `%run`) let you mix languages in one notebook.
3. **Results** render as tables with built-in charts and download options.
4. The **compute selector** at the top shows what the notebook is attached to (serverless or a cluster).

**What it means for you:** A notebook is your interactive workbench: explore data, build transformations, and later schedule the same notebook as a job task.

**Exam angle:** Associate §1/§3: `%run` includes another notebook; `dbutils.widgets` parameterize notebooks for jobs; notebooks are versioned with Git folders.
<!-- visuals:end -->

## 5.1 — Git folders workflow in the workspace UI

```mermaid
flowchart LR
    C["Clone repo into Git folder<br/>(Create → Git folder)"] --> B["Create branch<br/>feature/x (Git dialog)"]
    B --> E["Edit notebooks / files"]
    E --> CM["Commit & push<br/>(select files + message)"]
    CM --> PR["Open pull request<br/>in GitHub/GitLab/ADO"]
    PR --> RV["Review + CI checks"] --> M["Merge to main"]
    M --> PL["Pull in Git folder /<br/>CD deploys"]
    S["Switch branch<br/>(Git dialog dropdown)"] -.-> E
```

| Action | Where |
|---|---|
| Clone, create/switch branch, pull, commit, push, merge/rebase, resolve conflicts | **Workspace Git dialog** |
| Create & review **pull requests**, approvals, CI status | **Git provider** (link from dialog) |
| Credentials | User settings → Linked accounts (PAT or GitHub App OAuth) |

## 5.2 — Variables and overrides across environments

```yaml
variables:
  catalog: { default: dev_catalog }
  min_workers: { default: 1 }

targets:
  dev:
    mode: development
    default: true
  test:
    variables: { catalog: test_catalog }
  prod:
    mode: production
    run_as: { service_principal_name: <sp-application-id> }
    variables: { catalog: prod_catalog, min_workers: 4 }
    resources:
      jobs:
        nightly:
          schedule: { quartz_cron_expression: "0 0 2 * * ?", timezone_id: Asia/Manila }
```

Precedence (highest first): `--var` CLI flag → `BUNDLE_VAR_<name>` env var → target `variables` →
variable `default`. Use `${var.catalog}`, `${bundle.target}`, `${resources.pipelines.p.id}`
substitutions. Target-level `resources` blocks **override/merge** settings for that environment only.

## 5.3 — Deploying bundles

`databricks bundle deploy -t <target>` uploads source files, builds artifacts (wheels), and
creates/updates **jobs, pipelines, dashboards, alerts, schemas, volumes, models, apps…** declared in
the bundle — idempotently, tracking state per target. `mode: development` prefixes names
(`[dev ana] nightly`) and pauses schedules; `mode: production` enforces production checks (e.g.,
`run_as`).

```mermaid
flowchart LR
    Code["One Git repo / bundle"] -->|"deploy -t dev"| Dev["dev workspace<br/>[dev user] job, paused,<br/>dev_catalog"]
    Code -->|"deploy -t test"| Test["test: test_catalog"]
    Code -->|"deploy -t prod (CI, service principal)"| Prod["prod: prod_catalog,<br/>scheduled, run_as SP"]
```

## 5.4 — Databricks CLI in CI/CD

| Command | Purpose |
|---|---|
| `databricks bundle init [template]` | Scaffold a project |
| `databricks bundle validate -t prod` | Check configuration (run on every PR) |
| `databricks bundle deploy -t prod` | Deploy |
| `databricks bundle run -t prod <resource>` | Run a job/pipeline from the bundle |
| `databricks bundle destroy -t dev` | Tear down |
| `databricks bundle summary` | Show deployed resources |
| `databricks bundle generate job --existing-job-id` | Bring an existing UI job into YAML |
| `databricks jobs …`, `workspace …`, `fs …` | Manage other assets |

CI authenticates as a **service principal** using **OAuth M2M** (`DATABRICKS_CLIENT_ID/SECRET`).

## Worked scenarios

1. **Same pipeline must write to `dev_catalog` in dev and `prod_catalog` in prod without code
   changes.** → bundle **variable** `catalog` + **target** overrides.
2. **Detect a YAML mistake before anything changes in prod.** → `databricks bundle validate -t prod`
   in CI.
3. **Promote jobs + pipeline + dashboard together.** → one bundle, `deploy -t prod`.
4. **Developer needs an isolated copy of the job that doesn't run on schedule.** → `mode: development`
   target (`deploy -t dev`).
5. **Where do you create a pull request?** → In the Git provider (link from Git folder dialog).
6. **Prod jobs must not run as an employee who might leave.** → `run_as` **service principal**.
7. **Hotfix needs a different catalog for one CI run.** → `--var="catalog=hotfix_catalog"`.

## Common traps

| Trap | Reality |
|---|---|
| "Git folders deploy jobs to prod" | Git folders sync **code**; job definitions are deployed with **bundles** |
| "Copy the project per environment" | One codebase + targets/variables |
| "PRs are created inside Databricks" | In the Git provider |
| "`bundle deploy` runs the job" | Deploy only creates/updates; `bundle run` runs |
| "Multiple `databricks.yml` per bundle" | Exactly **one**, others via `include` |

## Must-know checklist

- [ ] Git folder operations vs provider operations
- [ ] Bundle anatomy: bundle, include, variables, resources, targets, run_as, mode
- [ ] Variable precedence & substitutions
- [ ] CLI verbs: init, validate, deploy, run, destroy
- [ ] Service principal + OAuth for CI

Labs: [`labs.md`](labs.md) · Practice: [`../practice-questions/domain-5-questions.md`](../practice-questions/domain-5-questions.md)
