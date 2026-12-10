# Section 5 Labs — Git Folders, Bundles, CLI

Setup: a free GitHub account, Databricks Free Edition, and the Databricks CLI on your laptop
(<https://docs.databricks.com/aws/en/dev-tools/cli/install>).

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **CLI / SDK / REST API** | Ways to control Databricks from code: command line tool, language libraries, HTTP endpoints. | Automation and integration with other systems. |
| **Git folder** | A workspace folder linked to a Git repository (formerly Repos). | Version control, branches and pull requests for notebooks and code. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Secret** | A securely stored value (password, token) read in code with `dbutils.secrets.get`. | Keeps credentials out of code and logs. |
| **Principal / service principal** | A principal is any identity (user, group, service principal). A service principal is a non-human identity for automation. | Production jobs should run as a service principal, not a person. |
<!-- terms:end -->

## Lab 5.1 — Git folder workflow

1. GitHub: create repo `dbx-de-lab` (with a README).
2. Databricks: **Settings → Linked accounts → Git integration** → GitHub (PAT or app).
3. **Workspace → Create → Git folder** → paste repo URL.
4. Git dialog → **Create branch** `feature/hello`.
5. Add notebook `hello.py` (`print("hello")`) → Git dialog → select file → message → **Commit & Push**.
6. On GitHub open a **pull request** `feature/hello → main`, merge it.
7. Back in Databricks: switch to `main`, **Pull**.

## Lab 5.2 — Bundle with targets and variables

```bash
databricks auth login --host https://<your-workspace>
databricks bundle init default-python          # name: dbx_de_lab
cd dbx_de_lab
```

Edit `databricks.yml`:

```yaml
bundle:
  name: dbx_de_lab
include:
  - resources/*.yml
variables:
  catalog:
    default: lab
targets:
  dev:
    mode: development
    default: true
  prod:
    mode: production
    variables:
      catalog: lab_prod          # create this catalog/schema first, or reuse lab
    workspace:
      root_path: /Workspace/Shared/.bundle/${bundle.name}/${bundle.target}
```

Reference `${var.catalog}` in the job (e.g. as a job parameter) in `resources/*.yml`.

```bash
databricks bundle validate -t dev
databricks bundle validate -t prod
databricks bundle deploy -t dev          # job appears as "[dev <you>] ..." with paused schedule
databricks bundle run -t dev <job_key>
databricks bundle deploy -t dev --var="catalog=lab"     # override
databricks bundle summary -t dev
databricks bundle destroy -t dev
```

## Lab 5.3 — CI with GitHub Actions (optional)

Add `.github/workflows/validate.yml` that runs `databricks bundle validate -t dev` on pull requests
using `databricks/setup-cli` and repository secrets `DATABRICKS_HOST` / `DATABRICKS_TOKEN` (for a lab;
production should use a service principal with OAuth M2M).

**Self-check:** Which command catches a misspelled key before deploying? What changes between dev and
prod deployments without touching the job YAML? Where did you create the pull request?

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
