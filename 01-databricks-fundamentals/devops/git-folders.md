# Databricks Git Folders — Clone, Branch, Commit, Push, Pull, Merge, Pull Requests, Production Deployment

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Section 5.1 (manage code workflows in the workspace UI with Git folders) · [Professional](../../certifications/data-engineer-professional/README.md) Section 8.4 (Git-based CI/CD with Git folders)
> *Formerly known as: **Databricks Repos**.*

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Git folder** | A workspace folder linked to a Git repository (formerly Repos). | Version control, branches and pull requests for notebooks and code. |
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
| **Principal / service principal** | A principal is any identity (user, group, service principal). A service principal is a non-human identity for automation. | Production jobs should run as a service principal, not a person. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **CLI / SDK / REST API** | Ways to control Databricks from code: command line tool, language libraries, HTTP endpoints. | Automation and integration with other systems. |
<!-- terms:end -->

## Definition

A **Git folder** is a workspace folder linked to a remote Git repository (GitHub, GitLab, Azure
DevOps, Bitbucket, AWS CodeCommit…). From the workspace UI you can **clone**, **create/switch
branches**, **pull**, **commit and push**, **merge/rebase**, and resolve conflicts — while
**pull requests** are opened and reviewed in the Git provider.

## Plain-English Analogy

A Git folder is a **local working copy of a shared document library**, sitting on your desk in the
workspace. You edit your copy on a branch, "check in" changes (commit + push), and request that
your changes be merged into the official version (pull request) at the library's front desk (the
Git provider).

## How It Works

```mermaid
sequenceDiagram
    participant Dev as Developer (workspace UI)
    participant GF as Git folder (/Workspace/Users/ana/sales-etl)
    participant GH as GitHub
    Dev->>GF: Create Git folder (clone repo URL, using linked Git credential)
    Dev->>GF: Create branch feature/scd2
    Dev->>GF: Edit notebooks/.py files, run tests
    Dev->>GF: Commit & push (Git dialog: select files, message)
    GF->>GH: push feature/scd2
    Dev->>GH: Open pull request feature/scd2 → main (review, CI checks)
    GH->>GH: Merge after approval
    Note over GH: CI/CD (GitHub Actions) deploys bundle / updates prod Git folder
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

## Key Concepts

### Operations available in the Git folder UI

| Operation | Where |
|---|---|
| Clone | Workspace → Create → Git folder (repo URL, provider) |
| Create / switch branch | Git dialog → branch dropdown → **Create branch** / select |
| Pull | Git dialog → **Pull** (bring remote changes) |
| Commit & push | Git dialog → select changed files → message → **Commit & Push** |
| Merge / rebase branches | Git dialog → Merge / Rebase (supported) |
| Resolve conflicts | Conflict UI when pull/merge conflicts |
| Reset / discard changes | Git dialog |
| **Pull request** | **In the Git provider** (the Git dialog can link to create it) |
| Sparse checkout | Clone only some folders of a big monorepo |

### Credentials

Each user links a **Git credential** (personal access token or OAuth via the Databricks GitHub
App) under **Settings → Linked accounts**. Service principals can have Git credentials for
automation.

### What is versioned

Notebooks (stored as source `.py`/`.sql`/`.ipynb`), workspace files (`.py` modules, `.yml`,
requirements), folders. **Not** versioned: job configs created in the UI (use **bundles** for that),
cluster settings, data.

### Production patterns with Git folders (Professional 8.4)

| Pattern | How | Trade-off |
|---|---|---|
| **Jobs use Git source directly** | Job task source = Git provider + branch/tag/commit; each run checks out that ref | Simple; always runs the committed code; no workspace copy drift |
| **Prod Git folder updated by CI** | A Git folder in a restricted prod location; CI calls `databricks repos update --branch main` (Git folder API) after merge | Familiar; must lock down manual edits |
| **Bundles (recommended)** | CI runs `databricks bundle deploy -t prod` from the merged commit | Deploys jobs + pipelines + code consistently; IaC |

```bash
# CI step after merge to main — update the production Git folder to the latest main
databricks repos update /Workspace/Production/sales-etl --branch main
```

### Best practices

- Never develop directly on `main`; one branch per change; small PRs.
- Keep notebooks thin; put logic in `.py` modules (importable, testable).
- Each developer has **their own Git folder** under their user folder (avoid shared working copies).
- Lock prod folders (permissions) so only CI's service principal can update them.

## Use Cases

- Analyst-engineer pair working on separate branches of the same pipeline repo.
- Hotfix: create branch from `main`, fix, push, PR, merge, CI deploys.

## When NOT to

- Don't treat a Git folder as the deployment mechanism for jobs/pipelines definitions — use bundles
  (job settings aren't in Git otherwise).
- Don't share one Git folder among many developers.

## Why It's Important

- **Exam:** Associate 5.1 lists exactly: branching, switching branches, committing, pushing, creating
  pull requests. Trap: PRs and code review happen in the **Git provider**, not inside Databricks.

## Hands-on Lab

Link GitHub (personal access token), create a Git folder for a personal repo, create a branch, commit
a notebook, push, open a PR on GitHub, merge, then **Pull** in the Git folder. See
[Associate Domain 5 labs](../../certifications/data-engineer-associate/domain-5-implementing-ci-cd/labs.md).

## Exam Tips

- Repos → **Git folders** (same feature, new name).
- Workspace UI supports clone/branch/commit/push/pull/merge; **PR creation and review = Git provider**.
- Jobs can reference **Git source** (branch/tag/commit) for production runs.
- Production deployment of jobs/pipelines → **Declarative Automation Bundles** via CI.

## Related Terms

[Bundles](declarative-automation-bundles.md) · [CLI/SDK/API](cli-sdk-rest-api.md) ·
[DevOps foundations](../../00-foundations/10-devops-and-cicd-for-data.md)
