# DevOps & CI/CD for Data — Git, Branching, Environments, Infrastructure as Code, Testing

> **Appears in:** Foundation for [Associate](../certifications/data-engineer-associate/README.md) Section 5 (CI/CD, 10%) and [Professional](../certifications/data-engineer-professional/README.md) Sections 1.1, 1.11 (project structure, tests) and 8.3–8.4 (bundles, Git-based CI/CD).

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Unit test** | Small automated tests of individual functions. | Catch bugs before they reach production. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Principal / service principal** | A principal is any identity (user, group, service principal). A service principal is a non-human identity for automation. | Production jobs should run as a service principal, not a person. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Metastore** | The top-level Unity Catalog container for one region; holds catalogs. | Workspaces in a region attach to it so they share the same governed data. |
<!-- terms:end -->

## Definition

- **Version control (Git)** records every change to code with who/when/why, and lets people work
  in parallel on **branches**.
- **CI (Continuous Integration)** automatically validates every change — runs tests, linting,
  config validation — before it's merged.
- **CD (Continuous Delivery/Deployment)** automatically promotes validated code to environments
  (dev → test/staging → prod).
- **Infrastructure as Code (IaC)** describes jobs, pipelines, clusters, and permissions in text
  files so they're deployed identically every time.

## Plain-English Analogy

Publishing a cookbook. Each chef drafts recipes in their own copy (**branch**). Before a recipe
goes into the official book, a test kitchen cooks it automatically (**CI tests**) and an editor
approves it (**pull request review**). The printing press then produces identical copies for
every restaurant in the chain (**CD + IaC**), so the Manila branch and the Cebu branch cook
exactly the same dish.

## Purpose

Data pipelines are software. Without DevOps, changes are made directly in production notebooks,
nobody knows which version is running, a fix in dev never reaches prod, and one bad edit breaks
the CEO dashboard. DevOps makes changes **reviewed, tested, repeatable, and reversible**.

## How It Works — a typical data CI/CD flow

```mermaid
flowchart LR
    Dev["Engineer edits code<br/>in a feature branch<br/>(Git folder / IDE)"] --> PR["Pull request"]
    PR --> CI["CI pipeline<br/>(GitHub Actions / Azure DevOps)<br/>lint · unit tests · bundle validate"]
    CI -->|pass + review| Main["Merge to main"]
    Main --> CDtest["CD: deploy bundle<br/>target = staging"]
    CDtest --> IT["Integration tests<br/>on staging data"]
    IT -->|pass| CDprod["CD: deploy bundle<br/>target = prod<br/>(service principal)"]
    CDprod --> Run["Jobs & pipelines<br/>run in prod"]
```

1. Work happens on a **feature branch** — never directly on `main`.
2. A **pull request (PR)** proposes merging; teammates review the diff.
3. **CI** runs automatically on the PR: unit tests (pytest), linting, and `databricks bundle
   validate` to catch configuration errors.
4. After merge, **CD** deploys the same code to **staging** with staging settings (catalog, cluster
   sizes, schedules) and runs integration tests.
5. If green, CD deploys to **prod**, typically authenticating as a **service principal**, so
   production doesn't depend on any one person's account.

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

### Figure 2 — Task dependencies — a four-task example job

![Task dependencies example diagram](https://docs.databricks.com/aws/en/assets/images/task-dependencies-diagram-7330f125a5f294e862dd5223baed4453.png)

*Source: [Databricks docs — jobs/run-if](https://docs.databricks.com/aws/en/jobs/run-if)*

**How to read it, step by step**

1. **Task 1** is the root; **Tasks 2 and 3** depend on it and can run in parallel.
2. **Task 4** depends on both 2 and 3.
3. Each dependent task has a **Run if** condition deciding whether it runs given its parents' outcomes.
4. Tasks without a dependency between them (2 and 3) start at the same time if compute allows — that is free parallelism.
5. A task can depend on several parents; it waits for all of them to finish before its Run-if condition is evaluated.

**What it means for you:** Jobs are DAGs (directed acyclic graphs — arrows only point forward, no loops): dependencies define both the **order** and the **parallelism** of a run. Designing the graph well shortens total run time.

**Exam angle:** Associate §4: run-if options — **All succeeded** (default), **At least one succeeded**, **None failed**, **All done**, **At least one failed**, **All failed**.
<!-- visuals:end -->

## Key Concepts

### Git vocabulary

| Term | Meaning |
|---|---|
| Repository | The project's code + full history |
| Commit | A saved snapshot with a message |
| Branch | An independent line of work (`main`, `feature/add-scd2`) |
| Clone / pull / push | Copy repo locally / fetch remote changes / send your commits |
| Merge | Combine branches |
| Merge conflict | Both branches changed the same lines — resolve manually |
| Pull request (PR) / merge request | Request + review before merging |
| Tag / release | Named version (`v1.4.0`) |

### Branching strategies

| Strategy | Shape | Fits |
|---|---|---|
| **Trunk-based** | Short-lived feature branches merged to `main` often | Most data teams; works well with bundles |
| **GitFlow** | `develop`, `release/*`, `hotfix/*` branches | Heavier release processes |
| **Environment branches** | `dev`, `staging`, `prod` branches | Simple but drift-prone; prefer one codebase + per-target config |

### Environments and configuration

The core principle the Associate exam tests (Section 5.2): **one codebase, many environments**,
with differences expressed as **variables and per-target overrides**, never as copied code.

| Thing that differs per environment | Example dev | Example prod |
|---|---|---|
| Catalog / schema | `dev_catalog` | `prod_catalog` |
| Compute size | small / serverless | larger / serverless performance mode |
| Schedules | paused | daily 02:00 |
| Run-as identity | the developer | a service principal |
| Notifications | none | on-call email/Slack |

### Infrastructure as Code on Databricks

- **Declarative Automation Bundles** (formerly Databricks Asset Bundles, "DABs") — YAML (or
  Python) files describing jobs, pipelines, dashboards, etc., deployed with
  `databricks bundle deploy -t <target>`. The exam's main CD tool.
- **Terraform provider** — for workspace/account infrastructure (workspaces, metastores, networking).
- **Databricks CLI / REST API / SDK** — scripting and automation.

### Testing pyramid for data

```mermaid
flowchart TB
    E2E["End-to-end / data validation<br/>(few, slow): full pipeline on staging"]
    INT["Integration tests: pipeline + real tables"]
    UNIT["Unit tests (many, fast): pure functions<br/>with small in-memory DataFrames"]
    UNIT --> INT --> E2E
```

Plus **data tests** at runtime (expectations, constraints) — they test the *data*, while unit tests
test the *code*.

### Secrets

Never hard-code passwords or tokens in notebooks or Git. Use a secret store (Databricks **secret
scopes**, backed by Databricks or a cloud key vault) and reference them:
`dbutils.secrets.get(scope="jdbc", key="password")` — values are redacted in output.

## Use Cases

- Adding a new column to a gold table: branch → change → unit test → PR → CI validates bundle → merge
  → deploy to staging → integration test → prod.
- Hotfix for a failing production job: branch from `main`, fix, fast-track PR, redeploy.
- Spinning up an identical pipeline for a new country by adding a target/variable, not copying code.

## When NOT to (anti-patterns)

- Editing production jobs in the UI by hand ("ClickOps") — they drift from Git.
- One copy of the code per environment.
- Personal access tokens of an individual in production automation — use service principals and
  OAuth.

## Why It's Important

- **Real world:** most data incidents are caused by unreviewed changes.
- **Exam:** Associate 5.1–5.4 (Git folders workflow, bundle variables/overrides, bundle deploy,
  CLI) and Professional 1.1, 1.11, 8.3, 8.4.

## Hands-on Lab

Create a Git folder linked to a personal GitHub repo, create a branch, commit a notebook, open a
PR; then initialise a bundle with `databricks bundle init`, add a `dev` and `prod` target with
different `catalog` variables, and run `databricks bundle validate -t prod`. See Associate
[Domain 5 labs](../certifications/data-engineer-associate/domain-5-implementing-ci-cd/labs.md).

## Exam Tips

- "Same code, different catalog/cluster per environment" → **bundle variables + target overrides**.
- "Catch config errors before deploying" → **`databricks bundle validate`**.
- "Production jobs shouldn't run as a human" → **service principal** (`run_as`).
- "Pull request" is created in the **Git provider** (GitHub, etc.) — Git folders link out to it.

## Related Terms

[Git folders](../01-databricks-fundamentals/devops/git-folders.md) ·
[Declarative Automation Bundles](../01-databricks-fundamentals/devops/declarative-automation-bundles.md) ·
[CLI, SDK & REST API](../01-databricks-fundamentals/devops/cli-sdk-rest-api.md) ·
[Testing & dependencies](../01-databricks-fundamentals/devops/testing-and-dependencies.md)
