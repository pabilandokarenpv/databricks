# Associate — Section 5: Implementing CI/CD — Practice Questions (5)

Covers [Section 5 (10%)](../domain-5-implementing-ci-cd/README.md). Each question is followed immediately by the correct answer, why it's right, and why every other option is wrong. Work them right after studying the section; a miss means re-read the linked doc.

---

## Question 1

*(Section 5: Implementing CI/CD (10%))*

A data engineer working in a Databricks Git folder has committed and pushed changes to a branch `feature/dedupe`. The team requires peer review before changes reach `main`. Where is the pull request created and reviewed?

A) In the Databricks Git folder dialog's built-in review tool
B) In the Jobs UI by running the notebook
C) In Catalog Explorer under the notebook's lineage
D) In the Git provider (e.g., GitHub), typically opened from the link in the Git folder dialog

**Correct Answer: D**

**Why correct:** Git folders support clone, branch, commit, push, pull, and merge in the workspace, but pull requests and code review happen in the Git provider.

**Why the others are wrong:**
- **A** — Databricks doesn't provide a native PR review workflow inside the Git folder.
- **B** — Running a notebook in a job has nothing to do with code review.
- **C** — Lineage shows data dependencies, not code reviews.

Reference: [git-folders.md](../../../01-databricks-fundamentals/devops/git-folders.md) · [Section 5 guide](../domain-5-implementing-ci-cd/README.md)

---

## Question 2

*(Section 5: Implementing CI/CD (10%))*

A team uses one Declarative Automation Bundle for its pipeline and job. In dev it must write to `dev_catalog` and in prod to `prod_catalog`, without maintaining two copies of the job YAML. What is the recommended approach?

A) Hard-code `prod_catalog` and change it manually before each dev deployment
B) Define a bundle variable `catalog`, reference it as `${var.catalog}` in resources, and set its value per target
C) Create two bundles, one per environment
D) Use an `if` statement in the notebook to detect the workspace URL

**Correct Answer: B**

**Why correct:** Bundle variables with per-target values let one codebase deploy to multiple environments with only configuration differences.

**Why the others are wrong:**
- **A** — Manual edits are error-prone and defeat CI/CD.
- **C** — Two bundles duplicate code and drift apart over time.
- **D** — Environment detection in code is brittle and hides configuration in logic.

Reference: [declarative-automation-bundles.md](../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 5 guide](../domain-5-implementing-ci-cd/README.md)

---

## Question 3

*(Section 5: Implementing CI/CD (10%))*

Before deploying a bundle to production from CI, the team wants to catch misspelled keys and unresolved variable references without changing anything in the workspace. Which command should the CI pipeline run?

A) `databricks bundle destroy -t prod`
B) `databricks bundle deploy -t prod`
C) `databricks bundle validate -t prod`
D) `databricks bundle run -t prod`

**Correct Answer: C**

**Why correct:** `bundle validate` checks the configuration and resolves variables for the target without deploying.

**Why the others are wrong:**
- **A** — `destroy` removes deployed resources — the opposite of what's wanted.
- **B** — `deploy` actually creates/updates resources in the workspace.
- **D** — `run` executes a deployed job or pipeline.

Reference: [declarative-automation-bundles.md](../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 5 guide](../domain-5-implementing-ci-cd/README.md)

---

## Question 4

*(Section 5: Implementing CI/CD (10%))*

A developer deploys a bundle with a `dev` target configured as `mode: development`. What behaviour should they expect?

A) The bundle deploys only notebooks, not jobs or pipelines
B) Deployment fails unless a service principal is configured as `run_as`
C) Resources are deployed with production names and schedules active
D) Resources are prefixed with `[dev <username>]` and job schedules/triggers are paused

**Correct Answer: D**

**Why correct:** Development mode isolates each developer's deployment by prefixing names and pausing schedules so dev copies don't run automatically.

**Why the others are wrong:**
- **A** — Bundles deploy jobs and pipelines in all modes.
- **B** — `run_as` requirements are associated with production mode checks, not development.
- **C** — That describes production deployments.

Reference: [declarative-automation-bundles.md](../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 5 guide](../domain-5-implementing-ci-cd/README.md)

---

## Question 5

*(Section 5: Implementing CI/CD (10%))*

During an urgent hotfix, the CI pipeline must deploy a bundle to the `prod` target but with the `catalog` variable set to `hotfix_catalog` for this one deployment only, without editing `databricks.yml`. How can this be done?

A) Create a new target named `hotfix` in a copied bundle
B) `databricks bundle deploy -t prod --var="catalog=hotfix_catalog"`
C) Edit the variable's default in `databricks.yml` and revert later
D) Set the catalog in the job's UI after deployment

**Correct Answer: B**

**Why correct:** The `--var` CLI flag overrides variable values for a single command and takes precedence over target and default values.

**Why the others are wrong:**
- **A** — Copying the bundle duplicates code.
- **C** — Editing the file isn't a one-off override and risks forgetting to revert.
- **D** — Manual UI edits drift from the bundle and are overwritten on the next deploy.

Reference: [declarative-automation-bundles.md](../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 5 guide](../domain-5-implementing-ci-cd/README.md)

---

<!-- visuals:start -->
---

## Visual review — official images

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

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
| **Git folder** | A workspace folder linked to a Git repository (formerly Repos). | Version control, branches and pull requests for notebooks and code. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Lineage** | An automatic record of which tables, columns, jobs and notebooks data flowed through. | Impact analysis, debugging bad data, compliance audits. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Declarative pipeline** | A pipeline where you declare *what* each table should contain; the engine figures out order, incremental processing and infrastructure. | Less code and fewer failure modes than hand-written Spark jobs. |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
<!-- terms:end -->
