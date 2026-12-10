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
