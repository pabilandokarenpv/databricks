# Section 5: Implementing CI/CD (10%)

~5 questions. It asks: **"Can you manage code with Git folders and promote the same project through
dev, test, and prod with Declarative Automation Bundles and the Databricks CLI?"**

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
