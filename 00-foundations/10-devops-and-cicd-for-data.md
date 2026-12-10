# DevOps & CI/CD for Data — Git, Branching, Environments, Infrastructure as Code, Testing

> **Appears in:** Foundation for [Associate](../certifications/data-engineer-associate/README.md) Section 5 (CI/CD, 10%) and [Professional](../certifications/data-engineer-professional/README.md) Sections 1.1, 1.11 (project structure, tests) and 8.3–8.4 (bundles, Git-based CI/CD).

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
