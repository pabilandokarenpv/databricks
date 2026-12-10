# Databricks Git Folders — Clone, Branch, Commit, Push, Pull, Merge, Pull Requests, Production Deployment

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Section 5.1 (manage code workflows in the workspace UI with Git folders) · [Professional](../../certifications/data-engineer-professional/README.md) Section 8.4 (Git-based CI/CD with Git folders)
> *Formerly known as: **Databricks Repos**.*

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
