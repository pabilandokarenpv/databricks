# Section 5 Labs — Git Folders, Bundles, CLI

Setup: a free GitHub account, Databricks Free Edition, and the Databricks CLI on your laptop
(<https://docs.databricks.com/aws/en/dev-tools/cli/install>).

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
