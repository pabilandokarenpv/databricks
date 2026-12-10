# Section 8: Debugging and Deploying (10%)

~6 questions. It asks: **"When something fails, do you know where the diagnostic evidence lives and
how to recover efficiently — and do you deploy changes safely with bundles and Git-based CI/CD?"**

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Spark UI** | The web pages showing what Spark did: jobs, stages, tasks, memory, shuffles. | Diagnosing slow or failing jobs (skew, spill, OOM). |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **System tables** | Read-only tables in the `system` catalog with Databricks' own operational data: billing, audit, lineage, job runs, queries. | Cost analysis, monitoring and auditing with plain SQL. |
| **Repair run** | Re-running only the failed tasks of a job run (and their dependents). | Recover quickly without redoing successful work. |
| **Git folder** | A workspace folder linked to a Git repository (formerly Repos). | Version control, branches and pull requests for notebooks and code. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Query profile** | A visual breakdown of how a SQL query ran: operators, time, rows, spill. | Finding why a SQL query is slow. |
| **Skew** | When one key/partition has far more data than the others, so one task runs much longer. | Explains "99% done, one task still running". Fixed with AQE skew handling, salting or broadcasting. |
| **Spill** | When data doesn't fit in memory and Spark writes it temporarily to disk. | A sign of too-large partitions or skew; slows queries down. |
| **Worker / executor** | The "worker" machines/processes that actually process chunks of data in parallel. | More workers = more data processed at the same time. |
| **Driver** | The "manager" machine in a cluster: runs your program and splits the work into tasks. | Coordinates the workers. If you pull too much data back to it (e.g. `collect()`), it runs out of memory. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **Data skipping** | Using min/max statistics per file to avoid reading files that can't contain matching rows. | Makes filtered queries read far less data. |
<!-- terms:end -->

## Why this section is shaped the way it is

Two halves of operations: **debug** (Spark UI, cluster logs, system tables, query profiles → root
cause; repair runs and parameter overrides → recovery) and **deploy** (bundles, Git folders, CI/CD).
Distractors pick the wrong evidence source or recover wastefully (re-run the whole job instead of
repairing).

## Plain-English analogies

- **Spark UI** = the factory floor camera; **cluster logs** = the machine's error printouts;
  **system tables** = the maintenance records archive; **query profile** = an X-ray of one query.
- **Repair run** = re-shooting only the failed scenes, not the whole movie.
- **Bundle deploy from CI** = the publisher printing the approved edition, not authors editing printed
  books.

Docs: [`performance-tuning-and-spark-ui.md`](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) ·
[`system-tables.md`](../../../01-databricks-fundamentals/observability/system-tables.md) ·
[`lakeflow-jobs.md`](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) ·
[`declarative-automation-bundles.md`](../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) ·
[`git-folders.md`](../../../01-databricks-fundamentals/devops/git-folders.md)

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

### Figure 2 — Graph view — a run's task DAG

![Jobs graph view](https://docs.databricks.com/aws/en/assets/images/jobs-graph-view-b5531192581a05630243feaa9c52178b.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. Tasks as boxes with arrows for dependencies, coloured by status.
2. Click a failed task to see its error and output; use **Repair run** to rerun only failed tasks and their dependents.
3. Hover a task to see its duration and compute; click it to open output, logs and the Spark UI/query profile.
4. After fixing the cause, **Repair run** lets you choose which failed tasks to rerun; their downstream tasks rerun too, successful tasks keep their results.

**What it means for you:** Repair saves time and money — successful tasks are not rerun, and the repaired run keeps the same run ID with a new attempt number.

**Exam angle:** Associate §4: **Repair run** reruns failed + downstream tasks only.

### Figure 3 — Opening the Spark UI from a Databricks compute resource

![Spark UI](https://docs.databricks.com/aws/en/assets/images/spark-ui-1effb898029c011d46288302118e96ce.png)

*Source: [Databricks docs — compute/troubleshooting/debugging-spark-ui](https://docs.databricks.com/aws/en/compute/troubleshooting/debugging-spark-ui)*

**How to read it, step by step**

1. Go to **Compute → your cluster → Spark UI** tab (for a job run, open the run → *Spark UI*).
2. Tabs across the top: **Jobs, Stages, Storage, Environment, Executors, SQL/DataFrame, Structured Streaming**.
3. Start at **Jobs/SQL** to find the slow query, then drill into its **stages** and **tasks**.

**What it means for you:** The Spark UI is where you *see* what your code did: how many tasks ran, how long each took, how much data was shuffled or spilled.

**Exam angle:** Associate §6 / Professional §4–5, §8: the Spark UI is available for classic compute; serverless shows query profiles instead.
<!-- visuals:end -->

## 8.1 — Where diagnostics live

| Question | Look in |
|---|---|
| Which stage/task is slow or failing; skew; spill; executor lost | **Spark UI** (Jobs/Stages/Executors/SQL tabs) |
| Full stack trace, `OutOfMemoryError`, library install failures, init script errors, driver crash | **Cluster logs** (driver stdout/stderr/log4j, init script logs; delivered logs) |
| Historical failure rates, durations, cost, who changed what | **System tables** (`lakeflow`, `billing`, `access.audit`, `compute`) |
| Which operator in a SQL/serverless query is slow; pruning; join type | **Query profile** |
| Declarative pipeline errors & expectation failures | **Event log** |
| Notebook task error summary | Job run output |

```mermaid
flowchart TD
    F["Job run failed"] --> O["Run output / error message"]
    O --> A{"Error type"}
    A -->|"OOM / executor lost / slow stage"| SU["Spark UI + driver/executor logs"]
    A -->|"ModuleNotFound / pip error / init script"| CL["Cluster logs / library status"]
    A -->|"SQL query slow"| QP["Query profile"]
    A -->|"Pipeline expectation / flow failure"| EL["Event log"]
    A -->|"Is this new? how often?"| ST["system.lakeflow.* history"]
```

## 8.2 — Repair failed runs & parameter overrides

- **Repair run**: re-runs only **failed and skipped (upstream-failed)** tasks, reusing successful
  tasks' outputs; can change **job parameters** for the repair.
- **Run now with different parameters**: new full run with overrides (e.g., backfill a date).
- API: `POST /api/2.2/jobs/runs/repair` (`rerun_tasks` or `rerun_all_failed_tasks`, `job_parameters`);
  CLI `databricks jobs repair-run`.

```mermaid
flowchart LR
    A[extract ✅] --> B[transform ❌] --> C[load ⏭]
    A --> D[audit ✅]
    R["Repair (param date=2026-12-09)"] -.-> B
    R -.-> C
```

## 8.3 — Deploy with Declarative Automation Bundles

`databricks bundle validate/deploy/run -t <target>`; targets with variables/overrides; `mode:
production` with `run_as` service principal; artifacts (wheels) built at deploy; deployment state
per target; `bundle generate`/`deployment bind` to adopt existing resources.

## 8.4 — Git-based CI/CD with Git folders

| Pattern | Notes |
|---|---|
| Developers work in personal Git folders on feature branches; PRs in Git provider | Standard |
| CI on PR: unit tests + `bundle validate` | Gate |
| CD on merge: `bundle deploy -t staging` → tests → `-t prod` | Recommended |
| Jobs referencing **Git source** (branch/tag/commit) | Runs committed code directly |
| Prod Git folder updated by CI (`databricks repos update --branch main`) | Lock manual edits |

## Worked scenarios

1. **Task fails with `java.lang.OutOfMemoryError: GC overhead` on executors.** → Spark UI executors &
   stage metrics + executor logs; fix partition size/skew/instance type.
2. **Job fails at startup: `ModuleNotFoundError`.** → Cluster/library logs; check task environment.
3. **Step 6 of 9 failed due to a transient API error.** → **Repair run** (only failed + downstream).
4. **Reprocess yesterday with `date=2026-12-09` after a fix.** → Repair with parameter override, or
   run-now with parameters.
5. **How often has this job failed this quarter?** → `system.lakeflow.job_run_timeline`.
6. **A SQL warehouse query regressed.** → `system.query.history` → **query profile**.
7. **Promote pipeline+jobs to prod reproducibly from main.** → CI runs `bundle deploy -t prod` as SP.

## Common traps

| Trap | Reality |
|---|---|
| Re-run the entire job after partial failure | Repair run |
| Look for expectation failures in Spark UI | Event log |
| Deploy by editing prod notebooks | Bundles from CI |

## Must-know checklist

- [ ] Evidence source per symptom
- [ ] Repair vs run-now; parameter overrides; API/CLI
- [ ] Bundle deploy lifecycle & targets
- [ ] Git folder CI/CD patterns

Labs: [`labs.md`](labs.md) · Practice: [`../practice-questions/domain-8-questions.md`](../practice-questions/domain-8-questions.md)
