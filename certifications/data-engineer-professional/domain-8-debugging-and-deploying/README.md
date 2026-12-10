# Section 8: Debugging and Deploying (10%)

~6 questions. It asks: **"When something fails, do you know where the diagnostic evidence lives and
how to recover efficiently — and do you deploy changes safely with bundles and Git-based CI/CD?"**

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
