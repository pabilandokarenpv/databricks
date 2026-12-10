# Professional — Section 8: Debugging and Deploying — Practice Questions (6)

Covers [Section 8 (10%)](../domain-8-debugging-and-deploying/README.md). Each question is followed immediately by the correct answer, why it's right, and why every other option is wrong. Work them right after studying the section; a miss means re-read the linked doc.

---

## Question 1

*(Section 8: Debugging and Deploying (10%))*

A job task fails with `SparkException: Job aborted due to stage failure: ... ExecutorLostFailure ... exited due to OutOfMemory`. Which sources should the engineer consult first to diagnose?

A) The Spark UI (stage task metrics, executor tab) and the executor/driver logs for the failing tasks
B) The bundle's databricks.yml
C) system.billing.usage
D) Catalog Explorer lineage

**Correct Answer: A**

**Why correct:** Executor loss due to OOM is diagnosed via stage metrics (partition sizes, spill, skew) and executor logs.

**Why the others are wrong:**
- **B** — Configuration files don't show runtime failures.
- **C** — Billing data doesn't explain the failure.
- **D** — Lineage doesn't show runtime memory.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 8 guide](../domain-8-debugging-and-deploying/README.md)

---

## Question 2

*(Section 8: Debugging and Deploying (10%))*

In a 9-task nightly job, task 6 failed due to a transient API outage; tasks 1–5 succeeded (taking 2 hours). The outage is resolved. What is the most efficient recovery?

A) Run task 6's notebook manually and skip the rest
B) Run the whole job again from task 1
C) Delete and recreate the job
D) Repair the run, re-running only task 6 and its downstream tasks

**Correct Answer: D**

**Why correct:** Repair runs reuse successful upstream results and re-execute only failed and dependent tasks.

**Why the others are wrong:**
- **A** — Downstream tasks would remain unrun.
- **B** — Re-running everything wastes 2 hours.
- **C** — Recreating the job loses history and doesn't help.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 8 guide](../domain-8-debugging-and-deploying/README.md)

---

## Question 3

*(Section 8: Debugging and Deploying (10%))*

A daily job failed because the `run_date` parameter was wrong (it processed 2026-12-08 instead of 2026-12-09). Only the final two tasks depend on the date. How should the engineer recover?

A) Update the notebook to hard-code the date
B) Repair the run selecting the date-dependent tasks with a job parameter override `run_date=2026-12-09`
C) Run the whole job with no parameters
D) Edit the job's default parameter permanently and wait for tomorrow

**Correct Answer: B**

**Why correct:** Repair runs can re-execute selected tasks with parameter overrides.

**Why the others are wrong:**
- **A** — Hard-coding introduces technical debt.
- **C** — No override reproduces the same wrong behaviour.
- **D** — Changing defaults doesn't fix today's run and risks tomorrow's.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 8 guide](../domain-8-debugging-and-deploying/README.md)

---

## Question 4

*(Section 8: Debugging and Deploying (10%))*

A team wants every merge to main to deploy jobs and pipelines to production identically and auditable, executed as a service principal. Which approach is recommended?

A) Engineers edit production jobs in the UI after merge
B) A CI/CD workflow running `databricks bundle deploy -t prod` (OAuth M2M service principal) on merge
C) Run notebooks from developers' Git folders in production
D) Copy notebooks to a shared folder manually

**Correct Answer: B**

**Why correct:** Bundles deployed by CI provide consistent, version-controlled, auditable deployments.

**Why the others are wrong:**
- **A** — Manual edits drift and aren't auditable.
- **C** — Personal folders shouldn't back production.
- **D** — Manual copying is error-prone.

Reference: [declarative-automation-bundles.md](../../../01-databricks-fundamentals/devops/declarative-automation-bundles.md) · [Section 8 guide](../domain-8-debugging-and-deploying/README.md)

---

## Question 5

*(Section 8: Debugging and Deploying (10%))*

A team prefers jobs to always run the exact code committed to a release tag without maintaining a workspace copy. Which job configuration supports this?

A) Use the DBFS root
B) Point tasks at a developer's Git folder
C) Configure the job's tasks to use a Git source pointing to the repository and the release tag
D) Upload notebooks via the workspace UI before each run

**Correct Answer: C**

**Why correct:** Jobs can check out code from a Git provider at a specific branch/tag/commit for each run.

**Why the others are wrong:**
- **A** — DBFS root is legacy and unrelated.
- **B** — Personal folders can change unexpectedly.
- **D** — Manual uploads aren't reproducible.

Reference: [git-folders.md](../../../01-databricks-fundamentals/devops/git-folders.md) · [Section 8 guide](../domain-8-debugging-and-deploying/README.md)

---

## Question 6

*(Section 8: Debugging and Deploying (10%))*

An engineer needs to know whether a specific SQL query on a warehouse regressed over the last week and then see which operator is slow. Which sequence of tools is appropriate?

A) Use `system.query.history` to compare durations over the week, then open the query profile of a slow execution
B) Check the cluster init script logs
C) Read the bundle deployment summary
D) Check the Git folder history

**Correct Answer: A**

**Why correct:** Query history provides historical durations; the query profile drills into operators.

**Why the others are wrong:**
- **B** — Init scripts relate to classic cluster startup.
- **C** — Deployment summaries don't show query performance.
- **D** — Git history doesn't show runtime.

Reference: [system-tables.md](../../../01-databricks-fundamentals/observability/system-tables.md) · [Section 8 guide](../domain-8-debugging-and-deploying/README.md)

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
<!-- visuals:end -->

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Spark UI** | The web pages showing what Spark did: jobs, stages, tasks, memory, shuffles. | Diagnosing slow or failing jobs (skew, spill, OOM). |
| **Worker / executor** | The "worker" machines/processes that actually process chunks of data in parallel. | More workers = more data processed at the same time. |
| **Driver** | The "manager" machine in a cluster: runs your program and splits the work into tasks. | Coordinates the workers. If you pull too much data back to it (e.g. `collect()`), it runs out of memory. |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **System tables** | Read-only tables in the `system` catalog with Databricks' own operational data: billing, audit, lineage, job runs, queries. | Cost analysis, monitoring and auditing with plain SQL. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Lineage** | An automatic record of which tables, columns, jobs and notebooks data flowed through. | Impact analysis, debugging bad data, compliance audits. |
| **OOM** | Out of memory — a machine needed more RAM than it had and the process failed. | A common failure; fix by processing less data per machine, avoiding `collect()`, or bigger machines. |
<!-- terms:end -->
