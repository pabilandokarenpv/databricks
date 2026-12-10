# Section 8 Labs — Debugging & Deploying

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Driver** | The "manager" machine in a cluster: runs your program and splits the work into tasks. | Coordinates the workers. If you pull too much data back to it (e.g. `collect()`), it runs out of memory. |
| **OOM** | Out of memory — a machine needed more RAM than it had and the process failed. | A common failure; fix by processing less data per machine, avoiding `collect()`, or bigger machines. |
| **Query profile** | A visual breakdown of how a SQL query ran: operators, time, rows, spill. | Finding why a SQL query is slow. |
| **Skew** | When one key/partition has far more data than the others, so one task runs much longer. | Explains "99% done, one task still running". Fixed with AQE skew handling, salting or broadcasting. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Spark UI** | The web pages showing what Spark did: jobs, stages, tasks, memory, shuffles. | Diagnosing slow or failing jobs (skew, spill, OOM). |
| **Repair run** | Re-running only the failed tasks of a job run (and their dependents). | Recover quickly without redoing successful work. |
| **CLI / SDK / REST API** | Ways to control Databricks from code: command line tool, language libraries, HTTP endpoints. | Automation and integration with other systems. |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **CI/CD** | Continuous integration / continuous delivery — automatically testing and deploying code on every change. | Safe, repeatable releases from dev to prod. |
| **Principal / service principal** | A principal is any identity (user, group, service principal). A service principal is a non-human identity for automation. | Production jobs should run as a service principal, not a person. |
<!-- terms:end -->

## Lab 8.1 — Evidence hunt

Create a notebook task that fails in three ways (one at a time) and record where you found the
evidence:

| Failure | Code | Where to look |
|---|---|---|
| Python exception | `raise ValueError("bad input")` | Run output / error |
| Driver OOM-like | `spark.range(10**9).toPandas()` (cancel early!) | Run output, driver logs (classic), query profile |
| Missing library | `import some_missing_pkg` | Run output; environment/library config |
| Slow join | Section 6 skew lab | Spark UI / query profile |

## Lab 8.2 — Repair with parameter override

Job with tasks `extract → transform(date param) → load`. Make `transform` fail when
`date == '2026-12-09'`. Run with `date=2026-12-09` → fails. **Repair run** with `date=2026-12-10`
(parameter override) → only transform & load re-run. CLI:

```bash
databricks jobs repair-run <run_id> --rerun-all-failed-tasks --job-parameters '{"date":"2026-12-10"}'
```

## Lab 8.3 — Bundle deploy with prod target

Extend the Section 1 bundle: add `staging` and `prod` targets, `run_as` placeholder for prod,
`mode: production`, and a target override for the schedule. `databricks bundle validate -t prod`;
deploy to dev; inspect the deployed job in the UI.

## Lab 8.4 — Git-based CI/CD

Add GitHub Actions: on PR → `pytest` + `bundle validate -t staging`; on merge → `bundle deploy -t
staging`. (Use a lab token; in production use a service principal with OAuth M2M.)

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Matrix view — one job's history, task by task

![Jobs matrix view](https://docs.databricks.com/aws/en/assets/images/jobs-matrix-view-65c38b6a00bc5962ad2ed9548bb9458a.png)

*Source: [Databricks docs — jobs/monitor](https://docs.databricks.com/aws/en/jobs/monitor)*

**How to read it, step by step**

1. Columns = runs (newest on the left), rows = the job total plus each task.
2. Bar colour = status, bar height = duration.
3. Hover a cell to see that task's start time, duration and status for that run.
4. A task that is red in a few columns but green in others is **flaky** — look for timeouts, external dependencies or race conditions.
5. A bar growing taller run after run shows a task slowly degrading (growing data, missing OPTIMIZE).

**What it means for you:** The matrix shows *which task* fails intermittently or is getting slower over time — patterns you can't see by opening one run at a time.

**Exam angle:** Associate §4/§6: diagnose flaky tasks; then repair run.

### Figure 2 — Spark UI — Environment tab

![Spark UI environment tab](https://spark.apache.org/docs/latest/img/webui-env-tab.png)

*Source: [Apache Spark docs — web-ui.html](https://spark.apache.org/docs/latest/web-ui.html)*

**How to read it, step by step**

1. Shows runtime versions and every Spark property in effect.
2. Sections: Runtime information, **Spark properties**, Hadoop properties, system properties, classpath.
3. Search the page for the property you set (e.g. `spark.sql.shuffle.partitions`) to confirm its effective value.

**What it means for you:** Verify a config actually applied — a common debugging step when a setting in code or cluster config seems to have no effect.

**Exam angle:** Professional §8: debugging config issues.
<!-- visuals:end -->
