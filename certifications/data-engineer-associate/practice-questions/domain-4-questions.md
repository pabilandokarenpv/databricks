# Associate — Section 4: Working with Lakeflow Jobs — Practice Questions (7)

Covers [Section 4 (16%)](../domain-4-working-with-lakeflow-jobs/README.md). Each question is followed immediately by the correct answer, why it's right, and why every other option is wrong. Work them right after studying the section; a miss means re-read the linked doc.

---

## Question 1

*(Section 4: Working with Lakeflow Jobs (16%))*

A supplier uploads files to a UC volume at unpredictable times, between zero and four times per day. Downstream processing should start within a few minutes of each upload and never run when nothing new has arrived. Which trigger should the job use?

A) A table update trigger on the bronze table
B) A scheduled trigger every minute
C) File arrival trigger on the volume path
D) A continuous trigger

**Correct Answer: C**

**Why correct:** File arrival triggers start a run when new files land in a monitored UC volume or external location path — data-driven, prompt, and no empty runs.

**Why the others are wrong:**
- **A** — The bronze table only updates after ingestion runs, so it can't be what starts ingestion.
- **B** — Running every minute wastes compute on empty runs and can race with partially uploaded files.
- **D** — Continuous jobs keep running back-to-back regardless of new data.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 2

*(Section 4: Working with Lakeflow Jobs (16%))*

The marketing team's job must run whenever the finance team's `finance.gold.fx_rates` table is refreshed. Finance's refresh time varies from day to day and is owned by another team. Which trigger should marketing configure?

A) A file arrival trigger on finance's landing folder
B) A table update trigger on `finance.gold.fx_rates`
C) A Run Job task inside finance's job
D) A scheduled trigger at the latest possible refresh time

**Correct Answer: B**

**Why correct:** Table update triggers start a job when specified Unity Catalog tables are updated — a data-driven dependency across teams without coordinating schedules.

**Why the others are wrong:**
- **A** — Files landing doesn't mean the gold table has been refreshed yet.
- **C** — Editing another team's job couples ownership and requires their changes.
- **D** — A late fixed schedule wastes freshness and still breaks on unusually late days.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 3

*(Section 4: Working with Lakeflow Jobs (16%))*

An ingestion task calls a partner API that fails transiently about 5% of the time. The pipeline should recover automatically without manual intervention. What should be configured on the task?

A) A longer task timeout
B) A For each task wrapping the ingestion
C) A run-if condition of ALL_DONE on the task
D) Task retries with a minimum retry interval

**Correct Answer: D**

**Why correct:** Retries automatically re-execute a task after a failure; adding a minimum interval gives the transient issue time to clear.

**Why the others are wrong:**
- **A** — A longer timeout doesn't help when the call fails quickly with an error.
- **B** — For each loops over inputs; it doesn't retry a failing call.
- **C** — Run-if conditions control when a task starts relative to upstream results; they don't retry failures.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 4

*(Section 4: Working with Lakeflow Jobs (16%))*

A job must run the same notebook for 14 country codes, with up to 5 countries processed in parallel, and each country's run visible and repairable individually. What is the best way to build this?

A) A For each task over the list of country codes with concurrency set to 5, passing `{{input}}` to the notebook
B) An If/else task that checks the country code
C) 14 separate jobs, one per country
D) A Python loop inside one notebook that iterates over the countries

**Correct Answer: A**

**Why correct:** The For each task runs a nested task once per input item, with configurable concurrency and per-iteration status, logs, and repair.

**Why the others are wrong:**
- **B** — If/else branches on a condition; it doesn't loop.
- **C** — Fourteen jobs duplicate configuration and are hard to maintain.
- **D** — A loop inside one notebook gives a single task — no per-country visibility, parallelism control, or individual repair.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 5

*(Section 4: Working with Lakeflow Jobs (16%))*

In a job, task `load` should only refresh a dashboard if task `extract` actually ingested rows. `extract` knows its row count at the end of its run. How can the job implement this?

A) Have `extract` raise an exception when no rows are loaded so the dashboard task is skipped
B) Set the dashboard task's run-if condition to AT_LEAST_ONE_SUCCESS
C) Use a widget in the dashboard to check the count
D) In `extract`, call `dbutils.jobs.taskValues.set('rows', n)`; add an If/else task comparing `{{tasks.extract.values.rows}} > 0` that leads to the dashboard task on the true branch

**Correct Answer: D**

**Why correct:** Task values pass small results between tasks, and an If/else condition task can compare them to branch the DAG.

**Why the others are wrong:**
- **A** — Failing the task when there's no data marks the run as failed and triggers failure alerts for a normal situation.
- **B** — Run-if conditions look at upstream success/failure, not at the number of rows ingested.
- **C** — Dashboards don't control whether a job task runs.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 6

*(Section 4: Working with Lakeflow Jobs (16%))*

A job has tasks `ingest`, `transform`, and `publish` in sequence, plus a `cleanup` task that deletes temporary files. `cleanup` must run after the others finish whether they succeed or fail. Which configuration achieves this?

A) Put `cleanup` first in the job
B) Make `cleanup` depend on `publish` with the default run-if ALL_SUCCESS
C) Set `cleanup`'s run-if to AT_LEAST_ONE_FAILED
D) Make `cleanup` depend on `publish` (and other relevant tasks) with run-if set to ALL_DONE

**Correct Answer: D**

**Why correct:** ALL_DONE runs the task once all its dependencies have finished, regardless of outcome — the standard pattern for cleanup.

**Why the others are wrong:**
- **A** — Running first means it would delete files before they're used.
- **B** — With ALL_SUCCESS, `cleanup` would be skipped whenever an upstream task fails.
- **C** — AT_LEAST_ONE_FAILED would skip cleanup on fully successful runs.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---

## Question 7

*(Section 4: Working with Lakeflow Jobs (16%))*

A data engineer needs a job with three steps: refresh a Lakeflow Spark Declarative Pipeline, then run a SQL data-quality query on a SQL warehouse, then refresh an AI/BI dashboard. Which task types should be used?

A) A single SQL task that runs all three steps
B) A Run Job task for each step
C) Three notebook tasks that call the pipeline, query, and dashboard APIs
D) Pipeline task → SQL task → Dashboard task, connected by dependencies

**Correct Answer: D**

**Why correct:** Lakeflow Jobs has native task types for pipelines, SQL (queries/files/alerts on warehouses), and dashboards; chaining them with dependencies forms the DAG.

**Why the others are wrong:**
- **A** — SQL tasks can't refresh pipelines or dashboards directly.
- **B** — Run Job tasks trigger other jobs — unnecessary indirection here.
- **C** — Calling APIs from notebooks works but adds code and loses native task semantics.

Reference: [lakeflow-jobs.md](../../../01-databricks-fundamentals/orchestration/lakeflow-jobs.md) · [Section 4 guide](../domain-4-working-with-lakeflow-jobs/README.md)

---
