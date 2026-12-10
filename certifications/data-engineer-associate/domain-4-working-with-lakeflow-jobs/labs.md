# Section 4 Labs — Lakeflow Jobs (Databricks Free Edition)

Prereqs: Section 2–3 labs. Setup: [`../../../labs/README.md`](../../../labs/README.md).

## Lab 4.1 — Multi-task job with task values and If/Else

Create notebook `extract` :

```python
n = spark.table("lab.ingest.orders_al").count()
dbutils.jobs.taskValues.set(key="rows", value=n)
print("rows", n)
```

Create notebook `build_region` :

```python
dbutils.widgets.text("region", "PH")
r = dbutils.widgets.get("region")
(spark.table("lab.ingest.orders_silver").where(f"country = '{r}'")
   .write.mode("overwrite").saveAsTable(f"lab.ingest.gold_{r.lower()}"))
```

Job graph (Jobs & Pipelines → Create job):

| Task | Type | Depends on | Settings |
|---|---|---|---|
| `extract` | Notebook | — | retries 2, min interval 1 min |
| `has_rows` | If/else | extract | `{{tasks.extract.values.rows}}` `>` `0` |
| `per_region` | For each | has_rows (true) | inputs `["PH","SG"]`, concurrency 2, nested notebook `build_region` with param `region = {{input}}` |
| `refresh_pipeline` | Pipeline | per_region | your Section 3 pipeline |
| `cleanup` | Notebook (prints "done") | refresh_pipeline | **Run if: All done** |

Run it; open **Graph**, **Timeline**, and each For each iteration.

## Lab 4.2 — Triggers

1. **File arrival**: Job → Add trigger → File arrival → path `/Volumes/lab/ingest/landing/orders/`.
   Write a new file (Section 2 `write_batch("day4", 10)`) and watch a run start within ~1 minute.
2. **Table update**: second job triggered when `lab.ingest.orders_silver` is updated.
3. **Scheduled**: cron `0 0 7 * * ?` timezone `Asia/Manila` — then pause it.

## Lab 4.3 — Repair a failed run

Edit `build_region` to raise an exception when `r == "SG"`. Run the job → SG iteration fails,
downstream **Upstream failed**. Fix the notebook, click **Repair run** → only failed/skipped tasks
rerun.

## Lab 4.4 — SQL and dashboard tasks

Create a SQL query `SELECT count(*) AS n FROM lab.ingest.orders_silver` as a **SQL task** and an AI/BI
dashboard on `gold_revenue_by_country` as a **Dashboard task** downstream.

**Self-check:** Which trigger avoids empty runs when files arrive irregularly? What run-if condition
makes `cleanup` always run? How does `has_rows` read the value from `extract`?
