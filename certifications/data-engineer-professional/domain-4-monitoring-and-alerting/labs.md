# Section 4 Labs — Monitoring & Alerting

System tables require an admin to enable schemas; Free Edition availability varies — if a query
fails, study the query and expected output.

## Lab 4.1 — System tables

```sql
SELECT usage_date, sku_name, sum(usage_quantity) dbus
FROM system.billing.usage WHERE usage_date >= current_date() - 14 GROUP BY ALL ORDER BY 1;

SELECT job_id, count_if(result_state = 'FAILED') failed, count(*) runs
FROM system.lakeflow.job_run_timeline
WHERE period_start_time >= current_date() - 14 GROUP BY job_id ORDER BY failed DESC;

SELECT event_time, user_identity.email, service_name, action_name
FROM system.access.audit WHERE event_date >= current_date() - 1 ORDER BY event_time DESC LIMIT 50;

SELECT statement_text, total_duration_ms FROM system.query.history ORDER BY start_time DESC LIMIT 20;
```

## Lab 4.2 — SDK monitoring in a notebook

```python
from databricks.sdk import WorkspaceClient
w = WorkspaceClient()
for job in w.jobs.list(limit=10):
    runs = list(w.jobs.list_runs(job_id=job.job_id, limit=5))
    print(job.settings.name, [ (r.state.life_cycle_state, r.state.result_state) for r in runs ])
```

CLI equivalent: `databricks jobs list-runs --job-id <id> --limit 5`.

## Lab 4.3 — Pipeline event log

```sql
SELECT timestamp, event_type, level, message
FROM event_log(TABLE(lab.pipe.silver_orders)) ORDER BY timestamp DESC LIMIT 50;

SELECT details:flow_progress:data_quality:expectations AS dq
FROM event_log(TABLE(lab.pipe.silver_orders)) WHERE event_type = 'flow_progress';
```

## Lab 4.4 — Alert + job branching

1. Create SQL query `SELECT count(*) AS bad FROM lab.pipe.silver_orders WHERE country IS NULL`.
2. Create an **alert**: trigger when `bad > 0`, notify yourself.
3. Add the alert as a **SQL task** in a job; downstream **If/else** on the alert task result (or use a
   notebook task that sets a task value from the same query) to branch to "notify" vs "publish".

## Lab 4.5 — Jobs UI

Run the Associate Section 4 job several times with intermittent failures; use **matrix view** to see
failure patterns and **timeline** to find the critical path.
