# Section 8 Labs — Debugging & Deploying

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
