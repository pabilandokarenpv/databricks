# Associate — Section 6: Troubleshooting, Monitoring, and Optimization — Practice Questions (4)

Covers [Section 6 (10%)](../domain-6-troubleshooting-monitoring-optimization/README.md). Each question is followed immediately by the correct answer, why it's right, and why every other option is wrong. Work them right after studying the section; a miss means re-read the linked doc.

---

## Question 1

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

In the Spark UI, a join stage shows a median task duration of 9 seconds but a maximum of 22 minutes, and one task's shuffle read is 40 GB while others read about 150 MB. What is the most likely cause?

A) Too few executors in the cluster
B) Insufficient driver memory
C) Small files in the source table
D) Data skew on the join key

**Correct Answer: D**

**Why correct:** One task processing far more data and running far longer than the median is the classic signature of skew — a hot key concentrated in one partition.

**Why the others are wrong:**
- **A** — More executors don't help when a single task holds most of the data.
- **B** — Driver memory problems cause driver errors, not one slow executor task.
- **C** — Small files cause many tiny tasks and listing overhead, not one giant task.

Reference: [performance-tuning-and-spark-ui.md](../../../01-databricks-fundamentals/spark/performance-tuning-and-spark-ui.md) · [Section 6 guide](../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 2

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

A nine-task job failed overnight. In the Graph view, task `normalize` is red with status Failed, and the four tasks after it show 'Upstream failed'. Where should the engineer start troubleshooting?

A) The `normalize` task's error output and logs
B) The last task in the DAG
C) The first task in the DAG, since it ran earliest
D) The job's notification settings

**Correct Answer: A**

**Why correct:** The first Failed task is the blocker; downstream tasks were skipped because of it ('Upstream failed').

**Why the others are wrong:**
- **B** — Downstream tasks didn't run; they have no error to investigate.
- **C** — The earliest task succeeded; the failure occurred later.
- **D** — Notifications report failures but don't explain them.

Reference: [monitoring-alerts-and-event-logs.md](../../../01-databricks-fundamentals/observability/monitoring-alerts-and-event-logs.md) · [Section 6 guide](../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 3

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

A UC managed table is filtered heavily by `customer_id` (millions of distinct values) and `event_date`. It's currently partitioned by `customer_id`, resulting in millions of tiny files. What should the team do?

A) Disable statistics collection to speed up writes
B) Recreate the table with liquid clustering on `customer_id` and `event_date`
C) Add more partitions by also partitioning on `event_date`
D) Run `OPTIMIZE ... ZORDER BY (customer_id)` on each partition

**Correct Answer: B**

**Why correct:** Liquid clustering handles high-cardinality keys without folder-per-value layouts, incrementally clusters data for skipping, and avoids the small-file explosion.

**Why the others are wrong:**
- **A** — Without stats, data skipping stops working and reads get slower.
- **C** — Adding a second partition column multiplies the number of tiny partitions.
- **D** — Z-ordering inside millions of partitions doesn't fix the root cause: over-partitioning.

Reference: [table-layout-and-optimization.md](../../../01-databricks-fundamentals/delta-lake/table-layout-and-optimization.md) · [Section 6 guide](../domain-6-troubleshooting-monitoring-optimization/README.md)

---

## Question 4

*(Section 6: Troubleshooting, Monitoring, and Optimization (10%))*

A notebook fails with an out-of-memory error on the driver immediately after running `pdf = spark.table('sales.transactions').toPandas()` on a 600-million-row table. What is the best fix?

A) Enable Photon
B) Increase `spark.sql.shuffle.partitions`
C) Add more worker nodes to the cluster
D) Avoid collecting the full table to the driver — aggregate or filter in Spark and write results to a table

**Correct Answer: D**

**Why correct:** `toPandas()` pulls every row into driver memory; the fix is to keep work distributed and bring back only small results.

**Why the others are wrong:**
- **A** — Photon speeds execution but doesn't change the amount of data collected to the driver.
- **B** — Shuffle partitions don't affect the driver collecting the full table.
- **C** — Workers don't add driver memory; the driver still receives all rows.

Reference: [compute-options.md](../../../01-databricks-fundamentals/platform/compute-options.md) · [Section 6 guide](../domain-6-troubleshooting-monitoring-optimization/README.md)

---
