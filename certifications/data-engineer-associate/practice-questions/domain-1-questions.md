# Associate — Section 1: Databricks Intelligence Platform — Practice Questions (3)

Covers [Section 1 (6%)](../domain-1-databricks-intelligence-platform/README.md). Each question is followed immediately by the correct answer, why it's right, and why every other option is wrong. Work them right after studying the section; a miss means re-read the linked doc.

---

## Question 1

*(Section 1: Databricks Intelligence Platform (6%))*

A new analyst asks which part of the Databricks Data Intelligence Platform guarantees that a failed write never leaves a table half-updated and that yesterday's version of a table can still be queried. Which component provides these capabilities?

A) The Databricks control plane
B) Photon
C) Delta Lake
D) Unity Catalog

**Correct Answer: C**

**Why correct:** Delta Lake's transaction log makes every write an atomic commit (all-or-nothing) and keeps prior versions, which enables time travel such as `VERSION AS OF`.

**Why the others are wrong:**
- **A** — The control plane hosts the web app, APIs, and scheduler; table-level ACID guarantees come from the storage format.
- **B** — Photon is a vectorized execution engine that speeds up queries; it has no role in atomicity or versioning.
- **D** — Unity Catalog governs access, lineage, and discovery; it does not implement the table's transaction protocol.

Reference: [lakehouse-and-data-intelligence-platform.md](../../../01-databricks-fundamentals/platform/lakehouse-and-data-intelligence-platform.md) · [Section 1 guide](../domain-1-databricks-intelligence-platform/README.md)

---

## Question 2

*(Section 1: Databricks Intelligence Platform (6%))*

A team runs a nightly ETL notebook on an all-purpose cluster that stays on all day so the job can use it at 2 AM. The notebook needs no custom libraries or init scripts. Leadership wants the lowest cost without code changes. What should the data engineer do?

A) Run the notebook as a Lakeflow Jobs task on serverless jobs compute
B) Keep the all-purpose cluster but enable autoscaling with a minimum of one worker
C) Attach the notebook to an instance pool of idle all-purpose nodes
D) Move the notebook to a Pro SQL warehouse

**Correct Answer: A**

**Why correct:** Scheduled production work should run on jobs compute; serverless jobs compute starts in seconds, bills only while running, and includes the VM cost, eliminating the idle all-day cluster and the higher all-purpose DBU rate.

**Why the others are wrong:**
- **B** — Autoscaling still leaves an all-purpose cluster running (and billed at the highest DBU rate) all day.
- **C** — Pools speed up classic startup but idle pool instances still incur cloud VM cost, and it remains all-purpose compute.
- **D** — SQL warehouses run SQL, not Python notebooks; this would require rewriting the workload.

Reference: [compute-options.md](../../../01-databricks-fundamentals/platform/compute-options.md) · [Section 1 guide](../domain-1-databricks-intelligence-platform/README.md)

---

## Question 3

*(Section 1: Databricks Intelligence Platform (6%))*

Every weekday at 9:00 AM about 250 analysts open AI/BI dashboards backed by a serverless SQL warehouse, and queries start queuing. Each individual query is simple and runs quickly once it starts. Which change best addresses the problem?

A) Increase the warehouse's maximum number of clusters (scaling) to handle concurrency
B) Convert all dashboard datasets to temporary views
C) Switch the dashboards to an all-purpose cluster with Photon
D) Increase the warehouse T-shirt size from Small to 2X-Large

**Correct Answer: A**

**Why correct:** Queuing with fast individual queries is a concurrency problem; SQL warehouses add clusters (up to the configured maximum) to serve more simultaneous queries.

**Why the others are wrong:**
- **B** — Temporary views are session-scoped and don't reduce queueing; they'd also recompute on every read.
- **C** — All-purpose clusters aren't designed for high-concurrency BI and cost more per DBU.
- **D** — A larger size makes each query faster but doesn't add parallel capacity the way more clusters do; it's the wrong lever for many simple concurrent queries.

Reference: [databricks-sql.md](../../../01-databricks-fundamentals/platform/databricks-sql.md) · [Section 1 guide](../domain-1-databricks-intelligence-platform/README.md)

---
