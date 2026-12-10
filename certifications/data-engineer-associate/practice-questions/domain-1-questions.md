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

<!-- visuals:start -->
---

## Visual review — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — What a lakehouse is — Delta tables + Unity Catalog on cloud storage

![A diagram of the lakehouse architecture using Unity Catalog and delta tables](https://docs.databricks.com/aws/en/assets/images/lakehouse-diagram-865ba5c041f60df99ff6bee1ebaad26d.png)

*Source: [Databricks docs — lakehouse](https://docs.databricks.com/aws/en/lakehouse/)*

**How to read it, step by step**

1. **Bottom: cloud object storage** — cheap, durable, unlimited (S3). This is the *data lake* part.
2. **Delta Lake tables** on top of the files add warehouse features: ACID transactions, schema enforcement, time travel, MERGE/UPDATE/DELETE.
3. **Unity Catalog** above that governs every table, view, volume, function and model — permissions, lineage, audit, discovery.
4. **Top: workloads** — ETL, streaming, SQL/BI, data science/ML — all reading the *same* tables.

**What it means for you:** A lakehouse = *lake storage* + *warehouse reliability* + *one governance layer*. You stop keeping two copies of data (one in a lake for ML, one in a warehouse for BI).

**Exam angle:** Associate §1.1: the answer to *"benefit of a lakehouse"* is one copy of data in open formats serving BI **and** AI with unified governance.

### Figure 2 — The Data Intelligence Platform — layers at a glance

![Databricks Data Intelligence Platform](https://docs.databricks.com/aws/en/assets/images/data_intelligence_engine-5293849e711ddffe8e6e86418e36ae31.png)

*Source: [Databricks docs — introduction](https://docs.databricks.com/aws/en/introduction/)*

**How to read it, step by step**

1. **Bottom layer:** your cloud account's storage and security — Databricks runs on top of *your* AWS, it doesn't own your data.
2. **Open storage format:** Delta Lake (with UniForm/Iceberg compatibility) keeps data readable by any engine.
3. **Governance:** Unity Catalog — one place for access control, lineage, quality, discovery.
4. **Data Intelligence Engine:** AI that understands *your* data's semantics — powers predictive optimization, the Assistant, Genie natural-language querying, smart search.
5. **Top: workloads** — ETL & pipelines, orchestration, data warehousing, real-time, data science & AI.

**What it means for you:** "Data Intelligence" = the platform uses AI on its own metadata (usage, lineage, comments) to tune and explain your data. For a data engineer this shows up as features you *don't* have to do manually (auto-optimization, auto-tuned warehouses, AI-generated comments).

**Exam angle:** Associate §1.1: recognise the layers and that the platform integrates with the customer's cloud storage and security.
<!-- visuals:end -->

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Control plane** | The part of Databricks that runs in Databricks' own cloud account: web UI, job scheduler, notebooks storage, Unity Catalog service. | Manages and coordinates everything; your actual data is not processed here. |
| **Photon** | Databricks' fast query engine written in C++ that runs SQL and DataFrame work. | Makes queries several times faster; usually lowers total cost even though its DBU rate is higher. |
| **Delta Lake** | An open table format: Parquet data files + a transaction log (`_delta_log`). | Gives files database-like behaviour: ACID transactions, UPDATE/MERGE/DELETE, time travel, schema enforcement. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Transaction log** | The `_delta_log` folder of JSON/checkpoint files recording every change to a Delta table. | The source of truth for which files make up each table version — enables ACID and time travel. |
| **Time travel** | Querying a table as it was at an earlier version or timestamp. | Auditing, reproducing reports, recovering from mistakes (with RESTORE). |
| **ACID** | Atomic, Consistent, Isolated, Durable — guarantees that a write fully happens or not at all, and readers never see half-written data. | Reliable tables even with many writers and failures. |
| **Lineage** | An automatic record of which tables, columns, jobs and notebooks data flowed through. | Impact analysis, debugging bad data, compliance audits. |
| **Lakehouse** | Data-lake storage + warehouse reliability (via Delta Lake) + one governance layer (Unity Catalog). | One copy of data serving BI, data engineering and AI together. |
<!-- terms:end -->
