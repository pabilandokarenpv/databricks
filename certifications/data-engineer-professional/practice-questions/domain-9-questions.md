# Professional — Section 9: Data Modeling — Practice Questions (3)

Covers [Section 9 (5%)](../domain-9-data-modeling/README.md). Each question is followed immediately by the correct answer, why it's right, and why every other option is wrong. Work them right after studying the section; a miss means re-read the linked doc.

---

## Question 1

*(Section 9: Data Modeling (5%))*

A 60 TB clickstream table (one row per event) is mostly queried for date ranges and specific `user_id`s. How should the physical layout be designed?

A) No layout optimization; rely on caching
B) Partition by event_ts (second granularity)
C) Avoid partitioning on user_id; use liquid clustering on (user_id, event_date) (or partition by event_date only if very large and always date-filtered) and rely on compaction for balanced file sizes
D) Partition by user_id and event_ts

**Correct Answer: C**

**Why correct:** Align partitioning with the time grain only if needed, cluster on access-pattern columns, and keep files balanced via compaction.

**Why the others are wrong:**
- **A** — Caching doesn't fix scan inefficiency at this scale.
- **B** — Second-level partitions are far too fine.
- **D** — High-cardinality partitions explode file counts.

Reference: [medallion-and-dimensional-modeling.md](../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [Section 9 guide](../domain-9-data-modeling/README.md)

---

## Question 2

*(Section 9: Data Modeling (5%))*

Five dashboards compute 'Gross Margin %' differently, producing conflicting numbers. Leadership wants one governed definition usable by dashboards and Genie at any grain. What should be built?

A) A Unity Catalog metric view defining Gross Margin % as a measure (computed from base sums), queried with MEASURE()
B) A materialized view with a pre-computed margin per day that dashboards average
C) A view per dashboard
D) A shared spreadsheet with the formula

**Correct Answer: A**

**Why correct:** Metric views define measures once and compute them correctly at query time for any grouping, avoiding average-of-averages errors.

**Why the others are wrong:**
- **B** — Averaging daily percentages gives wrong results at other grains.
- **C** — Multiple views perpetuate divergence.
- **D** — Spreadsheets aren't enforced.

Reference: [medallion-and-dimensional-modeling.md](../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [Section 9 guide](../domain-9-data-modeling/README.md)

---

## Question 3

*(Section 9: Data Modeling (5%))*

A star schema needs a pre-aggregated daily sales fact (day × store × product) read by hundreds of dashboard queries, kept correct when silver order lines receive corrections. Which object fits?

A) A materialized view at the declared daily grain, refreshed on schedule
B) A temporary view
C) A standard view over silver
D) A streaming table reading silver as append-only

**Correct Answer: A**

**Why correct:** MVs persist pre-aggregated facts and refresh to reflect source changes.

**Why the others are wrong:**
- **B** — Temporary views aren't persisted or shared.
- **C** — Views recompute per query.
- **D** — Streaming tables don't reflect corrections.

Reference: [medallion-and-dimensional-modeling.md](../../../01-databricks-fundamentals/modeling/medallion-and-dimensional-modeling.md) · [Section 9 guide](../domain-9-data-modeling/README.md)

---

<!-- visuals:start -->
---

## Visual review — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Medallion architecture — bronze → silver → gold

![Medallion architecture: bronze, silver, gold layers](https://docs.databricks.com/aws/en/assets/images/medallion-architecture-15e2d57ad70d28b1701dda4f7271d862.png)

*Source: [Databricks docs — lakehouse/medallion](https://docs.databricks.com/aws/en/lakehouse/medallion)*

**How to read it, step by step**

1. **Left: sources** (batch files, streams, databases) land in **bronze**: raw data kept as-is, with ingestion metadata, full history.
2. **Silver**: cleaned, de-duplicated, type-cast, joined and conformed — the trustworthy "single version of the facts".
3. **Gold**: business-level aggregates and dimensional models built for a specific use (dashboards, ML features, reports).
4. **Right: consumers** — BI/reporting, data science/ML, streaming analytics — mostly read gold (sometimes silver).

**What it means for you:** Each layer raises quality one step and has one job. Because bronze keeps the raw data, you can always rebuild silver and gold when logic changes — no need to re-extract from the source.

**Exam angle:** Associate §3 / Professional §9: where should de-duplication, type casting and joins happen? → **silver**. Aggregates for BI? → **gold**. Raw, append-only, replayable? → **bronze**.

### Figure 2 — Metric views — define a metric once, use it everywhere

![Diagram showing that metric views are defined on source tables and consumed by many interfaces](https://docs.databricks.com/aws/en/assets/images/what-is-e47897bcd7c9a7a16b119c3b1857ee42.png)

*Source: [Databricks docs — metric-views](https://docs.databricks.com/aws/en/metric-views/)*

**How to read it, step by step**

1. **Bottom:** source tables (facts and dimensions).
2. **Middle:** a **metric view** (YAML definition in Unity Catalog) declares *dimensions* (things you group by) and *measures* (aggregations such as `SUM(revenue)`).
3. **Top:** consumers — SQL (`MEASURE(revenue)`), AI/BI dashboards, Genie, external BI tools — all get the same number.

**What it means for you:** Stops the "three dashboards, three definitions of revenue" problem. Measures are aggregated correctly at whatever grain the query asks for.

**Exam angle:** Professional §9: semantic layer → **metric views**, queried with `MEASURE()`.
<!-- visuals:end -->

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Partition (Spark)** | A chunk of data that one task processes. (Also: a folder-per-value layout of table files.) | Parallelism — more partitions means more tasks can run at once; too many tiny ones add overhead. |
| **Liquid clustering** | Delta's way of physically grouping rows with similar key values, adjustable at any time. | Lets queries skip files that can't match a filter — replaces partitioning and Z-ORDER for most tables. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Medallion architecture** | Organizing tables in layers: bronze (raw), silver (cleaned/joined), gold (business-ready aggregates). | Clear quality stages; easy to reprocess from raw; each layer has a clear owner and purpose. |
| **Dashboard** | Visual reports of charts built on queries (AI/BI dashboards). | Sharing insights with business users. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Genie** | Ask-in-plain-English interface that writes SQL against curated tables. | Self-service answers for non-SQL users. |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Metric view** | A Unity Catalog object defining business metrics (measures and dimensions) once. | Consistent numbers across dashboards, Genie and SQL. |
<!-- terms:end -->
