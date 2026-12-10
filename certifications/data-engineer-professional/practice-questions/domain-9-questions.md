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
