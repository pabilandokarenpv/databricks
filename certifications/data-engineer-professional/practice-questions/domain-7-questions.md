# Professional — Section 7: Data Governance — Practice Questions (3)

Covers [Section 7 (5%)](../domain-7-data-governance/README.md). Each question is followed immediately by the correct answer, why it's right, and why every other option is wrong. Work them right after studying the section; a miss means re-read the linked doc.

---

## Question 1

*(Section 7: Data Governance (5%))*

A platform team grants `SELECT ON CATALOG prod TO data_scientists`. Six months later, a new schema `prod.hr` with salary tables is created. What can data scientists do?

A) Nothing, because grants don't apply to future objects
B) Only read HR tables after a metastore admin re-runs the grant
C) Modify HR tables
D) Read the new HR tables (with USE privileges), because catalog-level grants are inherited by future schemas and tables

**Correct Answer: D**

**Why correct:** Privileges on a container inherit to all current and future children, which can unintentionally expose new data.

**Why the others are wrong:**
- **A** — Inheritance includes future objects.
- **B** — No re-grant is needed — that's the risk.
- **C** — SELECT doesn't grant MODIFY.

Reference: [privileges-and-access-control.md](../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 7 guide](../domain-7-data-governance/README.md)

---

## Question 2

*(Section 7: Data Governance (5%))*

Users struggle to find the authoritative revenue table among dozens of similar ones. What should the data team do in Unity Catalog to improve discoverability?

A) Add descriptive table/column comments and tags (e.g., domain, tier, certified), and mark deprecated tables accordingly
B) Grant ALL PRIVILEGES to everyone so they can explore
C) Move the table to the default schema
D) Rename all other tables randomly

**Correct Answer: A**

**Why correct:** Comments and tags power search and understanding; certification/deprecation steer users to trusted assets.

**Why the others are wrong:**
- **B** — Over-granting is a security problem, not discoverability.
- **C** — Location doesn't convey trust or meaning.
- **D** — Random names hurt discoverability.

Reference: [lineage-tags-and-discovery.md](../../../01-databricks-fundamentals/unity-catalog/lineage-tags-and-discovery.md) · [Section 7 guide](../domain-7-data-governance/README.md)

---

## Question 3

*(Section 7: Data Governance (5%))*

An analyst has SELECT granted directly on `prod.sales.orders`, but SELECT is also granted on the schema `prod.sales` to their group. The admin runs `REVOKE SELECT ON TABLE prod.sales.orders FROM analyst`. Can the analyst still read the table?

A) No — revoke removes all privileges in the catalog
B) Only for 7 days
C) No — table-level revoke overrides schema grants
D) Yes — the schema-level grant to their group is still inherited

**Correct Answer: D**

**Why correct:** REVOKE removes only the direct grant; inherited privileges from the schema (via the group) still apply.

**Why the others are wrong:**
- **A** — REVOKE affects only the specified privilege on the specified object.
- **B** — No time-based behaviour exists.
- **C** — Revokes don't override inherited grants.

Reference: [privileges-and-access-control.md](../../../01-databricks-fundamentals/unity-catalog/privileges-and-access-control.md) · [Section 7 guide](../domain-7-data-governance/README.md)

---

<!-- visuals:start -->
---

## Visual review — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Unity Catalog lineage graph — overview

![Lineage overview](https://docs.databricks.com/aws/en/assets/images/uc-lineage-overview-96ca9004e65531e65b9dfdb4f30473d6.png)

*Source: [Databricks docs — data-governance/unity-catalog/data-lineage](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)*

**How to read it, step by step**

1. Open a table in **Catalog Explorer → Lineage → See lineage graph**.
2. **Nodes** are tables, views, ML model versions, external assets and file paths; **edges** show data flowing from upstream (left) to downstream (right).
3. Expand a node with **+** to walk further up or down the chain.

**What it means for you:** Lineage is captured **automatically** from queries run on Unity Catalog — no annotations needed. It answers "what breaks if I change this table?" and "where did this number come from?"

**Exam angle:** Associate §7 / Professional §7: lineage is automatic for Unity Catalog workloads, down to **column level**; queryable through `system.access.table_lineage` / `column_lineage`.

### Figure 2 — Reference flow — Databricks-to-Databricks sharing

![Consume shared data from Databricks for Databricks on AWS](https://docs.databricks.com/aws/en/assets/images/aws-ref-arch-d2d-sharing-c6f63bc6e5f9e0a005d4e57f619cba31.png)

*Source: [Databricks docs — lakehouse-architecture/reference#consume-shared-data-from-databricks](https://docs.databricks.com/aws/en/lakehouse-architecture/reference#consume-shared-data-from-databricks)*

**How to read it, step by step**

1. Provider and recipient are both Unity Catalog-enabled workspaces — possibly different accounts, regions or clouds.
2. The recipient is identified by its **metastore sharing identifier** (no token file).
3. The recipient mounts the share as a **catalog** and queries it like local tables; notebooks, volumes and models can be shared too.

**What it means for you:** D2D sharing is the most secure form: identity-based, auditable on both sides, and supports more asset types.

**Exam angle:** Exam keyword: *"recipient also uses Databricks with Unity Catalog"* → **Databricks-to-Databricks** sharing (sharing identifier), and cross-region sharing may incur egress cost.
<!-- visuals:end -->

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Metastore** | The top-level Unity Catalog container for one region; holds catalogs. | Workspaces in a region attach to it so they share the same governed data. |
| **Privilege / GRANT** | A permission (e.g. `SELECT`, `MODIFY`, `USE CATALOG`) given to a user, group or service principal with `GRANT`. | Controls who can see or change which data. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Unity Catalog** | Databricks' central catalog and security layer for all data and AI assets. | One place for permissions, auditing, lineage and discovery across every workspace. |
| **Lineage** | An automatic record of which tables, columns, jobs and notebooks data flowed through. | Impact analysis, debugging bad data, compliance audits. |
<!-- terms:end -->
