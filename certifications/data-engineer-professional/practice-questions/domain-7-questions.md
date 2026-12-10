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
