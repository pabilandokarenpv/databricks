# Professional — Section 2: Data Ingestion & Acquisition — Practice Questions (7)

Covers [Section 2 (12%)](../domain-2-data-ingestion-and-acquisition/README.md). Each question is followed immediately by the correct answer, why it's right, and why every other option is wrong. Work them right after studying the section; a miss means re-read the linked doc.

---

## Question 1

*(Section 2: Data Ingestion & Acquisition (12%))*

A Kafka topic carries Avro-encoded order events registered in a schema registry. Ingestion must be incremental and exactly-once into a Delta bronze table. Which approach is correct?

A) COPY INTO from the Kafka topic
B) Lakehouse Federation to Kafka
C) Auto Loader with `cloudFiles.format = 'avro'` pointing at the broker
D) Structured Streaming `format('kafka')` with offsets tracked in a checkpoint, decoding the Avro `value` (e.g., `from_avro` with the registry schema), writing to Delta

**Correct Answer: D**

**Why correct:** Kafka is a message bus read by the Kafka streaming source; offsets in the checkpoint plus the Delta sink give exactly-once results; Avro values must be decoded.

**Why the others are wrong:**
- **A** — COPY INTO loads files from storage.
- **B** — Federation targets databases/catalogs.
- **C** — Auto Loader reads files from storage, not brokers.

Reference: [lakeflow-connect.md](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 2

*(Section 2: Data Ingestion & Acquisition (12%))*

Upstream `silver.accounts` (a Delta table with Change Data Feed enabled) receives updates and deletes. A downstream pipeline must maintain `gold.accounts_current` incrementally with SCD Type 1 semantics. Which source and flow should be used?

A) Recompute `gold.accounts_current` with CTAS daily
B) Use COPY INTO from the table's storage path
C) Stream `silver.accounts` without CDF using `STREAM(silver.accounts)`
D) Read the change feed (`readChangeFeed`) as the source and apply it with AUTO CDC using `_commit_version` as the sequence and `_change_type = 'delete'` for deletes

**Correct Answer: D**

**Why correct:** CDF exposes row-level inserts/updates/deletes with commit ordering, which AUTO CDC can apply incrementally (filtering out pre-images).

**Why the others are wrong:**
- **A** — Full recompute isn't incremental.
- **B** — COPY INTO loads files, not table changes.
- **C** — A plain stream fails or ignores non-append changes.

Reference: [auto-cdc-and-scd.md](../../../01-databricks-fundamentals/pipelines/auto-cdc-and-scd.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 3

*(Section 2: Data Ingestion & Acquisition (12%))*

A Lakeflow Connect SQL Server connector must capture inserts, updates, and deletes. Which source-side setting is required?

A) Enable change data capture or change tracking on the database and tables
B) Turn on query store
C) Add a ROWVERSION column only
D) Enable SQL Server Agent jobs that export CSVs

**Correct Answer: A**

**Why correct:** The SQL Server managed connector reads changes from CDC or change tracking.

**Why the others are wrong:**
- **B** — Query store tracks query performance.
- **C** — A ROWVERSION column doesn't capture deletes or provide the connector's change stream.
- **D** — CSV exports aren't CDC.

Reference: [lakeflow-connect.md](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 4

*(Section 2: Data Ingestion & Acquisition (12%))*

A Postgres CDC ingestion gateway was down for four days for network maintenance. On restart, the connector reports that required WAL is no longer available. What happened and how is it prevented?

A) The Delta target table was vacuumed; disable VACUUM
B) WAL needed by the replication slot was removed (retention/slot limits), forcing a re-snapshot; ensure WAL retention and slot settings cover expected gateway downtime and monitor slot lag
C) The pipeline was in development mode; switch to production
D) The UC connection expired; recreate the catalog

**Correct Answer: B**

**Why correct:** Logical replication depends on WAL retained for the slot; if it's gone, changes can't be streamed and a full snapshot is needed.

**Why the others are wrong:**
- **A** — Target VACUUM doesn't affect source WAL.
- **C** — Pipeline mode doesn't affect source WAL retention.
- **D** — Connections don't expire like this.

Reference: [lakeflow-connect.md](../../../01-databricks-fundamentals/ingestion/lakeflow-connect.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 5

*(Section 2: Data Ingestion & Acquisition (12%))*

A data provider wants to share a live table with a partner who uses Power BI and pandas but has no Databricks account. The partner must not receive a copy via files. What should the provider use?

A) Lakehouse Federation from the partner's side
B) OpenSharing Databricks-to-Databricks with the partner's metastore ID
C) A Clean Room
D) OpenSharing Databricks-to-Open (open sharing) with a recipient credential (token-based or OIDC federation)

**Correct Answer: D**

**Why correct:** Databricks-to-Open sharing serves non-Databricks clients through open connectors using recipient credentials.

**Why the others are wrong:**
- **A** — Federation queries external databases, not shares.
- **B** — D2D requires the recipient to have a Unity Catalog metastore.
- **C** — Clean rooms are for privacy-safe joint computation, not simple live sharing.

Reference: [sharing-federation-and-clean-rooms.md](../../../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 6

*(Section 2: Data Ingestion & Acquisition (12%))*

A recipient on Databricks wants to consume a shared table incrementally with Structured Streaming and read its Change Data Feed. What must the provider do?

A) Grant the recipient MODIFY on the share
B) Share only the latest partition
C) Add the table to the share `WITH HISTORY` (and have CDF enabled on the source table)
D) Share a view of the table

**Correct Answer: C**

**Why correct:** Sharing with history exposes the table's history to recipients, enabling time travel, streaming, and CDF reads.

**Why the others are wrong:**
- **A** — Recipients are read-only.
- **B** — Partition filters restrict data; they don't enable streaming.
- **D** — Views don't provide streaming/CDF of the underlying table.

Reference: [sharing-federation-and-clean-rooms.md](../../../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---

## Question 7

*(Section 2: Data Ingestion & Acquisition (12%))*

Analysts need to occasionally join a small reference table that lives in the company's Snowflake account with lakehouse data, under Unity Catalog permissions, without building a pipeline. Credentials must not be shared with analysts. What should be configured?

A) Daily CSV export from Snowflake into a volume
B) A UC connection to Snowflake (credentials stored in the connection) and a foreign catalog, with USE/SELECT granted to analysts
C) OpenSharing D2D from Snowflake
D) Give analysts the Snowflake password in a notebook

**Correct Answer: B**

**Why correct:** Lakehouse Federation uses connections that hold credentials and foreign catalogs governed by UC grants, querying data in place.

**Why the others are wrong:**
- **A** — Exports add pipelines and staleness the team wants to avoid.
- **C** — D2D sharing is between Databricks metastores.
- **D** — Sharing credentials violates governance.

Reference: [sharing-federation-and-clean-rooms.md](../../../01-databricks-fundamentals/unity-catalog/sharing-federation-and-clean-rooms.md) · [Section 2 guide](../domain-2-data-ingestion-and-acquisition/README.md)

---
