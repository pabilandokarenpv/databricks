# Extra explained diagrams attached to exam-bank questions by stem prefix (keeps question files compact).
D = {
# ---------------- Professional bank 2
"A bundle must deploy a job whose tasks are generated from a YAML list of 60 tables": (
 "flowchart LR\n  M[\"tables.yml (60 entries)\"] --> P[\"resources/jobs.py<br/>(Python for bundles)\"] --> J[\"job with 60 tasks\"]\n  P -->|\"databricks bundle deploy\"| W[(workspace)]",
 "The metadata file is the single source of truth; Python bundle code expands it into tasks at deploy time, so adding a table is a one-line metadata change."),
"A production Auto Loader pipeline must alert when unexpected fields appear": (
 "flowchart LR\n  F[\"file with extra field\"] --> AL[\"Auto Loader (rescue)\"] --> B[(bronze)]\n  B --> R[\"_rescued_data IS NOT NULL\"] --> A[\"alert / expectation metric\"]",
 "Rescue mode never stops ingestion; the rescued column becomes the monitoring signal that the contract drifted."),
"An AUTO CDC flow receives a delete event for a key and, two minutes later": (
 "sequenceDiagram\n  participant S as source events\n  participant T as target (SCD1)\n  S->>T: seq 5 UPDATE k1\n  S->>T: seq 7 DELETE k1 (tombstone kept)\n  S->>T: seq 6 UPDATE k1 (late)\n  Note over T: seq 6 < 7 so the late update is ignored and k1 stays deleted",
 "Tombstones remember the delete's sequence number for a period, so older late events can't resurrect the row."),
"A streaming query writes to a Delta table using `foreachBatch`. To ensure the Delta write itself is idempotent": (
 "flowchart LR\n  B[\"batch_id 42\"] --> W[\"write(txnAppId='orders_job', txnVersion=42)\"] --> D[(Delta)]\n  R[\"replay of batch 42\"] --> W2[\"same txnAppId/txnVersion\"] -->|\"skipped: already committed\"| D",
 "Delta records the (appId, version) pair; a replay with the same pair is recognized and not written twice."),
"Two jobs must run in sequence, but are owned by different teams": (
 "flowchart LR\n  subgraph A[\"Team A job\"]\n    a1[ingest] --> a2[publish]\n  end\n  subgraph B[\"Team B job\"]\n    b1[consume] --> b2[report]\n  end\n  a2 -->|\"Run Job task OR table update trigger\"| b1",
 "Each team deploys its own job; the link is either an explicit Run Job task or a data-driven trigger on A's output table."),
"Avro messages in Kafka use a Confluent Schema Registry": (
 "flowchart LR\n  K[[\"Kafka value: magic byte + schema id + Avro\"]] --> F[\"from_avro(value, registry options)\"] --> S[\"typed columns\"]\n  SR[(Schema Registry)] -.-> F",
 "The registry supplies the writer schema referenced by the message's schema id so Spark can decode the binary Avro payload."),
"A data provider wants to share an ML model and a notebook demonstrating usage": (
 "flowchart LR\n  P[\"Provider metastore\"] --> SH[\"Share: model + notebook + tables\"]\n  SH -->|D2D| R[\"Recipient metastore (catalog from share)\"]\n  SH -.->|\"D2O: tables only\"| X[\"pandas / BI clients\"]",
 "Only Databricks-to-Databricks sharing carries non-table assets such as models, notebooks, and volumes."),
"An analyst wants the percentage of each category's revenue relative to the total revenue": (
 "flowchart LR\n  R1[\"cat A: 50\"] --> T[\"SUM(revenue) OVER () = 200\"]\n  R2[\"cat B: 150\"] --> T\n  T --> P1[\"A: 25%\"] & P2[\"B: 75%\"]",
 "An empty window spans all rows, so every row can divide by the same grand total without a separate join."),
"Which approach detects records that changed between yesterday's and today's full snapshots": (
 "flowchart LR\n  Y[\"yesterday: key, hash\"] --> J{\"FULL OUTER JOIN on key\"}\n  T[\"today: key, hash\"] --> J\n  J --> I[\"only today → insert\"]\n  J --> D[\"only yesterday → delete\"]\n  J --> U[\"both, hash differs → update\"]",
 "Hashing business columns turns row comparison into cheap key+hash comparison, classifying every key in one pass."),
"A query profile shows 'Time spent' dominated by scheduling with many very small tasks": (
 "flowchart LR\n  B[\"before: 120,000 files × 1 MB\"] --> O[\"OPTIMIZE / auto compaction\"] --> A[\"after: ~120 files × 1 GB\"]",
 "Fewer, larger files mean fewer tasks and less per-file overhead, so the scan time is dominated by useful reading."),
"Which is an example of crypto-shredding for right-to-erasure?": (
 "flowchart LR\n  D[\"PII encrypted with key_C42\"] --> K[(key vault)]\n  E[\"erasure request C42\"] --> X[\"delete key_C42\"] --> U[\"ciphertext unrecoverable everywhere\"]",
 "Deleting one key makes every encrypted copy (including backups) unreadable, without hunting each copy down."),
"An incident started at 02:13. Which combination best reconstructs what happened?": (
 "flowchart LR\n  T[\"job_run_timeline: failures from 02:13\"] --> R[\"incident timeline\"]\n  A[\"access.audit: grant revoked 02:11\"] --> R\n  L[\"task logs: PERMISSION_DENIED\"] --> R",
 "Each source contributes one piece: when runs failed, what changed just before, and the exact error."),
"A streaming job's micro-batch duration steadily increases over days while input rate is stable": (
 "flowchart LR\n  S[\"stateful op without watermark\"] --> G[\"state rows grow every batch\"] --> L[\"longer batches, memory pressure\"]\n  W[\"add/shorten watermark\"] --> E[\"old state evicted\"]",
 "Without eviction, state accumulates forever; a watermark lets the engine drop state that can no longer change."),
# ---------------- Associate bank 2
"A bronze table has a JSON string column `body`.": None,
"Which statement best compares COPY INTO and Auto Loader?": (
 "flowchart LR\n  subgraph C[\"COPY INTO\"]\n    c1[\"SQL command\"] --> c2[\"load history in target table\"]\n  end\n  subgraph A[\"Auto Loader\"]\n    a1[\"streaming source cloudFiles\"] --> a2[\"RocksDB file log in checkpoint\"]\n  end",
 "Both skip already-loaded files; they differ in where that memory lives and how far they scale."),
"A REST API returns deeply nested JSON whose structure changes frequently.": (
 "flowchart LR\n  J[\"JSON v1, v2, v3 shapes\"] --> V[(\"bronze VARIANT column\")]\n  V -->|\"v:path::type\"| S[(typed silver)]",
 "VARIANT accepts every shape without schema errors; silver extracts the stable fields into typed columns."),
"Which code computes total and average order amount per country": (
 "flowchart LR\n  R[\"rows\"] --> G[\"groupBy country\"] --> A[\"agg: sum → total, avg → avg_amount\"] --> O[\"one row per country\"]",
 "Grouping first defines the buckets; agg then reduces each bucket to the named metrics."),
"A broadcast join causes executor out-of-memory errors because the 'small' table grew to 6 GB": (
 "flowchart LR\n  S[\"6 GB table\"] -->|\"broadcast copies to every executor\"| E1[\"exec 1 OOM\"] & E2[\"exec 2 OOM\"]\n  S2[\"shuffle join instead\"] --> OK[\"each executor holds only its partition\"]",
 "Broadcasting multiplies the table by the number of executors; a shuffle join distributes it instead."),
"A scheduled job is configured with the Quartz cron expression": (
 "flowchart LR\n  C[\"0 30 6 * * ?\"] --> S[\"sec 0\"] --> M[\"min 30\"] --> H[\"hour 6\"] --> D[\"every day\"]",
 "Quartz has a seconds field first; reading left to right gives 06:30:00 every day in the configured timezone."),
"Which Jobs UI view best shows how long each task took within a single run": None,
"An external table `ext.sales.raw` is dropped.": (
 "sequenceDiagram\n  participant U as Engineer\n  participant UC as Unity Catalog\n  participant S as s3://sales/raw\n  U->>UC: DROP TABLE ext.sales.raw\n  Note over S: files untouched\n  U->>UC: CREATE TABLE ext.sales.raw LOCATION 's3://sales/raw'\n  UC->>S: register path, read existing files",
 "External tables only point at storage; dropping and re-creating the pointer re-exposes the same files."),
"Which principal type should be used for production pipelines and jobs": (
 "flowchart LR\n  H[\"human user\"] -.->|\"leaves company → jobs break\"| X[\"❌\"]\n  SP[\"service principal\"] --> J[\"jobs, pipelines, CI/CD\"] --> OK[\"✅ stable identity\"]",
 "Automation identities outlive employees and can be granted exactly the privileges the workload needs."),
# ---------------- Associate bank 3
"Which statement about job clusters (classic jobs compute) shared across tasks is correct?": (
 "flowchart LR\n  JC[\"job cluster 'main'\"] --> T1[task 1] & T2[task 2] & T3[task 3]\n  T3 --> E[\"run ends → cluster terminates\"]",
 "Tasks that reference the same job cluster key reuse it within the run, avoiding repeated startup."),
"Which `databricks.yml` snippet correctly declares a variable with a default and overrides it in prod?": (
 "flowchart LR\n  V[\"variables.schema.default = dev_sales\"] --> D[\"-t dev → dev_sales\"]\n  O[\"targets.prod.variables.schema = prod_sales\"] --> P[\"-t prod → prod_sales\"]",
 "The default applies everywhere unless a target overrides it."),
"Which is the correct hierarchy level to grant `SELECT` if a group should read exactly one table": (
 "flowchart TB\n  C[\"catalog: USE CATALOG\"] --> S[\"schema: USE SCHEMA\"] --> T[\"table: SELECT ✅\"]\n  S --> O[\"other tables: no SELECT ⛔\"]",
 "Granting at the table level scopes data access precisely while traversal privileges let the group reach it."),
"A table has a row filter that references a mapping table `sec.user_regions`.": (
 "flowchart LR\n  U[\"analyst (no access to mapping)\"] --> Q[\"SELECT * FROM orders\"] --> F[\"row filter fn (DEFINER rights)\"] --> M[(sec.user_regions)]\n  F --> R[\"only permitted rows\"]",
 "The filter function reads the mapping table with its owner's rights; the analyst only needs access to the protected table."),
"A downstream job reads silver's Change Data Feed with Structured Streaming": None,
# ---------------- Professional bank 3
"Which code defines a materialized view in a Python declarative pipeline?": (
 "flowchart LR\n  A[\"@dp.table + readStream\"] --> ST[\"streaming table\"]\n  B[\"@dp.materialized_view + read\"] --> MV[\"materialized view\"]\n  C[\"@dp.temporary_view\"] --> TV[\"pipeline-scoped view\"]",
 "The decorator plus the read type decide what kind of dataset the pipeline creates."),
"Which output mode and sink pattern fits a streaming job that maintains running totals per merchant": (
 "flowchart LR\n  S[[\"stream\"]] --> AGG[\"groupBy merchant sum\"] -->|\"update mode\"| FB[\"foreachBatch\"] --> M[\"MERGE into gold.totals\"]",
 "Update mode emits only changed totals per batch; MERGE upserts them into the Delta table."),
"Which grant allows a data engineering group to create external tables only in": (
 "flowchart LR\n  SC[\"storage credential\"] --> EL[\"external location<br/>s3://acme-landing/finance/\"] --> G[\"GRANT CREATE EXTERNAL TABLE → finance_eng\"]\n  EL2[\"other paths\"] -.->|\"no grant\"| X[\"⛔\"]",
 "Scoping the external location to the finance prefix and granting only there confines where tables can be registered."),
"A research dataset includes age, ZIP, and gender.": (
 "flowchart LR\n  R[\"age 37, ZIP 94107, F\"] --> G[\"age 30-39, ZIP 941**, F\"] --> K[\"group size ≥ k\"]\n  K -->|\"rare combos\"| S[\"suppress\"]",
 "Coarsening quasi-identifiers until each combination covers many people reduces re-identification risk while preserving analysis."),
"A job with 12 tasks failed at task 7.": (
 "flowchart LR\n  t6[\"1–6 ✅\"] --> t7[\"7 ❌\"] --> t8[\"8\"] --> t9[\"9 (flaky)\"] --> t10[\"10–12\"]\n  R[\"repair: select 7, 8, 10–12\"] -.-> t7",
 "Repair lets you choose the subset to re-run, reusing successful upstream results."),
# ---------------- Associate bank 1
"A bank must ingest from an on-premises SQL Server with inserts, updates, and deletes": None,
"Which statement about Auto Loader's checkpoint is correct?": (
 "flowchart LR\n  AL[\"Auto Loader\"] <--> CK[(\"checkpoint<br/>offsets + RocksDB file log\")]\n  AL --> T[(table)]\n  X[\"restart\"] -.-> CK",
 "On restart the stream reads the checkpoint to know which files are done; deleting it means starting over."),
"A job is triggered by file arrival. A burst of uploads causes many runs to overlap": (
 "flowchart LR\n  F1[\"file 1\"] --> Q{\"max concurrent runs = 1<br/>queueing on\"}\n  F2[\"file 2\"] --> Q\n  Q --> R1[\"run 1\"] --> R2[\"run 2 (queued until run 1 ends)\"]",
 "Queueing serializes runs so a burst of triggers doesn't produce overlapping executions."),
# ---------------- Professional bank 1
"A team still schedules weekly `OPTIMIZE` and daily `VACUUM` on UC managed tables": (
 "flowchart LR\n  M[\"manual OPTIMIZE/VACUUM jobs\"] -.->|\"remove\"| X[\"❌ duplicate work\"]\n  PO[\"predictive optimization\"] --> H[(\"operations history system table\")]",
 "Once predictive optimization is on, manual maintenance only adds cost; verify its work in the history table."),
"Which statement about statistics collection for data skipping in Delta is correct?": (
 "flowchart LR\n  C1[\"cols 1–32: stats ✅\"] --> SK[\"data skipping\"]\n  C45[\"col 45: no stats ⛔\"] -.-> NS[\"full scan\"]\n  CFG[\"dataSkippingStatsColumns\"] --> C45",
 "Only columns with collected min/max statistics can drive file skipping."),
"Which pairing correctly matches technique to GDPR status?": (
 "flowchart LR\n  H[\"salted hash\"] --> P[\"pseudonymous → personal data\"]\n  T[\"token / encryption\"] --> P\n  G[\"robust generalization / aggregation\"] --> A[\"can be anonymous\"]",
 "If data can be linked back to a person (with a salt, vault, or key), it remains personal data."),
}
