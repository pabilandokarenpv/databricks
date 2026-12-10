# 00 — Foundations: General Data Engineering (Learn These First)

These docs teach the **vendor-neutral** ideas that both Databricks exams silently assume. They
don't teach Databricks features — they teach the concepts the features implement. If you already
work as a data engineer, skim each "Exam Tips" section and move on; if you don't, read them in
order before opening anything in [`01-databricks-fundamentals/`](../01-databricks-fundamentals/README.md).

```mermaid
flowchart LR
    F1[01 What is DE] --> F2[02 Storage & formats] --> F3[03 Warehouse / lake / lakehouse]
    F3 --> F4[04 Data modeling]
    F1 --> F5[05 SQL] --> F6[06 Python] --> F7[07 Distributed computing & Spark]
    F7 --> F8[08 Batch, streaming & CDC]
    F4 --> F9[09 Quality, governance & security]
    F6 --> F10[10 DevOps & CI/CD]
    F3 --> F11[11 Cloud fundamentals]
    F8 & F9 & F10 & F11 --> KB[01-databricks-fundamentals]
```

Read top to bottom: each arrow means "the right-hand doc uses terms defined in the left-hand doc".

| # | Doc | You'll be able to… | Feeds exam sections |
|---|---|---|---|
| 01 | [What is data engineering](01-what-is-data-engineering.md) | Speak the vocabulary: ETL/ELT, incremental, idempotent, freshness, lineage | All |
| 02 | [Data storage & file formats](02-data-storage-and-file-formats.md) | Explain columnar vs row, Parquet internals, small files, partitioning | Assoc 2, 6 · Pro 2, 5, 9 |
| 03 | [Warehouse vs lake vs lakehouse](03-warehouse-lake-lakehouse.md) | Explain what a table format adds; ACID; Delta vs Iceberg | Assoc 1 · Pro 2, 9 |
| 04 | [Data modeling](04-data-modeling.md) | Design star schemas, pick grain, choose SCD Type 1 vs 2 | Assoc 3 · Pro 1.7, 9 |
| 05 | [SQL for data engineering](05-sql-for-data-engineering.md) | Read/write joins, unions, window functions, MERGE, null handling | Assoc 3 · Pro 3 |
| 06 | [Python for data engineering](06-python-for-data-engineering.md) | Read PySpark, know driver vs executor, structure a testable project | Assoc 2–3 · Pro 1 |
| 07 | [Distributed computing & Spark](07-distributed-computing-and-spark.md) | Explain partitions, shuffles, skew, spill, broadcast joins, AQE | Assoc 3.5, 6 · Pro 5, 8 |
| 08 | [Batch, streaming & CDC](08-batch-streaming-and-cdc.md) | Pick an ingestion pattern; explain watermarks, checkpoints, CDC | Assoc 2 · Pro 1, 2 |
| 09 | [Quality, governance & security](09-data-quality-governance-security.md) | Explain quality actions, RBAC vs ABAC, PII techniques, GDPR erasure | Assoc 3.7, 7 · Pro 3.4, 6, 7 |
| 10 | [DevOps & CI/CD for data](10-devops-and-cicd-for-data.md) | Explain branching, PRs, environments, IaC, test pyramid | Assoc 5 · Pro 1, 8 |
| 11 | [Cloud fundamentals](11-cloud-fundamentals-for-databricks.md) | Map S3/ADLS/GCS, IAM, VPC, DBUs to Databricks concepts | Assoc 1, 7 · Pro 2, 5 |

**Done with foundations when:** you can explain, without notes, (1) why a shuffle is expensive,
(2) what a watermark does, (3) the difference between SCD Type 1 and 2, (4) why Parquet beats CSV
for analytics, and (5) why production code should never be edited directly in prod.

Next: [`01-databricks-fundamentals/`](../01-databricks-fundamentals/README.md).
