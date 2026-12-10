# Cloud Fundamentals for Databricks — Object Storage, Identity, Networking, Regions, Cost

> **Appears in:** Foundation for [Associate](../certifications/data-engineer-associate/README.md) Section 1 (platform/compute, cost models), Section 7 (external tables/locations) and [Professional](../certifications/data-engineer-professional/README.md) Sections 2 (cloud storage, message buses) and 5 (cost).

## Definition

Databricks runs **on top of a public cloud** — AWS, Microsoft Azure, or Google Cloud. The cloud
provides the raw building blocks — **object storage** (where your data lives), **virtual
machines** (compute), **networks**, and **identity** — and Databricks orchestrates them. Knowing
the cloud vocabulary explains why Databricks features work the way they do.

## Plain-English Analogy

The cloud is a **city's utilities** — land (storage), power plants (compute), roads (network),
ID cards (identity). Databricks is a **property-management company** that rents the utilities on
your behalf and runs the buildings so your tenants (data teams) never deal with the utility
companies directly.

## Purpose

Exam questions mention S3/ADLS/GCS paths, storage credentials, "the data must stay in our
account", "serverless", and "cost per workload". This doc gives the 20% of cloud knowledge that
explains 80% of those scenarios.

## How It Works

```mermaid
flowchart TB
    subgraph DBX["Databricks account (control plane)"]
        UI[Web UI / APIs]
        JS[Job scheduler]
        UCs[Unity Catalog service]
        SL["Serverless compute plane<br/>(Databricks-managed VMs)"]
    end
    subgraph Cust["Your cloud account"]
        VPC["Your VPC/VNet<br/>classic compute VMs"]
        OS[("Object storage<br/>S3 / ADLS Gen2 / GCS<br/>your tables & files")]
        IAM["IAM role / managed identity /<br/>service account"]
        KMS["Keys (optional CMK)"]
    end
    UI --> JS --> SL
    JS --> VPC
    UCs -->|"storage credential<br/>(assumes IAM role)"| IAM --> OS
    SL --> OS
    VPC --> OS
    KMS -.encrypts.-> OS
```

1. You interact with the **control plane** (UI, REST API) — run by Databricks.
2. When a job runs, compute is launched either in the **serverless compute plane** (Databricks'
   account, starts in seconds) or as **classic compute** VMs inside **your** VPC.
3. Data is read from and written to **your object storage**. Unity Catalog accesses it through a
   **storage credential** that wraps a cloud identity (an AWS IAM role, an Azure managed identity,
   or a GCP service account).
4. Optionally, data is encrypted with **your own keys** (customer-managed keys).

## Key Concepts

### Cloud services name map

| Concept | AWS | Azure | Google Cloud |
|---|---|---|---|
| Object storage | **S3** (`s3://bucket/path`) | **ADLS Gen2** (`abfss://container@account.dfs.core.windows.net/path`) | **GCS** (`gs://bucket/path`) |
| Identity for services | IAM role | Managed identity / service principal (Entra ID) | Service account |
| Private network | VPC | VNet | VPC |
| Key management | KMS | Key Vault | Cloud KMS |
| Message bus / streaming | Kinesis, MSK (Kafka) | Event Hubs | Pub/Sub |
| File-arrival events | S3 event notifications → SQS/SNS | Event Grid → Queue Storage | Pub/Sub notifications |
| Relational DBs (CDC sources) | RDS/Aurora (MySQL, Postgres, SQL Server) | Azure SQL, Database for PostgreSQL/MySQL | Cloud SQL |

> Azure Databricks is a first-party Microsoft service; on AWS and GCP Databricks is bought via the
> marketplace or directly. The **exams are cloud-agnostic** — you won't be asked AWS-specific API
> details, but paths like `s3://` and terms like "IAM role" appear in scenarios.

### Object storage behaviour that shapes Databricks features

| Behaviour | Databricks feature it explains |
|---|---|
| No real directories; listing is slow and paid per request | Auto Loader **file notification** mode / managed file events instead of repeated listing |
| Objects are immutable | Delta writes new files + a log entry; `VACUUM` deletes old files later |
| Strong read-after-write consistency (S3 since 2020) | Simplifies Delta commit protocol |
| Cheap per GB, pay for requests and egress | Keep raw history; avoid cross-region reads; avoid small files |

### Regions, availability zones, egress

- A workspace lives in **one region**; keep storage in the **same region** to avoid latency and
  **egress fees** (data leaving a region/cloud costs money).
- Cross-cloud or cross-region data access is a cost driver → sharing protocols and caching help.

### Identity and access layers

```mermaid
flowchart LR
    U["Human user / group<br/>(SCIM-synced from IdP: Okta, Entra ID)"] --> WS[Databricks workspace]
    SP["Service principal<br/>(for jobs, CI/CD)"] --> WS
    WS --> UC["Unity Catalog privileges<br/>(GRANT on catalog/schema/table)"]
    UC --> SC["Storage credential<br/>(cloud IAM role)"]
    SC --> Data[(Cloud storage)]
```

Users never get cloud storage keys; they get Unity Catalog privileges, and UC uses its own
credential to reach storage. That separation is why **external locations** and **storage
credentials** exist (covered in [`object-model-and-securables.md`](../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md)).

### Networking (awareness level)

- **Classic compute** runs in your VPC — you control subnets, security groups, private endpoints.
- **Serverless compute** runs in Databricks' account; network rules (network connectivity configs,
  private connectivity) govern what it can reach.
- **Private Link / Private Service Connect** keep traffic off the public internet.

### Cost model in cloud terms

```mermaid
flowchart LR
    A["Your bill"] --> B["Databricks DBUs<br/>(per second of compute × DBU rate<br/>by compute type & tier)"]
    A --> C["Cloud VM cost<br/>(classic compute only — VMs in your account)"]
    A --> D["Cloud storage<br/>(GB-month + requests)"]
    A --> E["Network egress"]
```

- A **DBU** (Databricks Unit) is a normalized unit of processing capability billed per second.
  Rates differ by compute type: **jobs compute** is cheaper than **all-purpose compute** for the
  same work; **serverless** DBU rates include the VM cost (no separate cloud VM bill).
- **Spot/preemptible** instances lower classic compute VM cost but can be reclaimed.
- Usage is queryable in the **`system.billing.usage`** system table (Professional 4.1).

## Use Cases

- Landing zone bucket `s3://acme-raw/` registered as an **external location**; finance's managed
  tables live in a managed storage location for the `finance` catalog.
- Kafka on MSK / Event Hubs as streaming source.
- File notification ingestion using S3 events → SQS (set up automatically by Auto Loader /
  managed file events).

## When NOT to (pitfalls)

- Don't give users direct bucket credentials or mount buckets with shared keys — legacy and
  ungoverned; use Unity Catalog external locations and volumes.
- Don't put storage in a different region from compute.

## Why It's Important

- **Exam:** Associate 1.2 asks you to choose compute "based on characteristics, limitations, and
  cost models"; Section 7.1 managed vs external tables rests on storage concepts; Professional 2.1
  names Kafka, Kinesis, Pub/Sub and cloud storage sources.

## Hands-on Lab

In Free Edition (serverless, managed storage) you won't touch cloud IAM — instead, run
`SELECT * FROM system.billing.usage LIMIT 20` (if available in your edition) or inspect a table
with `DESCRIBE DETAIL` and look at its `location`. Read the
[Free Edition notes](../labs/README.md) for what's available.

## Exam Tips

- "Data must stay in our own cloud account and network" → **classic compute** in your VPC (or
  serverless with appropriate network controls — read the scenario).
- "Fastest startup, no infrastructure management" → **serverless**.
- "Scheduled production workload, cheapest classic option" → **jobs compute**, not all-purpose.
- Users should never receive cloud keys — **storage credentials + external locations** mediate.

## Related Terms

[Architecture: control & compute plane](../01-databricks-fundamentals/platform/architecture-control-and-compute-plane.md) ·
[Compute options & cost](../01-databricks-fundamentals/platform/compute-options.md) ·
[UC object model](../01-databricks-fundamentals/unity-catalog/object-model-and-securables.md) ·
[System tables](../01-databricks-fundamentals/observability/system-tables.md)
