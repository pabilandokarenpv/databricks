# Databricks Architecture — Account, Workspaces, Control Plane, Compute Plane, Storage

> **Appears in:** [Associate](../../certifications/data-engineer-associate/README.md) Sections 1.1–1.2 · [Professional](../../certifications/data-engineer-professional/README.md) Sections 1.10, 4, 8 (where logs and compute live)

## Definition

Databricks splits into a **control plane** — the backend services Databricks runs (web app,
APIs, job scheduler, Unity Catalog service, notebook storage) — and a **compute plane** — where
your data is actually processed. The compute plane is either **serverless** (in Databricks'
cloud account) or **classic** (VMs launched inside your own cloud account and VPC). Your
table data lives in **cloud object storage**.

## Plain-English Analogy

A **ride-hailing company**. The app, dispatch, and billing (control plane) are run by the
company. The cars (compute) are either the company's own fleet waiting nearby — you tap and it's
there (**serverless**) — or your own car that the company's driver drives for you on your
property (**classic**). Your luggage (data) always stays in your own garage (your storage).

## Purpose

Separating control from compute lets Databricks manage the hard platform pieces centrally while
data processing happens close to your data — either fully managed (serverless) or inside your
network boundary (classic) when compliance demands it.

## How It Works

![Databricks architecture on AWS: control plane in the Databricks account; serverless compute plane in the Databricks account; classic compute plane in the customer's AWS account; workspace storage bucket and data in the customer account](https://docs.databricks.com/aws/en/assets/images/architecture-c2c83d23e2f7870f30137e97aaadea0b.png)

*Source: [Databricks docs — High-level architecture](https://docs.databricks.com/aws/en/getting-started/high-level-architecture). Walkthrough: (1) users and API clients hit the **control plane** (top) — web application, REST APIs, job scheduler, Unity Catalog; (2) when compute is needed, the control plane launches it in the **serverless compute plane** (Databricks' account, same region) or the **classic compute plane** (your account's VPC); (3) compute reads/writes table data in your object storage under Unity Catalog's control; (4) the **workspace storage** bucket holds workspace assets (notebooks revisions, job results, logs) — separate from your tables and volumes.*

```mermaid
flowchart TB
    User["User / CI / API client"] --> CP
    subgraph CP["Control plane (Databricks account)"]
        WebApp[Web app & REST API]
        Sched[Job scheduler]
        UCsvc[Unity Catalog service]
        NB[Notebook & query metadata]
    end
    subgraph SCP["Serverless compute plane (Databricks account)"]
        SvNB[Serverless notebooks/jobs]
        SvSQL[Serverless SQL warehouses]
        SvPipe[Serverless pipelines]
    end
    subgraph Cust["Your cloud account"]
        subgraph VPC["Classic compute plane (your VPC)"]
            Cl[Classic clusters<br/>all-purpose / jobs]
            ClSQL[Classic/Pro SQL warehouses]
        end
        WSStore[("Workspace storage<br/>(results, logs, revisions)")]
        Data[("Your data: UC managed &<br/>external tables, volumes")]
    end
    CP --> SCP
    CP --> VPC
    SCP --> Data
    VPC --> Data
    VPC --> WSStore
```

## Key Concepts / Components

### Account vs workspace vs metastore

| Level | What it is | Managed by | Contains |
|---|---|---|---|
| **Account** | Your company's top-level Databricks entity | Account admins (account console) | Workspaces, users/groups/service principals (identity federation), metastores, billing |
| **Workspace** | An environment where people work (URL like `https://<id>.cloud.databricks.com`) | Workspace admins | Notebooks, jobs, pipelines, compute, dashboards, Git folders |
| **Unity Catalog metastore** | Top-level governance container, **one per region** | Metastore admin | Catalogs → schemas → tables/views/volumes/functions/models; storage credentials, external locations, connections, shares |

- Multiple workspaces in a region can attach to **the same metastore** — same data, same
  permissions everywhere.
- **Workspace-catalog binding** can restrict a catalog to specific workspaces (e.g., `prod`
  catalog only visible in the prod workspace).
- Identity is **account-level** (identity federation): users, groups, and service principals are
  defined once and assigned to workspaces.

### Serverless vs classic compute plane

| | Serverless | Classic |
|---|---|---|
| Where VMs run | Databricks' account | Your cloud account/VPC |
| Startup | Seconds | Minutes (VM provisioning) |
| Management | None (no instance types, no autoscaling config) | You pick instance types, workers, autoscaling, policies |
| Billing | DBUs (VM cost included) | DBUs + your cloud VM bill |
| Network control | Network connectivity configurations, private connectivity | Full VPC control |
| Customization | Limited (environment versions, dependency lists; no init scripts/Spark configs for most) | Full (init scripts, Spark configs, Docker, GPUs) |

### Workspace storage vs your data

| Storage | Holds | Notes |
|---|---|---|
| Workspace storage (system) | Query results, job run results, notebook revisions, cluster logs (when delivered) | Classic workspaces: an S3 bucket you provide — **don't modify it** |
| Workspace file system | Notebooks, workspace files, Git folders | Browsable in the workspace |
| **UC managed storage** | Managed tables & managed volumes | Location set at metastore/catalog/schema |
| **External locations** | External tables & volumes | Your existing buckets/containers |
| **DBFS** (Databricks File System) | Legacy file abstraction (`dbfs:/`) | **Legacy/deprecated pattern** — use UC volumes instead |

### Serverless workspaces

Newer **serverless workspaces** come with fully managed default storage — no customer bucket
required for workspace or default catalog storage — and can still connect your own storage via
external locations. **Databricks Free Edition** is a serverless workspace.

![Databricks serverless workspace architecture with default storage managed by Databricks](https://docs.databricks.com/aws/en/assets/images/serverless-workspaces-1634da84fc840966875dfee6e9f613e0.png)

*Source: [Databricks docs — High-level architecture](https://docs.databricks.com/aws/en/getting-started/high-level-architecture). Compared with the classic diagram above, the customer-account box is optional here: compute and default storage are both Databricks-managed, which is why Free Edition needs no cloud account at all.*

## Use Cases

| Requirement | Architecture choice |
|---|---|
| Fast interactive notebooks, no infra team | Serverless workspace / serverless compute |
| Regulator demands processing inside our VPC with our security agents | Classic compute in customer VPC |
| Same governed data visible in dev, analytics, and ML workspaces | One UC metastore, multiple workspaces, catalog bindings |
| Logs must be retained for audit | Cluster log delivery + `system.access.audit` |

## When NOT to (pitfalls)

- Don't store production data in **DBFS root** or workspace storage — use UC managed/external
  locations.
- Don't create one metastore per workspace in the same region — one metastore per region is the
  model.

## Why It's Important

- **Exam:** Associate 1.1 ("core components ... architecture") and 1.2 ("compute services ...
  limitations ... cost models"). Professional 8.1 asks where diagnostics live (Spark UI, cluster
  logs, system tables, query profile) — knowing the planes tells you.

## Pricing / Cost Model

Control plane is not billed separately; you pay DBUs for compute (serverless DBUs include VMs) and
your cloud provider for classic VMs and storage. See [`compute-options.md`](compute-options.md).

## Hands-on Lab

In Free Edition, open **Settings → Workspace** and **Catalog Explorer → Metastore details** (if
visible) to identify the metastore/region; create a catalog-less test by running
`SELECT current_metastore(), current_catalog(), current_schema();`.

## Exam Tips

- Control plane = **Databricks-managed services**; compute plane = **where data is processed**.
- Serverless compute plane runs in **Databricks' account**; classic in **yours**.
- **One metastore per region**, shared by many workspaces.
- DBFS root/mounts = legacy → prefer **UC volumes** and external locations.

## Related Terms

[Compute options](compute-options.md) · [UC object model](../unity-catalog/object-model-and-securables.md) ·
[Cloud fundamentals](../../00-foundations/11-cloud-fundamentals-for-databricks.md)
