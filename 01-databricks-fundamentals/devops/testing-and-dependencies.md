# Testing Data Pipelines & Managing Dependencies — pytest, assertDataFrameEqual, assertSchemaEqual, DataFrame.transform, Libraries, Wheels, Environments

> **Appears in:** [Professional](../../certifications/data-engineer-professional/README.md) Sections 1.1 (scalable Python projects), 1.2 (troubleshoot dependency conflicts/install failures for PyPI, wheels, source archives across serverless, pipeline, bundle environments), 1.11 (unit and integration tests) · [Associate](../../certifications/data-engineer-associate/README.md) Section 6.5 (library conflicts)

<!-- terms:start -->
> **New words on this page — in plain English.** Skim this first; every technical word used below is explained here as *what it is* and *what it's for*. The full list is in the [glossary](../../glossary/README.md).

| Term | What it is (plain English) | What it's for |
|---|---|---|
| **Pipeline** | A chain of steps that moves and transforms data from sources to final tables. In Databricks also a specific object (Lakeflow Spark Declarative Pipeline). | Automating data flow reliably and repeatably. |
| **Unit test** | Small automated tests of individual functions. | Catch bugs before they reach production. |
| **DataFrame** | A table-like object in code (rows and named columns) that Spark processes in parallel. | The main way to transform data in Python/Scala; same engine as SQL. |
| **Serverless** | Compute that Databricks owns, starts in seconds and manages for you — you never pick machine types. | Removes start-up waits and idle cost; you pay only while work runs. The default choice for jobs, pipelines and SQL. |
| **Declarative Automation Bundles (DABs)** | YAML project definitions (`databricks.yml`) for jobs, pipelines and code, deployed with the Databricks CLI (formerly Databricks Asset Bundles). | Infrastructure-as-code for Databricks: deploy the same project to dev, staging and prod. |
| **Compute** | The computers (CPU + memory) Databricks rents for you to run code. "Compute" is the umbrella word for clusters, SQL warehouses and serverless. | Nothing runs without it: every notebook cell, job, pipeline and SQL query executes on some compute, and compute is what you pay for. |
| **Spark** | Apache Spark — the open-source engine that splits data processing across many machines. | The processing engine under Databricks notebooks, jobs and pipelines. |
| **Schema** | Two meanings: (1) the list of columns and their types; (2) in Unity Catalog, a container (database) of tables inside a catalog. | (1) Keeps data well-formed; (2) organizes and secures tables. |
| **Cluster** | A group of virtual machines working together: one **driver** plus zero or more **workers**. | Splits big data work across many machines so it finishes faster than on one laptop. |
| **Notebook** | An interactive document of code cells and results (Python, SQL, Scala, R, Markdown). | Exploring data, building transformations, and running them as job tasks. |
| **Job / task** | A job is a scheduled unit of work made of tasks (a notebook, SQL, pipeline, Python wheel…); in Spark, a "job" is the work triggered by one action and a "task" is one partition's work. | Structuring and automating work; tasks can depend on each other. |
| **Catalog** | First level of the three-level name `catalog.schema.table`; usually per environment or business unit. | Organizing and isolating data (e.g. `dev` vs `prod`). |
| **Expectation** | A data-quality rule on a pipeline dataset (e.g. `id IS NOT NULL`) with an action: warn, drop row, or fail. | Catching bad data automatically and measuring quality every run. |
| **Workspace** | Your team's Databricks environment: the web app with notebooks, jobs, compute and data access. | The place you log in and work. A company usually has several (dev, prod). |
| **Volume** | A Unity Catalog object for governing files (not rows), with path `/Volumes/catalog/schema/volume/`. | Landing raw files, storing libraries, images, PDFs — with permissions. |
<!-- terms:end -->

## Definition

- **Testing** verifies transformation code produces expected outputs (unit tests on small in-memory
  DataFrames; integration tests on whole pipelines against test tables).
- **Dependency management** is controlling which external Python packages (PyPI, local wheels,
  source archives) and versions each compute environment installs — and resolving conflicts.

## Plain-English Analogy

Testing is a **taste-test of each recipe step** before the banquet. Dependency management is making
sure every kitchen uses the **same brand and version of each ingredient** — if one kitchen's
"baking powder v2" reacts differently with "flour v1", the cake fails.

## How It Works — testable code layout

```mermaid
flowchart LR
    subgraph Pkg["src/sales_lib (package → wheel)"]
        T1["transforms.py<br/>pure functions: DataFrame → DataFrame"]
        IO["io.py<br/>read/write (side effects)"]
    end
    subgraph Tests["tests/"]
        U["test_transforms.py<br/>small DataFrames + assertDataFrameEqual"]
        I["test_pipeline_integration.py<br/>runs job on staging catalog"]
    end
    NB["Notebook / pipeline / job task"] -->|import| T1
    U -->|import| T1
    CI["CI: pytest + bundle validate"] --> U
    CD["CD staging: bundle run integration_tests"] --> I
```

<!-- visuals:start -->
## What it looks like in Databricks — official images

> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere on this page are this repo's own drawings.

### Figure 1 — Development → CI/CD with Declarative Automation Bundles

![Declarative Automation Bundles overview](https://docs.databricks.com/aws/en/assets/images/bundles-cicd-53be5f4860e8ebcedc2702f870290cda.png)

*Source: [Databricks docs — dev-tools/bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/)*

**How to read it, step by step**

1. **Develop locally or in a workspace**: code + `databricks.yml` (the bundle definition: jobs, pipelines, targets).
2. **Commit to Git**; a pull request triggers **CI** (e.g. GitHub Actions): `databricks bundle validate`, unit tests.
3. **Deploy** with `databricks bundle deploy -t staging` then `-t prod` — the same definition, different **targets** (workspaces/variables).
4. **Run** with `databricks bundle run <job>`; the deployed resources are owned by a service principal in prod.

**What it means for you:** Bundles make jobs/pipelines *code*: reviewed, versioned, and promoted identically across environments — no clicking in the UI in production.

**Exam angle:** Associate §5 / Professional §8: `databricks.yml`, targets (dev/staging/prod), `bundle validate/deploy/run`, `mode: development` prefixes resources and pauses schedules.

### Figure 2 — Creating classic compute — the simple compute form

![Simple compute form](https://docs.databricks.com/aws/en/assets/images/simple-form-ca9c44423abe9f43bc9df4c75d9cb7c9.png)

*Source: [Databricks docs — compute/configure](https://docs.databricks.com/aws/en/compute/configure)*

**How to read it, step by step**

1. **Name and policy** at the top: a *compute policy* is an admin template that limits what you can pick (instance types, max workers) — a cost-control tool.
2. **Machine learning toggle / Databricks Runtime version:** the runtime is the bundle of Spark + Delta + libraries the machine boots with. Choose an **LTS** (long-term support) version for production.
3. **Photon acceleration:** the vectorized C++ engine — faster SQL/DataFrame work, higher DBU rate.
4. **Worker type & min/max workers (autoscaling):** how big each machine is and how many the cluster may grow/shrink between.
5. **Single node** option: driver only, no workers — fine for small data and learning.
6. **Terminate after N minutes of inactivity (auto-termination):** stops paying for idle machines.
7. **Access mode** (in Advanced): *Standard* (shared, multiple users, Unity Catalog fine-grained security) vs *Dedicated* (single user/group).

**What it means for you:** Every field here is a cost or capability lever. Most exam "why did my cluster cost so much / fail to start / not see Unity Catalog tables" answers live on this form: auto-termination, autoscaling limits, policy, access mode, runtime version.

**Exam angle:** Associate §1.2, §6.5 / Professional §5: auto-termination for idle cost; job compute (not all-purpose) for scheduled jobs; access mode must be Standard or Dedicated for Unity Catalog; pools reduce start time.
<!-- visuals:end -->

## Key Concepts

### PySpark testing utilities (Spark 3.5+)

```python
import pytest
from pyspark.sql import SparkSession
from pyspark.testing import assertDataFrameEqual, assertSchemaEqual
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from sales_lib.transforms import add_net_amount

@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder.getOrCreate()      # Databricks Connect or local Spark

def test_add_net_amount(spark):
    src = spark.createDataFrame([("o1", 100.0, 10.0), ("o2", 50.0, None)],
                                "order_id string, amount double, discount double")
    actual = src.transform(add_net_amount)
    expected = spark.createDataFrame([("o1", 100.0, 10.0, 90.0), ("o2", 50.0, None, 50.0)],
                                     "order_id string, amount double, discount double, net double")
    assertDataFrameEqual(actual, expected)          # row order ignored by default; approx for floats via rtol/atol

def test_output_schema(spark):
    expected_schema = StructType([StructField("order_id", StringType()), StructField("net", DoubleType())])
    actual = spark.createDataFrame([("o1", 1.0)], expected_schema)
    assertSchemaEqual(actual.schema, expected_schema)
```

| Utility | Checks |
|---|---|
| `assertDataFrameEqual(actual, expected, checkRowOrder=False, rtol=, atol=)` | Same schema & rows; also accepts lists of Rows |
| `assertSchemaEqual(actual_schema, expected_schema)` | Same column names/types/nullability |
| `DataFrame.transform(f)` | Chains pure functions → each independently unit-testable |
| `chispa`, `pytest`, `nutter` (legacy) | Other frameworks |

### Where tests run

| Where | How |
|---|---|
| Laptop / CI runner | `pytest` with **Databricks Connect** (runs Spark code on remote serverless/cluster) or local PySpark |
| Notebook | `%pip install pytest` then `pytest.main([...])` or `ipytest` |
| Job task | A test job in the bundle run in staging (integration) |

### Unit vs integration tests (Professional 1.11)

| | Unit | Integration |
|---|---|---|
| Scope | One function | Pipeline/job end-to-end |
| Data | Tiny, hand-crafted | Realistic sample in staging catalog |
| Speed | Seconds | Minutes |
| Runs | Every PR (CI) | After deploy to staging |
| Asserts | Exact DataFrame equality, schema | Row counts, expectations, uniqueness, reconciliation |

### Library sources and scopes (Professional 1.2)

| Source | Example |
|---|---|
| **PyPI** | `pandas==2.2.2` |
| **Local / workspace / volume wheel** | `/Volumes/main/libs/whl/sales_lib-1.4.0-py3-none-any.whl` |
| **Source archive** (`.tar.gz` sdist) | Requires build at install → can fail if build tools/compilers are missing |
| Requirements file | `requirements.txt` in workspace/volume |
| Maven/JAR | JVM libs (classic) |

| Environment | How dependencies are declared |
|---|---|
| Notebook (any compute) | `%pip install ...` (notebook-scoped; restarts Python) |
| Classic cluster | Cluster libraries (UI/API), init scripts |
| **Serverless notebook/job** | **Environment** panel/spec: environment version + dependencies list (PyPI, wheel paths, requirements) |
| **Pipelines (SDP)** | Pipeline environment dependencies (`environment: dependencies:` in settings/bundle) |
| **Bundle job tasks** | `environments:` with `environment_key` per task; `libraries: - whl: ...`; `artifacts` builds the wheel at deploy |

```yaml
# bundle: serverless job environment
resources:
  jobs:
    gold:
      environments:
        - environment_key: default
          spec:
            environment_version: "3"
            dependencies:
              - pandas==2.2.2
              - /Volumes/main/libs/whl/sales_lib-1.4.0-py3-none-any.whl
      tasks:
        - task_key: build
          environment_key: default
          spark_python_task: { python_file: ../src/build_gold.py }
```

### Troubleshooting dependency failures

```mermaid
flowchart TD
    F["Task fails: ImportError / ModuleNotFoundError /<br/>pip ResolutionImpossible / build failed"] --> A{"Error type?"}
    A -->|"ResolutionImpossible / conflicting requirements"| C1["Two packages pin incompatible versions<br/>→ pin compatible set; upgrade one; use constraints file"]
    A -->|"Installed but wrong version used"| C2["Conflict with pre-installed runtime/environment lib<br/>→ pin explicitly; choose matching environment version/DBR;<br/>restart Python after %pip"]
    A -->|"Failed building wheel (sdist)"| C3["Source archive needs compiler/headers<br/>→ use pre-built wheel; build wheel in CI artifact"]
    A -->|"ModuleNotFoundError for own code"| C4["Package not installed in that environment / wrong path<br/>→ add wheel to task env; check bundle artifact path; sys.path for workspace files"]
    A -->|"Can't reach PyPI"| C5["Network egress blocked → private mirror / volume wheels"]
```

- Pin exact versions (`==`) for reproducibility; keep dev and prod environments identical.
- Library install status is visible in the cluster **Libraries** tab or task run output/logs.
- `%pip` installs must come **before** imports; Python restarts.

## Use Cases

- CI runs 200 unit tests via Databricks Connect in 2 minutes on every PR.
- Serverless job fails after a pandas upgrade conflicts with pyarrow → pin compatible versions.

## When NOT to

- Don't test only in production notebooks by eye.
- Don't install unpinned `latest` packages in prod.

## Why It's Important

- **Exam:** Professional 1.1, 1.2, 1.11 combine for a large share of the 23% Section 1.

## Hands-on Lab

Write two tests with `assertDataFrameEqual`/`assertSchemaEqual`, run them in a notebook with pytest,
then create a deliberate version conflict with `%pip install` and resolve it. See
[Professional Domain 1 labs](../../certifications/data-engineer-professional/domain-1-code-development-python-sql/labs.md).

## Exam Tips

- Compare DataFrames ignoring order → `assertDataFrameEqual` (default `checkRowOrder=False`).
- Testable code = **pure functions + `DataFrame.transform`**, kept in modules, not notebooks.
- Serverless dependencies → **environment spec**, not cluster libraries/init scripts.
- sdist build failure → use a **prebuilt wheel**.

## Related Terms

[Bundles](declarative-automation-bundles.md) · [Python foundations](../../00-foundations/06-python-for-data-engineering.md) ·
[Compute](../platform/compute-options.md)
