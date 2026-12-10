# Testing Data Pipelines & Managing Dependencies — pytest, assertDataFrameEqual, assertSchemaEqual, DataFrame.transform, Libraries, Wheels, Environments

> **Appears in:** [Professional](../../certifications/data-engineer-professional/README.md) Sections 1.1 (scalable Python projects), 1.2 (troubleshoot dependency conflicts/install failures for PyPI, wheels, source archives across serverless, pipeline, bundle environments), 1.11 (unit and integration tests) · [Associate](../../certifications/data-engineer-associate/README.md) Section 6.5 (library conflicts)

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
