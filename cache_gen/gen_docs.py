#!/usr/bin/env python3
"""Generate glossary/README.md, topics-covered-in-this-exam.md and COMPLETE-STUDY-GUIDE.md per cert.

- Glossary: every doc's own **Definition** section (so it never drifts) + curated concept terms.
- Topics checklist: section -> objectives -> docs -> key terms.
- Complete study guide: cert overview + each section guide + its primary knowledge-base docs,
  merged into one file with headings demoted and relative links rewritten.

Usage:  python3 cache_gen/gen_docs.py
"""
import os
import re

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
KB = "01-databricks-fundamentals"
FD = "00-foundations"

# ----------------------------------------------------------------------------- helpers
LINK = re.compile(r'(!?\[[^\]]*\])\(([^)\s]+)\)')


def read(p):
    with open(os.path.join(ROOT, p)) as f:
        return f.read()


def rewrite_links(text, src_rel, dst_dir_rel):
    src_dir = os.path.dirname(src_rel)

    def fix(m):
        label, target = m.group(1), m.group(2)
        if re.match(r'^(https?:|mailto:|#)', target):
            return m.group(0)
        path, _, anchor = target.partition('#')
        abs_t = os.path.normpath(os.path.join(src_dir, path))
        new = os.path.relpath(abs_t, dst_dir_rel)
        return f"{label}({new}{'#' + anchor if anchor else ''})"
    return LINK.sub(fix, text)


def demote(text, levels):
    out, fence = [], False
    for line in text.split("\n"):
        if line.strip().startswith("```"):
            fence = not fence
        if not fence and re.match(r'^#{1,6} ', line):
            line = "#" * levels + line
            line = re.sub(r'^#{7,} ', '###### ', line)
        out.append(line)
    return "\n".join(out)


def title_of(text):
    for line in text.split("\n"):
        if line.startswith("# "):
            return line[2:].strip()
    return "?"


def definition_of(text):
    m = re.search(r'^## Definition\s*\n(.*?)(?=\n## )', text, re.S | re.M)
    if not m:
        return ""
    para = m.group(1).strip()
    para = re.sub(r'\s+', ' ', para)
    para = re.sub(r'\[([^\]]+)\]\([^)]+\)', r'\1', para)
    return (para[:330] + "…") if len(para) > 330 else para


def anchor(s):
    s = s.strip().lower()
    s = re.sub(r'[^\w\- ]', '', s)
    return s.replace(' ', '-')


# ----------------------------------------------------------------------------- curated terms
TERMS = [
 ("ACID", "Atomicity, Consistency, Isolation, Durability — transaction guarantees Delta Lake provides on object storage.", "delta-lake/delta-lake-core.md"),
 ("Access mode (Standard / Dedicated)", "Cluster isolation setting for Unity Catalog: Standard (formerly Shared, multi-user) or Dedicated (formerly Single user, one user or group).", "platform/compute-options.md"),
 ("Adaptive Query Execution (AQE)", "Spark feature that re-optimizes plans at runtime: coalesces shuffle partitions, switches join strategies, splits skewed partitions.", "spark/spark-architecture.md"),
 ("addNewColumns", "Auto Loader schema evolution mode: stream fails on a new column, records the new schema, and includes it after restart.", "ingestion/auto-loader.md"),
 ("ai_query", "SQL AI function that sends a prompt or features to a model serving endpoint and returns the response; supports structured output.", "advanced/semi-structured-variant-and-ai-functions.md"),
 ("ai_classify / ai_extract / ai_mask", "Task-specific AI functions: classify text into given labels, extract named entities, redact entities such as emails/phones.", "advanced/semi-structured-variant-and-ai-functions.md"),
 ("All-purpose compute", "Interactive classic cluster for development; highest DBU rate; use auto-termination.", "platform/compute-options.md"),
 ("approx_count_distinct", "HyperLogLog-based approximate distinct count — fast with small error.", "spark/dataframe-api-and-spark-sql.md"),
 ("AUTO CDC", "Declarative pipeline API (formerly APPLY CHANGES) applying CDC events to a streaming table as SCD Type 1 or 2 using KEYS and SEQUENCE BY.", "pipelines/auto-cdc-and-scd.md"),
 ("AUTO CDC FROM SNAPSHOT", "Variant of AUTO CDC that derives changes by diffing consecutive full snapshots.", "pipelines/auto-cdc-and-scd.md"),
 ("availableNow trigger", "Structured Streaming trigger that processes all currently available data in batches, then stops — incremental batch.", "streaming/structured-streaming.md"),
 ("BROWSE privilege", "Lets principals see object metadata in Catalog Explorer without reading data.", "unity-catalog/privileges-and-access-control.md"),
 ("Broadcast hash join", "Join where the small side is copied to every executor, avoiding a shuffle of the large side.", "spark/performance-tuning-and-spark-ui.md"),
 ("Bronze / Silver / Gold", "Medallion layers: raw as-ingested; cleaned and conformed; business-level aggregates and models.", "modeling/medallion-and-dimensional-modeling.md"),
 ("Change Data Capture (CDC)", "Capturing inserts, updates, and deletes from a source's change log to keep a target in sync.", "../00-foundations/08-batch-streaming-and-cdc.md"),
 ("Change Data Feed (CDF)", "Delta feature recording row-level changes (`_change_type`, `_commit_version`) for incremental downstream processing.", "delta-lake/change-data-feed-and-uniform.md"),
 ("Checkpoint (streaming)", "Durable record of a stream's offsets, commits, and state enabling exactly-once recovery; one per query.", "streaming/structured-streaming.md"),
 ("Clean Rooms", "Privacy-safe environments where parties run approved code on combined data without seeing each other's raw data.", "unity-catalog/sharing-federation-and-clean-rooms.md"),
 ("CLUSTER BY AUTO", "Automatic liquid clustering where Databricks chooses and evolves keys (UC managed tables with predictive optimization).", "delta-lake/table-layout-and-optimization.md"),
 ("Column mask", "SQL UDF attached to a column that returns real or masked values depending on the querying user.", "unity-catalog/row-filters-column-masks-and-abac.md"),
 ("Connection (UC)", "Securable holding credentials for an external database, used by Lakehouse Federation foreign catalogs.", "unity-catalog/sharing-federation-and-clean-rooms.md"),
 ("COPY INTO", "Idempotent SQL command that loads only new files from a path into a Delta table.", "ingestion/copy-into-and-file-ingestion.md"),
 ("Data skipping", "Using per-file min/max statistics to avoid reading files that can't match a filter.", "delta-lake/table-layout-and-optimization.md"),
 ("DBU (Databricks Unit)", "Normalized unit of processing billed per second; rates vary by compute type and tier.", "platform/compute-options.md"),
 ("Declarative Automation Bundles", "IaC for Databricks (formerly Databricks Asset Bundles): `databricks.yml`, resources, targets, deployed via CLI.", "devops/declarative-automation-bundles.md"),
 ("Deletion vectors", "Merge-on-read markers of deleted/updated rows that avoid rewriting whole files on small DML.", "delta-lake/table-layout-and-optimization.md"),
 ("DENY (SQL)", "Legacy Hive metastore table-ACL statement; in UC access is default-deny and removed with REVOKE (UC adds ABAC DENY policies).", "unity-catalog/privileges-and-access-control.md"),
 ("Disk cache", "Automatic local-SSD cache of remote Parquet/Delta data (formerly Delta cache) speeding repeated reads.", "delta-lake/table-layout-and-optimization.md"),
 ("Dynamic view", "View using `is_account_group_member()`/`current_user()` logic to filter rows or mask columns; protects only the view.", "unity-catalog/row-filters-column-masks-and-abac.md"),
 ("Event log (pipelines)", "Per-pipeline log of updates, flow progress, data-quality metrics, lineage, and errors; queried with `event_log()`.", "observability/monitoring-alerts-and-event-logs.md"),
 ("Exactly-once", "Each record affects results once — replayable source + checkpoint + idempotent sink.", "streaming/structured-streaming.md"),
 ("Expectations", "Pipeline data-quality rules with actions warn (default), DROP ROW, or FAIL UPDATE.", "pipelines/data-quality-expectations.md"),
 ("External location", "UC object binding a cloud path to a storage credential; authorizes external tables/volumes there.", "unity-catalog/object-model-and-securables.md"),
 ("External table", "UC table whose data lives at a user-specified LOCATION; DROP removes metadata only.", "unity-catalog/object-model-and-securables.md"),
 ("File arrival trigger", "Lakeflow Jobs trigger that starts a run when new files land in a UC volume or external location.", "orchestration/lakeflow-jobs.md"),
 ("File notification mode", "Auto Loader discovery using cloud events (or managed file events) instead of directory listing.", "ingestion/auto-loader.md"),
 ("For each task", "Lakeflow Jobs control-flow task running a nested task per input item with concurrency; `{{input}}`.", "orchestration/lakeflow-jobs.md"),
 ("foreachBatch", "Structured Streaming sink running arbitrary batch code (e.g., MERGE) on each micro-batch.", "streaming/structured-streaming.md"),
 ("Foreign catalog", "UC catalog mirroring an external database via a connection (Lakehouse Federation).", "unity-catalog/sharing-federation-and-clean-rooms.md"),
 ("Git folders", "Workspace folders linked to Git (formerly Repos) supporting clone/branch/commit/push/pull/merge.", "devops/git-folders.md"),
 ("Governed tags", "Account-level tags with controlled keys/values and assignment permissions; drive ABAC policies.", "unity-catalog/row-filters-column-masks-and-abac.md"),
 ("Idempotent", "Running an operation multiple times yields the same result as once — essential for safe retries.", "../00-foundations/01-what-is-data-engineering.md"),
 ("If/else condition task", "Lakeflow Jobs task that branches on a comparison of literals, parameters, or task values.", "orchestration/lakeflow-jobs.md"),
 ("Ingestion gateway", "Lakeflow Connect component that continuously extracts DB snapshots and changes and stages them.", "ingestion/lakeflow-connect.md"),
 ("is_account_group_member()", "Function returning whether the querying user belongs to an account-level group; used in masks/filters.", "unity-catalog/row-filters-column-masks-and-abac.md"),
 ("Jobs compute", "Classic cluster created for a job run and terminated after; lower DBU rate than all-purpose.", "platform/compute-options.md"),
 ("Lakeflow Jobs", "Databricks orchestrator (formerly Workflows): tasks, DAGs, triggers, parameters, retries, repair.", "orchestration/lakeflow-jobs.md"),
 ("Lakehouse Federation", "Querying external databases in place through UC connections and foreign catalogs.", "unity-catalog/sharing-federation-and-clean-rooms.md"),
 ("Liquid clustering", "Incremental, flexible clustering (`CLUSTER BY`, up to 4 keys) replacing partitioning/ZORDER for new tables.", "delta-lake/table-layout-and-optimization.md"),
 ("Managed table", "UC table whose storage lifecycle UC manages; DROP deletes data (UNDROP window); eligible for predictive optimization.", "unity-catalog/object-model-and-securables.md"),
 ("Materialized view", "Persisted query result refreshed (incrementally when possible) to reflect source state.", "pipelines/lakeflow-declarative-pipelines.md"),
 ("MERGE", "Upsert statement combining inserts, updates, and deletes against a target by key.", "delta-lake/delta-lake-core.md"),
 ("Metric view", "UC object defining governed measures and dimensions in YAML, queried with `MEASURE()`.", "modeling/medallion-and-dimensional-modeling.md"),
 ("MODIFY privilege", "UC privilege to insert, update, delete, and merge data in a table.", "unity-catalog/privileges-and-access-control.md"),
 ("OPTIMIZE", "Compacts small files and (with clustering) co-locates data; `FULL` re-clusters all data.", "delta-lake/table-layout-and-optimization.md"),
 ("OpenSharing (D2D / D2O)", "Open protocol (formerly Delta Sharing) for live sharing; Databricks-to-Databricks or Databricks-to-Open recipients.", "unity-catalog/sharing-federation-and-clean-rooms.md"),
 ("Output modes", "Streaming sink semantics: append (final rows), update (changed rows), complete (whole result).", "streaming/structured-streaming.md"),
 ("Pandas UDF", "Vectorized UDF exchanging Arrow batches with Python; far faster than row-at-a-time UDFs.", "spark/udfs-and-functions.md"),
 ("Photon", "Databricks' vectorized C++ execution engine for SQL/DataFrame workloads.", "spark/spark-architecture.md"),
 ("Predictive optimization", "Automatic OPTIMIZE/VACUUM/ANALYZE for UC managed tables based on usage.", "delta-lake/table-layout-and-optimization.md"),
 ("Pseudonymization", "Replacing identifiers with consistent pseudonyms (salted hash, token); still personal data under GDPR.", "security/data-privacy-pii-and-compliance.md"),
 ("Query profile", "Visual per-operator execution plan with time, rows, pruning, spill, and join types.", "spark/performance-tuning-and-spark-ui.md"),
 ("read_files", "SQL table-valued function reading files with options; `STREAM read_files` for streaming tables.", "ingestion/copy-into-and-file-ingestion.md"),
 ("Repair run", "Re-running only failed (and dependent) tasks of a job run, optionally with parameter overrides.", "orchestration/lakeflow-jobs.md"),
 ("Rescued data column", "`_rescued_data` capturing values/columns that don't match the schema during Auto Loader ingestion.", "ingestion/auto-loader.md"),
 ("Row filter", "SQL UDF attached to a table that decides per row whether the querying user can see it.", "unity-catalog/row-filters-column-masks-and-abac.md"),
 ("Run-if conditions", "Task dependency semantics: ALL_SUCCESS, ALL_DONE, AT_LEAST_ONE_FAILED, NONE_FAILED, etc.", "orchestration/lakeflow-jobs.md"),
 ("SCD Type 1 / Type 2", "Overwrite current value vs keep full history with validity ranges (`__START_AT`/`__END_AT`).", "pipelines/auto-cdc-and-scd.md"),
 ("Schema enforcement / evolution", "Rejecting mismatched writes by default vs opting in to add new columns (`mergeSchema`).", "delta-lake/delta-lake-core.md"),
 ("Serverless compute", "Databricks-managed compute that starts in seconds; billed by usage including infrastructure.", "platform/compute-options.md"),
 ("Service principal", "Non-human identity for jobs and CI/CD; use with OAuth M2M and `run_as`.", "unity-catalog/privileges-and-access-control.md"),
 ("Shuffle", "Network redistribution of rows by key between stages; expensive.", "../00-foundations/07-distributed-computing-and-spark.md"),
 ("Skew", "Uneven key distribution making a few tasks far larger/slower than the median.", "spark/performance-tuning-and-spark-ui.md"),
 ("Spill", "Data written to disk because it doesn't fit in execution memory.", "spark/performance-tuning-and-spark-ui.md"),
 ("SQL warehouse", "Compute for SQL/BI; serverless, pro, or classic; sized by T-shirt size and scaled by clusters.", "platform/databricks-sql.md"),
 ("Storage credential", "UC object wrapping a cloud identity (IAM role / managed identity) used to access storage.", "unity-catalog/object-model-and-securables.md"),
 ("Streaming table", "Pipeline/DBSQL table processed incrementally — each new input row processed once.", "pipelines/lakeflow-declarative-pipelines.md"),
 ("System tables", "Databricks-provided tables in the `system` catalog for billing, audit, lineage, jobs, queries, compute.", "observability/system-tables.md"),
 ("Table update trigger", "Lakeflow Jobs trigger starting a run when specified UC tables are updated.", "orchestration/lakeflow-jobs.md"),
 ("Task values", "Small values passed between job tasks via `dbutils.jobs.taskValues` and `{{tasks.<t>.values.<k>}}`.", "orchestration/lakeflow-jobs.md"),
 ("Time travel", "Querying earlier table versions with `VERSION AS OF` / `TIMESTAMP AS OF` until VACUUM removes files.", "delta-lake/delta-lake-core.md"),
 ("Tokenization", "Replacing values with tokens mapped in a restricted vault; reversible by authorized parties.", "security/data-privacy-pii-and-compliance.md"),
 ("UniForm", "Writes Iceberg metadata for Delta tables so Iceberg clients can read the same files.", "delta-lake/change-data-feed-and-uniform.md"),
 ("Unity Catalog ABAC", "Attribute-based policies applying row filters/column masks centrally by governed tags.", "unity-catalog/row-filters-column-masks-and-abac.md"),
 ("USE CATALOG / USE SCHEMA", "Traversal privileges required to access anything inside a catalog/schema.", "unity-catalog/privileges-and-access-control.md"),
 ("VACUUM", "Deletes data files no longer referenced within the retention period (default 7 days).", "delta-lake/table-layout-and-optimization.md"),
 ("VARIANT", "Binary semi-structured type queried with `v:path::type`, `variant_get`, `parse_json`.", "advanced/semi-structured-variant-and-ai-functions.md"),
 ("Volume", "UC securable for non-tabular files at `/Volumes/catalog/schema/volume/` (managed or external).", "platform/workspace-notebooks-and-volumes.md"),
 ("Watermark", "Event-time threshold bounding lateness and allowing streaming state to be finalized and dropped.", "streaming/structured-streaming.md"),
 ("Window function", "Computes a value per row over a related set of rows (PARTITION BY / ORDER BY / frame) without collapsing rows.", "../00-foundations/05-sql-for-data-engineering.md"),
 ("ZORDER", "Legacy multi-column co-location via OPTIMIZE; not combinable with liquid clustering.", "delta-lake/table-layout-and-optimization.md"),
]


def gen_glossary():
    entries = []
    for base in (FD, KB):
        for dirpath, _, files in os.walk(os.path.join(ROOT, base)):
            for f in sorted(files):
                if not f.endswith(".md") or f == "README.md":
                    continue
                rel = os.path.relpath(os.path.join(dirpath, f), ROOT)
                txt = read(rel)
                entries.append((title_of(txt), definition_of(txt), rel))
    entries.sort(key=lambda e: e[0].lower())
    letters = sorted({e[0][0].upper() for e in entries})
    out = ["# Glossary", "",
           "Two parts: **(1) Topic docs** — auto-generated from every foundations/knowledge-base doc's own "
           "**Definition** section (so it never drifts); **(2) Terms & concepts A–Z** — the individual terms "
           "both exams use, each with a one-liner and a link to where it's taught in context.", "",
           f"> {len(entries)} topic docs · {len(TERMS)} terms. Regenerate with `python3 cache_gen/gen_docs.py`.", "",
           "**Jump to:** [Topic docs](#part-1--topic-docs) · [Terms A–Z](#part-2--terms--concepts-az) · "
           "[Renamed products](#renamed-products)", "",
           "## Part 1 — Topic docs", ""]
    cur = None
    for t, d, rel in entries:
        if t[0].upper() != cur:
            cur = t[0].upper()
            out += [f"### {cur}", ""]
        out.append(f"- **{t}** — {d or '(see doc)'} → [`{rel}`](../{rel})")
    out += ["", "## Part 2 — Terms & concepts (A–Z)", ""]
    cur = None
    for name, desc, rel in sorted(TERMS, key=lambda x: x[0].lower()):
        if name[0].upper() != cur:
            cur = name[0].upper()
            out += [f"### {cur} ", ""]
        path = os.path.normpath(os.path.join(KB, rel))
        out.append(f"- **{name}** — {desc} → [`{os.path.basename(path)}`](../{path})")
    out += ["", "## Renamed products", "",
            "| Current name | Formerly |", "|---|---|",
            "| Lakeflow Spark Declarative Pipelines | Delta Live Tables (DLT) |",
            "| AUTO CDC | APPLY CHANGES INTO |",
            "| Lakeflow Jobs | Databricks Workflows |",
            "| Git folders | Repos |",
            "| Declarative Automation Bundles | Databricks Asset Bundles (DABs) |",
            "| OpenSharing | Delta Sharing |",
            "| Standard / Dedicated access mode | Shared / Single user |",
            "| Disk cache | Delta cache |",
            "| Data quality monitoring | Lakehouse Monitoring |",
            "| AI/BI dashboards · Genie Agents | Lakeview dashboards · Genie spaces |"]
    path = os.path.join(ROOT, "glossary", "README.md")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write("\n".join(out) + "\n")
    return len(entries), len(TERMS)


# ----------------------------------------------------------------------------- cert maps
def k(p):
    return f"{KB}/{p}"


CERTS = {
 "data-engineer-associate": {
  "title": "Databricks Certified Data Engineer Associate",
  "sections": [
   (1, "Databricks Intelligence Platform", 6, "domain-1-databricks-intelligence-platform",
    [k("platform/lakehouse-and-data-intelligence-platform.md"), k("platform/architecture-control-and-compute-plane.md"), k("platform/compute-options.md"), k("platform/databricks-sql.md")],
    ["Data Intelligence Platform", "control plane", "compute plane", "serverless", "classic compute", "metastore", "workspace", "Delta Lake", "Unity Catalog", "Photon", "all-purpose compute", "jobs compute", "SQL warehouse", "instance pools", "DBU", "access modes"]),
   (2, "Data Ingestion and Loading", 21, "domain-2-data-ingestion-and-loading",
    [f"{FD}/08-batch-streaming-and-cdc.md", k("ingestion/auto-loader.md"), k("ingestion/copy-into-and-file-ingestion.md"), k("ingestion/lakeflow-connect.md"), k("platform/workspace-notebooks-and-volumes.md"), k("advanced/semi-structured-variant-and-ai-functions.md")],
    ["batch", "incremental", "streaming", "Auto Loader", "cloudFiles", "directory listing", "file notification", "schemaLocation", "schema evolution modes", "_rescued_data", "availableNow", "COPY INTO", "read_files", "Lakeflow Connect managed connectors", "standard connectors", "partner connectors", "JDBC/ODBC", "REST", "volumes", "JSON", "nested data", "explode"]),
   (3, "Data Transformation and Modeling", 22, "domain-3-data-transformation-and-modeling",
    [f"{FD}/05-sql-for-data-engineering.md", k("spark/dataframe-api-and-spark-sql.md"), k("delta-lake/delta-lake-core.md"), f"{FD}/07-distributed-computing-and-spark.md", k("pipelines/lakeflow-declarative-pipelines.md"), k("modeling/medallion-and-dimensional-modeling.md"), k("pipelines/data-quality-expectations.md")],
    ["inner/left/broadcast/multi-key/cross joins", "union vs union all", "unionByName", "withColumn", "split", "explode", "dropDuplicates", "row_number", "approx_count_distinct", "summary/describe", "spark.sql.shuffle.partitions", "spark.default.parallelism", "executor/driver memory", "autoBroadcastJoinThreshold", "materialized view", "view", "streaming table", "expectations", "CHECK constraints"]),
   (4, "Working with Lakeflow Jobs", 16, "domain-4-working-with-lakeflow-jobs",
    [k("orchestration/lakeflow-jobs.md")],
    ["task types", "DAG", "run-if", "retries", "If/else", "For each", "task values", "scheduled trigger", "file arrival trigger", "table update trigger", "continuous", "time-based vs data-driven"]),
   (5, "Implementing CI/CD", 10, "domain-5-implementing-ci-cd",
    [f"{FD}/10-devops-and-cicd-for-data.md", k("devops/git-folders.md"), k("devops/declarative-automation-bundles.md"), k("devops/cli-sdk-rest-api.md")],
    ["Git folders", "branch", "commit", "push", "pull request", "databricks.yml", "targets", "variables", "overrides", "mode development/production", "run_as", "bundle validate/deploy/run/destroy", "service principal", "OAuth M2M"]),
   (6, "Troubleshooting, Monitoring, and Optimization", 10, "domain-6-troubleshooting-monitoring-optimization",
    [k("observability/monitoring-alerts-and-event-logs.md"), k("spark/performance-tuning-and-spark-ui.md"), k("delta-lake/table-layout-and-optimization.md")],
    ["run history baseline", "matrix view", "graph view", "upstream failed", "Spark UI", "skew", "shuffle", "spill", "liquid clustering", "predictive optimization", "cluster startup failures", "library conflicts", "OOM"]),
   (7, "Governance and Security", 15, "domain-7-governance-and-security",
    [k("unity-catalog/object-model-and-securables.md"), k("unity-catalog/privileges-and-access-control.md"), k("unity-catalog/row-filters-column-masks-and-abac.md"), f"{FD}/09-data-quality-governance-security.md"],
    ["managed table", "external table", "UNDROP", "SET MANAGED", "storage credential", "external location", "GRANT/REVOKE/DENY", "USE CATALOG", "USE SCHEMA", "SELECT", "MODIFY", "service principals", "row filter", "column mask", "dynamic views", "ABAC", "governed tags"]),
  ]},
 "data-engineer-professional": {
  "title": "Databricks Certified Data Engineer Professional",
  "sections": [
   (1, "Developing Code for Data Processing using Python and SQL", 23, "domain-1-code-development-python-sql",
    [k("devops/declarative-automation-bundles.md"), k("devops/testing-and-dependencies.md"), k("spark/udfs-and-functions.md"), k("pipelines/lakeflow-declarative-pipelines.md"), k("pipelines/auto-cdc-and-scd.md"), k("streaming/structured-streaming.md"), k("orchestration/lakeflow-jobs.md"), k("platform/compute-options.md"), k("ingestion/auto-loader.md")],
    ["bundle project structure", "wheels", "dependency conflicts", "pandas UDF", "SQL UDF", "UC functions", "streaming table vs MV", "AUTO CDC", "SCD Type 1/2", "Structured Streaming vs SDP", "If/Else", "For Each", "serverless performance mode", "high-memory", "disable retries", "assertDataFrameEqual", "assertSchemaEqual", "DataFrame.transform", "watermarks", "output modes", "foreachBatch", "checkpoints", "exactly-once"]),
   (2, "Data Ingestion & Acquisition", 12, "domain-2-data-ingestion-and-acquisition",
    [k("ingestion/lakeflow-connect.md"), k("delta-lake/change-data-feed-and-uniform.md"), k("unity-catalog/sharing-federation-and-clean-rooms.md")],
    ["Kafka", "Kinesis", "Pub/Sub", "binaryFile", "Iceberg", "CDC to Delta/Iceberg targets", "SQL Server CDC/change tracking", "MySQL binlog", "PostgreSQL logical replication", "ingestion gateway", "OpenSharing D2D/D2O", "WITH HISTORY", "Clean Rooms", "Lakehouse Federation", "connections", "foreign catalogs"]),
   (3, "Data Manipulation", 12, "domain-3-data-manipulation",
    [k("spark/dataframe-api-and-spark-sql.md"), k("advanced/semi-structured-variant-and-ai-functions.md"), k("pipelines/data-quality-expectations.md")],
    ["window functions", "QUALIFY", "joins at scale", "salting", "VARIANT", "parse_json", "try_parse_json", "variant_get", "ai_query", "ai_classify", "ai_extract", "ai_mask", "expectations", "quarantine"]),
   (4, "Monitoring and Alerting", 10, "domain-4-monitoring-and-alerting",
    [k("observability/system-tables.md"), k("observability/monitoring-alerts-and-event-logs.md"), k("devops/cli-sdk-rest-api.md")],
    ["system.billing.usage", "list_prices", "system.compute", "system.access.audit", "system.lakeflow", "REST API", "CLI", "SDK", "event_log()", "flow_progress", "Lakehouse alerts", "Jobs UI", "Jobs API"]),
   (5, "Cost & Performance Optimization", 15, "domain-5-cost-and-performance-optimization",
    [k("delta-lake/table-layout-and-optimization.md"), k("delta-lake/change-data-feed-and-uniform.md"), k("spark/performance-tuning-and-spark-ui.md")],
    ["managed tables", "predictive optimization", "liquid clustering", "deletion vectors", "CLUSTER BY AUTO", "disk cache", "Change Data Feed", "query profile", "data skipping", "join strategies", "partitioning vs ZORDER"]),
   (6, "Ensuring Data Security and Compliance", 8, "domain-6-data-security-and-compliance",
    [k("unity-catalog/privileges-and-access-control.md"), k("unity-catalog/row-filters-column-masks-and-abac.md"), k("security/data-privacy-pii-and-compliance.md")],
    ["least privilege", "workspace ACLs", "ABAC", "governed tags", "hashing", "tokenization", "suppression", "generalization", "PII detection", "ai_mask", "GDPR erasure", "REORG PURGE", "VACUUM"]),
   (7, "Data Governance", 5, "domain-7-data-governance",
    [k("unity-catalog/lineage-tags-and-discovery.md")],
    ["comments", "tags", "information_schema", "lineage", "permission inheritance", "BROWSE", "ownership"]),
   (8, "Debugging and Deploying", 10, "domain-8-debugging-and-deploying",
    [k("devops/git-folders.md")],
    ["Spark UI", "cluster logs", "system tables", "query profile", "repair runs", "parameter overrides", "bundle deploy", "Git-based CI/CD"]),
   (9, "Data Modeling", 5, "domain-9-data-modeling",
    [k("modeling/medallion-and-dimensional-modeling.md"), f"{FD}/04-data-modeling.md"],
    ["grain", "partition by grain", "cluster by access pattern", "compaction", "Iceberg layout", "star schema", "materialized views", "metric views", "MEASURE()"]),
  ]},
}


def gen_topics(cert, cfg):
    cdir = f"certifications/{cert}"
    out = [f"# Topics Covered in This Exam — {cfg['title']}", "",
           "A checklist of every section, the knowledge-base docs that teach it, and the key terms you "
           "must be able to explain. Tick each box only when you can answer the section's practice "
           "questions at 80%+. Built from the official exam guide outline and CertSafari's topic/term lists.", ""]
    for num, name, w, ddir, docs, terms in cfg["sections"]:
        out += [f"## Section {num}: {name} ({w}%)", "",
                f"Guide: [`{ddir}/README.md`]({ddir}/README.md) · Labs: [`{ddir}/labs.md`]({ddir}/labs.md) · "
                f"Practice: [`practice-questions/domain-{num}-questions.md`](practice-questions/domain-{num}-questions.md)", "",
                "**Docs to read:**", ""]
        for d in docs:
            t = title_of(read(d))
            out.append(f"- [ ] [{t}]({os.path.relpath(d, cdir)})")
        out += ["", "**Key terms:** " + " · ".join(f"`{t}`" for t in terms), ""]
    with open(os.path.join(ROOT, cdir, "topics-covered-in-this-exam.md"), "w") as f:
        f.write("\n".join(out) + "\n")


def gen_complete(cert, cfg):
    cdir = f"certifications/{cert}"
    readme = read(f"{cdir}/README.md")
    out = [f"# {cfg['title']} — Complete Study Guide", "",
           "> **One file, every section, every feature.** This merges the cert overview, each section guide, and "
           "the knowledge-base docs that teach it (definitions, analogies, explained diagrams, code, use cases, "
           "when-not-to-use, exam tips) in exam-outline order. Regenerate with `python3 cache_gen/gen_docs.py`.", "",
           "> Docs shared by several sections appear once — at the first section that uses them — and later "
           "sections link back to them.", "",
           "## Table of Contents", "", "- [Part 0 — Exam overview](#part-0--exam-overview)"]
    for num, name, w, *_ in cfg["sections"]:
        out.append(f"- [Part {num} — Section {num}: {name} ({w}%)](#{anchor(f'Part {num} — Section {num}: {name} ({w}%)')})")
    out += ["- [Final exam-readiness checklist](#final-exam-readiness-checklist)", "", "---", "",
            "# Part 0 — Exam overview", "",
            demote(rewrite_links(readme.split("\n", 1)[1], f"{cdir}/README.md", cdir), 1), "", "---", ""]
    included = set()
    for num, name, w, ddir, docs, terms in cfg["sections"]:
        out += [f"# Part {num} — Section {num}: {name} ({w}%)", ""]
        guide = read(f"{cdir}/{ddir}/README.md")
        out += ["## Section guide", "", demote(rewrite_links(guide.split("\n", 1)[1], f"{cdir}/{ddir}/README.md", cdir), 1), ""]
        for d in docs:
            t = title_of(read(d))
            if d in included:
                out += [f"> See also **{t}** (included earlier in this guide) — [`{os.path.basename(d)}`]({os.path.relpath(d, cdir)})", ""]
                continue
            included.add(d)
            body = read(d)
            out += [demote(rewrite_links(body, d, cdir), 1), ""]
        out += ["---", ""]
    out += ["# Final exam-readiness checklist", "",
            "- [ ] Every section's practice questions ≥ 80% ([index](practice-questions/index.md))",
            "- [ ] All three [exam banks](exam-bank/README.md) reviewed, misses re-studied",
            "- [ ] Both [timed mock exams](practice-questions/full-exams/index.md) ≥ 80% under real time limits",
            "- [ ] Every box in [topics-covered-in-this-exam.md](topics-covered-in-this-exam.md) ticked",
            "- [ ] Renamed products memorized (DLT→Lakeflow pipelines, APPLY CHANGES→AUTO CDC, Workflows→Lakeflow Jobs, Repos→Git folders, DABs→Declarative Automation Bundles, Delta Sharing→OpenSharing)",
            "- [ ] Official exam guide re-checked two weeks before exam day"]
    with open(os.path.join(ROOT, cdir, "COMPLETE-STUDY-GUIDE.md"), "w") as f:
        f.write("\n".join(out) + "\n")
    return sum(1 for _ in open(os.path.join(ROOT, cdir, "COMPLETE-STUDY-GUIDE.md")))


def main():
    n_docs, n_terms = gen_glossary()
    print(f"glossary: {n_docs} docs, {n_terms} terms")
    for cert, cfg in CERTS.items():
        gen_topics(cert, cfg)
        lines = gen_complete(cert, cfg)
        print(f"{cert}: COMPLETE-STUDY-GUIDE {lines} lines")


if __name__ == "__main__":
    main()
