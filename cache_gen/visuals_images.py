"""Catalog of official images (Databricks docs + Apache Spark / Parquet docs) used in this repo.

Every entry is rendered by inject_visuals.py as:
    image -> source credit -> "How to read it" (numbered walkthrough) -> "What it means" -> "Exam angle".

Images are linked by URL (hotlinked from the official docs) and credited to their source page.
"""

DB = "https://docs.databricks.com/aws/en/assets/images/"
DOCS = "https://docs.databricks.com/aws/en/"
SPARK = "https://spark.apache.org/docs/latest/img/"

IMAGES = {}


def I(key, url, alt, page, title, read, means, exam):
    IMAGES[key] = dict(url=url, alt=alt, page=page, title=title, read=read, means=means, exam=exam)


# =============================================================================== reference architecture
I("refarch_overview", DB + "ref-arch-overview-aws-ac9ab19c5534d2f74eea7e38734be4cb.png",
  "Databricks Data Intelligence Platform reference architecture on AWS: sources, ingest, transform, query/process, serve, analyse, integrate",
  DOCS + "lakehouse-architecture/reference",
  "The whole platform on one page — Data Intelligence Platform reference architecture (AWS)",
  [
      "**Read the grey header strip left → right.** It is the life of data: **Sources → Ingest → Transform → Query/Process → Serve → Analyse**, plus an **Integrate** column on the far right for things outside Databricks (identity provider, enterprise catalog, AI services, external orchestrator). Every box sits under the stage it serves.",
      "**Left edge — Sources.** Files/logs (semi-structured), sensors and IoT (unstructured), RDBMS/data warehouses (structured), business apps (SaaS such as Salesforce/Workday), and media. The three left-side labels tell you *how* data arrives: **ETL** (copied in), **Federation** (queried where it lives — AWS Glue, Amazon Redshift) and **Sharing** (Marketplace listings and data shares received from others).",
      "**The big dark box is the Data Intelligence Platform** (green-outlined boxes = Databricks products; grey/outlined = third-party or AWS). Top band: **Orchestration, CI/CD, MLOps and DataOps** — Lakeflow Jobs, MLflow, Asset Bundles (now *Declarative Automation Bundles*), SDKs, Terraform provider. This is the \"how work is scheduled and deployed\" layer (Associate §4–5, Professional §8).",
      "**Batch and Streaming ingest** sits inside the platform: **Lakeflow Connect** (managed connectors for SaaS apps and databases) and **Auto Loader** (incremental file ingestion from cloud storage). Just below, *outside* the platform, are AWS-native ingest tools (Amazon AppFlow, AWS DMS, AWS IoT Core, Amazon Kinesis) that land data in S3 or a stream for Databricks to pick up.",
      "**Middle row — processing engines.** *Data Engineering and Processing* = **Pipelines** (Lakeflow Spark Declarative Pipelines) and **Spark / Photon**. *Data Warehousing* = **Databricks SQL**, **AI Functions** (call LLMs from SQL), and connectors/APIs. *Data Science/AI* (Mosaic AI) = feature engineering, traditional ML, Agent Bricks, vector search, model serving, AI Gateway.",
      "**Data Intelligence** row: the AI **Assistant**, **Predictive Optimization** (Databricks automatically runs OPTIMIZE/VACUUM/ANALYZE on Unity Catalog managed tables) and **Predictive I/O** (smarter reads/writes in Photon). **Operational DB = Lakebase** (managed Postgres for apps). **Applications = Databricks Apps**.",
      "**Governance band — Unity Catalog** stretches under everything: Federation, Access Control, Catalog and Lineage, Data and AI Assets, Business Semantics (metric views), Quality Monitoring. Because it is *under* every engine, one set of permissions and one lineage graph applies whether you use SQL, Python, pipelines or ML.",
      "**Data Management** at the bottom: data is stored as **Delta Lake** (or **Iceberg**) tables organized as **bronze → silver → gold** (medallion), physically in **Amazon S3** (the *Storage* label). **Collaboration** = Delta Sharing (now **OpenSharing**), Marketplace, Clean Rooms.",
      "**Right side — Serve/Analyse.** AI/BI **Dashboards** and **Genie** (ask questions in natural language) inside Databricks; outside it, operational DBs (Amazon RDS, DynamoDB), BI tools (Amazon QuickSight), business/AI apps, and **sharing partners** (a data consumer receiving an OpenSharing share — the little sharing icon on the arrow).",
  ],
  "Databricks is not one tool — it is a stack where **every workload (ETL, streaming, SQL, BI, ML, apps) reads and writes the same open-format tables in your own S3**, governed by **one** catalog (Unity Catalog). That is the meaning of *lakehouse*: no copy of the data into a separate warehouse, no separate permission system per tool. When the exam asks which product fits a need, find the need's column in this picture and pick the Databricks box in it.",
  "Associate §1.1 (core components, Delta Lake, Unity Catalog) and nearly every \"which tool\" question: Lakeflow Connect = SaaS/DB connectors; Auto Loader = files in cloud storage; Pipelines = declarative ETL; Jobs = orchestration; DABs = CI/CD; Unity Catalog = governance; OpenSharing = sharing across orgs; Federation = query external systems without copying.")

I("refarch_lfc", DB + "aws-ref-arch-lakeflow-56b0ca399d2f5024cc9348ea21dc21b8.png",
  "Ingestion with Lakeflow Connect on Databricks on AWS",
  DOCS + "lakehouse-architecture/reference#built-in-ingestion-from-saas-apps-and-databases-with-lakeflow-connect",
  "Reference flow — built-in ingestion with Lakeflow Connect",
  [
      "**Left: the sources** — enterprise SaaS applications (e.g. Salesforce, Workday, ServiceNow) and operational databases (e.g. SQL Server, PostgreSQL, MySQL).",
      "**The Lakeflow Connect box** is the managed connector. For SaaS sources it calls the vendor's API; for databases it reads the change log through an **ingestion gateway** (CDC = change data capture, i.e. \"send me only the rows that changed\").",
      "**Arrow into Delta tables governed by Unity Catalog.** The connector writes *streaming tables* — the landing (bronze) layer — and every table is registered in Unity Catalog, so permissions and lineage exist from the first row.",
      "**Downstream** the same tables feed the usual pipeline → SQL/BI → AI path; nothing about the rest of the stack changes because the data came from a connector.",
  ],
  "Lakeflow Connect replaces \"write your own API-polling script\" for common sources. You configure a connection and pick objects; Databricks runs and monitors the pipeline, handles incremental loads and schema changes, and you are billed as serverless pipeline compute.",
  "Associate §2 / Professional §2: *\"ingest from Salesforce/SQL Server with minimal code\"* → **Lakeflow Connect** (managed connector), not Auto Loader (files) and not JDBC in a notebook.")

I("refarch_batch", DB + "aws-ref-arch-batch-e6006665ff04c22ec9c4a4248da33805.png",
  "Batch ETL reference architecture on Databricks on AWS",
  DOCS + "lakehouse-architecture/reference#batch-ingestion-and-etl",
  "Reference flow — batch ingestion and ETL",
  [
      "**Source adapters** (AWS tools, partner tools, or app exports) copy files into **cloud object storage** (an S3 bucket / Unity Catalog volume). This is the *landing zone*.",
      "**Auto Loader** watches that location and ingests **only new files** each run (it remembers which files it has already processed in a *checkpoint*).",
      "**Lakeflow Spark Declarative Pipelines** transform the data through the medallion layers — bronze (raw copy) → silver (cleaned, de-duplicated, joined) → gold (business aggregates) — with **expectations** (data-quality rules) on the way.",
      "**Lakeflow Jobs** schedules and orchestrates the whole thing (run every hour, retry on failure, alert on error).",
      "**Unity Catalog** governs every table produced; results are served to Databricks SQL, dashboards, or ML.",
  ],
  "This is the default \"files arrive → clean tables come out\" design that most exam scenarios describe. Each product has one job: Auto Loader = *find new files*, Pipelines = *transform declaratively*, Jobs = *when and in what order*.",
  "Associate §2.1–2.3, §3, §4: match each verb in the question to the box — *incrementally ingest new files* → Auto Loader; *declarative transformations with quality checks* → Pipelines; *schedule / dependencies / retries* → Lakeflow Jobs.")

I("refarch_stream", DB + "aws-ref-arch-streaming-cdc-05188366dc97a320f5318faacfaf0b1c.png",
  "Spark Structured Streaming architecture on Databricks on AWS",
  DOCS + "lakehouse-architecture/reference#streaming-and-change-data-capture-cdc",
  "Reference flow — streaming and change data capture (CDC)",
  [
      "**Left: message queues/streams** — Apache Kafka (or Amazon MSK) and Amazon Kinesis carry events (clicks, IoT readings) and database change events (CDC).",
      "**Structured Streaming** (the streaming engine inside Spark, used by both notebooks and Lakeflow pipelines) reads the stream continuously or in micro-batches.",
      "**CDC data** flows into **AUTO CDC** (formerly APPLY CHANGES) in a pipeline, which applies inserts/updates/deletes in the right order to a target table (SCD type 1 or 2).",
      "**Delta tables in Unity Catalog** are the sink; they are immediately queryable by SQL/BI and can themselves be read as a stream by the next layer.",
  ],
  "Streaming on Databricks is \"the same tables, updated continuously\". A Delta table can be both a streaming *sink* and a streaming *source*, which is how bronze → silver → gold stays incremental.",
  "Professional §2–3: Kafka/Kinesis → Structured Streaming; ordered upserts from a change feed → AUTO CDC (`SEQUENCE BY`), SCD Type 2 → `STORED AS SCD TYPE 2`.")

I("refarch_ml", DB + "aws-ref-arch-ai-8da92b8e6ce0f7e3f1cb2c0b18b66be2.png",
  "Machine learning and AI reference architecture for Databricks on AWS",
  DOCS + "lakehouse-architecture/reference#machine-learning-and-ai-traditional",
  "Reference flow — machine learning and AI (traditional)",
  [
      "**Input:** the same curated (silver/gold) Delta tables data engineers produce.",
      "**Feature engineering / Feature Store** turns columns into reusable model inputs (features) registered in Unity Catalog.",
      "**Training** with ML libraries or **AutoML**; experiments tracked with **MLflow**; models registered in the **Unity Catalog model registry**.",
      "**Serving:** batch scoring in jobs, or real-time **Model Serving** endpoints.",
  ],
  "As a data engineer you are the *supplier* for this path: if your gold tables are late, wrong or ungoverned, every model built on them is too. Lineage in Unity Catalog connects your tables to the models that consume them.",
  "Out of scope for deep ML questions, but useful context for §1 \"what is the Data Intelligence Platform\" and for lineage questions (models appear as lineage nodes).")

I("refarch_agent", DB + "aws-ref-arch-ai-agent-b4a4b90b6e8f613bf386acb8a6e21c52.png",
  "AI application reference architecture for Databricks on AWS",
  DOCS + "lakehouse-architecture/reference#agent-applications",
  "Reference flow — agent (GenAI) applications",
  [
      "**Data side:** documents and tables are prepared by pipelines and indexed in **Vector Search** (a search index over embeddings — numeric representations of meaning).",
      "**Agent side:** an agent (built with Agent Bricks / the agent framework) retrieves from Vector Search and tables, calls an LLM through **AI Gateway**, and is deployed with **Model Serving**.",
      "**Governance:** Unity Catalog governs the source tables, indexes, functions (tools) and the model.",
  ],
  "GenAI apps are only as good as the governed, fresh data behind them — a pipeline problem. The engineer's job is the left half of this picture.",
  "Context only; the DE exams test AI Functions (`ai_query`, `ai_classify`…) inside SQL pipelines, not agent building.")

I("refarch_bi", DB + "aws-ref-arch-bi-114ee3ddee9652bd81a1f858b753ca0d.png",
  "BI and SQL analytics reference architecture for Databricks on AWS",
  DOCS + "lakehouse-architecture/reference#bi-and-sql-analytics",
  "Reference flow — BI and SQL analytics",
  [
      "**Gold tables** (and metric views) in Unity Catalog are the input.",
      "**SQL warehouses** (compute built for SQL, ideally serverless) execute the queries, using Photon and caching.",
      "**Consumers:** Databricks **AI/BI dashboards**, **Genie** spaces, the **SQL editor**, and external BI tools such as Tableau, Power BI or Amazon QuickSight over JDBC/ODBC.",
  ],
  "Analysts never touch clusters — they point a SQL tool at a warehouse. Your gold layer design (clean names, aggregates, metric views) is what they experience.",
  "Associate §1.2: *\"BI dashboards / ad-hoc SQL\"* → **SQL warehouse** (serverless preferred), not an all-purpose cluster.")

I("refarch_apps", DB + "aws-ref-arch-apps-ca7dc3f20457a43b16da0fbfef855f9a.png",
  "Business Apps for Databricks on AWS",
  DOCS + "lakehouse-architecture/reference#business-apps",
  "Reference flow — business apps with Databricks Apps and Lakebase",
  [
      "**Databricks Apps** host web apps (Streamlit, Dash, React…) on serverless compute, authenticated with workspace identity.",
      "**Lakebase** is a managed Postgres (OLTP — many small, fast reads/writes) database; tables can be **synced** from Delta tables so apps get low-latency lookups.",
      "Apps write back to Lakebase; that data can flow back into the lakehouse for analytics.",
  ],
  "Lakehouse tables are great for analytics (big scans) but not for per-click app lookups; Lakebase fills that gap without leaving the platform.",
  "Context: know that Lakebase = operational (OLTP) Postgres, not a replacement for Delta tables.")

I("refarch_lhfed", DB + "aws-ref-arch-lh-federation-61f3ad4b493bfa2a733bd4ad8f875060.png",
  "Lakehouse federation reference architecture for Databricks on AWS",
  DOCS + "lakehouse-architecture/reference#lakehouse-federation",
  "Reference flow — Lakehouse Federation (query in place)",
  [
      "**External databases** (MySQL, PostgreSQL, Amazon Redshift, Snowflake…) stay where they are.",
      "A **connection** (stored credentials) and a **foreign catalog** in Unity Catalog mirror their databases/tables as read-only objects.",
      "Queries from SQL warehouses or notebooks are **pushed down** to the external system where possible; results come back without an ETL copy.",
  ],
  "Federation is for *exploration, occasional joins and migration* — no pipeline to build. For heavy, repeated analytics you still ingest the data (Lakeflow Connect) so it runs at lakehouse speed.",
  "Associate §7 / Professional §7: *\"query a Postgres table from Databricks without copying it, governed by Unity Catalog\"* → **Lakehouse Federation** (CREATE CONNECTION + CREATE FOREIGN CATALOG).")

I("refarch_catfed", DB + "aws-ref-arch-cat-federation-d40d2234423c48e8f3025c65b96ba429.png",
  "Catalog federation reference architecture for Databricks on AWS",
  DOCS + "lakehouse-architecture/reference#catalog-federation",
  "Reference flow — catalog federation (Hive Metastore / AWS Glue)",
  [
      "**External catalogs** (a legacy Hive Metastore or the AWS Glue Data Catalog) already describe tables in S3.",
      "**Catalog federation** exposes them as a foreign catalog in Unity Catalog; Databricks reads the files directly from object storage (no query pushdown to another engine).",
      "Unity Catalog permissions and lineage now apply on top — a common step in migrating to Unity Catalog.",
  ],
  "Lets you govern and query tables registered elsewhere while you migrate, instead of a big-bang move.",
  "Recognise the difference: **query federation** pushes queries to another database; **catalog federation** reads files described by another catalog.")

I("refarch_3p", DB + "aws-ref-arch-3p-sharing-8de9563e6906406c04b83341104fd90f.png",
  "Enterprise data sharing reference architecture for Databricks on AWS",
  DOCS + "lakehouse-architecture/reference#share-data-with-3rd-party-tools",
  "Reference flow — sharing with third-party tools (OpenSharing open protocol)",
  [
      "The **provider** creates a **share** in Unity Catalog containing tables/views.",
      "A **recipient** outside Databricks gets a credential file/token (open sharing).",
      "Their tool (pandas, Spark, Power BI, Tableau…) reads the data **directly from the provider's object storage** through the OpenSharing server — no copy, no export.",
  ],
  "Sharing without copying means the consumer always sees current data and the provider keeps control (revoke the recipient → access ends).",
  "Associate §7 / Professional §6–7: share with a partner *not* on Databricks → **open sharing** (token). Delta Sharing was renamed **OpenSharing**.")

I("refarch_d2d", DB + "aws-ref-arch-d2d-sharing-c6f63bc6e5f9e0a005d4e57f619cba31.png",
  "Consume shared data from Databricks for Databricks on AWS",
  DOCS + "lakehouse-architecture/reference#consume-shared-data-from-databricks",
  "Reference flow — Databricks-to-Databricks sharing",
  [
      "Provider and recipient are both Unity Catalog-enabled workspaces — possibly different accounts, regions or clouds.",
      "The recipient is identified by its **metastore sharing identifier** (no token file).",
      "The recipient mounts the share as a **catalog** and queries it like local tables; notebooks, volumes and models can be shared too.",
  ],
  "D2D sharing is the most secure form: identity-based, auditable on both sides, and supports more asset types.",
  "Exam keyword: *\"recipient also uses Databricks with Unity Catalog\"* → **Databricks-to-Databricks** sharing (sharing identifier), and cross-region sharing may incur egress cost.")

I("lakehouse_diagram", DB + "lakehouse-diagram-865ba5c041f60df99ff6bee1ebaad26d.png",
  "A diagram of the lakehouse architecture using Unity Catalog and delta tables",
  DOCS + "lakehouse/",
  "What a lakehouse is — Delta tables + Unity Catalog on cloud storage",
  [
      "**Bottom: cloud object storage** — cheap, durable, unlimited (S3). This is the *data lake* part.",
      "**Delta Lake tables** on top of the files add warehouse features: ACID transactions, schema enforcement, time travel, MERGE/UPDATE/DELETE.",
      "**Unity Catalog** above that governs every table, view, volume, function and model — permissions, lineage, audit, discovery.",
      "**Top: workloads** — ETL, streaming, SQL/BI, data science/ML — all reading the *same* tables.",
  ],
  "A lakehouse = *lake storage* + *warehouse reliability* + *one governance layer*. You stop keeping two copies of data (one in a lake for ML, one in a warehouse for BI).",
  "Associate §1.1: the answer to *\"benefit of a lakehouse\"* is one copy of data in open formats serving BI **and** AI with unified governance.")

I("dip_engine", DB + "data_intelligence_engine-5293849e711ddffe8e6e86418e36ae31.png",
  "Databricks Data Intelligence Platform",
  DOCS + "introduction/",
  "The Data Intelligence Platform — layers at a glance",
  [
      "**Bottom layer:** your cloud account's storage and security — Databricks runs on top of *your* AWS, it doesn't own your data.",
      "**Open storage format:** Delta Lake (with UniForm/Iceberg compatibility) keeps data readable by any engine.",
      "**Governance:** Unity Catalog — one place for access control, lineage, quality, discovery.",
      "**Data Intelligence Engine:** AI that understands *your* data's semantics — powers predictive optimization, the Assistant, Genie natural-language querying, smart search.",
      "**Top: workloads** — ETL & pipelines, orchestration, data warehousing, real-time, data science & AI.",
  ],
  "\"Data Intelligence\" = the platform uses AI on its own metadata (usage, lineage, comments) to tune and explain your data. For a data engineer this shows up as features you *don't* have to do manually (auto-optimization, auto-tuned warehouses, AI-generated comments).",
  "Associate §1.1: recognise the layers and that the platform integrates with the customer's cloud storage and security.")

# =============================================================================== platform / compute / workspace
I("compute_form", DB + "simple-form-ca9c44423abe9f43bc9df4c75d9cb7c9.png",
  "Simple compute form", DOCS + "compute/configure",
  "Creating classic compute — the simple compute form",
  [
      "**Name and policy** at the top: a *compute policy* is an admin template that limits what you can pick (instance types, max workers) — a cost-control tool.",
      "**Machine learning toggle / Databricks Runtime version:** the runtime is the bundle of Spark + Delta + libraries the machine boots with. Choose an **LTS** (long-term support) version for production.",
      "**Photon acceleration:** the vectorized C++ engine — faster SQL/DataFrame work, higher DBU rate.",
      "**Worker type & min/max workers (autoscaling):** how big each machine is and how many the cluster may grow/shrink between.",
      "**Single node** option: driver only, no workers — fine for small data and learning.",
      "**Terminate after N minutes of inactivity (auto-termination):** stops paying for idle machines.",
      "**Access mode** (in Advanced): *Standard* (shared, multiple users, Unity Catalog fine-grained security) vs *Dedicated* (single user/group).",
  ],
  "Every field here is a cost or capability lever. Most exam \"why did my cluster cost so much / fail to start / not see Unity Catalog tables\" answers live on this form: auto-termination, autoscaling limits, policy, access mode, runtime version.",
  "Associate §1.2, §6.5 / Professional §5: auto-termination for idle cost; job compute (not all-purpose) for scheduled jobs; access mode must be Standard or Dedicated for Unity Catalog; pools reduce start time.")

I("spark_config", DB + "spark-config-5b5ac01ba98ce183a659f35b2dbeee74.png",
  "Spark configuration", DOCS + "compute/configure",
  "Setting Spark configuration properties on classic compute",
  [
      "In **Advanced → Spark**, the *Spark config* box takes one `key value` pair per line (for example `spark.sql.shuffle.partitions 200`).",
      "These are applied when the cluster starts, for every notebook/job attached to it.",
      "The same properties can instead be set per session in code with `spark.conf.set(...)`.",
  ],
  "Cluster-level config is for settings that must be true for everyone using that compute; per-session config is for one notebook or job. Serverless compute only allows a small set of supported properties.",
  "Professional §5: tuning knobs such as shuffle partitions/AQE are set here or in code; on serverless many low-level configs are not settable.")

I("env_vars", DB + "environment-variables-09dc86941d755fddfaf69f746f6dc5f7.png",
  "Environment Variables field", DOCS + "compute/configure",
  "Setting environment variables on classic compute",
  [
      "Also under **Advanced → Spark**, the *Environment variables* box takes `NAME=value` lines.",
      "Values can reference secrets with `{{secrets/scope/key}}` so credentials never appear in plain text.",
      "Init scripts and your code read them as normal OS environment variables.",
  ],
  "Use for configuration that tooling expects from the environment (e.g. a library's endpoint), and use secret references for anything sensitive.",
  "Professional §6: never hard-code credentials — reference **Databricks secrets**.")

I("notebook_demo", "https://assets.docs.databricks.com/_static/images/notebooks/notebook-demo.gif",
  "Demo of Databricks notebook", DOCS + "notebooks/",
  "A Databricks notebook in action (animated)",
  [
      "**Cells** hold code (Python, SQL, Scala, R) or Markdown; each cell runs on the attached compute and shows its result below.",
      "**Language magic commands** (`%sql`, `%python`, `%md`, `%run`) let you mix languages in one notebook.",
      "**Results** render as tables with built-in charts and download options.",
      "The **compute selector** at the top shows what the notebook is attached to (serverless or a cluster).",
  ],
  "A notebook is your interactive workbench: explore data, build transformations, and later schedule the same notebook as a job task.",
  "Associate §1/§3: `%run` includes another notebook; `dbutils.widgets` parameterize notebooks for jobs; notebooks are versioned with Git folders.")

I("volume_model", DB + "object-model-volume-d472dba24dca8002ff629cde896d4753.png",
  "Unity Catalog object model diagram, focused on volume", DOCS + "volumes/",
  "Where volumes sit in Unity Catalog",
  [
      "Top: **metastore** → **catalog** → **schema** (the same three-level namespace as tables).",
      "Inside a schema, a **volume** sits next to tables, views, functions and models.",
      "A volume governs **files** (CSV, JSON, images, PDFs, wheels) rather than rows; its path is `/Volumes/<catalog>/<schema>/<volume>/...`.",
      "Volumes are *managed* (storage handled by Unity Catalog) or *external* (pointing at an external location you control).",
  ],
  "Volumes replace DBFS mounts: file access gets the same GRANT-based permissions and auditing as tables. Auto Loader and COPY INTO commonly read landing files from a volume.",
  "Associate §1/§2/§7: non-tabular files → **volume**; privileges are `READ VOLUME` / `WRITE VOLUME`; path format `/Volumes/c/s/v/`.")

I("query_profile_summary", DB + "query-profile-summary-4e219e1124680c6f61b9a3bc426072c9.png",
  "Query execution summary simple view", DOCS + "sql/user/queries/query-profile",
  "Query history — the query summary panel",
  [
      "Open **Query History**, click a query: the panel shows **status, duration, rows returned, bytes read**, and which **warehouse/compute** ran it.",
      "The time breakdown splits **scheduling / waiting for compute**, **optimizing**, and **executing** — tells you whether the problem is the query or a queue.",
      "Metrics such as *bytes read from cache* and *files/partitions pruned* show whether data skipping worked.",
  ],
  "First stop when \"the dashboard is slow\": is time spent queuing (scale the warehouse) or executing (fix the query/table layout)?",
  "Associate §6 / Professional §4–5: use **query history + query profile** to diagnose slow SQL; long queue time → increase warehouse size/max clusters.")

I("query_profile_details", DB + "query-profile-details-432767aba97d9a4a5fb7d5d7c8a396f4.png",
  "Query profile details", DOCS + "sql/user/queries/query-profile",
  "The query profile — operator-level details",
  [
      "**See query profile** opens a graph (tree) of **operators**: scans, filters, joins, aggregations, exchanges (shuffles).",
      "Each node shows **time spent, rows in/out, memory, spill**; the most expensive nodes are highlighted.",
      "Click a **scan** node to see files read vs pruned; click a **join** to see the strategy (broadcast vs shuffle hash/sort-merge).",
  ],
  "This is the SQL-warehouse equivalent of the Spark UI's SQL tab. Look for the fattest node: a full scan (add clustering / filters), a huge shuffle (skew or missing broadcast), or spill to disk (more memory / fix skew).",
  "Professional §4–5: identify **spill, skew, exploding joins, missing pruning** from the query profile.")

I("spark_ui_db", DB + "spark-ui-1effb898029c011d46288302118e96ce.png",
  "Spark UI", DOCS + "compute/troubleshooting/debugging-spark-ui",
  "Opening the Spark UI from a Databricks compute resource",
  [
      "Go to **Compute → your cluster → Spark UI** tab (for a job run, open the run → *Spark UI*).",
      "Tabs across the top: **Jobs, Stages, Storage, Environment, Executors, SQL/DataFrame, Structured Streaming**.",
      "Start at **Jobs/SQL** to find the slow query, then drill into its **stages** and **tasks**.",
  ],
  "The Spark UI is where you *see* what your code did: how many tasks ran, how long each took, how much data was shuffled or spilled.",
  "Associate §6 / Professional §4–5, §8: the Spark UI is available for classic compute; serverless shows query profiles instead.")

I("restore_metrics", DB + "restore-metrics-9e4db0d85102a172c50c84a2cc605d87.png",
  "Restore metrics example", DOCS + "delta/history",
  "RESTORE output — what Delta reports after rolling back a table",
  [
      "`RESTORE TABLE t TO VERSION AS OF n` (or `TIMESTAMP AS OF`) returns one row of metrics.",
      "Columns include **table size after restore**, **number of files after restore**, **files removed**, **files restored**, and their sizes.",
      "The restore itself is a **new commit** in the transaction log — history is not erased, so you can even undo the restore.",
  ],
  "RESTORE is a metadata operation: Delta re-points the table at the older set of data files. It only works if those files still exist — after VACUUM removes them, the old versions cannot be restored.",
  "Associate §3 / Professional §3: RESTORE creates a new version; **VACUUM** limits how far back time travel/restore can go (default retention 7 days).")

I("po_dropdown", DB + "po-skip-reasons-run-type-dropdown-690fd44f570ac1a502d866351e6d611f.png",
  "Catalog Explorer History tab with run-type dropdown showing automatic runs and a skipped VACUUM",
  DOCS + "optimizations/predictive-optimization",
  "Predictive optimization in a table's History tab",
  [
      "In **Catalog Explorer → table → History**, the run-type dropdown filters **All runs / Automatic runs / Manual runs**.",
      "*Automatic runs* are operations predictive optimization performed for you (OPTIMIZE, VACUUM, ANALYZE).",
      "A row marked **Not applied** in the *Operation* column means predictive optimization evaluated the table but skipped the operation.",
  ],
  "Predictive optimization removes the chore of scheduling OPTIMIZE/VACUUM jobs on Unity Catalog **managed** tables; the History tab is how you audit what it did.",
  "Professional §5: predictive optimization = **managed tables only**, runs on serverless, enabled at account/catalog/schema level; check `system.storage.predictive_optimization_operations_history`.")

I("po_skip", DB + "po-skip-reasons-catalog-explorer-23718dc2b98d310b2e0bc12f210ef318.png",
  "Catalog Explorer history tab showing predictive optimization skip reasons",
  DOCS + "optimizations/predictive-optimization",
  "Why predictive optimization skipped a table",
  [
      "Click a **Not applied** row to open the skip reason.",
      "Typical reasons: the table is too small, nothing changed since the last run, or a setting prevents the operation.",
      "Use the reason to decide whether to act (e.g. nothing needed) or change a setting.",
  ],
  "\"Skipped\" is usually a sign of health, not failure — predictive optimization only spends compute when it expects a benefit.",
  "Professional §4–5: troubleshoot maintenance via the History tab and the predictive optimization system table.")

# =============================================================================== unity catalog
I("ext_locations", DB + "external-locations-overview-b859ea8737cef28752918431fd816730.png",
  "Relationship between storage credentials, external locations, and cloud storage",
  DOCS + "connect/unity-catalog/cloud-storage/",
  "Storage credentials → external locations → cloud storage paths",
  [
      "A **storage credential** wraps an AWS **IAM role** that is allowed to read/write certain S3 buckets.",
      "An **external location** = *one S3 path* + *one storage credential*. Several external locations can reuse the same credential.",
      "Users never see the IAM role; they are granted privileges on the external location (`READ FILES`, `WRITE FILES`, `CREATE EXTERNAL TABLE`, `CREATE EXTERNAL VOLUME`).",
      "External tables and external volumes must live under a path covered by an external location.",
  ],
  "This two-object design separates *who can authenticate to AWS* (admins manage credentials) from *who can use which folder* (GRANTs on external locations).",
  "Associate §7 / Professional §6–7: to create an external table on `s3://bucket/path` you need an **external location** covering that path and `CREATE EXTERNAL TABLE` on it.")

I("clean_rooms", DB + "clean-rooms-flow-output-e68cf079658e82c4fee80501d998a4ce.png",
  "Clean rooms simple architecture and flow, with output tables", DOCS + "clean-rooms/",
  "How a Databricks Clean Room works",
  [
      "Two (or more) **collaborators** each add their own data assets to a shared **clean room** — neither sees the other's raw rows.",
      "Approved **notebooks** run inside the clean room on serverless compute against the combined data.",
      "Results are written to **output tables** that are shared back only to the designated collaborator.",
  ],
  "Clean rooms answer *\"we want to join our customer lists to measure overlap, but neither side may see the other's data\"* — privacy-safe collaboration built on OpenSharing.",
  "Associate §7 / Professional §6: privacy-preserving joint analysis → **Clean Rooms**; plain read-only distribution → **OpenSharing**.")

I("lineage_overview", DB + "uc-lineage-overview-96ca9004e65531e65b9dfdb4f30473d6.png",
  "Lineage overview", DOCS + "data-governance/unity-catalog/data-lineage",
  "Unity Catalog lineage graph — overview",
  [
      "Open a table in **Catalog Explorer → Lineage → See lineage graph**.",
      "**Nodes** are tables, views, ML model versions, external assets and file paths; **edges** show data flowing from upstream (left) to downstream (right).",
      "Expand a node with **+** to walk further up or down the chain.",
  ],
  "Lineage is captured **automatically** from queries run on Unity Catalog — no annotations needed. It answers \"what breaks if I change this table?\" and \"where did this number come from?\"",
  "Associate §7 / Professional §7: lineage is automatic for Unity Catalog workloads, down to **column level**; queryable through `system.access.table_lineage` / `column_lineage`.")

I("lineage_details", DB + "uc-lineage-details-598f25ffcce29065c3f5e9117f01e62d.png",
  "Lineage graph", DOCS + "data-governance/unity-catalog/data-lineage",
  "Lineage details panel for a connection",
  [
      "Click an **edge** (arrow) between two nodes.",
      "The **Lineage details** panel lists the source and target, and the notebooks, jobs, pipelines or queries that created the connection.",
  ],
  "This is how you find *which job* writes a table — essential for impact analysis and incident response.",
  "Professional §4/§7: trace a bad downstream table back to the job that produced it.")

I("lineage_column", DB + "uc-column-lineage-c8dfa626d400501fd428b1606ad74e7c.png",
  "Full menu column lineage", DOCS + "data-governance/unity-catalog/data-lineage",
  "Column-level lineage — where a column came from",
  [
      "Click a **column** (here `revenue`) inside a table node.",
      "The graph highlights the **upstream columns** it was derived from, across every intermediate table.",
  ],
  "Column lineage is what auditors and PII reviews need: if `email` is sensitive, you can see every downstream column derived from it.",
  "Professional §6–7: column lineage supports impact analysis and propagating PII classification.")

I("udf_lineage_tab", DB + "udf-lineage-tab-2ce6d52961687a3d9029897bf0e8a050.png",
  "The Lineage tab for a UDF in Catalog Explorer", DOCS + "data-governance/unity-catalog/data-lineage",
  "Lineage for a Unity Catalog function (UDF)",
  [
      "Unity Catalog **functions** have their own Lineage tab.",
      "It lists the tables/views that use the function and the queries, notebooks and jobs that call it.",
  ],
  "Before changing a shared function you can see every consumer — the same safety net tables get.",
  "Associate §3 / Professional §1: UC functions are governed objects with lineage, unlike session-scoped Python UDFs.")

I("udf_lineage_graph", DB + "udf-lineage-graph-details-17f4b6e1ac0d73c3c25749b2550e5886.png",
  "A UDF shown in the Lineage details panel of the lineage graph", DOCS + "data-governance/unity-catalog/data-lineage",
  "A UDF on a lineage edge",
  [
      "The edge between a source table and a view lists the **function** that transformed the data.",
  ],
  "Lineage records *how* data was transformed, not just *that* it moved.",
  "Context for lineage questions.")

I("lineage_genie", DB + "ai-assistant-data-lineage-59805c2d5fc60d4324eec18d19c99d82.png",
  "Genie Code provides table lineage and insights", DOCS + "data-governance/unity-catalog/data-lineage",
  "Asking the assistant about lineage in natural language",
  [
      "In the assistant, ask *\"show me downstream lineages\"* for a table.",
      "It answers from Unity Catalog lineage metadata and summarizes affected assets.",
  ],
  "The \"Data Intelligence\" idea in practice: metadata becomes something you can ask questions of.",
  "Context only.")

I("metric_views", DB + "what-is-e47897bcd7c9a7a16b119c3b1857ee42.png",
  "Diagram showing that metric views are defined on source tables and consumed by many interfaces",
  DOCS + "metric-views/",
  "Metric views — define a metric once, use it everywhere",
  [
      "**Bottom:** source tables (facts and dimensions).",
      "**Middle:** a **metric view** (YAML definition in Unity Catalog) declares *dimensions* (things you group by) and *measures* (aggregations such as `SUM(revenue)`).",
      "**Top:** consumers — SQL (`MEASURE(revenue)`), AI/BI dashboards, Genie, external BI tools — all get the same number.",
  ],
  "Stops the \"three dashboards, three definitions of revenue\" problem. Measures are aggregated correctly at whatever grain the query asks for.",
  "Professional §9: semantic layer → **metric views**, queried with `MEASURE()`.")

I("system_tables_erd", DB + "system-tables-erd-690b80220d077015a023f90d59ff7560.svg",
  "Entity relationship diagram of the Databricks system tables", DOCS + "admin/system-tables/",
  "System tables — how they join together",
  [
      "Each box is a system table in the `system` catalog, grouped by schema: `billing`, `access`, `compute`, `lakeflow`, `query`, `storage`…",
      "Lines show the **keys** you join on — e.g. `billing.usage.usage_metadata.job_id` → `lakeflow.jobs.job_id`, `cluster_id` → `compute.clusters`, `warehouse_id` → `compute.warehouses`.",
      "Primary/foreign keys tell you the grain of each table (one row per usage record, per job run, per query…).",
  ],
  "System tables are Databricks' own operational data as Delta tables. The ERD is your map for answering *\"which job cost the most last month?\"* (billing.usage ⨝ list_prices ⨝ lakeflow.jobs).",
  "Associate §6 / Professional §4–5: cost → `system.billing.usage` + `list_prices`; audit → `system.access.audit`; lineage → `system.access.*_lineage`; job runs → `system.lakeflow.*`.")

# =============================================================================== ingestion
I("etl_stack", DB + "etl-stack-2654dc0593041b5291eb7434683080c6.png",
  "ETL stack diagram", DOCS + "ingestion/",
  "Layers of the ingestion/ETL stack — from fully managed to fully custom",
  [
      "**Top (most managed):** Lakeflow Connect managed connectors — point-and-click, Databricks runs it.",
      "**Middle:** declarative pipelines (Lakeflow Spark Declarative Pipelines) with Auto Loader / streaming tables — you write the *what*, the engine handles the *how*.",
      "**Bottom (most control):** Structured Streaming and Spark code in jobs — you manage checkpoints, retries, scaling.",
  ],
  "Pick the highest layer that does the job: less code, fewer failure modes, less ops. Drop down a layer only for custom logic the higher one cannot express.",
  "Associate §2 / Professional §2: *\"minimal operational overhead\"* points up the stack; *\"custom sink / foreachBatch / fine control\"* points down.")

I("lfc_saas_orch", DB + "saas-connector-orchestration-18ab6ef96dab616bb8d5bfb122f33bd9.png",
  "Pipeline orchestration diagram for SaaS connectors", DOCS + "ingestion/lakeflow-connect/",
  "Lakeflow Connect — how a SaaS connector pipeline runs",
  [
      "A **connection** in Unity Catalog stores the SaaS credentials (OAuth).",
      "An **ingestion pipeline** calls the SaaS API and writes **streaming tables** in a destination catalog/schema.",
      "A **job** (schedule) triggers the pipeline; each run pulls only new/changed records.",
  ],
  "For SaaS sources there is no gateway — the pipeline talks to the vendor API directly on serverless compute.",
  "Associate §2: SaaS connector = connection + ingestion pipeline (+ schedule).")

I("lfc_db_orch", DB + "database-connector-orchestration-d6d9fba6b1a6b61da413e0d800334d40.png",
  "Pipeline orchestration diagram for database connectors", DOCS + "ingestion/lakeflow-connect/",
  "Lakeflow Connect — how a database connector runs (gateway + pipeline)",
  [
      "An **ingestion gateway** runs **continuously** as its own task on classic compute near the database; it reads the change log (CDC) and snapshots.",
      "It stages changes in a Unity Catalog **volume**.",
      "A separate **ingestion pipeline** (scheduled, serverless) applies the staged changes to destination **streaming tables**.",
  ],
  "Two parts because the database must be read continuously (so no changes are lost from its log) while applying changes can be batched to save cost.",
  "Associate §2 / Professional §2: database connectors need a **gateway** (always-on) + **ingestion pipeline**; the source must have CDC/change tracking enabled.")

# =============================================================================== pipelines
I("ldp_concepts", DB + "dlt-core-concepts-6bc9894d3682035cadac19f3980875ae.png",
  "How the core concepts of pipelines relate to each other", DOCS + "ldp/concepts",
  "Lakeflow Spark Declarative Pipelines — core concepts",
  [
      "A **pipeline** is the unit you deploy and run; it contains source code files (SQL/Python).",
      "Inside, **flows** move data from **sources** to **targets**.",
      "Targets are **streaming tables** (incremental, append/CDC), **materialized views** (results kept up to date, recomputed incrementally when possible) and **sinks** (Kafka, external Delta).",
      "The engine builds a **dependency graph (DAG)** from your definitions and runs everything in the right order.",
  ],
  "You declare *what* each dataset is; the pipeline works out *order, incrementality, retries and infrastructure*.",
  "Associate §3 / Professional §2–3: streaming table for append-only/CDC ingest; materialized view for aggregates/joins over changing data.")

I("exp_flow", DB + "flow-graph-c2f8bac291da88399a8d8d13296b7c38.png",
  "Pipeline expectations flow graph", DOCS + "ldp/expectations",
  "Expectations in the pipeline graph",
  [
      "Each dataset node in the pipeline graph shows its **expectations** (data-quality constraints).",
      "Selecting a dataset shows **records passed / failed** per expectation in the data quality tab.",
  ],
  "Quality rules live next to the transformation and are measured on every update — visible data quality, not a separate test suite.",
  "Associate §3: `CONSTRAINT name EXPECT (cond)` = warn (keep row, count failure).")

I("exp_failure", DB + "flow-failure-bc56274739638e71c067e8740b190909.png",
  "Pipeline flow failure explanation graph", DOCS + "ldp/expectations",
  "When an expectation fails the update — ON VIOLATION FAIL UPDATE",
  [
      "An expectation declared with `ON VIOLATION FAIL UPDATE` stops the flow at the first bad record.",
      "The update fails, the transaction is rolled back, and the error names the expectation and record.",
  ],
  "Use FAIL for invariants that must never break (e.g. primary key not null) — bad data never lands.",
  "Associate §3: three actions — **warn** (default, keep), **DROP ROW** (discard), **FAIL UPDATE** (stop).")

I("exp_multi", DB + "multiple-expectations-e760f5dee94c9619be11e355f3b3dc17.png",
  "Pipeline with multiple expectations flow graph", DOCS + "ldp/expectations",
  "Multiple expectations on one dataset",
  [
      "A dataset can carry several expectations, each with its own action.",
      "In Python, `@dp.expect_all`, `@dp.expect_all_or_drop`, `@dp.expect_all_or_fail` take a dict of rules.",
      "Metrics are reported per expectation.",
  ],
  "Group related rules; quarantine pattern = one table keeps valid rows (`expect_all_or_drop`), another keeps the inverse for review.",
  "Professional §3: quarantine invalid records rather than silently dropping them when auditability matters.")

# =============================================================================== jobs
I("task_deps_diagram", DB + "task-dependencies-diagram-7330f125a5f294e862dd5223baed4453.png",
  "Task dependencies example diagram", DOCS + "jobs/run-if",
  "Task dependencies — a four-task example job",
  [
      "**Task 1** is the root; **Tasks 2 and 3** depend on it and can run in parallel.",
      "**Task 4** depends on both 2 and 3.",
      "Each dependent task has a **Run if** condition deciding whether it runs given its parents' outcomes.",
  ],
  "Jobs are DAGs: dependencies define order and parallelism.",
  "Associate §4: run-if options — **All succeeded** (default), **At least one succeeded**, **None failed**, **All done**, **At least one failed**, **All failed**.")

I("task_deps_flow", DB + "task-dependencies-flow-34b60644858ce1f6493cad3ebcbade71.png",
  "Task dependencies example flow", DOCS + "jobs/run-if",
  "How Run-if conditions play out",
  [
      "The flow shows which tasks run or are **skipped/excluded** given each upstream outcome.",
      "A cleanup/notification task with *All done* runs even if upstream failed.",
  ],
  "Run-if lets you express \"always clean up\" or \"run fallback only on failure\" without extra code.",
  "Associate §4: pick **All done** for cleanup, **At least one failed** for failure handlers.")

I("job_list_callouts", DB + "jobs-list-screenshot-9bda7e63ad2514aac69cdc485a2ca54f.png",
  "Jobs list view with callouts", DOCS + "jobs/monitor",
  "Jobs & Pipelines list",
  [
      "The **Jobs & pipelines** page lists every job and pipeline you can see.",
      "Numbered callouts mark filters: owner, type (job/pipeline/ingestion), tags, favorites, search.",
  ],
  "Your starting screen for monitoring — filter to your team's jobs with tags.",
  "Associate §4/§6: tag jobs for ownership and cost attribution.")

I("runs_unified", DB + "runs-list-unified-4936fbdcf5e61b3d11a0055a02d765e6.png",
  "Unified runs list", DOCS + "jobs/monitor",
  "Runs tab — job and pipeline runs together",
  [
      "The **Runs** tab combines job runs and pipeline updates.",
      "Filters at the top (status, time, job), a graph of runs over time, and the run list below.",
  ],
  "One place to spot failure spikes across everything scheduled.",
  "Associate §6: monitor runs and identify failures.")

I("runs_count", DB + "jobs-finished-runs-count-graph-53227e11e236134ca1af1086afc1d6d5.png",
  "Jobs finished runs count graph", DOCS + "jobs/monitor",
  "Finished runs graph (last 48 hours, by status)",
  [
      "Bars show runs completed per time bucket, colour-coded by result (succeeded, failed, etc.).",
  ],
  "A red bar cluster = something systemic (a source outage, an expired credential) rather than one bad job.",
  "Context for monitoring questions.")

I("runs_list", DB + "job-runs-list-7b350f76a76766c923946e10233cf42a.png",
  "Runs list", DOCS + "jobs/monitor",
  "Runs list — 60 days of history",
  [
      "Each row: start time, job, **trigger** (schedule, file arrival, manual, continuous), duration, status.",
      "Click a run to open its details and task outputs.",
  ],
  "Run history is kept 60 days in the UI; for longer, query `system.lakeflow.job_run_timeline`.",
  "Professional §4: long-term run analytics → system tables.")

I("jobs_matrix", DB + "jobs-matrix-view-65c38b6a00bc5962ad2ed9548bb9458a.png",
  "Jobs matrix view", DOCS + "jobs/monitor",
  "Matrix view — one job's history, task by task",
  [
      "Columns = runs (newest on the left), rows = the job total plus each task.",
      "Bar colour = status, bar height = duration.",
  ],
  "Shows *which task* fails intermittently or is getting slower over time.",
  "Associate §4/§6: diagnose flaky tasks; then repair run.")

I("jobs_graph", DB + "jobs-graph-view-b5531192581a05630243feaa9c52178b.png",
  "Jobs graph view", DOCS + "jobs/monitor",
  "Graph view — a run's task DAG",
  [
      "Tasks as boxes with arrows for dependencies, coloured by status.",
      "Click a failed task to see its error and output; use **Repair run** to rerun only failed tasks and their dependents.",
  ],
  "Repair saves time and money — successful tasks are not rerun.",
  "Associate §4: **Repair run** reruns failed + downstream tasks only.")

I("jobs_timeline", DB + "jobs-timeline-view-1d4d752cd20e85134bd9b40e3235f8f7.png",
  "Jobs timeline view", DOCS + "jobs/monitor",
  "Timeline view — when each task started and ended",
  [
      "Horizontal bars per task on a time axis (a Gantt chart).",
      "Gaps reveal waiting (e.g. compute start-up); long bars reveal the critical path.",
  ],
  "Optimise the longest chain of dependent tasks; parallel tasks off that path don't shorten the run.",
  "Professional §5: reduce wall-clock time — shared job compute/pools/serverless to cut start-up gaps.")

I("jobs_listview", DB + "jobs-list-view-ba297492289f531b0f4de578675fff74.png",
  "Jobs list view", DOCS + "jobs/monitor",
  "List view of a run's tasks",
  [
      "Table of tasks with status, type, resource (compute), duration and dependencies.",
  ],
  "Quick way to compare task durations and see which compute each used.",
  "Context.")

I("jobs_foreach", DB + "jobs-for-each-task-run-history-43e8013b346eb31d140a0bf392ac5550.png",
  "Jobs For each task run history", DOCS + "jobs/monitor",
  "For each task — iterations table",
  [
      "A **For each** task runs a nested task once per input value (e.g. per table name), with configurable concurrency.",
      "The iterations table lists each iteration's status; filter to failed ones.",
  ],
  "Replaces copy-pasting the same task N times.",
  "Associate §4: control flow tasks — **If/else**, **For each**, **Run job**.")

# =============================================================================== CI/CD
I("bundles_cicd", DB + "bundles-cicd-53be5f4860e8ebcedc2702f870290cda.png",
  "Declarative Automation Bundles overview", DOCS + "dev-tools/bundles/",
  "Development → CI/CD with Declarative Automation Bundles",
  [
      "**Develop locally or in a workspace**: code + `databricks.yml` (the bundle definition: jobs, pipelines, targets).",
      "**Commit to Git**; a pull request triggers **CI** (e.g. GitHub Actions): `databricks bundle validate`, unit tests.",
      "**Deploy** with `databricks bundle deploy -t staging` then `-t prod` — the same definition, different **targets** (workspaces/variables).",
      "**Run** with `databricks bundle run <job>`; the deployed resources are owned by a service principal in prod.",
  ],
  "Bundles make jobs/pipelines *code*: reviewed, versioned, and promoted identically across environments — no clicking in the UI in production.",
  "Associate §5 / Professional §8: `databricks.yml`, targets (dev/staging/prod), `bundle validate/deploy/run`, `mode: development` prefixes resources and pauses schedules.")

# =============================================================================== privacy
I("gdpr_blueprint", DB + "gdpr-get-started-blueprint-a8da55507f99ccdab28552fc3f6ed641.png",
  "How to delete records across a medallion architecture", DOCS + "security/privacy/gdpr-delta",
  "Blueprint — deleting a person's records across bronze/silver/gold",
  [
      "**Find:** identify every table containing the user's data (use lineage and tags such as `pii`).",
      "**Delete at the source layer** (`DELETE FROM bronze WHERE user_id = …`).",
      "**Propagate:** downstream tables must also lose the rows — materialized views recompute; streaming tables need special handling.",
      "**Purge physically:** Delta deletes are logical until **VACUUM** removes the old data files (and deletion vectors are purged with `REORG … APPLY (PURGE)`).",
  ],
  "A right-to-be-forgotten request is only complete when the bytes are gone from storage — not merely hidden from the latest version via time travel.",
  "Professional §6: DELETE + **VACUUM** (respect retention) to physically remove data; consider shorter retention for PII tables.")

I("gdpr_mv", DB + "gdpr-get-started-materialized-views-49ef8d8558e80e352f01c13905c91cd1.png",
  "Automatically handle deletions in materialized views", DOCS + "security/privacy/gdpr-delta",
  "Deletions flow through materialized views automatically",
  [
      "Delete rows in the source table.",
      "On the next refresh the **materialized view** recomputes (incrementally or fully) and the rows disappear — no change to its definition.",
  ],
  "MVs always reflect current source state, so they are the easy case.",
  "Professional §6: MVs handle upstream deletes; streaming tables do not.")

I("gdpr_stream", DB + "gdpr-get-started-streaming-652c414cbfbbd63f66d68232609ef50d.png",
  "Handle deletions in streaming tables", DOCS + "security/privacy/gdpr-delta",
  "Why streaming tables need extra care",
  [
      "A streaming table processes each source row **once** and appends; a later delete in the source is a *change*, not a new row.",
      "A plain streaming read fails on non-append changes in its source.",
  ],
  "Streaming = append-only assumption; deletes break that assumption.",
  "Professional §2–3, §6: source has updates/deletes → `skipChangeCommits` or read the change data feed.")

I("gdpr_skip", DB + "gdpr-get-started-streaming-update-76972933f9b61e77e8c1ce96c8974caf.png",
  "Record deletion method that uses skipChangeCommits", DOCS + "security/privacy/gdpr-delta",
  "Recommended: delete in source and target, read with skipChangeCommits",
  [
      "Delete the user's rows from the **source** table and from the **streaming target** table directly.",
      "Set `skipChangeCommits = true` on the streaming read so the stream ignores commits that only update/delete existing rows.",
  ],
  "The stream keeps running; deletes are applied manually on both sides.",
  "Professional §6: **skipChangeCommits** ignores non-append commits in a streaming source.")

I("gdpr_full_refresh", DB + "gdpr-get-started-streaming-full-refresh-c9fea88bb8b364a2894e0241c2af1ca1.png",
  "Record deletion method that performs a full refresh on the streaming table", DOCS + "security/privacy/gdpr-delta",
  "Alternative: delete in source and fully refresh the streaming table",
  [
      "Delete from the source, then **full refresh** the streaming table — it reprocesses all source data from scratch.",
  ],
  "Simple but expensive, and impossible if the source no longer retains all history (e.g. Kafka retention).",
  "Professional §6: full refresh only when reprocessing is affordable and the source is complete.")

I("gdpr_example", DB + "gdpr-get-started-example-85cf67f13fc0daf9181dc38bc59080ab.png",
  "Example of deleting user records for an e-commerce company", DOCS + "security/privacy/gdpr-delta",
  "End-to-end example — e-commerce medallion with a deletion request",
  [
      "Bronze: raw orders/users; silver: cleaned users and orders; gold: aggregates.",
      "The request flows: delete user in bronze/silver → refresh gold MVs → VACUUM.",
  ],
  "Shows the blueprint applied to a realistic set of tables.",
  "Professional §6: recognise each step in a scenario question.")

# =============================================================================== AI functions
I("ai_fn_tree", DB + "ai-function-decision-tree-bf7fdb678c63687921a43d6d73d59725.svg",
  "Decision tree for task-specific AI functions and ai_query", DOCS + "large-language-models/ai-functions",
  "Choosing an AI Function — task-specific vs ai_query",
  [
      "Is your task a common one (classify, extract, summarize, translate, sentiment, mask, fix grammar)? → use the **task-specific function** (`ai_classify`, `ai_extract`, `ai_summarize`, `ai_translate`, `ai_analyze_sentiment`, `ai_mask`…).",
      "Need a custom prompt, a specific model, or structured output? → **`ai_query`** with a model endpoint.",
      "Both run in SQL/pipelines over whole tables (batch inference) on Databricks-hosted models.",
  ],
  "LLMs become a SQL function you apply to a column, so enrichment (sentiment, categories, extracted fields) becomes just another pipeline step.",
  "Associate §3 / Professional §3: enrich text columns in SQL with AI Functions; `ai_query` for custom prompts/models.")

# =============================================================================== Spark (Apache docs)
I("spark_cluster", SPARK + "cluster-overview.png",
  "Spark cluster overview: driver, cluster manager, worker nodes with executors", "https://spark.apache.org/docs/latest/cluster-overview.html",
  "Spark cluster anatomy — driver, cluster manager, executors",
  [
      "**Driver program** (left) runs your code and holds the SparkContext/SparkSession; it plans the work.",
      "**Cluster manager** (middle) hands out machines — on Databricks this is managed for you.",
      "**Worker nodes** (right) run **executors**: processes that execute **tasks** and cache data.",
      "Arrows: the driver sends tasks to executors and collects results.",
  ],
  "One machine (driver) thinks; many machines (executors) work in parallel. Bringing too much data back to the driver (`collect()`) is a classic out-of-memory cause.",
  "Associate §6 / Professional §5: driver OOM ← `collect()`/huge broadcast; executor OOM/spill ← skew or too-large partitions.")

I("ui_alljobs", SPARK + "AllJobsPage.png", "Spark UI All Jobs page", "https://spark.apache.org/docs/latest/web-ui.html",
  "Spark UI — Jobs tab",
  [
      "Each **job** corresponds to an *action* (`count`, `write`, `collect`).",
      "The event timeline shows executors added/removed and jobs over time; the table shows status, duration, stages and task progress.",
  ],
  "Start here to find which action was slow.", "Associate §6 / Professional §5: action → job → stages → tasks.")

I("ui_job", SPARK + "JobPage.png", "Spark UI job detail page", "https://spark.apache.org/docs/latest/web-ui.html",
  "Spark UI — a job's detail page",
  [
      "Lists the job's **stages** (split at shuffle boundaries) with duration, input/output, shuffle read/write.",
      "The **DAG visualization** shows how stages connect.",
  ],
  "More stages = more shuffles. Shuffles are the expensive network step.", "Professional §5: reduce shuffles (broadcast joins, pre-partitioning, clustering).")

I("ui_allstages", SPARK + "AllStagesPage.png", "Spark UI stages tab", "https://spark.apache.org/docs/latest/web-ui.html",
  "Spark UI — Stages tab",
  [
      "All stages grouped by status (active, pending, completed, failed, skipped).",
      "Columns for input, output, **shuffle read**, **shuffle write** — large values point to the costly stages.",
  ],
  "A *skipped* stage means its result was reused (cached or already shuffled) — good.", "Professional §5.")

I("ui_stage", SPARK + "StagePage.png", "Spark UI stage detail", "https://spark.apache.org/docs/latest/web-ui.html",
  "Spark UI — stage detail and task metrics (finding skew and spill)",
  [
      "**Summary metrics** table shows min / 25th / median / 75th / max for task duration, GC time, shuffle read size, **spill (memory/disk)**.",
      "If **max ≫ median** for duration or shuffle read → **data skew** (one key much bigger than others).",
      "Non-zero **spill** → partitions too big for memory.",
      "Task list at the bottom shows each task's executor, locality and errors.",
  ],
  "This page is how you *prove* skew or spill instead of guessing.",
  "Professional §5 (heavily tested): skew → AQE skew join / salting / broadcast; spill → more/larger memory, more partitions, fix skew.")

I("ui_storage", SPARK + "webui-storage-tab.png", "Spark UI storage tab", "https://spark.apache.org/docs/latest/web-ui.html",
  "Spark UI — Storage tab (cached data)",
  [
      "Lists persisted DataFrames/RDDs: storage level, fraction cached, size in memory and on disk.",
  ],
  "Check whether a `cache()` actually materialized and how much memory it uses.", "Professional §5: cache only data reused many times; serverless doesn't support `cache()` on DataFrames the same way.")

I("ui_exec", SPARK + "webui-exe-tab.png", "Spark UI executors tab", "https://spark.apache.org/docs/latest/web-ui.html",
  "Spark UI — Executors tab",
  [
      "One row per executor (and the driver): memory used, disk used, cores, active/failed tasks, **GC time**, shuffle totals.",
      "High GC time or failed tasks on one executor → memory pressure there.",
  ],
  "Resource health at a glance.", "Associate §6 / Professional §5: high GC → memory pressure.")

I("ui_env", SPARK + "webui-env-tab.png", "Spark UI environment tab", "https://spark.apache.org/docs/latest/web-ui.html",
  "Spark UI — Environment tab",
  [
      "Shows runtime versions and every Spark property in effect.",
  ],
  "Verify a config (e.g. shuffle partitions) actually applied.", "Professional §8: debugging config issues.")

I("ui_sql", SPARK + "webui-sql-tab.png", "Spark UI SQL tab", "https://spark.apache.org/docs/latest/web-ui.html",
  "Spark UI — SQL / DataFrame tab",
  [
      "Lists every SQL/DataFrame query with duration and the jobs it triggered.",
  ],
  "Maps your query (not a job id) to its execution.", "Professional §5.")

I("ui_sqldag", SPARK + "webui-sql-dag.png", "Spark UI SQL plan visualization", "https://spark.apache.org/docs/latest/web-ui.html",
  "Spark UI — physical plan with per-operator metrics",
  [
      "Boxes are operators (Scan, Filter, Exchange = shuffle, SortMergeJoin/BroadcastHashJoin, HashAggregate).",
      "Each box shows rows output, time, data size, spill.",
      "**Exchange** nodes are shuffles; **BroadcastExchange** means a small table was sent to every executor.",
  ],
  "Read bottom-up: where do row counts explode (bad join) or stay high after a filter (no pruning)?",
  "Professional §5: identify join strategy and pushed-down filters from the plan (`EXPLAIN` gives the same in text).")

I("ui_ss", SPARK + "webui-structured-streaming-detail.png", "Structured Streaming query statistics", "https://spark.apache.org/docs/latest/web-ui.html",
  "Spark UI — Structured Streaming query statistics",
  [
      "Charts: **input rate** (rows/s arriving), **process rate** (rows/s processed), **batch duration**, input rows per batch.",
      "If input rate stays above process rate, the query **falls behind** (growing backlog).",
  ],
  "The health check for a stream: process rate must keep up with input rate.",
  "Professional §4: monitor streaming lag (also via `StreamingQueryListener` / pipeline event log).")

I("ss_table", SPARK + "structured-streaming-stream-as-a-table.png", "Stream as an unbounded table", "https://spark.apache.org/docs/latest/streaming/getting-started.html",
  "Structured Streaming's core idea — a stream is a table that keeps growing",
  [
      "Left: the **data stream** — events arriving over time.",
      "Right: the **unbounded input table** — each new event is a new row appended at the bottom.",
  ],
  "You write a normal DataFrame/SQL query; Spark runs it incrementally on the new rows.", "Associate §2 / Professional §2.")

I("ss_model", SPARK + "structured-streaming-model.png", "Structured Streaming programming model", "https://spark.apache.org/docs/latest/streaming/getting-started.html",
  "Programming model — input table → query → result table → sink, each trigger",
  [
      "Time runs left → right in **triggers** (1, 2, 3…).",
      "At each trigger, new rows enter the **input table**; the **query** updates the **result table**.",
      "The **output mode** decides what is written to the sink: **append** (only new result rows), **update** (changed rows), **complete** (whole result).",
  ],
  "Triggers + output modes are the two dials of every streaming write.",
  "Associate §2 / Professional §2: `trigger(availableNow=True)` = process everything available then stop (incremental batch); append mode is required for most file/Delta sinks without aggregation.")

I("ss_example", SPARK + "structured-streaming-example-model.png", "Word count streaming example", "https://spark.apache.org/docs/latest/streaming/getting-started.html",
  "Worked example — running word counts across triggers",
  [
      "Each trigger's new lines are counted and **merged with the previous counts** (state).",
      "In complete mode the full updated count table is output each time.",
  ],
  "Aggregations need **state** carried between micro-batches — stored in the **checkpoint**.",
  "Professional §2: stateful queries require a checkpoint; changing the query can invalidate it.")

I("ss_window", SPARK + "structured-streaming-window.png", "Window operations", "https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html",
  "Event-time windows — counts per 10-minute window sliding every 5 minutes",
  [
      "Each event is assigned to every window its **event time** falls into (sliding windows overlap).",
      "Counts are kept per window × key.",
  ],
  "Group by *when the event happened*, not when it arrived.", "Professional §3: `window(col, '10 minutes', '5 minutes')`.")

I("ss_late", SPARK + "structured-streaming-late-data.png", "Handling late data", "https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html",
  "Late data — an old event updates an old window",
  [
      "An event generated at 12:04 arrives at 12:11; Spark still updates the 12:00–12:10 window because it keeps that window's **state**.",
  ],
  "Without a limit, state for old windows would grow forever → that's why watermarks exist.", "Professional §3.")

I("ss_wm_update", SPARK + "structured-streaming-watermark-update-mode.png", "Watermarking in update mode", "https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html",
  "Watermark in update mode",
  [
      "**Watermark = max event time seen − threshold** (dashed line), recalculated each trigger.",
      "Late events *above* the watermark still update their window; events *below* it are dropped.",
      "In update mode, changed window counts are emitted each trigger.",
  ],
  "The watermark trades completeness for bounded state/memory.",
  "Professional §3: `withWatermark('event_time', '10 minutes')` bounds state for aggregations and stream-stream joins.")

I("ss_wm_append", SPARK + "structured-streaming-watermark-append-mode.png", "Watermarking in append mode", "https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html",
  "Watermark in append mode",
  [
      "A window's count is written **once**, only after the watermark passes the window's end (it can no longer change).",
  ],
  "Append mode = final results only, with latency equal to the watermark delay.",
  "Professional §3: windowed aggregation to a Delta table in append mode requires a watermark.")

I("ss_window_types", SPARK + "structured-streaming-time-window-types.jpg", "Types of time windows", "https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html",
  "Tumbling vs sliding vs session windows",
  [
      "**Tumbling:** fixed size, no overlap (each event in exactly one window).",
      "**Sliding:** fixed size, overlapping (an event can be in several).",
      "**Session:** dynamic size — a window stays open while events keep arriving within a gap.",
  ],
  "Pick by question: hourly totals → tumbling; moving average → sliding; user visits → session.",
  "Professional §3: `window()` vs `session_window()`.")

# =============================================================================== file formats
I("parquet_layout", "https://parquet.apache.org/images/FileLayout.gif", "Parquet file layout", "https://parquet.apache.org/docs/file-format/",
  "Inside a Parquet file — row groups, column chunks, footer",
  [
      "A file is split into **row groups** (horizontal slices of rows).",
      "Inside each row group, data is stored **column by column** (*column chunks*), each split into **pages**.",
      "The **footer** (file metadata) holds the schema and per-column **min/max statistics** for each row group, followed by the magic number `PAR1`.",
  ],
  "Columnar layout means a query reading 3 of 100 columns reads ~3% of the bytes; min/max stats let engines **skip** row groups that can't match a filter. Delta Lake tables *are* Parquet files plus a transaction log.",
  "Associate §1/§3: Delta = Parquet + `_delta_log`; data skipping uses column statistics.")

# =============================================================================== images also embedded inline in the KB docs (reused elsewhere)
I("medallion", DB + "medallion-architecture-15e2d57ad70d28b1701dda4f7271d862.png",
  "Medallion architecture: bronze, silver, gold layers", DOCS + "lakehouse/medallion",
  "Medallion architecture — bronze → silver → gold",
  [
      "**Left: sources** (batch files, streams, databases) land in **bronze**: raw data kept as-is, with ingestion metadata, full history.",
      "**Silver**: cleaned, de-duplicated, type-cast, joined and conformed — the trustworthy \"single version of the facts\".",
      "**Gold**: business-level aggregates and dimensional models built for a specific use (dashboards, ML features, reports).",
      "**Right: consumers** — BI/reporting, data science/ML, streaming analytics — mostly read gold (sometimes silver).",
  ],
  "Each layer raises quality one step and has one job. Because bronze keeps the raw data, you can always rebuild silver and gold when logic changes — no need to re-extract from the source.",
  "Associate §3 / Professional §9: where should de-duplication, type casting and joins happen? → **silver**. Aggregates for BI? → **gold**. Raw, append-only, replayable? → **bronze**.")

I("uc_hier", DB + "object-hierarchy-5ba1e04cccbedd84cddd2e051aa54021.png",
  "Unity Catalog object model diagram", DOCS + "data-governance/unity-catalog/",
  "Unity Catalog object model",
  [
      "**Metastore** at the top (one per region) — the root container.",
      "**Catalogs** → **schemas** → data and AI objects: **tables, views, volumes, functions, models**. Names are `catalog.schema.object`.",
      "Beside the hierarchy: **storage credentials**, **external locations**, **connections** (for federation), **shares/recipients** (for OpenSharing) — objects that govern access *to* things outside.",
      "Privileges granted on a parent are **inherited** by everything below it.",
  ],
  "One hierarchy covers files, tables, ML models and functions, so a single `GRANT` model secures all of them.",
  "Associate §7: to read `c.s.t` a user needs **USE CATALOG** on `c`, **USE SCHEMA** on `c.s` and **SELECT** on `t`.")

I("obj_hier_account", DB + "object-hierarchy-966dee8fa239626134ed6b7278beab2c.png",
  "Databricks object hierarchy: account, workspaces, metastore", DOCS + "getting-started/high-level-architecture",
  "Databricks object hierarchy — account, workspaces and metastore",
  [
      "**Account** at the top: identities, billing, and Unity Catalog metastores are managed here.",
      "**Workspaces** belong to the account; several workspaces in the same region attach to the **same metastore**.",
      "The **metastore** contains catalogs → schemas → tables/views/volumes/functions/models, visible from every attached workspace (subject to grants and workspace bindings).",
  ],
  "Data governance lives at the *account* level, not inside one workspace — so dev and prod workspaces can see the same governed data with different permissions.",
  "Associate §1.1/§7: one metastore per region; workspaces attach to it; catalogs can be bound to specific workspaces.")

I("arch_classic", DB + "architecture-c2c83d23e2f7870f30137e97aaadea0b.png",
  "Databricks architecture on AWS: control plane and compute planes", DOCS + "getting-started/high-level-architecture",
  "Classic workspace architecture — control plane vs compute plane",
  [
      "**Control plane** (Databricks' AWS account): web application, notebooks, job scheduler, cluster manager, Unity Catalog service.",
      "**Serverless compute plane** (also Databricks' account): machines Databricks runs for serverless jobs, pipelines and SQL.",
      "**Classic compute plane** (*your* AWS account/VPC): EC2 machines for clusters you configure.",
      "**Your storage**: workspace bucket and your data in S3, in your account.",
  ],
  "Management happens in Databricks' cloud; your data stays in yours and is processed either in your VPC (classic) or in Databricks' secure serverless plane.",
  "Associate §1.1: know what runs where — the control plane does not hold your table data.")

I("arch_serverless", DB + "serverless-workspaces-1634da84fc840966875dfee6e9f613e0.png",
  "Databricks serverless workspace architecture", DOCS + "getting-started/high-level-architecture",
  "Serverless workspace architecture",
  [
      "Both the control plane and all compute run in Databricks' account.",
      "Default storage is managed by Databricks; you can still connect your own S3 through external locations.",
  ],
  "A serverless workspace needs no AWS setup from you at all — fastest way to start.",
  "Associate §1.2: serverless = no infrastructure to manage, fast start-up, pay per use.")

I("job_overview", DB + "example-job-overview-3afc40004602e65c871bd67edfa87f9b.png",
  "Example Lakeflow job in the UI with tasks and a trigger", DOCS + "jobs/",
  "A Lakeflow job in the UI",
  [
      "The task graph (middle) shows tasks and dependency arrows.",
      "The side panel holds job details: **trigger/schedule**, **compute**, **notifications**, **parameters**, permissions.",
  ],
  "Everything about *when* and *how* a pipeline runs is configured on the job, separate from the code.",
  "Associate §4: tasks, dependencies, triggers (scheduled, file arrival, table update, continuous), retries, notifications.")

# =============================================================================== deeper walkthroughs for the shorter entries
EXTRA = {
    "lineage_details": (["The panel also shows **when** the connection was last observed, so you can tell a live dependency from an old one-off query.",
                         "From the panel you can jump straight to the notebook/job/pipeline that wrote the data."],
                        "This is how you find *which job* writes a table — essential for impact analysis (\"if I change this job, who is affected?\") and incident response (\"which job loaded bad data into this table?\"). Lineage is only recorded for work that runs through Unity Catalog, so legacy `hive_metastore` tables don't appear."),
    "lineage_column": (["Every hop is shown: e.g. `gold.revenue` ← `silver.orders.amount` × `silver.fx.rate` ← `bronze.orders.amount_raw`.",
                        "Columns produced by expressions (CASE, arithmetic, UDFs) still trace back to their inputs."],
                       "Column lineage is what auditors and PII reviews need: if `email` is sensitive, you can see every downstream column derived from it and make sure each one is masked or tagged too. It is also the fastest way to answer \"where does this dashboard number come from?\""),
    "udf_lineage_tab": (["Upstream: the tables the function reads (if any). Downstream: views/tables whose definitions call it.",
                         "Queries/notebooks/jobs list *who calls it* — the people to notify before a change."],
                        "Unity Catalog functions are governed objects like tables: they have owners, GRANTs (`EXECUTE`) and lineage. Before changing a shared function you can see every consumer — the same safety net tables get."),
    "udf_lineage_graph": (["Click the arrow between `customers` and `customer_profiles_view` in the lineage graph.",
                           "The details panel lists `normalize_email` as the function applied on that hop.",
                           "Clicking the function opens its own page (definition, owner, permissions, lineage)."],
                          "Lineage records *how* data was transformed, not just *that* it moved — so a bug in a shared function can be traced to every table it touched."),
    "lineage_genie": (["Ask questions such as \"what tables are downstream of `sales.orders`?\" or \"what does this table feed?\".",
                       "The answer lists affected tables, dashboards and jobs with links."],
                      "The \"Data Intelligence\" idea in practice: Unity Catalog metadata (lineage, comments, tags) becomes something you can ask questions of in plain language instead of clicking through graphs."),
    "exp_flow": (["The **data quality** panel shows, per expectation: name, constraint, action (warn/drop/fail), **records passed**, **records failed**, and % failed.",
                  "The same numbers are stored in the pipeline **event log** (`flow_progress` events → `details:flow_progress.data_quality.expectations`) so you can chart them over time."],
                 "Quality rules live next to the transformation and are measured on every update — visible data quality instead of a separate test suite that nobody runs. Because metrics land in the event log, you can alert when the failure rate jumps."),
    "exp_failure": (["Because pipeline updates are transactional, **no partial data** from that update is committed.",
                     "Fix the data or the rule, then re-run the update (or full refresh the table if needed)."],
                    "Use FAIL for invariants that must never break (e.g. primary key not null, amounts never negative in a finance table) — bad data never lands, at the cost of the pipeline stopping until someone acts."),
    "task_deps_diagram": (["Tasks without a dependency between them (2 and 3) start at the same time if compute allows — that is free parallelism.",
                           "A task can depend on several parents; it waits for all of them to finish before its Run-if condition is evaluated."],
                          "Jobs are DAGs (directed acyclic graphs — arrows only point forward, no loops): dependencies define both the **order** and the **parallelism** of a run. Designing the graph well shortens total run time."),
    "task_deps_flow": (["*Upstream failed* tasks show as skipped when their Run-if is the default **All succeeded**.",
                        "The job run's final status reflects the outcome of its leaf tasks."],
                       "Run-if lets you express \"always clean up\", \"send an alert only on failure\" or \"continue if at least one source loaded\" without extra code or a second job."),
    "job_list_callouts": (["Columns show each job's name, last runs (coloured dots), trigger/schedule, owner and tags.",
                           "Click a job to open its tasks, runs and settings."],
                          "Your starting screen for monitoring — filter to your team's jobs with tags, and spot recent failures from the run-status dots without opening each job."),
    "runs_unified": (["Each run row links to the run's graph, output and logs.",
                      "The graph above the list summarises status over the chosen time range."],
                     "One place to spot failure spikes across everything that is scheduled — both Lakeflow Jobs runs and pipeline updates — instead of checking jobs one by one."),
    "runs_count": (["Hover a bar to see the count per status at that time.",
                    "Combine with the status filter to list only the failed runs from that spike."],
                   "A cluster of failures at the same time is usually something systemic (a source outage, an expired credential or token, a quota limit) rather than one bad job — investigate the shared dependency first."),
    "runs_list": (["Columns: start time, job/pipeline name, run ID, **trigger type**, duration, status, and who/what launched it.",
                   "Filter by status = Failed to build a triage list; open a run to see the failing task's error and output."],
                  "The UI keeps 60 days of run history. For longer-term analysis (SLA trends, average durations), query the `system.lakeflow.job_run_timeline` and `job_task_run_timeline` system tables."),
    "jobs_matrix": (["Hover a cell to see that task's start time, duration and status for that run.",
                     "A task that is red in a few columns but green in others is **flaky** — look for timeouts, external dependencies or race conditions.",
                     "A bar growing taller run after run shows a task slowly degrading (growing data, missing OPTIMIZE)."],
                    "The matrix shows *which task* fails intermittently or is getting slower over time — patterns you can't see by opening one run at a time."),
    "jobs_graph": (["Hover a task to see its duration and compute; click it to open output, logs and the Spark UI/query profile.",
                    "After fixing the cause, **Repair run** lets you choose which failed tasks to rerun; their downstream tasks rerun too, successful tasks keep their results."],
                   "Repair saves time and money — successful tasks are not rerun, and the repaired run keeps the same run ID with a new attempt number."),
    "jobs_timeline": (["Compare start times of tasks that depend on each other: a gap between a parent ending and a child starting is usually **compute start-up**.",
                       "Overlapping bars show parallel tasks."],
                      "Optimise the **critical path** (the longest chain of dependent tasks); speeding up a parallel task that is not on that path doesn't shorten the run. Shared job compute, pools or serverless remove start-up gaps."),
    "jobs_listview": (["Sort by duration to find the slowest task in the run.",
                       "The resource column shows whether each task ran on serverless, job compute or a SQL warehouse.",
                       "The dependency column lists each task's parents."],
                      "A quick tabular way to compare task durations and compute choices inside one run — handy when the graph is too big to read."),
    "jobs_foreach": (["The parent For each task receives an **input list** (static JSON or a task value from an upstream task).",
                      "**Concurrency** sets how many iterations run at the same time.",
                      "If iterations fail, repair reruns only the failed ones."],
                     "For each replaces copy-pasting the same task N times (one per table/region/customer) and keeps one definition to maintain."),
    "gdpr_mv": (["No `skipChangeCommits`, no manual delete in the MV — the refresh handles it.",
                 "If the MV can be refreshed incrementally, only affected groups are recomputed; otherwise it fully recomputes."],
                "MVs always reflect the current state of their sources, so upstream deletes flow through automatically — the easy case in a privacy deletion."),
    "gdpr_stream": (["The streaming read sees a commit that *removed* rows; by default it raises an error because it can't express a delete as an append.",
                     "You must choose: ignore those commits (`skipChangeCommits`) and delete downstream yourself, or full refresh."],
                    "Streaming tables assume append-only sources; deletes and updates break that assumption, so privacy deletions need a deliberate strategy."),
    "gdpr_skip": (["Order matters: delete downstream copies too, otherwise the target still holds the person's data.",
                   "After deleting, run **VACUUM** on each table so the old data files containing the rows are physically removed."],
                  "The stream keeps running uninterrupted; deletes are applied explicitly on both sides — the recommended approach when you can't afford to reprocess everything."),
    "gdpr_full_refresh": (["A full refresh truncates the streaming table and resets its checkpoint, then reads the entire source again.",
                           "Because the source no longer contains the deleted rows, the rebuilt table doesn't either.",
                           "Downstream tables then need refreshing too."],
                          "Simple, but expensive for large tables and impossible if the source doesn't keep all history (e.g. Kafka retention has expired) — that's why the docs prefer `skipChangeCommits`."),
    "gdpr_example": (["Find the customer's rows via the `customer_id` key in every layer (lineage helps find all tables).",
                      "Delete in bronze and silver; streaming tables use `skipChangeCommits`; gold MVs refresh automatically.",
                      "Finally VACUUM to physically remove the files."],
                     "Shows the blueprint applied to a realistic set of tables — exactly the shape of a Professional scenario question."),
    "ui_alljobs": (["Click a job's description to open its detail page (stages, DAG).",
                    "Failed jobs are listed separately with the failure reason."],
                   "Start here to find which **action** was slow — each action (`count`, `write`, `display`) becomes one Spark job."),
    "ui_job": (["The **event timeline** shows when each stage ran and on which executors.",
                "Skipped stages mean Spark reused shuffle output or cached data."],
               "More stages = more shuffles; shuffles move data over the network and are the expensive part. A job with one enormous stage is usually where to look."),
    "ui_allstages": (["Click a stage to open its detail page with task-level metrics.",
                      "The *Failure reason* column on failed stages often shows the root error (e.g. OOM, fetch failure)."],
                     "Sort by duration or shuffle read to find the costly stage; a *skipped* stage means its result was reused (cached or already shuffled) — good."),
    "ui_stage": (["**Event timeline** (expand it) shows each task as a bar: one bar much longer than the rest is skew made visible.",
                  "Compare **Shuffle Read Size / Records** min vs max — a max many times the median confirms the skewed key."],
                 "This page is how you *prove* skew or spill instead of guessing. Skew → one task holds the job hostage; spill → partitions bigger than executor memory."),
    "ui_storage": (["Click an entry to see each partition's size and which executor holds it.",
                    "\"Fraction cached\" below 100% means not everything fit in memory."],
                   "Check whether a `cache()` actually materialized (it only fills after an action) and how much memory it uses — and remember to `unpersist()` when done."),
    "ui_exec": (["The **driver** row matters too: high memory there means results are being pulled back to the driver.",
                 "Click *Thread dump* or *stderr/stdout* logs for a stuck or failing executor."],
                "Resource health at a glance: high GC time = memory pressure; failed tasks concentrated on one executor = bad node or skewed partitions landing there."),
    "ui_env": (["Sections: Runtime information, **Spark properties**, Hadoop properties, system properties, classpath.",
                "Search the page for the property you set (e.g. `spark.sql.shuffle.partitions`) to confirm its effective value."],
               "Verify a config actually applied — a common debugging step when a setting in code or cluster config seems to have no effect."),
    "ui_sql": (["Each row: query description, submitted time, duration and the job IDs it ran.",
                "Click a query to open its **plan visualization** with per-operator metrics."],
               "Maps *your query* (rather than a job number) to its execution — the best entry point for DataFrame/SQL performance work."),
    "ui_ss": (["**Batch duration** close to or above the trigger interval means each micro-batch takes longer than the time between batches — the stream will lag.",
               "**State rows / memory** charts (for stateful queries) show whether state is bounded by a watermark or growing forever."],
              "The health check for a stream: process rate must keep up with input rate, and state must stay bounded."),
    "ss_table": (["The query you write runs against this table as if it were static; Spark figures out how to process only the new rows each trigger."],
                 "You write a normal DataFrame/SQL query and Spark runs it incrementally on the new rows — the same code shape for batch and streaming."),
    "ss_example": (["Trigger 1 counts \"cat dog\" → cat 1, dog 1; trigger 2 adds \"dog owl\" → dog 2, owl 1 (state carried over)."],
                   "Aggregations need **state** carried between micro-batches, stored with the **checkpoint**. Changing the query in ways that alter the state schema can make the old checkpoint unusable."),
    "ss_window": (["With 10-min windows sliding every 5 min, an event at 12:07 falls in both 12:00–12:10 and 12:05–12:15.",
                   "Result rows are keyed by (window, word)."],
                  "Group by *when the event happened* (event time), not when it arrived (processing time) — so late-arriving events still count in the right window."),
    "ss_late": (["Without limits the engine would keep every old window's state forever in case more late data arrives.",
                 "Watermarks (next figures) tell Spark when it may safely drop old state."],
                "Late data handling is a trade-off: keep state longer (more correct, more memory) or drop it sooner (less memory, late events ignored)."),
    "ss_wm_update": (["Example: threshold 10 min; max event time seen 12:21 → watermark 12:11; a late event at 12:04 for window 12:00–12:10 is dropped, one at 12:13 is accepted."],
                     "The watermark trades completeness for bounded state/memory. In update mode results can be revised every trigger until the watermark passes the window."),
    "ss_wm_append": (["Each window appears in the output exactly once, with its final count.",
                      "Latency = window length + watermark delay, because Spark waits until late data can no longer change the result."],
                     "Append mode = final results only, at the cost of output latency — required for sinks that can't update rows (files, append-only Delta)."),
    "arch_serverless": (["Networking to your own resources uses network connectivity configurations (NCCs) and private endpoints."],
                        "A serverless workspace needs no AWS VPC, IAM or cluster setup from you — the fastest way to start, with Databricks managing compute security and patching."),
    "job_overview": (["The **Runs** tab lists past runs; **Tasks** tab shows the graph; settings include max concurrent runs, timeouts and retries per task."],
                     "Everything about *when* and *how* a pipeline runs (schedule, compute, retries, alerts, parameters) is configured on the job, separate from the code it runs — so the same notebook can run in many jobs."),
    "ss_model": (["A **checkpoint** location stores progress so a restarted query continues from the last processed offset."],
                 "Triggers + output modes are the two dials of every streaming write, and the checkpoint is what makes it fault-tolerant (exactly-once to Delta)."),
}
for _k, (_steps, _means) in EXTRA.items():
    IMAGES[_k]["read"] = IMAGES[_k]["read"] + _steps
    IMAGES[_k]["means"] = _means
