#!/usr/bin/env python3
"""Inject official images (with walkthroughs) and a plain-English terms box into every Markdown file.

Idempotent: everything it writes sits between <!-- visuals:start/end --> and <!-- terms:start/end -->
markers, which are replaced on each run.

Usage:  python3 cache_gen/inject_visuals.py
Run order after editing content:  gen_exams.py -> inject_visuals.py -> gen_docs.py -> inject_visuals.py
"""
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from visuals_images import IMAGES  # noqa: E402
from visuals_terms import TERMS  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOCAL_OVERVIEW = "diagrams/assets/databricks-reference-architecture-aws.png"

F = "00-foundations/"
K = "01-databricks-fundamentals/"
A = "certifications/data-engineer-associate/"
P = "certifications/data-engineer-professional/"

ASSOC_SECTIONS = {
    1: ("domain-1-databricks-intelligence-platform", ["lakehouse_diagram", "dip_engine", "compute_form"], ["compute_form", "obj_hier_account"]),
    2: ("domain-2-data-ingestion-and-loading", ["refarch_batch", "etl_stack", "refarch_lfc"], ["volume_model", "lfc_saas_orch"]),
    3: ("domain-3-data-transformation-and-modeling", ["medallion", "ldp_concepts", "exp_flow"], ["exp_multi", "restore_metrics"]),
    4: ("domain-4-working-with-lakeflow-jobs", ["task_deps_diagram", "jobs_graph", "jobs_matrix"], ["task_deps_flow", "job_overview"]),
    5: ("domain-5-implementing-ci-cd", ["bundles_cicd", "notebook_demo"], ["bundles_cicd"]),
    6: ("domain-6-troubleshooting-monitoring-optimization", ["spark_ui_db", "ui_stage", "query_profile_details", "system_tables_erd"], ["query_profile_summary", "ui_exec"]),
    7: ("domain-7-governance-and-security", ["uc_hier", "ext_locations", "lineage_overview", "refarch_3p"], ["lineage_column", "volume_model"]),
}
PRO_SECTIONS = {
    1: ("domain-1-code-development-python-sql", ["ui_sqldag", "ai_fn_tree", "ldp_concepts"], ["notebook_demo", "ui_sql"]),
    2: ("domain-2-data-ingestion-and-acquisition", ["refarch_stream", "lfc_db_orch", "ss_model"], ["ss_table", "etl_stack"]),
    3: ("domain-3-data-manipulation", ["ss_wm_update", "ss_window_types", "refarch_stream"], ["ss_window", "ss_late"]),
    4: ("domain-4-monitoring-and-alerting", ["system_tables_erd", "ui_ss", "runs_unified"], ["jobs_timeline", "runs_list"]),
    5: ("domain-5-cost-and-performance-optimization", ["ui_stage", "query_profile_details", "po_dropdown", "compute_form"], ["ui_sqldag", "po_skip"]),
    6: ("domain-6-data-security-and-compliance", ["gdpr_blueprint", "clean_rooms", "ext_locations"], ["gdpr_skip", "gdpr_full_refresh"]),
    7: ("domain-7-data-governance", ["lineage_overview", "refarch_d2d", "refarch_lhfed"], ["lineage_details", "uc_hier"]),
    8: ("domain-8-debugging-and-deploying", ["bundles_cicd", "jobs_graph", "spark_ui_db"], ["jobs_matrix", "ui_env"]),
    9: ("domain-9-data-modeling", ["medallion", "metric_views"], ["metric_views", "refarch_bi"]),
}

DOC_IMAGES = {
    # ---------------------------------------------------------------- foundations
    F + "README.md": ["refarch_overview"],
    F + "01-what-is-data-engineering.md": ["refarch_overview", "refarch_batch"],
    F + "02-data-storage-and-file-formats.md": ["parquet_layout", "lakehouse_diagram"],
    F + "03-warehouse-lake-lakehouse.md": ["lakehouse_diagram", "dip_engine", "refarch_overview"],
    F + "04-data-modeling.md": ["medallion", "metric_views"],
    F + "05-sql-for-data-engineering.md": ["query_profile_summary", "query_profile_details"],
    F + "06-python-for-data-engineering.md": ["notebook_demo", "spark_cluster"],
    F + "07-distributed-computing-and-spark.md": ["spark_cluster", "ui_alljobs", "ui_stage"],
    F + "08-batch-streaming-and-cdc.md": ["ss_table", "ss_model", "refarch_stream"],
    F + "09-data-quality-governance-security.md": ["exp_flow", "lineage_overview", "uc_hier"],
    F + "10-devops-and-cicd-for-data.md": ["bundles_cicd", "task_deps_diagram"],
    F + "11-cloud-fundamentals-for-databricks.md": ["arch_classic", "ext_locations", "arch_serverless"],
    # ---------------------------------------------------------------- knowledge base
    K + "README.md": ["refarch_overview", "dip_engine"],
    K + "platform/lakehouse-and-data-intelligence-platform.md": ["refarch_overview", "dip_engine", "lakehouse_diagram", "refarch_apps"],
    K + "platform/architecture-control-and-compute-plane.md": ["obj_hier_account", "refarch_overview"],
    K + "platform/compute-options.md": ["compute_form", "spark_config", "env_vars"],
    K + "platform/workspace-notebooks-and-volumes.md": ["notebook_demo", "volume_model"],
    K + "platform/databricks-sql.md": ["refarch_bi", "query_profile_summary", "query_profile_details"],
    K + "delta-lake/delta-lake-core.md": ["parquet_layout", "restore_metrics", "lakehouse_diagram"],
    K + "delta-lake/table-layout-and-optimization.md": ["parquet_layout", "po_dropdown", "po_skip"],
    K + "delta-lake/change-data-feed-and-uniform.md": ["refarch_stream", "gdpr_skip", "dip_engine"],
    K + "unity-catalog/object-model-and-securables.md": ["volume_model", "ext_locations", "obj_hier_account"],
    K + "unity-catalog/privileges-and-access-control.md": ["uc_hier", "ext_locations"],
    K + "unity-catalog/row-filters-column-masks-and-abac.md": ["uc_hier", "lineage_column"],
    K + "unity-catalog/lineage-tags-and-discovery.md": ["lineage_overview", "lineage_details", "lineage_column", "udf_lineage_tab", "udf_lineage_graph", "lineage_genie", "system_tables_erd"],
    K + "unity-catalog/sharing-federation-and-clean-rooms.md": ["refarch_3p", "refarch_d2d", "clean_rooms", "refarch_lhfed", "refarch_catfed"],
    K + "spark/spark-architecture.md": ["ui_alljobs", "ui_job", "ui_exec"],
    K + "spark/dataframe-api-and-spark-sql.md": ["ui_sql", "ui_sqldag"],
    K + "spark/udfs-and-functions.md": ["udf_lineage_tab", "ai_fn_tree"],
    K + "spark/performance-tuning-and-spark-ui.md": ["spark_ui_db", "ui_allstages", "ui_stage", "ui_storage", "ui_exec", "ui_env", "query_profile_details"],
    K + "ingestion/auto-loader.md": ["refarch_batch", "etl_stack", "volume_model"],
    K + "ingestion/copy-into-and-file-ingestion.md": ["etl_stack", "volume_model", "ext_locations"],
    K + "ingestion/lakeflow-connect.md": ["refarch_lfc", "lfc_saas_orch", "lfc_db_orch", "etl_stack"],
    K + "pipelines/lakeflow-declarative-pipelines.md": ["ldp_concepts", "refarch_batch", "exp_flow"],
    K + "pipelines/auto-cdc-and-scd.md": ["refarch_stream", "ldp_concepts"],
    K + "pipelines/data-quality-expectations.md": ["exp_flow", "exp_failure", "exp_multi"],
    K + "streaming/structured-streaming.md": ["ss_model", "ss_example", "ss_window", "ss_late", "ss_wm_append", "ss_window_types", "ui_ss", "refarch_stream"],
    K + "orchestration/lakeflow-jobs.md": ["task_deps_diagram", "task_deps_flow", "job_list_callouts", "runs_unified", "jobs_matrix", "jobs_graph", "jobs_timeline", "jobs_foreach"],
    K + "devops/git-folders.md": ["bundles_cicd", "notebook_demo"],
    K + "devops/declarative-automation-bundles.md": ["bundles_cicd"],
    K + "devops/cli-sdk-rest-api.md": ["bundles_cicd", "obj_hier_account"],
    K + "devops/testing-and-dependencies.md": ["bundles_cicd", "compute_form"],
    K + "observability/system-tables.md": ["system_tables_erd", "po_dropdown"],
    K + "observability/monitoring-alerts-and-event-logs.md": ["runs_count", "runs_list", "jobs_listview", "ui_ss", "exp_flow", "query_profile_summary"],
    K + "security/data-privacy-pii-and-compliance.md": ["gdpr_blueprint", "gdpr_mv", "gdpr_stream", "gdpr_skip", "gdpr_full_refresh", "gdpr_example"],
    K + "modeling/medallion-and-dimensional-modeling.md": ["metric_views", "refarch_bi"],
    K + "advanced/semi-structured-variant-and-ai-functions.md": ["ai_fn_tree", "refarch_agent"],
    # ---------------------------------------------------------------- repo-level
    "README.md": ["refarch_overview"],
    "STUDY-PLAN.md": ["refarch_overview"],
    "glossary/README.md": ["refarch_overview", "lakehouse_diagram"],
    "labs/README.md": ["compute_form", "notebook_demo"],
    A + "README.md": ["refarch_overview", "refarch_batch"],
    P + "README.md": ["refarch_overview", "refarch_stream", "refarch_ml"],
    A + "topics-covered-in-this-exam.md": ["refarch_overview"],
    P + "topics-covered-in-this-exam.md": ["refarch_overview"],
}
QUESTION_FILES = set()


def _cert(prefix, sections, n_banks):
    for n, (folder, imgs, lab_imgs) in sections.items():
        DOC_IMAGES[f"{prefix}{folder}/README.md"] = imgs
        DOC_IMAGES[f"{prefix}{folder}/labs.md"] = lab_imgs
        q = f"{prefix}practice-questions/domain-{n}-questions.md"
        DOC_IMAGES[q] = imgs[:2]
        QUESTION_FILES.add(q)
    overview = ["refarch_overview"]
    for p in ["practice-questions/index.md", "practice-questions/full-exams/index.md", "exam-bank/README.md"]:
        DOC_IMAGES[prefix + p] = overview
    for p in ["practice-questions/full-exams/exam-1-questions.md", "practice-questions/full-exams/exam-2-questions.md",
              "practice-questions/full-exams/exam-1-answer-key.md", "practice-questions/full-exams/exam-2-answer-key.md"] + \
             [f"exam-bank/bank-{i}.md" for i in range(1, n_banks + 1)]:
        DOC_IMAGES[prefix + p] = overview
        QUESTION_FILES.add(prefix + p)


_cert(A, ASSOC_SECTIONS, 3)
_cert(P, PRO_SECTIONS, 3)

SKIP_TERMS = {"CONTENT_TEMPLATE.md", "RESOURCES.md", "diagrams/README.md"}
NO_TERMS_FOR_GENERATED = {A + "COMPLETE-STUDY-GUIDE.md", P + "COMPLETE-STUDY-GUIDE.md"}

CASE_SENSITIVE = {"OPTIMIZE", "VARIANT", "MERGE", "VACUUM", "COPY INTO", "Lakeflow Jobs", "Git folder"}

V_START, V_END = "<!-- visuals:start -->", "<!-- visuals:end -->"
T_START, T_END = "<!-- terms:start -->", "<!-- terms:end -->"
BLOCK = re.compile(r"<!-- (visuals|terms|plain):start -->.*?<!-- \1:end -->\n\n?", re.S)


def strip_blocks(text):
    return BLOCK.sub("", text)


def prose_only(text):
    """Text with code fences, inline code, link targets and HTML comments removed — for term detection."""
    text = re.sub(r"```.*?```", " ", text, flags=re.S)
    text = re.sub(r"`[^`\n]*`", " ", text)
    text = re.sub(r"\]\([^)]*\)", "]", text)
    text = re.sub(r"<!--.*?-->", " ", text, flags=re.S)
    return text


def esc(s):
    return s.replace("|", "\\|")


def terms_block(text, limit):
    body = prose_only(text)
    found = []
    for name, pat, what, why in TERMS:
        m = re.search(pat, body, flags=0 if name in CASE_SENSITIVE else re.I)
        if m:
            found.append((m.start(), name, what, why))
    if not found:
        return ""
    found.sort()
    found = found[:limit]
    rows = "\n".join(f"| **{esc(n)}** | {esc(w)} | {esc(y)} |" for _, n, w, y in found)
    return (f"{T_START}\n"
            "> **New words on this page — in plain English.** Skim this first; every technical word used below is "
            "explained here as *what it is* and *what it's for*. The full list is in the [glossary]"
            "({glossary}).\n\n"
            "| Term | What it is (plain English) | What it's for |\n|---|---|---|\n"
            f"{rows}\n{T_END}\n")


def figure(n, key, rel_dir, heading_level):
    im = IMAGES[key]
    h = "#" * heading_level
    if key == "refarch_overview":
        local = os.path.relpath(os.path.join(ROOT, LOCAL_OVERVIEW), os.path.join(ROOT, rel_dir))
        img = f"![{im['alt']}]({local})"
        src = (f"*Source: [Databricks docs — Reference architecture (AWS)]({im['page']}). "
               f"Local copy in this repo: [`{LOCAL_OVERVIEW}`]({local}); official image: [link]({im['url']}).*")
    else:
        img = f"![{im['alt']}]({im['url']})"
        host = "Databricks docs" if "databricks.com" in im["page"] else ("Apache Spark docs" if "spark.apache" in im["page"] else "Apache Parquet docs")
        page_name = im["page"].split("/en/")[-1].strip("/") if "/en/" in im["page"] else im["page"].split("/")[-1]
        src = f"*Source: [{host} — {page_name}]({im['page']})*"
    steps = "\n".join(f"{i}. {s}" for i, s in enumerate(im["read"], 1))
    return (f"{h} Figure {n} — {im['title']}\n\n{img}\n\n{src}\n\n"
            f"**How to read it, step by step**\n\n{steps}\n\n"
            f"**What it means for you:** {im['means']}\n\n"
            f"**Exam angle:** {im['exam']}\n")


def visuals_block(keys, rel_dir, text, question_file):
    keys = [k for k in keys if IMAGES[k]["url"] not in text or k == "refarch_overview" and LOCAL_OVERVIEW.split("/")[-1] not in text]
    if not keys:
        return ""
    title = "Visual review — official images" if question_file else "What it looks like in Databricks — official images"
    intro = ("> Official images from the Databricks documentation (and the Apache Spark/Parquet docs where noted), "
             "each followed by a step-by-step reading and what it means for the exam. The Mermaid diagrams elsewhere "
             "on this page are this repo's own drawings.")
    figs = "\n".join(figure(i, k, rel_dir, 3) for i, k in enumerate(keys, 1))
    sep = "---\n\n" if question_file else ""
    return f"{V_START}\n{sep}## {title}\n\n{intro}\n\n{figs}{V_END}\n"


def insert_before_heading(text, block, pattern):
    m = re.search(pattern, text, flags=re.M)
    if not m:
        return None
    return text[:m.start()] + block + "\n" + text[m.start():]


def insert_after_section(text, block, section_pattern):
    m = re.search(section_pattern, text, flags=re.M)
    if not m:
        return None
    nxt = re.search(r"^## ", text[m.end():], flags=re.M)
    pos = m.end() + nxt.start() if nxt else len(text)
    return text[:pos] + block + "\n" + text[pos:]


def place_visuals(text, block, path):
    if not block:
        return text
    if path in QUESTION_FILES:
        return text.rstrip("\n") + "\n\n" + block
    for fn, pat in [
        (insert_after_section, r"^## How It Works.*$"),
        (insert_after_section, r"^## Plain-English analogies.*$"),
        (insert_before_heading, r"^## Sections & Weights"),
        (insert_before_heading, r"^## Key Concepts"),
        (insert_before_heading, r"^## Related"),
    ]:
        out = fn(text, block, pat)
        if out is not None:
            return out
    if path.endswith("labs.md") or path.startswith("glossary") or path.endswith("topics-covered-in-this-exam.md"):
        return text.rstrip("\n") + "\n\n" + block
    # READMEs and others: after the first section
    out = insert_after_section(text, block, r"^## .*$")
    return out if out is not None else text.rstrip("\n") + "\n\n" + block


def place_terms(text, block, path):
    if not block:
        return text
    if path in QUESTION_FILES:
        return text.rstrip("\n") + "\n\n" + block
    out = insert_before_heading(text, block, r"^## Definition")
    if out is None:
        out = insert_before_heading(text, block, r"^## ")
    return out if out is not None else text.rstrip("\n") + "\n\n" + block


def process(path):
    full = os.path.join(ROOT, path)
    with open(full) as f:
        orig = f.read()
    text = strip_blocks(orig)
    rel_dir = os.path.dirname(path)
    qf = path in QUESTION_FILES
    if path in DOC_IMAGES:
        text = place_visuals(text, visuals_block(DOC_IMAGES[path], rel_dir, text, qf), path)
    if path not in SKIP_TERMS and path not in NO_TERMS_FOR_GENERATED:
        glossary = os.path.relpath(os.path.join(ROOT, "glossary/README.md"), os.path.join(ROOT, rel_dir))
        tb = terms_block(strip_blocks(text), 10 if qf else 16)
        if path == "glossary/README.md":
            rows = "\n".join(f"| **{esc(n)}** | {esc(w)} | {esc(y)} |" for n, _, w, y in sorted(TERMS, key=lambda t: t[0].lower()))
            text = text.rstrip("\n") + "\n\n" + (
                "<!-- plain:start -->\n## Part 3 — Plain-English quick definitions (what it is / what it's for)\n\n"
                "The same short definitions that appear in the *New words on this page* box at the top of every file.\n\n"
                "| Term | What it is (plain English) | What it's for |\n|---|---|---|\n" + rows + "\n<!-- plain:end -->\n")
            tb = ""
        tb = tb.replace("{glossary}", glossary)
        text = place_terms(text, tb, path)
    if text != orig:
        with open(full, "w") as f:
            f.write(text)
        return True
    return False


def main():
    missing = [k for ks in DOC_IMAGES.values() for k in ks if k not in IMAGES]
    assert not missing, missing
    changed = n = 0
    for dp, dns, fns in os.walk(ROOT):
        dns[:] = [d for d in dns if not d.startswith(".") and d not in ("cache_gen", "node_modules")]
        for fn in fns:
            if fn.endswith(".md"):
                rel = os.path.relpath(os.path.join(dp, fn), ROOT)
                if rel in NO_TERMS_FOR_GENERATED:  # study guides inherit blocks from the docs they merge
                    continue
                n += 1
                changed += process(rel)
    unused = set(IMAGES) - {k for ks in DOC_IMAGES.values() for k in ks}
    print(f"files scanned: {n}, changed: {changed}, images in catalog: {len(IMAGES)}, unused: {sorted(unused)}")
    for p in DOC_IMAGES:
        assert os.path.exists(os.path.join(ROOT, p)), p
    write_catalog()


def write_catalog():
    used = {}
    for p, ks in DOC_IMAGES.items():
        for k in ks:
            used.setdefault(k, []).append(p)
    rows = []
    for k, im in IMAGES.items():
        files = sorted(used.get(k, []))
        where = ", ".join(f"[{os.path.basename(os.path.dirname(f)) or 'root'}/{os.path.basename(f)}](../{f})" for f in files[:4])
        if len(files) > 4:
            where += f" +{len(files) - 4} more"
        rows.append(f"| [{esc(im['title'])}]({im['url']}) | [source]({im['page']}) | {where} |")
    table = "| Image (click to open) | Source page | Used in |\n|---|---|---|\n" + "\n".join(rows)
    path = os.path.join(ROOT, "diagrams/README.md")
    s = open(path).read()
    s = re.sub(r"<!-- catalog:start -->.*?<!-- catalog:end -->",
               lambda m: f"<!-- catalog:start -->\n{len(IMAGES)} images.\n\n{table}\n<!-- catalog:end -->", s, flags=re.S)
    open(path, "w").write(s)


if __name__ == "__main__":
    main()
