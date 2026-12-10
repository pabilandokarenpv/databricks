#!/usr/bin/env python3
"""Render all practice-question files for both certifications from cache_gen/qdata/*.py.

Each question is authored once as a dict:
    dict(d=<domain number>, s=<stem>, o=[<correct option>, <distractor>, ...],
         why=<why the correct option is right>, w=[None, <why distractor 1 is wrong>, ...],
         ref=<key in REFS>, dg=<optional mermaid source>, dgx=<optional diagram walkthrough>)

The correct option is authored FIRST; options are shuffled deterministically per question so the
correct letter is spread evenly across A-E. Explanations never mention letters in the source data,
so shuffling is safe.

Usage:  python3 cache_gen/gen_exams.py
"""
import hashlib
import importlib.util
import json
import os
import random
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
QDATA = os.path.join(ROOT, "cache_gen", "qdata")
KB = "01-databricks-fundamentals"
FD = "00-foundations"

REFS = {
    "platform": f"{KB}/platform/lakehouse-and-data-intelligence-platform.md",
    "arch": f"{KB}/platform/architecture-control-and-compute-plane.md",
    "compute": f"{KB}/platform/compute-options.md",
    "ws": f"{KB}/platform/workspace-notebooks-and-volumes.md",
    "dbsql": f"{KB}/platform/databricks-sql.md",
    "delta": f"{KB}/delta-lake/delta-lake-core.md",
    "layout": f"{KB}/delta-lake/table-layout-and-optimization.md",
    "cdf": f"{KB}/delta-lake/change-data-feed-and-uniform.md",
    "ucobj": f"{KB}/unity-catalog/object-model-and-securables.md",
    "ucpriv": f"{KB}/unity-catalog/privileges-and-access-control.md",
    "abac": f"{KB}/unity-catalog/row-filters-column-masks-and-abac.md",
    "lineage": f"{KB}/unity-catalog/lineage-tags-and-discovery.md",
    "share": f"{KB}/unity-catalog/sharing-federation-and-clean-rooms.md",
    "sparkarch": f"{KB}/spark/spark-architecture.md",
    "df": f"{KB}/spark/dataframe-api-and-spark-sql.md",
    "udf": f"{KB}/spark/udfs-and-functions.md",
    "perf": f"{KB}/spark/performance-tuning-and-spark-ui.md",
    "al": f"{KB}/ingestion/auto-loader.md",
    "copy": f"{KB}/ingestion/copy-into-and-file-ingestion.md",
    "lc": f"{KB}/ingestion/lakeflow-connect.md",
    "sdp": f"{KB}/pipelines/lakeflow-declarative-pipelines.md",
    "cdc": f"{KB}/pipelines/auto-cdc-and-scd.md",
    "dq": f"{KB}/pipelines/data-quality-expectations.md",
    "ss": f"{KB}/streaming/structured-streaming.md",
    "jobs": f"{KB}/orchestration/lakeflow-jobs.md",
    "git": f"{KB}/devops/git-folders.md",
    "dab": f"{KB}/devops/declarative-automation-bundles.md",
    "cli": f"{KB}/devops/cli-sdk-rest-api.md",
    "test": f"{KB}/devops/testing-and-dependencies.md",
    "sys": f"{KB}/observability/system-tables.md",
    "mon": f"{KB}/observability/monitoring-alerts-and-event-logs.md",
    "pii": f"{KB}/security/data-privacy-pii-and-compliance.md",
    "model": f"{KB}/modeling/medallion-and-dimensional-modeling.md",
    "variant": f"{KB}/advanced/semi-structured-variant-and-ai-functions.md",
    "fsql": f"{FD}/05-sql-for-data-engineering.md",
    "fspark": f"{FD}/07-distributed-computing-and-spark.md",
    "fstream": f"{FD}/08-batch-streaming-and-cdc.md",
    "fgov": f"{FD}/09-data-quality-governance-security.md",
    "fmodel": f"{FD}/04-data-modeling.md",
}

CERTS = {
    "associate": {
        "dir": "certifications/data-engineer-associate",
        "title": "Data Engineer Associate",
        "short": "Associate",
        "minutes": 90,
        "size": 45,
        "domains": {
            1: ("Databricks Intelligence Platform", 6, "domain-1-databricks-intelligence-platform"),
            2: ("Data Ingestion and Loading", 21, "domain-2-data-ingestion-and-loading"),
            3: ("Data Transformation and Modeling", 22, "domain-3-data-transformation-and-modeling"),
            4: ("Working with Lakeflow Jobs", 16, "domain-4-working-with-lakeflow-jobs"),
            5: ("Implementing CI/CD", 10, "domain-5-implementing-ci-cd"),
            6: ("Troubleshooting, Monitoring, and Optimization", 10, "domain-6-troubleshooting-monitoring-optimization"),
            7: ("Governance and Security", 15, "domain-7-governance-and-security"),
        },
        "counts": {1: 3, 2: 9, 3: 10, 4: 7, 5: 5, 6: 4, 7: 7},
    },
    "professional": {
        "dir": "certifications/data-engineer-professional",
        "title": "Data Engineer Professional",
        "short": "Professional",
        "minutes": 120,
        "size": 60,
        "domains": {
            1: ("Developing Code for Data Processing using Python and SQL", 23, "domain-1-code-development-python-sql"),
            2: ("Data Ingestion & Acquisition", 12, "domain-2-data-ingestion-and-acquisition"),
            3: ("Data Manipulation", 12, "domain-3-data-manipulation"),
            4: ("Monitoring and Alerting", 10, "domain-4-monitoring-and-alerting"),
            5: ("Cost & Performance Optimization", 15, "domain-5-cost-and-performance-optimization"),
            6: ("Ensuring Data Security and Compliance", 8, "domain-6-data-security-and-compliance"),
            7: ("Data Governance", 5, "domain-7-data-governance"),
            8: ("Debugging and Deploying", 10, "domain-8-debugging-and-deploying"),
            9: ("Data Modeling", 5, "domain-9-data-modeling"),
        },
        "counts": {1: 14, 2: 7, 3: 7, 4: 6, 5: 9, 6: 5, 7: 3, 8: 6, 9: 3},
    },
}

SETS = ["practice", "exam1", "exam2", "bank1", "bank2", "bank3"]
LETTERS = "ABCDE"


def load_set(cert, name):
    path = os.path.join(QDATA, f"{cert}_{name}.py")
    spec = importlib.util.spec_from_file_location(f"{cert}_{name}", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.Q


def shuffle_question(q, salt):
    """Return (options, wrong_reasons, correct_index) with deterministic shuffle."""
    n = len(q["o"])
    assert len(q["w"]) == n and q["w"][0] is None, q["s"][:60]
    order = list(range(n))
    seed = int(hashlib.sha256((salt + q["s"]).encode()).hexdigest(), 16)
    random.Random(seed).shuffle(order)
    opts = [q["o"][i] for i in order]
    wrong = [q["w"][i] for i in order]
    return opts, wrong, order.index(0)


def interleave(questions, counts):
    """Spread domains through the exam roughly evenly (like the real exam)."""
    by_d = {}
    for q in questions:
        by_d.setdefault(q["d"], []).append(q)
    for d, c in counts.items():
        got = len(by_d.get(d, []))
        assert got == c, f"domain {d}: expected {c}, got {got}"
    total = sum(counts.values())
    slots = []
    for d, c in counts.items():
        for k in range(c):
            slots.append(((k + 0.5) / c, d))
    slots.sort()
    idx = {d: 0 for d in counts}
    out = []
    for _, d in slots:
        out.append(by_d[d][idx[d]])
        idx[d] += 1
    assert len(out) == total
    return out


def link(rel_up, key):
    return f"{rel_up}{REFS[key]}"


def dom_label(cfg, d):
    name, w, _ = cfg["domains"][d]
    return f"Section {d}: {name} ({w}%)"


_SQ = re.compile(r'(\b[A-Za-z_]\w*)\[(?![\"(\[])([^\]\"]*)\]')
_CYL = re.compile(r'(\b[A-Za-z_]\w*)\[\((?!\")(.*?)\)\]')
_RH = re.compile(r'(\b[A-Za-z_]\w*)\{(?![{\"])([^}\"]*)\}')
_EDGE = re.compile(r'\|(?!\")([^|\"]*[()][^|\"]*)\|')


def sanitize_mermaid(src):
    """Make authored diagrams robust on GitHub's Mermaid renderer."""
    src = src.replace("\\n", "<br/>")
    first = src.strip().split("\n", 1)[0]
    if not (first.startswith("flowchart") or first.startswith("graph")):
        return src
    src = _CYL.sub(lambda m: f'{m.group(1)}[("{m.group(2)}")]', src)
    src = _SQ.sub(lambda m: f'{m.group(1)}["{m.group(2)}"]' if re.search(r"[(){}]", m.group(2)) else m.group(0), src)
    src = _RH.sub(lambda m: f'{m.group(1)}{{"{m.group(2)}"}}' if re.search(r"[()\[\]]", m.group(2)) else m.group(0), src)
    src = _EDGE.sub(lambda m: f'|"{m.group(1)}"|', src)
    return src


def render_diagram(q):
    if not q.get("dg"):
        return ""
    s = "\n```mermaid\n" + sanitize_mermaid(q["dg"].strip()) + "\n```\n"
    if q.get("dgx"):
        s += "\n" + q["dgx"].strip() + "\n"
    return s


def render_inline(cfg, q, num, rel_up, dom_rel, salt, heading="Question"):
    opts, wrong, ci = shuffle_question(q, salt)
    L = []
    L.append(f"## {heading} {num}\n")
    L.append(f"*({dom_label(cfg, q['d'])})*\n")
    L.append(q["s"].strip() + "\n")
    for i, o in enumerate(opts):
        L.append(f"{LETTERS[i]}) {o}")
    L.append("")
    L.append(f"**Correct Answer: {LETTERS[ci]}**\n")
    L.append(f"**Why correct:** {q['why'].strip()}")
    L.append(render_diagram(q))
    L.append("**Why the others are wrong:**")
    for i, wtxt in enumerate(wrong):
        if i == ci:
            continue
        L.append(f"- **{LETTERS[i]}** — {wtxt.strip()}")
    _, _, ddir = cfg["domains"][q["d"]]
    L.append("")
    L.append(f"Reference: [{os.path.basename(REFS[q['ref']])}]({link(rel_up, q['ref'])}) · "
             f"[Section {q['d']} guide]({dom_rel}{ddir}/README.md)\n")
    L.append("---\n")
    return "\n".join(L)


def weight_table(cfg, counts, dom_rel):
    rows = ["| Section | Weight | Questions |", "|---|---|---|"]
    for d, (name, w, ddir) in cfg["domains"].items():
        rows.append(f"| [{d}. {name}]({dom_rel}{ddir}/README.md) | {w}% | {counts[d]} |")
    rows.append(f"| **Total** | **100%** | **{sum(counts.values())}** |")
    return "\n".join(rows)


def write(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(text.rstrip() + "\n")


def gen_practice(cert, cfg, qs):
    base = os.path.join(ROOT, cfg["dir"], "practice-questions")
    rel_up, dom_rel = "../../../", "../"
    by_d = {}
    for q in qs:
        by_d.setdefault(q["d"], []).append(q)
    index_rows = []
    for d, (name, w, ddir) in cfg["domains"].items():
        items = by_d[d]
        parts = [f"# {cfg['short']} — Section {d}: {name} — Practice Questions ({len(items)})\n",
                 f"Covers [Section {d} ({w}%)]({dom_rel}{ddir}/README.md). Each question is followed "
                 f"immediately by the correct answer, why it's right, and why every other option is "
                 f"wrong. Work them right after studying the section; a miss means re-read the linked doc.\n",
                 "---\n"]
        for n, q in enumerate(items, 1):
            parts.append(render_inline(cfg, q, n, rel_up, dom_rel, f"{cert}-practice"))
        write(os.path.join(base, f"domain-{d}-questions.md"), "\n".join(parts))
        index_rows.append(f"| [Section {d} — {name}](domain-{d}-questions.md) | {w}% | {len(items)} |")
    idx = f"""# {cfg['title']} — Practice Questions

Scenario-based, domain-split practice questions for the [{cfg['title']}](../README.md) exam. The
count per section follows the official weighting, so heavier sections get more questions.

| Section | Weight | Questions |
|---|---|---|
{chr(10).join(index_rows)}
| **Total** | **100%** | **{len(qs)}** |

Every question is a scenario with one best answer (the real exam is single-answer multiple choice),
a full explanation of why the correct answer is right, and a specific reason each distractor is
wrong — plus links to the knowledge-base doc and section guide for review.

## The full picture of practice material for this cert

| Resource | Format | Use it |
|---|---|---|
| **This folder** (domain-split, {len(qs)} Q) | Answer under each question | While studying each section |
| [`../exam-bank/`](../exam-bank/README.md) (3 × {cfg['size']} Q) | Study mode, mixed sections, answer + every-option explanation inline, diagrams | After all sections — drilling |
| [`full-exams/`](full-exams/index.md) (2 × {cfg['size']} Q) | Timed & blind; separate answer keys | Final readiness check ({cfg['minutes']} min) |

All scenarios across the three resources are distinct — you never drill the same question twice.

## Scoring guide

- **≥ 85%** in a section → solid; move on.
- **70–84%** → re-read the docs linked from the questions you missed.
- **< 70%** → re-study the section guide and its labs before continuing.
"""
    write(os.path.join(base, "index.md"), idx)


def gen_full_exam(cert, cfg, qs, n):
    base = os.path.join(ROOT, cfg["dir"], "practice-questions", "full-exams")
    rel_up, dom_rel = "../../../../", "../../"
    ordered = interleave(qs, cfg["counts"])
    salt = f"{cert}-exam{n}"
    qparts = [f"# {cfg['short']} Full Mock Exam {n} — Questions ({cfg['size']})\n",
              "> **Do not open the answer key until you've answered every question.** "
              f"Time yourself: **{cfg['minutes']} minutes**, no notes. See [index.md](index.md).\n",
              "Section mix (matches official weighting):\n",
              weight_table(cfg, cfg["counts"], dom_rel) + "\n",
              "Sections are interleaved as on the real exam. Every question has exactly one best answer.\n",
              "---\n"]
    kparts = [f"# {cfg['short']} Full Mock Exam {n} — Answer Key & Explanations\n",
              f"Companion to [exam-{n}-questions.md](exam-{n}-questions.md). For each question: the correct "
              "letter, why it's right, why each distractor is wrong, and where to review.\n",
              "## Score tracker by section\n",
              "| Section | Questions | Your correct |", "|---|---|---|"]
    for d, (name, w, _) in cfg["domains"].items():
        kparts.append(f"| {d}. {name} ({w}%) | {cfg['counts'][d]} | ___ |")
    kparts.append(f"| **Total** | **{cfg['size']}** | ___ / {cfg['size']} |\n")
    kparts.append("Passing guidance: Databricks doesn't publish a cut score for the current versions; treat "
                  "**≥ 80%** here as ready, **70–79%** as borderline (review every miss), **< 70%** as not yet.\n")
    kparts.append("---\n")
    for i, q in enumerate(ordered, 1):
        opts, wrong, ci = shuffle_question(q, salt)
        qparts.append(f"## Question {i}\n\n*({dom_label(cfg, q['d'])})*\n\n{q['s'].strip()}\n")
        for j, o in enumerate(opts):
            qparts.append(f"{LETTERS[j]}) {o}")
        qparts.append("\n---\n")
        _, _, ddir = cfg["domains"][q["d"]]
        k = [f"## Question {i} — Section {q['d']}\n", f"**Correct Answer: {LETTERS[ci]}**\n",
             f"**Why {LETTERS[ci]} is correct:** {q['why'].strip()}", render_diagram(q),
             "**Why the other options are wrong:**"]
        for j, wt in enumerate(wrong):
            if j != ci:
                k.append(f"- **{LETTERS[j]}:** {wt.strip()}")
        k.append(f"\nReview: [{os.path.basename(REFS[q['ref']])}]({link(rel_up, q['ref'])}) · "
                 f"[Section {q['d']} guide]({dom_rel}{ddir}/README.md)\n\n---\n")
        kparts.append("\n".join(k))
    write(os.path.join(base, f"exam-{n}-questions.md"), "\n".join(qparts))
    write(os.path.join(base, f"exam-{n}-answer-key.md"), "\n".join(kparts))


def gen_full_index(cfg):
    base = os.path.join(ROOT, cfg["dir"], "practice-questions", "full-exams")
    txt = f"""# {cfg['title']} — Full Mock Exams

Two full-length, **timed, blind** mock exams that mirror the real exam: **{cfg['size']} questions**,
**{cfg['minutes']} minutes**, single best answer, sections interleaved, weighted to the official outline.

| Exam | Questions | Answer key |
|---|---|---|
| [Exam 1](exam-1-questions.md) | {cfg['size']} | [exam-1-answer-key.md](exam-1-answer-key.md) |
| [Exam 2](exam-2-questions.md) | {cfg['size']} | [exam-2-answer-key.md](exam-2-answer-key.md) |

## How to use

1. Schedule an uninterrupted {cfg['minutes']}-minute block. No notes, no docs, no Databricks workspace.
2. Answer **every** question (no penalty for guessing). Flag uncertain ones and revisit if time remains.
3. Only then open the answer key. Score by section using the tracker at the top of the key.
4. For each miss, read the explanation for the option **you** chose, then the linked doc.
5. Take Exam 2 at least 3 days after Exam 1, after fixing weak sections.

## Readiness

| Score | Meaning |
|---|---|
| ≥ 85% on both | Book the exam |
| 75–84% | Close — review weakest section(s), then retake missed-question topics in the exam banks |
| < 75% | Return to section guides and the [exam banks](../../exam-bank/README.md) |

These scenarios are distinct from the [domain practice questions](../index.md) and the
[study-mode exam banks](../../exam-bank/README.md).
"""
    write(os.path.join(base, "index.md"), txt)


def gen_bank(cert, cfg, qs, n):
    base = os.path.join(ROOT, cfg["dir"], "exam-bank")
    rel_up, dom_rel = "../../../", "../"
    ordered = interleave(qs, cfg["counts"])
    diagrams = sum(1 for q in qs if q.get("dg"))
    parts = [f"# {cfg['short']} Exam Bank {n} — Study-Mode Practice Exam ({cfg['size']} Questions)\n",
             "**Study mode:** every question is followed immediately by its answer, why it's right, why "
             "each other option is wrong, and (for many) an explained diagram. For timed blind practice "
             "use [`../practice-questions/full-exams/`](../practice-questions/full-exams/index.md).\n",
             weight_table(cfg, cfg["counts"], dom_rel) + "\n",
             f"Sections are interleaved like the real exam. This bank contains **{diagrams} explained "
             "diagrams**. All scenarios are distinct from the other banks, the full mock exams, and the "
             "domain practice sets.\n",
             "---\n"]
    for i, q in enumerate(ordered, 1):
        parts.append(render_inline(cfg, q, i, rel_up, dom_rel, f"{cert}-bank{n}"))
    write(os.path.join(base, f"bank-{n}.md"), "\n".join(parts))
    return diagrams


def gen_bank_readme(cfg, dcounts):
    base = os.path.join(ROOT, cfg["dir"], "exam-bank")
    s = cfg["size"]
    txt = f"""# {cfg['title']} — Exam Bank (Study Mode)

Three full-length, **study-mode** practice exams ({3*s} questions total). Unlike the
[timed mock exams](../practice-questions/full-exams/index.md), the answer and a full explanation sit
right under each question — built for active drilling.

## How this differs from the other question resources

| | [Domain practice](../practice-questions/index.md) | **Exam bank (this folder)** | [Full mock exams](../practice-questions/full-exams/index.md) |
|---|---|---|---|
| Answer placement | Under each question | **Under each question** | Separate answer-key file |
| Order | Grouped by section | **Mixed, like the real exam** | Mixed |
| Length | Per section | **{s} per bank** | {s} per exam |
| Timing | Untimed | **Untimed** | Timed ({cfg['minutes']} min) |
| Diagrams | Some | **Many, each explained** | In answer keys where useful |
| Purpose | Learn one section | **Deep review & drilling** | Dress rehearsal |

## Banks

| Bank | Questions | Explained diagrams | Best used |
|---|---|---|---|
| [bank-1.md](bank-1.md) | {s} | {dcounts[0]} | After your first pass through all sections |
| [bank-2.md](bank-2.md) | {s} | {dcounts[1]} | After fixing what bank 1 exposed |
| [bank-3.md](bank-3.md) | {s} | {dcounts[2]} | Final review before the timed mocks |

Each bank follows the official section weighting:

{weight_table(cfg, cfg['counts'], '../')}

## What every question includes

1. A realistic scenario (company, constraint, ask) and 4–5 options — one best answer.
2. **Correct answer** in bold.
3. **Why correct** — the feature/behaviour that satisfies the stated requirement.
4. **Why each other option is wrong** — the specific misconception, not just "incorrect".
5. Links to the knowledge-base doc and the section guide.
6. Many include a **Mermaid diagram with a walkthrough**.

## Suggested workflow

- Do one bank per sitting; mark every question you got wrong **or guessed**.
- For each mark, read the linked doc section, then redo the question tomorrow without looking.
- Track your misses by section; if one section is consistently < 75%, revisit its guide and labs.
"""
    write(os.path.join(base, "README.md"), txt)


def attach_extra_diagrams(qs):
    path = os.path.join(QDATA, "extra_diagrams.py")
    spec = importlib.util.spec_from_file_location("extra_diagrams", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    for prefix, val in mod.D.items():
        if not val:
            continue
        for q in qs:
            if q["s"].startswith(prefix) and not q.get("dg"):
                q["dg"], q["dgx"] = val


def main():
    stats = {}
    seen = set()
    for cert, cfg in CERTS.items():
        total = 0
        data = {}
        for name in SETS:
            qs = load_set(cert, name)
            attach_extra_diagrams(qs)
            for q in qs:
                assert q["ref"] in REFS, (q["ref"], q["s"][:50])
                key = q["s"].strip()[:120]
                assert key not in seen, f"duplicate stem: {key}"
                seen.add(key)
                assert q["d"] in cfg["domains"], q["d"]
            data[name] = qs
            total += len(qs)
        if len(data["practice"]) != cfg["size"]:
            print(f"warning: {cert} practice has {len(data['practice'])} questions")
        gen_practice(cert, cfg, data["practice"])
        gen_full_exam(cert, cfg, data["exam1"], 1)
        gen_full_exam(cert, cfg, data["exam2"], 2)
        gen_full_index(cfg)
        dcounts = [gen_bank(cert, cfg, data[f"bank{n}"], n) for n in (1, 2, 3)]
        gen_bank_readme(cfg, dcounts)
        stats[cert] = {k: len(v) for k, v in data.items()} | {"total": total}
    print(json.dumps(stats, indent=1))


if __name__ == "__main__":
    sys.exit(main())
