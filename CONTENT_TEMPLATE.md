# Content Template

Every topic doc in this repo (under `00-foundations/`, `01-databricks-fundamentals/`, and each
cert's `domain-*/` folders) follows this exact structure. Copy this file's skeleton when adding a
new topic. The goal: a non-technical reader gets the idea, a technical reader gets the depth, and
an exam-taker gets what's actually tested.

```markdown
# <Feature / Concept Name>

> **Appears in:** [Associate](certifications/data-engineer-associate/README.md) · [Professional](certifications/data-engineer-professional/README.md)
> *Formerly known as: <old product name, if Databricks renamed it>*

## Definition
One or two plain-English sentences. No jargon. What IS this, in the simplest possible terms.

## Plain-English Analogy
A real-world comparison that a non-engineer would understand.

## Purpose
Why does this feature/concept exist? What problem was Databricks (or the industry) solving?

## How It Works
Plain explanation, then a Mermaid diagram showing the flow/architecture.

\`\`\`mermaid
flowchart LR
    A[Source] --> B[Feature]
    B --> C[(Delta table)]
\`\`\`

Walk through the diagram step by step underneath it — never leave a diagram unexplained.

## Key Concepts / Components
Bullet list or table of the sub-parts, options, and syntax — each with a one-line explanation.

## Code You Should Recognize
SQL and/or PySpark snippets in the exact shape the exam shows them, each explained line by line.

## Use Cases — When to Use It
Concrete, real scenarios. "Use this when X." Not abstract — name the situation.

## When NOT to Use It / Alternatives
Equally important: what this is a bad fit for, and what to use instead, with the tradeoff.

## Why It's Important
Real-world weight (cost, reliability, governance) AND exam weight (which section/objective).

## Pricing / Cost Model (summary)
How this consumes DBUs or cloud resources. Link the official pricing page for current numbers.

## Hands-on Lab (Databricks Free Edition)
A runnable notebook/SQL exercise you can do for free. Link to the matching `labs.md`.

## Exam Tips
- Common exam traps / confusions with similar features
- Keywords in a question that point to this feature
- Which section(s) and cert(s) this shows up in

## Related Terms
Links to glossary entries and other docs this connects to.
```

## Rules for every doc

- **Define before you use.** Never use a term without it being defined somewhere linked.
- **Foundations first, Databricks second.** General data-engineering ideas (columnar storage,
  shuffles, SCDs, watermarks) are taught vendor-neutrally in `00-foundations/`; the Databricks
  docs then show how the platform implements them. Cert domain docs never re-teach a
  foundation — they link to it.
- **One concept, one file.** Don't cram unrelated features into one doc — cross-link instead.
- **Diagrams must be explained**, not decorative. If a diagram adds nothing beyond the text, cut it.
- **Use current product names, and say what they used to be called.** Databricks renames often
  (Delta Live Tables → Lakeflow Spark Declarative Pipelines, Workflows → Lakeflow Jobs, Repos →
  Git folders, Databricks Asset Bundles → Declarative Automation Bundles, APPLY CHANGES →
  AUTO CDC, Delta Sharing → OpenSharing). The exam uses the new names; older blog posts, Stack
  Overflow answers, and practice dumps use the old ones. Every doc lists both.
- **Cite the official source** for anything that changes often (pricing, limits, exam sections).
- **Exam relevance is mandatory** — every doc states which cert/section it maps to, even
  foundations.
