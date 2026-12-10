# Diagram & Image Conventions

## Architecture/flow diagrams → Mermaid

All diagrams are **Mermaid** code blocks written directly in Markdown:

- Render natively on GitHub — no image hosting, never go stale
- Version-controlled as text — diffs show what changed
- Easy to update when Databricks renames or changes a feature

Diagram types used: `flowchart` (data/control flow, decision trees), `sequenceDiagram` (CDC, streaming
micro-batches, Git workflows), `erDiagram` (star schemas), `pie` (exam weights), `timeline`
(architecture history).

**Rule:** every diagram is followed by a walkthrough explaining it ("Read it as…", numbered steps) —
no decorative diagrams.

**Validation:** all diagrams in the repo are parsed with the official `mermaid` library before each
commit (199 diagrams at last check, 0 errors). Authoring rules that keep them parseable:

- Quote labels containing parentheses or brackets: `A["Ingestion gateway (CDC)"]`, `B[("bronze (raw)")]`.
- Quote edge labels with parentheses: `-->|"run if (ALL_DONE)"|`.
- In `sequenceDiagram` messages and notes, use commas instead of semicolons (`;` ends a statement).
- Use `<br/>` for line breaks inside labels.

The question generator (`cache_gen/gen_exams.py`) auto-applies these rules to question diagrams.

## Real images

Where an official picture adds something a diagram can't, docs embed images from the **official
Databricks or Apache Spark documentation** by URL, with a source credit line and a written
explanation underneath ("Read it as…"). Examples:

| Image | Source page | Used in |
|---|---|---|
| Databricks architecture (control/compute plane) | [High-level architecture](https://docs.databricks.com/aws/en/getting-started/high-level-architecture) | platform, foundations |
| Serverless workspace architecture | same | platform |
| Object hierarchy | same | platform |
| Unity Catalog object model | [What is Unity Catalog?](https://docs.databricks.com/aws/en/data-governance/unity-catalog/) | unity-catalog |
| Medallion architecture | [Medallion architecture](https://docs.databricks.com/aws/en/lakehouse/medallion) | modeling |
| Example job in the Jobs UI | [Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/) | orchestration |
| Spark cluster overview | [Spark cluster mode overview](https://spark.apache.org/docs/latest/cluster-overview.html) | foundations, spark |
| Stream as an unbounded table; watermark/late data | [Structured Streaming guide](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html) | streaming, foundations |

> Databricks docs image URLs include content hashes and can change when docs are rebuilt. If an image
> stops loading, open the credited source page and update the URL; the written explanation under each
> image keeps the doc useful either way.

Databricks names and logos are trademarks of Databricks, Inc.; this repo uses them only to identify
the products being studied. No endorsement is implied.
