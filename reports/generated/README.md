# Frozen machine summaries

These nine JSON files record accepted DEVELOPMENT aggregates for Stages 0–8.
Each has a corresponding [human report](../development/README.md).
Stages 9–11 use their own [review and acceptance records](../README.md#accepted-evidence).

| Stage | Summary | Stage | Summary | Stage | Summary |
|---|---|---|---|---|---|
| 0 | [Inventory](stage00.json) | 3 | [Cleaning](stage03.json) | 6 | [Deduplication](stage06.json) |
| 1 | [Ingestion](stage01.json) | 4 | [Case](stage04.json) | 7 | [Parsing](stage07.json) |
| 2 | [Schema](stage02.json) | 5 | [Reconstruction](stage05.json) | 8 | [Evidence](stage08.json) |

From the repository root, run `python3 scripts/validate_stage_reports.py` to
check the exact report inventory, shared schema, cross-stage bindings and
paired Markdown structure. Keep these frozen summaries intact. New execution
logs and protected row-level outputs belong in their approved storage.
