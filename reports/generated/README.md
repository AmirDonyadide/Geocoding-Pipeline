# Generated stage evidence

This directory contains the nine frozen machine-readable summaries for
Stages 0–8. For Stages 9–11 use the [review and acceptance index](../README.md#accepted-evidence).
The absence of later JSON pairs is intentional.

- [Stage 00](stage00.json)
- [Stage 01](stage01.json)
- [Stage 02](stage02.json)
- [Stage 03](stage03.json)
- [Stage 04](stage04.json)
- [Stage 05](stage05.json)
- [Stage 06](stage06.json)
- [Stage 07](stage07.json)
- [Stage 08](stage08.json)

The corresponding authoritative explanations are in
[`../development/`](../development/README.md). No protected row-level data may
be stored here.

These are frozen acceptance summaries rather than recomputed scientific
outputs. Validate their common schema, cross-stage bindings, and paired
Markdown structure with `python3 scripts/validate_stage_reports.py` from the
repository root.
