# DEVELOPMENT stage reports

The accepted scope is the fixed 35,000-row DEVELOPMENT benchmark. Production
has separate acceptance through Stages 0–1. For later work, use the
[Stage 12A checkpoints](../README.md#engineering-checkpoints) and the
[current handover](../../HANDOVER.md).

| Stage | Accepted result |
|---|---|
| [00 · Inventory](stage00.md) | Bound source files, content hashes and logical record counts |
| [01 · Ingestion](stage01.md) | Preserved source strings and added stable row provenance |
| [02 · Schema](stage02.md) | Preserved incoming fields and added structural indicators |
| [03 · Cleaning](stage03.md) | Derived repaired text with changes recorded |
| [04 · Case](stage04.md) | Produced reproducible Unicode lowercase forms |
| [05 · Reconstruction](stage05.md) | Kept separate standard and native address representations |
| [06 · Exact deduplication](stage06.md) | Shared identical candidates while preserving every source link |
| [07 · Parsing](stage07.md) | Preserved ordered libpostal assertions, warnings and empty parses |
| [08 · Evidence projection](stage08.md) | Reconciled components, candidates and source associations |
| [09 · Reference evidence](stage09.md#owner-acceptance-and-freeze--2026-09-14) | Accepted scoped reference checks and their limitations |
| [10 · Query generation](stage10.md) | Accepted bounded hypotheses and the remediated publication |
| [11 · Request deduplication](../../docs/stages/STAGE11_OWNER_ACCEPTANCE.md) | Accepted semantic requests and complete hypothesis map-back |

For Stage 9, start at the linked owner decision before the long execution
chronology. For Stage 10, the accepted report links the final passing
rereview and preserves the earlier failed review. Stage 11 has a separate
owner decision and an [unchanged candidate report](stage11.md).

The reports retain statements such as “Stage 9 not started” or “not yet owner
accepted” from their original checkpoints. Later decisions establish current
acceptance. [Independent reviews](../../review/README.md) and
[Stage 0–8 machine summaries](../generated/README.md) provide the supporting
records. Their contents and historical identities remain preserved.
