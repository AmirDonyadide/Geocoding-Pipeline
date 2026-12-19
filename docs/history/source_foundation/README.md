# Historical source foundation

The original Phase 1 and Phase 2 records cover a **206-file source snapshot**.
They underpin present-day Stage 0 inventory and Stage 1 ingestion. Their
Phase packages and executable entry points have been removed.

| Record | Read it for |
|---|---|
| [Phase 1 design](PHASE01_DESIGN.md) | Original discovery, CSV parsing, profiling and identity rules |
| [Phase 1 report](PHASE01.md) | Accepted inventory evidence and observed input properties |
| [Phase 2 design](PHASE02_DESIGN.md) | Lossless CSV-to-Parquet schema, row identities, validation and publication |
| [Phase 2 report](PHASE02.md) | Accepted staging reconciliation, value preservation and resource observations |
| [Source observations](DATA_INPUT.md) | Initial metadata and ten-file inspection used to prepare the inventory design |

Population counts, stop statements and “current” headings inside these files
retain their original context. The present production population contains
1,411 files and 141,048,582 rows. Benchmark V1 stays tied to 1,405 files,
with 35,000 DEVELOPMENT and 15,000 sealed HOLDOUT rows.

Use the accepted [Stage 0](../../../reports/development/stage00.md) and
[Stage 1](../../../reports/development/stage01.md) reports for their current
stage identities, and the [handover](../../../HANDOVER.md) for later progress.
These archival records authorize no new processing.
