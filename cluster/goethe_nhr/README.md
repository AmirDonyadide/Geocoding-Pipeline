# Goethe-NHR execution assets

Stage-specific launchers bind exact Git, input, runtime and output identities.
They are execution provenance, not permission to rerun or general-purpose
production scripts. Inspect each launcher's required variables and fixed paths
before a separately authorized submission.

| Assets | Purpose and scope |
|---|---|
| [stage00_inventory.sbatch](stage00_inventory.sbatch), [stage01_adopt.sbatch](stage01_adopt.sbatch) | Inventory/adoption of frozen source-foundation artifacts; the Stage 1 launcher binds the historical 206-file run, not a new CSV conversion or the later 1,411-file population |
| [benchmark_sample_v1.sbatch](benchmark_sample_v1.sbatch) | Fixed 1,405-file Benchmark V1 selection; never rebuild for the later six files |
| [development_reporting.sbatch](development_reporting.sbatch) | Fixed DEVELOPMENT review subset and sanitized reporting |
| [stage02_harmonization.sbatch](stage02_harmonization.sbatch) through [stage06_early_exact_deduplication.sbatch](stage06_early_exact_deduplication.sbatch) | Accepted DEVELOPMENT harmonization, cleaning, lowercase, reconstruction and exact deduplication; Stage 3–6 bootstrap scripts pin isolated environments |
| `stage05_design_diagnostic.sbatch`, `stage06_design_diagnostic.sbatch` | Historical reconstruction/deduplication design diagnostics |
| [stage07_build_parser_bundle.sbatch](stage07_build_parser_bundle.sbatch) | Public-only pinned libpostal/pypostal build and provenance; no protected input |
| `stage07_*diagnostic.sbatch`, `stage07_context_provenance.sbatch`, `stage07_country_eligibility.sbatch`, `stage07_quality_root_cause.sbatch`, `stage07_v2_readiness_design_audit.sbatch`, `stage07_v2_validation_selection.sbatch` | Historical Stage 7 design, resource, applicability, quality and failed-readiness experiments |
| [stage07_libpostal_parsing.sbatch](stage07_libpostal_parsing.sbatch), [stage07_parser_evidence_v2.sbatch](stage07_parser_evidence_v2.sbatch) | Immutable v1 parsing and accepted v2 evidence-only projection; v2 makes zero parser calls |
| [stage08_address_evidence.sbatch](stage08_address_evidence.sbatch) | Accepted lossless evidence projection; publication repair history remains in the [report](../../reports/development/stage08.md) |
| `stage09_filesystem_diagnostic.sbatch`, `stage09_exclusive_create_diagnostic.sbatch` | Preserved synthetic filesystem capability experiments |
| [stage09_offline_reference_evidence.sbatch](stage09_offline_reference_evidence.sbatch) | Accepted offline reference evidence using the permanent reservation/commit-seal protocol |
| [stage10_build_transliteration_runtime.sbatch](stage10_build_transliteration_runtime.sbatch) | Public-only locked ICU runtime preparation; completed job `1772341` |
| [stage10_development.sbatch](stage10_development.sbatch) | Original timeout, job `1772639`. [Historical checkpoint](../../docs/stages/STAGE10_IMPLEMENTATION.md#development-timeout-reconciliation--2026-09-19). |
| [Local storage probe](stage10_local_storage_probe.sbatch), [throughput diagnostic](stage10_throughput_diagnostic.sbatch), [publication forensics](stage10_publication_forensics.sbatch) | Stage 10 diagnostics and failure investigation |
| [Repair confirmation](stage10_repair_confirmation.sbatch), [final confirmation](stage10_final_confirmation.sbatch), [remediated DEVELOPMENT](stage10_remediated_development.sbatch) | [Accepted Stage 10 result](../../reports/development/stage10.md) and repair history |
| [stage11_development.sbatch](stage11_development.sbatch) | [Accepted Stage 11 semantic catalog](../../docs/stages/STAGE11_OWNER_ACCEPTANCE.md), job `1788751` |

## Stage 12A reconciliation

The [launcher in this revision](stage12a_reconcile_retained.sbatch) has a
23-hour application deadline and a 24-hour Slurm limit. The earlier submission
was cancelled before it started. Job `1830962` uses the
[separate 48-hour launcher](https://github.com/AmirDonyadide/Geocoding-Pipeline/blob/f9252216fa2ade96842daf1d7491097647a89f6b/cluster/goethe_nhr/stage12a_reconcile_retained.sbatch)
with a 47-hour application deadline. Use its exact revision to interpret that
job. See the [recorded job history](../../reports/README.md#engineering-checkpoints)
and [batch rules](../../docs/DEVELOPMENT_WORKFLOW.md#goethe-nhr-batch-jobs).
Never submit a replacement while the existing submission is unresolved.

## Historical evidence

The historical Stage 7 resource-cap crashes, DeepParse closure and failed
semantic-readiness rule remain distinct from accepted parser evidence. See the
[Stage 7 record](../../docs/stages/STAGE07_LIBPOSTAL_PARSING.md); do not revive an
old diagnostic as a current scientific gate.

All protected/heavy jobs require a clean exact pushed checkout,
`SAFE_EXECUTION_SITE=goethe-nhr`, a scheduler-provided `SLURM_JOB_ID`, private
paths and immutable output. Python/bootstrap/data work runs on compute nodes.
Jobs never pull code; pending jobs are not duplicated. Follow the
[execution guide](../../docs/EXECUTION.md) and
[execution policy](../../docs/EXECUTION_POLICY.md).
