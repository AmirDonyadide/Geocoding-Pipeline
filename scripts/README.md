# Scripts

Run every script from the checkout root with the environments in the
[execution guide](../docs/EXECUTION.md#offline-runtime-profile-v1). No script
grants access to protected data, a geocoding service or the cluster. Real
runs need the separate authorizations described in the
[handover](../HANDOVER.md#shortest-route-to-real-work).

## Start here

| Script | Purpose | Guide |
|---|---|---|
| `per_file_offline.sh` | Sandboxed offline per-file example on invented data | [Quickstart](../README.md#offline-quickstart), [per-file delivery](../docs/runbooks/PER_FILE_DELIVERY.md) |
| `operator_rehearsal.py` and `operational_reconciliation.py` | Run via `per_file_offline.sh rehearse-operator` to test recovery and reconcile published rows against original synthetic captures | [Operator rehearsal](../docs/runbooks/OPERATOR_REHEARSAL.md) |
| `stage14_geography.py` | Network-free geographic capability experiments | [Geography study](../docs/runbooks/STAGE12_14_GEOGRAPHY.md) |
| `stage12b_operate.py` | Prepares Stage 12B phase commands and recovery steps without reading inputs | [Stage 12B operator](../docs/runbooks/STAGE12B_OPERATOR.md) |
| `stage12a_catalog_lineage.py` | Stage 12A catalogue and lineage entry point, launched by `cluster/goethe_nhr/stage12a_catalog_lineage*.sbatch` on Goethe only | [Catalogue record](../docs/stages/STAGE12A_POPULATION_CATALOG_LINEAGE.md) |
| `stage12_offline.py` | Stage 12 synthetic developer command | [Local Stage 12](../docs/runbooks/STAGE12_LOCAL.md) |
| `stage12_rate_benchmark.py` | Measure local pacing and the synthetic public coordinator | [Rate limiter](../docs/runbooks/STAGE12_LOCAL.md#measure-the-stage-12-rate-limiter) |
| `stage12b_rate_benchmark.py` | Measure synthetic capture, history and reopening costs | [Stage 12B timing](../docs/runbooks/STAGE12_LOCAL.md#time-a-stage-12b-segment) |
| `stage13_offline.py` | Replays two archived synthetic Stage 13 projections with their pinned producer | [Occurrence handoff](../docs/stages/STAGE13_OCCURRENCE_HANDOFF_V1.md) |
| `validate_stage_reports.py` | Checks the frozen sanitized Stage 0–8 reports | [Reports](../reports/README.md) |
| `validate_stage10_implementation.py`, `validate_stage11_implementation.py`, `validate_stage12_implementation.py` | Read-only contract, schema and privacy checks for each stage | Stage records in [docs/stages](../docs/stages/README.md) |

## Offline preparation

- [Evaluation arithmetic](../docs/runbooks/EVALUATION_READINESS.md) uses `evaluation_readiness.py` on fixed fictional inputs.
- [Reference dependence](../docs/runbooks/GEOGRAPHIC_EVIDENCE.md) uses `geographic_evidence.py` to check invented source ancestry.
- [Reviewer practice](../docs/runbooks/REVIEWER_GUIDE.md) uses `reviewer_rehearsal.py` to exercise anonymous forms and adjudication.
- [Source review](../docs/runbooks/PRE_GOETHE_HANDOFF.md#p05--prepare-a-source-review) uses `stage12b_release_inventory.py` to reproduce the native inventory without deploying it.

## Supporting tools

- **Archival Stage 12–14 replay**: `stage12_14_offline.py` replays the
  retained B2 integration evidence and needs those retained artifacts. See
  the [offline replay runbook](../docs/runbooks/STAGE12_14_OFFLINE.md).
- **Stage 13–14 fixture helpers** used by the tests and the runbooks:
  `stage13_anchors.py`, `stage13_handoff.py`, `stage13_study.py` and
  `stage14_occurrences.py`. All work on invented data only.
- **Stage 10 runtime**: `stage10_build_runtime.py` builds the pinned public
  ICU runtime; `stage10_local_storage_probe.py` probes job-local storage on
  Goethe. See the [Stage 10 implementation record](../docs/stages/STAGE10_IMPLEMENTATION.md).
- **Benchmark transfer**: `transfer_benchmark_sources_to_goethe_nhr.sh` is a
  working, parameterized transfer of protected Benchmark V1 sources to Goethe.
  Run it only under a current, explicit transfer authorization; see
  [Benchmark V1](../docs/BENCHMARK_SAMPLE.md).

## Historical Stage 12 diagnostics

The remaining `stage12_*` and `stage12a_profile_catalog_lineage.py` scripts
and `stage12_ra_g1_task_assets/` reproduce
recorded Stage 12 diagnostics: client overhead, scale, public-path and
diverse replays, resource characterization, the RA-G1 and WF-AP2
representative studies and the disconnected B / POST_B packages. They stay
in the repository so that the evidence cited in the
[Stage 12 records](../docs/stages/REFERENCE_INDEX.md) can be replayed at its
recorded revision. They are retired and their authorizations have expired.
Some can still build or start a cluster submission, held back only by
expired time windows and hash bindings, so do not run them. Start from the
guides above.
