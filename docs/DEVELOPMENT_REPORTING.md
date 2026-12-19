# DEVELOPMENT reporting and fixed human review

For results, use the [reports index](../reports/README.md). This guide explains
how the fixed review subset and sanitized summaries are produced. Each
scientific stage retains its own evaluation and acceptance requirements.

## Status and contracts

The passive reporting layer uses `development_reporting_contract_v1` and
`development_review_subset_contract_v1`. It reads accepted DEVELOPMENT
products while preserving outputs, source identities and stage fingerprints.

Goethe job `1758910` materialized exactly 500 rows from the accepted
35,000-row `BENCHMARK_SAMPLE_V1` DEVELOPMENT artifact.

| Binding | SHA-256 |
|---|---|
| Benchmark | `014a7d2a9935bb098711e62b89df2eb93dfdd0dd1ce5ac70853f010d118acedf` |
| Fixed review subset | `014f7c1373380b265f34e2ecb76614161b320e2bb972befb8f53994cc5a1dd52` |

All 269 observed country strata are represented, 243 source files contribute
rows and no deterministic quota has a shortfall. Materialization of this
review surface grants no later-stage execution or protected review permission.

## Fixed subset

Stages using this contract follow the same 500 identities from Stage 2
onward. Balanced deterministic quotas cover country, geocoding history,
batch priority, standard/native availability and equality, line counts,
missingness, scripts and challenge reasons where possible. Remaining capacity
maximizes source-file coverage before a deterministic global fill. Impossible
quotas are reported.

Selection uses accepted provenance and benchmark structural strata with a
domain-separated SHA-256 rank. Address text does not enter the rank.
Quantitative stage evaluation still covers all 35,000 DEVELOPMENT rows.
The 500-row subset supports the authorized qualitative review for that stage.

## Identity and artifact model

`development_review_subset_sha256_v1` binds reporting, subset, selection and
allocation-policy versions, the benchmark fingerprint, exact 35,000/500
counts, every quota and sorted selected `stable_source_row_id_v1` values.
It excludes timestamps, paths, filenames, Git/Slurm identities and physical
Parquet properties.

The protected selection is frozen in one immutable bundle. Each stage adds a
separate immutable review artifact that references the same subset. Join on
stable source identity and deterministic local review identity. Preserve
previous raw and derived columns and earlier review views.

The Stage 2 view contains source provenance, standard/native raw lines,
postcode, city, region, country, prior-geocoding metadata and the four accepted
structural fields. Stage-specific contracts define later review columns.

## Portable summaries and privacy

Historical execution summaries use `development_sanitized_summary_v1`.
Their schema, metric groups, categories, checks and interpretation text are
allowlisted in code. The renderer accepts approved aggregate non-negative
integers and reviewed identities or statuses. Raw address values, selected
identities, source filenames and arbitrary free text stay protected.

Accepted facts for Stages 0–8 were consolidated into one human report and one
machine summary per stage under [reports/](../reports/README.md). Historical
renderer filenames remain execution-interface details. Stages 9–11 use their
own review records.

Protected directories are `0700` and files are `0600`. Publication is atomic
with mandatory page-checksum readback. The Mac review copy belongs below the
ignored `data/controlled/development_review_subset_v1/` directory. Only allowed
aggregates, fingerprints and artifact hashes enter terminal output or Git.

HOLDOUT stays sealed. The CLI and launcher reject any path component named
`holdout`, and selection requires every input split to be `DEVELOPMENT`.
Protected review permission never follows from the existence of these tools.

## Stage integration

For a stage authorized to use this review contract, complete the following.

1. Validate the complete accepted 35,000-row stage bundle.
2. Bind the fixed subset fingerprint and exact stable identities.
3. Create a new immutable per-stage view preserving earlier columns.
4. Generate allowed aggregate evidence through the reviewed renderer.
5. Review the same 500 rows qualitatively and all 35,000 quantitatively.
6. After acceptance, consolidate supported facts into the stage report and
   its generated summary where that stage has one.

Stages 3–8 used or bound these identities as applicable. Stage 9 instead has
an [accepted aggregate, public and synthetic review](../reports/development/stage09.md#owner-acceptance-and-freeze--2026-09-14)
without protected human address inspection. Later stages follow their own
review contracts. This framework grants no new execution, HOLDOUT or
production authority.
