# SAFE Geocoding Pipeline — project brief

The pipeline cleans and geocodes the Orbis addresses supplied for each company
or facility. We accept the records and their association as given. We do not
investigate company existence, tenancy, activity or presence at a location.

The [current handover](../HANDOVER.md) distinguishes accepted work from
the synthetic demonstration and future research product.

## Intended research product

Retain every source row, its original values, queries, candidates, responses,
rankings and the evidence for the selected geographic result. A match identifies
the supplied address. A separate geographic quality flag records whether its
coordinate is precise enough for point-level analysis. Coarse locations can
support geographic aggregation without supplying building coordinates. Keep
native and standard variants separate. A missing reference match does not prove
invalidity. Neither parser success nor high geocoder confidence establishes
geographic correctness.

For example, a registered office and a branch at the same address are assessed
by the same rules. Neither label changes the result. A contradictory house
number can change it. When geographic evidence is insufficient, keep the row
and explain the uncertainty. See [D094](DECISIONS.md#d094--geocode-the-supplied-address)
and the [Stage 14 specification](stages/stage14/README.md).

## Scope and status

| Track | Population | Status |
|---|---|---|
| DEVELOPMENT | 35,000 Benchmark V1 rows from 1,405 files | Stages 0–11 and catalogue/lineage 12A accepted. Retrieval and final match validation remain open. |
| HOLDOUT | 15,000 Benchmark V1 rows | Sealed for one authorized final evaluation |
| Production | 1,411 files; 141,048,582 rows | Stages 0–1 accepted; Stage 2 onward not started |

The six later production files do not alter the benchmark. A fixed 500-row
DEVELOPMENT subset supports comparable review; quantitative evaluation uses the
full DEVELOPMENT population. See [current progress](DEVELOPMENT_PROGRESS.md)
and the [review workflow](DEVELOPMENT_WORKFLOW.md).

## Delivery constraints

Stage designs, execution and acceptance require explicit review and scoped
authorization. Rejected candidates, failed runs and their ancestry are retained.
Protected/heavy work runs through Goethe-NHR SLURM at an exact pushed Git SHA,
with pinned runtimes, immutable outputs and complete source-row map-back.
Production capacity must be demonstrated separately from DEVELOPMENT results.

Addresses, row-level artifacts and credentials remain controlled; they never
enter public APIs, external geocoders, LLMs or Git. SAFE Pelias is self-hosted,
and each service workload still requires separate permission under the
[current retrieval rules](PIPELINE.md#current-safe-pelias-boundary).

For technical detail, use the [project overview](PROJECT_OVERVIEW.md),
[pipeline specification](PIPELINE.md), [data model](DATA_FLOW.md),
[execution guide](EXECUTION.md) and [sanitized reports](../reports/README.md).
