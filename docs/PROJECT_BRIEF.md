# SAFE Geocoding Pipeline — project brief

SAFE needs defensible physical locations for protected Orbis company and
facility records used in environmental and spatial research. Building-, plant-,
branch- and store-level exposure analysis requires more than a geocoder response:
the selected coordinate must have suitable precision and no unresolved major
geographic contradiction. Coarse centroids cannot stand in for physical sites.

## Intended research product

For every source row, the final dataset should retain immutable values and
provenance; derived representations; candidate, reference and query lineage;
geocoder attempts and evidence; the selected result and selection reason; and
an explicit usability decision (planned as `usable_for_analysis`). That final
schema and its acceptance thresholds are not implemented yet.

The pipeline separates source facts, parser/reference evidence, hypotheses,
geocoder results and accepted matches. Native and standard representations stay
separate. Uncertain cases remain unresolved; open-reference absence never proves
invalidity. Parser success and high geocoder confidence do not establish truth.

## Scope and status

| Track | Population | Status |
|---|---|---|
| DEVELOPMENT | 35,000 Benchmark V1 rows from 1,405 files | Stages 0–11 accepted. Retrieval validation and scientific scoring evaluation remain open. |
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

Addresses, row-level artifacts and credentials stay in controlled environments.
The [active Pelias boundary](PIPELINE.md#current-safe-pelias-boundary)
assigns request identity to Stage 11 and execution checks to Stage 12.
The older Stage 19 numbering has been superseded. Protected dispatch requires
explicit service, privacy and workload permissions.

The [two-file pilot](../reports/README.md#offline-source-file-pilot) produced
cleaned rows and planned requests. The [ranking examples](../reports/README.md#offline-scoring)
use synthetic evidence. Neither supplies validated coordinates for research.

For technical detail, use the [project overview](PROJECT_OVERVIEW.md),
[pipeline specification](PIPELINE.md), [data model](DATA_FLOW.md),
[execution guide](EXECUTION.md) and [sanitized reports](../reports/README.md).
