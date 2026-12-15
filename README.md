# SAFE Geocoding Pipeline

**v0.1 delivery branch.** For the completed two-file pilot, start with the
[inspection guide](docs/V0_1_COLLEAGUE_HANDOFF.md). For a local example,
use the [synthetic source files](docs/V0_1_SOURCE_FILE_DELIVERY.md#run-and-resume-the-example),
[response adapter](docs/V0_1_RESPONSE_ADAPTER.md) or
[scoring walkthrough](docs/stages/STAGE13_OFFLINE_IMPLEMENTATION.md).
The pilot has no geocoder responses. The examples use synthetic candidates.

This pipeline prepares Orbis company and facility addresses for research on
environmental exposure. It preserves every source row, keeps standard and
native text separate, and records how each search candidate was produced.
A locality centroid cannot establish the location of a particular facility.

**Project status · 15 December 2026**

DEVELOPMENT Stages **0–11** are accepted. Stage 12 retrieval is under
validation. Stage 13 ranking has been tested with synthetic examples.
The project has no accepted final coordinates for point-level analysis.

| I want to… | Start here |
|---|---|
| Understand the accepted work | [Stage reports](reports/development/README.md) and [Stage 11 acceptance](docs/stages/STAGE11_OWNER_ACCEPTANCE.md) |
| Check what remains before release | [Current checkpoint](docs/DEVELOPMENT_PROGRESS.md#current-checkpoint) and [recent evidence](reports/README.md#engineering-checkpoints) |
| Inspect the two-file offline pilot | [Colleague handoff](https://github.com/AmirDonyadide/Geocoding-Pipeline/blob/af38550cac0a2f620d0f7247bc5cf339e5c8b243/docs/V0_1_COLLEAGUE_HANDOFF.md) · 148,582 cleaned rows, zero geocoder calls |
| Try ranking without protected data | [Synthetic scoring walkthrough](https://github.com/AmirDonyadide/Geocoding-Pipeline/blob/af38550cac0a2f620d0f7247bc5cf339e5c8b243/docs/stages/STAGE13_OFFLINE_IMPLEMENTATION.md) and [paired evaluation](https://github.com/AmirDonyadide/Geocoding-Pipeline/blob/af38550cac0a2f620d0f7247bc5cf339e5c8b243/docs/stages/STAGE13_OFFLINE_EVALUATION.md) |

The pilot and scoring links point to a specific revision of the delivery
branch. Use that revision for the examples. The canonical `main` branch
contains the accepted baseline and the frozen retrieval design.
See [where the code lives](docs/DEVELOPMENT_PROGRESS.md#working-branches).

## Pipeline

| Stages | Result |
|---|---|
| 0–2 | Verified source population, lossless Parquet, stable row identity and structural indicators |
| 3–5 | Derived clean text, exact Unicode lowercase, separate standard/native line-body candidates |
| 6–8 | Exact candidate deduplication with complete map-back, parser evidence, lossless evidence index |
| 9 | Conservative offline country, postal-code, locality and administrative reference evidence |
| 10 | [Accepted query hypotheses](reports/development/stage10.md) |
| 11 | 142,677 hypothesis links mapped to 105,805 distinct semantic requests on DEVELOPMENT |
| 12 | [Frozen design](docs/stages/STAGE12_DESIGN_FREEZE.md) · catalog validation open, retrieval depth undecided |
| 13 | Evidence scoring and ranking · provisional weights, scientific evaluation pending |
| 14 | Final match, precision and abstention decisions · proposed |

The [pipeline specification](docs/PIPELINE.md) explains the scientific
boundaries and the earlier numbering. Only production Stages 0–1 are accepted.
The two-file pilot does not advance full production. HOLDOUT remains sealed.
Repository access does not authorize geocoder calls or protected processing.

## Local setup

The package declares Python 3.11 or newer. Install the pinned dependencies from
[pyproject.toml](pyproject.toml):

```bash
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install -e '.[dev]'
```

Local checks that need no protected inputs follow. Read the [branch-specific
validation notes](docs/EXECUTION.md#local-safe-validation) for the frozen Stage 10 inventory.

```bash
python3 scripts/validate_stage_reports.py
python3 scripts/validate_stage10_implementation.py
python3 scripts/validate_stage11_implementation.py
python3 -m ruff check src tests scripts
python3 -m ruff format --check src tests scripts
python3 -m mypy src
python3 -m pytest -m "not requires_production_transfer_payload"
```

The test command excludes four protected-transfer tests. Some remaining tests
require exact Python 3.14.3 / Unicode 16.0.0 or the separately built Stage 10
ICU runtime; installing the package alone does not reproduce those environments.
See [runtime and validation details](docs/EXECUTION.md#runtime-and-dependencies)
for prerequisites and known historical static-check failures.

## Input and outputs

Input is strict UTF-8 CSV with 15 string columns, including four standard and
four native address lines. Postal codes remain strings; quoted multiline
fields are logical records, not separate rows. There is no TSV autodetection.
The [data model](docs/DATA_FLOW.md#raw-source-record) lists the schema and
derived fields. Raw files are immutable and provider `id` is not a global key.

The production population is `production_population_1411_v1`: **1,411 files,
141,048,582 rows**. Benchmark V1 remains tied to its earlier **1,405-file**
population: **35,000 DEVELOPMENT** and **15,000 sealed HOLDOUT** rows. The six
later files do not change the benchmark.

Protected Parquet, manifests, mappings and review views live in controlled,
ignored storage, typically `data/controlled/` locally and `derived/controlled/`
on Goethe. Runs publish new immutable bundles under their stage contracts.
Git contains only code, contracts, synthetic fixtures, execution assets,
documentation and sanitized evidence. Start with the [reports index](reports/README.md)
for results or [Inspecting results](docs/INSPECTING_RESULTS.md) for authorized
small DEVELOPMENT review.

## Running a stage

Stage implementations live in `src/safe_geocoding_pipeline/preprocessing/stages/`;
`tests/` contains synthetic/unit and guarded integration tests. `scripts/` holds
validation, runtime-build and controlled-transfer helpers. There is no end-to-end
geocoding command: each stage has reviewed inputs, runtime, launcher and
authorization. CLI discovery is safe locally:

```bash
safe-geocoding-stage00 --help
safe-geocoding-stage10 --help
safe-geocoding-stage10 describe-contract
```

`python3 -m safe_geocoding_pipeline` invokes the Stage 0 inventory CLI, not the
whole pipeline. Stage 1 currently validates/adopts existing ingestion bundles;
the historical converter CLI was removed.

Protected/heavy execution uses [Goethe-NHR SLURM assets](cluster/goethe_nhr/README.md)
at an exact pushed Git SHA and requires `SAFE_EXECUTION_SITE=goethe-nhr` plus a
scheduler-provided `SLURM_JOB_ID`. Follow the [execution guide](docs/EXECUTION.md).
Documentation or a successful test does not authorize a run or the next stage.

Protected addresses and row-level artifacts must never enter public APIs,
external geocoders, web services, LLM prompts or Git. HOLDOUT remains sealed.
See [privacy and security](docs/PRIVACY_AND_SECURITY.md).

## Documentation

| Need | Document |
|---|---|
| Research purpose and scientific limits | [Project overview](docs/PROJECT_OVERVIEW.md), [project brief](docs/PROJECT_BRIEF.md) |
| Architecture and field lineage | [Pipeline](docs/PIPELINE.md), [data flow](docs/DATA_FLOW.md) |
| Status, contracts and evidence | [Progress](docs/DEVELOPMENT_PROGRESS.md), [stage records](docs/stages/README.md), [reports](reports/README.md) |
| Development and review | [Workflow](docs/DEVELOPMENT_WORKFLOW.md), [reporting](docs/DEVELOPMENT_REPORTING.md), [Benchmark V1](docs/BENCHMARK_SAMPLE.md) |
| Execution and reproducibility | [Execution](docs/EXECUTION.md), [policy](docs/EXECUTION_POLICY.md), [reproducibility](docs/REPRODUCIBILITY.md) |
| Decisions and historical provenance | [Decision register](docs/DECISIONS.md), [source foundation](docs/history/README.md) |
