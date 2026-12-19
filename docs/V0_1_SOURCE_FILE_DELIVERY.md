# Source-file delivery v0.1

For the integrated scoring and matching example, use the
[main quickstart](../README.md#offline-quickstart). This guide documents the
earlier source-file interface. See the [runbook index](runbooks/README.md)
to choose another workflow.

This workflow produces inspectable Parquet for a selected set of complete source
files. The [local examples](#run-and-resume-the-example) use synthetic fixtures.
The [completed Goethe pilot](V0_1_COLLEAGUE_HANDOFF.md) verified 148,582
real rows across two files. Its planned requests have not been dispatched.
The guarded offline pilot command reads selected complete files from accepted
production Stage 1 Parquet. The registered population contains 1,411 files
and 141,048,582 rows, and production acceptance covers Stages 0–1.
Benchmark V1 DEVELOPMENT and its 35,000 rows and 105,805 Stage 11 semantic
requests remain a separate scope.

## Dependency impact

| Boundary | v0.1 use | Downstream impact |
| --- | --- | --- |
| Source and Stage 1 | Reads the canonical 15-string CSV fixture schema or accepted per-source Parquet. Verifies source file, logical record, source hash, stable ID and version fields. | The original values and identity formula carry through to each output row. |
| Stages 3–5 | Calls the existing cleaning, lowercase and separate standard/native reconstruction methods. | Adds clean values, change reasons, lowercase values, candidate text and line provenance to the delivery row. |
| Stages 10–11 | Builds exact full-text intents for available standard and native candidates with an explicitly selected source-country allowlist checked against the existing ISO alpha-2 asset. Uses the frozen semantic core and ID functions. | The query subset is specific to v0.1. Exact semantic IDs are compatible when the full cores agree. Stage 7–9 evidence, the full Stage 10 families and Stage 11 snapshot totals require their own accepted inputs. |
| Stage 12 | Uses retrieval materialization and execution ID helpers for the synthetic provider. | Synthetic results have their own service, index, policy and effective-behavior bindings. The real-data pilot mode plans requests offline. |

The delivery entry point includes schemas, fixtures and tests. Existing
stages and historical acceptance records retain their original code and scope.
The retained 12A catalog and its validator are outside this execution path.
The workflow validates each committed chunk and file coverage independently
of population-wide sets. Any population-wide membership, strata or calibration
claims still require complete coverage and scientific review.

## Run and resume the example

From the repository checkout, set `V01_PYTHON` to an existing Python
with the repository dependencies. The example uses PyArrow and ftfy from the
existing environment.

```sh
export V01_PYTHON=/path/to/existing/venv/bin/python
export PYTHONPATH="$PWD/src"
run="$(mktemp -d)/run"

"$V01_PYTHON" -m safe_geocoding_pipeline.delivery_v01 example --run-dir "$run" --interrupt before-commit
# Expected exit code 75. Run the next commands after this deliberate interruption.
"$V01_PYTHON" -m safe_geocoding_pipeline.delivery_v01 example --run-dir "$run" --status
"$V01_PYTHON" -m safe_geocoding_pipeline.delivery_v01 example --run-dir "$run"
"$V01_PYTHON" -m safe_geocoding_pipeline.delivery_v01 example --run-dir "$run"
```

To inspect the second recovery boundary, repeat with a fresh `run` and
`--interrupt after-commit`. Status should show zero checkpointed rows before
the commit and two after it. Both resume commands should produce the same
six source rows and six representation links. There are four semantic requests
and four synthetic executions. One request has three links spanning both
files. Row-level outcomes are three candidate rows, one empty response,
one no-eligible-query row and one simulated processing failure.

For a small synthetic run, export an optional workbook with an existing
`openpyxl` installation importable by the example interpreter.

```sh
"$V01_PYTHON" -m safe_geocoding_pipeline.delivery_v01 excel-example \
  --run-dir "$run" --output "${run%/*}/example.xlsx"
"$V01_PYTHON" -m pytest -q tests/test_delivery_v01.py
```

## Run the oversized Parquet demonstration

From the reviewed checkout use the same `V01_PYTHON` and `PYTHONPATH`
setup above. This example generates two synthetic Stage 1 Parquet shards
in memory. The second record in the first source occupies 8,388,609
accounted bytes and carries separate standard and native address text.

```sh
V01_RUN="$(mktemp -d)/run"
"$V01_PYTHON" -m safe_geocoding_pipeline.delivery_v01 example-parquet \
  --run-dir "$V01_RUN" --interrupt before-commit
# Expected exit code 75. Resume the same run.
"$V01_PYTHON" -m safe_geocoding_pipeline.delivery_v01 example-parquet --run-dir "$V01_RUN"
jq '.summary' "$V01_RUN/manifest.json"
```

The example publishes two files with five source rows, five representation
links and three unique planned requests. Three links span both files for
one common request. Two rows have no eligible query, and every eligible
link awaits geocoding. The first chunk survives the deliberate interruption.
The `--interrupt after-commit` variant also retains the oversized chunk.
Use a fresh directory for each variant.

## Read the outputs

Start at `run/manifest.json`. Its `source_manifests` identify one published
manifest per original source file. Each lists ordered chunks with explicit
row ranges, hashes and paths relative to `run/`. Use the listed paths. Failed
or interrupted attempts are retained under the same run for diagnosis and
have no manifest entry.

- `rows.parquet` contains one row per source record, the original Stage 1 values
  and provenance, derived text and candidate fields, query count, status and
  reason. Postcodes and provider IDs are strings.
- `request_map.parquet` contains one record per source row and eligible
  representation. It carries semantic and execution IDs, response provenance,
  status and geographic candidates. Join it to source rows on source file and
  logical record number and verify the shared stable ID. A source row can have
  zero, one or two links.
- `registry.sqlite` stores the complete canonical cores, unique synthetic
  execution bindings and terminal outcomes, plus chunk receipts. Registry
  reuse covers the files selected for this run.

Row status uses the highest applicable linked status in this order:
`CANDIDATES_RETURNED`, `PROCESSING_FAILURE`, `UNKNOWN_DELIVERY`,
`NOT_YET_PROCESSED`, `NO_RETURNED_RESULT`. A row without links has
`NO_ELIGIBLE_QUERY` and an explicit reason. Read the request map for mixed
outcomes. In offline mode, eligible links carry `NOT_YET_PROCESSED` with
`OFFLINE_NO_RESPONSE_SOURCE`. The status summary separately counts input rows
that have yet to reach a durable checkpoint. Candidate coordinates are
unverified and the example coordinates are fabricated.

The workbook has source-row and request-map sheets. It preserves populated
postcode strings, writes digests as hexadecimal text, and serializes
nested candidates as JSON. Parquet is authoritative for typed values and
the distinction between empty strings and blank worksheet cells. Workbook
export rejects oversized cells or nonrepresentable XML characters and caps
combined sheet records and input bytes.

## Recovery and operational limits

Resume with the same run directory, source selection, chunk settings,
execution settings and runtime. The binding includes source artifact hashes
and hashes of the reused implementation. The runner reopens the input,
checks its hash and file identity, and verifies committed output hashes and
chunk input fingerprints. Chunk boundaries count decoded Stage 1 UTF-8 bytes
with per-field framing and a row limit. Byte bounds apply to chunk input,
while decoding can require a Parquet page or one logical CSV record.
With the versioned singleton policy enabled, a record above the ordinary
8 MiB limit gets its own chunk through 16 MiB of accounted input. A record
above the singleton ceiling stops before its chunk commits. The protected
`stage1-offline` command accepts the explicit `--single-record-bytes`
setting, and the reviewed exact-pair launcher selects the 16 MiB ceiling.
The pilot checks each decoded row during the existing country scan, before
any delivery chunk commits. Changing the run binding requires a fresh run
directory. Oversized synthetic
request targets retain the original value and map-back with a failure status.

On the local Python 3.14.7 environment, synthetic Stage 1 cases completed
at 4 KiB, 8 MiB, 8 MiB plus one byte, and 16 MiB. At 16 MiB the process
peaked at about 750 MiB RSS and the delivery took 1.316 seconds. The
measurement includes fixture generation, Parquet decoding, Unicode cleaning,
construction of both request representations, registry writes and output
readback. The 16 MiB plus one byte case stopped with zero committed chunks.
The byte ceiling governs admitted decoded records. Actual decoder and
transformation memory also depend on data shape and runtime. These are local
measurements for the synthetic files.

Each chunk's Parquet files are written, synced and read back for exact equality
before the SQLite transaction commits its receipt and registry changes.
Per-source manifests publish only after whole-file coverage. A single writer
uses an exclusive lock with SQLite rollback journaling. Resume rereads the
selected shards. Local interruption and both synthetic recovery boundaries
passed on PanFS for job `1829317`. Cross-node recovery, power-loss durability
and large production throughput still need validation on the intended storage
and runtime.

The source-file command supports synthetic responses and offline planning.
The [response adapter](V0_1_RESPONSE_ADAPTER.md) creates a separate publication
for a compatible authorized replay and exercises fresh capture using synthetic
transport. A call whose remote outcome is uncertain retains an
`UNKNOWN_DELIVERY` attempt outside reusable success or empty-result outcomes.
The offline example exercises checkpoint recovery with zero service calls.

## Bounded real-data pilot

The [original 20,000-row preflight](V0_1_OFFLINE_PILOT.md#observed-preflight)
stopped before reading the selected files. Under a separate 148,582-row
authorization, job `1829294` stopped after 12,288 checkpointed rows. Job
`1829317` then published both files in a fresh directory with the revised
single-record limit. Reopening it added zero logical records.

Use the [inspection instructions](V0_1_COLLEAGUE_HANDOFF.md#locate-and-inspect-the-completed-delivery)
to review existing outputs in place. The instructions below describe a new
run and require fresh authorization.

The accepted production Stage 1 adoption record binds the input root on Goethe-NHR as
`/work/footprint/donyadidegan/safe_geocoding_pipeline/staging/controlled/phase02_v1/runs/phase02_20260826T174646Z_396e7af7`.
Confirm the available mount spelling and owner-only access before use.
The command requires the accepted `dataset_manifest.json` with SHA-256
`1fb6176d8eff6dfe71c3c02c1e36e00d35937c7bc662234b7620289d4b055bd7`,
its matching `_SUCCESS.json`, and the selected files' immutable shards from
that manifest. No source CSVs, Stage 12A catalog, credentials or service
access are needed for this offline pilot.

Obtain one explicit authorization for the selected two source-file names,
their combined row ceiling, the intended country allowlist, one private
durable output parent, and Goethe account/partition access. Use a clean
detached checkout of the exact reviewed and pushed commit and the existing
pinned Goethe environment (Python 3.14.3, Unicode 16.0.0, ftfy 6.3.1 and
PyArrow 25.0.0). Before protected reads, validate synthetic interruption
and recovery on the proposed filesystem, including cross-node recovery if
that is required. Inside the authorized SLURM allocation, with
`SAFE_EXECUTION_SITE=goethe-nhr` and the real `SLURM_JOB_ID`, invoke:

```sh
PYTHONPATH="$PWD/src" python -m safe_geocoding_pipeline.delivery_v01 stage1-offline \
  --stage1-root "$V01_STAGE1_ROOT" --run-dir "$V01_RUN_DIR" \
  --source "$V01_SOURCE_A" --source "$V01_SOURCE_B" \
  --country "$V01_COUNTRY" --row-budget "$V01_ROW_BUDGET" \
  --chunk-bytes 8388608 --single-record-bytes 16777216
```

For a new binding, set `V01_RUN_DIR` to a fresh path. This includes starting
with a new code revision, different inputs or different byte limits.
To resume, repeat the command with the original directory, revision,
runtime, inputs and settings, including both byte limits. Preserve job
`1829294`'s directory and checkpoint under their original binding.

Add one `--country` per selected source country. The country allowlist
applies uniformly across all selected files. The pilot publishes the
selected complete-file scope with offline status. Keep outputs in controlled
storage and share only sanitized aggregate evidence. An authorized
DEVELOPMENT subset would need a separate input adapter and an explicit
subset label.
