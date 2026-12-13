# v0.1 response delivery

The response adapter creates a separate publication linked to a completed
offline source-file snapshot. It validates the offline manifest, per-source
coverage, exact Stage 11 cores, request links, stable identities and committed
artifact checksums before it plans the response workload. Selected semantic
IDs are ordered deterministically. All source rows and request links appear in
the returned publication, including links outside the response request budget.

## Run the offline example

From a checkout with the repository dependencies available, run the two
checked-in synthetic source files through offline planning, fixture capture,
and replay. The command accepts only an output directory. It uses no
credentials or service calls.

```sh
export PYTHONPATH="$PWD/src"
V01_RUN="$(mktemp -d)/response-example"
python -m safe_geocoding_pipeline.delivery_v01.demo_responses --run-dir "$V01_RUN"
python -m safe_geocoding_pipeline.delivery_v01.demo_responses --run-dir "$V01_RUN"
jq '{source_file, coordinate_origin, rows}' "$V01_RUN"/inspect/*.json
```

The first invocation records four fixture dispatches, including one empty
response. Reopening the same directory records zero additional dispatches
and verifies the replayed output. The example verifies six original rows,
six representation links, six ranked candidates and one execution mapped
to both source files. The row with no eligible query is retained with an
empty request list. The coordinates and labels in the two JSON views are
synthetic.

| Path under `$V01_RUN` | Contents |
| --- | --- |
| `offline/manifest.json` | Bound offline snapshot and source file list |
| `capture/manifest.json` | First publication, ranked candidates, and raw capture references |
| `replay/manifest.json` | Separate publication reopened from the same raw captures |
| `inspect/synthetic_v01_a.csv.json` | Rows, original keys, and joined ranked candidates for file A |
| `inspect/synthetic_v01_b.csv.json` | Rows, original keys, and joined ranked candidates for file B |

## Test the capture and replay paths

From the checkout, use an existing environment with the repository dependencies.

```sh
export PYTHONPATH="$PWD/src"
python -m pytest -q tests/test_delivery_v01_response_demo.py \
  tests/test_delivery_v01_response.py tests/test_stage12_contract.py tests/test_stage12_recovery.py \
  tests/test_stage12_operations.py tests/test_stage12_response.py
```

The tests exercise the normal response publication against both synthetic
files and the Stage 12 capture and replay mechanisms. The synthetic sources
and response files have distinct provenance. The synthetic live-shaped path
uses Stage 12 capture objects and an injected dispatcher. The replay path
reopens its sealed captures, verifies response hashes and candidate ranks, and
makes zero dispatches.

## Response publications

- `manifest.json` binds the offline snapshot, exact request workload and
  response profile, and points to the immutable per-source manifests.
- The per-source Parquet rows retain original and derived values. Request map
  Parquet carries the original source keys, representation, semantic and
  execution IDs, status, response hash, attempt count and payload origin.
  Join through `request_execution_id` to the candidate Parquet in the main
  manifest. Candidate rank, layer, match type and coordinates are evidence.
  They carry no scientific match acceptance decision.
- `request-executions.json` records selected executions, including failed,
  uncertain and unprocessed executions, and references original sealed or
  interrupted attempt units. Stage 12 units retain the durable begin, safe
  complete raw response bytes when available, validation receipts and ranks.
- `replay-index.json` records compatible successful and empty captures only
  after interval closure. It binds the actual campaign start, closure and
  attempt inventory. Preserve the underlying attempt units alongside the
  index. Replay references the accepted originals instead of copying raw bytes.

The profile binds the Stage 12 materialization, validation and extraction
contracts, layer/source vocabularies, route and deployment/index/effective
behavior identities, operations and explicit retrieval size. The adapter
supports the full-text echo with exact text, a JSON integer token and the
profile's reviewed country array, or an attestation of echo absence. Its
strict Stage 12 validation rejects malformed candidates and warnings. An
observed warning from a public test does not grant a protected exception.

## Recovery

Reinvoke the same adapter with the original offline manifest SHA, profile,
request budget, mode and output root. Published chunks reopen and are compared
exactly. Stage 12 captures retain their unique execution and attempt IDs.
A fresh-shaped run reserves its dispatch session once. Reopening reconciles
durable attempts and resumes publication without dispatch. An ambiguous
network outcome or incomplete begin retains `UNKNOWN_DELIVERY` and consumes
the attempt. A known eligible HTTP retry respects the pinned retry budget,
rate and delay. A failed or interrupted interval verification leaves all of
that interval's captures unavailable for candidate publication.

## Protected use

`responses.describe_workload` is the Goethe-only preflight for an approved
offline production snapshot. `responses.execute_replay` requires the same
snapshot and explicit profile, a compatible owner-approved capture index,
authenticated closed-interval evidence and a trusted callback that authorizes
the exact workload and index hashes. The replay authorization digest is
recorded in the output binding. No compatible genuine archive was authorized
for the test run.

## Fresh runner compatibility

`responses.execute_fresh` remains closed before access to data or
credentials. The installed Stage 12 port accepts real
`run-campaign` and `run-direct-n` execution only for the DEVELOPMENT scope.
It requires the accepted Stage 11 input-binding record and catalog. The
binding pins the frozen publication, its 35,000 sources and its 105,805
semantic requests. Preflight derives the required DATA work from that
catalog and the reviewed calibration selection. The authority check
matches the exact retained work row, attempt ordinal and operational state
before dispatch. The runner also verifies the retained transport profile and
the reviewed interval closure.
[Installed runtime port](../src/safe_geocoding_pipeline/preprocessing/stages/s12_b2_runtime.py#L854)
· [Accepted catalog binding](../src/safe_geocoding_pipeline/preprocessing/stages/s12_b2_catalog.py#L805)
· [Workload membership](../src/safe_geocoding_pipeline/preprocessing/stages/s12_b2_planning.py#L153)

The v0.1 input is a selected Stage 1 source-file delivery and a deterministic
prefix of that delivery's semantic requests. Its workload digest and scope
cannot satisfy the reviewed runner's catalog and campaign contract. Reusing the
single-attempt primitive supplies retry and durable capture mechanics. It
expects its caller to supply dispatch and identity verification, so it
does not supply the reviewed workload, routing and closure gates. Fresh
dispatch needs reviewed runner support for the v0.1 input binding and
workload. Scientific Stage 12 acceptance and C, T and operational N remain
open.
