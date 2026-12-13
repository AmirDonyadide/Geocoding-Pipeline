# v0.1 response delivery

The response adapter creates a separate publication linked to a completed
offline source-file snapshot. It validates the offline manifest, per-source
coverage, exact Stage 11 cores, request links, stable identities and committed
artifact checksums before it plans the response workload. Selected semantic
IDs are ordered deterministically. All source rows and request links appear in
the returned publication, including links outside the response request budget.

## Test the capture and replay paths

From the checkout, use an existing environment with the repository dependencies.

```sh
export PYTHONPATH="$PWD/src"
"$V01_PYTHON" -m pytest -q tests/test_delivery_v01_response.py \
  tests/test_stage12_contract.py tests/test_stage12_recovery.py \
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

`responses.execute_fresh` fails closed before it opens data or credentials.
The fresh capture engine uses Stage 12 attempt, retry, raw-capture and
validation components, and is verified with synthetic transport. Real
dispatch still requires a reviewed bridge to the existing Stage 12 runner
that authenticates and binds the SAFE route, enforces current exact-workload
authorization, and verifies deployment continuity and closure. An arbitrary
route plus caller-provided hashes is insufficient. Neither current code nor
the synthetic result limit selects C, T or operational N.
