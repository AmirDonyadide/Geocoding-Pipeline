# v0.1 response delivery

The fixture capture and replay example below is runnable locally. The
[integrated per-file quickstart](../README.md#offline-quickstart) adds scoring
and matching. For real use, read the [observational implementation record](#observational-pilot-adoption-and-local-implementation)
and its [controlled preflight requirements](#controlled-preflight-handoff).
Protected dispatch remains closed. The earlier immutable-profile bridge is
retained here as design and implementation history.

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

## Prior fresh runner compatibility

Before the v0.1 bridge, `responses.execute_fresh` stopped before access to
data or credentials. The existing DEVELOPMENT Stage 12 port accepts
`run-campaign` and `run-direct-n` execution only for the DEVELOPMENT scope.
It requires the accepted Stage 11 input-binding record and catalog. The
binding pins the frozen publication, its 35,000 sources and its 105,805
semantic requests. Preflight derives the required DATA work from that
catalog and the reviewed calibration selection. The authority check
matches the exact retained work row, attempt ordinal and operational state
before dispatch. The runner also verifies the retained transport profile and
the reviewed interval closure.
[Installed runtime port](../src/safe_geocoding_pipeline/preprocessing/stages/s12_b2_runtime.py)
· [Accepted catalog binding](../src/safe_geocoding_pipeline/preprocessing/stages/s12_b2_catalog.py)
· [Workload membership](../src/safe_geocoding_pipeline/preprocessing/stages/s12_b2_planning.py)

The v0.1 input is a selected Stage 1 source-file delivery and a deterministic
prefix of that delivery's semantic requests. Its workload digest and scope
cannot satisfy the reviewed runner's catalog and campaign contract. Reusing the
single-attempt primitive supplies retry and durable capture mechanics. It
expects its caller to supply dispatch and identity verification, so it
does not supply the reviewed workload, routing and closure gates. Fresh
dispatch needs reviewed runner support for the v0.1 input binding and
workload. Scientific Stage 12 acceptance and C, T and operational N remain
open.

## Proposed four-request runner bridge

**Historical design.** The [offline implementation record](#offline-implementation-record)
documents adoption and implementation of this input scope for the
[completed job 1829317 snapshot](V0_1_COLLEAGUE_HANDOFF.md).
The design covers one separately authorized response run with one to four
distinct standard/native country-bound full-text requests. It covers one
attempt per request and at most four geocoder calls in total. Additional
service control calls are outside the proposal. If the reviewed service
controls require them, the pilot remains closed. This proposal sets no
numeric retrieval depth and leaves the existing scientific acceptance states
in place.

### Input, selection and authority

1. Use the existing Goethe-only `responses.describe_workload` planning path
   with a protected-input grant for the completed offline publication. Run
   the site guard, path and split checks, and input authority checks before
   protected artifact access. Pin the verified job receipt and root manifest
   SHA-256 from job `1829317` in the input grant. Reuse
   `response_snapshot.open_snapshot` to verify the two source manifests and
   chunk hashes, schemas and coverage, stable IDs, the closed registry and
   the exact offline cores and links. Require the
   `COMPLETE_SELECTED_STAGE1_SOURCE_FILES` snapshot scope, two complete files
   with 48,582 and 100,000 rows, and zero prior executions. Preflight makes
   zero service calls and uses only the published snapshot.
2. Use the existing sorted semantic-ID prefix in `responses._plan` with an
   explicit budget of one to four. Require every selected member to have an
   eligible map link and an admissible target. Stop on an inadmissible member
   without silently replacing it. Reuse `response_capture.materialize` and
   Stage 12's identity functions to regenerate the complete execution ID and
   exact GET target hash from the canonical core and reviewed profile. The
   versioned workload record binds the new scope, offline root manifest and
   complete snapshot digests, the profile digest, and the ordered triples of
   semantic ID, execution ID and target SHA-256. Keep the work rows and target
   bytes controlled. A sanitized preflight may report the binding digests
   and counts.
3. Use the runner's trusted control-plane records for the new scope. The
   fresh-workload grant must bind that exact workload and profile, privacy
   permission for this source-file use, reviewed executable/runtime,
   operator-approved route and deployment/index/effective behavior, retrieval
   policy and explicit result limit, response rules and operations, the
   one-attempt limit and the authorized dispatch window. Bind the TLS route,
   target and header limits, and response validation/extraction settings in
   the reviewed profile. The real pilot requires an attested profile value
   for retrieval size. The request budget cannot select that value. Reopen
   and compare the workload in the runner. Verify current permission, phase,
   window and exact attempt grant before runtime key access or transport.
   Check the authorized retained work row, target and ordinal again at
   emission. Fixture callbacks and caller-supplied approval flags confer no
   production authority.

### Affected entry points

| Entry point | Proposed change |
| --- | --- |
| `stage12_development_cli.main` and `s12_b2_runtime` | Add one explicitly versioned `run-v01-responses` phase at the reviewed configuration and port boundary. Route it before the DEVELOPMENT `Session` and catalog path. Require a distinct v0.1 scope and a scope-specific admission check for the retained exact work rows. Reuse `Authority`'s exact-grant verification, the current permission and window checks, reviewed transport binding and emission hooks, and authenticated postflight closure. Keep DEVELOPMENT `run-campaign`, `run-direct-n`, `Gate.validate_workload`, the accepted catalog and calibration checks, and the DEVELOPMENT dynamic dispatch grant branch as they are. |
| Stage 12 campaign, attempt and closure controls | Add a versioned v0.1 snapshot binding to the protected run and attempt provenance. The source-file digest must never occupy `stage11_input_binding_sha256`. Reuse Stage 12's durable begin, bounded transport, raw capture, reopening and interval reconciliation. Reserve the campaign once. Reopening reconciles started attempts, preserves uncertain delivery, and never reopens a dispatch window. Retain safe raw evidence and provenance. Withhold candidate publication when identity, inventory or reviewed closure cannot be verified. |
| `responses.describe_workload` and `responses.execute_fresh` | Reuse the read-only planning and snapshot checks. Replace the closed stub only with delegation to the reviewed runner phase and consumption of its verified result. Do not enable the fixture `Driver` on the protected path or start a second production dispatch loop in the adapter. |
| `responses._publish` and `_overlay` | Project the runner's authenticated, closed outcomes into the existing separate response publication. Retain response origin, execution ID, raw evidence reference, response digest and rank. Apply each execution to every linked source row and representation. Preserve original values and the missing-country/no-query status. Unselected links stay `NOT_YET_PROCESSED` with no execution ID, even when another link on the same row has a result. Distinguish an empty response, technical failure and uncertain delivery. Candidate coordinates remain unverified. |

### Offline acceptance tests before any live approval

- Use a small synthetic snapshot with more than four distinct semantic requests,
  a request linked from both files, a row with selected and unselected links,
  and a missing-country row. Through the reviewed entry point, verify one and
  four valid selections, the exact recorded transport targets, and stable
  selection under reordered request iteration. Reject zero, five, duplicates,
  unlinked or inadmissible targets, and changed work rows. Keep test grants
  and the recording fake transport in fixtures.
- Assert zero credential-provider and transport calls for absent, expired,
  revoked or wrong-scope grants, a wrong window, changed manifest/chunk/core,
  or a mismatched execution ID, target, profile, route or operations policy.
  Check again at emission, including when a grant is withdrawn after preflight.
  Confirm the existing DEVELOPMENT dispatch phases still require their
  accepted input binding and full workload checks.
- Reopen the separate publication and compare all source rows and request
  links to the fixture, including every shared link and original candidate
  rank. Verify original values, statuses for no query and unselected links,
  successful empty captures and raw provenance. Interrupt before emission
  and after a durable begin with uncertain delivery. Reopen a closed result
  and verify zero additional sends or logical records. Missing or mismatched
  postflight evidence must withhold candidates.

After offline implementation and review, a real pilot still needs a current
owner/operator authorization for the exact preflight workload digest and
reviewed profile and window. The offline pilot's authorization and the
scientific Stage 12 design freeze grant no authority for this new input scope.

## Offline implementation record

Amir approved offline implementation, focused testing, repairs and independent
review of the four-request design at document revision
`caf8043631383c777726b6da5cdc72655482f59a`. The exact approved bytes of this
file at that revision have SHA-256
`6b2a54911239ee952a53ab8ceeee13f39797acefff95c2ff3c2e74958e9b845a`.
The approval grants zero live dispatch authority.

The reviewed Stage 12 CLI entry point is
`python -m safe_geocoding_pipeline.preprocessing.stage12_development_cli`.
It accepts `preflight-v01-responses` and `run-v01-responses` with its existing
configuration, runtime port, authorization, output and scratch arguments.
Use the installed `stage12_development_runtime_port.py` bytes in an approved
owner-only file and pass the pinned file and configuration hashes. Both
phases require the shared protected execution guard and pinned runtime.

- `preflight-v01-responses` verifies the authorized job `1829317` snapshot and
  writes `workload.json` to its own private `--output` directory. Its stdout
  reports binding hashes and counts. Use the private ordered work rows when
  reviewing and issuing the exact workload and attempt grants. Preflight
  makes zero service calls.
- `run-v01-responses` recomputes that exact workload and requires a separately
  authorized response directory, scope, profile, window and per-attempt
  grants. Reinvoke with the same configuration, port and output path to
  reconcile durable attempts. If the run reports `AWAITING_REVIEWED_CLOSURE`,
  use its `campaign/dispatch-stopped.json` and retained inventory for operator
  reconciliation. Candidate publication requires the exact reviewed
  postflight records. Reopening reserves no additional attempt.

For a real pilot, the owner and operator must authorize controlled preflight
on the preserved snapshot and supply a current SAFE profile and evidence for
the actual route, deployment and immutable data, response interpretation and
explicit result limit. After preflight they must issue the exact workload
and attempt grants, authorize the Goethe run and dispatch window, and arrange
reviewed postflight closure. The selected requests have a one-attempt limit
and a total budget of four geocoder calls. If the operator requires extra
geocoder calls, the pilot remains closed. The local synthetic tests do not
establish real-service compatibility or scientific Stage 12 acceptance.

## Observational pilot adoption and local implementation

The adopted observational amendment has SHA-256
`fbdd38f24c431f027ea52be054845b67d0daba33f84fcc0774b52c87a4967ae9`.
Its bytes were verified against the project owner's decision in this session.
The decision is preserved here as a record of scope and implementation
authority. The runtime still requires independently provisioned exact grants.

> I adopt amendment SHA-256 fbdd38f24c431f027ea52be054845b67d0daba33f84fcc0774b52c87a4967ae9 for the job 1829317 snapshot only. I accept attributed, window-bound SAFE observations without claims of immutable backing content, continuous unchanged service state, or reproducible future results. I authorize local implementation, synthetic verification, independent review, and in-scope repairs for up to four distinct requests at size=3, with one attempt each. This approval is limited to local work.

`preflight-v01-observational-responses` uses the normal Stage 12 CLI. It
verifies the scoped adoption, exact local-input and profile grants, reviewed
SAFE route and response evidence, and the pinned snapshot. It writes and
reopens the private `stage12_v01_observational_workload_v1` plan with ordered
semantic IDs and exact GET target hashes. The output carries the observational
provenance labels. A service window, campaign nonce and execution IDs enter
only in the fixture exercise after the window evidence exists.
`run-v01-observational-responses` remains closed in the installed CLI.
The fixture path tests campaigns, attempts and closure using invented records
and a recording transport on synthetic snapshots. Its candidate publication
uses observational execution IDs and the B2 candidate schema. An ambiguous
first attempt cannot be resent or promote a partial candidate view.

Run the local observational contract checks from an environment with the
repository test dependencies.

```sh
PYTHONPATH=src python -m pytest -q tests/test_delivery_v01_observational.py
```

The focused checks use a synthetic snapshot, invented grants, operator
records and an in-memory recording transport. The local fixture adjusts the
Python patch-version expectation for that test process. The installed
protected preflight keeps its pinned runtime and execution-site checks.

### Controlled preflight handoff

- **SAFE operator and applicable reviewer.** Supply the reviewed current
  service-view and attributed correspondence references, approved HTTPS
  route/IP and client limits, applicable size-3 capability evidence, emitted
  layer and source vocabularies, and the exact country echo arrays or
  attested echo absence. Provide the nonsecret interpretation evidence
  referenced by the profile, including authentication and no-secret-echo
  review. The planner uses no credential provider and makes zero service
  calls. The observational profile needs no immutable backing-content record.
- **Authorized control-plane delegate.** Provision the canonical
  `stage12_v01_observational_profile_v1` record and `v01_observational_profile`
  grant tying its digest to the pilot scope, adopted amendment, service view,
  interpretation and pinned runtime inventory. Bind the exact phase,
  runtime inventory, local permission and its current status, and
  protected-input grant to job `1829317`'s receipt, published snapshot
  manifest and fresh private output. A reviewed revision published through
  the authorized Git route and allocation authority for that exact successor
  are required before scheduling. The earlier immutable-runner allocation
  approval does not authorize the observational successor.

Institutional transfer and service logging permission, the live workload
grant, the approved service window and postflight closure remain separate
live decisions. The new path confers no Stage 12 scientific acceptance.
