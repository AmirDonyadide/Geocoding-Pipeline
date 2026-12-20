# Stage 12B local command preparation

`scripts/stage12b_operate.py` prepares metadata for the existing Stage 12
phase CLI. It reads only the explicitly selected operator JSON. It never
opens the paths declared in that JSON, executes a phase, calls a service,
submits a job or authenticates a permission record.

## Prepare the planning skeleton

Run in the project virtual environment. Use a private local directory for the
JSON and preserve it with the rest of the operator record.

```sh
umask 077
work=$(mktemp -d)
PYTHONPATH=src:scripts .venv/bin/python -B scripts/stage12b_operate.py template \
  --run-root /fictional/private/stage12b-run \
  --python /fictional/pinned-env/bin/python \
  --source-sha "$(git rev-parse HEAD)" > "$work/plan.json"
PYTHONPATH=src:scripts .venv/bin/python -B scripts/stage12b_operate.py check \
  --plan "$work/plan.json" > "$work/commands.json"
```

Use a clean checkout for the source revision. The paths above are fictional.
The source revision and accepted owner decision are known. Site hashes, budgets
and C, T and N start as `null`. The unfilled template withholds every command.
The output always declares `execution_authorized=false`. An argument list is
for review only, including when a predecessor is still pending.

## Populate the exact operation inventory

The default `UNSELECTED` template ends at evaluation. It expands the 105,805
planned requests into 89 full-C segments, four segments across two deeper
audits and seven paired repeat segments. These are 100 planned segments in
ten campaigns. Each segment has a bootstrap, preflight and capture step.
The layout assumes up to 1,200 requests per segment and excludes contingencies.

| Template option | Operation count | Last planned action |
| --- | ---: | --- |
| `--branch UNSELECTED` | 334 | Evaluate calibration |
| `--branch REUSE_C` | 338 | Reopen final publication reusing the full-C evidence |
| `--branch DIRECT_N` | 608 | Reopen final publication after fetching every request at the selected N |

Counts describe command metadata. They do not predict job counts, elapsed
time or service attempts. After the owner's N decision, use the continuation
command below to retain the completed calibration prefix. Never submit that
prefix again. Supply the decision digest and compatible limits before
checking a final branch.

Reconcile all campaigns and segments against the actual sealed selection.
Bind `calibration_inventory_sha256` to its inventory. The checker verifies
dependency order and cannot authenticate inventory completeness. Each step
records an ID, input configuration and hash, runtime-port path and hash,
phase authorization hash, output, temporary directory and resource budget.
Replace the placeholder runtime port with the exact installed and pinned
`stage12_development_runtime_port.py` required by the registered planner.

| Stage | Existing CLI phase and binding |
| --- | --- |
| Accepted 12A planning | `plan-calibration`, registered read-only original and upstream lineage |
| Workload preparation | `build-workload`, then `offline-preflight` |
| Admission preparation | `prepare-bootstrap`, then `preflight` |
| Calibration capture | `run-campaign` using the exact frozen profile and selection |
| Closure and immutable calibration projection | `close-campaign`, `publish`, `reopen` for each calibration campaign |
| Scientific comparison | `evaluate-calibration` after all required calibration projections reopen |
| Owner N decision | Separate verified record, entered as `n_decision_sha256`; no executable phase is invented |
| Final projection at N=C | one `close-window`, then `publish`, `reopen`, `reopen` for the selected `FINAL` projection after evaluation and reviewed retention/reuse evidence |
| Final projection at N≠C | Shared `build-workload`/`offline-preflight`, then `prepare-bootstrap`/`preflight`/`run-direct-n` per segment and `close-campaign` per direct campaign, one `close-window`, and selected-final `publish`/`reopen`/`reopen` |

Use explicit `depends` arrays retaining the sequential order of the frozen
`s12b_integrated_plan.command_order` graph. Each campaign ID belongs to one
role only. A direct campaign cannot reuse a calibration campaign ID or its
preflight. Shared workloads use role `WORKLOAD` with no campaign ID. The one
final window closure uses role `WINDOW` with no campaign ID. Planning and
evaluation also have no campaign ID. Calibration and final observation
operations retain their individual campaign IDs. The selected final projection
uses role `FINAL` and has two mandatory reopening operations, plus an optional
third independent reopen. Calibration publications precede evaluation and the
single final window closure. No separate window closure is inserted for each
calibration publication. The ordering test checks the direct route against the
actual frozen graph function. The reuse route omits the inactive direct arm.

The registered planner requires C>5, T>C and T>10, with T at most 40.
The later N decision must select exactly one of 1, 3, 5 or C. The selected
`REUSE_C` branch allows no fresh final capture. `DIRECT_N` requires
its own full workload, preflight and observation. `UNSELECTED` cannot contain
final operations or a purported N decision. These metadata checks leave
scientific adequacy and retention to the existing runtime validators.

This preparer uses the [registered planner](STAGE12B_REGISTERED_PLAN_V1.md),
whose native admission remains a separately reviewed boundary. The existing
CLI cannot activate the controlled successor merely because its argv is
well formed. Use the reviewed accepted-catalogue adapter and its release
bindings when those become available. Do not remove the synthetic guard or
relabel a synthetic configuration as DEVELOPMENT.

## Current facts and later site inputs

The accepted owner record is pinned in the template. The scientific source
population is 35,000 DEVELOPMENT occurrences and 105,805 unique planned
requests. Reuse accepted 12A. The preparer forbids rebuilding the catalogue.
Source publication, input identity, the current runtime and native release,
resource monitor, public service capability, C/T decision, phase and exact
workload permissions, transfer and logging permission, and closure records
must be provided separately. The `site_requirements` hashes are explicit
placeholders for reviewed records. This script does not read or authenticate
those records. Restrict protected detail to the approved environment.

Every phase budgets application time, scheduler time, logical original reads,
generated bytes and creations. Reserve headroom between application and
scheduler limits, and include closure and independent reopening. Apply
[the current reservation and immutable-reader policy](STAGE12B_REGISTERED_PLAN_V1.md#current-offline-planning).
Budget at least 436,166,443,008 logical bytes for nine full catalogue reads
plus additional bytes for metadata and validation. Measure throughput, TEMP
and monitor coverage on site before claiming the phase fits.
No budget in this preparer issues compute or changes an existing ceiling.
Queue waiting and absolute authorization expiry remain separate constraints.

## Recovery

`state` and `receipt_sha256` are operator-declared metadata. Original receipts
must still be checked in the authorized environment. The checker never opens
a receipt or treats its presence as proof of completion.

- `PENDING` permits command preparation after all input metadata is provided.
- `COMPLETE` requires a receipt hash and recorded predecessor completion. Its
  command is withheld. Reopen the original output before reuse.
- `FAILED` preserves the failed attempt. Diagnose the precise boundary before
  preparing a separately bound replacement.
- `UNCERTAIN` requires reconciliation. Never repeat a capture after an unknown
  delivery. Commands for that operation and its descendants are withheld.

### Reopen captured originals before campaign completion

The existing resource opener now shares `s12_b2_phase_io.CaptureReader` with
`CampaignReader`. The capture reader can verify a sealed clean pause before
a campaign closure exists. It rereads the original predecessor chain, attempt
receipts, work ledger, sampling and operation report through the existing
recovery validator. It creates only the caller's fresh accounted verification
scratch. It neither sends requests nor grants continuation permission.

For an already authorized runtime consumer, construct `CaptureReader` with the
original segment, start, profile, plan, response rules and control adapters.
Call `reopen(scratch=..., authority=current_gate, works=original_work_factory)`.
The resource opener retains the runtime's original work factory and compares
the reopened operation report hash with its expected result. The terminal
`CampaignReader` uses the same receipt path but still requires full completion
and campaign closure before publication. This API adds no phase or live route;
all existing source, site, runtime and resource admission remains required.

`PAUSED_CLEAN` is eligible only for separately authorized same-window recovery.
An unsealed, unknown-delivery or failed capture cannot become a completed
operation through readback. Preserve it for reconciliation. The local tests
below exercise the original producer, clean pause and resume, publication and
reopen, as well as unknown delivery and changed originals. They also retain
both final N branch checks; synthetic success grants no real execution.

### Continue after the owner N decision

First verify the original calibration receipts and immutable outputs in the
authorized environment, including tail and paired campaigns and the evaluation.
Record those identities in the existing operator plan. The following local
command reads only the selected JSON file. Receipt authentication and original
evidence checks remain separate.

```sh
PYTHONPATH=src:scripts .venv/bin/python -B scripts/stage12b_operate.py continue \
  --plan "$work/completed-calibration.json" \
  --plan-sha256 "$reviewed_calibration_plan_sha256" \
  --evaluation-receipt-sha256 "$reviewed_evaluation_receipt_sha256" \
  --n "$owner_selected_N" --n-decision-sha256 "$owner_n_decision_sha256" \
  > "$work/selected-final-plan.json"
PYTHONPATH=src:scripts .venv/bin/python -B scripts/stage12b_operate.py check \
  --plan "$work/selected-final-plan.json" > "$work/selected-final-commands.json"
```

The caller supplies the reviewed exact file digest, evaluation receipt identity
and owner decision identity. Every calibration operation must be recorded
`COMPLETE`, with its receipt and input metadata filled. The evaluation receipt
argument must match the preserved evaluation step. These checks establish
metadata consistency. Authenticity, scientific adequacy and release authority
require separate verification.
The inventory still needs independent reconciliation with the sealed selection.

Continuation preserves the existing prefix, source revision, paths, budgets,
receipts, C/T and inventory. It appends the existing `REUSE_C` or `DIRECT_N`
layout according to the supplied N. All new steps start `PENDING` with unset
configuration/runtime hashes, phase authorization and budgets. Fill and review
those fresh bindings before preparing commands. An incomplete, failed or
uncertain prefix, a changed plan digest, a mismatched evaluation receipt or a
collision with existing output paths is refused. Repeating continuation on
an already selected branch is refused. Use its existing plan for later recovery.

For independent review use the following evidence at each restart point.
Preserve the exact configuration, grant, output and phase receipt together.

| Last operation | Verify before advancing |
| --- | --- |
| Planning | Independently reopen the accepted original and reproduce the selection, lineage and map-back. |
| Workload or preflight | Compare workload members, scope, profile, counts and segment identity with the original plan. |
| Bootstrap or capture | Reconcile the original admission, attempt ledger, sampling and response evidence. Escalate any ambiguous delivery without sending again. |
| Campaign or window closure | Check all required segments, the original ledger and the terminal disposition. Preserve incomplete outcomes. |
| Calibration publication or evaluation | Reopen the sealed projection and recompute [adequacy and the descriptive report](STAGE12B_CALIBRATION_REPORT.md) from originals. |
| Final publication and reopen | Verify the N decision, reuse or direct evidence, all source links and row statuses, then repeat the independent read-only reopen. |

### Independent local check

Run from the clean repository root in the [Mac test environment](../EXECUTION.md#running-the-tests).
These checks use invented inputs and exercise both final branches. The
command does not open a real catalogue or validate a Goethe receipt.

```sh
set -eu
umask 077
out=$(mktemp -d)
export PROJ_NETWORK=OFF PYTEST_DISABLE_PLUGIN_AUTOLOAD=1
for suite in stage12b_registered_branches stage12b_calibration_report \
  stage12b_native_plan stage12b_operate stage12b_operate_continuation \
  stage12b_capture_reopen stage12_b2_phase_io
do
  PYTHONPATH="src:scripts:tests:${PYTHONPATH:-}" .venv/bin/python -B -m pytest \
    -q -p no:cacheprovider --basetemp "$out/$suite" "tests/test_${suite}.py"
done
```

A successful calibration comparison cannot choose N or turn a calibration
projection into a final projection. A late reopen cannot repair an earlier
missed timed criterion. Do not rebuild accepted inputs or seal changed bytes
to repair a downstream failure.

For authorized cluster execution follow the complete
[Goethe batch procedure](../DEVELOPMENT_WORKFLOW.md#goethe-nhr-batch-jobs).
This preparer supports local review only. No cluster action is included.
