# Full production execution and delivery plan

**20 December 2026 · [Readiness steps 7.1–7.3](PRODUCTION_READINESS_CHECKLIST.md#7-decide-on-production-and-verify-delivery) · HOLD**

[Production Stages 0 and 1](../DECISIONS.md#d013--production-uses-all-1411-files)
are accepted for `production_population_1411_v1`, covering **1,411 files
and 141,048,582 original rows**. Resume from the immutable Stage 1 bundle.
Production Stage 2 has not started. The next site task is [step 2.1](PRODUCTION_READINESS_CHECKLIST.md#2-qualify-the-service-and-site).
No job, source read, service traffic, transfer, cost or release is approved here.

## 7.1 Record the decision before starting

Use a separate controlled decision record for each scope. Mark missing,
expired or conflicting evidence as **HOLD**. Reference the underlying evidence
and record reviewer, date, limits and expiry. Keep secret values out of the record.

| Check | Evidence to bind | Current basis |
|---|---|---|
| Population | Stage 1 acceptance, ordered manifest, hashes, per-file logical counts, identity contract and independent readback | Population accepted. Verify the actual pins in the authorized environment. |
| Scientific basis | Accepted DEVELOPMENT decisions through retrieval, scoring and final matching, exact N, approved projection, blinded evaluation and final evaluation protocol | [12A accepted](../DEVELOPMENT_PROGRESS.md#acceptance-by-stage). Later scientific acceptance remains open. HOLDOUT stays sealed until separately authorized final evaluation. |
| Capacity | [Qualified layout and global service profile](STAGE12_RUNTIME_SCENARIOS.md#compare-layouts-on-goethe), fallback, [pilot reviews](STAGE12_PILOT_PLAN.md), storage and recovery margins, headroom and forecast error | No sustained live rate or production budget established. Record the decision on the optional 5 million row trial. |
| Execution | Exact pushed SHA, clean checkout, reviewed stage launcher, runtime, predecessor, resources, output location, validation procedure and recovery plan | [Production Stage 2 needs separate review](../DEVELOPMENT_WORKFLOW.md#production-separation). |
| Permissions | Applicable input rights, allocation, cost, storage, transfer, logging, service window and stop authority, each checked separately | Verify at each boundary. Never carry a pilot grant into production. |
| Decision | Owner, approved stage and scope, unresolved items, evidence references, decision time and next review | No production launch decision. A future release needs its own recipient, purpose, permitted fields and channel. |

**Keep pilot and full-population approvals separate.** A bounded pilot cannot
supply production Stage 2 acceptance. If a pilot would need the production
Stage 3 launcher before that acceptance, hold that part of the pilot for an
owner decision on sequencing. Do not treat a pilot target as permission to
run earlier production stages.

**Forecast twice.** Use observed pilot requests per original row for the first
estimate. After production Stage 11 replace the estimate with its exact globally
distinct count for the selected policy. Reconcile all links before seeking the
exact service allowance. Never multiply a global rate by workers or discount
sharing twice.

For each separately bound pass, divide first attempts plus retries and controls
by sustained global attempts per capture second, including stalls. Use the
[budget calculator](STAGE12_RUNTIME_SCENARIOS.md#calculate-a-conditional-budget)
to add non-overlapping processing, validation, copying, publication, independent
reopening and recovery. Apply headroom once. Report queue delay separately
and keep elapsed time unknown if waits are unknown. Record actual costs apart
from forecasts. The [20/40/60 scenarios](STAGE12_RUNTIME_SCENARIOS.md#one-production-pass-at-ideal-pacing)
are ideal pacing calculations. The production request count and ETA remain open.

## 7.2 Proceed one accepted stage at a time

Each row groups responsibilities for planning. Stop at each individual stage
for terminal accounting, output verification, independent review and the
applicable owner decision. No row constitutes a batch submission.

| Stage | Work and evidence before advancing |
|---|---|
| 1 → 2 | Reopen the accepted Stage 1 original. Verify every file and logical occurrence. Preserve all 22 incoming fields exactly. Check the four derived presence and count fields against their source lines. |
| 3 | After production Stage 2 acceptance, review a materialization-only launcher under [D018](../DECISIONS.md#d018--production-stage-3-requires-a-separate-launcher-review). Preserve raw fields and ordered cleaning evidence. The DEVELOPMENT comparison launcher cannot be used unchanged. |
| 4–6 | Verify lowercase and reconstruction separately for standard and native forms, including Unicode and postal strings. Reconcile global exact candidate sharing to all original occurrences. |
| 7–9 | Preserve parser outcomes and lossless evidence. Reconcile reference coverage, contradictions and missing evidence separately. Verify stage-specific publication and filesystem assumptions. |
| 10–11 | Reconstruct hypotheses and all representation links. Share only identical search meaning across files. Count eligible and no-query rows, hypotheses and distinct requests separately. Update costs and recheck capacity. |
| 12 | Bind the production catalogue to its own Stage 11 output. Verify the deployment, accepted N, workload members, endpoint policies, attempt limits and preflight before dispatch. Preserve raw responses, attempts, original ranks, provenance and complete map-back. The accepted DEVELOPMENT catalogue cannot supply production requests. |
| 13 | Reopen the accepted retrieval projection. Verify every candidate and representation link, scoring policy, deterministic ranks, original ranks and cross-query agreement. Report retrieval availability separately from ranking against independent labels. |
| 14 | Apply the accepted address-only policy when available. Reconcile decisions, supported scopes, evidence, uncertainty and point eligibility. Keep abstentions. Company metadata cannot change any geographic decision. |

Use the [execution guard](../EXECUTION.md#required-execution-markers) before
input access on Goethe compute nodes. Follow the [batch procedure](../DEVELOPMENT_WORKFLOW.md#goethe-nhr-batch-jobs).
For each reviewed and authorized job submit once without waiting. Retain the
job ID, verified state, exact Git SHA, expected output and next verification
step. Keep protected paths private. For a pending or running job, preserve
the receipt and stop when only waiting remains. Reconcile uncertain submission
before considering replacement. A terminal success requires final state,
exit code and independently checked outputs.

### Record each checkpoint

Use this template in the approved environment. The entries below show
what is known before any launch. Replace values only from verified evidence.

| Record | Current entry | Complete from |
|---|---|---|
| Population | `production_population_1411_v1` | Ordered source manifest pin and acceptance receipt |
| Stage, run identity and approval | Stage 2 pending review | Scope, reviewer, decision, grant references and expiry |
| Code, predecessor, scheduler and destination | Unassigned | Pushed SHA, runtime and input pins, job ID, state, exit code, output pin and next check |
| Limits and progress | Unknown | Window, global cap, spent by type, reserve, remaining work, durable responses, completed files and independently verified rows |
| Resources and forecast | Unknown | Queue, execution, storage and inode margins, recovery cost, headroom and revised completion range |
| Closure | Open | Exceptions, reconciliation, immutable publication, independent reopen, scientific decision and separate release decision |

### Measure progress and stop safely

Use approved in-job telemetry at the frozen intervals and checkpoint boundaries.
Keep one global attempt budget across all jobs and partitions. Normal
concurrency is [2–4 total](../PRIVACY_AND_SECURITY.md#credentials-and-safe-pelias)
and the approved profile can be narrower. Do not schedule polling from this plan.

| Signal | Compare with the approved envelope | Action when outside it |
|---|---|---|
| Service | Attempts/s including controls and retries, durable valid responses/s, concurrency, p95/p99 slot time, writer wait, backlog, backoff, errors and remaining allowance | Stop admission on a hard limit, lost monitoring, changed deployment or withdrawn permission. Apply only the reviewed fallback and retry policy. |
| Resources | Peak RSS, spill, bytes and inodes free, retained failures, copy and seal space, wall time remaining and recovery reserve | Hold new work before a partition can exhaust the applicable margin. Preserve checkpoints. |
| Integrity | Input pins, per-file order, map-back, unaccounted attempts, failed, uncertain and pending requests | Stop the affected path, preserve original evidence and reconcile. An uncertain delivery must never be resent. |
| Delivery | Verified rows/hour through reopening, slowest partition, retained bytes per confirmed request, forecast error and queue waits | Reforecast remaining work. Resolve unexplained deviations before expansion. Never count unverified output as completed. |

At a drained checkpoint for one policy, reconcile distinct requests as
confirmed with candidates + confirmed empty + failed + uncertain + never
started. Count retries and controls only in the attempt ledger. If requests
are still in flight, keep that count separate and defer this calculation.
After reconciliation, subtract spent attempts, never-started requests and
reserved future retries and controls from the global cap. A negative margin
blocks the plan. A nonnegative margin alone grants no permission.

For a known interruption, recheck code, input, policy, output, ledger pins
and current authority before reusing a verified checkpoint. If only readback
failed, verify the same immutable output again. Preserve corrupt or incomplete
runs. Any authorized replacement needs a new identity and a documented reason.
See [recovery rules](STAGE12B_OPERATOR.md#recovery).

## 7.3 Verify the complete delivery

- [ ] Independently compare all 1,411 source files and 141,048,582 ordered
  logical records to the accepted original. Require a bijection on source
  file, logical record number and `stable_source_row_id_v1`. Recompute the
  stable ID and compare original values, IDs and lineage. Equal-content
  files can share stable IDs. Retain both occurrences.
- [ ] Check each file's complete ordered range, all part hashes and row
  counts, with exactly one decision per occurrence. Independently compare
  the actual keys in both directions. Totals and part endpoints cannot
  detect all within-part substitutions.
- [ ] Rebuild the request and candidate links from the original evidence.
  Reconcile every execution and original rank in its bound projection.
  Separate no-query rows, successful empty responses, failures, uncertain
  deliveries and pending work. One empty request can affect multiple rows.
- [ ] Reconcile `ACCEPTED`, `ABSTAINED`, `NO_QUERY` and `EMPTY` by file and
  overall. Preserve `FAILED` and `INCOMPLETE` as diagnostics that block full
  delivery. Check the [decision contract](../stages/stage14/STAGE14_OUTPUT_CONTRACT.md)
  and [D094](../DECISIONS.md#d094--geocode-the-supplied-address). Release
  coordinates only for qualified points with uncertainty. Report address
  matches and point usability separately with their denominators.
- [ ] Verify [controlled permissions](../PRIVACY_AND_SECURITY.md#permissions)
  (directories `0700`, files `0600`), stage-specific atomic publication,
  immutable manifest and required seals. Reopen independently from trusted
  pins, including the final copy where authorized. Reconcile again after
  copying. Preserve the verification receipt and terminal accounting.
- [ ] Record scientific acceptance, approved access scope, permitted outputs
  and explicit release decision separately. A reduced colleague release
  needs Amir's explicit decision. Keep protected material under
  [controlled access](../PRIVACY_AND_SECURITY.md#reporting-boundary).

## Stage 2 local preparation and remaining site gates

The F04 review at `cb1e8aef6d1899c6fb8aaed0c269f5c562d4bb07` checked
[launcher](../../cluster/goethe_nhr/stage02_harmonization.sbatch) arguments
against the [guarded CLI](../../src/safe_geocoding_pipeline/preprocessing/stage02_cli.py).
The local check left the launcher, guard and frozen transformation unchanged.
No cluster action or production approval is in scope. Use the
[batch procedure](../DEVELOPMENT_WORKFLOW.md#goethe-nhr-batch-jobs) for later work.

1. **Verify the input independently.** Reopen the production originals, adoption,
   manifest and success record against the
   [accepted Stage 1 pins](../stages/STAGE01_LOSSLESS_INGESTION.md#production-status).
   Verify the ordered `stage02_input_binding_v1` with `input_kind=STAGE01`,
   upstream contract and logical identity, population, schema fingerprint, exact
   totals and each shard's relative path, byte count and hash. Pin it separately.
   The CLI checks supplied bindings. It cannot certify that an arbitrary valid
   binding belongs to the accepted production population.
2. **Check fit before launch.** The current request is one task, two CPUs,
   `--mem=16G` and four hours on `general1`. The 4,096-row batch default does
   not bound decoded bytes. Measure peak memory and I/O for hashing, materializing,
   comparing and reopening. Include inode and byte capacity for temporary and
   retained attempts. Queue delay and full-scale runtime remain unknown.
3. **Check identity and order.** Preserve all 22 input fields. Recompute the
   four structural flags and counts using exact nonempty strings, including
   whitespace. Verify stable IDs and contiguous logical ordinals per source.
   Provider IDs may repeat. Duplicate file hashes across paths conflict with
   this frozen upstream contract. Preserve both originals and stop for review.
4. **Recover at bundle level.** Stage 2 verifies the temporary bundle before
   rename. It has no partial-shard resume. The legacy terminal value
   `STAGE_2_IMPLEMENTED_AWAITING_DEVELOPMENT_VALIDATION` is a serialization
   token. Acceptance requires its own record.

| Interruption | Recovery under current authority for the operation |
|---|---|
| During shard work or before rename | Preserve the temporary attempt, including any success marker. After diagnosis use a fresh output identity for a complete rebuild. |
| After rename, before acknowledgement | Preserve and independently reopen the same published directory against its external pin. Avoid rematerialization. |
| Missing binding, corruption or incomplete evidence | Hold downstream work, preserve the attempt and identify the first failed check before considering replacement. |

The [Stage 2 rehearsal](../../tests/test_stage02_production_preparation.py)
uses eight synthetic rows in two files across three Parquet shards. It verifies
all input fields and derived counts, unchanged originals, fresh rebuild
equivalence, rejection of a wrong pin, and CLI refusal without cluster markers.
It injects exceptions after the first shard and on both sides of rename.
Power loss, concurrent writers, PanFS durability and real resource fit remain
site checks. Stage 3 launcher review follows production Stage 2 acceptance
under [D018](../DECISIONS.md#d018--production-stage-3-requires-a-separate-launcher-review).

## Local rehearsal

From the checkout root, run the fixed [synthetic rehearsal](../../scripts/production_delivery_rehearsal.py).

```bash
PROJ_NETWORK=OFF .venv/bin/python -B scripts/production_delivery_rehearsal.py
```

The example represents the production totals with **2,833 invented ranges**
across **1,411 invented files**. It allocates no source rows. It rejects a
substituted equal-content copy, an overlap with unchanged total and a missing
file. In the example window, 810 attempts spent plus 200 never started and
15 reserved extras leave five attempts under a cap of 1,030. Reducing the cap
to 1,024 leaves a deficit of one. A missing retry or uncertain delivery
withholds the margin.

The restart drill commits the first 705 summaries in a private temporary SQLite
database, writes file 706 and closes without committing that file. It checks
the entire committed prefix against the independent fixture plan before adding
the remaining 706 files. A separate read-only connection checks integrity,
order, exact payloads and the full summary digest. The database is disposable.
The result covers transaction rollback and replay of invented summaries.
It cannot establish storage durability after a power outage or actual row
coverage. Use the [operator rehearsal](OPERATOR_REHEARSAL.md) for interruption
and replay of the small synthetic publications themselves.

The [delivery tests](../../tests/test_production_delivery_rehearsal.py) check
the restart before and after the two copies and the empty file. They also
syntax-check the [Stage 2 launcher](../../cluster/goethe_nhr/stage02_harmonization.sbatch)
and verify its literal argument wiring against the actual Python parser.
No shell commands from the launcher run. Before any authorized site run,
review the exact detached revision, Stage 1 root, original input binding and
digest, fresh output directory, resource request and independent readback.
Keep the [Stage 3 review](../DECISIONS.md#d018--production-stage-3-requires-a-separate-launcher-review)
after production Stage 2 acceptance.

The [independent reconciliation tests](../../tests/test_operational_reconciliation.py)
exercise actual synthetic relations. Run each module in its own
[process](../EXECUTION.md#running-the-tests). Real release remains on hold.

For the actual Stage 2 publication/recovery rehearsal, run the dedicated fixture
tests separately from the reused M06 launcher and summary checks:

```bash
PROJ_NETWORK=OFF PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 .venv/bin/python -B -m pytest -q -p no:cacheprovider tests/test_stage02_production_preparation.py
PROJ_NETWORK=OFF PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 .venv/bin/python -B -m pytest -q -p no:cacheprovider tests/test_production_delivery_rehearsal.py
```
