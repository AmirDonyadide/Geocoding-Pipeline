# Before Goethe returns

**Next action when authorized** · Confirm site and release conditions in
[step 2.1](PRODUCTION_READINESS_CHECKLIST.md#2-qualify-the-service-and-site).
No job is scheduled by this checklist. Keep the 12A catalogue accepted and
HOLDOUT sealed. The [operator checklist](PRODUCTION_READINESS_CHECKLIST.md)
remains the single execution sequence.

## The six local deliverables

| Preparation | Use it to | Decision still open |
|---|---|---|
| P01 · [Evaluation worksheet](EVALUATION_READINESS.md) | Compare reserve designs, define denominators and rehearse sample planning | Approve the study and reserve eligible groups **before** outcomes or tuning |
| P02 · [Reference register](GEOGRAPHIC_EVIDENCE.md) | Record sources, rights, common ancestry and geographic controls | Verify actual coverage, independent address evidence and positional uncertainty |
| P03 · [Reviewer guide](REVIEWER_GUIDE.md) | Rehearse independent judgments, disagreements and adjudication | Assign authorized reviewers and obtain real independent labels |
| P04 · [Execution differences](#p04--what-the-demonstrations-leave-open) | Check what the synthetic adapters exercise and refuse | Qualify the applicable real adapters and verify each stage independently |
| P05 · [Release preparation](#p05--prepare-a-source-review) | Reproduce the proposed native inventory and reconcile permissions | Site qualification, enrollment, allocation and workload decisions |
| P06 · [Colleague guide and dictionary](../DELIVERY_DICTIONARY.md) | Verify a sample publication and interpret each relation | Approve the real release population, recipients, fields and transfer |

## F01–F05 offline integration

These checks extend the existing P and M rehearsals on fictional inputs.
They leave the accepted 12A catalogue, thresholds and execution permissions intact.

| Check | Local evidence | First unresolved dependency |
|---|---|---|
| F01 · [Capture recovery](STAGE12B_OPERATOR.md#reopen-captured-originals-before-campaign-completion) | Reopen a sealed pause and its earlier receipts. Resume the eligible work once. Verify both final retrieval routes. | Qualify the native consumer, deployment and storage on site. The registered planning prefix cannot dispatch. |
| F02 · [Trace and delivery](../stages/STAGE13_CONTROLLED_INPUT.md#offline-f02-integration-checks) | Reject orphan evidence and reconcile the ordered external roster to every decision on both final branches. | Authorized real adapters, original evidence and full-scale readback. |
| F03 · [Fixed release frame](EVALUATION_READINESS.md#fixed-release-frame) | Reproduce exact lower counts, including unsampled strata and unresolved judgments. | Adopt a design before outcomes, then obtain independent labels and position controls. |
| F04 · [Production Stage 2](PRODUCTION_EXECUTION_PLAN.md#stage-2-local-preparation-and-remaining-site-gates) | Compare all input fields and derived counts. Recover correctly on both sides of publication. | Verify actual Stage 1 bindings, capacity, timing, publication and independent reopening on Goethe. |
| F05 · [Operator rehearsal](OPERATOR_REHEARSAL.md) and [inventory](#p05--prepare-a-source-review) | Check the candidate in a clean checkout and replay the per-file examples. | Review the exact release and apply the existing site, scientific and recipient decisions. |

Use the [Mac test environment](../EXECUTION.md#running-the-tests) and a private
temporary directory. Run each module in its own process. The two registered
tests run the real software on synthetic inputs, including both final branches.

```sh
set -eu
umask 077
export PROJ_NETWORK=OFF PYTEST_DISABLE_PLUGIN_AUTOLOAD=1
export PROJ_DATA="${V01_GEO_ENV:?}/share/proj"
export PYTHONPATH="src:scripts:tests:${V01_ENV:?}/lib/python3.14/site-packages:$V01_GEO_ENV/lib/python3.14/site-packages"
for suite in stage12b_capture_reopen stage12b_registered_branches stage13_trace_join \
  stage13_registered stage14_handoff stage14_registered_evidence evaluation_readiness \
  stage02_production_preparation production_delivery_rehearsal offline_scope_boundaries
do
  .venv/bin/python -B -m pytest -q -p no:cacheprovider "tests/test_${suite}.py"
done
```

Local reference for this review at `cb1e8aef6d1899c6fb8aaed0c269f5c562d4bb07`
is the [batch procedure](../DEVELOPMENT_WORKFLOW.md#goethe-nhr-batch-jobs).
No cluster action is in scope.

## P04 · What the demonstrations leave open

| Boundary | What the local evidence establishes | Before relying on real results |
|---|---|---|
| 12A → 12B | Job 1830962 accepted 35,000 DEVELOPMENT occurrences and 105,805 planned requests. The [integrated planner](STAGE12B_REGISTERED_PLAN_V1.md) exercises the planning prefix. | Bind the published read-only file and independent completion and owner records. Verify full original identity, source lineage, map-back, TEMP and monitor coverage. The offline prefix stops at planning. |
| Retrieval and history | Invented responses exercise sealed capture, repeat comparisons, both final N paths and interrupted delivery. Fixture C, T and N apply only to the fixture. | Qualify service behaviour, collect real calibration, repeats and deeper-tail evidence under the approved policies. Obtain the operational N decision. Reuse only eligible evidence when N equals C. Otherwise complete direct N. Reopen the final publication and reconcile every request and source link before acceptance. |
| 12 → 13 | [Metadata and external pins](../stages/STAGE13_CONTROLLED_INPUT.md) can be checked without decoding rows. The synthetic scorer replays originals. | The registered scorer and original trace join still refuse DEVELOPMENT. A reviewed real reader must bind the accepted final projection, reopen authoritative inputs and preserve the original ranks, representations and Stage 6–11 evidence. A valid metadata digest alone cannot activate it. |
| 13 → 14 | The [registered score replay](../stages/STAGE13_REGISTERED_SCORES.md) checks occurrence, score and candidate totals. The separate small geographic fixture has limits of 100 sources and eight requests in FinalInput.verify. | The B2 packet adapters and registered feed require synthetic scope. Qualify real input, control and identity evidence, full-stream resource fit, precision and abstention separately. Keep address relevance distinct from positional error. |
| Publication | The [per-file demonstration](PER_FILE_DELIVERY.md) generates four files of up to 2,500 rows each. It exercises duplicate files and one decision per occurrence. Its simulated parser and transport cannot establish real response or label quality. | Prove complete keys in both directions. The registered trace reader assumes unique stable IDs. Handle any real repeated file content by full occurrence without deleting a copy. Review the real occurrence adapter before use. Verify global sharing, all file manifests, the sealed copy and independent readback. |
| Production | The [two-file pilot](../V0_1_COLLEAGUE_HANDOFF.md) produced 148,582 cleaned rows and no service requests. The 1,411-file rehearsal checks synthetic summaries. | Production coverage remains at Stages 0–1. Review and verify Stage 2 separately, then the Stage 3 launcher under [D018](../DECISIONS.md#d018--production-stage-3-requires-a-separate-launcher-review). Follow the [production sequence](PRODUCTION_EXECUTION_PLAN.md#72-proceed-one-accepted-stage-at-a-time) with separate pilot and full-population approvals. |

The [negative checks](../../tests/test_offline_scope_boundaries.py) exercise
direct scoring, reviewer address access, original trace attachment and both
Stage 14 bridges on invented metadata. They check rejection before iteration
or scratch creation. A future real consumer needs its own review. Do not
relabel a fixture, remove a site check or raise a fixture limit to enable it.

**Measure the expensive path first.** For planning, budget the
[nine full catalogue reads](STAGE12B_OPERATOR.md#current-facts-and-later-site-inputs)
at 436,166,443,008 logical bytes plus other validation. Count only evidenced
immutable-reader savings. For capture, compare admission, storage scans and
history verification on target storage. Include sealing, copying and independent
readback, without adding overlapping timers. Report queue delay separately.
The [Mac measurements](MAC_OFFLINE_READINESS.md#what-the-timing-includes)
cannot establish a service rate. The 40–60 requests/s target remains unproven.

## P05 · Prepare a source review

Use the reviewed, clean checkout and its full Git commit. The following
local commands read committed Git objects, disable lazy fetching and write
a private JSON report. No launcher runs. The report lists each selected
path, length and SHA-256, including the two launchers and seven recovery
consumers. Its outer digest also binds the revision and tree. The native
inventory digest covers only the sorted source rows. An unchanged inventory
does not transfer an earlier release decision to a later revision.

```bash
set -eu
umask 077
test -z "$(git status --porcelain)"
revision=$(git rev-parse HEAD)
review=$(mktemp -d "${TMPDIR:-/tmp}/safe-review.XXXXXXXX")
.venv/bin/python -IB scripts/stage12b_release_inventory.py \
  --revision "$revision" > "$review/sources.json"
shasum -a 256 "$review/sources.json"
printf 'Keep the digest separately from %s\n' "$review/sources.json"
```

On an independent read, take the expected full commit and report digest
from the saved review. Use the same clean checkout and compare the native
digest, count and bytes against the original
[clean export check](STAGE12B_RELEASE_CANDIDATE.md) at the **selected**
revision. Its historical example is pinned to an earlier revision.

```bash
.venv/bin/python -IB scripts/stage12b_release_inventory.py \
  --revision "${REVIEWED_COMMIT:?}" --expect-sha256 "${REVIEW_SHA256:?}" >/dev/null
```

Keep these reports outside the repository. They are review aids. The
checkout on Goethe must come through Git at the exact reviewed, pushed SHA.
Never send a Mac environment, working tree or local tooling state to a worker.

## Which evidence can be reused?

| Evidence or permission | Current scope | Remaining check or decision |
|---|---|---|
| [12A acceptance](../../HANDOVER.md#stage-checklist) | Accepted DEVELOPMENT catalogue only | Verify original registration, consumer scope, executable, runtime and supervised resource bindings at use |
| [B and POST_B](../stages/STAGE12B_NATIVE_BOUNDARY.md) | Synthetic qualification only. No current issuance established here. | Site operator verifies account, storage, transfer, clock, isolation and custody. Release owner and reviewer verify exact deployment, trusted current record, withdrawal and expiry. Verify B before binding POST_B. |
| Allocation | B requests 2 CPUs and 6 GiB with 8,400 scheduler and 8,160 application seconds. POST_B requests 2 CPUs and 4 GiB with 1,800 and 900 seconds respectively. | Authorize separately from access and dispatch. Confirm queue terms against the applicable release. Measure native capacity and terminal accounting. Neither budget guarantees completion. |
| Pelias | Historical public observations only | Qualify the approved public workload and operating profile first. Recheck global concurrency, endpoint, transfer and logging scope, service window and stop conditions before each applicable phase. |
| Protected DEVELOPMENT | No current workload authority established by this package | Check source use, deployment and operational freeze, C/T and tail decisions, exact workload, dispatch permission, counters, expiry and postflight closure. Preserve uncertain delivery without redispatch. |
| Labels, HOLDOUT and production | No additional access or release granted | Verify reference rights and review scope. Keep HOLDOUT for separately authorized final evaluation after freeze. Decide production, any transfer and recipient access separately. |

Keep a controlled reference for each applicable record, with its issuer,
scope, validity, revision or workload binding and current withdrawal check.
Mark missing evidence as unknown. Do not manufacture grants from this table
or assume earlier approvals have expired without checking their scope.

This local handoff references the
[batch procedure](../DEVELOPMENT_WORKFLOW.md#goethe-nhr-batch-jobs) at
`2141712e5fa5e9e542de14ac08e8f0629deb3696`. No cluster action is in scope.
