# Production readiness checklist

**21 December 2026 · Stage 12B · Next action when authorized · Step 2.1 (B01)**

The [owner's handover decision](../../HANDOVER.md#read-this-first--offline-work-closed)
closes offline preparation. Use this checklist as the single execution record.
Step 2.1 and [B01](PIPELINE_SPEED_CHECKLIST_EN.md#b--after-goethe-returns)
refer to the same site verification. Wait for Amir's explicit start instruction.

The goal is the shortest verified time to deliver all **141,048,582 rows
across 1,411 files**. Compare sustained valid responses per second and
verified output rows per hour. Treat 40 and 60 requests/s as test targets.
The service rate applies to the whole campaign, including retries and controls.

Check a box when its stated evidence exists. Add a link to the sanitized
record, date and revision, then update the next task above. Record a decision
to omit an optional trial. Each scientific stage needs its own review and
acceptance. This plan grants no execution, data access, spending or release
authority.

## Verified starting point

- [x] Production inventory and ingestion accepted for the full population.
  [Production Stage 2 onward remains open.](../DEVELOPMENT_PROGRESS.md)
- [x] DEVELOPMENT Stages 0–11 and [12A](../../HANDOVER.md#stage-checklist)
  accepted. Reuse job 1830962 and its catalogue of 105,805 planned requests
  for 35,000 source rows.
- [x] Local ticker and public coordinator [benchmark](../../reports/STAGE12_RATE_BENCHMARK.md)
  recorded. At target 60 with four slots and 50 ms artificial delay, the
  30-request trials gave a median 21.42 durable responses/s and 11.52/s
  including closure. One 120-request trial gave 15.25 and 9.37/s. The
  isolated clock reached 59.30 ticks/s. No live throughput was measured.

## 1. Measure and improve Stage 12B locally

- [x] **1.1 Establish the Stage 12B baseline.** Use invented inputs and a
  disabled network. Compare the [public control run](STAGE12_LOCAL.md#measure-the-stage-12-rate-limiter)
  with the [12B path](STAGE12_LOCAL.md#time-a-stage-12b-segment). Use a real monotonic clock for
  timing. Confirm which costs transfer between the two paths. The public
  probe checks the full work manifest at each start. The 12B start path uses
  a catalogue lookup and its own audit. Measure each separately.
  [Completed locally on 20 December 2026](../../reports/STAGE12B_RATE_BENCHMARK.md)
  from `4f07b57080947b0a0ce086adae318adf57ba25f5` plus the recorded local changes.
  At target 60/s the base profile delivered a median 4.36 durable responses/s
  over 120 requests and 3.55/s through sealed reopening.
- [x] **1.2 Locate the largest cost.** Start with 30 and 120 requests, then
  test the planned 1,200-request segment in a suitably bounded harness.
  Repeat matched trials with two and four slots, realistic invented
  response sizes, empty results and varied delays. Record admission,
  lookup, writer wait, validation, sealing, copying and reopening times,
  throughput, CPU, peak memory, bytes and file counts. Report medians and
  ranges. The existing public CLI is limited to 120 requests per trial.
  [Completed locally on 20 December 2026](../../reports/STAGE12B_HISTORY_AND_STORAGE.md)
  with code matching `bce20886872ea2752a39415c99a6fe8e42b89012`.
  The sampled segment verified 1,200 of 1,200 responses in 17 min 34 s.
  Capture delivered 3.737 durable observations/s and the whole run 1.139/s.
  History snapshots and physical storage reconciliation took 333 s and
  264 s respectively. These inclusive timings can overlap.
- [x] **1.3 Optimize and compare.** Test the most expensive operation first.
  Compare bounded batching, safe reuse of immutable metadata and overlap
  of independent work. Retain only measured improvements with identical
  scientific outputs, complete lineage, unchanged rate limits and durable
  receipts. Preserve fresh reads wherever the contract requires them.
  [First changes tested](../../reports/STAGE12B_HISTORY_AND_STORAGE.md#what-changed).
  The [admission comparison](../../reports/STAGE12B_HISTORY_AND_STORAGE.md#admission-and-history-follow-up)
  at `1596686` reduced median extra scans from 22 to 13 at 120 requests.
  Wall times overlapped at that size.
  [Completed locally on 20 December 2026](../../reports/STAGE12B_HISTORY_AND_STORAGE.md#full-segment-comparison)
  with code at `1596686944fd7ac77106422346d9fae8aa8870f9`. All 1,200
  sampled responses passed reopening. Extra physical scans fell from
  1,028 to 168. Elapsed time through readback fell from 17 min 34 s to
  14 min 27 s. Capture reached 5.307 durable observations/s and the
  full run 1.383/s. The base profile showed no reliable speedup.
  Sustained 40–60/s and live throughput remain unproven.
- [x] **1.4 Verify recovery and review.** Test 429/503, timeouts, backoff,
  interruption, uncertain delivery, corruption, restart and full reopening.
  Reconcile attempts, prevent accidental duplicate dispatch and check for
  bursts after delays. Record independent review and resolved findings.
  [Completed locally on 20 December 2026](../../reports/STAGE12B_HISTORY_AND_STORAGE.md#recovery-and-independent-review)
  at `1596686`. Independent checks confirmed retry accounting, spacing,
  both timing repairs and rejection of all 14 interrupted runs.
  Site and service qualification remain open.

## 2. Qualify the service and site

For the latest local preparation, use the [release inventory and permissions
checklist](PRE_GOETHE_HANDOFF.md#p05--prepare-a-source-review). The earlier
release record below applies to its stated revision only.

- [ ] **2.1 Prepare the release candidate.** Isolate reviewed changes from
  other work on main. Verify the exact pushed SHA, environment, site access,
  storage quota, clock, isolation and withdrawal controls. Register the
  accepted 12A catalogue read-only under the applicable permissions.
  [Candidate source verified on 20 December 2026](STAGE12B_RELEASE_CANDIDATE.md)
  at `1596686944fd7ac77106422346d9fae8aa8870f9` on GitHub. Both
  launchers and the 634-file native inventory were checked locally.
  The first export passed 335 of 375 tests. With the project environment
  linked and a local test-only UTC formatting change, all 375 passed
  along with seven clock checks. The pinned runtime was unchanged.
  [Extended offline checks](STAGE12B_RELEASE_CANDIDATE.md#additional-offline-qualification-checks)
  passed 404 tests with one historical fixture skipped. The GitHub
  files and local export agree on the diagnostic and recovery
  files and policy digests. Site access, runtime, capacity, clock,
  isolation, withdrawal and controlled read-only registration remain
  unverified. The announced maintenance window runs through 5 January
  2027. Verify availability and current grants before any site action.
- [ ] **2.2 Verify Goethe without service traffic.** Under separate grants,
  complete the [B and POST_B diagnostic](../stages/STAGE12B_NATIVE_BOUNDARY.md).
  Verify terminal accounting, outputs and independent reopening. Compare
  node-local and durable storage costs. Record queue time separately.
- [ ] **2.3 Qualify live public traffic.** Agree the window and exact public
  workload with the operator under the required approvals. Verify service
  identity, request sizes, transfer and logging scope, stop rules and
  evidence collection. Use the reviewed capability check, then 20 and 40
  with two connections only if each preceding check passes. The move to 40
  requires a passing block, full-slot p95 ≤ 50 ms and peak writer wait ≤ 25 ms.
- [ ] **2.4 Decide whether to test higher rates.** A proposed four-connection
  sequence is 40, optionally 50, then 60. Each requires a reviewed successor
  configuration, resource evidence and exact authorization. Compare response
  stability, sustained durable throughput, p95/p99, errors, retries and
  storage pressure. Select the fastest stable qualified profile and a
  fallback. Stop escalation when a gate fails.

## 3. Establish the workload and protect evaluation

- [ ] **3.1 Reserve independent evaluation groups before inspecting outcomes,
  labels or tuning.** Review the [joint proposal](../stages/STAGE13_14_EVALUATION_PROTOCOL.md)
  and preregister the [evaluation](DEVELOPMENT_FEASIBILITY.md),
  grouping, denominators, reviewer roles and uncertainty checks. Keep HOLDOUT
  sealed until separately authorized final evaluation.
  [Offline grouping rehearsal](STAGE12_WORKLOAD_REHEARSAL.md#31-protect-the-evaluation-groups)
  passed on invented data. Owner decisions, controlled linkage,
  prior exposure review and real reservation remain open.
- [ ] **3.2 Measure request sharing.** Use the frozen Stage 11 equivalence
  rules and retain every source link. Track source rows, eligible rows,
  hypotheses, unique requests and reuse across files separately. Estimate
  the production count again after its own Stage 11.
  [DEVELOPMENT aggregate reconciliation](STAGE12_WORKLOAD_REHEARSAL.md#32-account-for-shared-requests)
  bounds additional per-file requests at 0–66 per fixed policy pass.
  Exact cross-file counts still require an authorized catalogue read.
- [x] **3.3 Define the query comparison.** Specify how to measure the
  additional correct candidates contributed by each query family against
  independent labels in step 4.3. Keep the accepted catalogue intact.
  Any pruning needs a separate scientific amendment and impact review.
  [Comparison design completed locally on 20 December 2026](STAGE12_WORKLOAD_REHEARSAL.md#33-define-the-query-comparison).
  The six omission comparisons and primary baseline are specified.
  The rehearsal checks request accounting only. Approval and evaluation
  against independent labels remain open.

## 4. Complete DEVELOPMENT one stage at a time

- [ ] **4.1 Calibrate retrieval.** Freeze deployment, operations, full
  calibration depth C, deeper audit depth T and the tail subset. Confirm
  protected transfer, logging, compute, the exact workload and preflight.
  Run the [authorized calibration and audit](STAGE12B_OPERATOR.md).
- [ ] **4.2 Accept Stage 12.** Review stability and tail evidence before
  selecting N. If depth is insufficient, stop for a decision. Reuse C only
  when permitted. When N differs, retrieve the full direct-N workload.
  Verify raw responses, original ranks, full map-back, publication and
  independent reopening. Record owner acceptance.
- [ ] **4.3 Validate Stage 13.** Verify the real scoring input against the
  accepted projection. Report retrieval availability separately from
  ranking quality using blinded judgments. Complete the query comparison
  from step 3.3, document provisional weights and obtain the stage decision.
- [ ] **4.4 Validate Stage 14.** Apply [S14.2](../stages/stage14/README.md).
  Evaluate address identity, geographic resolution, abstention and point
  usability separately. Apply [D094](../DECISIONS.md#d094--geocode-the-supplied-address)
  throughout. Obtain the stage decision and complete separately authorized
  final evaluation before production release.

## 5. Size parallel processing on Goethe

- [ ] **5.1 Compare approved resource layouts.** Test partitioned Stages 2–5,
  global candidate sharing at 6, parallel 7–10, global request sharing at
  11 and partitioned 13–14. Verify equivalent outputs, original order and
  lineage. Keep one shared Stage 12 admission budget across all workers.
  [Offline layout plan and rehearsal](STAGE12_RUNTIME_SCENARIOS.md#compare-layouts-on-goethe)
  prepared on 20 December 2026. All 27 simulated completion orders
  preserved eight invented rows, 20 family links and seven distinct
  requests. No parallel runtime or site speedup has been measured.
- [ ] **5.2 Choose the layout.** Compare verified rows/hour, CPU-hours,
  memory, skew, spill, file counts, quota, restart cost and queue delay.
  Budget for retained failures, validation, copies, publication, independent
  reopening and headroom. Record observed and estimated costs separately.
  The [comparison criteria](STAGE12_RUNTIME_SCENARIOS.md#choose-a-layout-only-after-verification)
  define the proposed matched rounds. Selection awaits site evidence.

## 6. Run representative pilots after approval

The sizes below are proposals. Select immutable input scopes and acceptance
criteria before each pilot. Each expansion needs its own authority. The
earlier two-file cleaning pilot made zero geocoder calls.

The [offline pilot plan](STAGE12_PILOT_PLAN.md) covers scope, timing,
monitoring, recovery and expansion decisions for all three sizes. On
20 December 2026 a synthetic restart and independent reopen reconciled
600 invented rows and 283 distinct requests without repeat dispatch.
No production cohort has been selected or run.

- [ ] **6.1 About 100,000 rows.** Verify the complete path, row counts,
  scientific checks, storage and restart from a known checkpoint.
- [ ] **6.2 About 1 million rows.** Measure unique requests per source row,
  stable throughput, bytes per request, reuse, latency and resource cost.
- [ ] **6.3 About 5 million rows if justified.** Test sustained operation,
  skew, controlled recovery and end-to-end reopening. Compare predicted
  and actual elapsed time. Resolve material discrepancies before expansion.

## 7. Decide on production and verify delivery

The [production plan](PRODUCTION_EXECUTION_PLAN.md) records the approval
checks, stage order, monitoring, recovery and delivery verification.
On 20 December 2026 a rehearsal used 2,833 invented ranges across 1,411
file summaries representing 141,048,582 rows. It caught an equal-total
overlap, a substituted copy and a missing file. No real rows were
processed. The following three decisions and actions remain open.

- [ ] **7.1 Approve the production plan.** Use measured rates and the latest
  request count to forecast retrieval time. Add non-overlapping processing,
  retries, validation, copying, sealing, reopening and headroom. Show queue
  time separately. Record the owner's decision, exact grants and run limits.
  [Ideal scenarios and a conditional budget calculator](STAGE12_RUNTIME_SCENARIOS.md)
  are available. The actual request count, measured sustainable rate,
  additional costs, queue time and production decision remain open.
- [ ] **7.2 Execute in approved stages.** Resume from accepted production
  Stage 1. Reconcile all 1,411 files and 141,048,582 rows. Refresh the
  forecast at Stage 11 and confirm the exact retrieval workload before
  dispatch. Follow the [batch workflow](../DEVELOPMENT_WORKFLOW.md#goethe-nhr-batch-jobs).
- [ ] **7.3 Verify the final delivery.** Reconcile each source occurrence
  and distinguish no query, zero results, failed, uncertain and pending
  outcomes. Verify terminal jobs, immutable publication and independent
  reopening. Record scientific acceptance and separate release approval.
  A reduced colleague release requires Amir's explicit decision.
