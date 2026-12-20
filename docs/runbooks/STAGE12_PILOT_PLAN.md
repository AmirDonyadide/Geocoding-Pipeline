# Representative production pilots

**20 December 2026 · [Readiness steps 6.1–6.3](PRODUCTION_READINESS_CHECKLIST.md#6-run-representative-pilots-after-approval) · Offline proposal**

No files have been selected and no pilot is authorized. The earlier
[v0.1 pilot](../V0_1_OFFLINE_PILOT.md) verified 148,582 rows with zero
geocoder calls. It cannot answer these end-to-end questions.

## Decisions for each size

| Step and approximate original rows | Question | Evidence required in addition to the common checks below | Decision for the owner |
|---|---|---|---|
| 6.1 · 100,000 | Can every occurrence be recovered and verified through final output? | Reconcile every file, row, request, original rank and final outcome. Independently reopen the sealed delivery. Demonstrate a known checkpoint restart on an approved replay with zero repeat calls. Measure the peak and retained storage. | Resolve any discrepancy first. If complete, review the scope and budget for 6.2. |
| 6.2 · 1 million | Is the measured throughput sustainable within the approved limits? | Compare the frozen 6.1 forecast with actual requests per original row, sharing, attempts, durable responses, verified rows/hour, storage and recovery time. Report variation by interval and partition, including the slowest. | Decide whether the evidence supports production planning or a specific remaining uncertainty warrants 6.3. |
| 6.3 · 5 million, optional | Does a longer run change the decision? | Name the uncertainty in advance, such as sustained writer backlog, skew, storage growth or recovery time. Compare early and late intervals, repeat the controlled recovery check and independently reopen all output. Test the 6.2 forecast. | Record the answer and revised budget, or why this trial was omitted. Unexplained deviations block expansion. |

Each size is a separate proposal. A failed smaller trial needs diagnosis.
Increasing the sample cannot resolve missing evidence or grant permission.
A successful review can lead to a separate [production decision](PRODUCTION_READINESS_CHECKLIST.md#7-decide-on-production-and-verify-delivery).

## Freeze the scope before selection

1. Confirm the applicable DEVELOPMENT decisions for Stages 12–14, including
   operational N, the retrieval profile and the scientific criteria. Verify
   the reviewed production path from accepted Stage 1 through all subsequent
   stages, the selected [layout](STAGE12_RUNTIME_SCENARIOS.md#compare-layouts-on-goethe),
   exact pushed revision, environment, site and recovery procedures.
2. Obtain distinct authority for the exact input scope, compute and cost,
   storage, transfers, logging and service workload. Keep any selection or
   preflight inside its own approved scope. Verify isolation of
   [evaluation groups](STAGE12_WORKLOAD_REHEARSAL.md#31-protect-the-evaluation-groups)
   from approved eligibility records. If unknown, stop without opening HOLDOUT.
3. Propose disjoint cohorts of complete eligible files from the pinned Stage 1
   manifest. Before viewing outcomes, specify strata, allocations, deterministic
   ordering, seed, tie breaks and a size tolerance using permitted aggregates.
   Check representation by file size, country, native script, missing components
   and expected skew. Record any coverage gaps. If whole files cannot fit the
   approved bounds, return for a scope decision. Never truncate a file.
4. Bind the exact ordered file list, hashes, logical counts and exclusion
   decisions in controlled storage. Preserve repeated occurrences, original
   values, IDs, file order, record numbers and `stable_source_row_id_v1`.
   At Stage 11 reconcile the actual shared request inventory and every link.
   Confirm the exact workload and preflight before dispatch. A row target
   supplies no request allowance.
5. Freeze exposure, stop limits, sampling intervals, resource margins,
   forecast tolerances, scientific criteria and the recovery test before
   results are seen. Follow the [batch workflow](../DEVELOPMENT_WORKFLOW.md#goethe-nhr-batch-jobs).
   No step here enables a launch or selects a service rate.

## Retrieval time at ideal pacing

One pass at a fixed policy and depth, in hours:minutes:seconds rounded up.
The [DEVELOPMENT ratio](STAGE12_RUNTIME_SCENARIOS.md#one-production-pass-at-ideal-pacing)
is 105,805 distinct requests / 35,000 original rows = 3.023.
It already includes sharing and no-query rows. The two examples do not bound
the real workload.

| Step | Rows | Assumption | Requests | 20/s | 40/s | 60/s |
|---|---:|---|---:|---:|---:|---:|
| 6.1 | 100,000 | One per row | 100,000 | 1:23:20 | 0:41:40 | 0:27:47 |
| 6.1 | 100,000 | DEVELOPMENT ratio | 302,300 | 4:11:55 | 2:05:58 | 1:23:59 |
| 6.2 | 1,000,000 | One per row | 1,000,000 | 13:53:20 | 6:56:40 | 4:37:47 |
| 6.2 | 1,000,000 | DEVELOPMENT ratio | 3,023,000 | 41:59:10 | 20:59:35 | 13:59:44 |
| 6.3 | 5,000,000 | One per row | 5,000,000 | 69:26:40 | 34:43:20 | 23:08:54 |
| 6.3 | 5,000,000 | DEVELOPMENT ratio | 15,115,000 | 209:55:50 | 104:57:55 | 69:58:37 |

These are global pacing scenarios. At 40/s the million-row example takes
about 21 hours for capture alone at the DEVELOPMENT ratio. Live rates
remain unverified. Apply the [separate rate qualification](STAGE12_RUNTIME_SCENARIOS.md#separate-rate-qualification)
before any use. A 60/s test requires a reviewed successor and authorization.
Budget actual requests, retries, controls, stalls, other stages, validation,
copies, publication, independent reopening, recovery and headroom with
the [conditional calculator](STAGE12_RUNTIME_SCENARIOS.md#calculate-a-conditional-budget).
Show queue delay separately. Leave unknown times unset.

## Common checks and monitoring

For each pilot, record the evidence for every check below. Keep protected
details and original receipts in the controlled environment. Use only
permitted sanitized aggregates for review outside it.

| Check | Evidence needed to consider expansion |
|---|---|
| Original scope | Exact manifest and per-file order. Original rows = eligible rows + no-query rows. Every eligible occurrence has at least one request link. |
| Lineage and ranks | Reconstruct the source-to-request links and every returned rank from the original evidence. Compare all associations and final outcomes in both directions. Check repeated occurrences and standard and native representations separately. |
| Attempt ledger | For each policy and depth, distinct requests = confirmed with candidates + confirmed empty + failed + uncertain + pending. Reconcile all attempts, retries and controls separately. Require zero unresolved failures, uncertain deliveries and pending requests. Investigate an entirely empty response set or a cohort without retrieval evidence. |
| Monitoring and limits | At each approved interval and partition boundary record global attempts/s, valid durable responses/s, p95 and p99 slot time, writer wait, backlog, backoff, errors, remaining allowance, peak memory, spill, bytes and inode margin. Stop admission on a breached limit or lost control. |
| Terminal accounting | Verify final scheduler state, exit code and expected outputs for every job. Record queue delay, elapsed execution, allocated and consumed CPU-hours, and the slowest partition relative to the median. |
| Immutable publication | Validate counts, hashes, provenance and the required atomic seal in a new run directory. Preserve failures and incomplete attempts. |
| Independent reopen | Reopen the pinned published output and reconcile it independently to the original manifest and ledgers. Recompute verified rows/hour through reopening, excluding queue delay. |
| Checkpoint recovery | Demonstrate unchanged bindings, complete map-back and zero duplicate dispatches. Record recovery time, reused output, spent attempts and retained failure space. |
| Scientific review | Apply the accepted address-only criteria. Separate retrieval availability from ranking against independent labels, final identity, precision, abstention and point usability. A returned candidate alone proves none of these. |
| Forecast review | Record distinct requests per original row, links per distinct request and retained capture bytes per confirmed request. Compare observed execution time to the pre-run budget on the same basis. Explain deviations beyond the predeclared tolerance before expansion. |

Report numerators and denominators. For a positive forecast, signed error
is (observed − forecast) / forecast. Mark an undefined ratio unavailable.
Keep queue, execution and headroom separate. Check for changes in source mix
and sharing before extrapolating across cohorts.

## Hold and recover

- **Uncertain delivery or submission.** Preserve the ledger and reconcile
  the existing request or job. Never redispatch an uncertain request or
  submit a replacement while the original submission is unresolved.
- **Pending or running.** Preserve the receipt and allocation. Keep pending
  work distinct from empty responses and failures.
- **Known interruption.** Verify authority and all pinned inputs, code,
  policy, checkpoint and ledger before reuse. Resume only from an approved
  boundary. If readback alone failed, verify the same sealed output again.
- **Failure or drift.** Stop expansion, preserve the attempt, identify the
  failed boundary and account for spent resources. A changed pin, missing
  ledger or damaged seal prevents reuse. Any replacement needs its own
  authorization. Follow the [operator recovery rules](STAGE12B_OPERATOR.md#recovery).

Record the step, date, revision, approved scope reference, exact totals,
limits, observed metrics, forecast comparison, recovery and reopen evidence,
unresolved issues and owner decision. Record any proposed next scope and
its separate permissions. Completion never starts the next size automatically.

## Reproduce the offline checks

From the checkout root, print the six sizing cases and seven invented reviews.

```bash
PROJ_NETWORK=OFF .venv/bin/python -B scripts/stage12_pilot_rehearsal.py
```

The [script](../../scripts/stage12_pilot_rehearsal.py) accepts no input
files. The review flags are hypothetical. Missing checks default to a hold.
Even the complete example returns `OWNER_REVIEW_ONLY` with
`execution_authorized=false`. No permission or receipt is verified by this tool.

Run the [pilot tests](../../tests/test_stage12_pilot_rehearsal.py) and
[operator tests](../../tests/test_operator_rehearsal.py) in separate
processes using the [test environment](../EXECUTION.md#running-the-tests).
The [mixed rehearsal](OPERATOR_REHEARSAL.md#check-the-receipts-and-recover-safely)
reopened 600 invented rows with 596 eligible, four no-query, 604 request
links and 283 distinct requests. One confirmed empty request mapped to four
rows. Recovery after the third file sent no additional requests. A separate
uncertain dispatch remained incomplete and unsealed with no redispatch.
These results exercise the local fixtures only.
