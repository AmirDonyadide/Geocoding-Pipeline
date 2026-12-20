# Performance review worksheet

**20 December 2026 · A12–A14 · Offline proposal for review**

[Checklist](PIPELINE_SPEED_CHECKLIST_EN.md) · [Timing scenarios](STAGE12_RUNTIME_SCENARIOS.md)

The entries below separate engineering comparisons, scientific decisions and operational permissions. The proposed public workload is an example for discussion. No execution, data access, spending, transfer, logging, service window or publication has been approved by this worksheet.

## A12 · When is a faster result acceptable?

### Engineering changes

Compare identical input digests, code and environment except for the single change. Require zero unexplained differences in original fields, source-file order and logical ordinal, stable identity, representation, evidence, query link, execution, raw response, rank, decision and point eligibility. Reconcile both directions. Exclude only documented physical differences such as partition locators or run IDs from a logical comparison. A digest over counts alone cannot establish equivalence.

Test a repeated file, a shared semantic request, an empty response, missing data, native text, a leading zero, an outlier, interrupted publication, changed evidence and uncertain dispatch. Preserve every occurrence. Keep no-query, empty response, failure, uncertain delivery and pending work separate. Reject partial closure or reduced verification. Compare median and range of verified throughput over matched repeats. If a repeat diverges, retain its evidence and investigate before selecting a setting.

### Changes to what gets queried

The current full union remains the reference. The [paired analysis](STAGE12_WORKLOAD_REHEARSAL.md#33-define-the-query-comparison) removes one family's links at a time from the same authorized, reopened results at the same N. No additional queries are required for that comparison.

1. Before looking at outcomes, bind the scope, grouping, exposure history, independent label sources, strata, primary analysis, statistical margins and review record under the [joint protocol](../stages/STAGE13_14_EVALUATION_PROTOCOL.md). Preserve source copies and shared-query components. Exclude unknown prior exposure from validation. Keep HOLDOUT sealed.
2. Count the global set difference of exact semantic requests for each alternative. Count lost source links separately. A surviving query owner prevents a saving. Never add savings across separate omission experiments.
3. Two blinded reviewers assess geographic relevance to the supplied address independently of company attributes, engine order and scores. Record disagreements, adjudication, evidence provenance and uncertainty. Compare all validation rows and the family-eligible subset separately, with numerators and denominators.
4. Count a confirmed loss only if the full pool had a judged correct candidate and the retained pool has none after complete assessment. For incomplete judgments also report the upper count including possible losses. An unresolved row cannot prove irrelevance. Measure availability, ranking on common pools, final address identity, abstention, geographic level and usable-point accuracy separately.
5. The proposed conservative screen requires a positive global saving and zero known or unresolved exclusive losses before considering a simplification. Even that screen cannot demonstrate equivalence on new data. Predeclare acceptable loss margins, confidence, minimum precision, sample adequacy and simultaneous uncertainty across the six comparisons with the scientific owner. Resample whole linked groups together. If the upper loss bound exceeds its approved margin, evidence is insufficient or a protected stratum degrades, keep the full policy. No automated pruning.

**Proposed statistical margins for discussion.** Require zero unexplained differences for a technical change. For an omission study, propose a simultaneous one-sided 95% upper bound of at most 0.1 percentage point on additional correct-candidate losses across all validation sources and 0.5 percentage point in each predeclared eligible stratum. Preserve the zero observed or unresolved loss screen. Use the same denominators in both arms. Address point errors separately, with zero additional confirmed false usable points allowed in the screen. The owner must approve or revise margins, precision floors and the uncertainty method before evaluation. Rare or zero events require a conservative bound respecting linked groups. A zero-event bootstrap alone cannot substantiate the margin. A sample too small for the margins leaves the full policy in force.

The [fixture](../../scripts/stage12_workload_rehearsal.py) intentionally has eight invented occurrences, six judged, five with a correct candidate and two without a judgment. A missing judgment on an unchanged row cannot create a new loss in an omission. The simulated labels check arithmetic only. They are separate from reserve assignment and supply no estimate of real quality.

| Omission in the invented example | Global requests saved | Confirmed rows losing a correct candidate | Changed rows lacking a judgment |
|---|---:|---:|---:|
| Q1 | 0 | 0 | 0 |
| Q2 | 0 | 0 | 1 |
| Q3 | 0 | 0 | 1 |
| Q4 | 1 | 1 | 0 |
| Q5 | 1 | 0 | 0 |
| Q6 | 1 | 0 | 1 |

## A13 · Hardware, time and cost

Record the approved site, exact SHA, runtime and policy fingerprints, input pins, configuration and grant references with every observation. Use one allocation at a time per reviewed test. Where a quantity has no measurement, keep it unknown.

| Quantity | Current evidence | Record on Goethe before selection |
|---|---|---|
| CPU and memory | Local Mac measurements are in the [timing report](../../reports/OFFLINE_SPEED_REVIEW.md). | CPU model, allocated and used cores, process and job peak RSS, memory per persistent parser, job memory ceiling, swap, spill and largest group. |
| Layout | One, two and four partitions are candidates. | Same total CPU and RAM, fixed library thread caps, whole-file balance, slowest/median partition time and equivalent outputs. Record cold and warm runs separately. |
| Storage | B diagnostic alone needs at least 1,593,835,520 available bytes and 5,640 available inodes at its specified check. | Approved local and durable filesystems, limits, free bytes/inodes, creation and stat rate, bandwidth, sync latency, peak live and retained files, validation I/O and reopen time. |
| Service | Sustained production rate unknown. | Exact profile, routing, latency p50/p95/p99, writer wait peak, backlog, valid durable responses/s, errors, retries, remaining allowance and service-side saturation. |
| Budget and recovery | No cost rate or allocation entitlement inferred. | Queue, active time and shutdown reserve per job, allocated and used CPU-hours, project charge units, checkpoint reuse, failure retention, operator windows and withdrawal mechanism. |
| Delivery | 141,048,582 original rows across 1,411 files. | Actual unique requests and link counts after production Stage 11, bytes per confirmed request, verified rows/hour, time to copy, seal and independently reopen. |

**First site diagnostics.** The [reviewed launchers](STAGE12B_RELEASE_CANDIDATE.md#additional-offline-qualification-checks) request one task and two CPUs each. B requests 6 GiB and 8,400 seconds. POST_B requests 4 GiB and 1,800 seconds. That is at most 5 h 40 min of allocated CPU time for the pair at the requested durations. This excludes the controller, queue, copying, inspection and any subsequent work. The initial storage check is specific to B. It cannot reserve space for the population.

**Capacity calculations**

- Calculate peak bytes and inodes separately per filesystem over simultaneous retained inputs, active work, intermediate spill, checkpoints, copies, validation space, preserved failures and agreed safety reserve. Do not double count an item already included in a measured peak. Check the next partition against both remaining limits.
- Bound workers by approved cores divided by threads per worker, and usable RAM divided by measured peak private memory per worker after shared and coordinator costs. Round each down. Recheck on large records. Retain the smallest layout that sustains the measured bottleneck without changing output.
- Allocated CPU-hours equal the sum of allocated cores times elapsed job hours. Report measured CPU use independently. Apply only confirmed project billing rules. No currency estimate is available.
- For one policy, count distinct first attempts, retries and controls once globally. At a drained checkpoint subtract spent, never-started and reserved additional attempts from the cap. Hold if negative or unresolved. Complete the [conditional budget](STAGE12_RUNTIME_SCENARIOS.md#calculate-a-conditional-budget) with sustained attempts per capture second. Add only non-overlapping phases, including validation, copying, publication, reopening, recovery and headroom. Report queue and maintenance separately.
- If an observed bottleneck moves, retest the same workload. On an approved fallback use the last independently verified lower profile. Stop if none is available. Reducing the number of local workers never authorizes extra requests.

| Illustrative calendar budget with zero other costs | Minimum verified original rows/hour | Ideal rate if 3.023 requests/row | Attempts per row available at 60/s |
|---|---:|---:|---:|
| 30 days | 195,901 | 164.50/s | 1.103 |
| 60 days | 97,951 | 82.25/s | 2.205 |

Row requirements round up. Rates and ratios are approximate. These optimistic figures illustrate a gap for decision-making. The actual usable capture window will be shorter. Neither the target date nor the production workload has been selected.

## A14 · Operator discussion and stop conditions

**Unsent proposal.** Use public reviewed fixtures only. The existing [ordinary qualification wrapper](../../src/safe_geocoding_pipeline/preprocessing/stages/s12_public_runtime.py) allows at most two connections, two admitted operations, 400 total attempts, 1,680 active seconds and 180 seconds per progression review. This is separate from the result-size matrix, the longer synthetic diagnostics and protected retrieval. The capability check at 1/s is brief and exploratory.

| Proposed block | Proposed first attempts | Global target | Required decision |
|---|---:|---:|---|
| Capability subset | 8 | 1/s | Verify authorized public fixtures, approved sizes in ascending order, transport identity, complete receipts and independent progression. |
| First confirmatory block | 120 | 20/s | Require a qualified pass, full-slot p95 ≤ 50 ms, peak writer wait ≤ 25 ms and independent progression. |
| Second confirmatory block | 240 | 40/s | Stop after this block. Review durable rate, received evidence and service-side observations. |

The proposed total is 368 first attempts. The other 32 places under the wrapper ceiling are unassigned and grant no permission to retry. Freeze exact members, repetition spacing, sizes, order, minimum duration, latency, valid-count and throughput thresholds, byte and event budgets, UTC window and workload digests before any real test. Validate the resulting plan against the actual wrapper. If its criteria cannot fit, revise the proposal before submission. A short block cannot establish sustainable production throughput.

**Proposed window and handling.** Request one 40-minute UTC slot with start time supplied by the operator. Allow at most 28 minutes of active work, two progression reviews of up to three minutes each and six minutes for stopping and reconciliation. All three blocks share the same window and global limits. No automatic retries or extensions. The operator must confirm the window, progression reviewers, stop contact, terms of service-side logging and retention, and any disposition of incomplete work. Obtain separate approvals for the precise public manifest, compute, service dispatch, private evidence retention and any export. Propose restricted local receipts, aggregate-only reporting, no external export and no credentials, URLs with queries or address text in routine logs. A missing grant leaves that action inactive.

Stop escalation if monitoring, sampling, readback or receipts are incomplete, or if any unprocessed item, retry, durable retryable outcome, terminal failure, unknown delivery, cooldown, downshift or breaker appears. Preserve evidence and reconcile the same attempt. Do not resend an unknown delivery. Stop new admission immediately on revoked permission, changed service identity or a breached limit. The current wrapper does not permit 60/s or four connections. A separately reviewed successor, resource proof, operator agreement and exact permission would be required.

### Draft for the service and site operators

> We are preparing a small public-only rate qualification for the SAFE geocoding pipeline. Could you confirm a suitable UTC window, the service deployment and approved routing, global request and connection limits, permitted query sizes, logging and retention terms, and the contact and mechanism for stopping traffic?
>
> We propose 8 public capability requests at 1/s, then 120 at 20/s and up to 240 at 40/s, with two connections total. Advancement would require independent review of the preceding block. Would this fit your capacity and current operating rules? Could we compare client timings with aggregate service CPU, memory, queueing, throttling and search latency during the window?
>
> If sustained throughput is insufficient, could you advise whether a separately reviewed higher-capacity window, dedicated deployment or equivalent batch interface is feasible, and what resource or cost approval it would need? We would submit a separate plan for any higher rate or protected workload.

Keep the exact grants and private paths in the controlled environment. This draft has not been sent. Follow the [batch workflow](../DEVELOPMENT_WORKFLOW.md#goethe-nhr-batch-jobs) for any later authorized work.
