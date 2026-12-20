# Faster cleaning and geocoding

20 December 2026 · [Readiness record][status]

**Goal** — Minimize the time from the accepted Stage 1 data to independently verified decisions for **141,048,582 rows in 1,411 files**. Compare verified source rows per hour at fixed scientific quality. Show scheduler waits separately. Production Stage 2 has not started. The real retrieval rate and completion date are unknown.

**Offline review complete through A15.** Two 1,200-request trials with two and five simulated features per response recorded 5.111 and 5.078 durable responses/s, respectively. Rates through reopening were 1.431 and 1.462/s. The grouped Stage 10 reader reduced median time by 7.4% on a 24-row publication fixture. It remains experimental. Next is B01, site verification without service traffic, once access and scope are confirmed.

## What the numbers say

- The 35,000-row DEVELOPMENT jobs took **8 h 04 min 53 s** for [Stage 9][s9] and **22 h 49 min 36 s** for [Stage 10][s10]. Separate computation, validation and publication before extrapolating. These are elapsed job times.
- In the [local Stage 12B test][s12], a target of 60/s yielded **5.307 durable responses/s** during capture and **1.383/s** through reopening. The first 200 writes took 11.67 s including setup and the last 200 took 61.78 s. All 1,200 responses were simulated and empty. The trial measures software overhead.
- DEVELOPMENT planned 105,805 globally distinct requests for 35,000 rows, or **3.023 per original row**. Global sharing is already included. Only production Stage 11 can determine the production count.

| One uninterrupted retrieval pass | Requests | At 40/s | At 60/s | Approx. rate for 30 days |
|---|---:|---:|---:|---:|
| One request per row | 141,048,582 | 40.81 days | 27.21 days | 54.42/s |
| Same ratio as DEVELOPMENT | 426,389,864 | 123.38 days | 82.25 days | 164.50/s |

Thirty days is an illustration. At 60/s, 30 days allow at most 155,520,000 attempts, about 1.103 per source row. Retries and controls consume that allowance. Cleaning, scoring, validation, copying, reopening, recovery, downtime and queue waits also take time. These figures are [ideal scenarios][layout]. They neither select a rate nor establish a minimum across all possible workloads.

## A · Before Goethe returns

The boxes cover bounded local experiments and preparation. The [timing report](../../reports/OFFLINE_SPEED_REVIEW.md) defines the measured cases, rejected changes, remaining uncertainty and release boundary. See the [capacity worksheet](SPEED_CAPACITY_REVIEW.md) for proposed quality criteria and operator decisions.

### Completed or prepared

- [x] **A01 · Establish a reference.** Retain the reviewed `1596686` benchmark and separate ticker, public probe, Stage 12B capture and verified completion timings.
- [x] **A02 · Reduce redundant scans.** In the matched 1,200-request comparison, extra scans fell from 1,028 to 168. Time through readback fell from 17 min 34 s to 14 min 27 s. This is one comparison per revision.
- [x] **A03 · Exercise safe recovery.** [Synthetic tests][recover] checked retry accounting, interruption, corruption, checkpoint reuse and refusal to resend uncertain deliveries.
- [x] **A04 · Prepare workload and layout comparisons.** The [query-family design][work] and [one, two and four partition rehearsal][layout] preserve occurrences and response links. Actual speedup is unmeasured.
- [x] **A05 · Prepare scaling and delivery checks.** [Pilots][pilots] and [production checks][run] are documented. Invented summaries exercised file coverage and attempt accounting. No end-to-end production pilot has run.

### Offline engineering measurements

- [x] **A06 · Build a common timing report.** Record revision, hardware, input mix, cache state, per-stage wall time, CPU, peak memory, spill, bytes, file count and output fingerprints. Compare matched repeats, medians and ranges. Avoid adding overlapping timers.
- [x] **A07 · Profile Stages 9 and 10 first.** On small invented data, separate reference lookups and joins from hypothesis generation, repeated decoding, required scientific replays, sealing and readback. Rank costs by seconds and growth with input size. Preserve required replays.
- [x] **A08 · Explain the Stage 12B slowdown.** Compare early, middle and late blocks. Measure directory walks, fresh history reads, writer wait, receipt opens, sealing and independent reopening. In the last local run, fresh history took 279.93 s and sealed reopening 254.05 s. Measure the critical path before combining costs.
- [x] **A09 · Test one software change at a time.** Compare bounded batches, grouped reads, compact indexes for immutable metadata and bounded queues for independent work. Check whether each change reduces total verified time. Keep fresh reads, durable receipts, limits and failure detection intact. Changes to the storage contract require separate review.
- [x] **A10 · Vary realistic synthetic workloads.** Compare 30, 120 and, where supported, 1,200 requests with empty, typical and large responses, variable delays, shared queries, errors and slow storage. Respect the 120-request public harness limit. Measure p95/p99 latency, writer backlog and final readback. Keep the machine otherwise idle during matched comparisons.
- [x] **A11 · Optimize cleaning and downstream work.** Compare batched Arrow operations, bounded joins and partition sizes for Stages 2–5, 7–10 and 13–14. Exercise extreme records, Unicode, leading zeros, standard/native variants, repeated files, duplicates and high fan-out. Measure [parser memory][s7] and isolate outliers without truncation. Preserve global sharing at 6 and 11.
- [x] **A12 · Prepare scaling and quality tests.** Specify how to compare output values, source keys, query links and original ranks. Propose independent labeling, quality margins and review criteria before results. Prepare the analysis of requests saved versus correct candidates lost by query family. Keep HOLDOUT sealed. Do not remove any query family on timing alone.

### Before the first site test

- [x] **A13 · Prepare the hardware and cost worksheet.** Specify the measurements for compute nodes, filesystem, network and Pelias separately. Include CPU-hours, memory per worker, storage and inode peaks, retry reserve, recovery time and a slower fallback. Leave unknown site values open.
- [x] **A14 · Prepare the operator decisions.** List the exact proposed test load, window, concurrency, logging, transfer, stop thresholds and authority required. Prepare a capacity question for the operator if the required rate exceeds the service ceiling. No contact or job is implied.
- [x] **A15 · Review the candidate.** Compare to the pinned baseline, test scientific equivalence and fault recovery, inspect the diff independently and verify the release inventory. Keep local edits separate. A changed candidate needs its own review, exact pushed revision and authorization before site use.

## B · After Goethe returns

Work through each dependency under its applicable authority. Site availability alone grants no permission. Use scheduled compute for heavy or protected work. Keep one scientific stage active at a time.

### Measure the system before increasing load

- [ ] **B01 · Verify the site without traffic.** Check [access and isolation][site], permitted storage, quotas, nodes, CPU, RAM, wall time, runtime, exact revision, clock uncertainty, monitoring and withdrawal controls. Register the accepted 12A original read-only under the separate metadata grant.
- [ ] **B02 · Benchmark the hardware without Pelias.** Run the separately reviewed synthetic B and POST_B diagnostics. Compare approved node-local and durable storage for metadata operations, sequential I/O, commits, copies and reopening. Verify scheduler state, exit code and outputs. Protect all durable evidence.
- [ ] **B03 · Run matched scaling tests.** Start with synthetic data. Under approved scopes, compare one, two and four partitions with comparable CPU and memory. Balance whole files, limit nested threads, record slowest-partition time and verify identical lineage. Extend the comparison only while throughput improves within budget.
- [ ] **B04 · Identify the limiting component.** Compare compute-only, simulated service, storage and later authorized live timings. Track stage CPU, disk waits, memory spill, network latency, client queues and operator-provided Pelias/backend load. Fix the measured constraint and repeat the same test.
- [ ] **B05 · Qualify public requests.** With explicit operator and job permissions, check capability, then 20/s with two connections. Advance to 40/s only after a passing block with full-slot p95 ≤ 50 ms and peak writer wait ≤ 25 ms. Stop escalation on failure. [Qualification rules][rate].
- [ ] **B06 · Assess higher rates.** Four connections or 60/s require a separately reviewed configuration, resource evidence and permission. If approved, test 40, optionally 50, then 60/s under sustained load. Apply one shared budget including retries and controls. Compare sustained durable throughput and verified rows/hour.
- [ ] **B07 · Decide whether the time goal is feasible.** Compare required sustained throughput with the measured ceiling. If the gap persists, evaluate operator-approved service capacity, a dedicated deployment or an equivalent batch path. Require separate review of privacy, semantics, provenance and costs. Do not multiply the cap across jobs.

### Validate the workload and scale safely

- [ ] **B08 · Lock the evaluation and count the work.** Before inspecting outcomes, protect evaluation groups and labels. Under current permissions reconcile the 12A catalogue, exact cross-file sharing, no-query rows and every link. Never extrapolate savings twice.
- [ ] **B09 · Finalize retrieval depth.** Under separate preflight and grants, calibrate C and deeper T on DEVELOPMENT, review the tail and select N. Reuse an approved C result only when N equals C and reuse is permitted. Otherwise budget the full direct-N pass. Independently reopen and obtain Stage 12 acceptance.
- [ ] **B10 · Measure the value of queries.** Compare the full union with paired alternatives and single-family omissions on the same reopened pool. Report calls saved, correct candidates lost, ranking and point quality separately. Any pruning or early stopping needs an approved scientific amendment and revalidation.
- [ ] **B11 · Validate scoring and matching.** Complete Stage 13 and 14 reviews in order. Separate retrieval availability, ranking, address identity, precision, abstention and point usability. Complete separately authorized final evaluation before production release.
- [ ] **B12 · Resolve production dependencies.** Review the Stage 2 launcher and exact scope. [Stage 3 launcher review][decision] follows production Stage 2 acceptance. If a bounded pilot depends on an unavailable launcher, resolve sequencing with the owner before proceeding.
- [ ] **B13 · Run approved pilots.** About 100,000 rows for completeness and restart, 1 million for sustainable throughput and storage, and 5 million only for unresolved duration, skew or recovery risks. Review and approve each expansion separately.
- [ ] **B14 · Select the fastest verified configuration.** Compare verified rows/hour, elapsed time, cost, error rates, memory, storage, recovery and queue delay. Choose a stable configuration and fallback with equivalent scientific results. Reforecast using the exact production Stage 11 count before service dispatch.
- [ ] **B15 · Execute and verify under separate approvals.** Reuse accepted immutable stages. Monitor limits and remaining budget. Resume only from verified checkpoints. Reconcile all 1,411 files and 141,048,582 occurrences, preserve every outcome and independently reopen the sealed delivery. Release requires a separate decision.

[s7]: ../../reports/development/stage07.md
[s9]: ../../reports/development/stage09.md
[s10]: ../../reports/development/stage10.md
[s12]: ../../reports/STAGE12B_HISTORY_AND_STORAGE.md#full-segment-comparison
[rate]: ../../reports/STAGE12_RATE_BENCHMARK.md#service-boundary
[status]: PRODUCTION_READINESS_CHECKLIST.md
[site]: STAGE12B_RELEASE_CANDIDATE.md#evidence-still-required
[work]: STAGE12_WORKLOAD_REHEARSAL.md
[layout]: STAGE12_RUNTIME_SCENARIOS.md
[pilots]: STAGE12_PILOT_PLAN.md
[run]: PRODUCTION_EXECUTION_PLAN.md
[recover]: OPERATOR_REHEARSAL.md#check-the-receipts-and-recover-safely
[decision]: ../DECISIONS.md#d018--production-stage-3-requires-a-separate-launcher-review
