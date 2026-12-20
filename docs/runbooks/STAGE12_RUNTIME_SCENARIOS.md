# Parallel benchmark plan and runtime scenarios

**20 December 2026 · [Readiness steps 5.1, 5.2 and 7.1](PRODUCTION_READINESS_CHECKLIST.md)**

The key unknowns are the production request count after global sharing
and the sustained rate of verified work on Goethe. No layout or rate
has been selected. This is an offline plan. No job, service workload,
source access or expenditure is authorized.

## One production pass at ideal pacing

The [production population](../DECISIONS.md#d013--production-uses-all-1411-files)
contains 141,048,582 rows in 1,411 files. The [accepted DEVELOPMENT
catalogue](../../reports/README.md#engineering-checkpoints) has 105,805
planned requests for 35,000 rows, exactly 3.023 per original row.
That ratio already includes no-query rows and Stage 11 sharing.

| Assumed workload | Distinct requests | 20/s | 40/s | 60/s |
|---|---:|---:|---:|---:|
| One request per production row | 141,048,582 | 81.63 days | 40.81 days | 27.21 days |
| Same ratio as DEVELOPMENT | 426,389,864 | 246.75 days | 123.38 days | 82.25 days |

Each cell is count divided by global attempts/s and 86,400 seconds/day.
Both cases assume uninterrupted operation, one attempt per request,
one profile and one depth. Neither case bounds the production count.
Retries, controls, other processing, verification, downtime and queue
delay are excluded. Do not apply a second deduplication discount or
multiply the rate by the number of workers. Use the actual Stage 11
count when available.

**Observed locally.** On the [1,200-request trial](../../reports/STAGE12B_HISTORY_AND_STORAGE.md#full-segment-comparison),
the 60/s target yielded 5.307 durable observations/s during capture
and 1.383/s through readback. The latter included 254.05 seconds of
sealed reopening. Both measurements used simulated empty responses on
the Mac. Neither establishes a live attempt rate or production ETA.

## Compare layouts on Goethe

Use a fixed source revision, runtime, stage policies, file manifest,
logical record counts and input digests. Preserve the accepted stage
boundaries. Each comparison requires its own applicable scope and resource
approval. Start with a synthetic comparison. Later compare authorized pilot
layouts on the same input and the same immutable retrieval evidence when
reuse is permitted. Do not repeat live calls to measure offline scaling.

| Layout | Proposed partitioning | What stays shared |
|---|---|---|
| A | One partition, serial reference | Full source and request inventories |
| B | Two whole-file partitions | Global candidate and request identity, dispatch and reconciliation |
| C | Four whole-file partitions | Same controls as B |

For B and C, assign files in decreasing logical row count to the least
loaded partition. Break size ties by exact source filename from the
frozen manifest and load ties by partition number. Retain the original
file order and logical ordinal for reassembly.
Keep total approved cores and memory comparable across layouts. Limit
nested library threads within that budget. If resource ceilings differ,
report the change and compare allocated CPU-hours alongside elapsed time.
A partition count does not determine the number of jobs or connections.

1. **Stages 2–5.** Partition eligible transformations by file after
   accepted production Stage 1. Reconcile source counts and retained
   originals by file. Preserve postal codes as strings and keep standard
   and native representations separate.
2. **Stages 6–11.** Perform global candidate sharing at 6. Compare eligible
   parallel work at 7–10, then reconcile semantic identities globally at
   11. Keep every occurrence, context, hypothesis and family edge.
   Preserve distinct requests where text matches but semantic fields differ.
3. **Stage 12.** Use one global admission budget across all partitions,
   including retries and controls. Reuse an original only under its exact
   approved binding. Never retry an uncertain delivery to fill a gap in
   a benchmark. Freeze original response ranks and execution identities.
4. **Stages 13–14.** Compare partitioned scoring and decision work only
   after the relevant stage approvals. Keep global dependency and position
   checks intact. Reassemble the ordered output and independently reopen
   the complete publication. Compare the same scientific projections
   and all map-back links against A.

### Local check of the partition rule

The [rehearsal test](../../tests/test_stage12_parallel_layout.py) uses the
[eight invented occurrences](STAGE12_WORKLOAD_REHEARSAL.md#replay-the-invented-example).
It varies completion order without launching workers. A copy remains a
separate file occurrence. The no-query row remains in each reconstructed
ledger. All 20 family links must match the original order and content.

| Partitions | Row counts | Distinct requests summed across partitions | Globally distinct | Completion orders checked |
|---:|---|---:|---:|---:|
| 1 | 8 | 7 | 7 | 1 |
| 2 | 4, 4 | 8 | 7 | 2 |
| 4 | 2, 2, 2, 2 | 10 | 7 | 24 |

All 27 orders reconstructed the original ledger. Four fault checks
rejected a lost no-query row, a duplicate ordinal, a missing family
link and swapped order. These checks cover bookkeeping only. They
provide no CPU speedup, disk, network or actual concurrency measurement.

### Separate rate qualification

Keep the [reviewed progression](../../reports/STAGE12_RATE_BENCHMARK.md#service-boundary)
separate from the layout test. After site qualification and exact
permission, the public path begins with the capability check and a
two-connection 20/s block. Advancing to 40/s requires a qualifying pass,
full-slot p95 at most 50 ms and peak writer wait at most 25 ms. Four
connections or 60/s require a separately reviewed successor, resource
evidence and explicit approval. A proposed four-connection sequence is
40, optionally 50, then 60. Stop escalation on a failed gate.

For a continuously busy pool, the mean time a request occupies a slot
must fit within slots divided by target throughput. With four slots,
40/s allows 100 ms on average, while 60/s allows about 66.7 ms.
That arithmetic cannot replace the p95, writer, stability and approval
checks. Track durable responses and reopened outcomes alongside attempts.

### Choose a layout only after verification

For offline comparisons, propose three matched rounds in the orders
A–B–C, B–C–A and C–A–B. Keep cold and warm cache results separate
and record background load. Repetitions apply only to permitted offline
work in fresh run directories. Preserve failed attempts and include
their cost. Use the applicable [batch procedure](../DEVELOPMENT_WORKFLOW.md#goethe-nhr-batch-jobs).

| Evidence per layout and round | How to compare |
|---|---|
| Completeness | Require matching scientific fingerprints, original order, full lineage, per-file totals, terminal accounting and independent reopening. Reconcile no-query, empty, failed, uncertain and pending separately. |
| Time | Record submission, allocation start, processing, final readback and independent reopen. Compute verified source rows/hour over the execution critical path. Report queue delay separately. |
| Resource cost | Record allocated and consumed CPU-hours separately, peak RSS, spill, bytes and files at peak and retained, available space and inode margin. Record the slowest partition relative to the median. |
| Service and storage | Record global attempts, retry and control counts, confirmed responses, p95/p99 slot time, writer wait, backoff, validation, copying, sealing and reopening. Keep overlapping timers separate. |
| Recovery | Use invented interruptions at an agreed checkpoint. Reconcile spent attempts, verified reusable output, restart duration and residual space. Any duplicate dispatch or silent loss rules out the layout. |

Compare the median and range of verified rows/hour for layouts passing
all checks. Prefer the smaller footprint if the speed advantage is
inconsistent across matched rounds. Report resource limits and queue
impact separately. Retain the simplest verified fallback. A failed
equivalence check stops selection regardless of speed.

## Calculate a conditional budget

Run the [aggregate calculator](../../scripts/stage12_runtime_scenarios.py)
from the repository root. It accepts numbers only and uses the Python
standard library. Without arguments it prints the two ideal cases above.
The second example substitutes the known DEVELOPMENT count for one pass.

```bash
.venv/bin/python -IB scripts/stage12_runtime_scenarios.py
.venv/bin/python -IB scripts/stage12_runtime_scenarios.py --requests 105805
```

For a complete execution budget supply the request count, global target
and sustained **attempts per capture second** on the same profile.
Include time spent stalled or backing off during capture in that rate.
Count every extra attempt exactly once. Use a distinct budget for another
policy, depth or campaign. Never treat calibration reuse and a direct-N
rerun as simultaneous requirements.

Enter only additional critical-path hours outside capture. Include
Stages 2–11 and setup under preprocessing, Stages 13–14 and final
assembly under downstream, and separate validation, copying, publication
including sealing, independent reopening and recovery. Remove overlaps
before entry. Enter zero explicitly where an activity is already covered.
Apply headroom once to execution. Add non-overlapping scheduler waits
afterward. Omit queue hours if unknown to leave the elapsed total unset.
External approval delays and maintenance windows require separate calendar
planning.

**Invented example.** One million requests, 20,000 retries and 4,000
controls at a sustained 32 attempts/s require 32,000 capture seconds.
Adding 5.5 hours of other work and 15% headroom gives 59,570 seconds
(16 h 32 min 50 s). Two hours of queue delay bring the example to
18 h 32 min 50 s. These inputs illustrate the arithmetic only.

```bash
.venv/bin/python -IB scripts/stage12_runtime_scenarios.py --budget \
  --requests 1000000 --target-rps 40 --sustained-rps 32 \
  --retry-attempts 20000 --control-attempts 4000 \
  --preprocessing-hours 2 --downstream-hours 1.5 --validation-hours 0.5 \
  --copy-hours 0.25 --publication-hours 0.25 --reopen-hours 0.5 \
  --recovery-hours 0.5 --headroom-percent 15 --queue-hours 2
```

Durations use exact arithmetic before rounding each displayed total
up to a second. Day values are shown to four decimal places. Validate
the model against each approved pilot before expanding the workload.
Refresh it at production Stage 11. It supplies no execution approval.
