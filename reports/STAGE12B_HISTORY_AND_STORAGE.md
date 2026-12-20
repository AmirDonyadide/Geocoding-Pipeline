# Stage 12B history and storage timings

20 December 2026 · Local synthetic checks · Darwin arm64 · Python 3.14.7

[Step 1.3 results](#full-segment-comparison) · 1,200 responses verified in
14 min 27 s at `1596686`. The first trial below is the step 1.2 baseline.

## Verified 1,200-request trial

**1,200 of 1,200 synthetic responses passed validation and reopening.**
Capture delivered 3.737 durable observations/s. The run through sealed
readback delivered **1.139/s in 1,053.99 s**, or 17 min 34 s. The
requested 40–60/s remains unproven. Simulated responses were empty.
This does not estimate a production completion date.

The four-slot trial used 50 ms delay, a global target of 60/s and 512-entry
pages. The minimum observed emission gap of 17,341,334 ns exceeded the
16,666,667 ns minimum. There were no retries, unknown deliveries or
unprocessed requests. Resource sampling completed. A separate local copy
of all 40,385 files matched by size and SHA-256. It took 5.32 s to copy
52,915,119 logical bytes before the comparison.

| Phase or measure | Observed value |
|---|---:|
| Fixture setup, separate | 1.20 s |
| Simulated writes/s | 3.735 |
| Durable observations/s | 3.737 |
| Full slot p95 | 276 ms |
| Writer wait p95 / max | 220 / 243 ms |
| Process CPU | 1,043.42 s |
| Peak process RSS | 144.2 MiB |
| Time through seal, excluding setup | 756.68 s |
| Sealed reopening | 297.31 s |
| Time through readback | 1,053.99 s |

A monotonic diagnostic recorded each 200th synthetic emission. The
first interval includes setup. Later intervals are differences between
successive observations. A block rate here is a count divided by that
interval. The diagnostic's overall write rate instead uses the 1,199 gaps
between first and last writes.

| Simulated writes | Elapsed in block (s) | Writes/s |
|---:|---:|---:|
| 1–200 | 12.80 | 15.63 |
| 201–400 | 28.09 | 7.12 |
| 401–600 | 44.48 | 4.50 |
| 601–800 | 61.43 | 3.26 |
| 801–1000 | 78.93 | 2.53 |
| 1001–1200 | 96.73 | 2.07 |

### Where time went

| Timed operation | Calls | Total elapsed (s) |
|---|---:|---:|
| Fresh history snapshots | 2,775 | 333.01 |
| Physical storage reconciliations | 2,228 | 263.78 |
| Successful admissions | 1,200 | 142.32 |
| Receipt reopening | 8,400 | 76.69 |
| Building the report index | 2 | 65.29 |
| Measurement and recomputation | 2 | 35.10 |
| Finishing an attempt | 1,200 | 20.10 |
| Beginning an attempt | 1,200 | 4.11 |
| Catalogue lookup | 3,600 | 0.334 |
| Incremental storage checks | 464,932 | 0.185 |
| Response extraction and validation | 9,600 | 0.164 |
| Writer release and seal | 1 | 0.00056 |

Inclusive timings can be nested or overlap. Within the history total,
60 segment page fills for attempts took 48.59 s. Another 164 chain page
fills took 120.77 s. The large gap between the first and last 200 writes
shows why short trials overstate sustained throughput.

## Admission and history follow-up

The comparison uses pipeline modules from `9b0299b` and
`1596686944fd7ac77106422346d9fae8aa8870f9` with the same revised
[diagnostic](../scripts/stage12b_rate_benchmark.py) on both sides.
Each row summarizes three fresh processes per version, with the old
version first in pairs 1 and 3. Settings were 512 entries per page,
four slots, a 60/s global target, 50 ms simulated delay and empty
responses. Times run through sealed reopening. Values are medians
with the observed range in parentheses.

| Requests | Version | Extra physical scans | Time through reopening (s) | Durable responses/s |
| ---: | --- | ---: | ---: | ---: |
| 30 | Previous | 3 (2–5) | 5.147 (5.067–5.307) | 27.934 (26.200–28.398) |
| 30 | Revised | 3 (2–4) | 5.168 (5.101–5.193) | 27.651 (27.624–28.704) |
| 120 | Previous | 22 (22–33) | 23.858 (23.780–23.988) | 22.716 (22.598–23.288) |
| 120 | Revised | 13 (11–17) | 23.840 (23.521–24.842) | 23.329 (22.877–23.645) |

At 120 requests the median fell by nine extra scans. The overlapping
time ranges leave the end-to-end speedup uncertain. Every sampled start
still required exactly one fresh inventory. For all scans without a
start, a response awaited finalization when the call returned. Other
safety checks may also have prevented a start.

Two additional pairs used 30 requests each. A sampled run with two
slots, two candidates and 64-entry pages took 6.217 s before and
6.284 s after. The base profile with four slots and empty responses
took 2.937 s before and 3.139 s after. Each control ran once.

The coordinator checks for a waiting completion before sending a
physical scan to the writer. For sampled DATA, it can also defer a
scan when a completion is predicted within the last scan duration.
The wait ends at that prediction or an earlier deadline. An overdue
prediction expires. Neither a prediction nor an earlier scan authorizes
a later start. The [race tests](../tests/test_stage12_b2_storage_admission.py)
cover an overdue response, a response during the scan and changed files.

The history reader places consecutive first attempts in reverse bucket
order. In a forced collision test, both readers needed four page fills
for 220 files, fewer than the former mapping. The 512-entry timing
trials had identical page counts in the two versions.
Each 120-request trial used six segment fills and twelve chain fills. An independent comparison across revisions reproduced
the same work, response bytes, receipts, candidate rows, ranks and
schemas on four invented requests with eight candidates.

A separate cold-start check found a genuine sampling gap on a Mac
with pandas available. Arrow loaded pandas during the first candidate
write. Initialization now converts an empty table under the phase
deadline before opening the segment. Three fresh runs of the previously
failing case passed. The [pipeline tests](../tests/test_stage12_b2_pipeline.py)
check that slow initialization can exhaust that deadline before dispatch
and that an actual gap still prevents completion.

## Full segment comparison

**Step 1.3 completed locally on 20 December 2026.** The pipeline at
`1596686944fd7ac77106422346d9fae8aa8870f9` verified **1,200 of 1,200**
invented responses in **14 min 27 s**. That is 186.53 s (17.7%) less
elapsed time than the single step 1.2 trial. Capture reached 5.307
durable observations/s. Through readback the rate was 1.383/s. Both
remain below the 40–60/s target.

Each column represents one run of the [same synthetic workload](../docs/runbooks/STAGE12_LOCAL.md#time-a-stage-12b-segment).
All used a global target of 60/s, four slots, a 50 ms delay, empty
42-byte responses, 512-entry pages and the same 1,200 s budget with
80 s reserved for shutdown. Each completed resource sampling and
reopened every receipt. There were no retries, unknown deliveries or
unprocessed requests. Each local copy matched the original by file path,
size and SHA-256. Setup and the separate copy and comparison are outside
the readback time. Timers overlap.

| Measure | Step 1.2 | Initial revision | `1596686` |
|---|---:|---:|---:|
| Physical scans | 2,228 | 1,254 | 1,368 |
| Scans above 1,200 | 1,028 | 54 | 168 |
| Physical scan time (s) | 263.78 | 113.78 | 137.53 |
| Writer wait p95 (ms) | 220 | 23 | 149 |
| Full slot p95 (ms) | 276 | 87 | 206 |
| Segment / chain attempt page fills | 60 / 164 | 58 / 116 | 58 / 116 |
| Fresh history time (s) | 333.01 | 239.87 | 279.93 |
| Receipt reopenings | 8,400 | 8,400 | 8,400 |
| Time to seal (s) | 756.68 | 518.00 | 613.42 |
| Sealed reopening (s) | 297.31 | 230.65 | 254.05 |
| Time through readback (s) | 1053.99 | 748.65 | 867.46 |
| Simulated writes/s | 3.735 | 5.994 | 5.305 |
| Durable observations/s | 3.737 | 5.996 | 5.307 |
| Observations/s through readback | 1.139 | 1.603 | 1.383 |
| CPU time (s) | 1043.42 | 707.90 | 813.48 |
| Peak process RSS (MiB) | 144.2 | 143.9 | 142.3 |
| Files copied | 40,385 | 35,563 | 36,599 |
| Logical bytes | 52,915,119 | 47,141,926 | 48,382,017 |
| Copy time (s) | 5.32 | 5.95 | 5.95 |

The final run spent 121.01 s on exactly one fresh scan for each of the
1,200 starts. All 168 other scans ended with a waiting completion and
took 16.52 s. The number above one per start fell by 860 from the
baseline of 1,028. The baseline did not classify those extra scans.
The minimum write gap was 17,313,042 ns against the required 16,666,667 ns.
No earlier inventory or timing estimate could authorize a start. Only
the current bounded history page was reused within its verification pass.

The final run reached its first 200 writes in 11.67 s including setup.
The last 200 took 61.78 s. Physical checks still grow with the segment.
Fresh history checks took 279.93 s. These costs remain material even
after reducing redundant scans. The report counts durable empty
responses as observations. They provide no address matches.

### What varied between the runs

The initial revision ran from `9b0299b` plus local edits to the scheduler,
history reader and benchmark. It used the same revised history reader
as `1596686`. The combined revision added a wakeup at the predicted
completion, Arrow initialization before capture and a check that all
scan subtotals reconcile. The full repeat used that combined revision.
The full repeat overlapped other local regression work. The three
versions ran once each, under different loads. Faster capture also
produces fewer periodic sample files. These measurements describe the
individual runs. They cannot isolate the effect of the code changes or
predict production throughput.

The initial scheduler and diagnostic had SHA-256 digests
`2e9446047cb75397d1f95c2a4a0419b1af30ceacd4b6000a9a1ca875c1f6a9d6`
and `41a175e7cc82682781de2ceea3b6b3a141275aecabda6d7d702a0acdb27797e3`.
Both revised readers had digest
`c6599b1342471f6d60c1f63aa451a33d4264931859b2eae1b9e4ac3cb014dd91`.
The original trial is documented [above](#verified-1200-request-trial).

### Controls and validation

On the combined revision the 120-request **base profile** took 46.39 s
at target 60/s, four slots and 50 ms delay. Its 4,897 budget checks
took 36.07 s. It reached 3.075 durable observations/s and 2.587/s
through readback. A separate baseline run at the same settings took
32.06 s, while the earlier [step 1.2 run](#scaling-to-120-requests)
took 47.33 s. There is no demonstrated base-profile speedup. This
profile checks the physical tree inside each budget check.

At target **40/s**, a 30-request sampled control used two slots, a
50 ms delay, 512-entry pages and five features per response. It recorded
30 starts, 30 physical scans, 19.930 durable observations/s and 4.434/s
through readback. The minimum write gap was 25,709,875 ns against the
required 25,000,000 ns. This smaller run has a different workload.

The first combined run passed **475 tests**. Pytest skipped one hard-exit
child that requires the separate controller described below.
The test set comprised the [15 files used for step 1.2](#validation-and-scope)
plus the following eight files in `tests/`.

- `test_stage12_b2_storage_admission.py`
- `test_stage12_b2_deadlines.py`
- `test_stage12_b2_controls.py`
- `test_stage12_b2_lineage.py`
- `test_stage12_b2_ra_g1.py`
- `test_stage12_public_timing.py`
- `test_stage12_public_sampling_integration.py`
- `test_stage_reports.py`

Ruff and mypy passed on the nine Python files changed in `1596686`.
Independent review checked the reported full-run measurements against
the diagnostic output. The benchmark itself performed the sealed
reopening and copy check. Its temporary files were no longer available
for a second independent read.

### Recovery and independent review

**Step 1.4 completed locally on 20 December 2026** for the storage
and scheduler changes in `1596686`. The [scheduler tests](../tests/test_stage12_public_scheduler.py)
and independent probes checked 429 and 503 responses, cooldowns,
backoff and retry ceilings. Both probes blocked an early retry, then
admitted attempt 2 with exactly two charges. Delayed or reordered
connections preserved the shared spacing at 20, 40 and 60/s.

The [recovery tests](../tests/test_stage12_public_recovery_v1.py)
and [B2 pipeline tests](../tests/test_stage12_b2_pipeline.py) checked
clean continuation and retry delays. Additional cases covered timeouts,
interrupted publication and uncertain delivery. Reopening preserved
the original attempts. A fresh storage check caught an unexpected
file before a deferred start. Testing led to two timing fixes. A
one-millisecond deferral could cause a 50 ms wait, and a cold Arrow
conversion could block sampling.

The external AP13 controller ran the hard-exit child at 14 selected
interruption points. Each exited with the expected code 86 and left
no writer release. An independent reviewer checked every retained
prefix. All 14 refused both completed reopening and clean continuation.
The files were unchanged by inspection. Some selections exercise the
same boundary, so this is not exhaustive crash coverage.

The checks used invented data. No live traffic, protected records,
HOLDOUT or Goethe jobs were involved.

## Full synthetic window

The original sampled fixture reserved 80 of 100 seconds for shutdown.
The earlier attempts stopped after 263 and 264 writes. The longer
trial used the same shutdown reserve and kept the individual response
deadlines, maximum of five attempts per request, sampling checks,
validation and recovery checks. A separate test-only option fixes the
duration at 1,200 seconds for exactly 1,200 requests and 512-entry pages.
It sets the bounds before computing plan digests. The profile does not
change any grant, rate ceiling or live command.

The fixture reserved 24,002 observations using its existing formula
of one observation per 50 ms plus two for the segment. This allowed
48,008 additional event tokens, bringing the event budget to 109,008.
The history bound rounds up to 109,056 entries so numeric pages align
with the selected size. Configured disk capacity stayed at 6,359,613,440
bytes. The plan checks passed before the synthetic run.

### Two attempts with the longer window

The first grouped run made 1,200 simulated writes in 347.02 s and started
sealed reopening at 803.17 s. It failed with `B2_PHASE_DEADLINE` at
the last inventory comparison. Tests overlapped with postprocessing,
and the short slot trials overlapped with reopening. That run supplies
no verified throughput result.

For the repeat, the reader used the revised directory traversal. No other
tests or benchmarks were started by this session during the repeat.
The budget, request count, delay, rate and page size stayed fixed.
The last simulated write was recorded at 322.46 s and the sealed opener
started at 757.88 s, both measured from just before fixture creation.
The run completed within budget. The reader and concurrent load both
changed between these two attempts, so the timing difference cannot
be attributed entirely to the code change.

## What changed

The [earlier measurements](STAGE12B_RATE_BENCHMARK.md) showed two costs.
The base profile took a physical inventory of the growing segment for
each budget check. The sampled profile already used incremental accounting
but spent most of the time reopening the history of the run.

- The [paged reader](../src/safe_geocoding_pipeline/preprocessing/stages/s12_paged_history.py)
  now groups the files of an invented or real 12B attempt, including the
  path with a segment prefix during independent reopening. It assigns
  adjacent work IDs to the same group when space permits. The group
  key includes the attempt ordinal. The existing limit on the number of
  retained entries still applies. The estimate of 12 entries per attempt
  controls locality only. Misses, retries, extra files and collisions
  still go through the ordinary verification path.
- The revised traversal carries each directory’s relative path through
  the walk and inserts names into a bounded sorted page. It avoids
  sorting the entire page on every insertion. The order and byte limits
  still apply to native filenames, nested directories and numeric events.
- The [storage scan](../src/safe_geocoding_pipeline/preprocessing/stages/s12_public_journal.py)
  now passes the existing parent and entry name directly to the sampling
  check. With no path filter, it avoids creating a new path object for
  every regular file. It still checks every entry, physical byte count,
  link count, deadline and appended sample.
- The [offline diagnostic](../scripts/stage12b_rate_benchmark.py)
  counts history snapshots for attempt files separately for the segment
  and the full chain. It reports counts and time without retaining names,
  addresses or response data.

## Same request settings before and after

The trials below used the sampled profile, 64-entry pages,
a 60/s global target, four slots, 50 ms delay and empty results. All had
the same 100 s fixture budget including the 80 s shutdown reserve. These
are single comparisons. The earlier and later processes used separate
temporary directories. The versions can produce different counts of
periodic samples.

| Requests | Reader | History snapshots | History time (s) | Sealed reopening (s) | Total (s) | Durable/s | Whole run/s |
|---:|---|---:|---:|---:|---:|---:|---:|
| 8 | Earlier | 778 | 4.61 | 3.80 | 5.86 | 22.67 | 1.36 |
| 8 | Grouped | 102 | 0.72 | 0.70 | 2.03 | 22.01 | 3.93 |
| 30 | Earlier | 2,761 | 52.82 | 42.33 | 56.95 | 26.27 | 0.53 |
| 30 | Grouped | 221 | 2.73 | 2.61 | 7.14 | 22.80 | 4.20 |
| 30 | Grouped with revised traversal | 221 | 2.02 | 2.06 | 5.86 | 27.45 | 5.12 |

The 30-request segment finished in **one eighth of the earlier time** through
final readback with grouping alone. Active capture was slower in that pair.
Most savings came after capture. A separate trace at eight requests identified the cause.
Files in attempt directories triggered 176 segment page fills and 512
chain page fills before grouping. Keeping each individual attempt together
reduced those counts to 16 and 32. Grouping adjacent attempts reduced
them to 4 and 8. Other files and the opening and closing passes still
accounted for 90 history snapshots.

## Scaling to 120 requests

The grouped reader with 512-entry pages took 5.81 s for 30 requests and
28.69 s for 120. With the revised traversal the 120-request repeat took
28.91 s. The sealed reopening alone went from 10.49 to 9.96 s. Total
time at this size was essentially unchanged.

The **base profile** took 47.33 s for 120 requests in the final single
trial, versus the earlier median of 33.84 s. Its 4,928 storage budget
checks took 36.99 s. The path change did not eliminate full-tree scans
or establish a whole-run speedup for this profile.

To isolate path construction, a separate local check alternated two
implementations on the same 3,000 invented regular files for ten passes
each. Each pass counted 120 directories of 11 files plus 1,680 event
files. The regular scan counted 15,240 bytes. The sampling case excluded
the last five two-byte event files and counted 15,230 bytes each time.

| Physical scan | Previous median, range (ms) | Revised median, range (ms) |
|---|---:|---:|
| Unfiltered byte count | 12.18 (11.72–15.55) | 11.60 (10.56–12.26) |
| With sample filter | 18.23 (16.75–19.32) | 12.50 (11.15–13.41) |

This comparison measures the per-scan cost with the same files and
alternating order. It excludes sampling callbacks and full campaign work.

## Matched trials

Each row describes a set of independent processes. Cells give medians
and observed minimum–maximum values. Single measurements and identical
repeats are shown as one value. The columns `Writes/s` and `Durable/s`
measure the spacing of actual simulated emissions and validated
observations during the report's active interval respectively.
`Whole run/s` includes the checks through sealed reopening and report
readback. Features refer to the number returned by the synthetic transport.
Empty responses contained 42 bytes. Five-feature responses contained
2,471 bytes.

All short sampled settings at 30 requests and 512 entries per page used
three trials, switching slot order between rounds. They ran one at a time
while the long segment was reopening in another process. This tests the
two slot counts under background load. Trials B–G used the first grouping change. A, H and I were
separate trials with the final code. Treat wall times as measurements
on this host.

| Trial | Page entries | Requests | Target/s | Slots | Delay (ms) | Features | Repeats | Writes/s | Durable/s | Whole run/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A | 64 | 30 | 60 | 4 | 50 | 0 | 1 | 28.60 | 27.45 | 5.117 |
| B | 512 | 30 | 40 | 2 | 50 | 0 | 3 | 15.33 (14.70–16.19) | 15.12 (14.52–15.94) | 2.665 (2.634–3.019) |
| C | 512 | 30 | 60 | 2 | 50 | 0 | 3 | 15.69 (13.43–16.25) | 15.50 (13.25–16.06) | 2.573 (2.057–3.086) |
| D | 512 | 30 | 60 | 2 | 100 | 5 | 3 | 10.39 (9.86–10.62) | 10.24 (9.67–10.41) | 2.335 (2.029–2.500) |
| E | 512 | 30 | 40 | 4 | 50 | 0 | 3 | 18.35 (16.37–20.77) | 17.95 (16.06–20.30) | 2.877 (2.741–3.661) |
| F | 512 | 30 | 60 | 4 | 50 | 0 | 3 | 16.51 (14.79–17.37) | 16.23 (14.60–17.04) | 3.012 (2.397–3.072) |
| G | 512 | 30 | 60 | 4 | 100 | 5 | 3 | 15.17 (14.40–16.37) | 14.47 (13.72–15.68) | 2.631 (2.396–2.938) |
| H | 512 | 120 | 60 | 4 | 50 | 0 | 1 | 21.57 | 21.44 | 4.150 |
| I | Base | 120 | 60 | 4 | 50 | 0 | 1 | 3.02 | 3.00 | 2.535 |

With five features and a 100 ms delay the median active capture rate
rose from 10.24/s with two slots to 14.47/s with four. With empty results
and a 50 ms delay, raising the target from 40/s to 60/s did not
consistently improve capture or whole-run throughput. There is no evidence
here for selecting a live service rate or changing the normal concurrency
limit.

### Cost by trial

All times in these tables are milliseconds. Admission covers successful
calls only. The lookup and validation figures are totals across the run.
Writer p95 includes time through receipt reopening. Seal is writer release
and segment sealing. Reopen is the entire sealed segment read. These
timers include nested work. Adding them would double-count time.

| Trial | Admission | Lookup | Writer p95 | Slot p95 | Validation | Seal | Reopen |
|---|---:|---:|---:|---:|---:|---:|---:|
| A | 199.1 | 8.4 | 27 | 126 | 3.3 | 0.89 | 2059.7 |
| B | 379.0 (334.6–389.7) | 13.3 (12.5–15.2) | 43 (33–48) | 120 (113–122) | 6.4 (5.7–7.1) | 0.90 (0.89–0.92) | 3885.1 (3282.6–4195.4) |
| C | 348.6 (339.1–437.2) | 11.7 (11.5–12.1) | 43 (40–46) | 109 (105–109) | 6.9 (5.6–8.7) | 0.92 (0.66–1.03) | 4041.2 (3151.3–5321.4) |
| D | 387.9 (365.9–415.6) | 11.3 (10.1–11.5) | 55 (46–57) | 166 (157–169) | 158.3 (148.1–179.8) | 0.92 (0.72–1.14) | 3975.9 (3425.6–4949.7) |
| E | 340.9 (278.2–363.8) | 12.5 (9.2–14.1) | 33 (27–40) | 137 (106–152) | 6.1 (5.0–6.7) | 0.65 (0.64–0.72) | 3704.1 (2876.4–3815.5) |
| F | 366.1 (342.2–425.8) | 12.7 (12.5–14.9) | 48 (46–71) | 166 (154–179) | 6.0 (5.7–7.7) | 0.68 (0.68–0.85) | 3269.3 (3204.7–4426.1) |
| G | 384.2 (331.2–430.9) | 11.1 (9.8–11.4) | 68 (51–104) | 179 (161–220) | 161.0 (142.7–170.1) | 0.83 (0.68–1.02) | 4026.8 (3305.6–4347.8) |
| H | 1573.2 | 33.1 | 27 | 98 | 15.6 | 0.58 | 9964.6 |
| I | 16323.9 | 48.8 | 379 | 972 | 16.7 | 14.08 | 2728.1 |

### File checks

The first two columns time budget checks and the separate physical
reconciliation. History is all fresh snapshots. Segment and chain fills
count snapshots targeting a file in an attempt directory. These counts
exclude opening, closing and unrelated metadata snapshots.

| Trial | Budget checks | Reconciliation | History (ms) | Segment fills | Chain fills |
|---|---:|---:|---:|---:|---:|
| A | 1.4 | 61.1 | 2020.7 | 12 | 24 |
| B | 4.4 (3.8–4.7) | 128.4 (105.3–134.9) | 3548.1 (3140.3–3613.9) | 2 | 4 |
| C | 4.9 (3.8–6.9) | 125.9 (119.3–160.0) | 3747.2 (3038.4–4775.1) | 2 | 4 |
| D | 5.9 (5.5–7.0) | 145.4 (129.7–149.9) | 3692.5 (3373.6–4392.5) | 2 | 4 |
| E | 4.2 (2.4–4.9) | 111.3 (91.5–114.1) | 3414.8 (2599.8–3474.6) | 2 | 4 |
| F | 4.1 (3.7–5.6) | 161.6 (158.0–168.7) | 3142.0 (3123.0–4091.5) | 2 | 4 |
| G | 4.8 (3.9–5.2) | 127.3 (123.5–137.0) | 3554.2 (3139.5–3931.3) | 2 | 4 |
| H | 6.9 | 1328.0 | 10731.3 | 6 | 12 |
| I | 36989.9 | 0.0 | 0.0 | — | — |

### Resources and local copy

CPU is process time across the timed run. Peak resident memory is the
process high-water mark at report readback. File counts and logical bytes
cover only the sealed segment. The local copy uses the same filesystem.
Its contents were compared by relative name, length and SHA-256 after
the copy timer stopped.

| Trial | Elapsed (ms) | CPU (ms) | Peak RSS (MiB) | Sealed files | Logical bytes | Copy (ms) |
|---|---:|---:|---:|---:|---:|---:|
| A | 5862 | 5775 | 126.9 | 761 | 1054941 | 97.9 |
| B | 11257 (9936–11388) | 10822 (9482–10936) | 128.3 (128.2–128.9) | 797 (793–801) | 1097866 (1093116–1102641) | 205.8 (175.4–211.4) |
| C | 11660 (9722–14588) | 10996 (9309–13971) | 129.0 (128.2–129.2) | 795 (793–807) | 1095402 (1093053–1109653) | 200.1 (180.7–272.1) |
| D | 12847 (11999–14785) | 11869 (11071–13766) | 131.2 (130.9–131.3) | 835 (833–841) | 1299306 (1296936–1306415) | 204.2 (172.3–273.9) |
| E | 10429 (8195–10944) | 10088 (8095–10605) | 128.5 (127.6–128.6) | 785 (777–793) | 1083659 (1074096–1093170) | 214.7 (147.5–226.0) |
| F | 9960 (9766–12515) | 9691 (9504–12256) | 128.4 (128.0–128.8) | 791 (789–801) | 1090737 (1088297–1102687) | 182.2 (170.7–241.7) |
| G | 11402 (10210–12522) | 11183 (10024–12287) | 131.1 (131.1–131.4) | 801 (795–805) | 1259038 (1251866–1263832) | 203.2 (178.1–231.9) |
| H | 28914 | 28643 | 131.5 | 3009 | 4082820 | 461.9 |
| I | 47331 | 48007 | 111.7 | 3531 | 4333432 | 543.7 |

## Validation and scope

The [reader tests](../tests/test_stage12_b2_history_pages.py) compared
two independent opens of the same four sealed synthetic attempts.
The original file-level partition and the new grouping returned identical
work records, inventory bytes, validated receipts, raw responses and
ordered candidate rows, including their identifiers. The comparison ran
through both the single-segment reader and the reader for a chain of
segments. The tests check that a page never exceeds its selected size,
even when the page cannot hold a full attempt.

The negative cases cover changed bytes, missing files, identical bytes
under a different inode, added files and interrupted reads. The storage
scan rejects hard links. Repeated work IDs, different attempt ordinals
and different predecessor roots stay distinct. The grouping affects
only the in-memory page selection. No persisted digest, scientific
decision, input row or rate policy changed.

The clock is monotonic. The whole-run rate ends at sealed reopening
and report readback. Setup, the extra same-filesystem copy and its
SHA-256 checks are separate. A durable empty response counts as an
observation. It does not establish a successful address match.
These local trials used a synthetic catalogue and transport with
network and credential access disabled. There was no Goethe submission,
service qualification, protected input access, HOLDOUT access or
production run.

[Reproduce the trials](../docs/runbooks/STAGE12_LOCAL.md#time-a-stage-12b-segment)
· [Production checklist](../docs/runbooks/PRODUCTION_READINESS_CHECKLIST.md)
· [Earlier benchmark](STAGE12B_RATE_BENCHMARK.md)

The initial 381-test run overlapped with postprocessing. One CLI
integration test failed with `B2_TIMING_INCOMPLETE` after recording all
three simulated attempts. It passed in isolation. After adding three
traversal cases the final isolated suite passed **384 tests**. No timing
threshold was relaxed for the rerun. The earlier failure remains an
observation under load. Its exact cause was not established.
Ruff and mypy passed on the six Python files below.

```sh
umask 077
.venv/bin/python -B -m pytest -q -p no:cacheprovider --tb=short --durations=3 \
  tests/test_stage12_b2_ap_runtime.py \
  tests/test_stage12b_rate_benchmark.py \
  tests/test_stage12_rate_benchmark.py \
  tests/test_stage12_b2_pipeline.py \
  tests/test_stage12_b2_sampling_composition.py \
  tests/test_stage12_b2_contract.py \
  tests/test_stage12_paged_history.py \
  tests/test_stage12_b2_history_pages.py \
  tests/test_stage12_public_sampling_storage.py \
  tests/test_stage12_public_overhead.py \
  tests/test_stage12_public_closure.py \
  tests/test_stage12_public_operations_v2.py \
  tests/test_stage12_public_scheduler.py \
  tests/test_stage12_public_journal.py \
  tests/test_stage12_public_history.py
```

## Local source state

The checkout started at `4f07b57080947b0a0ce086adae318adf57ba25f5`
with local ticker changes. During testing, the shared branch advanced.
All six final files below match the Stage 12 commit
`bce20886872ea2752a39415c99a6fe8e42b89012` on `main` byte for byte. The initial grouping-only reader used for the matched
slot trials and the first long run had SHA-256
`b0622a5ff386ca92ed158beb7c24e1dfad6313e83e10d8540a9677f262de54c8`.

| File | SHA-256 |
|---|---|
| `s12_paged_history.py` | `2fcc56c49cc95c7a7a0255cec30ee6c72fdc87e876bea6d37e06992dc3435d81` |
| `s12_public_journal.py` | `7b7b5f165fc98fa32296eaeac7c5c403e82a20bd1c8e388936d2541b1a7a176b` |
| `stage12b_rate_benchmark.py` | `993c505c9afab40402a5dec1c33fd96aa9431febc8ce3d6ab0a2ce5a0d34ff02` |
| `test_stage12_b2_sampling_composition.py` | `342082325d456c902d4f64a0db5d7b5736b1deaace688cf03b489e3e5f709f21` |
| `test_stage12_b2_history_pages.py` | `15cadfa9becfa4544fee7086a74d2ed575378b3ebf220e3521d401a606ca6831` |
| `test_stage12b_rate_benchmark.py` | `5cefea841d69eb7469891150d9b8c4d8c1548db764a78425ec060f78469a325b` |
