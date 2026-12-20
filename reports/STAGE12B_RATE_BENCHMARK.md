# Stage 12B throughput baseline

20 December 2026 · Local synthetic diagnostic · Darwin arm64 · Python 3.14.7

On the base Stage 12B profile, the median active capture rate fell from
**14.30 to 4.36 durable responses/s** when segment size increased from
30 to 120. At 120 requests the median rate through sealed reopening and
report readback was **3.55/s**. The clock target was 60/s throughout.
The Stage 12B catalogue lookup took about 41 ms over the entire 120-request
trial. Reducing lookup time alone would have little impact.

## Matched trials

Each row summarizes three fresh processes. The values are medians with
the observed minimum and maximum in parentheses. Runs alternated between
the two clients for each size. Both used four slots across the entire
process, 50 ms of simulated service delay and the same 42-byte empty
feature collection. Every trial closed and reopened. All observed gaps
between simulated writes met the 16,666,667 ns minimum. The smallest
observed gap in these 12 trials was 17,306,542 ns.

| Client | Requests | Write starts/s | Durable/s | Whole run/s |
|---|---:|---:|---:|---:|
| Public V2 | 30 | 29.580 (27.219–30.334) | 22.502 (20.850–23.014) | 12.322 (11.806–12.398) |
| Base 12B | 30 | 14.636 (14.070–14.785) | 14.298 (13.743–14.402) | 8.486 (8.294–8.535) |
| Public V2 | 120 | 19.557 (19.468–20.343) | 16.388 (16.248–16.949) | 10.024 (9.907–10.236) |
| Base 12B | 120 | 4.375 (4.328–4.529) | 4.360 (4.310–4.509) | 3.547 (3.518–3.661) |

The public control repeats a fixed public fixture at size 1. Stage 12B
uses distinct invented structured and unstructured requests in a synthetic
`FULL_C` campaign at size 5. The comparison holds scheduling and delay
constant. The different scientific inputs, audit and reporting requirements
prevent attributing the entire gap to one code change. Both clients use
the same scheduler. Empty responses count as durable valid observations
and do not establish address matches.

## Where the time went

All timings below are in milliseconds. Each cell gives the median and
range across the same three trials. Times include nested work and can
overlap across threads. Do not add them.

| Operation | 30 requests | 120 requests |
|---|---:|---:|
| Public successful admission | 290 (280–304) | 3,145 (3,111–3,154) |
| Public work manifest | 86 (84–90) | 1,216 (1,214–1,234) |
| Public attempt begin | 69 (66–71) | 271 (265–283) |
| Public attempt finish | 330 (324–343) | 1,344 (1,317–1,349) |
| Base 12B successful admission | 480 (478–534) | 9,888 (9,752–10,304) |
| All 12B catalogue lookups | 7.37 (6.73–7.47) | 40.64 (39.47–41.57) |
| 12B attempt begin | 91 (85–96) | 402 (399–466) |
| 12B attempt finish | 475 (473–482) | 2,033 (1,945–2,249) |
| 12B receipt reopening across all phases | 1,016 (1,016–1,023) | 4,189 (4,077–4,257) |
| Response extraction and validation in 12B | 3.37 (3.27–3.51) | 13.53 (13.13–13.80) |
| 12B writer release and seal | 2.80 (2.79–2.91) | 11.36 (11.20–13.36) |
| 12B sealed segment reopening | 553 (553–558) | 2,374 (2,334–2,375) |
| 12B p95 from writer enqueue to receipt reopening | 50 (48–61) | 197 (192–202) |
| 12B p95 full slot | 211 (210–225) | 631 (593–650) |

The public manifest was checked once per request and never by the base
12B client. Each 12B request used three catalogue lookups across setup
inside the segment, queueing and admission. Its receipt was reopened
seven times across all validation boundaries, including before and after
the attempt seal. The measurements retain those checks.

| Base 12B resources | 30 requests | 120 requests |
|---|---:|---:|
| Wall time (s) | 3.535 (3.515–3.617) | 33.836 (32.776–34.106) |
| Process CPU (s) | 3.501 (3.462–3.603) | 34.348 (33.275–34.643) |
| Process peak RSS (MiB) | 105.89 (105.83–105.91) | 110.42 (110.41–110.61) |
| Logical bytes in sealed segment | 984,931 (984,922–986,536) | 4,143,911 (4,130,421–4,149,514) |
| Files in sealed segment | 755 (755–757) | 3,293 (3,276–3,300) |
| Separate local copy (ms) | 96 (96–101) | 423 (416–430) |

## Why a higher rate setting alone does little

A separate instrumented pass measured the time inside `Journal._check_storage`.
In the base 12B profile each call counts file bytes by walking the growing
segment tree. The 30-request trial made **978 checks in 1.27 s** over a
3.54 s run. The 120-request trial made **4,433 checks in 24.52 s** over
a 33.17 s run. Those checks include the scans and budget arithmetic.
They exclude time waiting to acquire the surrounding accounting lock.

The 120-request public control used incremental write accounting. Its
23,904 budget checks took 7 ms, with 137 separate physical reconciliations
taking 1.57 s. Public manifest cost cannot explain the slowdown in base
12B. The two profiles have different accounting and verification contracts.
A change to the base profile would have to preserve detection of altered
storage, uncertain writes, budget exhaustion and every required fresh read.

The following exploratory trials each ran once at 30 requests. Five
invented features occupied 2,471 bytes. Delay and payload were both changed
in the last two rows. Only the slot comparison within each pair is matched.

| Target/s | Slots | Delay (ms) | Features | Durable/s | Whole run/s |
|---:|---:|---:|---:|---:|---:|
| 40 | 2 | 50 | 0 | 12.917 | 7.940 |
| 40 | 4 | 50 | 0 | 13.620 | 8.217 |
| 60 | 2 | 50 | 0 | 12.778 | 7.909 |
| 60 | 4 | 50 | 0 | 14.287 | 8.474 |
| 60 | 2 | 100 | 5 | 9.070 | 6.036 |
| 60 | 4 | 100 | 5 | 13.293 | 7.704 |

## Sampled Stage 12B

The sampled AP fixture already uses incremental accounting with physical
reconciliation. It also checks original files in separate validation
scopes. Three 30-request trials with a four-entry history page, four slots,
50 ms delay, empty responses and target 60/s gave the following results.

| Metric | Median | Range |
|---|---:|---:|
| Write starts/s | 27.017 | 24.686–28.587 |
| Durable responses/s | 25.984 | 23.870–27.467 |
| Whole run/s | 0.483 | 0.470–0.484 |
| Writer wait p95 (ms) | 28 | 26–34 |
| Full slot p95 (ms) | 101 | 94–110 |
| Successful admission (ms) | 232 | 221–242 |
| All catalogue lookups (ms) | 8.40 | 8.06–8.48 |
| Storage checks (ms) | 4.31 | 4.30–5.01 |
| Storage reconciliation (ms) | 97.85 | 95.54–104.11 |
| Sealed reopening (s) | 46.00 | 45.86–46.80 |
| Wall time (s) | 62.07 | 62.01–63.81 |
| Process CPU (s) | 62.31 | 62.25–63.98 |
| Process peak RSS (MiB) | 126.67 | 126.66–126.72 |
| Files | 763 | 761–767 |
| Logical bytes | 1,057,306 | 1,054,934–1,062,119 |
| Separate local copy (ms) | 99.57 | 99.52–100.36 |

In the third trial an additional timer counted 4,510 calls to
`Fresh._snapshot` taking 57.86 s across the entire 62.01 s run. This
includes work performed during reopening. Each page miss can require a
fresh directory walk and checks of membership, file identity and content.

A single 30-request run with a 64-entry page used 2,761 snapshots taking
52.82 s. The total was 56.95 s, including 42.33 s of sealed reopening.
One eight-request comparison at page sizes 4, 64 and 512 took 6.56,
5.86 and 5.90 seconds respectively. There is no basis yet for selecting
a production setting. The existing public reader groups files in
`call_0001_attempt_1` directories, while 12B uses names of the form
`00000000000000000001_01`. Test whether grouping each 12B attempt's files
on the same page reduces repeated walks. Keep all original-file checks,
bounded memory, closure scopes, deadlines and corruption tests intact.

## Large segment and remaining work

Both the base and sampled 1,200-request synthetic plans passed initial
work manifest and fixture authority checks. This covers invented inputs
only. The sampled test used a 64-entry history page, empty responses,
50 ms delay, four slots and the 60/s target.

The first attempt stopped after 263 simulated writes and returned
`B2_CAMPAIGN_INCOMPLETE`. A diagnostic repeat stopped at 264 writes with
`S12_PUBLIC_WINDOW_CLOSED` inside the scheduler's active time check.
The sampled fixture reserves 80 of its 100 seconds for shutdown. That
leaves less than 20 seconds to start requests, which would require nearly
perfect 60/s pacing across all 1,200 requests. At 40/s even ideal pacing
would require almost 30 seconds between first and last starts.
Neither trial has a verified full-segment rate. Do not combine their
write counts or infer anything about the SAFE service window.

Step 1.2 remains open. Test the cost of fresh-history reads on small
bounded samples, then size a separate synthetic test budget from measured
capture and closure costs before repeating the 1,200-request trial.
Retain the shutdown reserve. Repeat matched two- and four-slot trials
with empty and populated responses at multiple delays. Measure by
profile, including safe recovery and final verification, before choosing
an optimization. No production setting was changed.

## Method and verification

[Runbook and commands](../docs/runbooks/STAGE12_LOCAL.md#time-a-stage-12b-segment)
· [Checklist](../docs/runbooks/PRODUCTION_READINESS_CHECKLIST.md)
· [Diagnostic](../scripts/stage12b_rate_benchmark.py)

- The monotonic clock measures actual local time. Each process creates
  its own test fixture and denies network and credential access. Both
  Stage 12B clients use the real segment coordinator with synthetic
  authority, transport and resource facts. AP is a separate synthetic
  profile. Neither is the native Goethe execution path.
- Write rate uses gaps from first to last simulated emission. Durable rate
  uses the report's active interval. Whole-run time covers the segment
  after input preparation through sealing, reopening and report readback.
  It excludes fixture setup, the extra local copy, digest comparison and
  cleanup. Whole-run time excludes the independent CLI integration test.
  The local copy uses the same filesystem and verifies all file lengths
  and SHA-256 digests. It is not a site transfer estimate.
- Process CPU covers segment execution. Peak RSS is the process high-water
  mark at readback. The segment file count and byte sum exclude setup,
  scratch and copies. Every reported successful Stage 12B run checked
  complete sampling, durable receipt counts, zero-result counts, no retries,
  no unknown deliveries, the seal and the reread operations report.
- The separate CLI integration test originally paused before dispatch.
  Its 10 s threshold included over 22 s of synthetic setup and preflight
  on this host. The fixture now derives the pause point from the existing
  180 s phase and 80 s shutdown reserve, capped by its 100 s active budget.
  A separate boundary test checks the original 10 s cutoff to the nanosecond.
  Runtime pause logic, live limits and the benchmark budgets are unchanged.
- Local changes are based on `4f07b57080947b0a0ce086adae318adf57ba25f5`.
  The baseline used the existing local ticker changes. The diagnostic
  gained storage, history and failure instrumentation during the trials.
  The hashes below identify the diagnostic and fixtures recorded for those
  trials. Preserve them when interpreting the timing results.

| Source | SHA-256 |
|---|---|
| Public control | `726aca4f3257ed5c0976efc02c6c3a69d0eaaaf329ac020ed582ee29b08e13d1` |
| Stage 12B diagnostic | `ff0b363b20c585d778b3fd66b84e6ba323a53d193e3b02ee1c9c98940c78c5a6` |
| Base fixture | `6b8ab25466c6b6e8c82ef18b1017c5cc5fd5b841892a69aed394fe9317bfa5d4` |
| Sampled fixture | `68a2c5a00c7a689f994b71ec5b67d5056213f762d9576d1e812102aee4b697d9` |
| Scheduler | `4a606af7de2be42be4e2c05e0a7697958e7afe87318e60596462496761516212` |

The current checkout includes later history grouping and segment-window
options. Its Stage 12B diagnostic has SHA-256
`993c505c9afab40402a5dec1c33fd96aa9431febc8ce3d6ab0a2ce5a0d34ff02`
and its sampled fixture has SHA-256
`342082325d456c902d4f64a0db5d7b5736b1deaace688cf03b489e3e5f709f21`.
Use a fresh matched comparison to estimate the effect of those changes.

## Local checks

Across the 28 completed benchmark trials in the comparison series,
1,472 simulated writes passed their per-trial gap checks. Two additional
1,200-request attempts stopped and are excluded from all rate summaries.
The focused suite passed all 134 tests. Ruff and mypy passed on the five
Python files changed for this diagnostic. The tests include synthetic
corruption, report reopening, rejected network and credential access,
and preservation of the original error when stop evidence is incomplete.

```sh
umask 077
python -B -m pytest -q -p no:cacheprovider \
  tests/test_stage12_b2_ap_runtime.py tests/test_stage12b_rate_benchmark.py \
  tests/test_stage12_rate_benchmark.py tests/test_stage12_b2_pipeline.py \
  tests/test_stage12_b2_sampling_composition.py tests/test_stage12_b2_contract.py \
  tests/test_stage12_paged_history.py
```

No protected input, HOLDOUT, live Pelias, cluster job or service capacity
was involved. These trials cannot determine the production request count,
calendar time, operational result limit or scientific acceptance.
