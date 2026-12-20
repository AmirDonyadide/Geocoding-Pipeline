# Offline performance review

**20 December 2026 · A06–A15 · Synthetic evidence only**

[Performance checklist](../docs/runbooks/PIPELINE_SPEED_CHECKLIST_EN.md) · [Quality, capacity and operator decisions](../docs/runbooks/SPEED_CAPACITY_REVIEW.md)

## Decisions

1. **Keep the existing 128-row cap for the mixed delivery fixture.** On four files with 64 rows each, one chunk per file took 1.14 s including validation. Eight-row chunks took 2.32 s. The existing default already uses the larger cap. File count and memory both matter.
2. **Prioritize the growing Stage 12B storage workload.** At 60 starts/s a pacing interval is 16.67 ms. The [previous full segment](STAGE12B_HISTORY_AND_STORAGE.md#full-segment-comparison) spent 121.01 s across 1,200 required admission scans, averaging 100.84 ms each. Even perfect scheduling cannot fit that measured serial work inside the interval. Any revised storage design must still demonstrate fresh integrity evidence, bounded resource accounting, safe interruption and full reopening.
3. **Keep the frozen pipeline and full query union.** The offline tools isolate experiments from the release inventory. Candidate optimizations require comparison on the actual hardware and subsequent review. No access to Goethe, service contact, real inputs, HOLDOUT, live measurements or release actions were part of this review.

## A06 · Matched measurements

Working base `b6feba31aa41abec713160c48f373b65673d3383`, Darwin arm64, 18 logical CPUs, Python 3.14.7, PyArrow 25.0.0. The [profile](../scripts/offline_speed_profile.py) SHA-256 was `3b67a97bb50ccfe9980478101082851765e470e3011dda7e611297aa1599f1ae`. Each trial ran in a fresh process. OS cache state was uncontrolled. The [schedule](../scripts/offline_speed_matrix.py) uses small/large, large/small, small/large order for the paired layouts. All 60 results passed the same machine, input, layout and fingerprint checks. Each of the 20 rows below summarizes three runs. There were no mismatches within any of the 12 case and size combinations.

Wall covers fixture setup, lazy imports, the instrumented path and its checks. Process launch, post-run inventory and temporary directory cleanup are outside that timer. CPU is process time across threads. Memory is process high-water RSS. File counts and bytes are retained under the fixture root at the end. Retained spill under designated spill paths was zero. Peak spill is unknown. A zero file count means the probe retained no files there. Fingerprints show the first ten hexadecimal digits of the full compared digest. Nested probes overlap and must never be added.

| Case | Rows | Batch cap | Wall ms, median (range rounded) | CPU ms | Peak MiB | Files | Bytes | Digest |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| clean | 192 | 8 | 366.71 (352–380) | 507.3 | 191.8 | 1 | 464615 | `68c734972d` |
| clean | 192 | 48 | 343.72 (328–347) | 490.3 | 189.7 | 1 | 464615 | `68c734972d` |
| clean | 48 | 8 | 274.88 (275–290) | 315.6 | 161.3 | 1 | 118321 | `05d23a5dca` |
| clean | 48 | 48 | 273.76 (271–286) | 310.0 | 160.3 | 1 | 118321 | `05d23a5dca` |
| components | 192 | 8 | 236.61 (235–240) | 236.5 | 138.4 | 0 | 0 | `7e0c0924cf` |
| components | 192 | 144 | 238.50 (232–239) | 238.4 | 138.3 | 0 | 0 | `7e0c0924cf` |
| components | 48 | 8 | 240.44 (236–246) | 240.4 | 137.9 | 0 | 0 | `980bc6adfa` |
| components | 48 | 144 | 242.99 (236–266) | 243.0 | 137.9 | 0 | 0 | `980bc6adfa` |
| delivery | 256 | 8 | 2319.37 (2307–2334) | 4091.8 | 179.5 | 507 | 4755416 | `74148827f9` |
| delivery | 256 | 128 | 1135.67 (1128–1175) | 1387.4 | 189.1 | 87 | 1443392 | `74148827f9` |
| delivery | 64 | 8 | 897.31 (869–904) | 1355.6 | 173.8 | 147 | 1418944 | `54f0ce917a` |
| delivery | 64 | 128 | 710.95 (698–732) | 951.2 | 176.2 | 87 | 937034 | `54f0ce917a` |
| parser | 24 | — | 2196.75 (2144–2277) | 2195.2 | 2549.0 | 0 | 0 | `3d75979a99` |
| parser | 6 | — | 2180.77 (2166–2203) | 2170.0 | 2549.0 | 0 | 0 | `33aa7b8c1d` |
| queries | 24 | 1 | 2671.62 (2617–2698) | 3469.0 | 257.3 | 339 | 12069670 | `676a7466eb` |
| queries | 24 | 32 | 2453.68 (2424–2455) | 3238.5 | 256.5 | 237 | 11368841 | `676a7466eb` |
| queries | 6 | 1 | 1435.51 (1415–1453) | 2008.4 | 240.8 | 243 | 10999207 | `bbf5f0e905` |
| queries | 6 | 32 | 1432.07 (1415–1438) | 2004.5 | 241.6 | 237 | 10957978 | `bbf5f0e905` |
| references | 32 | — | 264.16 (251–273) | 264.8 | 170.5 | 6 | 1647864 | `f4a6e408e9` |
| references | 8 | — | 234.19 (233–238) | 234.7 | 168.7 | 6 | 1637512 | `c55f1aac94` |

## A07 · Reference evaluation and query generation

### Stage 9

On the postal fixture, increasing from eight to 32 sources increased questions from 48 to 192. The bounded join and write rose from 24.26 to 33.98 ms, question construction including small lookups from 3.10 to 11.79 ms and Parquet readback from 1.76 to 4.24 ms. The small lookup alone took 0.03 and 0.11 ms. Count each shared witness set once and check its declared cardinality against every referencing item. Evidence IDs and member ordinals must remain unique at their respective grains.

A separate probe measured the existing [complete synthetic publication test](../tests/test_stage09_reference_evaluator.py) over two sources, one candidate, four occurrences and 55 evidence rows. The default local Python 3.14.7 was rejected by the frozen runtime check. A locally available CPython 3.14.3 passed the original guard with Unicode 16.0.0, PyArrow 25.0.0 and DuckDB 1.5.5. All three fresh runs then passed. No runtime check was changed.

| Stage 9 candidate operation | Median ms | Range ms |
|---|---:|---:|
| Publication including build | 1,938.47 | 1,898.47–2,045.56 |
| Build including replay | 1,439.13 | 1,415.34–1,529.00 |
| Forward group evaluation | 603.00 | 563.28–628.34 |
| Reverse group evaluation | 577.30 | 576.36–654.10 |
| Validation during publication | 494.12 | 478.52–511.59 |
| Additional final reopening | 164.70 | 157.19–167.47 |

The full test includes every group in both orders. These fixture timings justify investigating grouped operations on both passes while preserving complete replay. They do not measure throughput for the [35,000-row DEVELOPMENT job](development/stage09.md).

### Stage 10

At 24 sources with the 32-context unit, publication and validation took 907.89 ms, catalogue generation 699.43 ms and final readback 294.73 ms. Within the whole path, four scientific replays took 611.98 ms. Building contexts took 568.63 ms, hypothesis generation 62.93 ms and reference decoding just 1.17 ms. At six sources the respective replay, context and decoding medians were 183.79, 147.16 and 1.06 ms. Context access is a more promising target than changing the decoder.

The 24-source comparison of one versus 32 contexts per unit reduced catalogue construction from 916.49 to 699.43 ms and time including validation from 2,671.62 to 2,453.68 ms. At six sources, the ranges overlap. The generation fixture uses an invented transform. The [accepted DEVELOPMENT job](development/stage10.md) used the frozen runtime.

The [grouped lookup experiment](../scripts/stage10_lookup_trial.py) fetches at most 16 context keys at once, using the complete source and candidate pair with ordered evidence. Missing groups stay empty. Duplicate owners are preserved. The synthetic probe rejects over 128 returned rows per key or 8 MiB of returned Arrow batches per page. These bounds describe the fixture. They cannot establish production memory safety.

| Rows | Country evidence | Contexts | Grouped queries | Hypotheses | Per-context read ms | Grouped read ms |
|---|---|---:|---:|---:|---:|---:|
| 6 | Consistent | 8 | 1 | 36 | 34.22 | 18.70 |
| 6 | Conflicting | 8 | 1 | 28 | 27.29 | 13.26 |
| 24 | Consistent | 32 | 2 | 144 | 119.63 | 69.45 |
| 24 | Conflicting | 32 | 2 | 112 | 107.19 | 51.09 |
| 96 | Consistent | 128 | 8 | 576 | 625.09 | 382.79 |
| 96 | Conflicting | 128 | 8 | 448 | 443.33 | 220.04 |

The medians cover context assembly and family generation with four balanced observations per arm after warmup. Context IDs, certificates, ordered hypotheses and all family decisions matched exactly in all six configurations.

**Full publication check.** With 24 sources and a fixed 32-context unit, the first three replays used the trial reader in one arm. Both arms used the original reader for final validation. All six full publications had the same logical digest as the corresponding A06 trials. Three paired runs in a warmed process took **2,394.21 ms** (2,367.85–2,440.89) with the original reader and **2,216.40 ms** (2,056.70–2,312.00) with grouped reads, a **7.4% decrease in the median**. The four replays together fell from 699.14 to 544.31 ms. This result warrants a reviewed, bounded site comparison. It does not change the frozen reader.

## A08–A10 · Capture, storage and recovery

The [synthetic Stage 12B benchmark](../scripts/stage12b_rate_benchmark.py) denies network dispatch. The measured profile uses 512-entry history pages. Empty, two-feature and five-feature fixtures are 42, 1,013 and 2,471 bytes per response. Delays are fixed within a run. These sizes describe invented examples. They do not select operational N or represent a measured production distribution.

Base and Trial are the medians of three sequential runs per setting of the sampled profile. Base here denotes the unmodified runtime with the sampled policy. Trial changed only how sorted history membership was encoded. Current, Large and Slow are individual diagnostic runs. Slow inserts 10 ms into every physical reconciliation while preserving the original scan. The public harness is distinct and remains bounded at 120 simulated requests. No claim is made for unobserved combinations.

The **durable rate** divides valid durable observations by reported capture duration. **Wall rate** divides requests by elapsed time through the check of the sealed result, excluding fixture setup and the separate verified copy. The three write rates use intervals within equal thirds of simulated transport writes. They exclude inter-block gaps. Slot and writer latencies are in ms. Queue depth is sampled at writer entry after dequeue and can miss the actual peak. The earlier series predated this observation.

| Case and requests | Features | Delay ms | Target/s / slots | Durable/s | Wall/s | Wall s | Write/s early / middle / late | Slot p95 / p99 | Wait p95 / p99 / max | Queue |
|---|---:|---:|---:|---:|---:|---:|---|---|---|---:|
| Base 30 | 0 | 50 | 60 / 4 | 26.751 | 5.431 | 5.52 | 28.94 / 27.39 / 26.88 | 113 / 133 | 26 / 29 / 29 | — |
| Trial 30 | 0 | 50 | 60 / 4 | 27.202 | 5.37 | 5.59 | 28.66 / 31.76 / 26.48 | 110 / 110 | 28 / 31 / 31 | — |
| Base 120 | 0 | 50 | 60 / 4 | 22.36 | 4.596 | 26.11 | 27.45 / 21.22 / 19.09 | 99 / 113 | 24 / 30 / 30 | — |
| Trial 120 | 0 | 50 | 60 / 4 | 21.882 | 4.583 | 26.18 | 25.35 / 21.12 / 20.59 | 96 / 111 | 27 / 33 / 36 | — |
| Current 30 | 2 | 20 | 40 / 2 | 17.935 | 4.784 | 6.27 | 19.51 / 17.93 / 16.62 | 66 / 72 | 28 / 32 / 32 | 1 |
| Slow 30 | 2 | 20 | 40 / 2 | 13.787 | 4.262 | 7.04 | 13.65 / 13.59 / 13.76 | 67 / 70 | 36 / 40 / 40 | 0 |
| Current 120 | 5 | 100 | 60 / 4 | 19.252 | 4.287 | 27.99 | 23.11 / 18.73 / 17.44 | 160 / 180 | 37 / 47 / 47 | 1 |
| Slow 120 | 5 | 100 | 60 / 4 | 12.412 | 3.678 | 32.63 | 13.57 / 12.79 / 11.15 | 165 / 189 | 41 / 52 / 52 | 1 |
| Current 1200 | 2 | 50 | 60 / 4 | 5.111 | 1.431 | 838.76 | 11.01 / 4.83 / 3.45 | 232 / 280 | 177 / 223 / 262 | 1 |
| Large 1200 | 5 | 50 | 60 / 4 | 5.078 | 1.462 | 820.83 | 9.49 / 4.87 / 3.56 | 213 / 266 | 156 / 210 / 237 | 1 |

The first five columns after the case show calls and inclusive seconds. Receipt reads include repeated integrity checks. Reopening includes nested history, reporting and receipt operations. A separate local copy was checked by relative name, size and digest. Its timer excludes both inventory comparisons and supplies no network transfer estimate.

| Case | Required scans | Waiting returns | Fresh snapshots | Receipt opens | Sealed reopen | Copy s | Files | Bytes |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Base 30 | 30 / 0.064 | 3 / 0.01 | 57 / 1.448 | 210 / 1.13 | 1 / 1.845 | 0.102 | 763 | 1057330 |
| Trial 30 | 30 / 0.069 | 1 / 0.002 | 57 / 1.346 | 210 / 1.116 | 1 / 1.931 | 0.104 | 763 | 1057316 |
| Base 120 | 120 / 1.019 | 12 / 0.127 | 182 / 9.333 | 840 / 4.422 | 1 / 8.953 | 0.399 | 2999 | 4071081 |
| Trial 120 | 120 / 1.029 | 13 / 0.134 | 182 / 8.999 | 840 / 4.473 | 1 / 9.069 | 0.397 | 3005 | 4078221 |
| Current 30 | 30 / 0.072 | 5 / 0.012 | 57 / 1.471 | 210 / 1.273 | 1 / 1.904 | 0.101 | 783 | 1231363 |
| Slow 30 | 30 / 0.476 | 3 / 0.05 | 57 / 1.496 | 210 / 1.368 | 1 / 2.003 | 0.105 | 803 | 1255095 |
| Current 120 | 120 / 1.032 | 17 / 0.181 | 182 / 9.312 | 840 / 5.612 | 1 / 9.363 | 0.404 | 3031 | 4734812 |
| Slow 120 | 120 / 2.871 | 33 / 0.797 | 182 / 9.756 | 840 / 5.617 | 1 / 9.798 | 0.412 | 3165 | 4893696 |
| Current 1200 | 1200 / 120.276 | 249 / 23.283 | 2403 / 263.547 | 8400 / 53.221 | 1 / 253.393 | 5.291 | 36889 | 54752495 |
| Large 1200 | 1200 / 120.918 | 202 / 18.888 | 2403 / 247.812 | 8400 / 58.059 | 1 / 237.169 | 5.131 | 36997 | 55111320 |

### Matched payloads

A separate series held the rate at 60/s, four slots, delay at 50 ms, page size at 512, and used no injected storage delay. Each row is a single completed run, so small differences should be treated as measurement variation. At 120 requests, moving from empty to five-feature responses increased elapsed time from 27.26 to 29.41 s. Two and five features gave nearly identical elapsed times at this size.

| Requests | Features | Durable/s | Wall/s | Wall s | Slot p95 / p99 ms | Writer p95 / p99 ms | Reopen s |
|---|---:|---:|---:|---:|---:|---:|---:|
| 30 | 0 | 23.723 | 4.901 | 6.12 | 109 / 118 | 35 / 39 | 2.04 |
| 30 | 2 | 23.479 | 4.626 | 6.48 | 129 / 146 | 37 / 38 | 2.29 |
| 30 | 5 | 15.538 | 4.015 | 7.47 | 191 / 193 | 64 / 77 | 2.17 |
| 120 | 0 | 21.506 | 4.402 | 27.26 | 103 / 119 | 28 / 32 | 9.40 |
| 120 | 2 | 18.94 | 4.096 | 29.30 | 114 / 150 | 40 / 45 | 9.65 |
| 120 | 5 | 19.569 | 4.081 | 29.41 | 103 / 127 | 31 / 35 | 10.18 |

### What limits the long run

All 1,200 two-feature responses passed capture, receipt, sample, seal, reopen and copy checks. There were no retries, unknown deliveries or unprocessed requests in the completed segment. It used the existing synthetic 1,200 s active budget with 80 s reserved for shutdown. Setup took 1.15 s separately. Wall time through verified reopening was **838.76 s** (13 min 59 s), CPU 802.81 s and peak process RSS 148 MiB. The shortest simulated write gap was 17.047 ms against a required 16.667 ms. The ticker respected the cap. The three 400-request blocks slowed from **11.007** to **4.831** to **3.454** writes/s.

- Admission performed 1,200 required scans in 120.28 s, **100.23 ms per start** on average. Another 249 scans coincided with a waiting completion and took 23.28 s. The two classes account for all 1,449 scans. Even eliminating the latter group would leave the required scans far above a 16.67 ms pacing interval.
- Subtracting the single sealed reopening from wall time leaves approximately 585.37 s for capture, sealing and other checks, including about 235 s of capture. Reopening alone cost 253.39 s. Within the whole run, 2,403 fresh snapshots cost 263.55 s, receipt opens 53.22 s and report indexing 49.59 s. Segment and chain page fills took 40.53 and 83.43 s. These timers nest. The writer release call itself was under 1 ms.
- The [earlier empty trial](STAGE12B_HISTORY_AND_STORAGE.md#full-segment-comparison) and this two-feature trial have different payloads. Treat the new observation as additional evidence of growing storage cost. A direct claim of improvement between them would require matched repeats.
- The 120-request trials show sensitivity to storage latency. With five features, 10 ms of extra delay per scan lowered the durable rate from 19.252/s to 12.412/s. These are individual observations. The separate public-rate qualification has its own gates.

The five-feature trial used the same 1,200 requests, four slots, 50 ms delay and sampling limits. Throughput was **5.078/s during capture and 1.462/s through reopening**. All 1,200 responses passed validation and copy checks. The 1,402 physical scans took 139.81 s, including 100.77 ms per required admission scan on average. Peak process RSS was 148.38 MiB. CPU time was 785.82 s. These single observations do not establish a payload-size effect at production scale.

### Rejected change

A trial serialized sorted history membership using a specialized JSON encoder for known fields. The 120-request median time in fresh history moved from 9.333 to 8.999 s, but elapsed time through reopening changed from 26.112 to 26.181 s. At 30 requests the elapsed medians were 5.524 and 5.587 s. The three-run ranges overlapped at both sizes. They spanned 5.494–5.554 and 5.239–6.136 s at 30 requests, and 26.005–26.329 and 26.021–27.355 s at 120 requests. The candidate failed to improve verified elapsed time. It was removed. The canonical encoding, fresh reads and storage checks on the release path are unchanged.

## A11 · Cleaning, parsing and delivery

- **Stages 2–5.** The 192-row Arrow trial included leading zeros, Unicode, standard and native values, whitespace variation and an 18,432-character field. At batch caps 8 and 48 the cleaning operation took 30.07 and 22.79 ms. The full trial took 366.71 and 343.72 ms. It checked the original columns and the ordered projection. The 48-row timings overlap. Test larger batches within a byte ceiling and isolate outliers without truncation.
- **Stages 7–8.** Loading the local native parser cost 2,189.88 ms for the 24-call trial. The repeated parses and digest checks took 0.66 ms in total. The process peaked at 2,549 MiB. Test persistent initialized workers with explicit thread and memory limits. In a separate synthetic adapter trial, 576 components retained their duplicate labels and order. The projection fell from 1.72 to 0.60 ms at caps 8 and 144, with no reliable improvement in whole-trial time.
- **Stages 13–14 and file verification.** The 256-row mixed fixture had 260 links to 111 distinct requests. Moving from eight-row chunks to the existing cap of 128 reduced publication including internal replay from 1,473.91 to 695.49 ms and independent reconciliation from 683.67 to 305.39 ms. Peak process memory increased from 179.5 to 189.1 MiB. Scoring took 51.57 and 45.17 ms, final decisions 36.92 and 48.52 ms. The principal benefit came from avoiding small files. The digest covers reconciled totals and ordered source identities, decision status, granularity and point eligibility. This projection does not prove equivalence of every scientific field on real data.
- **Bounded readback.** The [readback trial](../scripts/offline_readback_trial.py) reopened all 72 parts from a separate 600-row sealed fixture, checking SHA-256, page checksums, row counts and manifest order. Independent reconciliation agreed before and after the experiment. Four rotated observations per mode gave 16.08 ms for serial streaming, 16.05 ms including a compact per-pass index, 15.95 ms for two workers and 14.46 ms for four. The index showed no material gain. Four workers saved 1.62 ms on this component. There is no demonstrated gain for complete verified delivery from adding threads.

The delivery measurements use the synthetic fixture path. They do not replace Stage 6 or Stage 11 global sharing, a real protected run, independent labels or scientific acceptance.

## A12–A14 · Quality and resource decisions

The [capacity worksheet](../docs/runbooks/SPEED_CAPACITY_REVIEW.md) contains the blinded assessment proposal, an invented omission analysis, site measurements, queue and cost accounting, stop rules and an unsent operator request. In the [eight-occurrence example](../scripts/stage12_workload_rehearsal.py), omitting Q4, Q5 or Q6 each saves one distinct request. The respective consequences are one known lost match, no observed loss and an unresolved possible loss. The example establishes why the saving alone cannot select a policy. Preserve the address-only evaluation and separate retrieval, ranking, final identity and precision. No scientific threshold, family removal, service rate, result depth or real-operation window was approved.

## A15 · Release comparison

The [pinned candidate](../docs/runbooks/STAGE12B_RELEASE_CANDIDATE.md#verified-source) is `1596686944fd7ac77106422346d9fae8aa8870f9`. Its parent diff touches four runtime modules. The Arrow conversion warmup runs under phase checks before sampling, the sampled admission hint expires without authorizing a start, and a pending completion can defer a scan. The bounded page placement retains the original path for identity and collision checks. Review focused on missed fresh scans, duplicate attempts, bucket collisions, lost samples and changed evidence.

A fresh local Git export matched all 1,287 tracked blobs and executable bits in tree `1a9048f16fe23c044fdd0d7873be4bcf8d62d17a`. The unmodified native inventory test passed for **634 files, 12,005,162 bytes**, with SHA-256 `c7f272d80bad4305653f48cbdc55230a3df1e228d236a1949cf79c8f5e772426`. All 634 paths were also checked byte for byte against the working checkout. Both B and POST_B launchers passed shell syntax and digest checks. No change was found in runtime source, cluster assets, scientific assets or package configuration against the pin.

**Regression checks.** 433 selected tests passed across 22 files in separate processes, with no skipped cases in the selected runs. The isolated pinned inventory test passed separately. The timing repeats above are excluded from this test count.

| Check group | Tests passed | Coverage |
|---|---:|---|
| Offline measurement and Stage 9–10 | 148 | 26 new diagnostics, 62 reference publication, 51 reference evaluator, 9 materializer |
| Stage 12 capture and pacing | 187 | 32 segment and 24 pacing benchmark tests, 6 admission, 23 history, 11 pipeline, 8 sampling, 76 scheduler and 7 publication |
| Workload, parallel layout, pilot and calendar | 57 | 8 family, 7 layout, 25 pilot, 17 runtime scenarios |
| Delivery and recovery | 41 | 21 production rehearsal, 6 reconciliation, 4 operator, 3 file trial, 6 oversized and 1 high fan-out |

The [fan-out test](../tests/test_delivery_v01.py) retained a 60,000-character value and leading zeros, checked 1,026 original rows and mapped 1,025 occurrences to a shared execution. Oversized singleton, restart, retry, backoff, timeout, unresolved delivery, altered evidence, incomplete publication and seal checks apply to synthetic paths. The selected tests supplement [earlier recovery and independent review](STAGE12B_HISTORY_AND_STORAGE.md#recovery-and-independent-review). Static checks covered the seven modified or new Python diagnostic and test files.

**Boundary.** These are local engineering checks with separate verification of Git content and logical outputs. No new non-author sign-off or approval of a site release is implied. Local diagnostics, experiments and working documentation are excluded from the pinned package. The candidate still needs the site checks and independent decisions specified in [B01 and following](../docs/runbooks/PIPELINE_SPEED_CHECKLIST_EN.md). A changed runtime needs a fresh review, exact published revision and applicable permissions before site use.

## Reproduce the local measurements

From the repository root use the two documented Mac environments, including the native parser, in the [offline test setup](../docs/EXECUTION.md#running-the-tests). Set `V01_ENV` and `V01_GEO_ENV` as documented there. For the Stage 9 publication test only, set `STAGE09_PYTHON` to an interpreter satisfying the frozen runtime tuple with the project dependencies. Confirm that the test passes. A skipped case provides no timing evidence. Run sequentially on an otherwise idle machine. No data paths, network destinations or real workload arguments are needed. Long segment trials can each take many minutes. Preserve failed trials as failures.

```bash
set -eu
umask 077
export PROJ_NETWORK=OFF PROJ_DATA="$V01_GEO_ENV/share/proj"
export PYTEST_DISABLE_PLUGIN_AUTOLOAD=1
export PYTHONPATH="src:scripts:tests:$V01_ENV/lib/python3.14/site-packages:$V01_GEO_ENV/lib/python3.14/site-packages"
.venv/bin/python -B scripts/offline_speed_matrix.py
.venv/bin/python -B scripts/stage10_lookup_trial.py
.venv/bin/python -B scripts/stage10_lookup_trial.py --publication
.venv/bin/python -B scripts/offline_readback_trial.py
.venv/bin/python -B scripts/stage12_workload_rehearsal.py
for i in 1 2 3
do
  "$STAGE09_PYTHON" -B -m pytest -q -p no:cacheprovider -s tests/test_offline_speed_profile.py::test_reference_publication_timing
done
rate_trial() {
  .venv/bin/python -IB scripts/stage12b_rate_benchmark.py --sampled --page-entries 512 "$@"
}
for n in 30 120
do
  for size in 0 2 5
  do
    rate_trial --count "$n" --features "$size" --delay-ms 50 --rate 60 --slots 4
  done
done
for delay in normal slow
do
  set --
  if [ "$delay" = slow ]
  then
    set -- --slow-scan
  fi
  rate_trial --count 30 --features 2 --delay-ms 20 --rate 40 --slots 2 "$@"
  rate_trial --count 120 --features 5 --delay-ms 100 --rate 60 --slots 4 "$@"
done
rate_trial --count 1200 --features 2 --delay-ms 50 --rate 60 --slots 4 --segment-window
rate_trial --count 1200 --features 5 --delay-ms 50 --rate 60 --slots 4 --segment-window
```

Use the unmodified runtime behavior for the empty-response control. The rejected encoder is absent. The local mailbox observation was added after the initial control and encoder comparison. Repeating the commands measures the current instrumentation. Repeat matched controls three times for range estimates. Keep [individual test modules](../tests/test_offline_speed_profile.py) in separate processes.
