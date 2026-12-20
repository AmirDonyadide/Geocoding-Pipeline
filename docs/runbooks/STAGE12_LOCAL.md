# Stage 12 local synthetic run

Use this guide to inspect fixture calibration and retrieval-depth paths.
For the simpler per-file example including scoring and matching, start with
the [main quickstart](../../README.md#offline-quickstart).

Use an isolated checkout with the project development environment, including
pytest. Run from the checkout root. The command accepts no input location or
provider configuration. The directory is a **new output** or the same trusted,
private synthetic run for recovery. Keep the emitted digests separately.
Never use a received directory or a checkpoint discovered by status as trust.

```sh
umask 077
parent=$(mktemp -d "$HOME/Stage12.XXXXXXXX")
run="$parent/example"
python -IB scripts/stage12_offline.py run "$run" --rows 6 --fixture-n 3 --stop-after 1
python -IB scripts/stage12_offline.py status "$run"
# Set PIN to the checkpoint printed by run.
python -IB scripts/stage12_offline.py resume "$run" --pin "$PIN"
# Set FINAL to the verified digest printed by resume.
python -IB scripts/stage12_offline.py verify "$run" --pin "$FINAL"
python -IB scripts/stage12_offline.py run "$parent/reuse" --rows 100 --fixture-n 5
```

The two invented files share requests. Every third row has no query.
The bounded fixture uses 3–500 sources, standard and native representations,
invented reference evidence and simulated observations. The repeated addresses
stress many-to-many map-back. They produce only eight unique requests.
The Stage 10 families, Stage 11 semantic mapping and Stage 12 capture,
validation, calibration, closure, publication and reopening run locally.
The fixture uses the existing synthetic gate, clock and transform. Network
and credential ports are denied. No production port, real catalogue, key,
external endpoint or scheduler context is needed.

Fixture C is 5, T is 12. All eight calibration campaigns must close, including
paired and tail repeats. The depth report must permit the requested fixture
limit. 3 requires a separate complete direct observation. 5 reuses FULL_C.
The synthetic decision is never an operational N. The source-built Stage 13
fixture reader requires the pinned final projection and checks its bindings
and original evidence before and after scoring.

## Measure the Stage 12 rate limiter

Use [the offline benchmark](../../scripts/stage12_rate_benchmark.py) to compare
timer cadence with the throughput of the public coordinator, writer and audit.
The two tests are separate from the calibration example. See the
[measured rates and limitations](../../reports/STAGE12_RATE_BENCHMARK.md).

```sh
umask 077
python -IB scripts/stage12_rate_benchmark.py --ticker-only --count 60
python -IB scripts/stage12_rate_benchmark.py --rate 1 --count 6
python -IB scripts/stage12_rate_benchmark.py --slots 2 --delay-ms 50 --count 30
python -IB scripts/stage12_rate_benchmark.py --slots 4 --delay-ms 50 --count 30
python -IB scripts/stage12_rate_benchmark.py --rate 60 --slots 4 --delay-ms 50 --count 120
```

By default the command runs 20, 40 and 60 in separate trials. Select one
rate with `--rate`. Each trial accepts 4–120 ticks or synthetic requests.
Campaigns accept 2 or 4 slots and a simulated delay of 0–500 ms.
Each line of JSON describes a single trial. The command creates temporary
synthetic evidence, checks the segment seal and report, and removes its
private temporary directory. No input, URL, credentials or live mode are
accepted. A failed trial stops the command. Do not treat earlier lines as
evidence for the remaining rates.

## Time a Stage 12B segment

Run [the offline diagnostic](../../scripts/stage12b_rate_benchmark.py)
from the repository root with the project Python environment. For the
[measured baseline](../../reports/STAGE12B_RATE_BENCHMARK.md) compare
one client at a time in fresh processes. Repeat the pair three times
at 30, then three times at 120. Defaults are 60/s, four slots, 50 ms
and an empty response. Rate is shared across all slots.

```sh
umask 077
python -IB scripts/stage12b_rate_benchmark.py --count 30
python -IB scripts/stage12b_rate_benchmark.py --public-control --count 30
python -IB scripts/stage12b_rate_benchmark.py --rate 40 --slots 2 --count 30
python -IB scripts/stage12b_rate_benchmark.py --features 5 --delay-ms 100 --count 30
python -IB scripts/stage12b_rate_benchmark.py --sampled --count 8
python -IB scripts/stage12b_rate_benchmark.py --sampled --page-entries 64 --count 8
```

The default is the base Stage 12B synthetic profile. The sampled fixture
adds the AP sampling and fresh-history checks. Its default history page
contains up to four entries. Use `--page-entries` only with `--sampled`.
The public V2 control accepts 4–120 requests and empty responses. Both 12B
modes accept 4–1,200 requests, 0, 2 or 5 features, two or four slots and
a constant simulated delay of 0–500 ms. Each trial targets 20, 40 or 60/s.
Start with a small segment. File verification grows faster than request
count. For the [history and storage baseline](../../reports/STAGE12B_RATE_BENCHMARK.md#sampled-stage-12b)
use the sampled profile and repeat trials with identical page size,
slot count, payload and delay. The segment and chain page counters are
subsets of the history snapshot timer.

For sampled trials, compare `storage_reconcile` with these three subtotals.
The harness checks that every sampled start has exactly one fresh scan
and that both elapsed time and counts reconcile before rounding.

- `scan_admitted` counts scans followed by a start.
- `scan_ticket_waiting` counts scans followed by a return without a start
  when a completion ticket was visible on return. This describes the
  observed state. Another safety check may also have prevented a start.
- `scan_other_return` counts the remaining scans without a start.

In the base profile, physical walks occur inside `storage_check`.
A zero `storage_reconcile` count there does not imply zero filesystem work.
Keep other benchmarks and test suites idle during the long trial.

B2 initializes Arrow conversion inside the phase deadline, before
the segment opens. If a trial fails its completion checks, inspect the
Boolean sampling, receipt and report flags when available. Never use
an incomplete trial to calculate a verified rate.

```sh
umask 077
python -IB scripts/stage12b_rate_benchmark.py --sampled --page-entries 512 --count 30
python -IB scripts/stage12b_rate_benchmark.py --sampled --page-entries 512 --count 120
```

The standard sampled fixture has a 100 s clock and 80 s shutdown reserve.
For the 1,200-request **synthetic diagnostic only**, use the fixed 1,200 s
budget below. It retains the full reserve and derives observation, event
and inventory bounds before constructing the plan. The option requires
the sampled profile, exactly 1,200 requests and 512-entry pages. It has
no effect on the service, live configuration or scheduler. Allow about
12.4 GiB of free space for the conservative trial and copy check. Actual
files can be much smaller.

```sh
umask 077
python -IB scripts/stage12b_rate_benchmark.py --sampled --page-entries 512 \
  --count 1200 --rate 60 --slots 4 --delay-ms 50 --segment-window
```

The [baseline and revised full trials](../../reports/STAGE12B_HISTORY_AND_STORAGE.md#full-segment-comparison)
used this fixed window. The same command can still stop at the phase
deadline on a slower or busy host. To validate both large fixture plans
without dispatching simulated requests,
run the following tests.

```sh
python -B -m pytest -q -p no:cacheprovider \
  tests/test_stage12b_rate_benchmark.py::test_full_size_plan_validates_without_dispatch \
  tests/test_stage12b_rate_benchmark.py::test_segment_window_is_exact_and_preserves_sampling_and_reserve
```

The program takes no input path, URL, service credential or live option.
It blocks network, credential and subprocess access during the trial.
Only aggregate JSON is printed on success. A failed trial produces no
rate record. Synthetic files and the local copy stay in the private
temporary directory and are removed on exit. This is separate from the
persistent rehearsal and recovery commands below. Timers overlap. Compare
`durable_rps` during capture and `wall_rps` through report readback.
Copy and synthetic setup times are separate.

## Inspection and recovery

* Progress lines identify the synthetic scope, cumulative elapsed milliseconds,
  retained logical sizes, checkpoint and reopen passes. Peak RSS is in bytes.
  The scratch figure is residual logical storage before cleanup, not peak use.
  Start small and keep disk space available for repeated verification. The
  command checks for 8 GiB free before processing. The existing depth reader
  caps each of sources, semantic requests and map rows at 4,096. A 1,000-row
  fixture in this mix would already need more than 4,096 map rows.
* See `data/b2/depth.json`, `data/b2/segment_*/work_ledger.json` and the optional
  `data/b2/direct` segment. Attempts retain original response bytes and receipts.
  In the printed publication directory inspect `final/manifest.json`,
  `final/_COMMITTED` and `export/{summary.json,sources.csv,links.csv,candidates.csv}`.
  Original provider rank and synthetic scoring position are separate columns.
  Map-back counts include repeated links. A durable zero is a successful query.
  Only a fully verified run emits the final report with all requests successful.
* Stop at a campaign boundary with `--stop-after 1` through `8`, or use
  `--stop-after 0` for the closed observations before final publication.
  Already reached stop targets refuse without starting the next step.
  Resume on the same host path and software with the last retained digest.
  Only one writer may own the directory. Resume checks the inventory and
  identities before opening the catalogue read-only. Changed inputs, an
  interrupted mutable campaign or an ambiguous delivery block continuation.
  Preserve these attempts. Never remove receipts or reissue uncertain requests.
* A failed final publication or reopen leaves its generation separate. Resume
  with the observations-closed digest into a new generation without dispatching
  more requests. After completion use verify only. A complete marker alone is
  insufficient. Capture stdout privately. If the last message is PENDING_MARKER,
  use that provisional pin with verify when its marker exists. Without a marker,
  resume from the observations-closed digest. A provisional pin is never success.
  Verification reconstructs the original projection and compares
  fresh exports in scratch. Status shows unverified metadata only.
* Use a new directory for a new experiment. No synthetic result authorizes
  public or protected retrieval, acceptance, release or transition to Stage 14.
  Earlier Stage 12B release bindings do not transfer to this combined tree.
