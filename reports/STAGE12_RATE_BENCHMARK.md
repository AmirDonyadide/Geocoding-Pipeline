# Stage 12 rate benchmark

20 December 2026 · Local synthetic diagnostic · Darwin arm64 · Python 3.14.7

The pacing clock delivered **39.77 and 59.30 ticks/s** at targets of 40
and 60. The fastest median active capture rate in the 50 ms trials was
**21.42 durable responses/s**. No SAFE request was sent. No throughput
for SAFE, Goethe or production has been established.

## Results

These are column medians over three executions of each setting. The isolated
clock used 60 ticks per trial. Each campaign used 30 invented requests with
a 50 ms response delay. Two and four denote concurrent operation slots
shared by the entire coordinator.

| Target/s | Slots | Write starts/s | Durable/s | Whole run/s | Slot p95 (ms) |
|---:|---:|---:|---:|---:|---:|
| 40 | 2 | 24.63 | 19.33 | 10.91 | 71 |
| 40 | 4 | 24.33 | 19.00 | 10.75 | 71 |
| 60 | 2 | 23.15 | 18.23 | 10.57 | 87 |
| 60 | 4 | 28.15 | 21.42 | 11.52 | 86 |

At two slots, raising the target from 40 to 60 did not improve the
median. At 60 with four slots the three active rates were 20.362, 21.905
and 21.415/s. These short trials do not establish sustained capacity.

The following single runs test sensitivity to latency and workload size.

| Target/s | Slots | Requests | Added delay (ms) | Write starts/s | Durable/s | Whole run/s |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2 | 6 | 50 | 0.99 | 1.15 | 1.07 |
| 20 | 2 | 30 | 50 | 13.03 | 11.43 | 7.61 |
| 20 | 4 | 30 | 50 | 13.38 | 11.73 | 7.85 |
| 20 | 4 | 30 | 0 | 15.96 | 13.54 | 8.50 |
| 40 | 4 | 30 | 0 | 27.14 | 21.39 | 11.14 |
| 60 | 4 | 30 | 0 | 34.85 | 25.36 | 12.08 |
| 60 | 4 | 30 | 100 | 25.89 | 19.21 | 10.58 |
| 60 | 4 | 120 | 50 | 18.18 | 15.25 | 9.37 |

## What was measured

[Reproduce the trials](../docs/runbooks/STAGE12_LOCAL.md#measure-the-stage-12-rate-limiter)
from the local changes based on `4f07b57080947b0a0ce086adae318adf57ba25f5`.
Repeat the 40 and 60 settings three times. Use the same command with the
table's delay, request count and slot count for each sensitivity test.

- The timer uses monotonic nanoseconds and rounds each interval up. The
  minimum gaps at 40 and 60 are 25,000,000 and 16,666,667 ns. A late
  start or write return resets the spacing origin. A delay earns no burst.
- The [benchmark](../scripts/stage12_rate_benchmark.py) drives the existing
  public V2 exploratory coordinator. It repeats a fixed public fixture with
  a single-result limit and injects an empty feature collection. It exercises
  local admission, durable attempts, validation, journal and closure. It uses
  synthetic authority and resource inputs. No DNS, TLS, server, real
  candidate processing or protected monitoring costs are measured.
- Write rate equals the number of gaps divided by elapsed time from first
  to last simulated write. Every gap was checked. The active rate uses
  validated durable responses over the block reporting interval. Whole-run
  rate includes campaign setup, closure and report readback. The first
  request needs no initial delay, so on a six-request trial a count divided
  by elapsed time can exceed the nominal rate even with correct spacing.
- Only immutable bytes for the 64 fixed public fixtures are reused. The
  fixture digest still matches the pinned corpus. Mutable caller objects
  are independent. Work manifests and receipts are read and checked anew.
- In a separate instrumented 120-request repeat, the 120 full manifest
  checks took 1.50 s cumulatively. Each check reads every original twice,
  giving 28,800 work-file reads at 120 requests. The audit also reopened
  attempts 958 times. Timings can overlap. This explains part of the drop
  with larger blocks and warrants measuring storage and audit cost on site.

## Verification

The measured set contains 7 clock trials and 20 campaigns with 666 simulated
requests. All 420 timer ticks and all campaign writes respected the minimum
gaps. All campaigns recorded complete resource sampling. An independent
integer calculation matched 100,000 deadline transitions. The 64 fixtures
matched the baseline as decoded objects and canonical bytes. Verification
of all 38 Stage 12 descriptors in the selected public and sampling sets passed.

The 14 selected Stage 12 test modules passed 720 tests. The sandbox denied
the original loopback listener. In a separate process, an anonymous socket
pair replaced TCP setup in the test harness and all 23 transport assertions
and test cases passed. This does not verify TCP or TLS connectivity.
Ruff and strict mypy passed on the nine changed Python files.

## Service boundary

The legacy probe starts at 1 request/s. The existing public qualification
wrapper separately supports a capability check followed by 20 and 40
under a reviewed two-connection configuration. Its advance-to-40 test
requires an eligible passing block, full slot p95 at most 50 ms and peak
writer wait at most 25 ms. All exploratory results here are ineligible.

Keep the current approval and recovery gates. A live test needs the exact
reviewed revision, authorized public workload, current operator window,
service and logging permissions, and Goethe job authorization. A 60/s or
four-slot public run additionally needs a reviewed configuration successor,
resource evidence and an explicit progression decision. Do not select
production rates from these trials or multiply the limit across workers.
