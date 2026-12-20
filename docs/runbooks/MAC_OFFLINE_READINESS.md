# Mac readiness for Stages 12B–14

This checklist covers the local changes following `06f827d`. All examples use
invented inputs. The prior [12A acceptance](../../HANDOVER.md#stage-checklist),
raw data, frozen scientific contracts and separate release decisions stand.

| Package | What to verify locally | What still requires real evidence |
|---|---|---|
| M01 · Storage and history | Use the timed trial below. Check one fresh physical scan per admission, history validation, seal, reopening and both copy inventories. | Native storage throughput, monitor behaviour and sustainable rate on the target filesystem. |
| M02 · Calibration continuation | [Continue a completed plan](STAGE12B_OPERATOR.md#continue-after-the-owner-n-decision) without retyping the 334 operations. Preserve the exact prefix. Reuse appends four operations and direct retrieval appends 274. | Reconcile receipts, authenticate the owner decision and review the new bindings. The planner cannot issue grants or choose N. |
| M03 · Final input | [Recheck externally retained pins](../stages/STAGE13_CONTROLLED_INPUT.md) through scoring and Stage 14 replay. Failed publications remain uncommitted. | Authorized registered 12A original and accepted final B2 projection with operational N. The real input path remains closed. |
| M04 · Scoring memory | [Exercise the disk-backed join](../stages/STAGE13_REGISTERED_SCORES.md#m04-local-scalability-verification) with 1,000,001 keys. Compare complete small dossiers with the original implementation. | Size the widest real rows, source views, retained failures and disk headroom before selecting partitions. |
| M05 · Evaluation | [Rehearse a separate untouched reserve](../stages/STAGE13_14_EVALUATION_PROTOCOL.md) alongside the existing joint proposal. Rebuild the assignment from the original linkage and exposure evidence. | Preregister one design before outcomes, obtain independent labels and position controls, and evaluate DEVELOPMENT. HOLDOUT stays sealed. |
| M06 · Delivery | [Recover 1,411 simulated file summaries](PRODUCTION_EXECUTION_PLAN.md#local-rehearsal) and [exercise small actual publications](OPERATOR_REHEARSAL.md). Check the Stage 2 launcher against its CLI without submission. | Production approval, reviewed inputs, filesystem behaviour, recipient scope and independently verified delivery. |

## What the timing includes

From the checkout root with the [local dependencies](../EXECUTION.md#offline-runtime-profile-v1),
run each size separately.

```bash
for n in 30 120
do
  PROJ_NETWORK=OFF .venv/bin/python -IB scripts/stage12b_rate_benchmark.py \
    --sampled --page-entries 512 --count "$n" --features 2 \
    --delay-ms 50 --rate 60 --slots 4
done
```

Each row below is one Mac trial with concurrent regression work. The
transport returns two fictional features. Setup is separate. The rate option
sets a pacing ceiling. These numbers cannot predict Goethe or Pelias capacity.

| Starts | Mean scan ms per admitted start, by third | Durable/s | Through reopen/s | Verified copy ms | Through verified copy/s |
|---:|---|---:|---:|---:|---:|
| 30 | 0.74 / 2.18 / 3.88 | 22.196 | 4.592 | 180.34 | 4.469 |
| 120 | 2.88 / 8.49 / 14.47 | 20.145 | 4.112 | 667.15 | 4.020 |

At 120 starts the 120 required scans cost 1.034 s. Another 17 scans ended
with a waiting ticket. Fresh history took 9.877 s and sealed reopening
9.581 s. Timers overlap. Do not sum them. The 667.15 ms verification path
includes source inventory, local copy and destination inventory of 3,023
files. Each inventory covers names, entry types, lengths and file digests.
The peak RSS through verification is the process high-water mark.

A separate traversal comparison used the same 500 invented attempt
directories and 12 files each, 512-entry pages and ten alternating pairs
against `06f827d`. Median traversal fell from 70.668 to 57.442 ms. Every
ordered name, inode, size and directory flag agreed. The change avoids
constructing a path object per regular file and retains the fresh no-follow
stat and all private-file checks. This measures a single component. Scan cost
still grows with the segment. Keep the [larger historical trials](../../reports/STAGE12B_HISTORY_AND_STORAGE.md)
separate. Sustained 40–60 requests/s remains unproven.

### Does the faster traversal shorten a full run?

Six alternating pairs of fresh history reads over the same 1,440 invented
files produced identical membership and content digests. Median time including
opening and final verification moved from 735.07 to 711.80 ms.

The full workflow showed **no demonstrated speedup**. Three additional pairs
used the 120-start command above with the same benchmark code on the original
and revised sources. Median time through verified copy increased from 31.59
to 33.23 s. The individual ranges overlapped (30.80–32.87 s and 30.29–33.68 s).
All six runs preserved required scans, sampling and reopening. Concurrent
test load and the number of periodic files varied. Keep this as a diagnostic
result and measure the complete path on the deployment filesystem before
making any capacity decision.

## Before a live run

1. Follow the [production readiness checklist](PRODUCTION_READINESS_CHECKLIST.md#2-qualify-the-service-and-site).
   The [previous native inventory](STAGE12B_RELEASE_CANDIDATE.md) identifies
   an earlier revision. Recompute the exact selected package and costs before
   release. Verify registration, runtime, storage, clock, isolation, monitoring,
   custody and permissions on site.
2. Qualify the synthetic diagnostic and its export, then the authorized
   public workload. Review rate and per-window budgets using complete
   measurements. Queue time, validation, copying and readback all matter.
3. Keep transfer, logging, protected workload and scientific decisions separate.
   Complete calibration, repeats and the deeper-tail audit before choosing N.
   Independently verify the final projection, labels and matching results.
4. Follow the [production and delivery plan](PRODUCTION_EXECUTION_PLAN.md)
   only after the applicable decisions. Production remains at accepted Stage 1.
