# DEVELOPMENT progress

**19 December 2026** · The DEVELOPMENT catalogue is accepted. Its 105,805
planned requests have complete links back to 35,000 source records. Real
retrieval, evaluation and distribution of results remain open. See the
[handover](../HANDOVER.md#shortest-route-to-real-work) for remaining work.

## Acceptance by stage

The first two production stages cover 1,411 files and 141,048,582 rows
(`NEW_STAGE0_1411_ACCEPTED` and `NEW_STAGE1_1411_ACCEPTED`).
Production Stage 2 onward has not started. The table covers DEVELOPMENT only.

| Stage | Name | Status | DEVELOPMENT evidence |
|---:|---|---|---|
| 0 | Source inventory | **`STAGE_0_ACCEPTED`** | Benchmark V1 bound to accepted 1,405-file population; [report](../reports/development/stage00.md) |
| 1 | Lossless ingestion | **`STAGE_1_ACCEPTED`** | Stable identity/provenance foundation; [report](../reports/development/stage01.md) |
| 2 | Schema/provenance harmonization | **`STAGE_2_ACCEPTED`** | 35,000 → 35,000; all 22 incoming fields preserved; four structural fields added; [report](../reports/development/stage02.md) |
| 3 | Safe text cleaning | **`STAGE_3_ACCEPTED`** | Jobs `1759269`/`1759272`; exact v1/v2 scientific equality and bounded validation; [report](../reports/development/stage03.md) |
| 4 | Lowercase canonical forms | **`STAGE_4_ACCEPTED`** | Job `1759421`; independent job `1759473`; exact Python `str.lower()`; [report](../reports/development/stage04.md) |
| 5 | Address reconstruction | **`STAGE_5_ACCEPTED`** | Job `1759603`; independent job `1759692`; neutral U+0020 reconstruction; [report](../reports/development/stage05.md) |
| 6 | Early exact deduplication | **`STAGE_6_ACCEPTED`** | Job `1759819`; independent job `1760055`; 69,747 occurrences → 51,779 exact candidates; [report](../reports/development/stage06.md) |
| 7 | libpostal parsing/evidence | **`STAGE_7_ACCEPTED`** | Evidence-only job `1763516`; rereview job `1763656`; no semantic-trust claim; [report](../reports/development/stage07.md) |
| 8 | Lossless address-evidence projection | **`STAGE_8_ACCEPTED`** | Candidate `231cdbf9…`; executable `c04cb972…`; jobs `1764273`/`1764376`; zero candidate defects; [report](../reports/development/stage08.md) |
| 9 | Conservative offline reference evidence | **`STAGE_9_ACCEPTED`** | Executable `3e10ac7c…`; job `1771191`; independent review `a9ae443c…` / job `1772139`; zero candidate defects; [acceptance](../reports/development/stage09.md#owner-acceptance-and-freeze--2026-09-14) |
| 10 | Bounded multi-hypothesis query generation | **`STAGE_10_ACCEPTED`** | Job `1785683`; final independent rereview `1786959`, 281 checks PASS, zero defects; [owner acceptance and freeze](../reports/development/stage10.md) |
| 11 | Global semantic request deduplication | **STAGE_11_ACCEPTED — FROZEN** | Job 1788751; review 1790315, 124 checks PASS, zero candidate defects; [owner acceptance](stages/STAGE11_OWNER_ACCEPTANCE.md), D090 |
| 12A | Catalogue and lineage | **Accepted** | [Job 1830962](../reports/README.md#engineering-checkpoints), five input passes, publication and independent reopening |
| 12 (after 12A) | SAFE Pelias retrieval | **Offline** | [Integration rehearsal](runbooks/STAGE12_14_OFFLINE.md). Calibration, depth selection and final retrieval remain open. |
| 13 | Address evidence scoring | **Offline** | [Synthetic scorer and evaluation](stages/STAGE13_OFFLINE_EVALUATION.md). Real validation remains open. |
| 14 | Geographic match and point quality | **Offline** | [S14.2 implemented](stages/STAGE14_OFFLINE_IMPLEMENTATION.md) on synthetic evidence. Real validation remains open. |

Benchmark V1 contains 35,000 DEVELOPMENT and 15,000 sealed HOLDOUT rows from
the permanent 1,405-file population. The fixed 500-row qualitative subset has
fingerprint
`014f7c1373380b265f34e2ecb76614161b320e2bb972befb8f53994cc5a1dd52`.

## Scope

[D094](DECISIONS.md#d094--geocode-the-supplied-address) limits the pipeline to
cleaning and geocoding supplied addresses. No company-presence verification
is required. The [two-file pilot](../reports/README.md#offline-source-file-pilot)
used a separate population and made zero geocoder calls.

## Working branches

Use `main` in the primary checkout. Prior branch names in historical records
identify the context of each review. Reproduce completed work at its exact
revision. A merged branch grants no execution or distribution permission.

| Milestone | Revision |
|---|---|
| Stage 12 design | `538f320`, frozen at tag `stage12-pelias-topn-retrieval-design-v1` |
| [File-level pilot](V0_1_OFFLINE_PILOT.md) | `d01a65e` |
| [Stage 12A job 1830962](../reports/README.md#engineering-checkpoints) | `f925221` |
| [Stage 13 offline study](stages/STAGE13_SYNTHETIC_DECISION_STUDY.md) | `7c70131` |
| [Reviewed offline candidate](../HANDOVER.md) | `b8a8d0de70795d6844bb27ff6c9ef4fd74a46e6c` |
| Integration of the reviewed candidate into `main` | `becdc3ae601e7e6db7b3ea8c4a0bc5aa304c6d38` |
| [Stage 13 registered scores and Stage 14 feed](stages/STAGE13_REGISTERED_SCORES.md) | `3a3dd128d1ca5b2b64858946c693eaf5b3088cc2` |
| Scaled trace join and Stage 13 → 14 handoff totals | `b5b642915cb8f3e8b3e919efc1a00ceadb1e9b88` |

## Earlier checkpoints

The [September–October job history](history/DEVELOPMENT_CHECKPOINTS.md)
preserves interim findings, unsuccessful attempts and subsequent approvals.
Follow the [Stage 10 decision](history/DEVELOPMENT_CHECKPOINTS.md#accepted-stage-10-checkpoint),
[Stage 11 decision](stages/STAGE11_OWNER_ACCEPTANCE.md) and
[Stage 12 design freeze](stages/STAGE12_DESIGN_FREEZE.md) for their original
scope. Later [12A job outcomes](../reports/README.md#engineering-checkpoints)
establish the catalogue result.
