# Reports and evidence

Use this index to check a result or trace its review. For the current delivery
scope and open work, start with the [project handover](../HANDOVER.md).

| Question | Read |
|---|---|
| Which stages are accepted? | [DEVELOPMENT reports](development/README.md) |
| Where are the exact aggregate counts? | [Frozen summaries for Stages 0–8](generated/README.md) |
| Did an independent reviewer pass the candidate? | [Independent review index](../review/README.md) |
| What can I run and inspect now? | [Synthetic quickstart](../README.md#offline-quickstart) |
| What does the two-file pilot contain? | [Offline source-file pilot](#offline-source-file-pilot) |
| What limits throughput across the pipeline? | [Offline performance review](OFFLINE_SPEED_REVIEW.md) · [Performance checklist](../docs/runbooks/PIPELINE_SPEED_CHECKLIST_EN.md) |
| Where did synthetic retrieval spend time? | [Pacing and public coordinator](STAGE12_RATE_BENCHMARK.md) · [Stage 12B baseline](STAGE12B_RATE_BENCHMARK.md) · [1,200-request trial](STAGE12B_HISTORY_AND_STORAGE.md) |
| How will ranking and matching be evaluated? | [Proposed joint protocol](../docs/stages/STAGE13_14_EVALUATION_PROTOCOL.md) · [Synthetic review forms](../docs/stages/stage14/OFFLINE_REVIEW.md) |

## Accepted evidence

DEVELOPMENT Stages 0–11 and the Stage 12A catalogue are accepted in their
recorded scopes. Production acceptance covers Stages 0–1 only. A passing
synthetic example provides engineering evidence, with real accuracy and
scientific acceptance still requiring their own evaluation.

| Stage | Owner decision | Independent evidence |
|---|---|---|
| 0–8 | [Stage reports](development/README.md) and [nine machine summaries](generated/README.md) | Review findings are linked from each report |
| 9 | [Acceptance and limitations](development/stage09.md#owner-acceptance-and-freeze--2026-09-14) | [Final PASS](../review/stage09_independent/FINAL_REVIEW.md), 100 artifact checks |
| 10 | [Acceptance of the remediated candidate](development/stage10.md) | [Final rereview PASS](../review/stage10_independent/FINAL_REREVIEW.md), 281 checks |
| 11 | [Separate owner acceptance](../docs/stages/STAGE11_OWNER_ACCEPTANCE.md) | [Final PASS](../review/stage11_independent/FINAL_REVIEW.md), 124 checks |
| 12A | [Acceptance identity](../HANDOVER.md#stage-checklist) | All five input passes, reconciliation, sealed publication and independent reopening |

Stages 9–11 use stage-specific review records and have no paired generated
acceptance JSON. The Stage 11 [candidate report](development/stage11.md)
retains its earlier unaccepted status. Read the later owner decision first.
Historical failures and candidate-era stop instructions remain dated evidence.

## Engineering checkpoints

These Stage 12A checkpoints concern the existing DEVELOPMENT catalogue.
Job links identify exact source revisions. Receipts and row-level artifacts
remain in controlled storage.

| Goethe job | Recorded result | Boundary established |
|---|---|---|
| [1829328](https://github.com/AmirDonyadide/Geocoding-Pipeline/commit/fd60ff699fe4b9832bf4173605c316370dbc3f7d) | Relation checks passed | All 12 frozen counts, integrity, foreign keys and both directions of membership, occurrence and stratum comparisons matched |
| [1829359](https://github.com/AmirDonyadide/Geocoding-Pipeline/commit/176bd46397931c1f8a0f1cd56297da787fea7d6a) | Timed out | Input pass 4 was incomplete, with no final reconciliation receipt, publication or reopening |
| 1830774 | Cancelled before start | No compute time or nodes allocated |
| [1830962](https://github.com/AmirDonyadide/Geocoding-Pipeline/commit/f9252216fa2ade96842daf1d7491097647a89f6b) | Stage 12A accepted | Complete catalogue and lineage for 35,000 DEVELOPMENT rows and 105,805 planned requests |

## Offline source-file pilot

[Job 1829317](../docs/V0_1_COLLEAGUE_HANDOFF.md) verified two complete files
with **148,582 cleaned rows**. Reopening added zero logical records. The
pilot made **zero geocoder calls**.

| Unit | Count | Interpretation |
|---|---:|---|
| Source rows with requests | 52,657 | Awaiting retrieval |
| Source rows without an eligible query | 95,925 | Country missing, originals retained |
| Row-to-request links | 101,239 | Standard and native representations can both contribute |
| Distinct planned requests | 75,469 | No request shared across these two files |

This separate pilot contains cleaning and request plans. Its counts cannot
be combined with the DEVELOPMENT benchmark or used to select retrieval depth.

## Synthetic scale and recovery

At revision `02a079aad7a7` the reviewed Mac implementation passed 451 checks.
The [four-file exercise](../cluster/goethe_nhr/README.md#offline-candidate-trial)
used invented data. Counts are specific to those workloads.

| Exercise | Observation |
|---|---|
| Diverse inputs | 10,000 rows, 10,001 representation links, 9,999 requests and 79 response partitions |
| Returned features | 19,996 features produced 19,998 candidate associations |
| Interrupted delivery | Recovery reused 60 of 80 committed output chunks without repeating captures |
| Mixed inputs | In 600 rows, 149 of 283 requests were shared across files |

These figures do not estimate SAFE capacity or production throughput.

## Offline scoring

The [scoring walkthrough](../docs/stages/STAGE13_OFFLINE_IMPLEMENTATION.md)
and [paired evaluator](../docs/stages/STAGE13_OFFLINE_EVALUATION.md) show how
to inspect ranking changes using invented labels. The
[grouped study](../docs/stages/STAGE13_SYNTHETIC_DECISION_STUDY.md) also
exercises calibration reuse, direct retrieval and blinded review.
Real DEVELOPMENT ranking improvement remains unmeasured. Stage 14 owns final
matching, geographic granularity and abstention.

## Reporting boundary

Git contains sanitized aggregates and provenance. Protected rows, source
filenames, stable row identities, credentials and arbitrary response payloads
stay in controlled storage. [Reporting rules](../docs/DEVELOPMENT_REPORTING.md)
define the fixed review subset and allowed summaries. Original reports and
failed attempts retain their exact identities and historical context.
