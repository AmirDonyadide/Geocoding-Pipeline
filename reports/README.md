# Reports

Start with the [DEVELOPMENT stage index](development/README.md) for accepted
scientific results. For later work, the [progress index](../docs/DEVELOPMENT_PROGRESS.md#current-checkpoint)
distinguishes engineering checks from owner acceptance.

## Accepted evidence

| Evidence | Location | Coverage |
|---|---|---|
| Authoritative human reports | [development/](development/README.md) | Accepted DEVELOPMENT Stages 0–11; Stage 11 has a separate acceptance record and preserved candidate report |
| Frozen machine summaries | [generated/](generated/README.md) | One sanitized JSON summary per Stage 0–8 |
| Independent Stage 9 review | [Final review](../review/stage09_independent/FINAL_REVIEW.md), [evidence JSON](../review/stage09_independent/REVIEW_EVIDENCE.json) | Preserved review harness, findings and aggregate checks |
| Independent Stage 10 rereview | [Final rereview](../review/stage10_independent/FINAL_REREVIEW.md), [evidence JSON](../review/stage10_independent/REREVIEW_EVIDENCE.json) | 281 checks passed, zero candidate defects; prior failed review preserved |
| Independent Stage 11 review | [Final review](../review/stage11_independent/FINAL_REVIEW.md), [evidence JSON](../review/stage11_independent/REVIEW_EVIDENCE.json) | 124 checks passed, zero candidate defects; failed harness job 1789589 preserved separately |

Stage 9's [owner acceptance record](development/stage09.md#owner-acceptance-and-freeze--2026-09-14)
binds its exact frozen identities; it has no paired `generated/stage09.json`.
Stage 10's [owner acceptance record](development/stage10.md) binds the remediated
candidate and final rereview; it has no paired `generated/stage10.json`.
Stage 11's [owner acceptance record](../docs/stages/STAGE11_OWNER_ACCEPTANCE.md)
binds the unchanged candidate and passing fresh independent review; it has no
paired `generated/stage11.json`.

Reports retain accepted facts and historical failures. Later-stage stop/status
statements describe their original checkpoints, not the current repository.

## Engineering checkpoints

The following records describe Stage 12A work on the existing DEVELOPMENT
catalog. A successful relation check covers part of the acceptance criteria.

| Goethe job | Recorded result | What the result establishes |
|---|---|---|
| [1829328](https://github.com/AmirDonyadide/Geocoding-Pipeline/commit/fd60ff699fe4b9832bf4173605c316370dbc3f7d) | Relation checks passed | All 12 frozen counts matched. SQLite integrity, foreign keys and both directions of the membership, occurrence and stratum comparisons passed. |
| [1829359](https://github.com/AmirDonyadide/Geocoding-Pipeline/commit/176bd46397931c1f8a0f1cd56297da787fea7d6a) | Timed out | The fourth of five accepted-input passes was incomplete. There was no final reconciliation receipt, sealed publication or independent reopening. |
| 1830774 | Cancelled before start | No compute time or nodes were allocated. |
| [1830962](https://github.com/AmirDonyadide/Geocoding-Pipeline/commit/f9252216fa2ade96842daf1d7491097647a89f6b) | Pending at submission, 15 December 2026, 21:52 UTC | One replacement with a 47-hour shared application deadline and a 48-hour scheduler limit. This records submission only. |

Job links identify the source revisions. Scheduler receipts and row-level
artifacts remain in controlled storage. Verify final accounting, complete
reconciliation, the seal and the independent reopening receipt before
claiming success. This table is a dated snapshot.

## Offline source-file pilot

[Job 1829317](https://github.com/AmirDonyadide/Geocoding-Pipeline/blob/af38550cac0a2f620d0f7247bc5cf339e5c8b243/docs/V0_1_COLLEAGUE_HANDOFF.md)
verified both complete files, **48,582 + 100,000 = 148,582 rows**. Resuming the
closed run added zero logical records. The pilot made **zero geocoder calls**.

| Unit | Count | Interpretation |
|---|---:|---|
| Source rows with requests | 52,657 | Awaiting retrieval |
| Source rows without an eligible query | 95,925 | Country missing, originals retained |
| Row-to-request links | 101,239 | Standard and native representations can both contribute |
| Distinct planned requests | 75,469 | No request was shared across the two files |

The first two rows account for the entire input. Link and request totals
measure different things. No candidate coordinates were obtained in this pilot.

## Offline scoring

The [worked example](https://github.com/AmirDonyadide/Geocoding-Pipeline/blob/af38550cac0a2f620d0f7247bc5cf339e5c8b243/docs/stages/STAGE13_OFFLINE_IMPLEMENTATION.md)
illustrates how evidence can change Pelias rank. The [paired evaluator](https://github.com/AmirDonyadide/Geocoding-Pipeline/blob/af38550cac0a2f620d0f7247bc5cf339e5c8b243/docs/stages/STAGE13_OFFLINE_EVALUATION.md)
separates retrieval coverage from ranking quality. Its labels are synthetic.
There is no measured DEVELOPMENT ranking improvement or final-match decision.

## Reporting boundary

Only sanitized aggregates and provenance belong in tracked reports. Protected
rows, source filenames, stable row IDs, credentials and arbitrary payloads stay
in controlled storage. Ignored per-run execution reports are distinct from these
committed acceptance summaries. Superseded reports remain in Git history.
