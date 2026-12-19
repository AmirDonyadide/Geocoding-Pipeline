# SAFE Geocoding Pipeline | Team handover

**16 December 2026 · Engineering snapshot for review**

We want to assess environmental exposure at the physical locations of companies
and facilities. A geocoder can return a city centre for a company address. That
is why we keep the original address, the alternative results and the evidence
for each rank. **No coordinates in this handover are cleared for exposure analysis.**

| If you want to… | Use this |
|---|---|
| Review how addresses become search requests | [Accepted stage reports](reports/development/README.md) and [request identities](docs/stages/STAGE11_OWNER_ACCEPTANCE.md) |
| Try a working example without data access | [Run the offline example](#run-the-offline-example) below |
| Review the two real files | [Controlled inspection instructions](docs/V0_1_COLLEAGUE_HANDOFF.md) for authorized colleagues |
| Review how we will measure quality | [Scoring rules](docs/stages/STAGE13_SCORING_CONTRACT.md) and [proposed evaluation plan](docs/stages/STAGE13_DEVELOPMENT_PREREGISTRATION.md) |
| Check the handover checkpoint | [Cluster work](#current-cluster-work) and [remaining decisions](#remaining-decisions) |

## What has been processed

- **Production.** The accepted inventory and ingestion cover 1,411 files and
  141,048,582 rows. Full production processing after Stage 1 is outstanding.
- **Research benchmark.** The fixed benchmark comes from the earlier 1,405-file
  population. We use 35,000 DEVELOPMENT rows. The other 15,000 HOLDOUT rows stay
  sealed for a future independent evaluation. Stages 0–11 are accepted on DEVELOPMENT.
- **Separate two-file pilot.** Job `1829317` verified 48,582 + 100,000 = 148,582
  cleaned rows. Of those, 52,657 had at least one planned search. The other
  95,925 had no country and remained in the output with an explicit reason.
  Alternative address versions produced 101,239 links to 75,469 distinct requests.
  Reopening added no records. No requests were sent to a geocoder. Do not combine
  these counts with the benchmark or extrapolate the missing-country rate.
- **Offline example.** The addresses, responses and judgments are invented.
  It exercises the software and provides no estimate of real-world accuracy.

## Stage checklist

A check mark applies to the named scope. A red circle marks unfinished work.

| Stage | Status and substeps |
|---|---|
| 0 · [Inventory](reports/development/stage00.md) | ✅ Identified files, locked hashes and counted logical CSV records, including quoted multiline values. |
| 1 · [Ingestion](reports/development/stage01.md) | ✅ Preserved original strings and leading zeroes in Parquet. Bound each row to its file and logical record, then reconciled the output. |
| 2 · [Schema](reports/development/stage02.md) | ✅ Retained all 22 incoming fields. Added four indicators for available standard and native address lines. All 35,000 rows remained. |
| 3 · [Cleaning](reports/development/stage03.md) | ✅ Repaired encoding, whitespace and control characters in derived fields. Preserved originals and recorded reasons for changes. |
| 4 · [Case normalization](reports/development/stage04.md) | ✅ Created Unicode lowercase versions, kept scripts separate and checked that a second pass left the result unchanged. |
| 5 · [Reconstruction](reports/development/stage05.md) | ✅ Built standard and native address variants while retaining contributing lines. No fixed meaning was assigned to line numbers. |
| 6 · [Exact duplicates](reports/development/stage06.md) | ✅ Reduced 69,747 address occurrences to 51,779 distinct candidates. Retained every link to its source. |
| 7 · [Parsing](reports/development/stage07.md) | ✅ Used libpostal to identify possible components, preserved their order and recorded warnings and empty parses. Parser output remains evidence. |
| 8 · [Evidence index](reports/development/stage08.md) | ✅ Indexed components and linked each address version, including shared candidates, back to its source. Verified the saved result by reopening it. |
| 9 · [Reference checks](reports/development/stage09.md) | ✅ Compared available country, subdivision, locality and postcode evidence with offline references. Missing coverage remains unresolved. |
| 10 · [Search design](reports/development/stage10.md) | ✅ Evaluated standard, native, structured and permitted alternative searches. Recorded 418,482 decisions and produced 142,677 search hypotheses. |
| 11 · [Request deduplication](reports/development/stage11.md) | ✅ Reduced these to 105,805 distinct planned requests, retaining every source link. This avoids repeating 36,872 equivalent searches if the plan runs once. |
| 12 · [Retrieval](docs/stages/STAGE12_DEVELOPMENT_CALIBRATION.md) | ✅ Both final retrieval paths passed synthetic tests, including storage, reopening and traceability. 🔴 Real catalog acceptance, service checks, authorized calibration, deeper sampling, selection of result depth and final retrieval remain open. |
| 13 · [Ranking](docs/stages/STAGE13_SYNTHETIC_DECISION_STUDY.md) | ✅ Synthetic scoring, blinded review, paired comparisons, group-aware uncertainty and sensitivity checks work. 🔴 Independent real labels, an approved evaluation plan and real-data validation are missing. Weights remain provisional. |
| 14 · [Final location decision](docs/PIPELINE.md#stage-14--final-match-granularity-and-abstention) | 🔴 Proposed. Set precision and acceptance rules, identify usable matches and leave unsupported cases unresolved. The highest-ranked result alone cannot justify a point location. |

## Run the offline example

Use a complete checkout, including the test helpers. Follow [local setup](README.md#local-setup)
in a clean development environment. The example uses fixture responses and
requires no SAFE credentials, Goethe allocation or research data. From the
repository root, use a fresh temporary directory each time.

```sh
umask 077
out="$(mktemp -d)"
PYTHONPATH=src python -m pytest -q -p no:cacheprovider --basetemp "$out" \
  tests/test_stage13_development_handoff.py \
  tests/test_stage13_grouped.py::test_hand_calculated_cluster_example \
  tests/test_stage13_blinded_labels.py &&
printf 'Synthetic results are in %s\n' "$out"
```

Look for the two case directories containing `synthetic-source_rows.csv`.
Treat postcodes as text. Open `synthetic-request_links.csv` to see how each
query relates to its source. Compare the original rank with the new position
in `synthetic-ranked_candidates.csv`. The [output guide](docs/stages/STAGE13_SYNTHETIC_DECISION_STUDY.md)
explains the depth, blinded-review, evaluation and subgroup reports.

Each case preserves three source rows, 24 family links, eight distinct
requests and 14 ranked candidates. One source has no query. One issued
fixture query returns no candidates. Those outcomes have different meanings.
The example uses five results for calibration and twelve for a deeper check.
One path reuses eligible observations at five. The other requests three
directly. These choices test software behavior. They set no operational limit.
All three rows form a single connected group, so this example cannot support
a statistical interval. A separate artificial multi-group case checks the
calculation against a known answer.

## Current cluster work

This section records the status at handover. Consult the authorized terminal
record for any later outcome.

As of **16 December 2026, 13:14 CET**, Goethe reported job `1830962` queued
for priority. Its estimated start was **17 December at 19:17 CET**, subject
to change. The job receives up to 48 hours after it starts. The application
has 47 hours and reserves the final hour for shutdown and scheduler overhead.
This job verifies the catalog and its source links offline. It sends no
addresses to Pelias.

The retained catalog passed its internal relation checks. The prior run
reached the fourth of five source checks before its 12-hour-15-minute limit.
It produced no final reconciliation receipt or sealed artifact. The replacement
reuses that catalog and must finish all five checks, publish a new sealed
copy and verify it through an independent read-only reopen. A successful
scheduler exit alone cannot establish acceptance.

The [pinned 48-hour launcher](https://github.com/AmirDonyadide/Geocoding-Pipeline/blob/f9252216fa2ade96842daf1d7491097647a89f6b/cluster/goethe_nhr/stage12a_reconcile_retained.sbatch)
and the [prior job history](reports/README.md#engineering-checkpoints)
identify the original execution. Use its recorded revision for verification.
The repository merge makes no decision about the job outcome.

## Remaining decisions

1. **Catalog.** Confirm the terminal result, complete reconciliation,
   source identities, seal and independent readback before accepting Stage 12A.
2. **Retrieval.** Confirm current service behavior, response rules and
   permission for protected transfer and query logging. Separately authorize
   the exact workload, resources and service window. Calibrate on DEVELOPMENT,
   inspect deeper results on the specified sample and test repeatability.
   Ten and forty are conditional planning values. The final depth is undecided.
   Reuse eligible evidence only when the chosen depth matches calibration.
   Otherwise run the complete workload at the selected depth. Restore every
   source link, publish and reopen the final evidence.
3. **Ranking.** Approve the evaluation plan and obtain independently adjudicated
   DEVELOPMENT labels. Measure separately whether a correct candidate was
   returned and how well the scorer ranked it. Keep related records together
   when estimating uncertainty. Check sensitivity to individual scoring rules
   and differences across countries, scripts and address completeness.
4. **Use in research.** Agree on acceptable spatial precision for each use case.
   Preserve coarse matches and unresolved cases as separate outcomes. Final
   point-level use requires a reviewed Stage 14 decision. Full production
   execution and final HOLDOUT evaluation retain separate approvals.

**Feedback requested.** Review the missing-country policy, the distinction
between a missing candidate and a ranking error, and the minimum precision
your analysis needs. Share only synthetic examples or approved aggregates.
Keep protected addresses, row identifiers, credentials and real responses
out of GitHub and Slack.

## Reproducibility notes

This snapshot combines the [delivery documentation](https://github.com/AmirDonyadide/Geocoding-Pipeline/commit/9676037d7552000d4ab5b9aa868073926a886e81)
with the offline study at `7c7013195453ddf7fb719ccb3e4704f9523681dc`.
The original [accepted stage records](docs/stages/README.md) retain their
historical scope. The [validation notes](docs/EXECUTION.md#local-safe-validation)
explain two pre-existing branch differences. The frozen Stage 10 inventory
and the historical additions-only Stage 12 check still flag the downstream
changes. Their requirements have been preserved. This handover grants no
production, protected-data or service access.
