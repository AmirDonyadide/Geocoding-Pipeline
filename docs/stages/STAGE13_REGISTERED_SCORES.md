# Stage 13 registered scores and the Stage 14 feed

**19 December 2026 · Offline, synthetic only.** This record covers the
package that joins a final Stage 12 B2 reader to Stage 13 scoring, publishes
the scores with a literal trace to the original address text and feeds the
reopened publication to Stage 14. It adds no scientific rule, weight, label
or threshold. The [scoring contract](STAGE13_SCORING_CONTRACT.md),
[S14.2](stage14/S14_2_ADOPTION_V1.md) and
[D094](../DECISIONS.md#d094--geocode-the-supplied-address) apply unchanged.
DEVELOPMENT input stays behind the Goethe-NHR guard and an unissued release,
so nothing here permits real execution. See the [pre-admission checks](STAGE13_CONTROLLED_INPUT.md)
and [proposed evaluation protocol](STAGE13_14_EVALUATION_PROTOCOL.md).

## What it does

| Module | Responsibility |
|---|---|
| `scoring_v01/registered.py` | `FinalProjection` admits only a sealed SYNTHETIC final reader whose manifest, N decision, profile and result limit match external pins. `publish` writes `scores.jsonl` and `manifest.json`, regenerates every byte from the original reader, then seals with `_COMMITTED`. `reopen` and `VerifiedScores.rows` repeat that full regeneration on every traversal. The manifest (`stage13_registered_occurrences_v2`) also records sorted totals of each occurrence's source row and score digests. |
| `scoring_v01/source_trace.py` | Checks the Stage 6 original lines of each source row and gives each admitted Stage 8 parser component its literal half-open span in Unicode code points, or no span when it cannot be located exactly. |
| `scoring_v01/trace_join.py` | Attaches those originals to every scored occurrence, including empty representations and rows without a query. Each parser component is compared with the raw Stage 7 array. The occurrence, candidate and component relations are copied once into the private scratch database, sorted and indexed, so per-row lookups stay cheap. |
| `scoring_v01/stream_evaluation.py` | `compare_stream` runs the existing evaluator arithmetic with SQLite joins instead of in-memory maps and sends unit rows to the caller in the original order. |
| `matching_v01/final_input.py` | `registered_feed` drains a reopened Stage 13 publication through a disk-backed inventory, checks source, request, candidate and association totals, recomputes the source and score totals from the packets it received and binds the Stage 13 publication digest into every Stage 14 packet and manifest. |

No-query, zero-result, failed, uncertain and pending outcomes stay distinct
throughout. Every source occurrence is kept and keyed by file, record number
and stable ID. Company metadata travels with lineage only.

The registered path inherits the accepted Stage 1 rule that stable IDs are
unique. Two files with identical content would share stable IDs, so the
trace join refuses them (`DUPLICATE_SOURCE`) before producing any output.
Such files go through the separate per-file delivery path, which keeps every
copy. See the [Stage 13 occurrence handoff](STAGE13_OCCURRENCE_HANDOFF_V1.md).

For blinded review, `VerifiedScores.review_addresses` replays the complete
publication before returning a synthetic address map. Each entry is keyed by
occurrence and the source and score digests. The [Stage 14 review](stage14/OFFLINE_REVIEW.md)
checks that these entries match every packet and the publication pin. The
address map remains separate from the scoring and matching algorithms.

## Safety properties

- Output and scratch paths must be absolute and canonical. They may not lie
  inside, or contain, any original input root, pinned relation, approved
  anchor recorded in the accepted input binding or the Stage 13 publication.
  The anchors cover the Stage 6, Stage 9 and public-pack runs, whose roots are
  not kept elsewhere. The check, and the holdout path check, run before any
  directory is reserved.
- Output directories are reserved exclusively. Files are private (`0600`) and
  synced, and SQLite scratch files are created `0600` before SQLite opens them,
  whatever the caller's umask.
- An interrupted write or replay leaves an unsealed directory. Reopening
  refuses it and publishing into the same directory fails. Keep it for
  diagnosis and publish again into a fresh directory.
- A changed score byte, manifest pin, upstream reader or original line fails
  verification. Stage 14 refuses a source row or score that differs from the
  totals Stage 13 published (`STAGE13_HANDOFF_MISMATCH`). Both sides use the
  same digest function, so the totals catch changes made inside the Stage 14
  boundary. Links, executions and reference attempts are outside them.
- The three SQLite stores of this package (the Stage 13 inventory, the Stage
  14 receipt and the streaming evaluator) keep temporary data in memory and
  read the setting back, failing if SQLite ignores it. A test records every
  statement they run and refuses any plan that needs a temporary sort, an
  automatic index or a materialized subquery, which keeps memory bounded.

## Running the tests

Stage 14 needs pyproj. On the development Mac, combine the project and
geographic environments as described in the
[Stage 14 walkthrough](STAGE14_OFFLINE_IMPLEMENTATION.md#operator-walkthrough).
Keep the checkout, including its Git revision and Python sources, unchanged
until the independent reopen finishes. Stage 14 checks the implementation
digest again at that point.

```sh
umask 077
geo="${V01_GEO_ENV:?}"; project="${V01_ENV:?}"
export PROJ_NETWORK=OFF PROJ_DATA="$geo/share/proj"
export PYTHONPATH="src:scripts:tests:$project/lib/python3.14/site-packages:$geo/lib/python3.14/site-packages"
"$project/bin/python" -m pytest -q tests/test_stage13_source_trace.py \
  tests/test_stage13_trace_join.py tests/test_stage13_stream_evaluation.py \
  tests/test_stage13_score_recovery.py tests/test_stage13_sqlite_scratch.py \
  tests/test_stage14_registered_evidence.py tests/test_stage13_controlled_input.py \
  tests/test_stage13_review_protocol.py tests/test_stage14_review_evaluation.py
"$project/bin/python" -m pytest -q tests/test_stage13_registered.py \
  tests/test_stage13_development_handoff.py   # end to end, about 15 minutes
```

## Known limits

- Accumulation in `compare_stream` is bounded. The fixture wrapper reads each
  labels and plan document whole, within its 8 MiB ceiling. A maximum-size
  labels document holds about 21,000 labels and peaks at about 23 MiB while
  parsing (invented data). An evaluation with more labels per document needs
  a streamed label format, decided with the
  [preregistration](STAGE13_DEVELOPMENT_PREREGISTRATION.md).
- The trace join is linear: about 1.2 ms per row on invented data, against
  1.7, 8.1 and 19.4 s for 1,000, 4,000 and 8,000 rows before the indexed
  copies. Real throughput on the accepted relations is unmeasured.
- Stage 14's whole-packet fingerprint still comes from a first pass over the
  same feed, because only Stage 14 builds the packet. The source and score
  totals are the independent part of the check.
- The Stage 14 spool in `matching_v01/stream.py` and the per-file delivery
  store keep their designed file spill for bounded memory. No statement needs
  a temporary sort (tested), but subquery lists and statement journals can
  still spill, and their size grows with the population. SQLite writes them
  under `TMPDIR`: the quickstart sets it to a private directory, while the
  wrapper passes the caller's value through. Set `TMPDIR` to a private
  controlled directory for every run.
- The trace join leaves its sorted copies of the Stage 8 relations in the
  private scratch database after success. Delete the scratch with the run's
  other controlled working files. Under the 64 MB DuckDB limit, building the
  index needs more memory beyond roughly 400,000 distinct keys, far above
  the 51,779 DEVELOPMENT candidates.
- `FinalProjection.admit` locates the scoring contract relative to a source
  checkout and does not work from an installed package.
- Real use needs the separately authorized Stage 12 retrieval, the accepted
  final projection, independent labels and the
  [preregistered evaluation](STAGE13_DEVELOPMENT_PREREGISTRATION.md).
