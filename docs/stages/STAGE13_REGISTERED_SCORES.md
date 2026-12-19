# Stage 13 registered scores and the Stage 14 feed

**19 December 2026 · Offline, synthetic only.** This record covers the
package that joins a final Stage 12 B2 reader to Stage 13 scoring, publishes
the scores with a literal trace to the original address text and feeds the
reopened publication to Stage 14. It adds no scientific rule, weight, label
or threshold. The [scoring contract](STAGE13_SCORING_CONTRACT.md),
[S14.2](stage14/S14_2_ADOPTION_V1.md) and
[D094](../DECISIONS.md#d094--geocode-the-supplied-address) apply unchanged.
DEVELOPMENT input stays behind the Goethe-NHR guard and an unissued release,
so nothing here permits real execution.

## What it does

| Module | Responsibility |
|---|---|
| `scoring_v01/registered.py` | `FinalProjection` admits only a sealed SYNTHETIC final reader whose manifest, N decision, profile and result limit match external pins. `publish` writes `scores.jsonl` and `manifest.json`, regenerates every byte from the original reader, then seals with `_COMMITTED`. `reopen` and `VerifiedScores.rows` repeat that full regeneration on every traversal. |
| `scoring_v01/source_trace.py` | Checks the Stage 6 original lines of each source row and gives each admitted Stage 8 parser component its literal half-open span in Unicode code points, or no span when it cannot be located exactly. |
| `scoring_v01/trace_join.py` | Attaches those originals to every scored occurrence, including empty representations and rows without a query. Each parser component is compared with the raw Stage 7 array. |
| `scoring_v01/stream_evaluation.py` | `compare_stream` runs the existing evaluator arithmetic with SQLite joins instead of in-memory maps and sends unit rows to the caller in the original order. |
| `matching_v01/final_input.py` | `registered_feed` drains a reopened Stage 13 publication through a disk-backed inventory, checks source, request, candidate and association totals and binds the Stage 13 publication digest into every Stage 14 packet and manifest. |

No-query, zero-result, failed, uncertain and pending outcomes stay distinct
throughout. Every source occurrence is kept, including two files with
identical content. Company metadata travels with lineage only.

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
  verification.

## Running the tests

Stage 14 needs pyproj. On the development Mac, combine the project and
geographic environments as described in the
[Stage 14 walkthrough](STAGE14_OFFLINE_IMPLEMENTATION.md#operator-walkthrough):

```sh
geo="${V01_GEO_ENV:?}"; project="${V01_ENV:?}"
export PROJ_NETWORK=OFF PROJ_DATA="$geo/share/proj"
export PYTHONPATH="src:scripts:tests:$project/lib/python3.14/site-packages:$geo/lib/python3.14/site-packages"
"$project/bin/python" -m pytest -q tests/test_stage13_source_trace.py \
  tests/test_stage13_trace_join.py tests/test_stage13_stream_evaluation.py \
  tests/test_stage13_score_recovery.py tests/test_stage14_registered_evidence.py
"$project/bin/python" -m pytest -q tests/test_stage13_registered.py \
  tests/test_stage13_development_handoff.py   # end to end, about 15 minutes
```

## Known limits

- The source join requires unique stable source identities. Duplicate-content
  files are verified through the Stage 13 ledger and the Stage 14 inventory
  but not yet through a complete registered B2 world.
- Accumulation in `compare_stream` is bounded. The fixture wrapper still loads
  the complete labels and plan JSON, so whole-workflow memory is unqualified.
- `trace_join.attach` scans the original Parquet once per source and
  representation. Replace it with a sorted merge or an index before the
  35,000-row DEVELOPMENT population.
- SQLite may spill temporary files to the system temporary directory rather
  than the controlled scratch. They are private and unlinked at once, but can
  hold source names and record numbers. Point `SQLITE_TMPDIR` at the
  controlled scratch on the execution site.
- `registered_feed` takes the Stage 14 source, score and packet fingerprints
  from a first pass over the same feed. Only the counts come from the pinned
  Stage 13 manifest, so the fingerprints prove repeatability, not independence.
- `FinalProjection.admit` locates the scoring contract relative to a source
  checkout and does not work from an installed package.
- Real use needs the separately authorized Stage 12 retrieval, the accepted
  final projection, independent labels and the
  [preregistered evaluation](STAGE13_DEVELOPMENT_PREREGISTRATION.md).
