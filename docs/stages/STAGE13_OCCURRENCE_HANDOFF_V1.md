# Stage 13 synthetic occurrence handoff v1

[Adopted scoring](STAGE13_SCORING_CONTRACT.md) · [D094](../DECISIONS.md#d094--geocode-the-supplied-address) · [S14.2 adoption](stage14/S14_2_ADOPTION_V1.md)

## Local use

This archival walkthrough requires the original producer checkout and
its matching interpreter and evidence. Its runtime fingerprint covers
the Python sources. Do not substitute current code for those historical
pins. To generate and replay both branches on the current checkout, use
the [registered score tests](STAGE13_REGISTERED_SCORES.md#running-the-tests).

Set `E` to the original private
Prompt 19 evidence root and `PY` to the absolute project Python. Both examples
are pinned to their original paths. All output and scratch go outside the
originals. The parent must be private. No endpoints, credential access, new
Stage 12 run, real input mode or automatic continuation are available.

```sh
umask 077
OUT="$(mktemp -d)" && OUT="$(cd "$OUT" && pwd -P)"
A=5723e02b8a1c9e563267048086eddbaacfefc90c7752e517c62f12c572b59c9d
B=f94bd11cdab740419c26c00acba85a15903c50c0115c782582e73e871e3ea786
"$PY" -IB scripts/stage13_offline.py run "$E/final6" "$OUT/direct" --checkpoint "$A"
"$PY" -IB scripts/stage13_offline.py run "$E/final100" "$OUT/reuse" --checkpoint "$B"
cat "$OUT/direct/summary.md" "$OUT/reuse/summary.md"
```

Record each final `verified` digest separately as `DA` and `DB`. A directory's
own seal cannot supply a trusted pin. Recompute from the original publication
before using a new result as an input.

```sh
"$PY" -IB scripts/stage13_offline.py verify "$E/final6" "$OUT/direct" --checkpoint "$A" --pin "$DA"
"$PY" -IB scripts/stage13_offline.py verify "$E/final100" "$OUT/reuse" --checkpoint "$B" --pin "$DB"
PYTHONPATH=src:scripts "$PY" -B - "$OUT/direct" "$A" "$DA" <<'PY'
from pathlib import Path
from sys import argv
from stage13_handoff import read_occurrence
key = ("invented_0.csv", 1, bytes.fromhex("2f080f972ab6dcc0fff052d7b6b8678f3a98c9442e5ac2672edf3cc95d0f9cb2"))
record = read_occurrence(Path(argv[1]), argv[2], argv[3], key)
print(record["status"], [(r["position"], r["feature"]["rank"], r["score"]) for r in record["ranking"]])
PY
```

The checkout scripts are outside the original source fingerprint. They run
the unchanged Stage 12 verify action with its exact runtime check and attach
a row observer to the CSV export sink. The observer drains the existing B2
scorer once and forwards every row. The original exporter still has to match
the retained export. All three upstream reopen calls, the final reader,
lineage and post-stream inventory checks must succeed. The new manifest pins
the checkout scripts, scorer and policy independently. Keep the original
projection, software and externally recorded digests together.

A new output directory is exclusively reserved. Each file is private and
synced, and the final seal is exclusive. A missing, partial or mismatched
seal is incomplete. Keep failed attempts. Restart from the same verified
Stage 12 pin into a fresh output directory. If interruption followed the
provisional pin and a complete seal exists, run full verify with the
independently retained pin. Recovery grants no new access.

## Physical contract

`STAGE13_SYNTHETIC_B2_OCCURRENCES_V1` uses canonical compact UTF-8 JSON with
sorted keys, LF termination, no nonfinite floats and lowercase hex binary
fields. A SHA-256 covers the exact bytes of each deterministic file, including
the LF. The external pin covers `manifest.json`. Its `files` maps each payload
to bytes and SHA-256. `_COMMITTED` contains the 64 ASCII characters of that
pin. The manifest also contains version, checkpoint, stage12_runtime, software,
counts and binding. Exact field types and nullability follow
[the integrated input map](stage14/UPSTREAM_COMPATIBILITY.md), sections A
(shared and B2), and the underlying Stage 8–12 schemas. Raw source and
response artifacts remain behind these bindings.

| File | Grain and content |
|---|---|
| occurrences.jsonl | One LF record per R in verified B2 stable-ID order, including empty rows. `source` is the complete Stage 8 source map including provider id and content digest. `representations` is the same occurrence's Stage 6 row map with both texts, masks and exact IDs. `status` and `link_counts` distinguish no query, empty and returned. |
| Within each occurrence | `links[]` holds every full family decision, context, reason, lineage, hypothesis, representation, semantic ID, execution, status and materialized upstream channels. `executions[semantic_hex]` retains terminal facts and raw-pack locators. `reference_attempts[]` retains positive and nonpositive attempts, including reference set pointers. |
| ranking[] | Each distinct execution and original rank once per R. `feature` is the complete typed projection including offsets, lengths, raw and response hashes. `query_semantic_id` and `family_decision_ids[]` bind all parent links. `position, score, order, evidence_tie_group, first_deciding_dimension` reproduce the exact order. `values, evidence, independent_reference, convergence` retain the six reductions, assertions, ancestry and reasons. Row `convergence[]` and `agreements` preserve bucket witnesses and role pair outcomes. |
| requests.json | Unique semantic key to Stage 11 core, exact execution and occurrence fanout. The reader returns the applicable subset of cores with the full occurrence, binding and checkpoint. |
| plan.json, labels.json, blinding.json | B2 evaluation plan, occurrence × execution × rank × feature labels and fictional linkage, shuffled presentation, reviews and adjudication. Exclude these files from inference. |
| study.json, groups.json, summary.md | Request and source results, fixed-pool comparisons, availability, grouping, sensitivity, subgroups and concise summary. |

`stage13_handoff.read_occurrence(root, checkpoint, pin, key)` checks the complete
inventory before returning the requested R. R includes the original file,
positive uint64 logical number and 32 original stable-ID bytes within one
snapshot. The name distinguishes byte-identical files. B2's upstream
lineage currently requires unique stable IDs. Do not apply that join to
duplicate-content files. The distinct v0.1 path preserves full R through
identical files. Group such files together through their content digest.
The CLI is limited to the two exact B2 checkpoints. Only these bounded
cases retain compact scoring objects for the existing finite evaluator.
The reader scans one occurrence at a time. Never use fixture limits to
size real processing.

## Scientific interpretation

Primary selection reads family links before scoring. Use eligible standard
Q1 then native Q2. Native-first is a sensitivity. The fictional generator
cycles US, DE and empty US addresses by zero-based index
`2 × (record − 1) + file suffix`. A separate invented map assigns the US
address to US/A and the German address to DE/A. Within these two sealed
fixtures only, synthetic address GIDs ending in `invented-site` and
`invented-other` denote DE/A and DE/B respectively. Exact full keys are
in `stage13_study.GAZETTEER`. This is a declared simulation. No result
establishes that a provider identifier implies entity identity generally.
No company name, postcode match, score, confidence or rank supplies truth.
Two simulated sheets share this map. One scripted disagreement exercises
the bound third-sheet path. These are neither human labels nor independent
real adjudications.

Use `request_level` for occurrence × semantic-request pairs. `source_row_level`
compares primary availability to the union and therefore mixes pools.
Use `paired.within_primary` for fixed primary reranking and
`paired.union_by_semantic_then_pelias` for a fixed union compared to a
constructed semantic-ID then original-rank baseline. No service supplied
a cross-query order. Top-k and reciprocal rank require complete retrieval,
confirmed relevance in both pools and determinate paired metrics. Report no-query, zero,
negative and unresolved cases separately. Repeats retain their ranks.
A tie in evidence may be mechanically broken. A score is ordinal.
Sensitivity removing field points leaves the candidate pool and other
evidence fixed. Removing a role tests availability in a restricted pool.
Neither fixture lost a relevant row when either role was removed. Both projections
share invented entities. Neither a split nor inference across them is valid.

## Stage 14 input reconciliation

| Input or claim | Status | Boundary |
|---|---|---|
| Snapshot, R, original id, both representations and masks, contexts, all decisions and hypotheses | AVAILABLE | Source spine with exact upstream pointers, including no-query rows |
| Final role, N, manifests, policy, observation window and closure, semantic cores, terminal facts | AVAILABLE | Synthetic B2 only. The observation establishes no immutable service index |
| All K, coordinates as returned, hashes, byte locators, raw rank, associations, alternatives | AVAILABLE | Raw frames remain in the original pinned projection |
| Score, order, tie, deciding comparison, six reductions, missingness, origin and ancestry, conflicts, reference attempts, suppression, convergence | AVAILABLE | Missing evidence stays explicit. No score cut is authorized |
| Raw geometry and unprojected attributes, lexical precision and null/absence | DERIVABLE | Use the original verified response and feature interval |
| Distinct query outcomes, role sets, pointer tuples and alternative buckets | DERIVABLE | Within the same manifest and exact R only |
| Typed street, civic suffix, unit semantics | AVAILABLE | Separate atomic synthetic controls only. The two original runs have no trusted fine anchors |
| Trusted fine anchors on the original rows | MISSING_REQUIRED | Only for a fine claim. No source authorization for promotion of natural text or parser assertions. Cannot supply from current originals |
| SCOPE, PARENT, ALTERNATIVE, EXCLUSION, authoritative entity keys and vintage | MISSING_REQUIRED | Conditional positive claims need scoped Stage 14 authorities or evidence, outside this scorer |
| EXACT_KEY, METHOD, CONTROL, UNCERTAINTY and REUSE | MISSING_REQUIRED | Conditional precision or use claims need observed address identity, method, controls, geometry errors and frozen reuse membership. Stage 13 cannot supply those facts |
| Further alias, admin and footprint registries | OPTIONAL | Keep disabled until separately validated |
| Real score weights, geographic discrimination, thresholds and positional calibration | EMPIRICALLY_UNVALIDATED | Preregister and measure independently |
| Real final workload and adjudicated labels | MISSING_REQUIRED | Requires authorized DEVELOPMENT evidence, separate from this fixture interface |

## Next engineering boundary

Prompt 22 can consume only the verified synthetic inference fields and
test unresolved states and the S14.2 fictional authority cases independently.
Keep relevance labels and study files out of decisions. Preserve D094,
including cases 01, 19, 22 and 45. No Stage 14 logic runs here.

Future real admission requires the shared site guard, accepted population and
Stage 8–11 lineage, registered accepted Stage 12A original, approved workload,
operational N decision and full final Stage 12 publication. Verify all profiles,
campaign and closure identities, rank and raw evidence, population, complete
map-back and runtime. Reuse the contract and source-first scorer after real
admission and external-memory joins. Freeze independent address labels,
connected tuning and validation groups, scoring policy, subgroup plan, ablations
and statistical criteria before authorized evaluation. See
[preregistration](STAGE13_DEVELOPMENT_PREREGISTRATION.md). Real scoring,
scientific acceptance and release are separate decisions.
