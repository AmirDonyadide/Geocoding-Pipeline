# Synthetic Stage 14 blinded review

This in-memory preparation tool changes no matching policy and authorizes no real
labeling, data access, service call, cluster job or scientific conclusion. Only Stage 14 `Packet` objects with
`SYNTHETIC_TEST_ONLY` population scope and their occurrence-keyed decisions are
accepted. The tests use invented judgments. No empirical accuracy is claimed. Follow the [validation plan](STAGE14_VALIDATION_PLAN.md)
and the [consolidated evaluation protocol](../STAGE13_14_EVALUATION_PROTOCOL.md)
when planning future authorized review. Source independence requires external
verification in addition to the form's `INDEPENDENT` declaration.

## Prepare and separate the forms

The module is `safe_geocoding_pipeline.matching_v01.review_evaluation`.

```python
presentation, private_map = review_evaluation.prepare(
    packets,
    decisions,  # {original_occurrence_tuple: actual_stage14_decision}
    protocol_sha256=protocol_digest,
    seed=37,
    registered_sources=(scores, fresh_scratch),  # omit for stand-alone examples
    point_targets={
        occurrence: {
            "target": "fictional-building-centroid",
            "epoch": "2026-01-01",
            "crs": "OGC:CRS84",
        }
    },
)
```

For a registered synthetic B2 run, supply the reopened `VerifiedScores` and a
fresh private scratch path. Retrieve the packets with `list(feed.rows())` and
the decisions from the independently reopened Stage 14 publication. The reader
replays all score frames and checks the packet publication, source and score
digests. Each blinded case retains the four original standard lines and four
native lines separately, plus the supplied country, region, city and postcode.
Only the small standalone examples use the fixture's structured address.
The review batch is held in memory. Keep it bounded to synthetic examples.

`packets` and `decisions` must have identical occurrence membership. Each source
occurrence remains a separate anonymous case, including byte-identical copies,
empty pools and no-query rows. The private map binds full source occurrence,
execution/rank/feature identity, packet proof, decisions and presentation. Retain
it with the custodian, away from reviewers. Hash both outputs before review.
Do not share the seed or private map with reviewers.

`presentation.identity_cases` contains supplied geographic address components and
the entire anonymous candidate pool, independently shuffled by source occurrence.
It excludes company metadata, source IDs, split, ranks, confidence, scores,
selection and decisions. Review identity before showing `geometry_cases`, which
contains anonymous coordinates and the predeclared measurement target. Preserve
that phase separation outside this in-memory API. Point targets are supplied
from the independent protocol, never inferred from the model's answer. An omitted
target precludes a positional error metric. Target, reference epoch and CRS must
agree exactly with a later independent control.

## Independent judgments and import

Questions are explicit strings. Populate them independently for each reviewer:

| Question | Value |
|---|---|
| `identity\|case-ID\|candidate-ID\|axis` | `TRUE`, `FALSE`, `UNKNOWN`, `AMBIGUOUS`, `UNJUDGED` |
| `entity\|case-ID\|candidate-ID\|axis` | Independently established `{namespace, version, level, code}`, or an indeterminate state |
| `tier\|case-ID\|axis` | Highest defensible tier on that axis, or an indeterminate state |
| `method\|case-ID\|candidate-ID` | Independently established geometry class, `UNKNOWN`, `AMBIGUOUS` or `UNJUDGED` |
| `opportunity\|case-ID` | Whether any valid geographic assertion is supportable from the pool, using the five proposition states |
| `control\|case-ID` | Independent control below, or `UNKNOWN`, `AMBIGUOUS`, `UNJUDGED` |

Axes are ADDRESS, STREET, POSTCODE, LOCALITY and ADMIN. ADDRESS has UNRESOLVED,
STREET_ADDRESS and EXACT_ADDRESS; each other axis has UNRESOLVED and its own tier.
Postal/locality/admin axes are parallel and are never compared as a single ordinal
scale. Entity `level` must equal the question's axis. Use independent typed keys,
including namespace and reference version, rather than copying the selected key.

Every judgment has exactly `question`, `value`, `reference_id`, `reference_date`,
`reference_independence` and `reason`. Dates use ISO YYYY-MM-DD. Independence is
INDEPENDENT, DEPENDENT or UNKNOWN. A conclusive judgment requires a nonempty dated
reference declared INDEPENDENT. For example, an invented identity judgment is:

```python
{
    "question": "identity|case-000001|candidate-0001|ADDRESS",
    "value": "TRUE",
    "reference_id": "fictional-independent-register-v1",
    "reference_date": "2026-01-01",
    "reference_independence": "INDEPENDENT",
    "reason": "Invented independent civic and unit record agrees.",
}
```

A control value has exactly `longitude`, `latitude`, `target`, `epoch`, `crs`,
`method`, `uncertainty_kind`, `uncertainty_m`, `coverage`. Coordinates are CRS84
longitude/latitude. HARD_BOUND requires nonnegative finite metres and null
coverage; CONDITIONAL_QUANTILE requires nonnegative finite metres and coverage
strictly between zero and one. Reference method, uncertainty provenance and
independent source family still require verification under the protocol.

```python
left = review_evaluation.review(presentation, "reviewer-a", first_judgments)
right = review_evaluation.review(presentation, "reviewer-b", second_judgments)
```

Preserve original reviews and their digests. Call `resolve(presentation,
private_map, [left, right], expected_presentation_sha256=..., expected_map_sha256=...,
expected_review_sha256=[..., ...])`. The two reviewer identities must differ.
Missing endpoints remain missing, and disagreements remain unresolved. Agreement
is counted per doubly rated question; full cross-tabs include indeterminate votes.
For third review, call `review(..., "reviewer-c", adjudicated_judgments,
prior_reviews=[left_digest, right_digest])` and pass that document and
`expected_adjudication_sha256` to `resolve`. The third identity must differ from
both original reviewers and can adjudicate only their disputed endpoints. It
cannot replace an omitted or explicitly UNJUDGED independent vote. Original votes remain in the result.

## Descriptive checks

Call `evaluate(packets, decisions, private_map, resolved,
expected_resolved_sha256=resolved_digest)`. Pin the digest before downstream use.
This reports complete source-status counts, identity states, per-axis tier
confusion/overclaims, method confusion, acceptance label coverage, precision on
conclusively judged acceptances, pool opportunity and abstention counts.
The lower precision bound counts only verified correct acceptances. The
upper bound also counts all indeterminate acceptances. Both use every
acceptance as the denominator, and both are undefined if none were accepted.
These are bounds for missing judgments, separate from sampling uncertainty. A
contradictory independent consensus remains explicitly indeterminate; otherwise a
conclusive negative pool-opportunity judgment makes an acceptance wrong even if
other endpoints are missing. No weights,
confidence intervals, empirical tolerances, success floors or acceptance decisions
are selected. Missing denominators yield null precision/coverage.

WGS84 geodesic positional errors are computed only for released points with a
comparable independent control. Reference and model uncertainty remain separate.
The report leaves positional acceptance and application suitability open. Unknown or
incompatible target/vintage is counted and the positional error is withheld.

The hand-calculated tests cover two source occurrences, one accepted exact
address and one no-query row. One tier overclaim changes accepted precision from
1 to 0. Unknown maximal tier makes precision unavailable. They also cover missing
votes, disagreement and independent third adjudication, contradictory consensus,
entity binding, separate geographic axes, independently declared controls,
incompatible target/vintage and a known WGS84 equatorial degree of
111,319.49079327357 metres. A six-row control has three acceptances (one
correct, one wrong, one indeterminate) and three abstentions (one justified,
one avoidable, one unjudged). Precision among judged acceptances is 1/2,
with judgment coverage 2/3 and all-acceptance bounds [1/3, 2/3]. Run `tests/test_stage14_review_evaluation.py` using the
existing pinned geographic runtime with `PROJ_NETWORK=OFF`.
