# Stage 13 paired offline evaluation

This evaluator implements the descriptive paired comparison in section 5 of
the [adopted scoring contract](STAGE13_SCORING_CONTRACT.md). It consumes the
existing synthetic Stage 13 Parquet ranking, a separate relevance-label file,
and an explicit evaluation plan. It uses stored Pelias rank and Stage 13 score
position as given and leaves the scoring policy unchanged.

## Run the synthetic example

From the checkout with the repository dependencies available:

```sh
PYTHONPATH=src python -m safe_geocoding_pipeline.scoring_v01 evaluation-demo \
  --run-dir "$(mktemp -d)/stage13-evaluation"
```

The example writes the original fixture capture, the Stage 13 ranked artifact,
the separate label and plan files, and `report.json`. Its independent synthetic
relevance fixture specifies the expected target relations by source and feature
ID. The demo attaches those fixed judgments to the original capture identities
before Stage 13 runs.

To compare an existing synthetic ranking, use the `evaluate` subcommand with
`--ranking`, `--labels` and `--plan` and each artifact's independently
expected SHA-256. For the ranking, this is its `manifest.json` digest. The
subcommand reads existing results and writes the comparison to stdout. The
label binding includes the Stage 12 projection, offline snapshot, full source
key, execution, original candidate rank, and raw feature digest. A missing label
is `UNJUDGED`. An explicit `UNKNOWN` or `AMBIGUOUS` is retained separately.
The plan supplies any extra top-k cutoffs and primary query IDs. No primary query
is inferred from either order.

## Denominators and worked result

- A request unit is one source row × semantic request. Repeated links to the same
  request in a row are one unit. The same execution on two source rows remains
  two relevance targets, and the unique execution count is reported separately.
  The two orders contain the same candidates for that request.
- A source-row unit compares the complete Stage 13 list with the supplied primary
  query in its original Pelias order. The two candidate pools can differ.
  Availability is reported for each pool before comparing the orders.
- The complete coverage denominator `units` includes no-query rows and zero
  responses. The known availability denominator includes confirmed relevant
  sets, fully adjudicated negative sets, and successful zero-result sets. Unresolved
  sets, unevaluated incomplete retrieval and no-query rows stay explicit in
  coverage. `label_counts` describes the Stage 13 candidate universe.
- Paired reranking uses complete units with a confirmed relevant candidate in
  both pools. Exact first-relevant rank is unresolved if an unknown, ambiguous
  or unjudged candidate precedes the first confirmed relevant candidate. Top-k
  succeeds with any confirmed relevant candidate in the prefix. A prefix with
  unresolved labels and no confirmed relevant candidate remains unresolved.
  Each metric reports the number of comparable pairs and the number unresolved.
  Rankings with no comparable pair have a null mean.

| Synthetic result | Requests | Source rows |
| --- | --- | --- |
| Units | 7 source-row/request pairs, 7 distinct executions | 7 rows including 1 no-query row |
| Confirmed relevance among known outcomes | 3/6 in the shared retrieved pool | 2/5 in the primary query and 3/5 in the Stage 13 union |
| First-relevant rank on comparable pairs | One promotion (2→1), one demotion (1→2), one tie (1→1) | One promotion and one demotion |
| Mean reciprocal rank | 5/6 in each order, 3 paired requests | 3/4 in each order, 2 paired rows |

The extra relevant result at row level came from a secondary query. It changes
coverage and is outside the paired reranking comparison. Both views keep the
valid empty response and unresolved set visible. The example uses top-1 and a
fixture top-2 cutoff. It sets no scientific evaluation cutoff.

The independent reviewer checked the pair and coverage denominators against
the seven requests by hand. All 29 focused evaluator/scorer tests passed,
including binding and unresolved-rank checks. No material findings remained.

## DEVELOPMENT prerequisites

The paired oracle, top-1, explicitly supplied top-k, reciprocal rank, and
descriptive tie and contradiction counts are executable locally. The evaluator's
artifact entry point is synthetic-only. Before real evaluation, separately
authorize the evaluation and bind the accepted Stage 12 projection, its Stage 13
ranking, and adjudications made independently of both orders.

Preregister the relevance target and adjudication rules, the primary-query
selection rule, any extra k values, the DEVELOPMENT split and grouping, the
uncertainty analysis, the ablation and subgroup plan, and the success and bias
margins. Independent contradiction-error estimates require adjudicated
contradiction labels and a declared error denominator. The current diagnostic
counts report the scorer's own strong-contradiction flags as descriptive evidence.
