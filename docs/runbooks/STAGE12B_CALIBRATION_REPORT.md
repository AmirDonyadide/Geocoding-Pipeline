# Stage 12B descriptive calibration report

`s12b_calibration_report.evaluate_with_report` runs the existing B2 scientific
evaluator once and returns `(adequacy_result, descriptive_report)`. The first
item retains its original schema, exact values and comparison digest. Existing
owner N selection continues to consume that result. This report cannot select N.

For new `evaluate-calibration` outputs, open the controlled `inputs.json`
and inspect `descriptive_report` after verification. The phase manifest binds
that file through `inputs_sha256`. The independent phase opener recomputes
the original adequacy result and the report, then checks the input digest.
The schemas for `result.json` and the ordered `comparisons.json` stay unchanged.
Do not edit or backfill historical receipts.

The caller supplies the same admitted catalogue, loaded selection, closed
observations, authority, window and selection hashes, and phase comparison writer
as `s12_b2_calibration.evaluate`. There is no separate unguarded file loader or
live execution entry point. Production permissions, accepted counts, input
reconciliation, complete publication reopening and phase accounting remain the
responsibility of the existing guarded caller and evaluator.

## Meaning and bounds

- Every comparison row reaches the original writer, unchanged and in original
  order. Missing observations or reader and writer failures stop the phase.
  A failed phase follows its existing recovery policy. An incomplete aggregate
  cannot be used to resume evaluation.
- The report binds the catalogue, selection contents and authority reference,
  window, authoritative adequacy result, publication inventory and ordered
  comparison inventory. Recalculation with unchanged originals is deterministic.
- Counters are bounded by the adopted grid, two observation roles, two repeat
  indices and ranks 1–40. No source, request, context, candidate or comparison
  inventory is accumulated by this adapter. It adds no catalogue hash or
  observation read to the evaluator.
- Availability is **query-context weighted**. A request shared by two contexts
  contributes twice. The FULL_C prefix denominator counts each linked context
  once per grid limit. Subtract the contexts reaching rank 1 to count valid
  empty responses. A single source can contribute multiple contexts.
- No-query sources remain in the catalogue and downstream population map-back.
  They have no retrieval comparison. Their count is not inferred here.
  The closed observation readers reject failed, uncertain, pending and
  rejected responses before they can be counted as empty.
- Rank gains describe existing witness tokens. They are not independent
  relevance labels or evidence of address correctness. Tail and repeat failures
  preserve the original evaluator's disposition and eligible-limit decisions.
- The report is a **controlled phase artifact**. It does not grant portable
  export or waive existing small-cell disclosure rules.

## Verified locally

Synthetic checks compare original evaluator results and every streamed row for
ordinary evidence, deeper-tail novelty, repeat disagreement and paired-size
loss. Additional cases cover empty responses, missing/duplicate observations,
reordered membership, denied authority, changed windows/counts, reader/writer
failures, mutated inputs and writer mutation. An invented reader seam exercises
4,100 contexts across 2,050 sources sharing one request, plus a no-query source.
This tests streaming beyond the small fixture limit. Actual DEVELOPMENT
validation remains open.

Full DEVELOPMENT execution, real service behavior, labels, native allocation
maxima and Goethe runtime remain untested. The historical synthetic-only depth
report and its 4,096-population guard are unchanged.

This is local engineering under
[the development workflow](../DEVELOPMENT_WORKFLOW.md#goethe-nhr-batch-jobs);
no cluster action or service dispatch is authorized by this runbook.
