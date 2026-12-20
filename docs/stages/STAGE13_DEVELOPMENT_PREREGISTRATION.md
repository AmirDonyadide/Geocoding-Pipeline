# Stage 13 DEVELOPMENT evaluation proposal

[Stage 12A is accepted](../../HANDOVER.md#stage-checklist) for catalogue and
lineage. This proposal and the [joint evaluation protocol](STAGE13_14_EVALUATION_PROTOCOL.md)
await review before separately authorized DEVELOPMENT evaluation. The adopted Stage 13 contract
requires independent adjudication, comparison with original Pelias order,
and grouped validation. The label protocol, primary-query preference, analysis
cohorts, and uncertainty procedure below are proposed decisions. The adopted
scoring weights remain provisional. [Adoption and implementation](STAGE13_OFFLINE_IMPLEMENTATION.md) · [Scoring contract, section 5](STAGE13_SCORING_CONTRACT.md#5-development-validation-and-authorization)

## Population and analysis units

- **Eligibility.** Bind the accepted DEVELOPMENT source population, Stage 8
  occurrences, Stage 10 decisions and hypotheses, Stage 11 semantic map, and
  accepted Stage 12 final-role publication at the selected operational N.
  Reopen and verify the binding and coverage before sampling. The coverage
  denominator is the full bound population, including no-query rows. Score and
  evaluate only within a single retrieval policy, result limit and provenance
  domain. Report coverage of any authorized adjudication sample against that
  population. [DEVELOPMENT input boundary](STAGE13_DEVELOPMENT_INPUT_BOUNDARY.md)
- **Request unit.** Within each source row, deduplicate links by semantic
  request and compare the same returned features in Pelias order and Stage 13
  order. Keep multiple rows linked to a shared execution as distinct relevance
  targets. Report source-row/request pairs, unique semantic requests, and
  unique executions separately.
- **Source-row unit.** Compare the Stage 13 order over the complete row-level
  candidate union with original Pelias order for the predeclared primary
  query. Count each execution/rank once for the row and retain every
  representation, hypothesis and family link. Preserve repeated features at
  distinct original ranks. Attribute pool differences to retrieval
  availability and report conditional ranking results alongside them.
- **Proposed primary rule.** From accepted query lineage select the eligible
  standard full-address family Q1, otherwise the eligible native full-address
  family Q2. A shared semantic ID remains one request. Preserve a row with
  other eligible queries and no Q1 or Q2 as lacking a primary query. Freeze
  selections before viewing candidates, scores or judgments. A failed or empty
  primary query keeps its original outcome. Report native-first as a
  predeclared sensitivity comparison on rows with both roles.
  [Stage 10 family and identity rules](STAGE10_DATA_CONTRACT.md)

## Independent relevance and contradiction labels

[D094](../DECISIONS.md#d094--geocode-the-supplied-address) fixes the target as the
supplied address. Judge the geographic entity only. Company presence, operating
status and registration have no role in sampling, labels or relevance decisions.

Propose an address-entity relevance endpoint. An independent reference must
resolve the row to an address entity at the applicable country and locality
scope. A candidate is relevant when independently attributable to that entity.
An independently verified different entity or a feature documented as coarser
than the resolved target is nonrelevant for this endpoint. Record actual
candidate level and precision evidence separately. A same-address label cannot
establish rooftop precision or settle usability. A separately specified coarse
entity endpoint may be reported as a sensitivity analysis if adopted before
labeling. Final match, granularity and abstention remain Stage 14 decisions.

Two adjudicators independently assess the row and a randomized candidate
presentation blinded to rank, score and ordering. Record component and entity
judgments, comparable positive contradictions, uncertainty reasons, evidence
identifiers and dates, judgment versions, and reference independence. Review
reference ancestry so the same records cannot provide both scoring evidence
and truth. Keep unresolved reference independence out of the primary analysis.
Use a third independent adjudicator for disagreements and report agreement and
the disposition of disagreements by endpoint. Preserve `UNKNOWN` when evidence
is insufficient and `AMBIGUOUS` when several plausible interpretations remain.
Missing judgments are `UNJUDGED`. A missing field or unsuccessful reference
lookup cannot certify a contradiction. Bind each judgment to the full source
occurrence, Stage 12 projection, execution, original candidate rank and raw
feature digest.

## Metrics and denominators

| Measure | Prespecified calculation |
| --- | --- |
| Availability and coverage | Report all source rows and request units by no query, missing primary, pending, failure or uncertain delivery, successful zero results, adjudicated absence, unresolved relevance, and confirmed relevance. A verified relevant feature establishes availability even if another request is incomplete. Incomplete retrieval cannot establish absence. The known availability denominator is confirmed relevance, successful empty results, and fully adjudicated negative pools. Report it beside the total eligible population and label coverage. |
| Paired ranking | Propose request-level paired top-1 difference as the primary endpoint. For each metric use the shared complete cohort with confirmed relevance in both pools and determinate outcomes in both orders. At row level report availability for each pool first and reranking as a secondary comparison. Show per-order values, paired differences, promotion, demotion, ties, pair counts, and exclusions. Confirmed relevance only in an alternate query contributes to the row-level availability comparison. |
| Top-1, top-3 and top-k | A confirmed relevant candidate in the first k returned positions counts as a hit. Unjudged, unknown or ambiguous candidates within that prefix leave the result unresolved if the prefix has no confirmed hit. Publish top-3 where N permits it. Predeclare any additional k applicable to both orders and the accepted retrieval limit. Use the actual returned ranks without padding short lists. |
| Reciprocal rank | Use the reciprocal of the first confirmed relevant rank when preceding judgments establish that rank. An unresolved earlier rank leaves the metric unresolved. Report mean reciprocal rank on comparable pairs and their count. Keep independent oracle availability alongside the conditional ranking metric. |
| Contradictions, ties and evidence | Report scorer flags and evidence tie incidence descriptively. For contradiction errors use separately adjudicated fields. Denominate false flags by adjudicated compatible fields and missed contradictions by confirmed contradictory fields. Report top-1 contradiction incidence among top-1 features with determinate independent contradiction judgments, with unresolved and unjudged counts. Preserve provenance coverage, field missingness and the scored links and roles. |

These rules preserve the existing paired evaluator's descriptive definitions.
The offline evaluator accepts the existing synthetic ranked artifact or a
verified synthetic B2 final role, with separately bound labels and plans. Real-data admission and grouped inference are
separate implementation and authorization gates. [Evaluator and worked denominators](STAGE13_OFFLINE_EVALUATION.md)

## Sampling, sensitivity and bias

- **Grouping and uncertainty.** Before scores or label outcomes are examined,
  group source rows by connected membership in original source files, shared
  semantic requests, and authoritative known duplicate or entity clusters.
  Keep all representations, candidates and request links for a row in the same
  group. Freeze the linkage version and hashes, sample selection, seed, tuning
  and validation group assignments, and weighting plan. Seal the DEVELOPMENT
  validation assignments before inspecting tuning results. Propose paired
  cluster bootstrap intervals by resampling whole groups together in both
  orders and recalculating the paired metrics. Report row, request and group
  counts, label coverage, largest-group influence, and leave-one-group-out
  sensitivity. If group coverage is inadequate, retain the intact groups and
  report the precision or representativeness limit. Predeclare the interval
  level, replicate count and sparse-group reporting rule. HOLDOUT stays sealed.
- **Weights and ablations.** Freeze the provisional adopted scoring policy as the
  reference. Specify a small set of weight perturbations in advance. Keep the
  retrieved pool, labels and pair definition compatible when comparing scorer
  variants. Compare exact-address and geographic components, strong conflict
  bucketing, parser-compatible evidence, independent reference credit with
  overlap-aware suppression, the cross-query convergence bit, and shared
  identity or origin handling. Positive parser weighting, altered comparison
  rules and any change to deduction or credit are separately declared
  experimental policies. Deduplication ablations must preserve original ranks
  and map-back and identify any changed pools. Use tuning groups for policy
  exploration and freeze a candidate before opening the validation results.
- **Bias and interpretation.** Report metrics, paired counts, uncertainty and
  missingness by country, script, standard or native availability, missing
  country or postcode, incomplete address, ambiguous house number, admin level,
  reference availability and independence, provider source, candidate layer,
  and source-file or shared-request group size. Use within-row comparisons for
  both-role cases where each role is eligible. Report shared semantic identity,
  distinct query outcomes, and insufficient evidence separately. Keep rows
  missing country in coverage without inferring a country. Do not equate any
  subgroup's returned geometry or layer with independently verified accuracy.
  Review high-fanout and disagreement cases in the authorized environment and
  suppress or combine small cells only by the approved export rule.

## Freeze before real evaluation

The owner should approve the endpoint and coarse sensitivity scope, reference
sources and independence rule, adjudicator access and workflow, primary rule,
sampling and grouping and the validation seal, primary and secondary metrics
and applicable k, uncertainty settings, ablation variants, sparse-cell rules,
and numerical success and bias margins. No numbers for weights, minimum
effects, acceptable subgroup uncertainty or production acceptance are selected
here. Decide those from authorized DEVELOPMENT coverage and independent
labeling feasibility before examining the paired outcomes. Any policy adopted
after the analysis requires independent review and separate owner acceptance.

Keep the exact commits, normalization assets, input and output manifests,
expected hashes, operational N and profile, labels and plans, grouping hash,
seeds, commands, aggregate denominator ledger, unresolved reports, and
independent review together in the controlled record. Export only approved
aggregates and published documentation. Stage 12 calibration and tail audit,
the selection of N, real label access, and real Stage 13 execution retain their
own gates. The synthetic and observational pilot results confer no scientific
acceptance or release authority.
