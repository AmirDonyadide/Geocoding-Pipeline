# Evaluation preparation for Stages 13 and 14

P01 local preparation at the scope of `2141712`. The method proposals are
ready for a concrete preregistration decision once the evidence below exists.
No numerical target, reference, real split or scientific acceptance is selected
by this worksheet. Use the existing [joint protocol](../stages/STAGE13_14_EVALUATION_PROTOCOL.md),
[Stage 13 proposal](../stages/STAGE13_DEVELOPMENT_PREREGISTRATION.md) and
[Stage 14 plan](../stages/stage14/STAGE14_VALIDATION_PLAN.md) as the specifications.

## Fill before labels or tuning results are inspected

Complete the empty cells in the controlled record. Retain the reviewed record
and its external digest with the input and reserve identities. Do not copy
protected rows, reviewer packets or private reference records into Git.

| Decision or evidence | Existing basis | Controlled value or evidence reference |
|---|---|---|
| Input population | Benchmark V1 DEVELOPMENT, 35,000 occurrences from the original 1,405-file population. Accepted 12A catalogue has 105,805 planned requests. The six later production files need separate applicability evidence. | Pending final Stage 12 publication, operational N, retrieval profile, catalogue registration and lineage pins |
| Source and candidate identity | File, logical record number and stable ID for each occurrence. Bind each candidate to execution, original rank and raw feature digest. | Pending independently reopened final projection |
| Exposure and linkage | Group whole files, byte-identical copies, shared requests and known duplicate/address/control ancestry transitively. Retain no-query rows. Exclude exposed or unknown-exposure components. Unknown linkage prevents a confirmatory split. | Pending complete linkage, access history and exclusion ledger |
| Allocation alternative | Choose the joint locked-pipeline evaluation or separate Stage 13 validation and untouched Stage 14 reserve below. Freeze seed, counts, stratification, selection probabilities and weighting. | Pending design decision, assignments and independently retained digest |
| Frozen comparison | Proposed eligible full-address Q1, otherwise Q2. A failed or empty primary stays primary. Native-first is a proposed sensitivity comparison on both-role rows. | Pending adopted rule and regenerated primary map |
| Scoring and matching policy | Adopted scoring weights remain provisional. Stage 14 follows S14.2. Tune only in permitted tuning groups, then freeze one policy before validation. | Pending policy versions, weight variants and locked decision grid |
| Independent reference material | Address-only geographic target. Same source family cannot supply both method evidence and confirmatory truth. Position needs independent target, epoch, CRS, datum and uncertainty. | Pending permitted [geographic evidence](GEOGRAPHIC_EVIDENCE.md) and scope register |
| Reviewer access and procedure | Two independent blinded judgments per endpoint and separate third adjudication. Keep original unknown, ambiguous and unjudged states. | Pending named roles, access and reviewed [reviewer guide](REVIEWER_GUIDE.md) |
| Sample and support | Census or declared probability sample. Freeze minimum independent-group support, maximum dominance, sample size, nonresponse treatment and acceptable uncertainty before outcomes. | Pending feasibility calculation using actual linkage and proposed design |
| Uncertainty and multiplicity | Paired whole-group resampling describes dependence. Fixed-frame sampled precision uses the Stage 14 sampling-design calculation. Freeze interval level, replicates, usable-draw minimum and simultaneous error allocation. | Pending numerical choices and implementation review |
| Acceptance and subgroup limits | Freeze precision, coverage reporting, bias margins, supported geographic domains and positional applications before results. Inadequate independent evidence withholds the affected claim. | Pending claim-specific numerical limits and approved uncertainty method |
| Freeze and execution scope | Record decision, reviewer, revision, independent digests, permitted operations and applicable authority. Later changes require a new version and exposure review. | Pending preregistration record and separately authorized real evaluation |

## Resolve the reserve choice once

**Recommendation for review.** Use a single locked comparison if scoring and
matching can both be fixed before inspecting validation outcomes. If Stage 13
findings will inform Stage 14 tuning, reserve independent groups for Stage 14
before either review. First check whether the linkage and exposure ledger leaves
enough independent groups for that design. Otherwise keep affected analyses
descriptive. Neither design has been adopted by this worksheet.

The current joint proposal evaluates one fully locked pipeline on held-back
groups. Any reuse of those results for tuning exposes those groups to that
change. They cannot then support a claim of independent confirmation of the
revised policy. Record the stages and endpoints included in the joint test
before opening either stage's results.

The optional `separate_reserves` rehearsal allocates disjoint tuning, Stage 13
validation and Stage 14 reserve components before Stage 13 tuning or label
access. It excludes exposed or unknown-exposure components from all three
roles. Preserve the Stage 14 reserve until its locked policy is ready. This
alternative needs its own adoption and allocation decision. Renaming a used
validation set cannot restore independence.

Use the [existing reserve examples](../stages/STAGE13_14_EVALUATION_PROTOCOL.md#optional-rehearsal-of-a-separate-stage-14-reserve)
to rehearse either choice. Verify the saved assignment against a fresh rebuild
and the original external digest. Never change the current joint allocator's
meaning by interpreting its `TUNING` or `VALIDATION` labels as the separate
alternative. HOLDOUT remains outside both designs.

## Freeze what each result will mean

| Endpoint | Required denominator and interpretation | Outstanding decision |
|---|---|---|
| Retrieval availability | Full population coverage ledger, known-availability count and total eligible count. Keep no query, missing primary, failed, uncertain, pending, confirmed empty and unresolved labels visible. | Approved sample and reporting scope |
| Stage 13 ranking | Proposed primary paired top-1 difference on source/request pairs with confirmed relevance and determinate outcomes in both orders. Report pair count, exclusions, promotions, demotions and ties. Row-union availability is separate. | Adopt primary endpoint, effect or loss margin, interval and simultaneous comparisons |
| Top-k and reciprocal rank | Top-3 only when N permits. Unresolved prefix labels prevent a determinate miss or first-relevant rank. Keep short lists unpadded. | Any additional k and comparable cohort rule |
| Stage 14 identity and tier | Original occurrence is the unit. Report T/(T+W), judgment coverage and the bounds T/(T+W+U) through (T+U)/(T+W+U). Apply sampling weights to sampled truth. | Per-domain precision budgets, label completeness and subgroup limits |
| Abstention | Preserve all original rows, opportunities, safe withholdings, recoverable misses and indeterminate truth. An empty release set cannot pass precision. | Coverage objective and admissible precision tradeoffs |
| Position and research use | Only comparable independent address-linked targets with documented uncertainty can support positional claims. Report control availability as well as error and uncertainty coverage. | Application tolerances, control provenance, nominal coverage and allowed missing-control fraction |
| Query and scorer experiments | Use fixed pools for scorer ablations. For Q1–Q6 removal distinguish lost request ownership, changed availability and ranking. Protect the validation reserve. | Prespecified variants, tuning scope, multiplicity and subgroup rule |

Every ratio with a zero denominator is undefined. Uncertainty from unresolved
labels is distinct from sampling uncertainty. Report original counts and
exclusions with each estimator. For sampled claims, use the actual selection
and release denominators. Do not divide unweighted reviewed successes by the
whole population.

## Numerical choices already in the proposals

Section 4 of the Stage 14 plan proposes simultaneous one-sided 95% precision
lower bounds at 0.99 for EXACT_ADDRESS and point uses, 0.98 for STREET_ADDRESS
and 0.95 for coarse keys. It also proposes 10,000 seeded replicates and
two-sided 95% group percentile intervals as dependence diagnostics. These
remain discussion values. The joint protocol has not adopted them. Real
sample sizes, tolerated subgroup gaps, positional tolerances and minimum
group support remain unset.

Use the fixed synthetic arithmetic demonstration from the checkout root.

```sh
PROJ_NETWORK=OFF .venv/bin/python -B scripts/evaluation_readiness.py
```

Under an idealized independent Bernoulli model with zero errors, the minimum
all-successful count satisfying `p ** n <= alpha` is 299 for `p=0.99` and
`alpha=0.05`. Splitting that error budget equally among ten claims increases
the illustration to 528. This checks exact arithmetic in the existing
zero-error illustration. It does not choose a real sample size or establish
precision for clustered, weighted or stratified address review.

### Fixed release frame

The same command rehearses the separate finite-sample calculation in
[Stage 14 section 4](../stages/stage14/STAGE14_VALIDATION_PLAN.md#4-inference-and-provisional-selection).
For one prespecified endpoint, require fixed release counts and simple
random draws without replacement within disjoint strata. Condition on the
sampled releases. Count unresolved judgments as zero successes while keeping
them distinct from confirmed errors. Allocate the proposed one-sided error
budget across **all** prespecified comparisons, including other claims and
subgroups. The example uses six comparisons and `alpha = 1/120` per cell.

| Fictional stratum | Released | Sampled | Confirmed correct | Wrong | Unresolved | Lower correct count |
|---|---:|---:|---:|---:|---:|---:|
| Random draw | 100 | 50 | 49 | 0 | 1 | 91 |
| Census | 12 | 12 | 11 | 1 | 0 | 11 |
| Unsampled | 3 | 0 | 0 | 0 | 0 | 0 |

For each cell take the smallest possible total correct for which the exact
hypergeometric probability of observing at least the confirmed count exceeds
the allocated error. Sum the lower counts and divide by all releases. Here the
bound is **102/115**. An empty release frame has undefined precision. A census
removes sampling uncertainty while retaining unresolved judgments.

Use this calculation only for that sampling design and a known fixed frame.
Cluster sampling, unknown denominators and transport to other populations
need separate treatment. The bounded demonstration accepts no real inputs.
No precision target, sample size, release decision or claim is inferred.

The same example gives 1,000 rows as ten balanced groups, ten highly unequal
groups and one inseparable group. Their effective weight contributor counts
are 10, approximately 1.018 and 1. This describes weight concentration only.
It cannot establish independence, inferential validity or statistical power.
Before a real choice, stress the proposed actual design for rare errors,
missing judgments, plausible dependence and subgroup coverage. Record a
feasibility decision for every intended claim.

## Predetermine the disposition

| Finding | Required treatment |
|---|---|
| Wrong publication role, pins, scope, N, lineage or incomplete retrieval | Stop the affected evaluation and preserve evidence. Resume only from a verified applicable boundary. |
| Incomplete linkage, leakage, insufficient groups or unknown reference ancestry | Withhold confirmatory inference for affected claims. Keep permitted descriptive findings and review the scope. |
| Missing vote, conflicting truth or absent positional control | Preserve unjudged, unknown or ambiguous status. Apply the preregistered unresolved-case treatment. |
| Precision, fairness or positional requirement fails | Withhold the affected domain or use. Review whether the adopted design permits any narrower claim. Preserve the failure. |
| All preregistered checks pass | Obtain independent reproduction and the applicable scientific acceptance decision. A test pass alone issues no release. |

After DEVELOPMENT policies are frozen, the 15,000 sealed HOLDOUT occurrences
require a separately authorized one-time final evaluation. Preserve its
results and limitations without tuning. Production applicability, the six
additional files, final execution and recipient-specific delivery remain
separate decisions.

## Local checks and next boundary

The calculator accepts no data paths or operational arguments. Verify it and
the existing group, reserve and review logic using the [Mac test environment](../EXECUTION.md#running-the-tests).
Run each file in its own process.

```sh
for file in tests/test_evaluation_readiness.py tests/test_stage13_grouped.py tests/test_stage13_separate_reserves.py tests/test_stage13_review_protocol.py
do
  .venv/bin/python -B -m pytest -q -p no:cacheprovider "$file" || exit 1
done
```

Review the [Goethe batch instructions](../DEVELOPMENT_WORKFLOW.md#goethe-nhr-batch-jobs)
at `2141712e5fa5e9e542de14ac08e8f0629deb3696` before a future cluster handoff.
No cluster action is in this local procedure. The remaining real population,
linkage and final-projection evidence comes from separately authorized
execution. Reference permissions, reviewer roles and scientific decisions
can be prepared while Goethe is unavailable.
