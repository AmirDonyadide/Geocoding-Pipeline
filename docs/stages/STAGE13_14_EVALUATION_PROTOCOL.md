# Joint Stage 13 and 14 evaluation proposal

**Decision pending.** This is a single review package for DEVELOPMENT. It
keeps the [Stage 13 scoring contract](STAGE13_SCORING_CONTRACT.md) and
[Stage 14 decisions](stage14/S14_2_ADOPTION_V1.md) unchanged. All executable
examples use synthetic data. No new access, real split, retrieval policy,
weight, calibrated threshold or release is approved here.

## What to freeze before inspecting outcomes

| Owner review item | Proposed rule | Evidence still needed |
|---|---|---|
| Population | Use all 35,000 DEVELOPMENT occurrences in the coverage ledger. Retain every original rank, representation and row link. | Independently reopened final Stage 12 publication, operational N and profile, accepted lineage and authorized [input checks](STAGE13_CONTROLLED_INPUT.md). |
| Baseline | Use the eligible standard full-address Q1, otherwise native Q2. Predeclare native-first as a sensitivity check on both-role rows. | Pin the full per-occurrence map and independently regenerate it from family decisions before opening judgments. |
| Reserve | Seal connected groups before Stage 13 tuning or label access. Exclude every component with prior or unknown exposure from validation. | Complete linkage and exposure inventories, allocation by size and strata, seed, admissible group count and sample design. |
| Truth | Assess the supplied address independently of company information, scores and order. Separate identity, supported tier, geometry method and position. | Permitted evidence register, adjudicators, jurisdictions, dates, eligibility and uncertainty limits. |
| Evaluation | Compare ranking on fixed pools, then assess final decisions on the same held-back groups. Keep retrieval and abstention visible. | Numerical precision, coverage, bias, uncertainty and reporting criteria, approved variants, group weights and disclosure thresholds. |

Freeze the reviewed protocol digest with the input and reserve digests,
method versions, reference vintages, sample, seeds and all numerical choices.
A changed input or decision requires a new version and an exposure review.
The [Stage 13 proposal](STAGE13_DEVELOPMENT_PREREGISTRATION.md) and
[Stage 14 validation plan](stage14/STAGE14_VALIDATION_PLAN.md) give the full
estimands and analysis requirements. Hold any unresolved decision open.

Use the [evaluation readiness worksheet](../runbooks/EVALUATION_READINESS.md)
to assemble one concrete review record. It reconciles the joint and separate
reserve alternatives, proposed numerical choices, endpoint denominators and
the required disposition of failed or unresolved checks. Its fixed synthetic
calculator tests planning arithmetic without choosing real sample sizes.

## Population and prior exposure

One occurrence is the source file, logical record number and stable ID.
One candidate is its bound execution and original Pelias rank, checked
against the response and raw feature hashes. Several occurrences may point
to one request. Preserve each occurrence in review and evaluation.

| Prior evidence | Treatment before a real split |
|---|---|
| [Accepted Stage 12A](../../HANDOVER.md#stage-checklist) | The 105,805 planned semantic requests establish catalogue membership. They provide no labels or final retrieval results. |
| [Fixed 500 diagnostics](STAGE09_OFFLINE_REFERENCE_EVIDENCE.md) and any upstream inspection or tuning | Mark affected occurrences and all connected rows exposed. Reconcile against controlled identities and review history before any claim of independence. |
| Two-file v0.1 pilot, public examples and synthetic studies | Keep separate from DEVELOPMENT evidence. Check for actual overlap before assigning any row as unexposed. |
| Missing access record, unavailable matching keys or incomplete linkage | Unknown exposure excludes the whole component from validation. Unknown linkage prevents a confirmatory split. No real occurrence has been certified unexposed here. |

Build a label-free graph using source file, file digest, shared semantic
request, known duplicates, independently established address/entity links,
reused positions and shared truth or control records. Namespace identifiers
by kind and version. Never link by provider ID alone. Take the transitive
closure before allocation. Include rows with no eligible query. Keep every
role, feature, judgment and alternative for an occurrence together.

`scoring_v01.reserve.reserve` rehearses this with complete invented inputs.
Use `None` for unknown links and an empty sequence only for a checked
absence. Record actor, date, scope, exposure reason and evidence reference
in the controlled access history underlying each supplied status.
`verify_reserve` compares the original external digest, saved ledger and
freshly regenerated assignments. The example randomizes eligible groups
with a fixed seed. A real balanced design still needs approval. The older
study's demonstration split is illustrative. Insufficient independent
groups or later leakage limit results to descriptive analysis. HOLDOUT
stays sealed.

The per-file path preserves byte-identical copies as separate occurrences.
The registered B2 path retains its stricter unique stable-ID admission.
Resolve any incompatibility upstream before scoring. Never discard a copy.

## Optional rehearsal of a separate Stage 14 reserve

`scoring_v01.reserve.separate_reserves` is an additional synthetic-only
preparation option. It does not replace the joint proposal above or approve a
real split. A truly separate Stage 14 reserve would have to be allocated before
Stage 13 tuning or label access, alongside disjoint `STAGE13_VALIDATION` and
`TUNING` components. A previously used validation set cannot become an untouched
Stage 14 reserve by changing its name. Adoption, counts, seed, balance and
precision requirements remain owner decisions.

The rehearsal reuses the existing connected-component allocator, including
original-file membership, byte-identical file copies, shared requests and
namespaced duplicate/address, position and truth links. It retains no-query
occurrences and copies. Every component containing `EXPOSED` or `UNKNOWN`
exposure is `EXCLUDED` from all three new roles. Unknown linkage stops the
allocation. At least one eligible component must remain for tuning. Caller
counts select the two held-back roles. Allocation never reads labels, scores or outcomes.

The record binds the population, protocol, original allocation frame, exact
linkage evidence, exposure ledger, seed and role assignments. It reports rows
and independent component counts for each role and the largest component.
For reopening, regenerate from the original identities, file digests, edges
and exposure inventory, then call `verify_reserve` with the saved record,
regenerated record and original independently held `expected_sha256`. Changes
to even an edge that leaves connectivity unchanged invalidate that pin.
Updating a hash after leakage cannot restore independence. Review the scope
and preserve the previous record. No actual DEVELOPMENT reserve is prepared.

The following decisions remain open before preregistration.

| Readiness item | Evidence to freeze before judgments |
|---|---|
| Population and separation | Bind authorized final Stage 12 inputs, lineage, N, profile and exposure history. Freeze the allocation design and independent pins. Recompute disjointness and effective group counts. |
| Independent double judgments | Use two qualified reviewers per endpoint. Hide scores, ranks, final decisions, split and other votes. Preserve each reviewer's uncertainty for identity, tier, abstention and position. |
| Adjudication | For disagreements use a separate third reviewer blinded to the model. Retain all original judgments, dated reasons and evidence. Adjudication cannot supply a missing initial vote. |
| Geographic evidence and position | Document access, jurisdiction, coverage, vintage and independence of source material. For position, freeze the address-linked control target, epoch, CRS, datum, observation method and uncertainty. Withhold positional claims without suitable independent controls. |
| Locked analysis and authority | Specify precision, coverage, uncertainty, sample and group requirements along with missingness, subgroup handling, review access and disclosure. This rehearsal authorizes no real review or release. |

## Blinding and measures

1. **Stage 13.** Retain the [blinded relevance workflow](STAGE13_SYNTHETIC_DECISION_STUDY.md).
   Randomize the presentation. Keep scores, ranks and the private key map
   away from reviewers. Obtain two independent judgments and a separate
   adjudication of disagreements. Preserve the originals. A missing,
   ambiguous or unknown judgment cannot establish irrelevance.
2. **Availability.** Report all rows, unique requests, executions and
   source/request pairs separately. Keep no query, missing primary,
   pending, failed, uncertain and confirmed empty distinct. A failed or
   empty Q1 remains the chosen primary. Q3 cannot replace it. A hit found
   only through another query contributes to union availability.
3. **Ranking.** The proposed primary contrast is the paired top-1 hit-rate
   difference on source/request pairs with confirmed relevance and
   determinate outcomes in both orders. Report pair counts, exclusions,
   promotions, demotions and ties. Show top-3 where N permits, reciprocal
   rank and row-level results separately. An unresolved earlier rank
   prevents a determinate reciprocal rank. Preserve the original pool for
   scoring ablations. Report query removal separately.
4. **Stage 14.** Use the [separate review forms](stage14/OFFLINE_REVIEW.md)
   and adjudicate each endpoint independently. Cross-tabulate asserted
   versus supported tier by axis and geometry method. For T correct, W
   wrong and U indeterminate acceptances, report T/(T+W), judgment
   coverage (T+W)/(T+W+U), and bounds T/(T+W+U) through (T+U)/(T+W+U).
   Empty denominators are undefined. Report abstentions against independently
   assessed opportunities and all occurrences. Distinguish correctly
   withheld predictions from missed opportunities and unresolved cases.
5. **Position.** Compare only independently controlled points for the
   predeclared target, epoch and coordinate reference system. Report WGS84
   geodesic distance in metres, exclusions and uncertainty provenance.
   Keep hard bounds distinct from probabilistic coverage. Do not equate
   an address match, centroid or interpolation with a verified point.

For the proposed independent analysis, resample entire groups together
for both orders, recompute paired denominators and check leave-one-group-out
influence. Report group sizes and effective coverage. Lock confidence level,
replicate count, sparse-group handling and simultaneous comparisons before
results. Compare countries, scripts, missing fields, role eligibility,
provider and layer, reference coverage, file sizes and shared-request fanout.
Retain unknown strata. Check label missingness and worst-case precision.
Tune only on tuning groups, then evaluate one locked policy. The fixture
statistics and provisional weights cannot select production thresholds.

## Reference register for review

| Evidence on hand | Coverage and vintage | Admissibility for independent truth |
|---|---|---|
| ISO codes 4.20.1 | 249 country records and 5,046 subdivisions, January 2026 | Stage 9 upstream code reference. No street, civic or point truth. |
| google-i18n-address 3.1.1 | 249 ISO country roots, September 2024 distribution | Upstream formatting and hierarchy metadata. No independent address observation. |
| GeoNames postal archive | 121 ISO countries, 128 absent, acquired 7 September 2026. Semantic vintage unavailable. | Upstream postal evidence only. Missing coverage remains unknown. |
| Synthetic US and DE examples | Invented cases and dated test controls | Check handling of evidence and uncertainty only. |
| Independent civic register, address-linked footprint or surveyed control | No approved real country, period or survey precision established in this package. | Leave corresponding claims unverified until provenance, access and suitability are documented. |

See the [Stage 9 inventory](STAGE09_REFERENCE_FREEZE.md) and
[geographic evidence map](../runbooks/STAGE12_14_GEOGRAPHY.md#evidence-flow-and-reachability).
For each proposed independent source, record its custodian and permitted
use, release and digest, jurisdiction and ISO codes, dates and exclusions,
parent sources and shared records, endpoint and key definitions, coverage
limits, observation method, target, CRS/datum and uncertainty type, value
and coverage probability where applicable. Record the reviewer's decision
and reason. Exclude shared or unknown ancestry with retrieval, matching,
training or tuning data from confirmatory truth. An independence declaration
alone cannot qualify a source. Company existence or occupancy is out of scope.

## Local verification

With the [local test environment](../EXECUTION.md#running-the-tests) and
offline geographic dependencies, run the focused examples from the root.

```sh
umask 077
for file in tests/test_evaluation_readiness.py tests/test_stage13_review_protocol.py tests/test_stage13_controlled_input.py tests/test_stage13_separate_reserves.py tests/test_stage14_review_evaluation.py
do
  PROJ_NETWORK=OFF python -m pytest -q -p no:cacheprovider "$file" || exit 1
done
```

[Registered replay](STAGE13_REGISTERED_SCORES.md#running-the-tests) covers
both synthetic depth branches. Review forms remain bounded to small examples.
Only approved aggregate results may leave controlled storage.
