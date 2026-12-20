# Preparing geographic reference evidence

Use this register to document a proposed source before it supplies an address
anchor, geographic corroboration or independent evaluation truth. It is local
preparation, not source approval, scientific acceptance or permission to acquire
data. No approved real civic register or surveyed control is established here.
Keep HOLDOUT sealed. Do not query an external service with a protected address.

The [joint evaluation protocol](../stages/STAGE13_14_EVALUATION_PROTOCOL.md#reference-register-for-review)
defines the independence requirement. The
[geographic evidence map](STAGE12_14_GEOGRAPHY.md#evidence-flow-and-reachability)
explains existing field limitations. The adopted
[S14.2 design](../stages/stage14/README.md) governs identity and precision.
This document adds a preparation form and structural rehearsal only.
It changes no scoring, eligibility, tolerance, policy or frozen contract.

This is a purely local handoff under
[the batch workflow](../DEVELOPMENT_WORKFLOW.md#goethe-nhr-batch-jobs)
at `2141712e5fa5e9e542de14ac08e8f0629deb3696`. No cluster action is in scope.
Preserve existing job receipts without checking or resubmitting those jobs.

## Start with the evidence already recorded

These are documentary inventory facts from the joint protocol and
[Stage 9 freeze](../stages/STAGE09_REFERENCE_FREEZE.md), not newly inspected
archives or new licensing determinations.

| Source already documented | Recorded extent and dates | Permitted interpretation of that inventory |
|---|---|---|
| ISO codes 4.20.1 | 249 country records and 5,046 subdivisions, January 2026 | Upstream country and subdivision codes. No civic identity or positional truth. |
| google-i18n-address 3.1.1 | 249 ISO country roots, September 2024 distribution | Upstream formatting and hierarchy metadata. No independent observed address. |
| GeoNames postal archive | 121 ISO countries present, 128 absent, acquired 7 September 2026 | Upstream postal evidence. Semantic vintage is unavailable. Missing entries do not establish invalidity. |
| Existing synthetic US and DE controls | Invented records with test dates | Rehearse provenance, ambiguity and uncertainty handling. No measured real coverage or accuracy. |
| Proposed independent civic, footprint or survey source | No approved real jurisdiction, period or survey precision recorded in this package | Prepare a card below. Keep its claim unverified until provenance, access and suitability are reviewed. |

Do not treat country counts as address completeness. Do not infer independence
from a different distributor, file name, language or provider identifier.
Stage 9 does not supply trusted street or house anchors through the existing
Stage 8 to B2 bridge. The Stage 14 synthetic registry is not a real source.

## Complete a source card and a claim card

A source card identifies one immutable release. Its `reference_id` is unique
within a register. A changed release or changed bytes needs a new card and a
preserved predecessor. Several claim cards can cite one source card. The join
from claim to source is many-to-one and must preserve every claim. Never join
on a bare provider `id` or an untyped place name.

Copy the JSON form into an authorized local preparation record. All fields are
required. `null` means not documented and keeps the relevant use pending.
An empty list means confirmed none only when the accompanying evidence explains
that finding. It never means unknown. Replace example identifiers before real
review. Store protected attachments and row links only in controlled storage.

```json
{
  "register_version": "geographic_evidence_preparation_v1",
  "source": {
    "reference_id": "pending-source-release",
    "custodian": null,
    "release": null,
    "sha256": null,
    "acquisition_receipt": null,
    "acquired_at_utc": null,
    "jurisdiction_and_iso_codes": null,
    "coverage_and_exclusions": null,
    "observation_period": null,
    "validity_interval_and_boundary_convention": null,
    "semantic_vintage": null,
    "record_namespace_and_version": null,
    "record_key_and_uniqueness_evidence": null,
    "parent_reference_ids": null,
    "underlying_record_family_ids": null,
    "ancestry_evidence": null,
    "license_id_and_version": null,
    "license_evidence": null,
    "permitted_access_use_derivation_and_redistribution": null,
    "access_authorization": null
  },
  "claim": {
    "claim_id": "pending-claim",
    "reference_id": "pending-source-release",
    "role": null,
    "target_jurisdiction_and_period": null,
    "address_identity_support": null,
    "precision_support": null,
    "typed_entity_key_and_parent_scope": null,
    "address_record_geometry_link": null,
    "observation_method": null,
    "coordinate_target_epoch_crs_axis_order_and_units": null,
    "uncertainty_kind_value_units_probability_and_provenance": null,
    "independence_comparison_and_evidence": null,
    "pipeline_and_evaluation_access_history": null,
    "coverage_denominator_and_missingness": null,
    "limitations": null,
    "reviewer_and_reviewed_at_utc": null,
    "review_disposition": "PENDING",
    "review_reason": null
  }
}
```

The form is a human preparation record, not a new pipeline input schema. The
synthetic script below validates only a small ancestry projection. It does not
parse, admit or certify these cards.

| Field group | What to record before judging suitability |
|---|---|
| Acquisition and version | Custodian, immutable release, digest, authorized receipt and exact attachment identifiers. A receipt proves acquisition only. A digest proves byte identity only. |
| Jurisdiction and coverage | Country code scheme, administrative level, urban or rural limits when known, sampled or complete population, exclusions, known missing classes and homonym coverage. Unknown completeness cannot certify a unique identity. |
| Time | Acquisition and review timestamps in ISO 8601 UTC. Keep observation dates, geographic validity and semantic vintage separate. Record interval boundaries and the stated timezone for source timestamps. A download date cannot replace unknown semantic vintage. |
| Keys and linkage | Versioned namespace, typed key, source record identifier, full parent scope, exact record-to-address-to-geometry link and transformation receipt. Preserve raw strings, Unicode, leading zeros, civic suffixes, ranges and units. Do not infer equivalence. |
| Address identity | Which supplied-address components and level the record can establish, known alternatives and unresolved distinctions. Company existence, occupancy, activity and business dates are outside scope. |
| Precision | Exact coordinate target such as an entrance, observed address point or footprint, method, epoch, CRS/datum, axis order, coordinate units and transformation version. A footprint centroid is not an observed entrance. Identity alone provides no positional guarantee. |
| Uncertainty | Named uncertainty type, value in metres when applicable, probability for a conditional quantile, applicability domain and measurement provenance. Do not turn decimal places, inter-provider agreement or provider confidence into accuracy. |
| Dependence | Underlying record families, imports, parent releases and claim-level shared ancestry. Compare with source anchors, retrieval providers and importers, matching, training and tuning. Trace indirect imports as well as direct copies. |
| Licensing and access | Archived terms and version, permitted use, derivation, local retention and redistribution. Separate legal permission from granted access. A public URL or installed package proves neither. Leave unreviewed permissions pending. |
| Review and limits | Reviewer, timestamp, exact permitted endpoint and scope, unresolved gaps and evidence for the decision. Retain rejected or superseded cards. Approval for one endpoint does not approve another. |

Use roles such as upstream context, source anchor, decision corroboration or
evaluation truth explicitly in each claim. The same source can have several
roles but cannot independently corroborate its own assertion. Evaluation truth
must remain unavailable to matching and tuning for the reserved evaluation.
A new role or later exposure requires an updated access record and separation
review, not relabeling the old evidence as independent.

## Check the register without manufacturing certainty

1. Check unique non-null source and claim IDs. Resolve every parent reference
   and claim reference. Reject cycles and conflicting duplicate release entries.
   Keep unknown ancestry explicit. A distributor with missing ancestry is not a
   known independent root.
2. Expand parent dependencies before comparing underlying record families.
   Shared records across languages or providers remain one family. Disjoint
   identifiers alone establish no independence. A reviewer must inspect the
   ancestry evidence and whether the inventory covers all relevant imports.
3. Check each endpoint separately against jurisdiction, level, target and
   geographic time. Unknown time requires the stable-scope evidence specified
   by S14.2. Do not substitute acquisition time. Absence, unsupported scope and
   positive contradiction remain distinct.
4. Verify the controlled linkage separately from the source card. Each linked
   use must retain its source occurrence, representation, immutable source
   release and record locator. Within a bound projection retain execution ID
   and original rank. A source may support many occurrences. Preserve all
   links, expected counts, unmatched keys and unresolved alternatives.
5. For position, require an independently linked comparable control. The
   review interface uses CRS84 longitude then latitude and WGS84 ellipsoidal
   distances in metres. Preserve the native CRS and transformation evidence.
   `HARD_BOUND` has nonnegative finite metres and null probability.
   `CONDITIONAL_QUANTILE` has nonnegative finite metres and probability strictly
   between zero and one. These existing types do not set a new tolerance.
6. Submit the completed cards and evidence for independent review. Missing
   identity support leaves identity unverified. Missing positional support
   leaves position unverified even when identity can be judged. An uncertainty
   interval straddling a preregistered tolerance remains indeterminate. No
   tolerance means that application endpoint is unvalidated.

Keep input versions immutable. Corrections create a new source or claim card
with an explicit predecessor and reason. Reassess dependent claims at their
new binding. Do not edit historical labels, overwrite raw records or silently
reuse a truth source whose ancestry or access history changed.

## Exact worked synthetic example

The script contains exactly four fictional sources and three proposed truth
uses. The pipeline uses `synthetic-provider-v1` with underlying family
`synthetic-map-family`. `synthetic-mirror-v1` names that provider as its parent
and also declares its own distributor family. `synthetic-civic-v1` declares
only `synthetic-civic-family`. `synthetic-unknown-v1` has unknown ancestry.
All dates, identities and capabilities in this exercise are invented.

| Proposed truth use | Structural result | Review consequence |
|---|---|---|
| `synthetic-mirror-v1` | `SHARED_ANCESTRY` | Its different release ID does not remove its copied provider ancestry. Do not count it as independent truth. |
| `synthetic-unknown-v1` | `UNKNOWN_ANCESTRY` | No independence claim is supportable from this inventory. Keep it pending. |
| `synthetic-civic-v1` | `DISJOINT_DECLARED_ANCESTRY` | No overlap is declared. This is a prompt to examine the evidence, not proof of independence or an approval. |

For an additional fictional identity exercise, set a claim's role to evaluation truth, its
jurisdiction to the invented settlement Exampletown within the DE namespace,
its geographic observation date to `2026-01-01` and its record key to
`synthetic-civic-v1/Exampletown/Exampleweg/00123/07A/unit-2`.
Declare the fictional register complete for those named civic and unit keys
on that date and record that assertion as synthetic evidence only. Preserve
postcode `00123`, civic token `07A` and unit `2` as strings. Give the source a
synthetic-only license statement and label access as local rehearsal only.
Set identity support to the supplied full-address key. Set precision support
to unavailable, coordinate target and uncertainty to null, and limitations to
no independently linked geometry or survey. Set the review reason to
fictional identity exercise only and retain scientific acceptance as unassessed.

Even if a returned candidate repeats that exact address and has coordinates,
this card supplies no positional truth. The correct exercise outcome is an
identity judgment that can be rehearsed and a position judgment left unjudged.
No company or occupancy record is required. No operational match or point
release follows from this form. A later separate control would need its own
source card, ancestry, target, epoch, CRS and uncertainty evidence before any
positional comparison.

Run the fixed demonstration from the checkout root with the existing environment.

```sh
.venv/bin/python -B scripts/geographic_evidence.py --demo
.venv/bin/python -B -m pytest -q -p no:cacheprovider tests/test_geographic_evidence.py
```

The CLI accepts no file, address, source URL or real-evidence input. It prints
the four-source ancestry projection and the exact findings above. Tests cover
transitive and shared-family ancestry, unknown parents on either side,
duplicate and missing keys, cycles including unused sources, reordered replay
and unchanged inputs. Reusing the same immutable reference, directly or through
a shared parent, remains shared even when its underlying family is unknown.
A known family overlap also remains shared when another ancestor is unknown.
Replaying the same declarations produces the same findings.

The existing [review forms](../stages/stage14/OFFLINE_REVIEW.md) test coordinate
and uncertainty contracts. The new ancestry rehearsal does not duplicate the
geographic decision engine or test publication and checkpoint recovery.

## Evidence required before real use

Hand the immutable source cards, endpoint claim cards, controlled linkage
receipts, ancestry evidence, access history and unresolved limitations to the
independent reviewer. Use the existing blinded double review and separate
adjudication workflow for labels. Keep missing and unknown judgments in the
denominator reporting required by the joint protocol.

Real coverage, semantic vintage, independence, legal use, record-to-address
linkage and positional uncertainty remain unverified here. They need suitable
source evidence and scoped authorization. This preparation grants no downloads,
protected reads, service calls, real reference integration, policy freeze,
scientific acceptance or release authority.
