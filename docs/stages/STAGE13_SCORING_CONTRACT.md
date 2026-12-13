# Stage 13 candidate evidence and convergence contract

**Proposed for owner adoption.** Active Stage 13 in `docs/PIPELINE.md`. Basis is
`delivery/v0.1-source-files` at `8356d0256dfe0080a8e312f6355464668f4411d8`.
No scoring policy, weights, validation thresholds, or implementation have yet been adopted.

The scientific input is the accepted Stage 12 DEVELOPMENT projection at the owner-frozen
operational N, with complete accepted map-back. Keep C and T material separate. An
artifact from C can serve as the operational input only through Stage 12's existing
reuse gates. A separately bound v0.1 observational response
projection can later exercise the same applicable comparisons on a subset. Its evidence
will remain window-bound and descriptive. The planning receipt for Goethe job 1829317
binds commit manifest SHA-256
`a795d18219d4fad820159d6d050ac62a1834e25b55aa6453abeb3e95440d9603`.
It verifies 148,582 published rows, 52,657 rows with requests awaiting execution and
95,925 preserved as `NO_ELIGIBLE_QUERY` with `COUNTRY_MISSING`. It has no candidate
projection to score. Its 101,239 representation links and 75,469 distinct semantic
requests measure different things. Public reports and synthetic fixtures have their own
test provenance and never enter either real population.

## 1. Input admission, identities and outputs

| Evidence | Actual relation and join |
| --- | --- |
| Source and representation | Bind the accepted source snapshot. Keep `stable_source_row_id_v1`, `source_file`, `source_logical_record_number`, original values and lineage. In DEVELOPMENT, join Stage 8 `representation_occurrence_v1` on `stable_source_row_id_v1` and `stage08_representation`. Keep `stage08_source_row_ordinal`, `stage08_representation_ordinal` and `stage06_exact_candidate_id` as checked lineage. Provider `id` is an original value. |
| Representation to request | Anchor Stage 10 `query_family_decision` on the Stage 8 occurrence and keep `query_context_id`, `family_decision_id` and all decisions. The nullable `hypothesis_id` joins `query_hypothesis` only for `FIRST_MEMBER` and `CONVERGENT_MEMBER`. Verify row, representation, context and exact candidate across records. `NONE` decisions have no downstream request and remain in the audit. Stage 11 `hypothesis_request_map` joins `hypothesis_id` to `query_semantic_id`, which identifies the full `semantic_request.core`. Distinct families can share that identity. |
| Request to result | Join Stage 12 `request_execution.query_semantic_id` within the bound projection and retrieval policy. Key `request_candidate` by `request_execution_id, rank` inside `response_projection_id`. Cross-check `response_sha256`, record `raw_feature_sha256` and retain feature offsets/lengths and the raw capture reference. Keep original Pelias rank and all raw features. Names, geometries and coordinates remain source claims. |
| v0.1 response variant | Join per-file `request_map` on `source_file, source_logical_record_number`, verifying `stable_source_row_id_v1` against the immutable row. Keep `representation`, `query_semantic_id`, `processing_status` and nullable `request_execution_id`. Use `request-executions.json` and the manifest's `candidate_artifacts` (the `candidates` part). For the proposed namespace, hash the Stage 12 canonical JSON of a fixed object with `version=STAGE13_V01_PROJECTION_BINDING_V1`, `response_manifest_sha256`, `candidate_part_sha256`, `candidate_schema_sha256` and `response_origin` (digest values are lowercase hex). The delivery schema does not expose the scientific `response_projection_id`. The inline offline `geographic_candidates` projection lacks the component and capture fields this contract needs. |
| Profile and provenance | Pin exact input manifests, logical or part digests, schemas, retrieval/profile and validation/materialization identities, and score policy/version plus normalization assets. Scientific immutable provenance retains `pelias_deployment_fingerprint`, `index_data_identity` and `effective_behavior_id`. Where an authorized observation contract applies, keep its observation binding, campaign, raw capture, service window and closure evidence as observations. Preserve v0.1 manifest `binding`, `response_origin` and any `interval_closure_sha256`. Profiles, snapshot/split, provenance modes and observation windows are separate comparison domains. |

Admit inputs with their existing read-only reopen checks and the shared execution
guard for any authorized protected computation. For v0.1, take the expected response
manifest digest separately from the directory. Reopen the offline snapshot via
`response_snapshot.open_snapshot`. That verifies the original work only. Verify
the response manifest, part and schema hashes, expected profile/snapshot/workload
and selected execution identities, closure and raw evidence independently.
Require the existing projection and strict capture checks to the extent they can
verify the artifact offline. Missing admissible validation evidence blocks real
input admission. Stage 13 does not invoke `responses._execute`, a replay or dispatch
loop, authorization issuance, or transport.

Require integrity and exact membership in both directions for each bound join.
Compare the Stage 10 admitted hypotheses to the Stage 11 map and canonical semantic
registry. Keep absent hypotheses and v0.1 unselected or pending executions as explicit
states via left joins. Check the exact executed-ID set for the selected workload
and match every returned feature to its request, response digest and rank. Check
ranks against declared `candidate_count` or the independently verified delivery
candidate index and capture, including successful empty, failed/uncertain and
pending outcomes. Every required rank must be present and attributable to one execution. Extra ranks,
orphan links, wrong modes, unknown schemas, missing expected rows, or mixed profiles
fail the binding before score publication. Optional or unavailable component evidence
is explicitly missing. It cannot cover a failed bound join. Compare every eligible
candidate, including high-fanout requests and repeated features at distinct ranks.

New, proposed Parquet relations follow. All child keys inherit the artifact binding.

| Relation | Grain and content |
| --- | --- |
| `score_row` | One per source row. Retain original keys and pointers to unchanged source values, keep original processing status/reason and summarize eligibility, pending, failure/uncertain, valid empty, and scored link counts separately. Mixed outcomes retain all counts. A no-query row remains present. |
| `score_request_link` | One per applicable upstream source/representation/hypothesis/family/request link, including links with no candidate. Use the actual Stage 10 link identity for DEVELOPMENT and source key plus representation and semantic ID for v0.1. Preserve original link status/reason and execution identity when present. |
| `score_candidate` | One per source row × projection namespace × `request_execution_id` × original `rank`. Store semantic request ID, raw pointers and provenance, evidence states and totals, convergence disposition, evidence tie group, sort key, score position and first deciding comparison per adjacent rank. |
| `score_candidate_link` | Map each scored candidate to every link for that row with that execution. A request used by several rows or representations retains all links. The same execution/rank contributes only once to a given row's ordered list. No candidate links are fabricated for pending, failed or empty executions. |
| `score_evidence`, `score_convergence` | For each scored candidate and field, keep original field pointers, normalization/policy, authority and ancestry, all considered comparisons with state/reason and the selected reduction. Per row and entity bucket, keep exact member keys, qualifying semantic/representation/anchor keys, disagreement and eligibility reasons, and the awarded bit. |

The implementation should reuse typed models and validators, with Arrow/Parquet and
bounded DuckDB joins ordered or partitioned by complete rows/requests. Do not collect
global Python expected sets. Write separately from both input artifacts. The initial
offline implementation verifies both-direction counts/digests and reopens its own
outputs before considering a result published. It must leave the input snapshots and
unselected v0.1 links unchanged.

## 2. Component comparisons

The first baseline uses exact normalized evidence. Pin the field rules and assets,
preserve original values, apply NFC and outer whitespace trimming, and allow casefold
or format handling only in a versioned field/script rule table. Default country-specific
alias, case and separator tables are empty apart from the bound ISO alpha-2/alpha-3
mapping and typed field registries. A rule records each applied transformation. Do not
translate or strip script/diacritics, cast postal codes or house numbers to integers,
infer fields from `label`/`name`, or derive a country from a filter, filename or
missing echo. No fuzzy contribution in this baseline. Any bounded RapidFuzz experiment
needs a separately specified country/script coverage, input limits and cutoffs.

| Field | Row/reference side and candidate side | Proposed exact points |
| --- | --- | ---: |
| Country | Valid `stage03_clean_country_iso_code` via the pinned ISO asset versus explicit `country_a` with documented code semantics, or a separately approved typed country crosswalk. `country` and `country_gid` are retained. The request boundary and repeated echo add zero corroboration. A different valid explicit country with a reliable row anchor is a strong contradiction. Unknown/missing values leave the comparison unmade. | 2 |
| Postcode | `stage03_clean_postcode` versus `postalcode` under verified country and the same full-code scope. Preserve leading zeros and each script. Format/prefix variants are comparable only under a reviewed rule. Different full codes are a strong contradiction only under a certified nonoverlap rule for that context. | 3 |
| Locality | `stage03_clean_city` or a typed and linked locality witness versus `locality`/`locality_gid` at the same level. GID comparison requires a reviewed crosswalk. Borough, localadmin and city can have different functions. Unresolved name conflicts or levels remain visible in the evidence. | 2 |
| Admin | `stage03_clean_region_in_country` or a typed administrative witness aligned to one documented level among `localadmin`, `county`, `macrocounty`, `region`, `macroregion`, their GIDs or appropriate code fields. No mixing city and admin votes for one origin field, and no accumulation across several admin levels. | 1 |
| Street | A uniquely typed trusted source anchor or independent typed witness versus `street`, at matching country/address scope. Preserve directional, suffix and script distinctions. Typed, unambiguous parser-only agreement is `COMPATIBLE`. | 4 |
| House number | A uniquely typed trusted source anchor or independent typed witness versus `housenumber`, with a common street/locality scope. Preserve suffixes, ranges, subunits and formatting. Parser-only agreement and unconfirmed range/interpolation remain separately inspectable. | 5 |

A trusted anchor is an input field admitted by the versioned authority table with a
valid value, known semantic scope and no unresolved conflict with another admitted
anchor. Trust is for a specific comparison, subject to DEVELOPMENT validation. For
initial fixtures, the registry admits a valid structured source country, scoped
full postcode, and structured matching-level locality/admin. Street and house are
exact only with an explicitly typed authoritative anchor; natural-language source
lines and unadjudicated parser output are never promoted to that status. The v0.1
delivery provides cleaned country/postcode/city/region and the
`stage05_standard_candidate_clean` / `stage05_native_candidate_clean` values
with contributing-line masks. It does not provide typed trusted street or house
fields, accepted parser evidence, or Stage 9 evidence for that population. An
implementation cannot use an address text match to attach DEVELOPMENT references.

Require an explicit country match to compare noncountry components, with an exception
only for an approved independently witnessed equivalent country scope when the
candidate country is missing. A strong explicit country contradiction blocks every
noncountry positive claim and corroboration. A full postcode requires comparable
national code scope. Locality and admin names require known same-type scope.
Street requires equivalent typed locality/parent scope. House number also requires
an exact trusted street comparison or an approved typed street equivalence.
Keep geographically ambiguous comparisons as `NOT_COMPARABLE`, even when the
strings match. These prerequisites establish comparability, without adding points
for the prerequisite a second time.

For parser evidence, reuse Stage 8 `parser_component_evidence` keyed by
`stage06_exact_candidate_id, stage08_component_ordinal`. Use
`stage08_safe_parser_evidence_component`, `stage08_label_mapping_status` and the
raw label/value to verify typed attribution through the row's representation.
The component schema has no parser span. A uniquely mapped component consistent
with its actual original lineage can supply `COMPATIBLE`. Where field provenance
is uncertain, use the known shared representation origin or record unknown
origin. Competing parses or ambiguous component attribution stay unscorable. A parse
and its original line belong to one source evidence group. Candidate agreement with
the complete query string, the parser's formatting, and the parsed fields does not
yield multiple votes for that origin.

For independent references, reuse the Stage 9 `candidate_reference_evidence`
scope/argument/capability and witness checks as used by Stage 10's typed
`ReferenceAccess`. Verify `stage06_exact_candidate_id`, row identity when scoped
to a row, `reference_asset_id`, `reference_version_id`, `capability_id`,
`rule_capability_id`, normalized argument typed field/scope and exact witness
(`single_witness` or `match_set_id`). A `SUPPORTED` result is about the
upstream claim. The actual Pelias field still has to agree with the verified
witness. A `CONTRADICTED` result is about the upstream claim versus a reference
and does not automatically contradict a Pelias feature. `NOT_FOUND` and
`NOT_EVALUABLE` provide no negative evidence. Stage 9 supplies no street or house
truth here. Independence requires recorded ancestry disjoint from the source
claim and the candidate provider for the scoped claim, checked with `lineage`
including `pelias_overlap`. Known overlap or unknown ancestry earns no
independence point. An overlap flag alone cannot establish disjoint ancestry.
Multiple witnesses from the same family are one corroboration. A witness used
to create an otherwise missing exact anchor cannot also earn a corroboration
point anywhere for the same underlying claim. A corroboration bit requires an
existing exact field match and an independently supported witness to that same
scoped claim. Independent corroboration is capped at one per candidate across
all fields.

Reduce each field once, in this order.

1. Record source/candidate presence flags separately (including when both are
   absent), comparison pointers and rejected evidence. An unresolved conflict
   among admitted source-side anchors gives `SOURCE_CONFLICT`. Multiple
   conflicting typed candidate values give `CANDIDATE_CONFLICT`. If both apply,
   keep both reasons and use `SOURCE_CONFLICT` as the primary state.
2. With no source assertion or no candidate value, emit `MISSING_SOURCE` or
   `MISSING_CANDIDATE` (when both, use `MISSING_SOURCE` with both flags). When
   values are present but fail declared type, scope or normalization, emit
   `NOT_COMPARABLE`. The candidate must be a valid Stage 12 projected feature.
3. For comparable pairs, trusted equality gives `MATCH`. An enabled rule
   certifying positively incompatible values in the same scope gives
   `STRONG_CONTRADICTION`. The initial enabled rule is explicit valid country
   mismatch. Postcode nonoverlap is disabled until specifically registered.
   All other components need separate reviewed positive contradiction rules.
   Unambiguous lower-authority equality gives `COMPATIBLE`. Any remaining
   comparable but unequal pair gives `DISAGREEMENT`.
4. Record `REFERENCE_NOT_FOUND` and `REFERENCE_NOT_EVALUABLE` per reference attempt
   without overwriting field state. Keep all conflicting anchors and unresolved
   observations. Missing, conflicted and weak states earn zero. No majority vote
   breaks conflicting anchors.
5. For scoring, collapse duplicate assertions by underlying origin and atomic
   claim across fields as well as within a field. Multiple normalized forms,
   source/parse copies or reference lookups of the same asserted value keep one
   credited dimension. A claim with several equally valid field interpretations
   has unresolved typing and contributes zero. If several otherwise eligible
   fields still reuse the same claim, assign credit only to the field its typed
   origin declares. If no uniquely declared field exists, suppress all duplicate
   credit. Distinct typed source facts with distinct pointers remain separate.
   Comparability gates are not credits. Record every suppressed point or
   contradiction with the winning pointer or ambiguity reason.

## 3. Convergence, ranking and explanations

Convergence is consistency of retrieval for one row, inside one verified
comparison domain. It is not independent confirmation of geographic truth.

1. Within each row, bucket candidates with the same exact `(source, layer, gid)`.
   Where the profile documents stable scoped `source_id` semantics, a separately
   tagged `(source, layer, source_id)` bucket may cover candidates lacking `gid`.
   No bridging between key types, layers, sources or profiles. Candidates without
   eligible IDs remain individually rankable. Preserve points as returned; there
   is no coordinate-radius, label, fuzzy alias or transitive entity matching.
2. Certify the bucket only if there are no conflicting comparable component values
   among members and at least one layer-appropriate identity signature is common
   to its eligible supporting records. Proposed signatures are explicit country,
   locality, street and house for address; country, locality and street for street;
   country and full postcode for postcode; country and typed locality/admin for
   locality/admin. Compare exact typed values under the same field rules. An
   incompatible comparable component anywhere in the bucket vetoes its bit.
   Incomplete members stay inspectable and cannot contribute or receive the bit.
   Allow each participating member only if it has no strong contradiction and no
   unresolved source or candidate conflict on required signature fields.
   A repeated provider ID alone is insufficient.
3. Count successful distinct `query_semantic_id` values once per member bucket
   within the row. Shared IDs across files, repeated features, representation
   aliases and repeated family labels add no vote. Require at least one qualifying
   pair with distinct request IDs and distinct original address anchor footprints.
   Footprints are sets of originating row field pointers for address parts, plus
   documented common origin/derivation of those parts. Derive DEVELOPMENT sets
   only where the pinned Stage 10 transform/field decisions, removed source slots,
   and Stage 5/8 source lineage certify them. A v0.1 contributing-line mask
   identifies lines, without establishing that translations in distinct slots came
   from distinct origins. Require documented distinct origins, nonempty disjoint
   address footprints, and distinct address text under the pinned normalization.
   Shared country/postcode context is ignored when checking disjoint address origins.
   Case, formatting, transliteration and parser variants documented as descending
   from one anchor are one footprint. For unknown ancestry or a family without a
   certified footprint, keep retrieval agreement visible with zero convergence bit.
   This covers cross-query consistency within one representation if a pair meets
   exactly the same rules.
4. Award one convergence bit to a candidate only if its semantic request participates
   in a qualifying pair and that candidate itself meets all member requirements.
   For each standard/native request pair, report shared semantic identity,
   certified common entity, comparable distinct entities, or insufficient
   evidence. Shared identity has priority. For distinct IDs use a certified
   common key if present. Distinct entities requires all candidates in both
   successful nonempty executions to have certified comparable keys in the same
   key namespaces, with no common key. Failed, pending, empty or unresolved
   identity sets are insufficient for a divergence finding. A common key can
   be observed without the qualifying footprint. Emit the qualifying-pair bit
   independently and report counts of pair outcomes at row level. Neither
   the flags nor the bit gives independent-reference credit.

Proposed ordering compares, in this order:

1. Number of strongly contradictory fields ascending. Count each field once. Any
   zero-contradiction candidate precedes a positively contradicted one.
2. Sum of exact field points from the table descending. `MATCH` earns the field
   weight. The sum ranges 0–17.
3. Independent corroboration bit descending, then convergence bit descending.
   Both are tie-breaks on equal exact points. A candidate with an exact-evidence
   advantage retains it.
4. Stable total ordering for equal evidence using lexicographic unsigned bytes of
   `query_semantic_id`, then `request_execution_id`, then original `rank`
   ascending. Numeric rank compares candidates within an execution. Retain the
   common evidence tie group even though the mechanical order is unique.

Keep `confidence`, `match_type`, `accuracy`, `layer` and raw rank visible.
They have no evidence weight in the baseline. For every candidate emit the exact
ordering tuple, applicable anchor/witness pointers, excluded comparisons and
reason codes, and the first ordering dimension separating it from the previous
candidate. Distinguish an original Pelias rank, a Stage 13 evidence tie, and a
deterministic position within that tie. Scores and positions compare candidates
only within one row and eligible projection. They are ordinal evidence, with no
probability of relevance or precision implied. Rank-one status alone cannot
establish a match. Stage 14 owns all acceptance, granularity,
coordinates for use, and abstention decisions.

## 4. Synthetic acceptance specifications

All cases use fabricated data, eligible projection metadata, and the provisional
baseline. Short labels stand for actual field pointers/keys. Score examples use
`(strong contradictions, exact points, independent bit, convergence bit)`.

| Case | Exact fixture evidence | Expected result |
| --- | --- | --- |
| A. Lower Pelias rank wins | One fabricated row has `stage03_clean_country_iso_code=DE`, `stage03_clean_postcode='01234'`, `stage03_clean_city=Teststadt`, and registered typed street/house anchors `Probeweg` and `07A`. Rank 1 supplies matching country/postcode/locality only, at higher Pelias confidence. Rank 2 has comparable typed locality and street scopes and returns `country_a=DEU`, `postalcode='01234'`, `locality=Teststadt`, `street=Probeweg`, `housenumber=07A`. | Rank 2 `(0,16,0,0)` precedes rank 1 `(0,7,0,0)`. Leading zero and suffix survive. No final-match or granularity decision. |
| B. Missing stays distinct from mismatch | Source has locality, country and full postcode anchors. Both candidates match locality and country. Rank 1 lacks `postalcode`, rank 2 also lacks it and has `street=Probeweg`. The source has no trusted street anchor; there is one well-attributed parser-only `street=Probeweg`, and the tried postcode reference returns `NOT_FOUND`. | Both `(0,4,0,0)`; source rank orders the evidence tie. Record postcode missing on candidate and the separate failed reference lookup; rank 2 street is compatible and receives zero. |
| C. Positive conflict | Source `DE` and fictional `locality=Twin City` have trusted typed anchors. Rank 1 returns `AUT` and the same name. Rank 2 returns `DEU` and omits locality. A reference with unresolved ancestry also supports the rank 1 name. | Rank 2 `(0,2,0,0)` precedes rank 1 `(1,0,0,0)`. Candidate 1 locality is not comparable across the strong country conflict. Overlap does not corroborate. |
| D. Exact reuse versus convergence | Same source row has a qualifying standard query `q1` and native `q2` with certified different original footprints and address text. Both return identical typed address components and one eligible `(source,layer,gid)` (country/locality/street/house all match). One Pelias feature is repeated at a second rank for `q1`; `q1` also has a repeated family link and links to a second source row. | The first row retains all three ranked features and every link. These eligible first-row records score `(0,13,0,1)`; the bit remains one. The second row only has `q1` and earns zero convergence. Collapsing `q2` to `q1`, using the same original footprint, or dropping or contradicting its signature house value makes convergence zero. |
| E. Reference credit and conflict | Two candidates from different providers match structured country and full postcode. One verified exact scoped witness corroborates the existing postcode anchor. It has disjoint ancestry for candidate 1, but overlaps the provider ancestry of candidate 2 or has unknown ancestry for it. Use a separate variant where the witness supplies a missing source anchor rather than corroborating it. | `(0,5,1,0)` precedes `(0,5,0,0)`. A witness supplying an anchor adds no independence bonus for it. Changing a witness to an admitted conflicting anchor records `SOURCE_CONFLICT` and grants zero postcode points until resolved. |
| F. No output loss | One no-query row, one shared-request row with a scored execution and a pending link, a third row linked to that execution, one failed/uncertain request, and one independently valid empty response. | Every row and link survives. Candidates map to the two linked rows only. Pending, failed/uncertain, valid empty and no-query remain distinct. Change the traversal order of the same bound input rows and parts. The logical outputs and order are identical. Repacking or changing part bytes requires a new input binding. A candidate with a wrong execution/projection key, one dropped rank, or the same manifest path with a different receipt causes rejection before publication. |

## 5. DEVELOPMENT validation and authorization

Before evaluating weights, pin the accepted lineage, Stage 12 policy/result limit,
truth-label contract, sample/split definitions, analysis and uncertainty plan. Use
only explicitly authorized DEVELOPMENT. Independent adjudicators blinded to Pelias
and proposed score order should label address components, confirmed conflicts,
indeterminate fields and candidate/entity relevance per documented target, with
source provenance and adjudication of disagreements. Record reviewer agreement and
retain ambiguous/unknown labels as such. Avoid using the same reference records to
define truth and to score it. Group tune and validation partitions by original
source file, shared request and known duplicate/entity clusters. Do not split
connected groups across partitions; if coverage cannot support that, report the
limit. Seal the DEVELOPMENT validation partition before examining tune results.
Keep HOLDOUT sealed.

- Assess whether a relevant candidate exists within retrieval depth (oracle
  availability) separately from conditional reranking when a correct option is
  available. Compare paired against original Pelias order per request and a
  predeclared primary-query baseline for row-level cross-query tests. Report
  top-1/top-k relevance, reciprocal rank, strong-contradiction error and incidence,
  evidence ties, missingness, provenance coverage and origin/role changes. Use
  clustered uncertainty estimates at the available independent grouping level and
  report sample sizes and unresolved labels. Neither a top-k relevance label nor
  an improvement licenses final-coordinate use.
- Run ablations for exact-address versus geographic fields, parser support,
  independent-reference credit versus overlap-aware suppression, strong-conflict
  bucketing, standard/native roles, cross-query bit and origin/ID deduplication.
  Parser-only evidence has zero baseline weight; test any positive parser variant
  as a separately declared experimental policy. Review disagreement and high-fanout
  examples manually in the authorized environment.
- Check direction and uncertainty by country, script, standard/native availability,
  missing postcode/country, ambiguous house numbers, admin levels, reference
  coverage, layers/sources and source-file/cluster size. Include no-query and
  zero-result cases in coverage denominators. Report limited representation of
  small groups and use controlled aggregate export rules; do not claim geographic
  coverage from a small convenience set.
- The provisional point weights privilege explicit address components while
  keeping strong contradictions in a separate ordering tier. They are starting
  hypotheses. Justification requires paired improvements versus raw rank, an
  audit of contradicted candidates promoted or suppressed, and no unexplained
  material failures in protected country/script and missing-evidence strata.
  Numerical success margins, acceptable subgroup uncertainty, experimental fuzzy
  thresholds and production weights are unselected. Preregister them from
  DEVELOPMENT coverage and independent labeling feasibility before evaluation.
  Freeze any chosen policy only after independent review and a separate owner
  acceptance. No fixture outcome freezes weights or validates the scientific stage.

The adoption proposed here would authorize schema/validator, scoring and synthetic
verification only, through normal offline inputs. New real data reads, DEVELOPMENT
labeling/scoring runs, selection of scientific thresholds and live service work
require their applicable authority. Adoption leaves the Stage 12 scientific
acceptance boundary intact. Stage 12 retains calibration C, the predeclared
deeper tail audit T, review if useful depth remains unexplained, and selection of N
including complete direct-N retrieval if N differs from C. The four-request,
size-3 observational plan has no bearing on those decisions. Stage 14 stays closed.

## Source locators at the pinned revision

- `docs/PIPELINE.md` (active Stages 12–14), `docs/DECISIONS.md` (open Stage 13
  policy), `docs/stages/STAGE12_DESIGN_FREEZE.md`,
  `docs/stages/STAGE12_DATA_CONTRACT.md`, `docs/V0_1_RESPONSE_ADAPTER.md`.
- `src/safe_geocoding_pipeline/preprocessing/stages/`
  `s08_address_evidence.py`, `s09_reference_contract.py`,
  `s10_query_contract.py`, `s10_query_evidence.py`,
  `s11_semantic_contract.py`, `s12_retrieval_contract.py`,
  `s12_b2_calibration.py`. Reuse Stage 12 B2 typed evidence/ancestry checks where
  compatible. Its information tokens and tail witnesses are not candidate scores.
- `src/safe_geocoding_pipeline/delivery_v01/responses.py` for the
  delivery response mapping and registered Parquet projection.
- Sanitized verification next to this design at
  `../goethe-offline-1829317/verification-1829317.json`.
