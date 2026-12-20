# Reviewer guide for address relevance and geographic evidence

This guide prepares reviewers and coordinators for the existing synthetic
interfaces. It does not authorize real labeling, protected input access, HOLDOUT
access, service calls, a cluster job, scientific acceptance or release. The
[joint evaluation protocol](../stages/STAGE13_14_EVALUATION_PROTOCOL.md) and
[Stage 13 preregistration](../stages/STAGE13_DEVELOPMENT_PREREGISTRATION.md)
remain proposals where their records say so. No metric threshold, sample size,
retrieval depth or reviewer assignment is selected here.

Use [evaluation readiness](EVALUATION_READINESS.md) for the applicable decision
record and [geographic evidence](GEOGRAPHIC_EVIDENCE.md) for reference custody.
This is a local preparation task. No cluster action is in scope. The batch
policy reference is
[`docs/DEVELOPMENT_WORKFLOW.md#goethe-nhr-batch-jobs`](../DEVELOPMENT_WORKFLOW.md#goethe-nhr-batch-jobs)
at Git revision `2141712e5fa5e9e542de14ac08e8f0629deb3696`.

## The review question

Locate the supplied address geographically. Accept the company, address and
their association as given under [D094](../DECISIONS.md#d094--geocode-the-supplied-address).
Do not investigate company existence, occupancy, activity, office type or dates.
Do not use a company search to resolve an uncertain geographic label.

Keep three questions separate.

| Question | Required evidence | What it cannot establish |
|---|---|---|
| Stage 13 address relevance | Independent attribution of a candidate to the supplied address entity at the declared endpoint | Coordinate accuracy, rooftop precision or final usability |
| Stage 14 geographic identity and tier | Independent entity identity and finest defensible resolution on each geographic axis | Positional accuracy from an address match alone |
| Point geometry and error | Independently established method and, for error, a comparable control with declared target, epoch, CRS and uncertainty | Application acceptance without its separately approved criterion |

A street or locality result can describe the right area while remaining
nonrelevant for the proposed address-entity endpoint. Record that distinction
without calling the supplied address invalid. Absence from a reference, a failed
lookup, missing components or a coarse candidate cannot prove a contradictory
address component. A contradiction needs positive comparable evidence.

## Coordinator custody and reviewer independence

1. Before real review, establish the separate workload and data-access authority,
   adopted endpoint and protocol, reference permissions, reviewer qualifications,
   sealed groups, exposure history and intended use. Stop if these are missing.
   The examples below only use invented fixtures.
2. Keep the original population and every source occurrence, including repeated
   addresses, cross-file copies, empty candidate pools and no-query rows. Keep
   no-query, zero-result, failed, uncertain and pending states distinct. Stage 13
   candidate sheets alone cannot represent all source-status denominators.
3. Keep the full identity map, random seed, source identifiers, original rank,
   scores, confidence, split, selected candidate and model decisions with a
   custodian who does not label. Pin presentation and map digests before review.
4. Give reviewers A and B the same anonymous presentation and approved reference
   materials through separate private workspaces. They work without discussion,
   access to each other's labels or model outputs. Separate reviewer IDs are
   necessary but do not prove separate humans or independent evidence. Inspect
   caller-supplied display text for embedded rank, score or source-identity cues.
   The API does not sanitize those free-text fields.
5. Review the ancestry of reference records against the scorer and retrieval
   sources. Record source family, version, date, snapshot/hash and any overlap
   in the coordinator worksheet below. A declaration of `INDEPENDENT` is not
   evidence that the underlying reference is independent.
6. Preserve each original submitted document and its digest before comparison.
   Do not edit a vote to manufacture agreement. A correction is a new version
   with its reason and lineage. Retain the superseded document.
7. Give a third reviewer the original blinded presentation, the disputed case or
   question identifiers and independently available evidence. Hide A/B votes,
   rationales, identities, model outputs and the private map. Obtain a fresh
   judgment before revealing previous opinions. The coordinator attaches the
   two original review digests as `prior_reviews` during import. Those hashes
   bind custody without revealing the votes. Preserve the third submission.
8. Resolve only eligible disagreements. Report omitted endpoints and unresolved
   disputes explicitly. A third reviewer cannot supply a missing independent
   assessment. At Stage 13, omit such a case from third adjudication even though
   the helper accepts a broader set of differing outcomes. Stage 14 rejects an
   adjudication over an omitted or explicitly `UNJUDGED` independent vote.

For Stage 14, release `identity_cases` first. Seal the identity/entity/tier and
pool-opportunity submissions before releasing `geometry_cases` and the
predeclared point targets. The API returns both phases together and does not
enforce human access order. The coordinator retains the complete presentation
for hashing and import. Reviewers receive phase-specific views, never the
private map. Do not infer the control target from the selected point.

## Labeling rules and blank worksheets

No answer is preselected. A blank template value is `null` and is not a valid
submitted judgment. Fill it deliberately or leave the endpoint omitted and
record why in the review log. Never replace blanks with negative labels.

| Evidence situation | Stage 13 relevance | Stage 14 proposition |
|---|---|---|
| Independent evidence establishes the declared proposition | `RELEVANT` | `TRUE` |
| Independent evidence establishes a different entity or disproves the proposition | `NOT_RELEVANT` | `FALSE` |
| Evidence is insufficient | `UNKNOWN` | `UNKNOWN` |
| Multiple plausible interpretations remain | `AMBIGUOUS` | `AMBIGUOUS` |
| No assessment submitted | Omit the case, reported as `UNJUDGED` | Omit the question, reported as `MISSING` with `UNJUDGED`, or submit explicit `UNJUDGED` |

Stage 13 uses `case_id`, `relevance`, `reference_id`, `reference_date`,
`reference_independence` and `reason`. Its accepted independence values are
`INDEPENDENT`, `OVERLAP` and `UNKNOWN`. Every submitted judgment needs a
nonempty reference identifier, reason and ISO `YYYY-MM-DD` date, including an
unresolved judgment. If no such evidence record exists, omit the case and
explain the missing assessment in the worksheet. Do not fabricate a reference.
Explicit `UNJUDGED` is not an accepted Stage 13 submission value.

Stage 14 uses `question`, `value` and the same four evidence fields. Its
independence values are `INDEPENDENT`, `DEPENDENT` and `UNKNOWN`. Conclusive
values require a dated nonempty reference declared `INDEPENDENT`. The actual
question inventory and allowable values come from `presentation["questions"]`.

| Stage 14 question | Deliberate answer |
|---|---|
| `identity\|case\|candidate\|axis` | `TRUE`, `FALSE`, `UNKNOWN`, `AMBIGUOUS` or `UNJUDGED` |
| `entity\|case\|candidate\|axis` | Independent `{namespace, version, level, code}` or an indeterminate state |
| `tier\|case\|axis` | Finest supported tier for that axis or an indeterminate state |
| `method\|case\|candidate` | Independently supported geometry class or an indeterminate state |
| `opportunity\|case` | Whether any valid geographic assertion is supportable from the pool, independently of the model's abstention |
| `control\|case` | Comparable independent control or an indeterminate state |

Axes are `ADDRESS`, `STREET`, `POSTCODE`, `LOCALITY` and `ADMIN`. `ADDRESS`
supports `UNRESOLVED`, `STREET_ADDRESS` and `EXACT_ADDRESS`. Each other axis
supports `UNRESOLVED` and its own named tier. Postal, locality and administrative
axes are parallel. Do not arrange them as a single precision ladder. Derive
typed entity keys independently rather than copying the model's selected key.

Geometry classes include `NONE`, `INTERPOLATED`, `COARSE_CENTROID`,
`PARCEL_CLAIM`, `ROOF_CLAIM`, `VERIFIED_BUILDING` and `VERIFIED_ENTRANCE`.
A provider's rooftop claim is not independent verification. A point control
needs exactly `longitude`, `latitude`, `target`, `epoch`, `crs`, `method`,
`uncertainty_kind`, `uncertainty_m` and `coverage`. Coordinates use longitude
then latitude in `OGC:CRS84`. `HARD_BOUND` requires finite nonnegative metres
and null coverage. `CONDITIONAL_QUANTILE` requires finite nonnegative metres
and coverage strictly between zero and one. Verify source and uncertainty
provenance separately. Never invent an error bound to satisfy the schema.

Copy these blank rows into a controlled worksheet for an authorized review.
The software judgment schemas are exact, so retain these audit columns in a
separate sidecar, rather than adding them to a submitted judgment.

| Review log field | Value to enter |
|---|---|
| Anonymous case and question ID | |
| Reviewer ID and submission version | |
| Endpoint, geographic axis and target epoch | |
| Reference record ID, source family and version | |
| Reference date, controlled snapshot location and digest | |
| Scorer or provider source overlap and independence evidence | |
| Observed component agreement or positive contradiction | |
| Finest supported tier and remaining alternatives | |
| Geometry method or control provenance and uncertainty meaning | |
| Missing evidence, omitted question and reason | |
| Prior exposure or accidental unblinding and coordinator disposition | |

If the packet is corrupted, a source is unavailable or unblinding occurs, stop
that assessment, preserve what happened and tell the coordinator. Do not look
up protected addresses on a public website or send them to an LLM. Work within
the approved local reference scope. HOLDOUT remains sealed.

## Run the fixed synthetic rehearsal

From the repository root, use the existing geographic environment. The
following overlay was tested on this Mac. For another existing environment,
set `V01_GEO_ENV` to its location using the
[execution guide](../EXECUTION.md#running-the-tests). It must provide pyproj
3.7.2, native PROJ 9.8.1 and the same Python ABI. This exercise installs nothing.

```sh
export V01_ENV="$PWD/.venv"
export V01_GEO_ENV="$HOME/anaconda3/envs/safe-geocoding"
export PROJ_NETWORK=OFF
export PROJ_DATA="$V01_GEO_ENV/share/proj"
export PYTHONPATH="src:scripts:tests:$V01_ENV/lib/python3.14/site-packages:$V01_GEO_ENV/lib/python3.14/site-packages"
"$V01_ENV/bin/python" -B scripts/reviewer_rehearsal.py
```

The [typed rehearsal command](../../scripts/reviewer_rehearsal.py) accepts no
input, output-path, service or population arguments. It creates a fresh
exclusive private directory in system temporary storage and prints that path.
Directories are `0700` and files are `0600`. Each invocation preserves a
separate result. Existing files are never overwritten. Only fixed invented
fixtures are used and environment values are not serialized into the packets.
The Python API is `reviewer_rehearsal.rehearse()` and takes no arguments.

Expected results are fixed software checks.

| Check | Expected result |
|---|---|
| Stage 13 original disagreement | One case |
| Stage 13 before third review | Two `UNKNOWN`, one `AMBIGUOUS`, one `UNJUDGED` |
| Stage 13 after third review | One each of `RELEVANT`, `UNKNOWN`, `AMBIGUOUS`, `UNJUDGED` |
| Stage 13 emitted labels | Three labels, with the unjudged case retained in the report |
| Stage 14 population | Two source occurrences, one accepted and one no-query |
| Stage 14 disputed identity | `DISPUTED` before third review and `ADJUDICATED` afterward |
| Stage 14 accepted precision and label coverage | Both one, on the one synthetic acceptance |
| Stage 14 independent control | Missing, with zero positional error observations |
| Scientific acceptance | `OPEN` |

Scripted answers demonstrate binding and missingness. They do not establish
real reviewer independence or empirical accuracy. No selected entity or
coordinate is copied into the invented answer card.

## Practice with the generated worksheets

Treat the printed output path as the rehearsal root. The following paths are
relative to it.

| Artifact | Recipient and action |
|---|---|
| `stage13/reviewer-a/` and `stage13/reviewer-b/` | Distribute each directory separately. Each has an anonymous presentation and `blank-judgments.json` with no selected answers. |
| `stage13/custodian/` | Keep the private case map and pinned digests with the coordinator. |
| `stage13/checks/` | Coordinator-only invented submissions, before/after reports and imported labels. |
| `stage14/reviewer-a/` and `stage14/reviewer-b/` | Distribute identity forms and blank identity judgments separately. Geometry is withheld. |
| `stage14/custodian/` | Keep the complete presentation, private map, digests and each reviewer's geometry forms. Release the geometry forms only after identity submissions are sealed. |
| `stage14/checks/` | Coordinator-only invented submissions, disagreement dispositions, resolved endpoints and descriptive report. |

Do not share the temporary root. The directory names do not enforce role
separation for someone who can read the entire root. Keep scripted submissions
and answer cards away from practicing reviewers until their independent work
is complete. Invented reference IDs are fixture markers, not external sources.

A reviewer deliberately fills each `null` answer and evidence field, or omits
that endpoint with a reason in the sidecar worksheet. Do not import an unchanged
blank template. Use the actual interface inventories described above.

For Stage 13, the coordinator uses
[`scoring_v01.blinded_labels`](../../src/safe_geocoding_pipeline/scoring_v01/blinded_labels.py).
Call `review(presentation, reviewer_id, judgments)` separately for A and B.
Before importing, pin the original presentation, map and submitted document
digests using `s12_b2_contract.digest`. Call `resolve` with the original
`binding`, `expected_presentation_sha256`, `expected_map_sha256` and
`expected_review_sha256`. For a third review, add `prior_reviews` containing
both original review digests to `review`, then supply `adjudication` and
`expected_adjudication_sha256` to `resolve`. Obtain the third judgment under
the blinded custody procedure before attaching those hashes.

The Stage 13 binding has exactly `stage11_manifest_sha256`,
`stage12_manifest_sha256`, `stage12_projection_id` and `n_decision_sha256`.
The private map retains source file, logical record, stable row ID, execution,
original Pelias rank and raw feature digest. Do not reuse labels after a
binding change. Reference overlap or unknown independence cannot establish a
conclusive label. An unadjudicated disagreement becomes `UNKNOWN`. An incomplete
pair becomes `UNJUDGED` and is absent from the returned label list while
remaining in the disposition report.

For Stage 14, the coordinator uses
[`matching_v01.review_evaluation`](../../src/safe_geocoding_pipeline/matching_v01/review_evaluation.py).
Combine the sealed identity list and later geometry list for each reviewer.
Call `review(presentation, reviewer_id, judgments)` with the original complete
presentation. Do not substitute a phase-specific view. Pin the presentation,
map and review digests using `model.digest(value).hex()`, then use `resolve`
with the same expected-digest arguments as Stage 13, without `binding`.
A third submission uses the same `prior_reviews`, `adjudication` and
`expected_adjudication_sha256` pattern. Call
`evaluate(packets, decisions, private_map, resolved,
expected_resolved_sha256=resolved_digest)` only after pinning the resolved
result. The command demonstrates these exact calls end to end.

Stage 14's private map contains tuples and binary identities. Its file uses
`model.pack`. Restore it with `model.unpack`, then verify the original map
digest before import. Ordinary JSON serialization of that map loses required
types or fails. Reviewer presentations and judgment lists use ordinary JSON.
The command checks this round trip. Registered synthetic B2 review preparation
also needs `registered_sources` as described in the
[Stage 14 interface walkthrough](../stages/stage14/OFFLINE_REVIEW.md).

An accepted address without an independent control has no positional error
measurement. A missing identity, entity or tier can leave acceptance
indeterminate even when another endpoint is known. Missing postcode, locality
and administrative assessments remain missing. API success supplies no label.

## Coordinator closeout and stop point

Retain presentations, private maps, original judgments, submitted versions,
reference worksheets, pinned digests, disagreement dispositions and the exact
code/protocol revision in their authorized controlled location. The rehearsal
writes private files and refuses to overwrite existing files. It is a small
synthetic exercise, not a protected publication or scale-ready review service.
Do not commit real packets or row-level judgments to Git.

Inspect Stage 13 `jointly_reviewed_cases`, `disagreements`, `outcome_counts`
and per-case dispositions. Report retrieval availability separately from
ranking quality. Do not count unjudged or unresolved candidates as irrelevant.
For actual ranking comparison use the bound labels with the adopted evaluator
and approved denominator plan, rather than calculating accuracy from the
candidate sheet. See the
[synthetic decision study](../stages/STAGE13_SYNTHETIC_DECISION_STUDY.md).

Inspect Stage 14 `agreement`, `cross_tabs`, all endpoint states and source-status
counts. For T correct, W wrong and U indeterminate acceptances, the existing
report uses T/(T+W) for judged precision and (T+W)/(T+W+U) for label coverage.
Its all-acceptance bounds are T/(T+W+U) and (T+U)/(T+W+U). Undefined
denominators remain null. These bounds describe missing judgments, not sampling
uncertainty. Report pool opportunity and abstention separately. Keep positional
errors restricted to controls with matching target, epoch and CRS, and retain
reference uncertainty separately from model uncertainty.

Stop at the scientific acceptance boundary. Software checks, synthetic
agreement and descriptive results grant no new scientific acceptance or release
authority. Record remaining unresolved evidence and the owner decision needed.
No company verification, automatic adjudication, live execution or threshold
selection is part of this guide.

## Local verification

With the existing overlay above, run each file separately. The guide tests
call the typed rehearsal API, verify blank templates, private views, map
round trips and fresh output, and reject operational CLI arguments and attempts
to overwrite existing files. They also check that environment values are not
serialized. The existing interface suites cover altered bindings, duplicate
reviewers, missing votes, reference dependence and incompatible controls.

```sh
PROJ_NETWORK=OFF .venv/bin/python -B -m pytest -q -p no:cacheprovider tests/test_reviewer_guide.py
PROJ_NETWORK=OFF .venv/bin/python -B -m pytest -q -p no:cacheprovider tests/test_stage13_blinded_labels.py
PROJ_NETWORK=OFF .venv/bin/python -B -m pytest -q -p no:cacheprovider tests/test_stage14_review_evaluation.py
```
