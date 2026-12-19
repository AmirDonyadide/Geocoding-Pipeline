# SAFE Geocoding Pipeline · Engineering handover

**Current status for the offline candidate · 19 December 2026.** The
research question is how precisely we can geocode a supplied address,
which geographic evidence supports the result and when to abstain.
The company, address and association are given. Preserve company fields
for lineage only. They cannot influence ranking, review or usability.

The public repository includes the source, synthetic examples and sanitized
reports. Protected inputs, service credentials and research outputs remain
outside Git. Publishing the code grants no permission to run a real workload.

Start with the [Mac example](README.md#offline-quickstart). It creates
all inputs locally. Inspect the returned row before exploring the
[output dictionary](docs/runbooks/PER_FILE_DELIVERY.md#reading-the-package).
The [scientific pipeline](docs/PIPELINE.md), [dated evidence](docs/DEVELOPMENT_PROGRESS.md)
and [decisions](docs/DECISIONS.md) provide the background. Earlier design
records describe their own checkpoints.

## Stage checklist

**Accepted** applies only to the named population and substep. **Offline**
means tested on invented data. **Open** means no real acceptance or authority.

- Benchmark V1 stays bound to 1,405 files. DEVELOPMENT has 35,000 rows.
  The separate 15,000 HOLDOUT rows stay sealed.
- Production has 1,411 files and 141,048,582 rows. Only Stages 0 and 1
  are accepted. Stage 2 onward remains open throughout this population.

| Stage | DEVELOPMENT status | Delivered work and boundary |
|---|---|---|
| 0 Inventory | Accepted | Bound input files, hashes and logical CSV record counts including quoted newlines. |
| 1 Ingestion | Accepted | Preserved original text, row identity, file provenance and leading zeros in Parquet. |
| 2 Schema | Accepted | Retained 22 incoming fields and added four structural indicators. |
| 3 Cleaning | Accepted | Derived repaired text with reasons for encoding, control and whitespace changes. Originals remain intact. |
| 4 Case | Accepted | Created idempotent Unicode lowercase forms with standard and native scripts separate. |
| 5 Reconstruction | Accepted | Retained contributing lines without assuming a fixed role for any line number. |
| 6 Address sharing | Accepted | Mapped 69,747 occurrences to 51,779 exact candidates with every link retained. |
| 7 Parsing | Accepted | Recorded ordered libpostal components, warnings and empty parses. These are assertions. |
| 8 Evidence | Accepted | Reopened component, candidate and source associations. Parser ordinals alone do not locate literal source spans. |
| 9 References | Accepted | Checked scoped country, subdivision, locality and postal evidence. Gaps remain unknown. |
| 10 Queries | Accepted | Recorded 418,482 family decisions and 142,677 standard, native and alternative hypotheses. |
| 11 Requests | Accepted | Deduplicated to 105,805 semantic requests with complete map-back. |
| 12 Retrieval | 12A accepted, remainder open | Catalogue and lineage only. Synthetic calibration, depth and final projection paths exist. Real retrieval, calibration C, tail audit T and operational N remain outstanding. |
| 13 Scoring | Offline | Compare six geographic fields, suppress correlated credit, retain rank, ties, explanations and cross-query evidence. Provisional weights need independent study. |
| 14 Matching | Offline | S14.2 implements resolution, ambiguity, abstention and point checks. Synthetic coverage includes 49 numbered cases and 18 paired transformations. Real authority inputs and empirical validation remain open. |

Stage 12A job `1830962` reconciled 35,000 DEVELOPMENT rows and 105,805 unique
planned semantic requests. The owner acceptance record SHA-256 is
`61472f4bb860e2956e69a4b468e61e4b5ae887e33625b46d17748b639ca07eb3`.
This counts planned work, with no observed candidate pool implied.
Keep the [Stage 13 contract](docs/stages/STAGE13_SCORING_CONTRACT.md) and
[S14.2 adoption](docs/stages/stage14/S14_2_ADOPTION_V1.md) fixed. S14.1 is superseded.

## What was actually exercised

**Separate two-file pilot.** Job `1829317` verified 148,582 cleaned rows.
52,657 rows had plans and 95,925 lacked an eligible country-bound request.
101,239 representation links resolved to 75,469 unique planned requests.
Zero geocoder calls were made. The [pilot](docs/V0_1_COLLEAGUE_HANDOFF.md)
contains cleaning and plans only. It cannot certify retrieval or scoring.

**Integrated synthetic work.** The [B2 replay](docs/runbooks/STAGE12_14_OFFLINE.md)
checked direct retrieval and calibration reuse under distinct bindings.
The [geographic experiment](docs/runbooks/STAGE12_14_GEOGRAPHY.md) uses its own
fictional authorities. Do not attach those authorities to the per-file run.
The runnable v0.1 route reuses ingestion, cleaning and reconstruction with
a narrower query and capture contract. It preserves occurrences through
a disk-backed registry, partitioned simulated captures, the Stage 13 scorer,
the Stage 14 engine and sealed per-file Parquet outputs.

**Measured on the earlier reviewed Mac implementation** (`02a079aad7a7`,
451 checks passed). Four files with 10,000 synthetic rows yielded 10,001
representation links, 9,999 distinct requests, 79 response partitions,
19,996 returned features and 19,998 candidate associations. Recovery reused
60 of 80 committed output chunks with zero repeated captures. The 600-row
mixed case shared 149 of 283 requests across files. These measurements give
neither a SAFE service rate nor a production throughput estimate.

## How to read one result

In the README example, open `east.csv` logical record 1. Its counterpart in
the identical file has a different filename. Retain the full occurrence
key of filename, record number and stable row ID, even when IDs or bytes
repeat. Each alternative is keyed by execution and original rank within
the bound projection. Use the manifest's paths and complete links, never
a join on provider ID or a directory glob.

| Output | Interpretation |
|---|---|
| Candidate | Original rank and raw Point describe a simulated geocoder return. Only the private audit view shows the geometry. The score position can differ. Neither score nor provider confidence gives a calibrated probability. |
| Experimental suggestion | Traceable literal components can support a street or numbered suggestion within this returned pool. Interpolation remains inferred. Conflict, ambiguous units or missing alignment can block precision. No scientific acceptance or coordinate accompanies a suggestion. |
| Strict decision | `ACCEPTED` requires a supported scope. `EXACT_ADDRESS` identifies an observed address, `STREET_ADDRESS` a numbered civic location without exact proof, `STREET` a street only, `POSTCODE` a postal scope, `LOCALITY` a settlement and `ADMIN` an administrative area. `UNRESOLVED` gives no supported match. |
| Research point | Only an exact match passing separate method, boundary, reuse and positional uncertainty checks can qualify. Uncertainty describes location error separately from identity. Missing controls withhold coordinates even for an exact match. There is no research export in this example. |

In the small mixed example 56 decisions abstain, four have no eligible
query and four have successful empty results. The experimental column
separately contains 12 numbered, 24 street and 28 withheld suggestions.
The strongest candidate can remain unresolved because this fixture supplies
no independent scope registry. `ABSTAINED` retains candidates and reasons.
`NO_QUERY` has no eligible request. `EMPTY` has no returned features.
A failure records an error, uncertain delivery leaves dispatch unresolved
and pending work has no terminal result. None counts as an empty response.
Preserve incomplete attempts, never retry uncertain delivery automatically,
and follow the [recovery procedure](docs/runbooks/PER_FILE_DELIVERY.md#recovery-and-limits).

## Shortest route to real work

First re-establish authorized read-only site facts, the approved runtime,
private storage, isolation and withdrawal controls. Obtain release and
source-transfer approval for an exact reviewed revision before deployment.
No allocation or access is granted by this checkout.

1. For per-file portability use the [inactive synthetic trial](cluster/goethe_nhr/README.md#offline-candidate-trial)
   only if needed. This is separate from DEVELOPMENT qualification.
2. For the [native diagnostic](docs/stages/STAGE12B_NATIVE_BOUNDARY.md),
   independently enroll the exact release and both decisions, verify clocks
   and expiry, controller receipt isolation, storage, transfer and quotas.
   The current independently managed release path is a software requirement,
   not an established site service. B is one representative no-service job
   (2 CPUs, 6 GiB, 8,400 scheduler and 8,160 application seconds).
   Only after verified B success and dependent checks may POST_B use the
   separate 2 CPUs, 4 GiB, 1,800 scheduler and 900 native seconds. Both
   remain unissued. Confirm the applicable queue terms before enrollment.
3. Separately authorize the public qualification and review its evidence.
   Freeze deployment, operations, calibration and tail policies and preflight
   the exact workload before any protected dispatch. Review calibration,
   deeper tail and stability before selecting N. Reuse complete calibration
   only at the same depth under the adopted policy, otherwise obtain the
   full direct-N projection. Verify all original responses and map-back.

| Remaining interface | Who must supply or verify it |
|---|---|
| Parser to supplied text | Authorized data engineer must reopen accepted Stage 8 components and candidate associations against original representation and reconstruction lineage. Bind ordinals to unique reversible literal spans. The current suggestion adapter admits invented inputs only. |
| Final projection to scoring | Operator must reopen the accepted 12A catalogue read-only under exact acceptance pins. Implement and independently test the guarded [real input adapter](docs/stages/STAGE13_DEVELOPMENT_INPUT_BOUNDARY.md) for a final-role publication, original ranks, hashes, map-back, profile, policy, window and N. Synthetic closure cannot admit real rows. |
| Geographic controls | Reference steward and scientific lead must establish jurisdiction, vintage, independence, identity, method and uncertainty. There is no established trusted fine street/house source or authorized real final pool here. A parser cannot confer strict credit. |
| Evaluation | Research lead must reserve untouched connected DEVELOPMENT groups before tuning, label access or outcome inspection. Use identical pools, two independent blinded judgments and separate adjudication under the [feasibility protocol](docs/runbooks/PER_FILE_DELIVERY.md#future-development-feasibility-protocol). Report missing judgments and insufficient groups. Suggestions remain experimental. |
| Production and release | Engineering must qualify global reuse, spill, conflict checks, restart and per-file reconciliation at operational scale. Preserve fixture caps. The owner must approve scientific decisions, any final HOLDOUT evaluation, each production phase and the exact recipient scope and export separately. |

The scientific release remains open. Any reduced delivery to colleagues
also requires an explicit owner decision.
