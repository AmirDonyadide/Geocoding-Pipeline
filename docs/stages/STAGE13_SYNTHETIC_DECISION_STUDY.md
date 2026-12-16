# Synthetic Stage 12 and 13 decision study

This walkthrough reuses the accepted interface contracts and the existing
DEVELOPMENT-shaped invented source and lineage. Stages 12 and 13 remain subject
to their separate scientific and authorization gates.

## Run both Stage 12 final-publication paths

From the offline integration worktree, activate an environment with the
repository and test dependencies. Use a fresh private output directory.

```sh
umask 077
out="$(mktemp -d)"
PYTHONPATH=src python -m pytest -q --basetemp "$out" \
  tests/test_stage13_development_handoff.py \
  tests/test_stage13_grouped.py::test_hand_calculated_cluster_example \
  tests/test_stage13_blinded_labels.py &&
printf 'Synthetic results are in %s\n' "$out"
```

The two B2 cases start from synthetic source identities and Stage 8–9 evidence,
build Stage 10 hypotheses and Stage 11 semantic identities, and execute the
actual B2 workload and publication interfaces using an in-process fixture
transport. Both use fixture C=5 and T=12. The N=3 case retrieves the entire
direct workload at its own policy and execution identities. The N=5 case
reuses the complete calibration observations with their original attempts and
raw evidence. It opens a distinct sealed final publication and preserves the
calibration artifact. Both cases verify the final role before Stage 13 admits
it. These depths exercise software branches. Scientific C, T and N remain open.

| Output in each B2 case directory | How to read it |
| --- | --- |
| `invented-upstream/`, `stage11/` and `synthetic-request_links.csv` | Inspect the synthetic inputs and sealed semantic identities. Join the family and representation links to the full source occurrence and request. |
| `b2/final/` and `synthetic-depth-report.json` | Start at the reopened publication manifest. Inspect availability by role and depth, returned ranks, layers and providers, repeat and tail findings, source coverage, and the reuse or direct-retrieval requirement. Candidate availability and conservative witness novelty carry no relevance judgment. |
| `synthetic-source_rows.csv` and `synthetic-ranked_candidates.csv` | Inspect source coverage and the original Pelias rank, Stage 13 position, capture and feature digests, and component states. Import `postcode_text` as a string to retain leading zeroes. A no-query row remains in the source table and a successful zero result remains in the request table. |
| `synthetic-blinded-presentation.json`, reviews, `synthetic-private-case-map.json`, and `synthetic-adjudication.json` | The presentation has randomized anonymous case IDs and invented address text. The private map retains the occurrence, execution and original rank. Two separate synthetic sheets declare reference evidence. The report shows a disagreement as UNKNOWN before a third, separately bound decision. Cases lacking a complete review remain UNJUDGED. Known reference overlap and ambiguous outcomes have regression coverage. |
| `synthetic-paired-report.json` and `synthetic-experiments.json` | Inspect baseline coverage and paired results, connected grouping, uncertainty, order-only sensitivity, and subgroup counts. Subgroups for layers and providers mean presence among a unit's candidates and may overlap. |

The connected B2 example has one original source-file group, so its intervals
and tuning/validation split are unavailable. The separate
`synthetic-analytic-multigroup.json` demonstrates the inferred interval on an
explicit analytic fixture. In that example, clusters A and B have evaluable
pair differences `[1,1]` and `[-1]`. The overall unit-mean difference is
`1/3`. Whole-group draws yield possible differences of `1`, `1/3` and
`-1`. An unresolved label stays visible outside the comparable denominator.

## Experimental choices and denominators

Grouping joins entire source files, shared semantic requests, and explicit
entity or duplicate clusters transitively. The partition binds the population,
edge inventory, version, seed and group assignments. Assignments operate on
whole groups and use no candidate order or judgments. The emitted assignment
is a reproducibility example. The synthetic performance tables use the full
admitted fixture population. A missing entity inventory
entry is an error. An explicitly unknown entry supports descriptive observed
components and prevents uncertainty or split claims. An empty declared list
means the caller attests complete knowledge of that synthetic row's links.

The experimental bootstrap samples the same groups jointly for both orders
and divides summed paired differences by the number of comparable units in
each draw. This preserves the unit-weighted estimand with unequal group sizes.
For relevance availability, the paired cohort has known availability on both
sides. Ranking uses the existing complete, confirmed-relevance cohort and
metric-specific handling of earlier unresolved judgments. The reports include
group counts, largest contributing group, missing or unresolved pairs,
usable draws and leave-one-group-out changes where estimable. When resampling
runs, subtract usable draws from the configured total to count draws with a
zero denominator. The percentile interval uses empirical inverse-CDF endpoints.
The seed, confidence
level, replicate count and sparse-cohort minima are fixture inputs. Real analysis
still requires an approved sampling, estimand, weighting and uncertainty plan.

The ablations remove address points, geographic points, the conflict ordering
tier, certified reference credit, or convergence. The parser variant adds
explicit fixture points only for typed parser-compatible street and house
fields. It leaves the adopted scorer intact. All variants keep the same
source, candidate identities and label/primary bindings. A metric compares a
variant with the adopted score only on pairs determinate for both. Reference
overlap suppression remains enforced because the credit ablation starts from
the adopted scorer's certified credit. Candidate-pool changes such as
role-exclusive retrieval or alternate deduplication require a separately
declared comparison. This study reports representation availability, candidate
origin and shared-request fanout without attributing a causal effect to them.
Missing house-number ambiguity, reference independence or script information
stays visible as unsupported or uncredited.

## Future authorized DEVELOPMENT entry

Implement this entry as a distinct protected scope after approval. Reuse
the existing Stage 12 final reader, Stage 13 scorer, label identities and
paired calculations.

1. Require explicit DEVELOPMENT evaluation authority with a phase, approved
   input and output roots, and bound workload identities before opening any
   protected input. Enter via the shared Goethe compute guard and use the exact
   pushed revision and approved pinned runtime. The login node handles only
   orchestration. Create private 0700 directories and 0600 files on controlled
   storage. Log aggregate counts, timing and digests.
2. Require the exact independently reopened Stage 12 final manifest and seal,
   publication role, closure and provenance, and deployed retrieval profile.
   Pin the accepted operational N, N-decision digest, retrieval policy and
   candidate projection. Verify every expected semantic request and original
   rank. A calibration-only or tail-only artifact cannot be admitted.
3. Reconcile accepted Stage 6 and 8–11 source, occurrence, family and request
   manifests, original file and row identities, and evidence normalization,
   interpretation and provenance. Retain all source rows, including no-query
   rows. Recheck full execution linkage and the frozen response identities.
4. Bind the adopted preregistration, adjudication protocol and blinded review
   digests, exact label package, approved sampling/grouping declaration and
   sealed partition. Validate complete linkage, reference independence and
   candidate/rank digests before comparison. Preserve unresolved labels and
   coverage of the original approved population. Derive tuning and validation
   assignments before labels or ranking outcomes can influence them.
5. Produce separately scoped retrieval coverage, paired ranks, uncertainty and
   subgroup summaries. Validate denominators and artifact inventories before
   immutable publication and independent reopening. Return only reviewed
   sanitized aggregate evidence. Preserve unmatched, unresolved and low-
   granularity evidence for scientific review. Final-match decisions stay in
   Stage 14.

The existing synthetic bridge and study still reject a real DEVELOPMENT reader.
The real entry and decision thresholds remain separate work. The accepted
Stage 0–11 guards and historical Stage 12 validator were preserved. The already
reported downstream frozen Stage 10 inventory differences and
`S12_ACCEPTED_HISTORY_CHANGED` remain baseline validation limits.
