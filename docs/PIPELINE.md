# SAFE geocoding pipeline

## Scope and status

[Decision D094](DECISIONS.md#d094--geocode-the-supplied-address) applies throughout.
Assume the supplied company and address exist and belong together. Resolve the
geography of that address. No stage verifies the company's presence, tenancy or
activity. Labels, tests and usable coordinates depend only on address and
geographic evidence.

This specification describes the scientific method. Check
[DEVELOPMENT progress](DEVELOPMENT_PROGRESS.md) for the applicable population
and [stage records](stages/README.md) for the exact contract at each step.

| Scope | Latest accepted work | Open work |
|---|---|---|
| DEVELOPMENT | Stages 0–11 and [12A catalogue and lineage](../reports/README.md#engineering-checkpoints) | Retrieval, operational depth, scoring and geographic validation |
| Production | Inventory and ingestion for 1,411 files | Stage 2 onward |

The [per-file example](../README.md#offline-quickstart) exercises parts of
the method using synthetic responses. Original contracts preserve the
state at their freeze. Use the [dated reports](../reports/development/README.md)
and [checkpoint history](history/DEVELOPMENT_CHECKPOINTS.md) to trace
failed candidates, repairs and later decisions.

## Cross-stage scientific rules

- Raw source values are immutable; transformations add derived fields.
- `stable_source_row_id_v1` and source provenance persist unchanged.
- Source rows are never deduplicated away. Candidate/query deduplication retains
  a complete source-row map-back.
- Postal codes remain strings; Unicode and native scripts are preserved.
- Standard and native Orbis representations remain separate candidates.
- Combine nonempty address lines in their source order within each representation.
- Stage 10 transliteration is a separate derived hypothesis; native text
  remains exact.
- Absence from an open reference is not invalidity. `MISMATCH` requires strong
  positive contradictory evidence.
- Legacy/later-stage validation statuses are `CONFIRMED`, `MISMATCH`,
  `NOT_FOUND`, `AMBIGUOUS`, `UNSUPPORTED`, and `INVALID_FORMAT`. The accepted
  Stage 9 evidence contract uses its own four-state model below.
- Protected address values never leave controlled infrastructure.
- Pandas is not used for production transformations; it is permitted for small
  DEVELOPMENT inspection.

## Dependency flow

| Step | Scientific responsibility |
|---|---|
| [0–2](#stage-0--source-inventory) | Inventory the source, preserve decoded fields and record structural checks |
| [3–6](#stage-3--safe-text-cleaning) | Clean, lowercase and reconstruct addresses. Share exact candidates and keep every occurrence. |
| [7–9](#stage-7--libpostal-parsing) | Preserve the parser output, project evidence and check references |
| [10–11](#stage-10--multi-hypothesis-query-plan-generation) | Construct hypotheses and identify shared requests |
| [12](#stage-12--self-hosted-safe-pelias-top-n-retrieval) | Calibrate retrieval depth, retain responses and map candidates back |
| [13](#stage-13--result-evidence-scoring-and-cross-query-convergence) | Score and order candidates for each source occurrence |
| [14](#stage-14--final-match-granularity-and-abstention) | Decide resolution and point quality or abstain |

Each stage requires its own approved design,
authorized execution, DEVELOPMENT evidence, independent review and owner
acceptance, then stops. The [current geocoding gate](#current-safe-pelias-boundary)
remains in force.

## Stage 0 — Source inventory

- **Purpose:** Freeze the exact source population and establish parser, schema,
  count, anomaly, hash, and identity evidence without transforming rows.
- **Input:** Immutable source CSV scope plus the accepted Stage 0 inventory
  contract.
- **Output:** Population scope, file manifest, parser/schema evidence,
  scientific inventory fingerprints, and explicit diagnostics.
- **Primary libraries:** canonical Stage 0 scanner, Python `hashlib`, Python
  `csv`.
- **Data effect:** None. It reads and reports; it does not rewrite source data.
- **Status:** **ACCEPTED** on DEVELOPMENT and production. Production status is
  `NEW_STAGE0_1411_ACCEPTED` for 1,411 files and 141,048,582 rows.
- **Acceptance requirement:** Exact authorized path population, hashes, logical
  record counts, parser/schema outcome for every file, source immutability,
  protected permissions, sanitized reporting, and independent review.

## Stage 1 — Lossless ingestion

- **Purpose:** Convert logical CSV records into validated columnar storage while
  preserving every source value and adding stable provenance.
- **Input:** Accepted Stage 0 scope/manifest and immutable CSV files.
- **Output:** PyArrow/Parquet shards with 15 source strings plus provenance,
  including `stable_source_row_id_v1`; manifest, reconciliation, and logical
  fingerprint evidence.
- **Primary libraries:** PyArrow/Parquet and DuckDB. Python CSV behavior remains
  bound to the accepted source contract.
  Current Stage 1 code validates/adopts existing ingestion bundles; the
  historical conversion runner is removed.
- **Data effect:** Physical representation changes from CSV to Parquet; decoded
  source string values do not change.
- **Status:** **ACCEPTED** on DEVELOPMENT and production. Production status is
  `NEW_STAGE1_1411_ACCEPTED` for `production_population_1411_v1`.
- **Acceptance requirement:** Exact row/file reconciliation, no dropped or
  added rows, stable-ID integrity, exact source-value/semantic-digest checks,
  validated Parquet readback, immutable publication, and independent review.

## Stage 2 — Schema and provenance harmonization

- **Purpose:** Give the lossless Stage 1 records a stable preprocessing schema
  and passive address-structure indicators.
- **Input:** SHA-bound accepted Stage 1 data or Benchmark V1 DEVELOPMENT.
- **Output:** All 22 incoming Stage 1 fields unchanged plus four derived fields:
  standard/native nonempty-line presence flags and counts.
- **Primary libraries:** PyArrow and the SAFE schema/provenance layer.
- **Data effect:** Adds structural/provenance columns only. It does not trim,
  normalize, parse, compare, reconstruct, or alter source strings.
- **Status:** **ACCEPTED** on all 35,000 DEVELOPMENT rows. Production Stage 2 is
  **NOT STARTED**.
- **Acceptance requirement:** Exact input binding, 35,000-to-35,000 row and
  identity equality, exact preservation of every incoming value, correct
  four-field derivation, protected review, sanitized evidence, and independent
  review.

## Stage 3 — Safe text cleaning

- **Purpose:** Repair only well-defined encoding, Unicode, control, and
  whitespace issues into auditable derived values.
- **Input:** Accepted Stage 2 values and identities.
- **Output:** Twelve `*_clean` fields, row/field changed indicators, and ordered
  cleaning-reason evidence while retaining all Stage 2 columns.
- **Primary libraries:** Python `unicodedata`, `ftfy`, regular-expression/Arrow
  operations, and conservative SAFE orchestration.
- **Data effect:** Adds derived clean text. Raw and Stage 2 fields are never
  overwritten. No lowercase, parsing, abbreviation, or semantic correction.
- **Status:** **ACCEPTED** on all 35,000 DEVELOPMENT rows at integration commit
  `958dddc8a9769977453ea5588e6861b62162090a`. Production Stage 3 is
  **NOT STARTED**.
- **Acceptance requirement:** Exact incoming-column and identity preservation,
  exact v1/v2 clean-value and ordered-reason equality, idempotence, bounded
  memory, huge-value safety, corrected punctuation evidence, fixed-500 review,
  and independent review. The rejected v1 commits remain in ancestry.

## Stage 4 — Lowercase canonical forms

- **Purpose:** Create derived lowercase canonical text after safe cleaning.
- **Input:** Accepted Stage 3 clean values.
- **Output:** Twelve `stage04_lower_*` fields paired with their preserved raw
  and Stage 3 clean values, plus ordered changed-field and row-changed audit
  evidence.
- **Primary libraries:** Python Unicode `lower()`.
- **Data effect:** Derived text only; never overwrite raw, Stage 2, or Stage 3
  text. Exact Python 3.14.3 / Unicode 16.0.0 `str.lower()` is authoritative;
  there is no casefold, locale-specific casing, or normalization after lower.
- **Status:** **`STAGE_4_ACCEPTED`** on DEVELOPMENT. Production Stage 4 is
  **NOT STARTED**.
- **Acceptance requirement:** Exact accepted Stage 3 input binding, Unicode
  behavior, value provenance, idempotence, complete 35,000-row DEVELOPMENT
  metrics, same fixed-500 review, sanitized reporting, and independent
  acceptance. See the [Stage 4 record](stages/STAGE04_LOWERCASE_CANONICAL.md).

## Stage 5 — Address reconstruction

- **Purpose:** Reconstruct coherent address candidates without assuming fixed
  semantics for lines 1–4.
- **Input:** Accepted Stage 3 clean and Stage 4 lowercase standard/native
  address-line fields plus all preserved provenance.
- **Output:** Separate clean and lowercase standard/native line-body candidates
  plus availability, contributing-line count, and four-position occupancy mask.
- **Primary libraries:** Small SAFE reconstruction logic within bounded
  PyArrow/Parquet processing. Address-format metadata is intentionally deferred.
- **Data effect:** Appends ten derived fields; no source or upstream overwrite.
- **Status:** **`STAGE_5_ACCEPTED`** on DEVELOPMENT after independent job
  `1759692` and the bound 179-row human qualitative review.
- **Acceptance requirement:** Approved reconstruction rules, country/script
  coverage evidence, no blind concatenation, complete lineage, DEVELOPMENT and
  fixed-500 review, and independent acceptance. The exact rule and boundary are
  in the [Stage 5 record](stages/STAGE05_ADDRESS_RECONSTRUCTION.md).

## Stage 6 — Early exact deduplication

- **Purpose:** Remove duplicate candidate work before parsing while preserving
  every source relationship.
- **Input:** Accepted Stage 5 candidate representations.
- **Output:** A 35,000-row Stage 5-preserving row map with nullable STANDARD and
  NATIVE exact candidate IDs, plus an exact unique lowercase candidate registry
  with total and representation occurrence counts.
- **Primary libraries:** PyArrow/Parquet, DuckDB, and Python `hashlib`.
- **Data effect:** Exact candidate work is deduplicated globally across
  representations; source rows and representation occurrences are never
  discarded.
- **Status:** **`STAGE_6_ACCEPTED`** on DEVELOPMENT. Authoritative job
  `1759819` and independent job `1760055` verified 35,000 → 35,000 and 69,747
  occurrences → 51,779 unique candidates with zero reconciliation, map-back,
  collision, or fixed-500 mismatches. Production is not started.
- **Acceptance requirement:** Canonical serialization and collision design,
  deterministic keys, one-to-many map-back integrity, reconciled counts, and
  independent review. See the
  [Stage 6 record](stages/STAGE06_EARLY_EXACT_DEDUPLICATION.md).

## Stage 7 — libpostal parsing

- **Purpose:** Preserve exact candidate/parser evidence, decide trusted-country
  applicability, and attach deterministic parser-local structural warnings.
  The parser is evidence, not postal truth.
- **Input:** Accepted unique Stage 6 candidates.
- **Output:** Versioned exact ordered libpostal labels/values, applicability and
  technical statuses, parser provenance, non-semantic structural-warning
  evidence, and complete candidate/occurrence map-back.
- **Primary libraries:** libpostal/pypostal.
- **Data effect:** Adds derived parsed components; candidate text is preserved.
- **Status:** **`STAGE_7_ACCEPTED`** on DEVELOPMENT under
  `stage07_parser_evidence_contract_v2`. V2 preserves immutable v1 parser
  output without new parser calls. Its structural signals are warnings only;
  `COMPONENTS_READY` / `COMPONENTS_ABSTAIN` failed fresh validation and are not
  published trust gates. DeepParse was closed without protected inference.
  See the [Stage 7 report](../reports/development/stage07.md) for the diagnostic
  and review history, denominators and exact accepted identities.
- **Acceptance requirement:** Pinned build/resources, reproducible offline
  execution, trusted pre-parse applicability, multilingual DEVELOPMENT
  evaluation on eligible populations, exact raw preservation, deterministic
  structural warnings without trust claims, complete map-back, and independent
  rereview. These requirements are satisfied for DEVELOPMENT only. Stage 7
  does not guarantee semantic component correctness or geographic truth, and
  structural warning absence provides no trust guarantee.

## Replacement Stages 8–14

These stages separate source truth, parser/reference evidence, hypotheses,
geocoder results and the final accepted geographic match. The output describes
the address supplied for each source occurrence.

### Stage 8 — Lossless address-evidence projection

- **Purpose:** Preserve the complete accepted Stage 7 row, expose a reversible
  ordered long-form parser-evidence index, and retain exact source-row and
  STANDARD/NATIVE map-back. A one-to-one SAFE parser-evidence name is a
  mechanical index, not a hypothesis or verified component. Raw order,
  duplicates, unknown labels, empty parses, country/applicability states, and
  structural warnings remain exact and separate.
- **Input/output grain:** Accepted Stage 7 v2 candidate evidence plus the
  accepted Stage 6 row map; linked candidate, component, and source-map
  relations plus a deterministic representation-occurrence view.
- **Primary tools:** PyArrow/Parquet and bounded DuckDB validation. No
  pycountry, libaddressinput, external reference, or Polars dependency in v1.
- **Acceptance:** Exact upstream preservation, nested/long reversibility,
  complete known/unmapped-label retention, complete map-back, deterministic
  fingerprints, bounded memory, privacy, and zero semantic-trust claims.
- **Status:** **`STAGE_8_ACCEPTED`** on DEVELOPMENT. Accepted job `1764273`
  and corrected independent review `1764376` established exact scientific and
  publication reconciliation. The three rejected candidates and review-only
  RH-001 remain in the [Stage 8 report](../reports/development/stage08.md).
  Publication repairs preserved the logical dataset. The
  [Stage 8 contract](stages/STAGE08_ADDRESS_EVIDENCE_PROJECTION.md) and
  [machine summary](../reports/generated/stage08.json) bind the exact evidence.

### Stage 9 — Offline geographic reference evidence

- **Purpose:** Add conservative offline country/postcode/locality/admin and
  format evidence only. Each check is SUPPORTED, CONTRADICTED, NOT_FOUND, or
  NOT_EVALUABLE; absence never silently becomes contradiction or invalidity.
- **Frozen design tools/data:** iso-codes 4.20.1-1 country/subdivision JSON, offline
  libaddressinput metadata, one frozen GeoNames postal snapshot, DuckDB and
  PyArrow. Actual metadata and postal snapshot hashes are in the
  [reference freeze](stages/STAGE09_REFERENCE_FREEZE.md). V1 excludes street/house-number references, fuzzy matching,
  corrections, queries, and coordinates. References carry per-country/question
  capabilities with separate positive/negative authority, concrete ISO_CODES /
  LIBADDRESSINPUT_METADATA / GEONAMES_POSTAL families, and explicit dependence
  lineage for later Pelias comparisons. GeoNames negative authority is FALSE.
- **Acceptance:** Reviewed design/implementation, frozen reference pack,
  authority-scoped contradictions, exact source/representation map-back,
  DEVELOPMENT diagnostics, independent review and explicit owner acceptance.
- **Status:** **`STAGE_9_ACCEPTED`** (D060), frozen by
  `stage09-offline-reference-evidence-v1`. Job `1771191` and independent review
  `1772139` passed with zero candidate defects; no acceptance rerun was needed.
  The [report](../reports/development/stage09.md) retains failed preflight
  `1770156`, filesystem diagnostics and exact artifact identities.
- **Interpretation:** Q04's 54,022 / 90,043 = 59.995780% conflict rate is
  conditional reference evidence, not address invalidity. Repeated parser
  components weight evidence-row denominators. Country assessments remain
  unresolved because the frozen full-subdivision-code witness rule found no
  qualifying source witnesses; other reference evidence remains available.
- **Handoff:** Stage 8 remains the sole source/occurrence mapping authority,
  with original line boundaries available through Stage 6. No duplicate source
  map or upstream change is required. See the
  [scientific contract](stages/STAGE09_OFFLINE_REFERENCE_EVIDENCE.md) and
  [implementation record](stages/STAGE09_IMPLEMENTATION.md).
- **Publication:** Permanent reservation → immutable validated artifact →
  registration → exclusive `_COMMITTED` seal → full reopen validation.
  PanFS diagnostic `1771149` demonstrated `O_CREAT|O_EXCL`; no-replace rename
  failed on the tested path. Reuse requires verifying the same controlled
  topology/filesystem assumptions. Stage 8 publication semantics stay unchanged.

### Stage 10 — Multi-hypothesis query-plan generation

- **Purpose:** Generate bounded deterministic whole-string and evidence-backed
  structured hypotheses while keeping source truth immutable.
- **Input authority:** Accepted Stage 8 evidence and sole source/occurrence map,
  accepted Stage 9 reference evidence/pack, and the exact Stage 6 row-map line
  projection bound by Stage 8. No duplicated source map.
- **Implemented contract:** Exact full STANDARD/NATIVE, source-boundary LF alternate,
  source-anchored structured, narrow unit/floor stripping and native Greek/Cyrillic
  transliteration. Generation uses one context per Stage 8 source/representation
  occurrence, with local source-country and boundaries. Q7 is globally deferred.
  Q1/Q2 are exclusive by role; Q5/Q6 can coexist. The exact context maximum is
  five; the accepted two-slot occurrence view proves at most two contexts/row.
  Uniform safety ceilings are five/context and ten/row (reachable role maximum
  nine/row). No fixed global
  candidate cap; first DEVELOPMENT materializes all eligible hypotheses. The
  scientific operating budget remains unselected for DEVELOPMENT calibration.
- **Primary tools:** SAFE rules, PyArrow/DuckDB and pinned ICU4C 77.1 for Q6.
  Q6 requires the separately locked runtime; system ICU is not a substitute.
- **Acceptance:** Explicit hypothesis identity/type/reason, complete map-back,
  no overwrite, multilingual review, and bounded query ladders.
- **Status:** **ACCEPTED / FROZEN** on DEVELOPMENT, owner decision 2026-10-03.
  The [acceptance record](../reports/development/stage10.md) binds executable
  `cf9e0fe4c12eb85f78051904c636ad084d87a541`, job `1785683` and final independent
  rereview `1786959`. C01/C02 are closed; scientific query contents are unchanged.
  Job-local transient storage and durable PanFS checkpoints/publication are
  accepted. Operating budget remains UNSELECTED. Historical candidate `1774362`,
  failed remediation `1781277`, original timeout `1772639` and their evidence
  remain unchanged. No new execution is authorized. The
  [frozen design](stages/STAGE10_MULTI_HYPOTHESIS_QUERY_GENERATION.md)
  and [implementation record](stages/STAGE10_IMPLEMENTATION.md) distinguish
  scientific rules, local evidence and execution status. Stage 10 acceptance
  itself grants no Stage 11 or geocoding authorization; D088 separately
  authorized Stage 11. Geocoding remains unauthorized.

### Stage 11 — Global query identity, deduplication, and workload QA

- **Purpose:** Globally deduplicate complete typed semantic search cores from
  all accepted Stage 10 hypotheses, retaining every hypothesis/source map-back.
  This is offline deduplication; Stage 11 executes no query.
- **Primary tools:** DuckDB, PyArrow/Parquet, hashing; Polars optional.
- **Acceptance:** Canonical key/collision contract, exact totality/map-back,
  privacy, bounded resources/concurrency, and explicit pre-geocoding approval.
- **Final design:** [Stage 11 contract and review package](stages/STAGE11_SEMANTIC_REQUEST_DEDUPLICATION.md),
  D087. Owner-approved architecture A puts result limit/retrieval policy,
  transport, concrete deployment/index and execution identity in Stage 12.
  The final 19-field core excludes retrieval and generic header fields;
  NO_REQUEST_LANGUAGE_OVERRIDE requires explicit Stage 12 binding of effective
  no-override behavior. No N, operating budget or Stage 19 gate change selected.
- **Status:** **STAGE_11_ACCEPTED — FROZEN**.
  [Owner acceptance and exact identities](stages/STAGE11_OWNER_ACCEPTANCE.md),
  D090; job 1788751, independent review 1790315, zero candidate defects.
  The historical [candidate report](../reports/development/stage11.md) is unchanged.
  Stage 12's subsequent frozen design is linked below; Stage 11 is unchanged.

### Stage 12 — Self-hosted SAFE Pelias top-N retrieval

- **Purpose:** Execute only an accepted, separately authorized Stage 11
  workload and retain top-N results plus complete request/response provenance.
  The first result is not final truth.
- **Primary tool:** self-hosted SAFE Pelias, with total normal concurrency 2–4.
- **Acceptance:** Exact workload identity, privacy/authentication, bounded
  retries, complete results/errors, and no implicit match acceptance.
- **Design:** [Owner-revised contract package](stages/STAGE12_PELIAS_TOPN_RETRIEVAL.md),
  frozen by [owner decision](stages/STAGE12_DESIGN_FREEZE.md), D093.
  Four relations, scientific network IDs separate from executable and
  offline response projection; full calibration C plus predeclared deep-tail
  subset T>C and T>10. Exact protected C/T await the public-capability owner
  gate; final operational N remains UNSELECTED. N!=C requires complete direct-N
  retrieval. Useful evidence beyond C forces insufficient-depth review.
- **Status:** Stage 12A accepted. Real calibration, final depth selection and
  scientific retrieval remain open. Separate phase and workload authority is required.

### Stage 13 — Result evidence scoring and cross-query convergence

- **Purpose:** Rank top-N features against trusted country, postcode,
  locality/admin, street, house number, representation agreement, independent
  references, parser evidence, contradictions, and query convergence.
- **Offline implementation** uses the [adopted scorer](stages/STAGE13_SCORING_CONTRACT.md)
  with typed evidence and ordered occurrence outputs.
- **Acceptance:** Predeclared evidence and contradiction policy, deterministic
  ranking, DEVELOPMENT calibration, ablation, bias analysis and review. Judge
  whether each candidate resolves the supplied address. No organizational
  assertions enter the evidence or relevance labels.
- **Status:** Offline synthetic scoring is implemented. Scientific evaluation
  and weight selection remain open. See the [scoring walkthrough](stages/STAGE13_OFFLINE_IMPLEMENTATION.md).

### Stage 14 — Final match, granularity, and abstention

- **Purpose:** Resolve each supplied address to the most specific defensible
  geographic level. Retain the selected feature and provenance. Assess coordinate
  quality separately. Leave ambiguous cases unresolved.
- **Output:** `EXACT_ADDRESS` is a uniquely resolved, directly observed specific
  address. `STREET_ADDRESS` identifies a supported numbered civic designation,
  including eligible interpolation. The remaining levels are `STREET`,
  `POSTCODE`, `LOCALITY`, `ADMIN` and `UNRESOLVED`. Only exact address matches
  can qualify for fine-scale point use after independent geometry and uncertainty
  checks. Changes in business metadata cannot promote or demote any result.
- **Status:** [S14.2 adopted for offline work](stages/stage14/S14_2_ADOPTION_V1.md).
  The [implementation](stages/STAGE14_OFFLINE_IMPLEMENTATION.md) runs on
  synthetic evidence. Empirical validation and scientific acceptance remain
  open. Optional per-file suggestions have no effect on strict decisions.

## Legacy unstarted Stages 8–19 — superseded proposal

The [original plan](history/LEGACY_STAGE_PLAN.md) explains the numbering in
older reports. Use Stages 8–14 above for the current method.

## Current SAFE Pelias boundary

[Decision D092](DECISIONS.md#d092--incorporate-stage-12-owner-review-and-reconcile-the-legacy-execution-gate)
resolves the old Stage 19 reference. Stage 11 checks semantic identity and
map-back. Stage 12 checks the executable, deployment and workload.

The active gate is accepted Stages 0–11, owner-frozen Stage 12 design, validated
implementation and separate phase-specific exact-workload authorization.
The public/synthetic probe needs explicit authority; protected calibration
additionally needs the post-probe owner deployment/auth/operations/C/T freeze,
offline preflight and exact workload approval. Stage 13 is downstream of retrieval.
This guide grants no execution authority.

The old size=1 preference cannot choose N or override accepted request modes.
Stage 12 freezes explicit result limits by approved policy; final N is selected
only from DEVELOPMENT evidence after a passing deeper-tail audit. Initial
service policy is two connections and one request/second; increases require
public/synthetic evidence and owner approval. Rank, confidence, match_type and
point geometry do not establish correctness or rooftop precision.
