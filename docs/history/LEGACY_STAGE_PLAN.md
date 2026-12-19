# Superseded stage plan

This earlier numbering is retained for interpreting dated records.
Use the [current stages](../PIPELINE.md#dependency-flow) for implementation
and [D092](../DECISIONS.md#d092--incorporate-stage-12-owner-review-and-reconcile-the-legacy-execution-gate)
for the current retrieval boundary. The original proposal follows.

## Legacy unstarted Stages 8–19 — superseded proposal

The following decomposition was never implemented. It is retained as
historical planning context. Compact Stages 8–11 above have since been accepted.
Preserve lossless inputs, bounded matching, neutral handling of missing evidence,
query deduplication and explicit review at their current stage boundaries.

### Legacy Stage 8 — Internal component mapping

- **Purpose:** Map libpostal output to a stable SAFE component schema.
- **Input:** Accepted Stage 7 labels and candidates.
- **Output:** SAFE component fields plus mapping and unresolved-label evidence.
- **Primary libraries:** libpostal output plus SAFE mapping.
- **Data effect:** Adds derived mapped components; parsed output remains intact.
- **Status:** **PLANNED — NOT STARTED**.
- **Acceptance requirement:** Versioned mapping, complete/unmapped label
  accounting, no silent component loss, DEVELOPMENT review, and acceptance.

### Legacy Stage 9 — Component-aware abbreviation and linguistic normalization

- **Purpose:** Normalize linguistic variants only when component, country,
  language, and script make the operation defensible.
- **Input:** Accepted Stage 8 components and representation metadata.
- **Output:** Derived normalized components with rule/resource evidence.
- **Primary libraries:** libpostal resources/dictionaries and SAFE
  component-aware policy.
- **Data effect:** Adds derived normalized components. Blind English rules on
  native text are prohibited.
- **Status:** **PLANNED — NOT STARTED**.
- **Acceptance requirement:** Pinned resources, component-scoped rules,
  multilingual error analysis, raw/mapped preservation, and independent review.

### Legacy Stage 10 — Country and subdivision normalization

- **Purpose:** Resolve recognized country/subdivision codes and names without
  inferring uncertain geography.
- **Input:** Accepted Stage 9 components and source geography.
- **Output:** Derived standardized geography plus ambiguity/unsupported status.
- **Primary libraries:** pycountry.
- **Data effect:** Adds derived geographic canonical forms; source values remain.
- **Status:** **PLANNED — NOT STARTED**.
- **Acceptance requirement:** Pinned version, code-system policy, ambiguity and
  historical-value handling, coverage metrics, and independent review.

### Legacy Stage 11 — Country-specific address and postcode syntax validation

- **Purpose:** Check component format against conservative country rules.
- **Input:** Accepted Stage 10 geography and normalized components.
- **Output:** Format evidence using the closed validation-status vocabulary.
- **Primary libraries:** google-i18n-address and conservative country rules.
- **Data effect:** Adds validation evidence; it does not correct values.
- **Status:** **PLANNED — NOT STARTED**.
- **Acceptance requirement:** Pinned rules, supported-country declaration,
  `INVALID_FORMAT` precision review, no absence-as-invalid inference, and
  independent acceptance.

### Legacy Stage 12 — Normalized/component-level deduplication

- **Purpose:** Collapse scientifically equivalent normalized candidates while
  preserving all representations and source mappings.
- **Input:** Accepted Stages 9–11 components and evidence.
- **Output:** Versioned normalized keys, unique component candidates, and full
  map-back tables.
- **Primary libraries:** DuckDB, Polars, and hashing.
- **Data effect:** Deduplicates candidate representations, never source rows.
- **Status:** **PLANNED — NOT STARTED**.
- **Acceptance requirement:** Key contract and collision tests, map-back and row
  reconciliation, evidence retention, and independent acceptance.

### Legacy Stage 13 — Geographic cross-validation

- **Purpose:** Evaluate postcode/country/locality/region agreement using pinned
  independent reference evidence.
- **Input:** Accepted Stage 12 components and normalized geography.
- **Output:** Component-level evidence and closed validation statuses.
- **Primary libraries:** pinned direct GeoNames postal reference data and
  DuckDB; pgeocode is optional proof-of-concept only.
- **Data effect:** Adds evidence; no correction or invalidation by absence.
- **Status:** **PLANNED — NOT STARTED**.
- **Acceptance requirement:** Approved download/license/vintage and pinning,
  ambiguity semantics, strong-positive-evidence definition for `MISMATCH`,
  coverage/bias evaluation, and independent acceptance.

### Legacy Stage 14 — Street and house-number validation

- **Purpose:** Seek positive evidence that street, house number, and geography
  coexist plausibly.
- **Input:** Accepted Stage 13 candidates and geographic blocking context.
- **Output:** Street/house-number evidence with ambiguity and coverage status.
- **Primary libraries:** Overture Maps Addresses, local GeoParquet, and DuckDB;
  optional OSM fallback.
- **Data effect:** Adds evidence; absence is not invalidity.
- **Status:** **PLANNED — NOT STARTED**.
- **Acceptance requirement:** Approved spatial source/license/vintage, local
  protected execution, precision-focused joins, coverage caveats, and review.

### Legacy Stage 15 — Constrained fuzzy matching

- **Purpose:** Compare plausible variants only inside strong geographic blocks.
- **Input:** Accepted Stage 14 candidates and blocking evidence.
- **Output:** Similarity evidence and bounded candidate sets.
- **Primary libraries:** RapidFuzz after geographic blocking.
- **Data effect:** Adds comparison evidence; no global fuzzy correction.
- **Status:** **PLANNED — NOT STARTED**.
- **Acceptance requirement:** Approved blocking and thresholds, false-positive
  analysis across countries/scripts, bounded candidate counts, and review.

### Legacy Stage 16 — Conservative correction

- **Purpose:** Accept only high-precision correction proposals supported by
  multiple compatible evidence sources.
- **Input:** Accepted validation and fuzzy evidence from Stages 11–15.
- **Output:** Original value, proposal, evidence, reference/version, decision,
  and corrected candidate where accepted.
- **Primary libraries:** SAFE high-precision evidence/correction engine.
- **Data effect:** Adds separate corrected candidates; originals remain intact.
- **Status:** **PLANNED — NOT STARTED**.
- **Acceptance requirement:** Explicit correction policy and abstention rules,
  precision evaluation, contradiction safeguards, qualitative review, and
  independent acceptance.

### Legacy Stage 17 — Geocoding-component selection

- **Purpose:** Choose components appropriate for point-level geocoding while
  avoiding recipient/person/floor/unit noise unless justified.
- **Input:** Accepted original and corrected candidate components plus evidence.
- **Output:** Versioned selected geocoding components and exclusion reasons.
- **Primary libraries:** SAFE geocoding-component selection.
- **Data effect:** Creates query-ready views; it does not alter prior candidates.
- **Status:** **PLANNED — NOT STARTED**.
- **Acceptance requirement:** Approved inclusion/omission policy, country and
  representation analysis, traceability, and independent review.

### Legacy Stage 18 — Query generation

- **Purpose:** Generate a small deterministic query plan for self-hosted SAFE
  Pelias.
- **Input:** Accepted Stage 17 components and representation/evidence lineage.
- **Output:** Separate standard/native primary and controlled alternative
  queries with versioned reasons.
- **Primary libraries:** SAFE query generation.
- **Data effect:** Adds query representations; source/candidate data is retained.
- **Status:** **PLANNED — NOT STARTED**.
- **Acceptance requirement:** Approved structured-field policy and bounded query
  ladder, privacy/authentication review, exact logging contract, and review
  before any geocoder workload.

### Legacy Stage 19 — Query deduplication and final QA

- **Purpose:** Execute identical queries once, verify final workload integrity,
  and preserve complete result map-back.
- **Input:** Accepted Stage 18 query plans.
- **Output:** Unique query identities, source/candidate/query maps, final QA
  report, and separately authorizable SAFE workload.
- **Primary libraries:** DuckDB, Polars, PyArrow, and hashing.
- **Data effect:** Deduplicates query representations, never source records.
- **Status:** **PLANNED — NOT STARTED**.
- **Acceptance requirement:** Query-key/collision contract, exact map-back and
  counts, no protected leakage, reviewed concurrency/workload plan, and
  explicit acceptance before geocoding.
