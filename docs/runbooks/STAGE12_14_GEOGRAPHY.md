# Geographic readiness for the offline pipeline

## Decision for future real retrieval

Keep S14.2 unchanged for scientific matches and points. Plan the source of
typed civic evidence **before** expensive retrieval if numbered addresses
are a delivery objective. The present Stage 8 to B2 bridge cannot supply
trusted street or house anchors. An independent synthetic card demonstrates
what a future authorized source could enable. It does not establish that
such evidence is available on DEVELOPMENT.

| Approach | Evidence and output | Benefit, error risk and independent check |
|---|---|---|
| Strict, current | Admitted components, scoped registry and positive method evidence. Fine tiers require additional trusted inputs. | Avoids inferring identity from text alone. Missing anchors can select heavily for well documented areas. Measure coverage, false matches and abstention by stratum. |
| Provisional agreement, inactive | Preserved literal components and unambiguous typed parsing, aligned candidate and jurisdiction, verified parents, no contradictions or competing entities. Could display provisional street and civic suggestions. | More potential suggestions. Parser and returned text can repeat the same error. Would change Stage 13 and S14.2 if counted as matches. Needs independent blinded identity and precision validation before any threshold choice. |
| Separate inspection, recommended | Existing immutable alternatives and withheld decisions. Candidate geometry is visible only in an authorized audit. | Enables examination of useful suggestions without silently counting a hit. Reviewers might misuse raw positions. Keep research export prohibited, test separation and measure actual usefulness independently. |

**Single prospective delivery amendment, inactive for real data.** For an
independently authorized controlled review of the final projection, permit a
read-only occurrence view of the complete original ranked alternatives and
their raw coordinates alongside the distinct S14.2 decision. Mark every raw
point audit-only. Do not copy it to a research file, select a match from rank,
or change acceptance, manual review, score, precision or point eligibility.
Suppress the entire view on any failed binding. D094 remains mandatory.
This clause changes access to inspectable output only and grants no actual
data access. Without trusted anchors, defer a promise of numbered matches.
If such anchors cannot be obtained, a provisional matching method would
need a separate scientific decision and evaluation. No such method is active on real data.
[Separate suggestions](PER_FILE_DELIVERY.md#partitioned-quickstart-and-experimental-suggestions)
are now implemented for invented files only.

## Offline quickstart on macOS

From the checkout root use the project Python 3.14.7 environment and its installed dependencies,
including PyArrow 25.0.0, DuckDB 1.5.5 and pytest. The second library path
supplies only missing runtime dependencies such as pyproj 3.7.2 with PROJ
9.8.1. Use a clean checkout with local Git identity. No credentials, protected
inputs or private evidence folder are needed for the default survey.

```sh
umask 077
project="${V01_ENV:?export project environment}"
geo="${V01_GEO_ENV:?export geographic environment}"
out="$(mktemp -d /private/tmp/geographic.XXXXXXXX)"
study() {
  /usr/bin/sandbox-exec -p '(version 1) (allow default) (deny network*) (deny file-read* (subpath "/panfs") (subpath "/scratch") (subpath "/work/footprint"))' \
    /usr/bin/env -i HOME="$HOME" PATH="$project/bin:/usr/bin:/bin" TMPDIR="$out" \
    PROJ_NETWORK=OFF PROJ_DATA="$geo/share/proj" PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH="$PWD/src:$PWD/tests:$PWD/scripts:$PWD:$project/lib/python3.14/site-packages:$geo/lib/python3.14/site-packages" \
    "$project/bin/python" -B scripts/stage14_geography.py "$@"
}
study demo --run-dir "$out/demo" > "$out/issued-by-demo.json"
pin="$("$project/bin/python" -c 'import json,sys; print(json.load(open(sys.argv[1]))["receipt"])' "$out/issued-by-demo.json")"
study verify --run-dir "$out/demo" --sha256 "$pin"
study inspect --run-dir "$out/demo" --sha256 "$pin" --mode controlled --file invented_0.csv --record 3
```

Save the producer's digest separately. Use the same software and case for
reopening. Try `--mode original` (scope absent), `locality`, `street`,
`competing` (two plausible civic targets), `interpolation`, or `observed`
(exact identity, point withheld). Record 1 in the same file has a positive
country conflict. Record 2 has no query. In each mode read
`file-00000000-00000000-decision.parquet`, `-assessment.parquet` and
`-scope.parquet` using the child manifest's file map. For example, the
controlled run on invented_0.csv has one each of ABSTAINED, NO_QUERY and
ACCEPTED at EXACT_ADDRESS for the last row. Row 3 and the first row in the
other file share the same supplied address. Only the controlled scenario has
two simulated points. Compare with `--case controls` in a fresh directory
for the 15 independent walkthrough examples from the prior integration,
including distinct occurrences with identical file bytes.

**Reconstruction.** The 20,228-byte synthetic regression vector in
`tests/fixtures/stage14_synthetic_geography.jsonl.xz` contains six invented
pre-experiment packets with no labels or geographic lookups. The script checks
its compressed and expanded byte hashes, the original inventory and the
registered receipt. It never writes an input. Run
`tests/test_stage14_geographic_b2.py` via pytest with the same environment
to exercise construction from Stage 8-shaped invented records, sealed B2
final publication, interpreted ISO_ALPHA2 and aligned city and region levels.
The producer commits its absolute operational root. A fresh run therefore
has distinct campaign manifest, N decision, owner freeze and final manifest
hashes. The test checks the fresh original through its own reader, compares
all logical payloads and remaining bindings, and requires rejection if
substituted for the registered vector. It never rewrites those four hashes.

For the two prior B2 populations use the separately verified Prompt 23
replay packets with `--case direct --rows "$prior/trial/direct/verified.rows"`
or `--case reuse --rows "$prior/trial/reuse/verified.rows"`. Set `prior` to
the original integration evidence directory. These were checked against
the source, score and complete input digests of the two manifest children of
receipt `93a2a1656996326acd5956d99b3944413533d062ced787a3f78e65512c525b1d`.
For a full reconstruction starting with the original Stage 12 publication,
use the [original command](STAGE12_14_OFFLINE.md) at commit
`bc4afdc27e97d7b22c4e81b038c8c730b25e08d3`. Preserve the original
producer. No original projection is modified. The new `postal` scenario
adds only a fictional full-code lookup. The direct case also tests an
incompatible scheme, expired record and ambiguous alias. The separate
`--case coincident --rows "$evidence/input/coincident.rows"` puts
conflicting and supported observations at a common position, blocking both
simulated points even with a survey.

## Evidence flow and reachability

Stage 12 is the source of original response bytes and ranks. Stage 13 owns
component comparison and order. Stage 14 owns identity, scope, abstention
and point controls. [D094](../DECISIONS.md#d094--geocode-the-supplied-address)
accepts the supplied association. Identifiers remain provenance only.
Use R = (original file, logical record, stable row ID) throughout. Within
the bound projection K = (execution ID, original Pelias rank). Preserve
every R including empty and no-query rows. The status relation and tier
are orthogonal. An unresolved row may have many candidates.

| Field | Producer, authority and retained trace | Stage 13 comparison → S14.2 gate | Gap on the historical synthetic projection |
|---|---|---|---|
| Country | Stage 3 ISO text, Stage 9 bound ISO table, Stage 12 country_a and interpretation | Comparable canonical country → mandatory agreement, explicit incompatible countries veto | Fixture uses alpha2 only and emits DEU on US requests. Real namespace coverage must be verified. |
| Postal | Stage 3 cleaned string, Stage 9 scheme evidence, Stage 12 postalcode | Full comparable equality → POSTCODE needs unique current jurisdiction and full-code scope | No identity lookup supplied. Fictional DE lookup preserves 00123 and proves this connection. Different text alone cannot prove disjointness. |
| Locality | Clean city and typed witnesses, candidate locality | Aligned names → LOCALITY needs a unique scoped settlement | Unknown type in first profile, no returned locality. Homonym control also needs authority. |
| Region | Clean region and typed administrative hierarchy, candidate region or corresponding level | Equal comparable level → ADMIN needs a unique unit and valid parents | Original levels unknown. Real equivalences need profile evidence. |
| Street | Standard/native body and Stage 7–8 road pointer, candidate street | Parser-only COMPATIBLE. Trusted exact street plus locality and parent scope → STREET | Stage 9 excludes street reference. No trusted structured street in this bridge. Original features omit it. |
| House | Stage 7–8 number, atomic source designation if available, candidate housenumber | Trusted literal civic token including zeroes, street and locality → STREET_ADDRESS with unique numbered key | Parser alone cannot earn exact credit. Original 12 and 001 cannot be made equal. |
| Suffix | Original unsplit civic token and independent registry | Preserve exact designation. Distinct supported alternatives block the disputed claim | No general equivalence grammar. The synthetic fork keeps the common street. |
| Unit | Preserved lines and Stage 8 parser component outside the six comparisons | No separate score. Unit resolution may limit to common civic identity or withhold it | No reliable universal parser-to-unit binding. A separate fictional card supplies the designation. |
| Range | Complete token, explicit range capability | No inferred containment. A verified range requires separate scoped authority | Missing range proof blocks numbered support. Interpolation never establishes observation. |
| Geographic identity | Dated source and candidate keys with parents, alternatives and lineage | Neither rank nor GID proves identity. EXACT_ADDRESS adds a specific observed, noninterpolated key and resolved material distinctions | No such register wired for real operation. Verified fictional scope facts remain separate from Stage 13 labels. |
| Layer and method | Raw Stage 12 layer, match_type and source. Independently bound record method | Eligible layer constrains targets. Unknown method cannot prove exactness | Provider accuracy or layer alone gives no positive control. |
| Geometry | Original response hash, feature offsets and K | No score credit. Candidate coordinates are audit-only | No match or point implied by Point existence. |
| Position | Separate survey target, method, epoch, boundary, reuse and uncertainty | Exact identity plus compatible independently checked placement, distance and uncertainty → simulated point only | No real controls or empirically validated error model. All coarse point fields remain null. |

UNRESOLVED means no supported tier. A valid fallback can retain a common
coarser identity. Keep alternatives, manual review and reasons. The raw
audit coordinates displayed by inspect belong to individual answers.
The selected occurrence and its supported resolution live in the decision
relation. Only qualified rows can have non-null decision coordinates.
Every synthetic result prohibits research export.

The original 106 rows give 35 no-query cases, 36 with unknown country and
35 without scope proof. All 496 assessments survive. The 216 US/DEU
comparisons have no bound mapping. The minimal fixture ISO table has no
alpha3 field and the profile explicitly specifies alpha2. See
`tests/test_stage12_b2_lineage.py`, `s12_b2_lineage.country`,
`scoring_v01.development._component_evidence` and `policy._field_comparison`.
The other 280 have country credit, 140 also have postal credit. Thus a
missing field and a genuine disagreement take different paths. The new
survey's explicitly typed DE against US yields STRONG_CONTRADICTION.
The original N=3 and N=5 populations differ and cannot estimate depth effects.

## Reopening, evaluation and recovery

The registry in `matching_v01/geographic.py` accepts only enumerated synthetic
packets. It binds the lookup to the original input digest, occurrence, key,
profile, epoch and bytes. The survey's two literal source cards are separately
defined. Each has standard and native representation pointers with common
claim ancestry. Changing card availability reruns the same Stage 13
comparison. No parser claim is promoted. The Stage 14 inventory reconstructs
and binds the unenriched inventory before decisions. Each mode retains typed
authority and anchors in its evidence file, complete Parquet relations and
independent hashes. The caller must retain the original packets for replay.
The CLI bounds external buffers to 16 MiB and the experiment to at most
100 rows. This convenience replay holds that small input in memory.

The post-verification evaluator alone sees the separate fictional sheet.
Two fully identified occurrences have a fictional civic relevance rule,
entity keys and independent simulated test positions. Request ranking
compares identical pools per R × request. Each of the eight judged pairs
has a single candidate. Eight other associations remain unjudged. No
ranking gain can be inferred. Report eligible and returned rows over all
R, accepted and unjudged accepted rows separately, key agreement only among
labeled acceptances, and uncertainty coverage only among points with a
test location. Highest defensible tier and method remain unjudged.
Country strata expose the selection effect. The original cases have no
new labels. Group by files, shared requests, repeated content and addresses,
common positions, controls and linked truth. The B2 cases each form one
component. Seed 24 and 128 cluster draws are configured for synthetic
checking. Intervals are withheld. The independent analytic multigroup
tests exercise the resampler. No empirical conclusion follows.

A failed write leaves its private directory intact. Ignore any unsealed
parent even if a child was completed. Verify a completed result with its
external digest. On corruption freeze the failed attempt, reopen the exact
upstream originals, correct the cause and use a fresh directory. Do not retry
a real request or rebuild the accepted catalogue for a downstream fault.

## Handoff and limits

| Stage | Interface to preserve | Verified scope and remaining gate |
|---|---|---|
| 0 | Frozen file inventory and file hash | DEVELOPMENT and production accepted |
| 1 | Lossless CSV, original ID, filename and logical record, stable ID | Both accepted |
| 2 | Schema and provenance spine | DEVELOPMENT accepted, production pending here and below |
| 3 | Unicode-safe clean fields alongside originals, string postal codes | DEVELOPMENT accepted |
| 4 | Derived lowercase forms | DEVELOPMENT accepted |
| 5 | Separate reconstructed standard/native address bodies and source masks | DEVELOPMENT accepted |
| 6 | Global exact candidate reuse with complete row map | DEVELOPMENT accepted |
| 7 | Pinned parser and provenance, including conflicting context | DEVELOPMENT accepted |
| 8 | Reversible component evidence and representation links | DEVELOPMENT accepted |
| 9 | Frozen offline references, attempts, limitations and ancestry | DEVELOPMENT accepted, street and house excluded, accepted Python 3.14.3 requirement unchanged |
| 10 | Role-specific contexts, family decisions including NONE | DEVELOPMENT accepted |
| 11 | Complete semantic core and many-to-many links | DEVELOPMENT accepted |
| 12 | Accepted 12A catalogue, retrieval and final projection | 12A accepted, final retrieval and operational N outstanding |
| 13 | All six comparisons, ties and original ranks | Offline implementation, provisional weights and empirical evaluation open |
| 14 | Decisions, assessments and retained scope by file | S14.2 provisional, synthetic only, real authorities and validation open |

The [pipeline specification](../PIPELINE.md), Stage 9
[exclusions](../stages/STAGE09_OFFLINE_REFERENCE_EVIDENCE.md), Stage 13
[contract](../stages/STAGE13_SCORING_CONTRACT.md) and Stage 14
[validation plan](../stages/stage14/STAGE14_VALIDATION_PLAN.md) control
these interpretations. Preserve Benchmark V1 (1,405 files, 35,000
DEVELOPMENT and 15,000 sealed HOLDOUT) separately from production (1,411
files and 141,048,582 rows).

**Future sequence, requiring separate authority.** Confirm current site,
storage and deployment permissions after service returns. Resolve the real
geographic source and hierarchy, version, clock, profile and coverage before
committing retrieval resources. Retain the accepted 12A dossier for job
1830962 and 105,805 semantics, including owner SHA-256
`61472f4bb860e2956e69a4b468e61e4b5ae887e33625b46d17748b639ca07eb3`.
Use the registered `s12a_catalog_admission.open_stage12a` with its original
budget, monitor, permission and independent reopen. Preserve the separate
representative synthetic diagnostic and its dependent verification/export
before any separately authorized public qualification. Submit each authorized
job once without waiting. Reconcile any unknown submission and preserve
failures. Require final scheduler state, exit and verified original outputs.

Freeze the actual profile, policies and workload before authorized
DEVELOPMENT calibration, tail and stability analysis. Obtain the operational
N decision and complete final-role publication. The future guarded real
reader must verify the live grants, source, full catalogue and Stage 10–11
lineage, N and retrieval policy, window, closure, exact body hashes, ranks
and complete map-back. The synthetic FinalInput and packet checks exercise
binding mismatches. They cannot open real data. Real entry stays closed.

Before tuning or label access, reserve whole untouched connected groups in
DEVELOPMENT. Freeze lineage, complete dependency edges including across
controls and truths, seed, assignments and access history. Exclude prior
exposure. Insufficient independent groups limit the analysis to description.
Use blinded endpoint-specific double review and separate adjudication with
independent reference families, retaining missing judgments. Freeze the
evaluation plan and policies before evaluating the reserve once. Obtain
scientific acceptance and explicit release authority separately.

**Per-file production.** Retain the v0.1 per-file spine, validated maps and
capture references. Its namespace, shallow response variant and eligibility
are distinct from the scientific projection. Never substitute it for
DEVELOPMENT or select N from it. Partition by file only for reading and final
output. Reconcile global semantic cores before dispatch and preserve each
occurrence and role mapping. Use one bound execution per semantic core
within a retrieval role, policy and observation window. Build the global
reuse and conflict index before selecting any per-file point. Reconcile
both directions of R × K and every empty source against the original file
manifest. Use bounded ordered disk-backed joins with per-file seals and a
global closure. The 4,096 synthetic map-row guard, stable-ID uniqueness
restriction in the B2 and grouped fixtures and small in-memory study are
unsuitable for production. The full-key consumer can distinguish equal
content in different files. Before scale-up the real upstream, grouping
and streaming publication paths also need this guarantee, checked resource
limits, authorized representative load testing and a separate release.
