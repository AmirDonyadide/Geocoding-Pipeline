# Whole-file delivery on invented data

The entry point is `safe_geocoding_pipeline.delivery_v01.files`. It generates four
complete UTF-8 CSVs with the project's 15 string columns. No input directory,
service, label, reference pack, geographic authority or deployment flag is accepted.
The legacy and mixed examples include two byte-identical eastern files.

For the primary mixed example follow the [checkout quickstart](../../README.md#offline-quickstart).
The first command below illustrates the earlier small legacy campaign.

## Quickstart on the reviewed Mac runtime

Use a clean checkout, the existing project environment (Python 3.14.7,
PyArrow 25) and the existing second environment supplying pyproj 3.7.2 and
PROJ 9.8.1. Adjust the two environment paths to the installed locations.
The wrapper uses the macOS sandbox, denies network, clears inherited service
settings and sets PROJ_NETWORK=OFF. It uses explicit paths with `-P -S` to avoid loading the working
directory or editable installations through site startup. There is no automatic unsandboxed fallback.

```bash
umask 077
: "${V01_ENV:?export project environment}" "${V01_GEO_ENV:?export geographic environment}"
export TMPDIR="$(mktemp -d /private/tmp/whole-files.XXXXXXXX)"
run="$TMPDIR/run"
bash scripts/per_file_offline.sh demo --run-dir "$run" > "$TMPDIR/issued.json"
pin="$("$V01_ENV/bin/python" -I -S -B -c 'import json,sys; print(json.load(open(sys.argv[1]))["manifest_sha256"])' "$TMPDIR/issued.json")"
bash scripts/per_file_offline.sh status --run-dir "$run"
bash scripts/per_file_offline.sh verify --run-dir "$run" --sha256 "$pin"
bash scripts/per_file_offline.sh inspect --run-dir "$run" --sha256 "$pin" --file east.csv --record 1
bash scripts/per_file_offline.sh inspect --run-dir "$run" --sha256 "$pin" --file east.csv --record 1 --audit-candidates
```

Save the original issued digest separately. It pins a specific publication.
Never use a changed package's own digest as its expected value. Keep the whole
private run in place with its original checkout revision, runtime and names.
Use a fresh path with `--rows-per-file 2500` for the larger exercise. Sizes
from 8 through 2,500 per file are supported. Temporary directories are for
demonstrations only. Choose a durable private parent for retained evidence.

## Partitioned quickstart and experimental suggestions

Prompt 26 authorizes the following experiment on generated files only. The
original proposal at the end remains inactive for real use. The adoption
binds commit `e0d19e7cebba6ab8bb5e9ab8bf278574055f23f5`, runbook SHA-256
`453c791c6adf1f6ad03b187dbbaa35a8673d1350bc31c6ea5c5273640862c9ec`
and section from its heading through EOF
`fde8f1a0778df9117c66d4471464ecd32e65e8ccbfb194cda19c7ebc32ac8b5b`.
Stage 13, strict S14.2, D094 and point rules stand.

Use the Mac setup above, including the private temporary parent. Choose a new directory for each experiment.
This example needs no previous run, parser installation or external data.

```bash
run="$TMPDIR/experiment"
bash scripts/per_file_offline.sh demo --run-dir "$run" --workload mixed --rows-per-file 16 --suggestions > "$TMPDIR/experiment.json"
pin="$("$V01_ENV/bin/python" -I -S -B -c 'import json,sys; print(json.load(open(sys.argv[1]))["manifest_sha256"])' "$TMPDIR/experiment.json")"
cat "$TMPDIR/experiment.json"
bash scripts/per_file_offline.sh status --run-dir "$run"
bash scripts/per_file_offline.sh verify --run-dir "$run" --sha256 "$pin"
bash scripts/per_file_offline.sh inspect --run-dir "$run" --sha256 "$pin" --file east.csv --record 1 --audit-candidates
```

Without `--suggestions` there is no experimental relation. The default
ordered parser tuples come from an invented grammar independent of the
returned features. `--workload diverse --rows-per-file 2500` uses four
different files. `--workload equivalence` exercises the partition reader
on the legacy vocabulary without suggestions. Use the same row count
and compare against the default legacy run. Campaign hashes and part
locators are run specific.

For the optional Mac parser trial add `--local-parser` to a new mixed or diverse
suggestion run with at most 25 rows per file. This invokes the Stage 7
adapter with the installed postal binding on the reconstructed lowercase
text, then repeats parsing on verify. It requires the existing ARM64
Homebrew libpostal prefix and the postal module visible to the wrapper.
The binding records SHA-256 for the extension, Python wrapper, dylib and
four parser assets. Here CPython 3.14.7 loaded postal 1.1.11 with six
1.17.0 and libpostal 1.1.4. The version numbers agree with the
[Stage 7 package record](../stages/STAGE07_LIBPOSTAL_PARSING.md).
The native Mach-O build differs from the Linux build. The local build
ancestry and full runtime model parity remain unverified. These outputs
cannot replace accepted parser evidence.

| Output | How to read it |
|---|---|
| Restricted `alternatives` | Audit flag only. Use execution and original rank with R. Open the recorded partition under capture and use its zero-based ordinal. The raw body, feature offset, length and hashes locate the candidate. Keep audit geometry private. |
| `suggestion.parquet`, shown as `experimental_suggestion` | One R, policy version, experimental flag, resolution, ambiguity, support, blocking reasons, candidate K, score position, semantic ID, feature hash and provider method. A witness supports only the stated tier within this pool. No coordinates or probability. |
| `alignment_json` and SHA-256 | For each available role, occurrence binding, Stage 6 candidate ID, contributing mask, lines, reconstructed text, ordered raw label/value and Stage 8 type. Each unique literal has half-open Unicode code point offsets in the reconstructed candidate and original and normalized line fragments, with line hashes. Component ordinal starts at zero. |
| Strict `decision` | Read status and granularity independently of either ranking or suggestion. |
| Point fields in `decision` | Check point_usable before any interpretation. All research coordinates stay null here. |

The experiment admits unchanged Stage 3 lines, one-to-one lowercase
conversion and Stage 5 space joins. No transliteration, fuzzy edit,
diacritic removal or zero stripping. Ambiguous, unsupported or incomplete
road spans block a suggestion. The DE fixture requires matching DEU,
region, locality and five-character postcode, a synthetic street/address
feature with exact match type and a documented method. A conflicting
parent or street blocks the claim. Competing locations or identities for
the same literal claim also block it. Shared positions never prove identity. Civic support requires the whole
digit sequence and optional single ASCII letter on one address feature.
A number or unit marker embedded in the road blocks the road itself.
An unsupported unit, compound number, range, competing designation or
interpolation withholds civic precision. Point accuracy metadata supplies
no proof of observation. No reference or agreement credit is added.

For the scripted mixed example inspect east.csv records 1–7. Record 1
supports Fabelweg 007A through original rank 2. Compare its K to the
audit view and its ABSTAINED decision. Record 2 has a country conflict,
3 repeats 07, 4 is interpolated, 5 lacks the asserted literal, 6 has no
country and 7 returns nothing. Only the common street survives in 3 and
4. Record 11 has competing numbers, 12 conflicting representations,
13 two lines plus native text and 16 another occurrence of 1. The local
parser can legitimately produce different tuples, including a literal
match on 5. Neither parser certifies geographic truth.

### Partition closure and restart

This generated-only successor uses the same v0.1 ingestion, exact semantic
cores, request construction, response parsing, mapping, scorer, geographic
index and per-file publication. It replaces individual mock attempts with
one generated result per key in ordered partitions of at most 128. It
provides no live transport, timeout retry or archive import. SQLite
compares rebuilt cores to the immutable registry in key order. Snapshot,
software, observation nonce, role, profile, policy and workload bind intent.
A separate fsynced dispatch.log stores the SHA-256 of each numbered start in order before synthetic capture. Both records must agree. Each receipt pins its
Parquet bytes. Reopening checks every key, position, target, execution,
raw response and digest independently against deterministic fixture inputs.
The temporary SQLite answer index caches at most 256 requests in Python
and the spatial prepass caches 128 scored feature sets. Manifests keep
chunk and partition metadata under the four-file, 2,500-row/file cap.
One global conflict index precedes file decisions. Point reuse can block
point use without settling a street name.

After interruption use status and the resume command below. A sealed
partition is revalidated and reused. An unstarted suffix may proceed.
A started partition lacking a valid receipt stops the run, including
an interruption before a known response. Never erase a marker or retry
a disputed dispatch. Resume can finish an interrupted overlay merge
or reuse intact published chunks. It reconstructs the disposable indexes
and checks every scientific output again before global closure.
An advisory progress record can lag an abrupt exit. Use the original
external digest with verify for a sealed run. Do not repair damaged
evidence in place.

## Future DEVELOPMENT feasibility protocol

This is a sequence for a separately authorized controlled run. No current
command accepts real files. The reviewed catalogue record, fixture
captures, response adapter and reference inventory establish neither a
compatible authorized final candidate archive nor independent street,
civic or positional truth. No private archive was searched.

1. Obtain the exact workload, site, protected input, parser evidence,
   reference licenses, execution, logging, reviewer access, retention and
   any transfer permissions separately. Require the fail-closed Goethe
   guard and an approved private run root. Keep originals read-only.
   Separate inputs, anonymous packets, secret key map, judgments, outputs
   and aggregate reports under that root with directories 0700 and files
   0600. No row exports. Follow the [site sequence](STAGE12_14_GEOGRAPHY.md)
   for any needed retrieval. Require registered `s12a_catalog_admission.open_stage12a`,
   job 1830962, 35,000 DEVELOPMENT occurrences, 105,805 planned semantics,
   owner digest `61472f4bb860e2956e69a4b468e61e4b5ae887e33625b46d17748b639ca07eb3`.
   Require independently reopened final-role Stage 12, approved N, profile,
   policy, window, execution closure, raw hashes, ranks and complete
   occurrence and request map-back. Exclude calibration-only data.
2. With accepted pins use `s08_address_evidence.validate_stage08_bundle`.
   Join `source_candidate_map` through `representation_occurrence_v1`
   (69,747 occurrences) to `candidate_evidence` (51,779 candidates) and
   `parser_component_evidence` by Stage 6 ID and zero-based ordinal.
   Reconcile all 35,000 R and missing roles. Recover original lines by R
   and file digest. Check Stage 3 transformations, Stage 4 lowercase,
   Stage 5 mask, exact text and Stage 6 ID. Derive and retain the literal
   traces. Never reparse or infer a missing accepted component. This
   real guarded join is still unavailable. Preserve the Stage 9 runtime
   freeze and its limited scheme and hierarchy capabilities.
3. Before any tuning, review, labels or outcome access, freeze the
   label-free dependency graph and exposure log. Apply the full
   [S14.2 validation plan](../stages/stage14/STAGE14_VALIDATION_PLAN.md).
   Union files, repeated addresses, identical bytes, shared requests,
   duplicate clusters, entities, coordinates, truth and control ancestry
   transitively. Never join on provider ID. Exclude exposed components.
   Seal whole untouched groups, seed, edge completeness, assignments,
   policies, tolerances and denominators before analysis. Unknown edges,
   later leakage or an inseparable group preclude confirmatory splitting.
   Use descriptive results only when independent groups are insufficient.
   `scoring_v01.grouped` is a synthetic reference with a narrower identity
   domain. Never pass real rows under its synthetic flag.
4. Fix a census on the authorized frame or predeclare the plan's weighted
   sampling design. Hold every R and its complete K pool fixed for strict,
   restricted inspection and suggestion-assisted review. Explicitly
   authorize each reader and the provisional evaluation. Record decisions,
   withholding, minutes and completions in separate arms. Inspection alone
   is no assertion. Keep operators separate from truth adjudication.
   Bind the blinded presentation, two independent reviews and independent
   third adjudication following `blinded_labels.prepare/review/resolve`.
   These synthetic-only templates require an approved real adapter.
   Keep all judgments. Hide ordering, scores, method outcomes and reviewer
   identities from adjudicators. Validate address keys, highest supported
   tier and positional controls separately. Require independent, dated
   jurisdictional registers or maps and surveyed controls with target,
   CRS and uncertainty. Check provider, derived sources and shared upstream
   records for overlap with retrieval, parser, matching and training.
   Unknown ancestry cannot support confirmatory truth.
5. Tabulate eligible, nonempty, no-query, empty and unresolved states.
   Repeat strict coverage, each suggestion tier, withholding, false burden
   and operator effort per original R by arm, country, script, missingness
   and reference coverage. Use equal pools for paired differences. Report
   determinate truth coverage and unknown, ambiguous and unjudged counts.
   For a census assertion domain X, count correct T, wrong W and remaining
   U. Require T+W+U=X. Report precision T/(T+W), false share W/(T+W),
   error burden W/all R, precision bounds [T/X,(T+U)/X] and false burden
   upper bound (W+U)/all R. Zero denominator gives NA. Apply §3 calibrated
   weights for a sample. Use paired whole-group uncertainty only where
   supported. Position error and uncertainty coverage require independent
   comparable controls and a separate denominator. Never infer them from
   address correctness. Stop on pin, scope, authority, completeness or
   linkage failure. Preserve attempts, resume only verified checkpoints
   under the same authorization and never reopen the reserve for tuning.


## What runs in the default legacy example

1. [v0.1 ingestion](../V0_1_SOURCE_FILE_DELIVERY.md) verifies the generated
   bytes, logical CSV records and lineage. Stages 3–5 clean, lowercase and
   reconstruct standard and native representations separately. The DE-only
   fixture makes eligible full-text requests using Stage 10/11 functions.
   SQLite commits the chunk receipt and semantic core registry together.
2. The [response adapter](../V0_1_RESPONSE_ADAPTER.md) uses the fixture
   transport and a two-feature policy. A single campaign binds snapshot,
   target, policy, run context and software. Raw captures close before scoring.
   A request shared by two representations or many files is executed once.
3. Stage 13 admits only the closed v0.1 projection, verifies original attempts
   and overlays, and scores each occurrence's full pool. A disk-backed
   S14.2 prepass groups physical positions and checks entity conflicts across
   files. Only feature values enter that index. The real scorer supplies
   evidence and alternatives directly to the real decision engine.
4. Each chunk publishes six Stage 13 relations and three Stage 14 relations.
   A second read regenerates the source transformation, rankings, global groups
   and decisions. It checks every typed part, campaign and both join directions
   before global seal. Independent verify repeats the read-only replay.
   A pin and seal are both required. Inspect checks the sealed manifest and
   selected file and chunk only. Use verify before relying on the whole package.

This route has no Stages 7–9 parser/reference observations, full query-family
plan, calibration, selected N or B2 evidence. The separate
[DEVELOPMENT-shaped simulation](STAGE12_14_OFFLINE.md) retains its own
identities, stable-ID restrictions, fixture buffers and 4,096 map-row guard.
The reviewed [geography controls](STAGE12_14_GEOGRAPHY.md) retain their
100-row experiment cap. Neither route opens real execution.

## Reading the package

Use only the files and parts named by the pinned manifest. Never glob
attempt directories into a dataset. The manifest maps original filenames to
ordered first/last logical record spans and relative part paths, SHA-256s
and exact record counts. Each `files/east.csv/file.json` or equivalent
describes one complete file. It cannot certify cross-file closure alone.

| Location or field | Meaning |
|---|---|
| `inputs/`, `offline/files/<name digest>/manifest.json` | Immutable synthetic original and pointers to cleaned rows and representation maps. Keep ID and postcode as strings, including zeros. One multiline cell contains 32,000 Unicode characters after its prefix. |
| R | Source file, logical record number starting at one, stable row ID. File hash and ID alone cannot distinguish the two eastern files. |
| `offline/registry.sqlite` | Committed chunks and one exact core per semantic ID. The global registry spans these four files. |
| `capture/` | Closed campaign, per-request execution, attempt receipts, compressed raw response and original candidates. Empty means successful zero features. Failure, unknown delivery and pending are separate statuses. An unsettled capture blocks this delivery. |
| `score_row`, `score_request_link` | One R including no-query rows and each representation link with semantic ID, execution, status, reason and source part. |
| `score_candidate`, `score_candidate_link` | One R and K per alternative, K being execution and original Pelias rank within this projection. Separate link rows preserve multiple representation paths. Candidate structs, capture evidence and raw geometry are restricted audit material. |
| `score_evidence`, `score_convergence` | Six field comparisons per R and K, missing evidence, contradictions, credit and cross-query membership. Points, provider confidence, tie group and score position are distinct. No probability is calibrated. |
| `assessment` | Tier tests, reason codes, feature and response hashes, original and scored positions. Authority references address the digest of the manifest binding, explicitly NONE here. Score references use the digest of that asset and adopted scoring policy. Reuse references resolve by replay of the membership index. |
| `decision`, `scope` | Exactly one decision per R plus all supported geographic scopes and witnesses. NO_QUERY means no eligible request, EMPTY means no features, ABSTAINED means no supported match. ACCEPTED requires a supported scope. FAILED and INCOMPLETE are diagnostic only. |
| Point fields | Only a qualified point may carry longitude, latitude and uncertainty in a decision. Audit geometry stays separate even when a match has a supported resolution. Research export is disabled in this domain. |

The default 32 rows give 24 abstentions, four empty and four no-query decisions.
In east.csv inspect record 1 with the audit flag. Pelias rank 2 is scored
first, with a matching postcode. The decision still withholds coordinates.
The attempt path under capture locates raw.zst. The response hash and feature
offset, length and hash identify original bytes in the decoded response.
Inspect record 3 for zero results, 6 for missing country, 5 for one request
with two links and 7 for competing alternatives. A tie alone cannot prove
two geographic identities. For actual controlled ambiguity, run the separate
[fictional geography quickstart](STAGE12_14_GEOGRAPHY.md) and inspect
invented_0.csv record 3 with modes `competing`, `locality`, `observed` and
`controlled`. These show competing addresses, a coarse match, an exact
match with point withheld and a simulated eligible point respectively.
EXACT_ADDRESS needs an observed address, STREET_ADDRESS a supported numbered
designation, STREET a street, POSTCODE a full postal scope, LOCALITY a
settlement, ADMIN an administrative unit. UNRESOLVED retains no proven tier.
Never transfer those controls into the per-file run.

## Recovery and limits

Read status during a run. It is an advisory cursor with the phase, completed
and pending files, row progress, boundary and event counters. Preserve
failed attempts and `failure-*.json`. For a resumable interruption, run

```bash
bash scripts/per_file_offline.sh resume --run-dir "$run" > "$TMPDIR/resumed.json"
```

Retain the returned digest as for demo. Incomplete source generation and
uncommitted registration chunks can be rebuilt. Committed registration
receipts are checked against the original rows. In legacy mode campaign intent permits no second dispatch window. Preserve and reconcile any missing closure or
uncertain attempt. A closed campaign can finish mapping without further
calls. Reopening recomputes the synthetic campaign checks and compares all
capture indices with the admitted originals. Preserve private 0700 directories,
0600 files and actual directory paths. Symlinks invalidate the run. Indexing restarts globally. Missing delivery checkpoints are rebuilt
while intact immutable chunks are reused. Independent verification always
checks the complete run. Re-run verify after an interrupted verification
of a sealed run. Never resume or repin a damaged sealed package. An abandoned
attempt requires a fresh run identity and retained failure reason.

The legacy generator caps the distinct request vocabulary at 32. The response
adapter retains bounded per-key metadata and projected features in memory,
with raw bodies on disk. A batch has at most 128 rows, two links per row
and two features per execution. The global spatial index uses SQLite with
file-backed temporary storage. Status avoids directory scans. Resource
checks sample process peak RSS and disk free space at boundaries and run
usage at phase changes. Stops are 4 GiB RSS, less than 31 GiB free or
9 GiB allocated to the run. These sampled stops leave headroom. Transient peaks remain possible.

A real pilot would require a separately authorized guarded Stage 1 source
reader, a reviewed retrieval role, policy and observation interval, service
and transfer authority, geographic capabilities and validation. The new synthetic partitions do not admit real captures. Reuse only within a common projection. Preserve
one global deduplication pass and conflict index before final file closure.
The production frame is 1,411 files and 141,048,582 rows. Benchmark V1 stays
on 1,405 files with 35,000 DEVELOPMENT and 15,000 sealed HOLDOUT rows.
No extrapolation, protected execution or colleague release is implied.

## One proposed decision for future validation only

**Inactive proposal.** Authorize a separate, blinded test of provisional
street or civic suggestions after a DEVELOPMENT validation reserve has
been frozen and access separately granted. This document enables no such
run. Keep strict S14.2, its score policy, research point rules and D094
unchanged. Company metadata supplies lineage only.

The [source contract](../V0_1_SOURCE_FILE_DELIVERY.md) supplies four
untyped lines per representation plus city, region, country and string
postcode. [Stage 8](../stages/STAGE08_ADDRESS_EVIDENCE_PROJECTION.md)
preserves typed parser assertions and their ancestry on DEVELOPMENT.
[Stage 10](../stages/STAGE10_DATA_CONTRACT.md) query fields are derived
from those inputs. They cannot independently validate the same assertion.
The [frozen inventory](../stages/STAGE09_REFERENCE_FREEZE.md) supports
ISO interpretation and selected scheme and hierarchy checks, including
176 country postcode patterns, 48 administrative enumerations and six
locality hierarchy capabilities. GeoNames postal associations can support
a lookup. These counts describe capability, never row coverage, complete
identity or a general negative test. No reviewed structured field or
independent reference establishes a scoped street, civic key or observed
address here. Linking a dated hierarchy to a compatible projection could
help coarse claims. A pattern or label alone cannot establish uniqueness.

For the proposed test only, retain all alternatives and the existing
ranking. Require a traceable parser span linked to preserved supplied
text, documented literal comparison rules, explicit compatible country,
same-level hierarchy and compatible full postal scope when comparable.
Require an eligible street or address layer and documented match type.
Preserve directions, suffixes, native script, zeros and unit distinctions.
A complete unique street agreement can suggest street granularity.
Suggest a civic designation only with a unique matching whole number token
and suffix on that street. Withhold the disputed detail for ranges,
ambiguous units, fallback or interpolation. Record interpolation explicitly.
Never infer observation from interpolation. Repeated standard/native
agreement counts once. Positive contradictions, conflicting representations
or competing entities block the disputed target. Retain only an unambiguous
supported common parent suggestion, otherwise abstain. Mark uncertainty
and all supporting and blocking evidence. Emit no research coordinates or
new strict acceptances. The per-file demo has no admitted parser input.

Stage 8 supplies ordinals and values. It provides no character spans.
Require a separately verified literal alignment to the original supplied
component and its representation, preserving all transformations. Withhold
the suggestion if the span is missing or ambiguous. All supporting fields
must agree on the same feature. Uniqueness means only within the locked
returned pool. Treat unresolved postal or parent conflicts as blockers at
the disputed level. A PO box alone cannot support a civic suggestion.
Fallback supports only the returned coarser tier. An interpolated candidate
can retain a separately identified literal designation in audit only.

The benefit to test is easier review of useful literal hits. Correlated
parser and provider errors, homonyms, transliteration and selective coverage
can inflate apparent usefulness. Strict-only delivery avoids suggesting
uncertain claims but can withhold useful alternatives. Audit inspection
alone exposes the evidence at higher manual cost. Independent measurement
and honest denominators are needed for validity. Requiring typed anchors,
specific fallback rules and a suggestion channel are policy choices.

Before labels or tuning, freeze a held-aside DEVELOPMENT reserve by connected
files, shared requests, duplicate addresses and shared geographic entities.
Inherit [S14.2 validation §§1–3](../stages/stage14/STAGE14_VALIDATION_PLAN.md)
in full. Include coordinate reuse, duplicate files and shared truth and
control records in the transitive closure. Exclude groups with prior tuning
or outcome access from confirmatory use. Keep a single giant group intact.
Use two independent reviewers blinded to ranks, suggestions and engine
outputs plus a separate blinded adjudicator.
Resolve disagreements separately, preserve unresolved labels and never
reuse matching references as independent truth. Compare strict, inspection
and suggestion workflows on the same pools. Report retrieval among all
eligible rows, candidate relevance at fixed depth, suggestions and abstentions
per original occurrence, errors per adjudicated suggestion at each claimed
tier, unresolved fractions and subgroup disparities by country, script and
missingness. Report review time and separate positional uncertainty against
independent point controls only. Use paired connected-group uncertainty
where supported. If the linkage leaves too few groups, report that limit.
Measure known retrieval availability among determinate pools, with
ascertainment among all eligible units. Compare first-place errors only
within the same complete, confirmed-relevant pools with determinate first
results. Bound unknown suggestion outcomes both ways, counting them all
incorrect and then all correct. Freeze criteria before evaluating the reserve. Evidence of error, coverage,
operator misuse and bias plus a separate scientific decision are outstanding.
