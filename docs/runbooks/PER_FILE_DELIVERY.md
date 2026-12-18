# Whole-file delivery on invented data

The entry point is `safe_geocoding_pipeline.delivery_v01.files`. It generates four
complete UTF-8 CSVs with the project's 15 string columns. No input directory,
service, label, reference pack, geographic authority or deployment flag is accepted.
The two eastern files have identical contents and distinct names.

## Quickstart on the reviewed Mac runtime

Use a clean checkout, the existing project environment (Python 3.14.7,
PyArrow 25) and the existing second environment supplying pyproj 3.7.2 and
PROJ 9.8.1. Adjust the two environment paths to the installed locations.
The wrapper uses the macOS sandbox, denies network, clears inherited service
settings and sets PROJ_NETWORK=OFF. Its `-P` option excludes the working
directory from module search. There is no automatic unsandboxed fallback.

```bash
umask 077
export V01_ENV="$HOME/Documents/GitHub/safe_geocoding_pipeline/.venv"
export V01_GEO_ENV="$HOME/anaconda3/envs/safe-geocoding"
export TMPDIR="$(mktemp -d /private/tmp/whole-files.XXXXXXXX)"
run="$TMPDIR/run"
bash scripts/per_file_offline.sh demo --run-dir "$run" > "$TMPDIR/issued.json"
pin="$("$V01_ENV/bin/python" -c 'import json,sys; print(json.load(open(sys.argv[1]))["manifest_sha256"])' "$TMPDIR/issued.json")"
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

## What runs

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
receipts are checked against the original rows. Once intent exists there is
no second dispatch window. Preserve and reconcile any missing closure or
uncertain attempt. A closed campaign can finish mapping without further
calls. Reopening recomputes the synthetic campaign checks and compares all
capture indices with the admitted originals. Preserve private 0700 directories,
0600 files and actual directory paths. Symlinks invalidate the run. Indexing restarts globally. Missing delivery checkpoints are rebuilt
while intact immutable chunks are reused. Independent verification always
checks the complete run. Re-run verify after an interrupted verification
of a sealed run. Never resume or repin a damaged sealed package. An abandoned
attempt requires a fresh run identity and retained failure reason.

The generator caps the distinct request vocabulary at 32. The response
adapter retains bounded per-key metadata and projected features in memory,
with raw bodies on disk. A batch has at most 128 rows, two links per row
and two features per execution. The global spatial index uses SQLite with
file-backed temporary storage. Status avoids directory scans. Resource
checks sample process peak RSS and disk free space at boundaries and run
usage at phase changes. Stops are 4 GiB RSS, less than 31 GiB free or
9 GiB allocated to the run. These sampled stops leave headroom. Transient peaks remain possible.

A real pilot would require a separately authorized guarded Stage 1 source
reader, a reviewed retrieval role, policy and observation interval, service
and transfer authority, geographic capabilities and validation. Large
distinct-request workloads need bounded partitions of the closed campaign
reader and request inventory. Reuse only within a common projection. Preserve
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
