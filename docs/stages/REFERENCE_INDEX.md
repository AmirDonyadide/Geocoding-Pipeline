# Stage reference directory

Find records by stage and purpose. The [stage guide](README.md#reading-frozen-records)
explains how to interpret dated status statements. Use the [handover](../../HANDOVER.md)
for current readiness. Historical authorization or a command in a record does
not authorize a new run.

## Stages 0–8

These stage records define the accepted DEVELOPMENT transformations and their
evidence. The [acceptance reports](../../reports/development/README.md) provide
the corresponding outcomes. Production acceptance covers Stages 0 and 1 only.

| Stage | Record |
|---|---|
| 0 | [Source inventory](STAGE00_SOURCE_INVENTORY.md) |
| 1 | [Lossless ingestion](STAGE01_LOSSLESS_INGESTION.md) |
| 2 | [Schema and provenance](STAGE02_SCHEMA_PROVENANCE.md) |
| 3 | [Text cleaning](STAGE03_SAFE_TEXT_CLEANING.md) |
| 4 | [Unicode lowercase forms](STAGE04_LOWERCASE_CANONICAL.md) |
| 5 | [Address reconstruction](STAGE05_ADDRESS_RECONSTRUCTION.md) |
| 6 | [Exact candidate deduplication and complete map-back](STAGE06_EARLY_EXACT_DEDUPLICATION.md) |
| 7 | [libpostal parser evidence](STAGE07_LIBPOSTAL_PARSING.md) |
| 8 | [Lossless address-evidence projection](STAGE08_ADDRESS_EVIDENCE_PROJECTION.md) |

## Stage 9

Start with the [implementation](STAGE09_IMPLEMENTATION.md) and
[owner acceptance](../../reports/development/stage09.md#owner-acceptance-and-freeze--2026-09-14).
The design's preimplementation status is historical.

| Purpose | Record |
|---|---|
| Geographic evidence and capability rules | [Scientific contract](STAGE09_OFFLINE_REFERENCE_EVIDENCE.md) |
| Pinned public references and provenance | [Reference freeze](STAGE09_REFERENCE_FREEZE.md) |
| Atomic publication and reopening | [Accepted publication protocol](STAGE09_PUBLICATION_PROTOCOL_REVISION.md) |

## Stage 10

Start with the [owner acceptance](../../reports/development/stage10.md).
The accepted run is job 1785683. The records below retain earlier failure and
repair boundaries, including unresolved causes. Use them for provenance or
investigation rather than as a sequence of instructions to repeat.

### Scientific contract and accepted implementation

| Purpose | Record |
|---|---|
| Query-generation design | [Scientific design](STAGE10_MULTI_HYPOTHESIS_QUERY_GENERATION.md) |
| Family eligibility and suppression | [Query families](STAGE10_QUERY_FAMILIES.md) |
| Context, identities and map-back | [Data contract](STAGE10_DATA_CONTRACT.md) |
| Evaluation and acceptance procedure | [DEVELOPMENT evaluation](STAGE10_DEVELOPMENT_EVALUATION.md) |
| Owner revisions and design review | [Design review](STAGE10_DESIGN_REVIEW.md) |
| Implementation and runtime | [Implementation record](STAGE10_IMPLEMENTATION.md) |
| Accepted candidate's original reporting checkpoint | [Remediated DEVELOPMENT run 1785683](STAGE10_REMEDIATED_DEVELOPMENT_1785683.md) |
| Workspace used for the accepted run | [Split workspace](STAGE10_SPLIT_WORKSPACE.md) |

### Diagnostic and repair history

| Topic | Records |
|---|---|
| Throughput and first performance repair | [Throughput diagnostic](STAGE10_THROUGHPUT_DIAGNOSTIC.md), [performance repair](STAGE10_PERFORMANCE_REPAIR.md) |
| First confirmation and its harness repair | [Confirmation 1774012](STAGE10_REPAIR_CONFIRMATION_1774012.md), [harness repair](STAGE10_CONFIRMATION_HARNESS_REPAIR.md) |
| Later confirmation and remediation | [Confirmation 1774111](STAGE10_REPAIR_CONFIRMATION_1774111.md), [final performance remediation](STAGE10_FINAL_PERFORMANCE_REMEDIATION.md), [confirmation 1774301](STAGE10_FINAL_CONFIRMATION_1774301.md) |
| Earlier candidate and independent-review defects | [Candidate 1774362](STAGE10_DEVELOPMENT_1774362.md), [review remediation](STAGE10_REVIEW_REMEDIATION.md) |
| Failed publication and recovery investigation | [Failure 1781277](STAGE10_REMEDIATION_FAILURE_1781277.md), [publication forensics](STAGE10_PUBLICATION_FORENSICS.md) |
| Storage measurements | [Local-storage feasibility](STAGE10_LOCAL_STORAGE_FEASIBILITY.md) |

## Stage 11

Start with the [owner acceptance and freeze](STAGE11_OWNER_ACCEPTANCE.md).
The [candidate report](../../reports/development/stage11.md) and original
review records preserve their preacceptance wording.

| Purpose | Record |
|---|---|
| Semantic request deduplication | [Scientific design](STAGE11_SEMANTIC_REQUEST_DEDUPLICATION.md) |
| Request identities and complete source links | [Data contract](STAGE11_DATA_CONTRACT.md) |
| Owner revisions | [Design review](STAGE11_DESIGN_REVIEW.md) |
| Validation procedure | [DEVELOPMENT evaluation](STAGE11_DEVELOPMENT_EVALUATION.md) |
| Implementation and execution | [Implementation record](STAGE11_IMPLEMENTATION.md) |

## Stage 12

The catalogue and source lineage in 12A are accepted. Real retrieval,
calibration, the deeper-tail audit and final operational N remain open.
The [runbooks](../runbooks/) describe bounded engineering exercises. Their
synthetic results do not complete the scientific retrieval stage.

### Frozen retrieval design

| Purpose | Record |
|---|---|
| Design approval and exact normative hashes | [Owner freeze](STAGE12_DESIGN_FREEZE.md) |
| Retrieval and publication responsibilities | [Scientific design](STAGE12_PELIAS_TOPN_RETRIEVAL.md) |
| Request, response and source identities | [Data contract](STAGE12_DATA_CONTRACT.md) |
| Deployment and operational requirements | [Execution contract](STAGE12_EXECUTION_CONTRACT.md) |
| Calibration C, audit T and final N | [Calibration design](STAGE12_DEVELOPMENT_CALIBRATION.md) |
| Owner revisions and design checks | [Design review](STAGE12_DESIGN_REVIEW.md) |

These designs retain their original scope. Later operating amendments and
qualified runtime inputs require their own exact bindings.

### Catalogue and engineering records

| Purpose | Record |
|---|---|
| 12A catalogue, reconciliation and accepted outcome | [Population and lineage](STAGE12A_POPULATION_CATALOG_LINEAGE.md) |
| Completion, owner acceptance and consumer requirements | [Handoff design adoption](STAGE12A_HANDOFF_DESIGN_ADOPTION.md) |
| Synthetic B and dependent export | [Disconnected offline exercise](STAGE12B_DISCONNECTED_B_OFFLINE.md) |
| Native release interfaces and remaining conditions | [Native boundary](STAGE12B_NATIVE_BOUNDARY.md) |
| Original implementation session and subsequent continuations | [Implementation history](STAGE12_IMPLEMENTATION.md) |
| Capture integrity repair | [Public capture-audit repair](STAGE12_PUBLIC_CAPTURE_AUDIT_REPAIR.md) |
| Conditional warning validation | [Offline warning-policy candidate](STAGE12_WARNING_POLICY_OFFLINE.md) |
| Collection-first operating change | [Successor record](STAGE12_COLLECTION_FIRST_SUCCESSOR.md) |
| Environment-specific launch checks | [Diagnostic gate successor](STAGE12_ENVIRONMENT_DIAGNOSTIC_GATE_SUCCESSOR.md) |

## Stage 13

The scoring contract has been adopted for bounded offline implementation.
Its opening preadoption statement remains part of the original contract.
The [implementation record](STAGE13_OFFLINE_IMPLEMENTATION.md#adoption)
records the later adoption. Weights remain provisional pending real evaluation.

| Purpose | Record |
|---|---|
| Evidence credit, ordering and convergence | [Scoring contract](STAGE13_SCORING_CONTRACT.md) |
| Worked ranking example and adoption | [Offline implementation](STAGE13_OFFLINE_IMPLEMENTATION.md) |
| Accepted projection requirements | [DEVELOPMENT input boundary](STAGE13_DEVELOPMENT_INPUT_BOUNDARY.md) |
| Original row-occurrence integration | [Synthetic occurrence handoff](STAGE13_OCCURRENCE_HANDOFF_V1.md) |
| Registered scores, literal source trace and the Stage 14 feed | [Registered scores](STAGE13_REGISTERED_SCORES.md) |
| Retrieval availability and paired ranking metrics | [Offline evaluation](STAGE13_OFFLINE_EVALUATION.md) |
| Grouped labels, uncertainty and both retrieval-depth paths | [Synthetic decision study](STAGE13_SYNTHETIC_DECISION_STUDY.md) |
| Future real evaluation and predeclared analysis | [Preregistration proposal](STAGE13_DEVELOPMENT_PREREGISTRATION.md) |

## Stage 14

Start with the [Stage 14 guide](stage14/README.md). It links the complete S14.2
packet, scope correction, adoption and review. The [offline implementation](STAGE14_OFFLINE_IMPLEMENTATION.md)
records executable checks. Independent real evaluation and research-point
qualification remain open.
