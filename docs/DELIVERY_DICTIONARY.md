# A colleague’s guide to the output files

**Start with the [offline quickstart](../README.md#offline-quickstart).**
The example uses invented addresses and simulated responses. It publishes
64 decisions for four files, 15 distinct requests and 120 row–candidate
associations. It supplies no research coordinates. The [real two-file
pilot](V0_1_COLLEAGUE_HANDOFF.md) produced cleaned rows and planned requests
only. Keep those datasets separate.

## Check the handover before using a row

1. Identify the run, population, permitted use, source revision, policy and
   independently retained manifest SHA-256. For an authorized handover,
   confirm the recipient and permitted fields before opening any records.
2. Run the matching full verifier with the retained digest. For this example
   use `verify` in the [per-file guide](runbooks/PER_FILE_DELIVERY.md#quickstart-on-the-reviewed-mac-runtime).
   A green status display, a single successful inspection or a directory of
   Parquet files cannot establish a complete handover.
3. Read only the files and ordered chunks named by the verified manifest.
   Start with `decision`. Use a left join or a separate child table to keep
   every original row, including rows without candidates. Never count source
   rows after expanding candidate or evidence links.
4. If a pin, seal, part, permission or count is missing, preserve the original
   and report the run ID and failing check to the operator. Keep addresses,
   candidates and raw logs private. Do not repair in place or resend a request
   whose delivery is uncertain.

## Keys and units

**R** identifies a source occurrence by `source_file` (text),
`source_logical_record_number` (unsigned integer starting at one) and
`stable_source_row_id_v1` (32 bytes). A quoted multiline cell is one cell.
Identical file contents can repeat a stable ID. Keep both occurrences.
The original `id`, postcode and entity codes are text. Preserve leading
zeros, Unicode, native fields and empty strings. A null means unavailable
or inapplicable. Never convert a missing coordinate to zero.

**K** identifies an alternative by `request_execution_id` (32 bytes) and
`pelias_rank` (one-based unsigned integer) within a single bound projection.
Use R + K to join an assessment to its scored candidate. Also compare
`projection_id` wherever present. A `query_semantic_id` identifies shared
request meaning. A new execution of the same request has a separate identity.
Never combine revisions or join on rank, provider ID or a coordinate alone.

## Read the decision

| `decision_status` | Row meaning |
|---|---|
| `NO_QUERY` | No eligible request. Retain the source and inspect its reason. |
| `EMPTY` | All eligible requests returned zero features successfully. |
| `ABSTAINED` | Candidates were available. Evidence did not support a selection. |
| `ACCEPTED` | A geographic scope was supported. Check its tier and point eligibility separately. |
| `FAILED` | At least one request failed. Other outcomes remain in the counts. |
| `INCOMPLETE` | Pending or uncertain work remains without an explicit failed request. |

Failed or incomplete work blocks full delivery. The last two statuses are
diagnostic. The synthetic whole-file publisher refuses an unsettled capture.

| Fields in `decision` | Interpretation |
|---|---|
| R, `id`, `source_file_sha256`, `policy_version` | Original row and file digest plus the applied policy version. The manifest binds the exact policy. |
| `request_counts`, `candidate_count` | Distinct eligible semantics within R by returned, empty, failed, uncertain and pending status. Candidate count is the number of R + K alternatives. Summing per-row requests double-counts global sharing. |
| `granularity`, `selected_entity`, `selected_representation` | Resolution, typed geographic entity and supporting standard or native role, possibly both. The entity includes namespace, version, level and code. Unresolved rows have no selected entity. |
| `selected_query_semantic_id`, `selected_request_execution_id`, `pelias_rank`, `score_position`, `evidence_tie_group` | Nullable selection witness. Rank is provider order. Position is the one-based Stage 13 order. Equal evidence can share a tie group even when ordering is deterministic. |
| `agreement`, `reasons`, `abstention_reason`, `manual_review` | Pair counts for shared meaning, common entity, distinct entities and insufficient evidence. Ordered reason codes explain the decision. A review flag does not change it. |
| `geometry_class`, `point_usable`, `longitude`, `latitude`, `uncertainty` | Geometry provenance and point eligibility. Coordinate fields are nullable floating-point degrees in longitude, latitude order. Uncertainty records kind, metres, optional coverage and the evidence basis. |

**Point use requires a separately approved release.** Never substitute an
audit candidate or an experimental suggestion for a withheld point. Even
an exact address match requires separate geographic evidence. Street,
postcode, locality and administrative matches do not support point analysis.
Company metadata does not determine the result. See the [decision contract](stages/stage14/STAGE14_OUTPUT_CONTRACT.md).

## Trace a decision through its supporting tables

| Parquet relation | Fields and meaning |
|---|---|
| `scope` | Each supported `target` has a `granularity`, typed `entity`, candidate `witness`, `basis`, `reasons` and `evidence` references. Several scopes can describe one R. |
| `assessment` | One per R + K. Compare the original `response_sha256`, `raw_feature_sha256`, semantic ID, position and tie group. Nested `tests` record target, disposition, entity, reasons and evidence. |
| `score_row` | One per R. `processing_status` and `reason` describe retrieval. `source_row_part` and `response_row_part` locate originals. `link_statuses_json` counts links. `representation_agreement_json` records comparisons. |
| `score_request_link` | `link_id` and `representation` connect R to request meaning, execution, `response_origin`, response digest, processing status, reason, `attempts` and `response_map_part`. Multiple representations can point to one execution. |
| `score_candidate` | One per R + K. Restricted `candidate` contains raw provider fields, feature offsets and geometry. `capture_evidence_json` traces the original response. `ordering_tuple_json` and `first_deciding_dimension` explain order. |
| `score_candidate_link` | Connects R + K to each representation via `link_id`. Include R in the join to `score_request_link`. Multiple links do not create extra candidates. |
| `score_evidence` | Each `field` has a `state` and `reason`, source and candidate presence, raw and normalized comparison values, a credited assertion if eligible, points and a contradiction flag. `assertions_json` and `reference_comparisons_json` retain the detail. Missing evidence alone cannot prove a mismatch. |
| `score_convergence` | `entity_key`, `reason`, `convergence` and `membership_json` describe support from distinct query results. Shared request meaning alone supplies no independent corroboration. |
| `suggestion` (optional) | `resolution`, `ambiguous`, `supported`, `blocked`, reasons and a nullable candidate witness describe an experimental interpretation. Check `experimental`, `version`, `method`, `alignment_json` and `alignment_sha256`. No coordinate release. |

The scorer prioritizes fewer `strong_contradictions`, then higher
`exact_points`, `independent_reference` and `convergence`. Stable ordering
keys break remaining ties. The provisional score and provider confidence
are not calibrated probabilities. For `east.csv` record 1 in the quickstart,
provider rank 2 moves to position 1. The suggestion says `NUMBERED_ADDRESS`.
The strict decision is still `ABSTAINED`.

To see every actual Arrow type and nullable field, run the following in the
[Mac test environment](EXECUTION.md#running-the-tests) at the same revision.
It prints schemas only. The optional relation appears when suggestions are enabled.

```bash
PROJ_NETWORK=OFF .venv/bin/python -B - <<'PY'
from safe_geocoding_pipeline.delivery_v01.file_publication import schemas
for relation, schema in schemas({"settings": {"suggestions": True}}).items():
    print(relation, schema, sep="\n")
PY
```

[Recovery and limits](runbooks/PER_FILE_DELIVERY.md#recovery-and-limits) ·
[Release checklist](runbooks/PRODUCTION_EXECUTION_PLAN.md#73-verify-the-complete-delivery) ·
[Open decisions](runbooks/PRE_GOETHE_HANDOFF.md)
