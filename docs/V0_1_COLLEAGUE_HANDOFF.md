# v0.1 offline source-file pilot handoff

Use this guide for authorized inspection of the two completed real files. For the current
synthetic workflow with scoring and matching, use the
[main quickstart](../README.md#offline-quickstart).

**What a geocode means.** The pipeline locates the address supplied in each
record. We accept the company–address association as provided. A result says
nothing about who occupies the address. For point use, check geographic
precision separately. See [project scope](DECISIONS.md#d094--geocode-the-supplied-address).

Goethe-NHR job `1829317` completed in **6 minutes 37 seconds** using commit
`d01a65ef6598dce27641f0dccb77391228b66019`. It published and verified all
**148,582 rows** from the two selected complete Stage 1 source files. The
delivery contains cleaned source data and planned requests. The job made
zero geocoder calls and kept HOLDOUT sealed.

| Selected file | Expected rows | Published and verified rows | Committed chunks |
| --- | ---: | ---: | ---: |
| First | 48,582 | 48,582 | 48 |
| Second | 100,000 | 100,000 | 100 |
| Total | 148,582 | 148,582 | 148 |

Of the published rows, 52,657 have planned requests and carry
`NOT_YET_PROCESSED`. The other 95,925 remain present with `NO_ELIGIBLE_QUERY`
and `COUNTRY_MISSING`. The 101,239 standard/native request links resolve to
75,469 distinct semantic requests, with zero requests shared across the two
files. No request has an execution ID or geographic candidates.

The accepted manifest, success record and both shard identities matched the
approved selection. The pinned runtime and both Parquet singleton interruption
and recovery checks passed on PanFS before the protected shards were opened.
Both files passed the 8 MiB ordinary chunk and 16 MiB singleton admission
policy. In-job readback verified original values, stable source identities,
logical row coverage, the request map and output checksums. Reopening and
resuming the completed run added zero logical records.

## Locate and inspect the completed delivery

Use authorized Goethe access. The campaign is owner-only. Use the existing
controlled access route if you need access from another account. The commands
below read scheduler accounting and the sanitized verification receipt.

```bash
V01_BASE=/panfs/vdura1/footprint/donyadidegan/safe_geocoding_pipeline
V01_CAMPAIGN="$V01_BASE/derived/controlled/v01_offline_exact148582_d01a65e_20261213"
V01_DELIVERY="$V01_CAMPAIGN/cleaned-with-planned-requests"
V01_JOB=1829317

sacct -j "$V01_JOB" -P --format JobID,State,ExitCode,Elapsed,ReqCPUS,ReqMem,MaxRSS
jq '{pilot_outcome, verified_file_row_counts, row_statuses, row_reasons,
     unique_semantic_requests, representation_links, cross_file_shared_requests,
     service_calls, verified_originals_links_and_resume, commit_manifest_sha256}' \
  "$V01_CAMPAIGN/verification-$V01_JOB.json"
```

Inspect the protected artifacts read-only on an authorized compute node. Start
at `$V01_DELIVERY/manifest.json`, whose SHA-256 is
`a795d18219d4fad820159d6d050ac62a1834e25b55aa6453abeb3e95440d9603`.
Follow its `source_manifests` entries. Each manifest lists ordered chunk
receipts, with paths relative to `$V01_DELIVERY`, logical row bounds and
SHA-256 checksums. Use the listed Parquet files. Left-join `rows` to
`request_map` on `source_file`, `source_logical_record_number` and
`stable_source_row_id_v1` to retain rows without a query. The rows relation
has one record per source row. The map has one record per eligible
representation, so a row can have multiple joined records.

Keep selection records, source names, request cores and Parquet contents on
controlled Goethe storage. Preserve the completed snapshot in place. The
response milestone reads this snapshot and writes to a separate run directory.
No cleaning rerun is needed. See the [response pilot proposal](V0_1_RESPONSE_ADAPTER.md#proposed-four-request-runner-bridge).

## Preserved predecessor

Job `1829294` used the earlier 8 MiB-only binding and stopped on a decoded
record of unknown size. Its separate campaign
`derived/controlled/v01_offline_exact148582_20261213` retains 12,288
checkpointed rows across 12 committed chunks and zero published files. Its
checkpoint is historical evidence. The [bounded pilot runbook](V0_1_OFFLINE_PILOT.md)
records the selection and launch history.

## Inspect retrieval and ranking with invented data

Use the [connected B2 walkthrough](stages/STAGE13_DEVELOPMENT_INPUT_BOUNDARY.md#reproduce-the-connected-b2-walkthrough)
to see how planned representations become requests, how captured candidates
retain their original rank and source links, and how Stage 13 compares the two
orders. The walkthrough's CSV tables retain the no-query row and the valid empty
response. Stage 12 capture and recovery preserve failure and uncertain-delivery
evidence separately from a complete final-role publication.

The cleaned files above are verified offline outputs for the selected pilot
sources. The walkthrough uses an independent DEVELOPMENT-shaped synthetic
population. Its candidates, scores and metrics illustrate the interfaces.
Scientific release requires real authorized Stage 12 evidence and a separately
approved, independently labelled DEVELOPMENT evaluation.
