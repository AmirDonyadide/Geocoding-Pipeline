# v0.1 offline source-file pilot handoff

The two-file delivery is incomplete. Goethe-NHR job `1829294` verified the
accepted Stage 1 manifest, success record and selected shard hashes. Its
approved scope was two complete source files with 48,582 and 100,000 rows,
for 148,582 total. The job exited `FAILED` with code `1:0` after 67 seconds.
A decoded source record exceeded the 8 MiB v0.1 chunk input limit.

| Expected source rows | Committed chunks | Checkpointed source rows | Published file |
| ---: | ---: | ---: | --- |
| 48,582 | 0 | 0 | No |
| 100,000 | 12 | 12,288 | No |

The read-only checkpoint ledger showed contiguous logical ordinals 1–12,288
for the second file. There is no per-file or campaign publication manifest.
The complete source-row, stable-identity, representation-map and replay
checks did not run. The checkpoint is a failed attempt and has no complete
file or population-level request statistics. The job used zero service calls.

## Locate the evidence

Use authorized Goethe access. The campaign and its data are owner-only.
The following commands inspect sanitized orchestration records.

```bash
V01_BASE=/panfs/vdura1/footprint/donyadidegan/safe_geocoding_pipeline
V01_CAMPAIGN="$V01_BASE/derived/controlled/v01_offline_exact148582_20261213"
V01_EXECUTED_SHA=00a3fb7fd0d5fcc1a19acf5c29c22531301edfa6
V01_CHECKOUT="$V01_BASE/integration/v01-offline-${V01_EXECUTED_SHA:0:12}"
V01_JOB=1829294

sacct -j "$V01_JOB" -P --format JobID,State,ExitCode,Elapsed,ReqCPUS,ReqMem,MaxRSS
cat "$V01_CAMPAIGN/checkpoint-$V01_JOB.txt"
jq . "$V01_CAMPAIGN/resource-check-$V01_JOB.json"
```

The scheduler requested two CPUs, 8 GiB and two hours on
`footprint/sgeneral1`. Peak Slurm RSS was 107,672 KiB. The two shard sizes
totaled 12,137,246 bytes. Parquet footers declared 44,279,427 uncompressed
bytes, and the partial output tree occupied 8,774,918 apparent bytes.
The pinned runtime passed its guards, 14 focused tests passed with one
optional Excel skip, and both synthetic recovery checks passed on PanFS.
Job `1828972` remains the Stage 3–5 regression evidence for this runtime.

The exact selection and artifact bindings are in the controlled
`selected-inputs.json` and `selection.json`. The partial registry and chunk
files are under `cleaned-with-planned-requests/`. Treat them as checkpoint
evidence. Keep the filenames, payload and request map on Goethe.

## Local demonstration

The oversized-record repair is closed on local synthetic evidence. The
[offline response example](V0_1_RESPONSE_ADAPTER.md#run-the-offline-example)
runs two fixture files through planning, capture and replay and writes
per-file candidate views with synthetic coordinates. Its result has a
separate scope from this Goethe checkpoint.

## Resume boundary

The executed commit pinned the 8 MiB limit in its run binding. Repeating
the exact invocation hits the same record. The current delivery branch
adds a versioned 16 MiB singleton ceiling while keeping ordinary chunks
at 8 MiB. The [local Parquet quickstart](V0_1_SOURCE_FILE_DELIVERY.md#run-the-oversized-parquet-demonstration)
exercises that path and recovery with synthetic source files. The size of
the record that stopped job `1829294` is unknown.

A corrected protected pilot needs a new campaign directory and a newly
authorized allocation. Preserve this campaign, its binding and the twelve
committed chunks. The two-file Goethe validation and scientific Stage 12
acceptance remain open.

After a corrected run publishes both files, start at its root
`manifest.json`, follow `source_manifests` and read each listed Parquet
chunk on a compute node. Join `rows.parquet` and `request_map.parquet` on
`source_file` and `source_logical_record_number`, and verify their shared
`stable_source_row_id_v1`. The map retains every standard/native
representation link. Eligible planned requests await geocoding.

The [bounded pilot runbook](V0_1_OFFLINE_PILOT.md) records the manifest,
deterministic selection and prior PanFS preflight.
