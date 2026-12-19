# Goethe-NHR execution assets

Stage-specific launchers bind exact Git, input, runtime and output identities.
They are execution provenance, not permission to rerun or general-purpose
production scripts. Inspect each launcher's required variables and fixed paths
before a separately authorized submission.

| Looking for | Start here |
|---|---|
| Current runnable example | [Mac quickstart](../../README.md#offline-quickstart) |
| Choose a workflow or trace a historical checkpoint | [Runbook index](../../docs/runbooks/README.md) |
| Accepted Stage 12A outcome | [Verified job history](../../reports/README.md#engineering-checkpoints) |
| Later no-service diagnostic and export | [B and POST_B boundary](../../docs/stages/STAGE12B_NATIVE_BOUNDARY.md) |
| Proposed per-file Linux trial | [Inactive trial specification](#offline-candidate-trial) |

## Stage-specific assets

| Assets | Purpose and scope |
|---|---|
| [stage00_inventory.sbatch](stage00_inventory.sbatch), [stage01_adopt.sbatch](stage01_adopt.sbatch) | Inventory/adoption of frozen source-foundation artifacts; the Stage 1 launcher binds the historical 206-file run, not a new CSV conversion or the later 1,411-file population |
| [benchmark_sample_v1.sbatch](benchmark_sample_v1.sbatch) | Fixed 1,405-file Benchmark V1 selection; never rebuild for the later six files |
| [development_reporting.sbatch](development_reporting.sbatch) | Fixed DEVELOPMENT review subset and sanitized reporting |
| [stage02_harmonization.sbatch](stage02_harmonization.sbatch) through [stage06_early_exact_deduplication.sbatch](stage06_early_exact_deduplication.sbatch) | Accepted DEVELOPMENT harmonization, cleaning, lowercase, reconstruction and exact deduplication; Stage 3–6 bootstrap scripts pin isolated environments |
| `stage05_design_diagnostic.sbatch`, `stage06_design_diagnostic.sbatch` | Historical reconstruction/deduplication design diagnostics |
| [stage07_build_parser_bundle.sbatch](stage07_build_parser_bundle.sbatch) | Public-only pinned libpostal/pypostal build and provenance; no protected input |
| `stage07_*diagnostic.sbatch`, `stage07_context_provenance.sbatch`, `stage07_country_eligibility.sbatch`, `stage07_quality_root_cause.sbatch`, `stage07_v2_readiness_design_audit.sbatch`, `stage07_v2_validation_selection.sbatch` | Historical Stage 7 design, resource, applicability, quality and failed-readiness experiments |
| [stage07_libpostal_parsing.sbatch](stage07_libpostal_parsing.sbatch), [stage07_parser_evidence_v2.sbatch](stage07_parser_evidence_v2.sbatch) | Immutable v1 parsing and accepted v2 evidence-only projection; v2 makes zero parser calls |
| [stage08_address_evidence.sbatch](stage08_address_evidence.sbatch) | Accepted lossless evidence projection; publication repair history remains in the [report](../../reports/development/stage08.md) |
| `stage09_filesystem_diagnostic.sbatch`, `stage09_exclusive_create_diagnostic.sbatch` | Preserved synthetic filesystem capability experiments |
| [stage09_offline_reference_evidence.sbatch](stage09_offline_reference_evidence.sbatch) | Accepted offline reference evidence using the permanent reservation/commit-seal protocol |
| [stage10_build_transliteration_runtime.sbatch](stage10_build_transliteration_runtime.sbatch) | Public-only locked ICU runtime preparation; completed job `1772341` |
| [stage10_development.sbatch](stage10_development.sbatch) | Original timeout, job `1772639`. [Historical checkpoint](../../docs/stages/STAGE10_IMPLEMENTATION.md#development-timeout-reconciliation--2026-09-19). |
| [Local storage probe](stage10_local_storage_probe.sbatch), [throughput diagnostic](stage10_throughput_diagnostic.sbatch), [publication forensics](stage10_publication_forensics.sbatch) | Stage 10 diagnostics and failure investigation |
| [Repair confirmation](stage10_repair_confirmation.sbatch), [final confirmation](stage10_final_confirmation.sbatch), [remediated DEVELOPMENT](stage10_remediated_development.sbatch) | [Accepted Stage 10 result](../../reports/development/stage10.md) and repair history |
| [stage11_development.sbatch](stage11_development.sbatch) | [Accepted Stage 11 semantic catalog](../../docs/stages/STAGE11_OWNER_ACCEPTANCE.md), job `1788751` |

## Stage 12A reconciliation

The [retained launcher](stage12a_reconcile_retained.sbatch) allows 47 hours
for the application and 48 hours for Slurm. Job `1830962` used the
[pinned revision](https://github.com/AmirDonyadide/Geocoding-Pipeline/blob/f9252216fa2ade96842daf1d7491097647a89f6b/cluster/goethe_nhr/stage12a_reconcile_retained.sbatch).
The earlier 24-hour submission was cancelled before it started. Preserve
the [job history](../../reports/README.md#engineering-checkpoints) and follow
the [batch rules](../../docs/DEVELOPMENT_WORKFLOW.md#goethe-nhr-batch-jobs).

## Historical evidence

The historical Stage 7 resource-cap crashes, DeepParse closure and failed
semantic-readiness rule remain distinct from accepted parser evidence. See the
[Stage 7 record](../../docs/stages/STAGE07_LIBPOSTAL_PARSING.md); do not revive an
old diagnostic as a current scientific gate.

All protected/heavy jobs require a clean exact pushed checkout,
`SAFE_EXECUTION_SITE=goethe-nhr`, a scheduler-provided `SLURM_JOB_ID`, private
paths and immutable output. Python/bootstrap/data work runs on compute nodes.
Jobs never pull code; pending jobs are not duplicated. Follow the
[execution guide](../../docs/EXECUTION.md) and
[execution policy](../../docs/EXECUTION_POLICY.md).

## Offline candidate trial

**Inactive.** [Batch template](per_file_trial.sbatch.in) exits 78 before
doing work. [Plan checker](per_file_trial.py) accepts only `--check-plan`.
Review locally with the existing interpreter from the checkout root.

```bash
bash -n cluster/goethe_nhr/per_file_trial.sbatch.in
"$V01_ENV/bin/python" -I -S -B cluster/goethe_nhr/per_file_trial.py --check-plan
```

This tests the plan only. Linux runtime, native ABI, filesystem behavior,
quota, network isolation and site access remain unverified. No submission
command, allocation or grant is supplied.

### Purpose and proposed envelope

A portability trial would run the per-file scripted workflow on invented
data only. It cannot fit within the exact four-scenario, 106 expected
attempts (107 maximum), inclusive 100 ms acquisition procedure for
[representative B](../../docs/stages/STAGE12B_NATIVE_BOUNDARY.md), or within
its single dependent POST_B export and reopening. The stimuli, recovery,
outputs and obligations differ. Do not spend or repurpose either slot.
No portability trial is required to establish B authority. If per-file
Linux evidence is needed, request it separately. The [handover](../../HANDOVER.md#shortest-route-to-real-work)
separates this from public qualification and protected calibration.

| Generated workload | Reviewed Mac run + separate verify | Peak process RSS | Sampled temporary / retained |
|---|---|---|---|
| Mixed, four × 150 rows, 283 requests | 1.940 + 1.225 s | 185.48 MiB | 3.38 / 3.05 MiB |
| Diverse, four × 2,500 rows, 9,999 requests | 28.495 + 13.653 s | 222.67 MiB | 103.37 / 47.76 MiB |

These earlier measurements include producer replay. The proposed mixed run
also interrupts after the third file and checks six reused output chunks
with zero repeat dispatch. Budget one node, one task, two CPUs, 6 GiB RAM,
780 s for production of synthetic outputs and 420 s for a fresh verifier.
The 1,200 s combined allowance is over 26 times the measured uninterrupted
45.313 s sum to allow for restart, slower metadata operations and platform
variation. A 30-minute scheduler wall leaves 600 s for startup, timeout
handling and shutdown. Queue waiting is separate and unknown. Check absolute
authority expiry before starting. Never extend a grant because of waiting.

Propose 1 GiB private temporary and 1 GiB retained space including receipts
and logs, with at least 8,192 free inodes and 34 GiB observed free initially
to clear the application's 31 GiB stop with headroom. Recheck before each
phase. An observed free count grants no entitlement. Confirm actual quota,
retention and storage limits separately. Keep the existing 4 GiB process RSS
stop and application limits. These are engineering margins, not guarantees.

### Before any future rendering

1. Obtain separate review and authorization for the exact workload, account,
   partition, expiry, private destinations and execution envelope. Record
   the exact reviewed pushed source SHA and tree, checkout identity, runtime
   inventory, launcher hash and unique run ID. Keep code read-only and
   clean including ignored files. Use an isolated checkout with no remotes
   contacted during execution.
2. Confirm Linux x86-64, GNU timeout and the [offline profile](../../docs/EXECUTION.md#offline-runtime-profile-v1)
   in one existing read-only Linux environment, including native dependencies,
   SQLite, PROJ data and `lib/python3.14/site-packages`. Verify private storage
   supports exclusive creation, locks, sync and durable immutable outputs.
   Prepare owner-only 0700 directories and exclusive 0600 job logs. Neither
   the Linux environment nor `sandbox-exec` portability is assumed.
3. Site operators must confirm an approved isolated job boundary and exact
   wrapper before replacing the template refusal in a **new reviewed rendering**.
   Require a clean environment including authentic allocation markers, no
   service credentials or inherited network descriptors, no network from
   startup, no data mounts, read-only source and runtime plus necessary OS
   libraries and only private writable paths. Preserve the checkout working
   directory, standard streams and exit codes. Bind the real isolation command
   and all placeholders independently. No arbitrary input or extra arguments.
   Inside that envelope the worker additionally requires the shared site
   guard, existing Linux seccomp filter with denied socket probe, Python
   audit denial and offline PROJ. These checks cannot establish site policy.
4. Only an authorized later operation may use this plan. Follow the
   [one-shot submission and return rules](../../docs/DEVELOPMENT_WORKFLOW.md#goethe-nhr-batch-jobs).
   Retain each production pin separately from the mutable job directory via
   the private log. Compare it with the verifier's pin and independently
   saved source and runtime identities. Check both cases, full manifest
   replay, count reconciliation, interrupted mixed run evidence and zero
   repeat dispatch. Require terminal success and 0:0 exits for job, batch
   and applicable steps. Record only sanitized identities, timings, peak
   memory, disk usage and outcomes. An absent log, uncertain submission,
   timeout, mismatch or incomplete accounting remains unresolved. Preserve
   all partial attempts and reconcile the same identity before considering
   any newly authorized replacement. No scientific or service result follows.
