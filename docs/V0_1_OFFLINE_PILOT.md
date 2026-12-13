# Bounded v0.1 offline Stage 1 pilot

This run publishes cleaned complete source files with planned requests.
The selection comes from the accepted production Stage 1 manifest, after
verifying its SHA-256 and matching success record. Order eligible nonempty
PASS files with equal source and staging row counts by `(source_rows, source_file)`.
Process the first two if they total at most 20,000 rows. File restrictions
apply before selection. This is a production Stage 1 read within the bounded
pilot authorization. Benchmark artifacts and held-out outcomes are outside
the pilot input. Source values are retained.

The country allowlist comes from Stage 3 cleaning and the existing ISO
reference. A missing or invalid code leaves an explicit no-query reason.
All planned request links carry `NOT_YET_PROCESSED` and
`OFFLINE_NO_RESPONSE_SOURCE`. The output uses no service responses.
The country-bound standard and native full-text intents are a v0.1 subset
of the pipeline's supported scientific method.

## Scheduler and inputs

Use the exact reviewed and pushed pilot commit. In the following block,
`V01_COMMIT` and `V01_TAG` are operator-supplied variables. The tag is unique
for a new pilot and remains fixed for a resume. Run these orchestration
commands on the Goethe login node.

```bash
set -euo pipefail
umask 077
V01_BASE=/panfs/vdura1/footprint/donyadidegan/safe_geocoding_pipeline
V01_CHECKOUT="${V01_BASE}/integration/v01-offline-${V01_COMMIT:0:12}"
V01_CAMPAIGN="${V01_BASE}/derived/controlled/${V01_TAG}"
git -C "$V01_BASE" fetch --no-tags origin refs/heads/delivery/v0.1-source-files
git -C "$V01_BASE" merge-base --is-ancestor "$V01_COMMIT" FETCH_HEAD
git -C "$V01_BASE" worktree add --detach "$V01_CHECKOUT" "$V01_COMMIT"
mkdir -m 700 -- "$V01_CAMPAIGN"
test -z "$(squeue -h -u "$USER" -n safe-v01-offline)"
sbatch --parsable --export=NONE \
  "$V01_CHECKOUT/cluster/goethe_nhr/v01_offline_pilot.sbatch" \
  "$V01_CHECKOUT" "$V01_CAMPAIGN" "$V01_COMMIT"
```

The launcher requests one node and task, 2 CPUs, 8 GiB and two hours on
`footprint/sgeneral1` with requeue disabled. Before opening the selected
shards, it verifies the pinned runtime guards, runs the v0.1 and pertinent
Stage 3–5 regression suites, and tests both checkpoint interruption boundaries
on the campaign filesystem. It then verifies selected shard hashes and lengths,
records an output space estimate based on compressed size and Parquet footer
metadata, and checks available space. Neither filesystem free space nor chunk
limits certify storage quota or native decoding peak.

For an authorized resume, use the same detached checkout and campaign
directory and repeat the active-job check and `sbatch` command. The new
allocation writes its own preflight artifacts and verification report.
The original selection and committed data are reopened. Using the newer
response-integration worktree for an older offline resume can fail the
implementation binding. Keep the offline pilot commit and checkout available.

## Inspect controlled outputs

- `selection.json` holds the exact input scope, names, original and shard
  hashes, row counts, country setting, output scope and pilot commit.
- `cleaned-with-planned-requests/manifest.json` points to each complete source
  file's chunk receipts and Parquet outputs.
- `verification-<job-id>.json` records aggregate independent readback,
  representation links, cross-file sharing, footprint and resume checks.
- `preflight-<job-id>/` contains synthetic-only test and recovery artifacts.

Share aggregate evidence only. Keep the selection record, registry, exact
request links and all protected data inside Goethe's controlled storage.
