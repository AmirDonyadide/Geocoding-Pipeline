# Bounded v0.1 offline Stage 1 pilot

**Completed pilot.** Job `1829317` verified all 148,582 selected rows.
52,657 rows had planned requests. The job made zero geocoder calls. For existing outputs, use
the [inspection guide](V0_1_COLLEAGUE_HANDOFF.md). See the
[exact pair](#exact-148582-row-pilot) for the approved exception to the
original row ceiling. No prior run grants permission for another submission.

## Original 20,000-row preflight

The original selector required both complete files to fit the row limit.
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

The commands below document the pilot procedure. A fresh submission needs
its own authorization. Use the exact reviewed and pushed pilot commit.
In the following block,
`V01_COMMIT` and `V01_TAG` are operator-supplied variables. The tag is unique
for a new pilot and remains fixed for a resume. Run these orchestration
commands on the Goethe login node only when authorized. The three-argument
launcher below uses the **20,000-row default** and would stop before opening
the approved pair. Job `1829317` used a separately authorized fourth argument,
`--approved-148582-pair`. See the [submission and stop rules](DEVELOPMENT_WORKFLOW.md#goethe-nhr-batch-jobs).

```bash
set -euo pipefail
umask 077
V01_BASE=/panfs/vdura1/footprint/donyadidegan/safe_geocoding_pipeline
V01_CHECKOUT="${V01_BASE}/integration/v01-offline-${V01_COMMIT:0:12}"
V01_CAMPAIGN="${V01_BASE}/derived/controlled/${V01_TAG}"
git -C "$V01_BASE" fetch --no-tags origin refs/heads/main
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
Stage 3–5 regression checks, and tests both checkpoint interruption
boundaries around the synthetic Parquet singleton on the campaign filesystem.
It then verifies selected shard hashes and lengths, checks space using the
Parquet footer estimate, and screens decoded record sizes in the same pass
that detects countries. Delivery starts after both complete files pass that
screen. Job `1829317` passed the revised singleton recovery check on PanFS.
Neither filesystem free space nor chunk limits certify storage quota or
native decoding peak.

For a separately authorized resume, first reconcile the original job and
delivery state. Use the same detached checkout, campaign directory and exact
original arguments, including the pair selection if applicable. Check for an
active job before any submission. The new
allocation writes its own preflight artifacts and verification report.
The original selection and committed data are reopened. Using the newer
response-integration worktree for an older offline resume can fail the
implementation binding. Keep the offline pilot commit and checkout available.

## Observed preflight

Goethe SLURM job `1828972` used delivery commit
`93c1ac889155e567d7489854d8c9ac06c04675c1`. Its recorded campaign is
`derived/controlled/v01_offline_20261213T1141Z` under the project PanFS root.
The submission used `--cpus-per-task=1 --mem=6G --time=00:30:00` to override
the launcher defaults for the metadata-bound preflight. It completed in 38
seconds with MaxRSS 160,696 KiB. Python 3.14.3, Unicode 16.0.0, ftfy 6.3.1,
PyArrow 25.0.0, and pytest 8.4.2 were observed. The Stage 3–5 runtime guards
passed. The focused and Stage 3–5 tests reported 146 passes and one optional
Excel skip. Both synthetic CSV interruption and resume boundaries passed on PanFS.

The first two eligible source files contain 48,582 and 100,000 rows. Their
148,582-row total exceeds the authorized 20,000-row cap. The selector reported
`BLOCKED_BY_ROW_CEILING` before opening either shard. There are no protected
pilot outputs or observed shard sizes, countries, row statuses, or request
counts. `verification-1828972.json` contains the bounded decision and sanitized
storage observations. The same 20,000-row launcher will stop at that decision
again. The subsequent complete-file run used the separate approval below.

## Exact 148,582-row pilot

The `--approved-148582-pair` launcher mode pins the first two eligible files
to 48,582 and 100,000 rows and preserves the 20,000-row default. Job `1829294`
stopped with a partial checkpoint under the earlier binding. Job `1829317`
published and verified both complete files under the reviewed singleton
policy. See the [colleague handoff](V0_1_COLLEAGUE_HANDOFF.md) to inspect the
completed delivery and locate the preserved predecessor.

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
