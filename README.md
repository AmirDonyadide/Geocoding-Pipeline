# SAFE Geocoding Pipeline

This research software cleans supplied company addresses, preserves how each
query was constructed and evaluates geographic alternatives. The company,
address and their association are premises. We do not verify occupancy,
registration or business activity. See [D094](docs/DECISIONS.md#d094--geocode-the-supplied-address).

**Offline engineering candidate.** The [quickstart](#offline-quickstart)
runs four synthetic files through retrieval, scoring and matching without
contacting a geocoder. It also shows how to reopen and verify the outputs.

On DEVELOPMENT, the accepted Stage 12A catalogue links 35,000 source rows
to 105,805 planned requests. Real retrieval, calibration and evaluation of
the resulting matches remain open. Production acceptance covers inventory
and ingestion only. See the [stage checklist](HANDOVER.md#stage-checklist)
and [remaining work](HANDOVER.md#shortest-route-to-real-work).

## Pipeline

Input consists of [15 text fields](docs/DATA_FLOW.md#raw-source-record) per
logical CSV record. Original strings, filenames, record numbers, IDs, leading
zeros and native scripts survive processing. Output relations connect each
occurrence to its requests, candidates, ranking evidence and final decision.

```mermaid
flowchart TD
    A["0–2 Inventory, ingest and validate"] --> B["3–6 Clean and reconstruct standard and native addresses"]
    B --> C["7–9 Parse, trace components and check geographic references"]
    C --> D["10–11 Generate queries and deduplicate requests globally"]
    D --> E["12 Catalogue, retrieve and map every result back"]
    E --> F["13 Compare geographic evidence and rank candidates"]
    F --> G["14 Strict geographic match or abstention"]
    G --> H["Independent point eligibility and uncertainty checks"]
    B --> I["Source rows including no-query rows"]
    I --> J["Per-file decisions and assessments"]
    H --> J
    F -.-> K["Optional experimental suggestions"]
    C -.-> K
    K -.-> L["Separate inspection only"]
```

The diagram shows scientific responsibilities. The runnable v0.1 example
uses the narrower per-file cleaning and request path, simulated Pelias
responses, real scoring and strict matching code, and scripted parser
components for suggestions. It does not rerun accepted stages, query a
service or select retrieval depth. The [DEVELOPMENT-shaped path](docs/runbooks/STAGE12_14_OFFLINE.md)
uses a different catalogue, workload and evidence contract.

## Local setup

Start from `main` for current development. The [revision guide](docs/DEVELOPMENT_PROGRESS.md#working-branches)
identifies the exact commits used for earlier reviews and runs.
See [local development tools](docs/DEVELOPMENT_WORKFLOW.md#local-development-tools)
for editor, code graph and terminal settings.

Use a clean Git checkout including `.git` and the existing compatible macOS
runtime. A source ZIP or the base Python package alone is insufficient.
Export `V01_ENV` as the absolute project environment directory and
`V01_GEO_ENV` as the absolute environment with pyproj and `share/proj`.
Both need the Python 3.14 layout. See the [version and platform table](docs/EXECUTION.md#runtime-and-dependencies).
Allow more than 31 GiB free on the output volume. No account, private input,
network or libpostal installation is needed for this example.

## Offline quickstart

Run in Bash from the checkout root with both environment variables exported.
The wrapper requires macOS `sandbox-exec` and disables network access.
Use a fresh private directory and retain the issued receipt outside the run.

```bash
set -eu
umask 077
: "${V01_ENV:?export the project environment path}" "${V01_GEO_ENV:?export the geographic environment path}"
work=$(mktemp -d /private/tmp/safe-rc.XXXXXXXX)
export TMPDIR="$work"
run="$work/run"
printf 'Private example directory %s\n' "$work"
bash scripts/per_file_offline.sh demo --run-dir "$run" --workload mixed --rows-per-file 16 --suggestions > "$work/issued.json"
cat "$work/issued.json"
pin=$("$V01_ENV/bin/python" -I -S -B -c 'import json,sys; print(json.load(open(sys.argv[1]))["manifest_sha256"])' "$work/issued.json")
bash scripts/per_file_offline.sh status --run-dir "$run"
bash scripts/per_file_offline.sh verify --run-dir "$run" --sha256 "$pin"
bash scripts/per_file_offline.sh inspect --run-dir "$run" --sha256 "$pin" --file east.csv --record 1 --audit-candidates
```

Expect four invented files, 64 decisions, 15 distinct requests and 120
candidate associations. In `east.csv` record 1, compare original rank 2,
score position 1, the provisional numbered suggestion, strict abstention
and withheld point. Omit `--audit-candidates` to omit restricted alternatives.
The [output dictionary](docs/runbooks/PER_FILE_DELIVERY.md#reading-the-package)
explains the Parquet parts, per-file receipts and global manifest.

## Recovery

Status is advisory. For a known resumable interruption on an unsealed run,
keep the same checkout, runtime and absolute path. Use
`bash scripts/per_file_offline.sh resume --run-dir "$run" > "$work/resumed.json"`
once, then extract the pin from that new receipt and verify as above.
For a sealed run repeat only verification using the independently saved pin.
Stop on unknown delivery, changed evidence or a lost pin. Preserve failures
and [reconcile before replacement](docs/runbooks/PER_FILE_DELIVERY.md#recovery-and-limits).

## Interpretation and access

A returned Point is audit evidence. A suggestion is an experiment. A strict
match has a supported geographic resolution. Only a separate qualifying
decision can release a point, and research export is disabled here.
Scores are uncalibrated. No synthetic result estimates real accuracy.

Keep protected material, credentials and row-level outputs out of Git and
external services. HOLDOUT remains sealed. Heavy and protected processing
requires the guarded Goethe allocation path, applicable data and service
permissions, approved policies and an exact reviewed deployment. The
[server plan](cluster/goethe_nhr/README.md#offline-candidate-trial) is inactive.

- [Project overview](docs/PROJECT_OVERVIEW.md) and [pipeline specification](docs/PIPELINE.md)
- [Stage records](docs/stages/README.md) and [sanitized reports](reports/README.md)
- [Reproducibility](docs/REPRODUCIBILITY.md) and [privacy](docs/PRIVACY_AND_SECURITY.md)
- [Geographic evidence](docs/runbooks/STAGE12_14_GEOGRAPHY.md) and [inspection](docs/INSPECTING_RESULTS.md)
