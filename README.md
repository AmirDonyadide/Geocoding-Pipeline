# SAFE Geocoding Pipeline

How precisely can we locate a supplied address? This pipeline preserves the
original text, builds search requests, ranks candidate locations and records
why a match was accepted or left unresolved. It evaluates the address. It
assumes the company and its association with that address are given.

**Available now** · A reproducible offline example using invented addresses
and simulated geocoder responses. The accepted research catalogue links
35,000 DEVELOPMENT rows to 105,805 **planned** requests. Real retrieval,
accuracy evaluation and release of research coordinates remain open.

[Project in brief](docs/PROJECT_BRIEF.md) · [Stage checklist](HANDOVER.md#stage-checklist) · [Documentation](docs/README.md) · [Results and reviews](reports/README.md)

## Pipeline

```mermaid
flowchart LR
    A["0–6<br/>Preserve and clean"] --> B["7–9<br/>Parse and check"]
    B --> C["10–11<br/>Plan requests"]
    C --> D["12<br/>Retrieve candidates"]
    D --> E["13<br/>Rank evidence"]
    E --> F["14<br/>Match or abstain"]
```

The [full method](docs/PIPELINE.md) retains every source row, including rows
without a usable query. The example below takes a shorter per-file route.
It uses the Stage 13 scorer and Stage 14 matching rules. The optional
suggestions use scripted components and never release coordinates.

## Local setup

Use a clean Git checkout on an Apple Silicon Mac with the
[tested Python 3.14 environments](docs/EXECUTION.md#building-the-environments-on-a-mac),
`/usr/bin/sandbox-exec` and more than 31 GiB free on the output volume.
A source ZIP or the base package alone is insufficient. In Bash, export
`V01_ENV` as the absolute project environment directory and `V01_GEO_ENV` as
the directory containing pyproj and `share/proj/proj.db`. They may be the
same compatible environment. No private inputs, service credentials or
network access are needed.

## Offline quickstart

Run from the checkout root. The script prints a private temporary directory,
saves the original receipt outside the run, verifies the files and shows
one synthetic record. Keep the receipt and run together at their original paths.

```bash
(
  set -eu
  umask 077
  : "${V01_ENV:?export the project environment path}" "${V01_GEO_ENV:?export the geographic environment path}"
  work=$(mktemp -d /private/tmp/safe-rc.XXXXXXXX)
  export TMPDIR="$work"
  run="$work/run"
  printf 'Private example directory %s\n' "$work"
  bash scripts/per_file_offline.sh demo --run-dir "$run" \
    --workload mixed --rows-per-file 16 --suggestions > "$work/issued.json"
  pin=$("$V01_ENV/bin/python" -I -S -B -c \
    'import json,sys; print(json.load(open(sys.argv[1]))["manifest_sha256"])' "$work/issued.json")
  bash scripts/per_file_offline.sh status --run-dir "$run"
  bash scripts/per_file_offline.sh verify --run-dir "$run" --sha256 "$pin"
  bash scripts/per_file_offline.sh inspect --run-dir "$run" --sha256 "$pin" \
    --file east.csv --record 1 --audit-candidates
)
```

**Expected result** · Four files, 64 decisions, 15 distinct requests and
120 candidate associations. For `east.csv` record 1, the second result rises
to first place. The strict decision still abstains. See
[why the point was withheld](docs/INSPECTING_RESULTS.md#one-synthetic-record).

See the [colleague dictionary](docs/DELIVERY_DICTIONARY.md) for joins,
missing results, score interpretation and point restrictions.

## Recovery

Use the [recovery procedure](docs/runbooks/PER_FILE_DELIVERY.md#recovery-and-limits)
for an interrupted run. Verify a sealed run with its saved digest. Stop if
the digest is missing, evidence has changed or delivery is uncertain.

[Operator guides](docs/runbooks/README.md) · [What remains before real use](HANDOVER.md#shortest-route-to-real-work) · [Privacy and access](docs/PRIVACY_AND_SECURITY.md)

Keep addresses, credentials and row-level results out of Git. HOLDOUT stays
sealed. Publishing source code grants no permission to run a real workload.
