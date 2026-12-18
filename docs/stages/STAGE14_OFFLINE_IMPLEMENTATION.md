# Stage 14 offline implementation and operator walkthrough

## Authority and boundary

Prompt 22 adopts **S14.2 provisionally for bounded offline engineering** on the common baseline `ccbdadbc08df59a33d1966342fe0aef7fb5d93d4`, tree `433d072f9eed0c6112d7c959d8cd3f373eb4cdd0`. The [five checksums](stage14/OWNER_DECISION.md) in the prescribed order, with two spaces and LF, hash to `2c0d9b03f89ab0256e13641af82575fcdbcd8ccc29f2f13dd6ac2a1ea7e76add`. The [Stage 13 scoring contract](STAGE13_SCORING_CONTRACT.md) hashes to `cd1af51239528373ab724404ad8a572b3c1ebf2f1ccec877b80dac0f3f660a94`. Admission rechecks both. The historical design and review stay intact. D094 governs every outcome. The company, supplied address and association are premises. Geographic evidence alone controls matching. Opaque business data travels with source lineage only.

Scope is local software, synthetic inputs, offline review and replay. No scientific execution or release is enabled. Both demo domains prohibit research export. Only SYNTHETIC can simulate usable points. DIAGNOSTIC preserves identifiable failed, pending and uncertain requests, and always suppresses points.

## Operator walkthrough

Work in a clean Git checkout containing the pinned docs. Use a private local scratch parent and a fresh output name. The tested arm64 Python 3.14.7 environment uses project pins DuckDB 1.5.5, ftfy 6.3.1, PyArrow 25.0.0, plus the installed pyproj 3.7.2 with PROJ 9.8.1. Stage 14 needs this additional offline geodesic runtime. There is no network installation, alternative metric or shared environment change. With those dependencies available in one interpreter, use the following commands.

```sh
umask 077
export PYTHONPATH=src PROJ_NETWORK=OFF PYTHONDONTWRITEBYTECODE=1
run="$(mktemp -d)/stage14-example"
python -m safe_geocoding_pipeline.matching_v01 demo --run-dir "$run"
# Copy the receipt SHA-256 printed by demo to a separate trusted record.
python -m safe_geocoding_pipeline.matching_v01 verify --run-dir "$run" --sha256 "$pin"
```

Set `pin` to the independently retained hex digest before verification. On the development Mac the project interpreter and PROJ libraries are in separate existing environments. This equivalent setup uses both read-only.

```sh
umask 077
project=/Users/amir/Documents/GitHub/safe_geocoding_pipeline/.venv
geo=/Users/amir/anaconda3/envs/safe-geocoding
export PROJ_NETWORK=OFF PROJ_DATA="$geo/share/proj" PYTHONDONTWRITEBYTECODE=1
export PYTHONPATH="src:$project/lib/python3.14/site-packages:$geo/lib/python3.14/site-packages"
run="$(mktemp -d)/stage14-example"
"$project/bin/python" -m safe_geocoding_pipeline.matching_v01 demo --run-dir "$run"
"$project/bin/python" -m pytest -q tests/test_stage14*.py
```

Open `summary.txt` for the English decisions. Rows 01 and 02 share an address, including one source with no company information. Row 03 matches the exact address but withholds the point. Row 10 retains competitors despite the higher first score. The separate diagnostic output shows why missing results differ from empty successes. No input path, operational N, credentials or service port exists in the demo. Retain the receipt, original revision and runtime together. Always preserve failed or incomplete directories and use a new name for a repeat.

Each child directory contains canonical `manifest.json`, `registration.json`, `_COMMITTED` and typed per-file Parquet shards. The manifest maps ordinal to name and source digest. Inspect only files named by a verified manifest. For example, after successful verification, use the following local synthetic read.

```sh
"$project/bin/python" - "$run" <<'PY'
import json, sys
from pathlib import Path
import pyarrow.parquet as pq
root = Path(sys.argv[1]) / "synthetic"
for part in json.loads((root / "manifest.json").read_bytes())["files"]:
    if part["relation"] == "decision":
        for row in pq.read_table(root / part["path"]).to_pylist():
            print(row["source_file"], row["granularity"], row["reasons"], row["point_usable"])
PY
```

## Implementation map

| Location under `src/safe_geocoding_pipeline/matching_v01` | Responsibility |
|---|---|
| `model.py`, `boundary.py` | Typed packets and receipt, full occurrence and execution keys, original raw byte spans, pinned Stage 12 extraction and complete Stage 13 replay with suppression, dense score ties and role links. |
| `authority.py`, `engine.py` | Versioned fictional geographic assertions, exclusions and independent scope tests. Reduce distinct requests first. Compare all live interpretations before picking a tier and the earliest qualified witness. Lower score positions can win only through eligibility, tier or verified geometry. |
| `spatial.py` | Original CRS84 points, WGS84 geodesics, independent geographic controls, uncertainty, coincidence and target checks. `within` demonstrates a downstream hard-bound distance screen. Quantiles cannot substitute for bounds. |
| `stream.py` | Exhaust and validate the source stream, verify independent expectations, spool privately, index all coordinate memberships before decisions, emit ordered decisions and logical evidence views. |
| `publication.py` | Explicit nested Arrow schemas, logical and binary checks, immutable output, external digest and full independent input replay on reopen. |
| `fixtures.py`, `__main__.py` | Closed, invented authority and address inputs, demo and verification. |

[Output semantics](stage14/STAGE14_OUTPUT_CONTRACT.md) apply. Join decision to scope by full R and to assessment by R and K. The selected entity is the primary scope. Each additional retained key grants only that geographic resolution. No implied postal membership from locality, no point from a centroid, and no default exposure or raster claim. Every other original geometry stays available for audit. The read-only `Inventory.views()` generator reopens request lineage, candidate links, six comparisons, reference attempts, geometry and reuse membership from the same verified feed. `Inventory.resolve(ref)` checks the bound asset and typed key. Demo fixtures are regenerated from the bound revision, so raw candidates need no second published copy. For the B2 fixture, keep the complete upstream evidence available through terminal verification.

The small demo and test factory may precompute receipt expectations from an independent pass over fictional inputs. Consumption validates the entire stream against a prebound receipt, including the generator epilogue, before output. The private SQLite spool keeps the complete occurrence key and per-point membership on disk. Sorted indexed reductions avoid pair expansion across the population. Arrow batches and output shards are bounded. The working set includes a complete scored row, its local comparisons, a bounded shard and manifest metadata. Fixture feeds are deliberately small. Raw response bytes are stored once per semantic request. A bounded eight-entry cache avoids reprojecting repeated responses within an admission. Scored evidence stays occurrence-specific. Distinct placements of a single target are compared through indexed cursors with early exit. Worst-case comparisons are quadratic in the distinct positions of that one target. Test maximum row size, skew, spill/storage budget, manifest size, filesystem guarantees and throughput before production. No extrapolation to 141,048,582 rows follows.

## Prompt 23 integration

1. Reconcile the accepted upstream revision with [the pinned field map](stage14/UPSTREAM_COMPATIBILITY.md). Replace the producer at `boundary.b2_packets` with the reviewed row-first adapter. Preserve actual Stage 13 order, six comparison records, provenance, all NONE and role links, original rank and candidate bytes. A CSV or reduced evaluation hit cannot supply this contract.
2. Supply external population, input, scoring, window, projection, policy, selected-N and final closure receipts, and reopen their exact assets. Bind the entire source spine, including no-link rows. Recheck full R throughout upstream joins, especially where the baseline groups on the stable digest. Equal file content across names must survive. Check both directions of all joins and terminal validation. Integrate with the canonical source and receipt encodings before lifting the synthetic-only boundary.
3. Reconcile exact profile, extraction and echo rules, role mappings, independent geographic authority versions, lineage references, epochs and coverage. The pinned B2 bridge has no Stage 14 key or placement certificates. It receives none implicitly. Real authority remains disabled. The fictional schemes, address records, controls and thresholds never transfer.
4. Replay the integrated final-reader positives, conservative unknowns and corruption cases from the exact integration commit. Verify operational storage and approved geodesic environment separately. No production guard or publication gate changes here.

Scientific acceptance requires later authorized DEVELOPMENT labels and grouped, frozen evaluation under the [validation plan](stage14/STAGE14_VALIDATION_PLAN.md), including precision, coverage, resolution, positional error, abstention and subgroup bias. Scoring weights, jurisdiction capabilities, geographic tolerances, uncertainty calibration, downstream application gates and operational N remain open. HOLDOUT remains closed. Deployment, real inputs, release and execution each retain the existing authorizations.
