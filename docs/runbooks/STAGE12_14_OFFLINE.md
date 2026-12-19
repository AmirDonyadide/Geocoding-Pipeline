# Reopen Stage 12, score occurrences and publish Stage 14

**Archival B2 replay.** This guide depends on retained synthetic artifacts.
For a generated example with no private evidence package, use the
[main quickstart](../../README.md#offline-quickstart). The
[runbook index](README.md) compares the available routes.

This checkout command supports only two sealed, invented B2 publications and a
separate geographic control. It never submits a query. All outputs are
simulations with research export prohibited. [D094](../DECISIONS.md#d094--geocode-the-supplied-address)
applies throughout. The supplied company, address and association are given.
Only geographic evidence affects decisions.

## Run on the development Mac

This archival reproduction requires a full checkout with the original
producer revision and the two private synthetic publications. Set
`B2_EVIDENCE` to their common parent. For the self-contained candidate use
the [per-file quickstart](../../README.md#offline-quickstart). Use the existing
project Python 3.14.7 environment (DuckDB 1.5.5, PyArrow 25.0.0, pytest and the
project dependencies) and the existing offline pyproj 3.7.2 / PROJ 9.8.1
libraries. The last two search paths keep project packages first. Use a fresh
private output parent outside Git and all original evidence. Leave at least
8 GiB free, as for the original Stage 13 command.

```sh
umask 077
project="${V01_ENV:?export project environment}"
geo="${V01_GEO_ENV:?export geographic environment}"
base="${B2_EVIDENCE:?set the private synthetic evidence parent}"
out="$(mktemp -d "$base/combined.XXXXXXXX")"
run="$out/example"
offline_address_demo() {
  /usr/bin/sandbox-exec -p '(version 1) (allow default) (deny network*) (deny file-read* (subpath "/panfs") (subpath "/scratch") (subpath "/work/footprint"))' \
    /usr/bin/env -i HOME="$HOME" PATH="$project/bin:/usr/bin:/bin" TMPDIR="$out" \
    PROJ_NETWORK=OFF PROJ_DATA="$geo/share/proj" PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH="$project/lib/python3.14/site-packages:$geo/lib/python3.14/site-packages" \
    "$project/bin/python" -B "$@"
}
offline_address_demo scripts/stage12_14_offline.py demo --evidence "$base" --run-dir "$run"
```

Record the printed final `verified` digest separately. Set `pin` to that value.
Use the same checkout, runtime, original inputs and case selection.

```sh
offline_address_demo scripts/stage12_14_offline.py verify --evidence "$base" --run-dir "$run" --sha256 "$pin"
cat "$run/summary.txt"
```

The default is all three children. Add the same `--case direct`, `--case reuse`
or `--case controls` to both commands to isolate one. Controls need the checkout
and runtime only. The optional `--evidence` points to the common evidence
parent. Stage 12 checks its absolute recorded location. Relocating a copy
does not make it an admissible replacement.

## Inputs and checks

* Stage 12 opens the original immutable fixture, validates its inventory,
  policy, selected fictional depth, window, closure and raw responses.
  The original verifier runs from a private projection of local commit
  `de1f1cbfe276ed268be7bb689221647628f110de`, tree
  `c7dfadd802842166dd77747a1d81da12d0359f77`. Its source fingerprint covers
  all package Python files. Only the new matching package is resolved from
  this successor checkout. Git replacement objects and lazy fetches are disabled.
* Stage 13 drains the actual source-first scorer. The [occurrence contract](../stages/STAGE13_OCCURRENCE_HANDOFF_V1.md)
  inventory reader checks the external pin before and after the stream.
  Every canonical line is compared to the full typed replay, including both
  representations, all family decisions and NONE links, hypotheses, upstream
  channels, execution facts, feature locations, score order, ties, suppression,
  reference attempts and convergence. The complete semantic registry and
  map-back counts must also agree. The evaluator's files are hashed for
  membership only. No ranking or matching step consumes labels or study results.
  No row can be published before the final reader and lineage checks return.
* The [Stage 14 consumer](../stages/STAGE14_OFFLINE_IMPLEMENTATION.md)
  admits a checked batch, re-extracts candidates from raw response bytes,
  replays scores and builds the whole projection's reuse index. It checks
  alternative entities and placement evidence before selecting a witness.
  The two B2 feeds supply no Stage 14 certificates. For the separate controls,
  a fictional registry supplies explicit civic identities, parent scopes, an
  observation method and a survey point independent of the returned coordinate.
  Its entries bind through semantic ID and original ordinal to the execution,
  feature digest and occurrence. Registry records never enter B2.

| Child | Stage 12 checkpoint under stage12-local-19.5k3xsAiJ | Stage 13 manifest under stage13-offline-20.JVxZDtlH |
|---|---|---|
| direct | final6 · `5723e02b8a1c9e563267048086eddbaacfefc90c7752e517c62f12c572b59c9d` | scored6/artifact · `05c42b61fd5a743fd6c597cbc77ac9b57f1116a1f0a2f412a3f4efacc0a0a25a` |
| reuse | final100 · `f94bd11cdab740419c26c00acba85a15903c50c0115c782582e73e871e3ea786` | scored100/artifact · `6281a21bf6adcfec2a85eda7d91cd49ebc2f31133ef6b7709a94915d06f9fa07` |

The parent `receipt.json` binds the revision, producer, integration code,
child manifests, summaries and upstream pins. Each child has its own
registration, exclusive marker and [typed Parquet relations](../stages/stage14/STAGE14_OUTPUT_CONTRACT.md).
Use the manifest's file map. Join by filename, logical record number and
stable row ID, adding execution ID and original Pelias rank for candidates.
Keep projection identity in every join. The source provider ID is lineage.
`decision` has one record per source, `scope` contains retained claims, and
`assessment` preserves every mapped candidate with field evidence pointers.
For a B2 occurrence, call `stage13_handoff.read_occurrence` as shown in the
linked contract with the child's checkpoint, handoff pin and full row key.
Use the referenced raw frame from that original projection. Typed Stage 14
views and references resolve against the admitted feed during replay.

## Inspect the invented examples

After full verification this reads only the known control child.

```sh
offline_address_demo - "$run" <<'PY'
import json, sys
from pathlib import Path
import pyarrow.parquet as pq
root = Path(sys.argv[1]) / "controls"
for f in json.loads((root / "manifest.json").read_bytes())["files"]:
    if f["relation"] == "decision":
        for d in pq.read_table(root / f["path"]).to_pylist():
            print(d["source_file"], d["decision_status"], d["granularity"],
                  d["reasons"], d["manual_review"], d["point_usable"])
PY
```

* 01 and 02 identify the same observed address (`EXACT_ADDRESS`).
  The simulated survey permits their point. 03 retains exact identity
  without the positioning evidence needed for coordinates.
* 04 and interpolated 13 identify a numbered civic designation
  (`STREET_ADDRESS`). 05 resolves the street, 06 the postal area,
  07 the locality and 08 the administrative area. These are `STREET`,
  `POSTCODE`, `LOCALITY` and `ADMIN` respectively. No coarse point is usable.
* 09 has a country contradiction. Compare the two assessment rows of 10,
  whose competing live entities prevent a unique resolution. 14 lacks
  supported precision. Each is `UNRESOLVED`. 11 has no query and 12 is an
  empty success. The B2 zero-result request can coexist with other candidates.
* 15 and 02 have identical source bytes under different names. Both survive.
  B2 itself still requires unique stable IDs. The duplicate test belongs to
  the separate typed control domain.

## Recovery and limits

Keep interrupted or failed outputs. A provisional digest alone cannot establish
completion. If the root seal exists and a digest was independently captured,
use full verify. If it fails, preserve that failure. For a missing seal or
changed payload, recover only from verified originals and a fresh destination,
for example `offline_address_demo scripts/stage12_14_offline.py demo --run-dir "$out/replacement"`.
An interrupted verifier can be repeated against an unchanged complete run.
No new retrieval is involved. Resolve missing or corrupted originals from
the trusted store before retrying. Never rebuild a seal around changed content.

The bounded replay retains row commitments, the small source and assessment
key sets and eight requests in memory, with private row and SQLite spill. The
original 4,096 map-row limit remains. Verify skew, disk budget, high fanout
and positional comparisons at scale before real use. The two populations
differ and cannot measure the effect of N. Real work still needs authorized
execution, a frozen depth and complete projection, jurisdiction and vintage
evidence, trustworthy address and geometry controls and independently grouped
evaluation. No real-data reader or research release is enabled.
