# Package 4 · Mac operator rehearsal

**Use this before requesting server time.** One local command checks whether
invented requests survive capture, scoring, matching, per-file publication and
a fresh read. It also checks two different interruptions. It accepts no data
path or live-service options. There is no cluster action in this procedure.

## Run from a clean checkout

Use the [Mac environment](../EXECUTION.md#offline-runtime-profile-v1).
Set `V01_GEO_ENV` to the installed environment that supplies pyproj and
`share/proj/proj.db`. The two Python environments must use the same ABI.
Use a private, local temporary directory outside the repository. Keep at least
31 GiB free throughout. The per-file checks stop at 4 GiB process RSS or
9 GiB run usage at their measurement boundaries.

```bash
set -eu
umask 077
test -z "$(git status --porcelain)"
git rev-parse HEAD
export V01_ENV="$PWD/.venv"
export V01_GEO_ENV="$HOME/anaconda3/envs/safe-geocoding"
export TMPDIR="$(mktemp -d /private/tmp/safe-operator.XXXXXXXX)"
bash scripts/per_file_offline.sh rehearse-operator
```

The wrapper denies network access, clears service settings and runs nine phases
in fresh processes. It adds the checkout's scripts and repository root to the
import path for this command only. The first output line is the private result
directory. Save the last line's SHA-256 separately. A successful exit requires
all three publications to reopen **and** the uncertain case to stay incomplete.
Keep the directory private and in place. Each run has fresh identities and paths.

## Check the receipts and recover safely

Use `out` for the printed directory and `pin` for the independently retained
summary digest. From the same checkout and environments, check the summary
before using its manifest pins. This example reopens the largest case.

```bash
: "${out:?set the printed directory}" "${pin:?set the retained summary hash}"
test "$(shasum -a 256 "$out/summary.json" | cut -d' ' -f1)" = "$pin"
manifest=$("$V01_ENV/bin/python" -I -S -B -c \
  'import json,sys; print(json.load(open(sys.argv[1]))["phases"]["diverse/verify"]["manifest_sha256"])' \
  "$out/summary.json")
bash scripts/per_file_offline.sh verify --run-dir "$out/diverse/run" --sha256 "$manifest"
```

| Case | Expected receipts under the case directory | Decision |
|---|---|---|
| `mixed` | `interrupt.json` after file 3, `resume.json`, `verify.json` | The first attempt has no seal. Reuse six completed chunks with the same dispatch ledger and zero additional attempts. |
| `uncertain` | `interrupt.json` at simulated dispatch 129, `refuse.json` | Require `UNSETTLED_PARTITION_NO_REDISPATCH`, unchanged ledger and no seal. Preserve the incomplete attempt. Never retry an uncertain service request. |
| `equivalence`, `diverse` | `produce.json`, `verify.json` | Require the saved manifest pin, `run/_COMMITTED`, full replay and independently reconstructed counts. |

Each phase receipt records its code and runtime bindings. The summary adds
receipt hashes and resource observations. For an independent check compare
each receipt's SHA-256 to `phases["<case>/<phase>"].receipt_sha256`.
Use the sealed output only when its manifest matches the retained pin. If
verification alone failed, verify again against that pin. If the binding
changed, a receipt is missing, or a run is corrupt, preserve it and diagnose
the boundary. The rehearsal always starts a new synthetic directory. For
individual offline checkpoints see [per-file recovery](PER_FILE_DELIVERY.md).
An interrupted real job requires separate reconciliation and authority.

## Results from the reviewed checkout

20 December 2026 · `c610009c22e27ea71dfe03b52871276516ed5417` · macOS 27.3 arm64.
Python 3.14.7, PyArrow 25.0.0, DuckDB 1.5.5, ftfy 6.3.1, SQLite 3.53.4,
pyproj 3.7.2 and PROJ 9.8.1. The summary records all five operator file
digests and the per-file software and runtime digests.

| Identity | SHA-256 |
|---|---|
| Installed PROJ database | `f6b20e9033aec8d4b926947e78f49e17a2fc1e2cf776f97c8861adb88bd8c8bc` |
| Pipeline Python source inventory | `5354d0796bb78e44f9c8655219c4911786be5a24859b1b22d1259195b7306078` |
| Private rehearsal summary | `ce75e11452c24e856d00c0c316e1ad9b21c379dd69324f80c48cf2364c7108a7` |

Each case has four invented files. Within a case the pipeline establishes a
global request registry before file delivery. Verification reconstructs the
source occurrences, representation links, execution IDs, ranks and coordinates
from originals and compares them with every file's scores and decisions.

| Case | Rows | Request links | Unique requests / executions | Shared across files | Ranked features | Row–candidate links | No query | Empty rows |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Mixed | 600 | 604 | 283 | 149 | 564 | 1,192 | 4 | 4 |
| Heavy reuse | 2,080 | 2,600 | 32 | 16 | 62 | 4,160 | 260 | 260 |
| Diverse | 10,000 | 10,001 | 9,999 | 0 | 19,996 | 19,998 | 1 | 1 |

The first two cases each retained a byte-identical file under its own name.
In the diverse case 19,996 ranked features used 194 distinct coordinate pairs.
Every occurrence and rank survived. Each case had one distinct empty request.
All rows with candidates abstained under the synthetic evidence rules.
Experimental suggestions confer no research-point eligibility. These counts
measure preservation and recovery. Accuracy requires independent reference data.
A second review recomputed the counts from Parquet with DuckDB and checked all
nine receipts, three seals and 1,060 output-part hashes.

| Phase | Seconds | Worker peak RSS (MiB) | Sampled temporary files (MiB) | Sampled case total (MiB) |
|---|---:|---:|---:|---:|
| Mixed stop | 1.274 | 187.6 | 3.4 | 5.0 |
| Mixed resume | 1.940 | 187.4 | 3.4 | 6.8 |
| Mixed verify | 1.610 | 188.3 | 3.4 | 6.8 |
| Uncertain stop | 0.982 | 170.3 | 0 observed | 0.7 |
| Uncertain refusal | 0.610 | 131.0 | 0 observed | 0.7 |
| Heavy reuse publish | 3.013 | 186.6 | 2.8 | 7.6 |
| Heavy reuse verify | 2.218 | 188.6 | 2.8 | 7.6 |
| Diverse publish | 29.705 | 226.6 | 112.8 | 164.5 |
| Diverse verify | 16.013 | 305.4 | 112.8 | 164.5 |

Wall times include process startup. RSS covers the individual worker through
its measurement point. The parent samples visible allocated blocks around
200 ms apart plus traversal time. Temporary files under the worker's
`TMPDIR` are included in the case total. Unlinked files and brief peaks may
be missed. The largest case retained 51.7 MiB after verification.
Use dedicated Linux measurements for capacity, deadlines and service rates.

## Rehearse command generation without submission

```bash
export PROJ_DATA="$V01_GEO_ENV/share/proj" PROJ_NETWORK=OFF
export PYTHONPATH="$PWD/src:$PWD/scripts:$PWD/tests:$V01_ENV/lib/python3.14/site-packages:$V01_GEO_ENV/lib/python3.14/site-packages"
bash -n cluster/goethe_nhr/per_file_trial.sbatch.in
"$V01_ENV/bin/python" -I -S -B cluster/goethe_nhr/per_file_trial.py --check-plan
"$V01_ENV/bin/python" -B -m pytest -q -p no:cacheprovider \
  tests/test_operator_rehearsal.py tests/test_operational_reconciliation.py \
  tests/test_operational_large_fields.py tests/test_per_file_trial.py \
  tests/test_stage12b_operate.py
```

The portability plan must report `active=false`. The tests exercise generated
arguments through the Stage 12 parser with invented bindings and stop before
scientific reads. The [operator templates](STAGE12B_OPERATOR.md) produce
334 steps with N undecided. Using fictional depth decisions for the two
other layouts gives 338 steps for reuse and 608 for direct retrieval.
Missing grants keep all commands withheld. No real C, T or N is selected.
The large-field checks preserve a 393,225-byte metadata value and compare
scores and decisions against a metadata-only change. The per-file route rejects
decoded records above 8 MiB before capture. The separate Stage 1 snapshot
singleton allowance does not apply here.

## What still needs the site

1. Verify account, storage and TEMP capacity, throughput, approved runtime,
   release channel, isolation, clocks, monitor and evidence custody. Register
   the accepted 12A original read-only with its owner and reopening evidence.
   Budget nine full hash reads (436,166,443,008 bytes) plus validation and
   closure under the [registered plan](STAGE12B_REGISTERED_PLAN_V1.md).
2. Obtain current grants and verify [B and POST_B](../stages/STAGE12B_NATIVE_BOUNDARY.md)
   separately. Retain the original job receipt, terminal accounting, sampling
   evidence, archive, mirror and independent reopening. The 9,999-request
   file demonstration cannot establish either diagnostic or public capability.
3. Qualify public capability, obtain transfer and logging permissions, freeze
   the service profile, C and T, and authorize the exact DEVELOPMENT workload.
   Reconcile the calibration, repeat and tail receipts. Select N from evidence.
   Reuse at N=C only if allowed, otherwise retrieve directly at N. Reopen
   the sealed final projection and reconcile all rows and request links.
4. Apply the [joint evaluation protocol](../stages/STAGE13_14_EVALUATION_PROTOCOL.md)
   after approval using independent labels and qualified geographic controls.
   Scientific acceptance and colleague release remain separate decisions.

For any future authorized submission follow the
[batch procedure](../DEVELOPMENT_WORKFLOW.md#goethe-nhr-batch-jobs).
Keep the accepted catalogue, historical evidence and HOLDOUT intact.
