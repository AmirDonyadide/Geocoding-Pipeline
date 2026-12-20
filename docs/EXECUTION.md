# Execution guide

For the [local example](../README.md#offline-quickstart), go straight to
the [tested runtime](#offline-runtime-profile-v1). For a controlled job,
read the [execution policy](EXECUTION_POLICY.md) and select the applicable
[runbook](runbooks/README.md) before following submission steps.

## Environment split

| Environment | Intended work |
|---|---|
| Mac/local | Code, documentation, Git, synthetic/unit tests, small diagnostics and authorized small DEVELOPMENT review |
| Goethe compute node | Protected/heavy DEVELOPMENT work and heavy production processing through SLURM |
| Goethe login node | Git, light shell inspection, file transfer, submission and scheduler/accounting commands |

When classification is uncertain, use Goethe-NHR. Scientific approval never
waives the [execution policy](EXECUTION_POLICY.md).

## Required execution markers

Protected/heavy entry points call
`safe_geocoding_pipeline.execution_policy.require_goethe_nhr_slurm` before
input access. Both markers are required:

```text
SAFE_EXECUTION_SITE=goethe-nhr
SLURM_JOB_ID=<non-empty scheduler job identity>
```

A missing/wrong marker raises `HEAVY_PROCESS_CLUSTER_REQUIRED`. Do not forge a
job ID for local execution. Synthetic tests use explicit non-production paths.

## Exact Git SHA binding

Before an authorized submission:

1. Fetch `origin`, inspect status/divergence and verify the reviewed SHA is pushed.
2. Select a clean worktree at that exact commit; use a detached checkout where
   the launcher requires one.
3. Record the full SHA and exact input/runtime/output bindings in the
   stage-specific submission environment.
4. Create the owner-only SLURM log directory before submission.
5. Run `sbatch` once without `--wait` for the reviewed job. Follow the
   [receipt, stop and resume rules](DEVELOPMENT_WORKFLOW.md#goethe-nhr-batch-jobs).

The job checks its SHA before protected input access and never pulls code.
Dirty, diverged or audit worktrees must not be reset, cleaned or repurposed.
A pending job is not grounds for a duplicate; follow the recorded stop rule.
See the [launcher index](../cluster/goethe_nhr/README.md) and the relevant
[stage record](stages/README.md), not a generic batch loop.

## Controlled storage

The deployment root is
`/work/footprint/donyadidegan/safe_geocoding_pipeline`, with controlled data
under `derived/controlled/`, execution reports under `reports/generated/`
and logs under `logs/slurm/`. These deployment paths are intentional bindings,
not portable configuration. Accepted later stages canonicalize the configured
`/work` anchor to its `/panfs/vdura1` mount spelling while rejecting disallowed
links below it.

Directories are `0700`; controlled files are `0600`. Use new immutable run
directories. Do not use `/scratch`, modify `/work/footprint/public` or modify
shared Conda base. Keep code and documentation in Git-backed storage; `/work`
is not backed up.

## Immutable runs and atomic publication

Publication is stage-specific. Earlier stages, including accepted Stage 8,
validate private temporary state and publish by their reviewed rename protocol.
Stage 9 uses permanent reservation, immutable validated artifacts, registration,
an atomic exclusive `_COMMITTED` seal and full reopen validation. Stage 10 reuses
those primitives through its own adapter after checking the accepted topology.

Directory or `_SUCCESS.json` existence alone cannot establish Stage 9/10 success.
Preserve failed/incomplete runs and uncertain commit outcomes. Never take over
an incomplete reservation, delete it for a retry or silently overwrite output.
Resume/adoption is permitted only by the exact stage contract. See
[publication policy](EXECUTION_POLICY.md#storage-and-publication-contract).

## Runtime and dependencies

Package development declares Python >=3.11, with DuckDB 1.5.5, ftfy 6.3.1 and
PyArrow 25.0.0 pinned in [pyproject.toml](../pyproject.toml). Accepted Stage 3–9
execution uses exact Python 3.14.3 / Unicode 16.0.0 plus each stage's frozen
dependencies. A newer Python does not satisfy an exact-runtime guard.

Stage 3–7 bootstrap scripts create isolated virtual environments from the
required interpreter. Run them on compute nodes under the reviewed launcher;
they are not a Conda setup recipe. Stage 7 also requires its pinned
libpostal/pypostal bundle. Stage 10's Q6 requires the locked ICU4C 77.1 /
Unicode 16.0.0 / CLDR 47 build; system ICU and a Mac build cannot substitute
for the verified Goethe runtime. See the
[runtime record](stages/STAGE10_IMPLEMENTATION.md#exact-goethe-runtime-established--2026-09-15).

### Offline runtime profile v1

The [primary example](../README.md#offline-quickstart) runs from a local
Git files-backend checkout, including the versioned contracts. This table
specifies the existing tested environment separately from base package
metadata. The setup below covers local Mac examples and tests. Record
the actual test results from each checkout separately. Linux deployment
remains unqualified.

| Component | Role and version |
|---|---|
| macOS ARM64, Bash, `/usr/bin/sandbox-exec` | Required for this wrapper. It denies network, removes inherited service settings and selects explicit paths with Python `-B -P -S`. Without that facility stop. The Linux template remains inactive. |
| `V01_ENV` | Absolute project environment with `bin/python` (CPython 3.14.7 tested) and `lib/python3.14/site-packages`. Use the three base pins above and their existing native dependencies. Keep Python's SQLite, file locks and filesystem sync support. Package version remains 0.2.0. |
| `V01_GEO_ENV` | Absolute environment with the same Python ABI and architecture, pyproj 3.7.2, native PROJ 9.8.1 and readable `share/proj/proj.db`. The wrapper sets `PROJ_DATA` and `PROJ_NETWORK=OFF`. The runtime binding needs pyproj even on scripted input. Base dependencies alone do not supply this profile. |
| Optional parser | Only `--suggestions --local-parser` on small generated mixed or diverse inputs needs the [tested Mac binding and models](runbooks/PER_FILE_DELIVERY.md#partitioned-quickstart-and-experimental-suggestions). No native parser is needed for scripted suggestions. This does not qualify the Stage 7 Linux bundle. |
| Optional development tools | The `dev` extra pins pytest 8.4.2, Ruff 0.15.14 and mypy 1.20.2. The separate geographic fixture walkthrough also uses pytest. |

Export both directory variables before running the README commands. If one
compatible environment contains everything, both can point to it. Do not
use colons in either path or the checkout path. The project packages take
precedence. Use a physical private directory outside the repository and keep
more than 31 GiB free. The example uses temporary storage. Retain the entire
run in its original location for continued verification. The wrapper checks
paths and the application verifies its runtime binding. Neither grants real
access.

### Building the environments on a Mac

These commands reproduce the tested profile on Apple Silicon from the
checkout root. Use paths without colons. The project environment is the
Git-ignored `.venv` in the checkout, because some Stage 12 tests start
`.venv/bin/python` directly. It uses Homebrew Python 3.14, installs the
project in editable mode with the exact pins of
[pyproject.toml](../pyproject.toml) and gives the package its version
metadata. Keep the geographic environment outside the checkout. It must come
from conda-forge, because Stage 14 accepts only pyproj 3.7.2 built with
PROJ 9.8.1 and a pip wheel bundles a different PROJ build.

```sh
export V01_ENV="$PWD/.venv"
export V01_GEO_ENV="$HOME/envs/safe-geocoding-geo"
python3.14 -m venv "$V01_ENV"
"$V01_ENV/bin/python" -m pip install -e ".[dev]"
conda create -y -p "$V01_GEO_ENV" --override-channels -c conda-forge \
  python=3.14 pyproj=3.7.2 proj=9.8.1
```

### Running the tests

From the checkout root, with both variables exported, run each test file in
its own process. Some frozen Stage 12 guards act on the whole process. One
checks the peak resident memory, which never falls. Another installs a
Python audit hook that cannot be removed. A single pytest process over the
whole suite can therefore fail later tests that pass independently.

```sh
(
  umask 077
  export PROJ_NETWORK=OFF PROJ_DATA="$V01_GEO_ENV/share/proj"
  export PYTHONPATH="src:scripts:tests:$V01_ENV/lib/python3.14/site-packages:$V01_GEO_ENV/lib/python3.14/site-packages"
  failed=0
  for f in tests/test_*.py; do
    "$V01_ENV/bin/python" -m pytest -q -rs -p no:cacheprovider "$f" || {
      printf 'FAILED FILE %s\n' "$f"
      failed=1
    }
  done
  unset PYTHONPATH
  "$V01_ENV/bin/python" -m ruff check src tests scripts || failed=1
  "$V01_ENV/bin/python" -m mypy || failed=1
  exit "$failed"
)
```

The block returns nonzero if any test file or static check fails. Review
each skip reason separately. Historical source comparisons need their exact
private original, and abrupt process termination needs an external driver
to verify reopening. Count only checks actually performed. A missing
fixture or a conditional skip gives no evidence that the case passed.

## Local-safe validation

The historical Stage 10 inventory differs for `s10_query_input.py` and
`tests/test_stage10_context_pipeline.py`. The additions-only Stage 12 check
also reports `S12_ACCEPTED_HISTORY_CHANGED` on later work. Use the
[original baseline](https://github.com/AmirDonyadide/Geocoding-Pipeline/commit/7543b8bac4f2953aab311fb58f73dbcb62ba401b)
when reproducing those historical checks. Preserve frozen inventories.

For the supported synthetic scope use the [README](../README.md#offline-quickstart)
and the [inactive trial checks](../cluster/goethe_nhr/README.md#offline-candidate-trial).
Run `python3 scripts/validate_stage_reports.py` in the checkout to validate
the committed summaries and links. The broader suite includes tests needing
the historical production transfer payload, exact Python or the ICU build.
Do not obtain protected inputs or weaken guards to run those on a laptop.

Run `python3 -m mypy` at the repository root for strict type checking of
`src`, `scripts`, `tests`, `cluster` and `review`. For an independent check
without cached results, run `python3 -m mypy --strict --no-incremental .`.
The import roots in `pyproject.toml` let the standalone review packages keep
their original module names. Git-ignored local evidence can contain copies
of dependencies and is outside the source inventory.

Run `python3 -m ruff check src tests scripts` for the whole tree. Run
`python3 -m ruff format --check` only on the files you change. About 340
older files predate the formatter, and reformatting them would change the
source hashes that frozen records bind. The
[Stage 10 validation record](stages/STAGE10_IMPLEMENTATION.md#validation-evidence-and-execution-boundary)
describes the checks at its original revision. Type annotations change
source hashes. Use the recorded revisions to reproduce frozen inventories
and review new source identities separately before operational use.

## Current production boundary

Production Stages 0–1 are accepted for `production_population_1411_v1`;
production Stage 2 onward has not started. DEVELOPMENT launchers bind specific
accepted artifacts and may include review/equivalence work. They are not
general production wrappers. [Current progress](DEVELOPMENT_PROGRESS.md)
records the DEVELOPMENT checkpoint; this guide grants no execution authority.
