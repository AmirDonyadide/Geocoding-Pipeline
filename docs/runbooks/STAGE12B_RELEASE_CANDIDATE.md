# Stage 12B release candidate

**20 December 2026 · [Readiness step 2.1](PRODUCTION_READINESS_CHECKLIST.md) · Site verification pending**

GitHub already contained the candidate and two later documentation
commits at fetch time. No push was made in this review. Pin [`1596686`](https://github.com/AmirDonyadide/Geocoding-Pipeline/commit/1596686944fd7ac77106422346d9fae8aa8870f9)
for source review. No Goethe release, catalogue registration, job or
service request was issued during this check.

## Verified source

| Item | Observed value |
|---|---|
| Candidate commit | `1596686944fd7ac77106422346d9fae8aa8870f9` |
| Git tree | `1a9048f16fe23c044fdd0d7873be4bcf8d62d17a` |
| Parent | `9b0299bc99cc4e31996e0d76884f616a5a3d6148` |
| GitHub main at verification | `b6feba31aa41abec713160c48f373b65673d3383` |
| Native inventory SHA-256 | `c7f272d80bad4305653f48cbdc55230a3df1e228d236a1949cf79c8f5e772426` |
| B launcher SHA-256 | `c815c033bd3a84b11a5101a52e88413a9239e97161ea50074ff7998e257d98dd` |
| POST_B launcher SHA-256 | `f89e40cbe353c75db8f401e3f83b234ebb82c87aaa7c3f1d378a5fc9e205308a` |

GitHub and a fresh Git fetch agreed on ancestry. The [single candidate commit](https://github.com/AmirDonyadide/Geocoding-Pipeline/compare/9b0299bc99cc4e31996e0d76884f616a5a3d6148...1596686944fd7ac77106422346d9fae8aa8870f9)
changed four runtime modules, one benchmark and four test files.
The [two subsequent commits](https://github.com/AmirDonyadide/Geocoding-Pipeline/compare/1596686944fd7ac77106422346d9fae8aa8870f9...b6feba31aa41abec713160c48f373b65673d3383)
changed three Markdown files. Neither belongs to the candidate.

The isolated Git export matched all 1,287 tracked files by name, blob
identity and executable bit. The [native inventory check](../../scripts/stage12_ra_g1_native.py)
covered 634 files and 12,005,162 bytes. It selected 297 source files,
18 scripts, 315 documentation and scientific assets, three cluster files
and `pyproject.toml`. Of the nine changed files, only the four runtime modules entered
that inventory. Both [B](../../cluster/goethe_nhr/stage12_ra_g1_bounded.sbatch)
and [POST_B](../../cluster/goethe_nhr/stage12_ra_g1_direct_export.sbatch)
passed `bash -n` and matched their Git bytes. The historical
[resource proof](../../scripts/stage12_ra_g1_resource_proof.py) names a
different inventory. Its arithmetic cannot qualify this revision.

The local environment was Darwin arm64, Python 3.14.7. All six
[dependency pins](../../pyproject.toml) matched. The native environment
and storage performance remain unverified.

## Local rehearsal

The first isolated run passed 335 of 375 tests. Four subprocess tests
expected `.venv/bin/python` inside the export. Linking the existing
environment into the temporary checkout fixed those four. The other
36 failures were in catalogue and planning tests. In a separate trace,
the first observation arrived after 5.91 s, exceeding the 1 s maximum.
The worker stopped before hashing the synthetic catalogue.

On this Mac the [synthetic clock](../../tests/test_stage12_public_sampling_integration.py)
spent most of one profiled backend read formatting UTC timestamps for
deadline checks. Setting `TZ=UTC0` helped the parent only. The worker
deliberately starts with a clean environment. A local test change uses
`datetime.isoformat` with six fractional digits and a trailing `Z`.
The original and revised test clocks produced identical strings for
10,000 elapsed times. One local comparison took 522 ms and 11 ms,
respectively. This measures formatting only.

**All 382 tests passed in 631.32 s** with the environment link and
local test clock. This includes the original 375 checks and seven
timestamp cases. A separate trace of the two-reader catalogue test
measured START delays of 4.4 ms and 655.1 ms, both within 1 s.
Eleven additional sampling tests passed. The external crash-controller
case skipped as expected when invoked alone. Its earlier evidence is
recorded in the [recovery review](../../reports/STAGE12B_HISTORY_AND_STORAGE.md#recovery-and-independent-review).

The 382 passes apply to this local rehearsal. The clock change is outside
the pinned revision and the native inventory. The worker environment,
deadline checks, 4 KiB reads and
[monitor limits](../../src/safe_geocoding_pipeline/preprocessing/stages/s12_ra_g1_monitor.py)
are unchanged. Verify the nine inventory evaluations before the first
observation on the target build under the
[separate qualification plan](STAGE12B_VERIFY_CATALOG_V1.md#unissued-no-service-qualification-plan).
Local timing cannot establish site performance.

## Additional offline qualification checks

On 20 December, 404 tests passed and one skipped in 19.26 s on a clean
export of `1596686` with the project environment linked. This separate
run used the original test clock. It covered capacity observations,
allocation, worker setup, terminal evidence, recovery and command planning.
The historical source-read test requires an explicitly bound original
894-file package. That fixture was unavailable. The 634-file candidate
cannot replace it.

Independent checks of the files at the GitHub revision and the local
[native package](../../scripts/stage12_ra_g1_native.py) agreed on these
SHA-256 values. The [enrollment code](../../scripts/stage12_ra_g1_enrollment.py)
still requires an independently issued release and fresh site evidence.

| Input | SHA-256 |
|---|---|
| 14 diagnostic files, 668,796 bytes | `596f045fded86fc0e2b5c21f0f8e65fe6756249e7c6559968d6f12c323d39e70` |
| Seven recovery files, 398,241 bytes | `cb6bc7375ac0e71d2dd8d0bfa86438ff0e0783489683649aabec62ca62285713` |
| Queue policy | `7ba14bfad687adf626713146e5e1fdb12701b3885edeaa31d008b35419b1b284` |
| Unissued queue terms | `7cbea164d3a66193397586620d484046d7595e78daaab11706a0f323947d26c5` |
| Sampling policy | `fc32d74996f7f5b2c5f849d50c9d9af3a38497c901442e15b33dd5fc99c4acf5` |
| Synthetic workload, 106 expected attempts, 107 maximum, zero service calls | `f93ac591cc3d5b51584e48eec2615d5c178a1c94632e47a15b6afa20ebf6e8fb` |

Each launcher requests one task on one node with two CPUs and no requeue.
B requests 6 GiB and 8,400 scheduler seconds. POST_B requests 4 GiB and
1,800 scheduler seconds. These limits give a combined ceiling of 5 h 40 min
of CPU allocation at the requested two CPUs. Queue delay, controller
activity, copying and independent inspection are separate. No site time
or cost was measured.

The B capacity check for a 240 MiB write and 1,544 creations requires
at least 1,593,835,520 available bytes and 5,640 available inodes at that
check. This includes the [shared margin](../../src/safe_geocoding_pipeline/preprocessing/stages/s12_ra_g1_assurance.py).
The snapshot cannot establish a reservation or sufficient space for an
entire run. Recheck before subsequent writes.

To reproduce this separate run, use the `pinned` checkout below and
replace its pytest invocation with the following command.

```bash
  "$python" -B -m pytest -q -p no:cacheprovider --tb=short -rfEs --durations=4 \
    tests/test_stage12_native_enforcement_observer.py \
    tests/test_stage12_native_post_costs.py \
    tests/test_stage12_ra_g1_native_costs.py \
    tests/test_stage12_ra_g1_reopen_cost.py \
    tests/test_stage12_ra_g1_native_root_sessions.py \
    tests/test_stage12_ra_g1_allocation.py \
    tests/test_stage12_ra_g1_allocation_controller.py \
    tests/test_stage12_ra_g1_environment_launch.py \
    tests/test_stage12_ra_g1_diagnostic_source_reads.py \
    tests/test_stage12_ra_g1_terminal_verify.py \
    tests/test_stage12_ra_g1_terminal_parent.py \
    tests/test_stage12_ra_g1_terminal_transport.py \
    tests/test_stage12_ra_g1_terminal_collect.py \
    tests/test_stage12_collection_first_windows.py \
    tests/test_stage12_direct_recovery.py \
    tests/test_stage12b_operate.py
```

## Evidence still required

| Responsible role | Open check |
|---|---|
| Site operator | Establish current access, permitted storage, remaining bytes and file quota, allocation limits, exact runtime and executable identities, and clock mapping with uncertainty and expiry. |
| Independent release authority | Check the exact source, compatibility, resource selection and custody. Confirm the site permits the proposed isolation model. Establish publisher ownership, freshness and withdrawal on the approved channel. The candidate uses the default channel. A source change requires a new revision and inventory. |
| Controlled-storage operator and registrar | Under a current metadata grant, observe the published 12A file read-only. Recheck its filesystem identity and private ancestry, confirm no SQLite sidecars and bind the published original and immutable-input registration. Keep paths and filesystem observations on site. |
| Independent issuer and reviewer | Bind the release and consumer permissions to current evidence, exact scope and budgets. Separately review and authorize the synthetic B and POST_B path before any submission. Neither job needs the protected catalogue. |

The [accepted 12A publication](../../reports/README.md#engineering-checkpoints)
from job 1830962 covers 35,000 DEVELOPMENT sources and 105,805 planned
requests. The [planning code](../../src/safe_geocoding_pipeline/preprocessing/stages/s12b_native_plan.py)
and [registration record](STAGE12B_OFFLINE_CATALOGUE_READINESS.md#records-for-the-first-controlled-verification)
agree on the following values. They identify the expected original. The
local checks did not open or register it.

| Binding | Expected value |
|---|---|
| Owner decision | `61472f4bb860e2956e69a4b468e61e4b5ae887e33625b46d17748b639ca07eb3` |
| Completion | `2cb6c1a2302a6598b8f0f8f1ee753fd0e10b2f72881e983b135cf43c7971a910` |
| Catalogue bytes | 48,462,938,112 |
| Catalogue SHA-256 | `e582693e78bca02df5091d1bbf7ec3e8abcf6db7c2c4247ad099ae17567bca11` |

Use the [native release boundary](../stages/STAGE12B_NATIVE_BOUNDARY.md)
and [registration procedure](STAGE12A_HANDOFF_SUCCESSOR.md) for the
separate decisions. The [registered planner](STAGE12B_REGISTERED_PLAN_V1.md#current-offline-planning)
requires a fresh full hash when enforced immutability cannot be proved.
A successful synthetic rehearsal grants no input, compute, transfer,
logging, dispatch or release permission.

## Repeat the local checks

Use the project environment and a private temporary directory with
network disabled for the tests. The default below runs the pinned tests
with the environment link. Set `variant=local-clock` to reproduce the
passing run with the single local test change and seven extra clock checks.
The digest check prevents substituting another file. Only the Git export
supplies the native inventory.

```bash
(
  set -euo pipefail
  umask 077
  export LC_ALL=en_US.UTF-8
  variant=pinned
  revision=1596686944fd7ac77106422346d9fae8aa8870f9
  test "$(git rev-parse "$revision^{tree}")" = 1a9048f16fe23c044fdd0d7873be4bcf8d62d17a
  python="$PWD/.venv/bin/python"
  review="$(mktemp -d "${TMPDIR:-/tmp}/s12-review.XXXXXXXX")"
  trap 'rm -rf -- "$review"' EXIT
  mkdir "$review/checkout" "$review/private"
  git archive --format=tar "$revision" | tar -xf - -C "$review/checkout"
  ln -s "$PWD/.venv" "$review/checkout/.venv"
  set --
  case "$variant" in
    pinned) ;;
    local-clock)
      clock=tests/test_stage12_public_sampling_integration.py
      cp "$clock" "$review/checkout/$clock"
      expected=23193ad73c263e091db1d57259344aa8da65422f6048ba2ff23077bf87579deb
      test "$(shasum -a 256 "$review/checkout/$clock" | cut -d' ' -f1)" = "$expected"
      set -- "$clock::test_real_clock_utc"
      ;;
    *) exit 2 ;;
  esac
  cd "$review/checkout"
  export TMPDIR="$review/private" PYTEST_DISABLE_PLUGIN_AUTOLOAD=1
  export PYTHONPATH="$PWD/scripts:$PWD/tests:$PWD/src"
  bash -n cluster/goethe_nhr/stage12_ra_g1_bounded.sbatch
  bash -n cluster/goethe_nhr/stage12_ra_g1_direct_export.sbatch
  "$python" -B -m pytest -q -p no:cacheprovider --tb=short -rfEs --durations=4 \
    tests/test_stage12_ra_g1_native.py \
    tests/test_stage12_ra_g1_batch.py \
    tests/test_stage12_bounded_inspection.py \
    tests/test_stage12_aggregate_inspection.py \
    tests/test_stage12_bounded_native.py \
    tests/test_stage12_native_enrollment.py \
    tests/test_stage12_native_spool.py \
    tests/test_stage12_ra_g1_resource_proof.py \
    tests/test_stage12_ra_g1_selected_pair_readiness.py \
    tests/test_stage12_ra_g1_production_binding.py \
    tests/test_stage12b_catalog_readiness.py \
    tests/test_stage12b_verify_catalog.py \
    tests/test_stage12b_integrated_plan.py \
    tests/test_stage12b_registered_branches.py \
    tests/test_stage12b_native_plan.py "$@"
)
```

To print the candidate inventory separately, run the same pytest command
in the isolated checkout with `-s` and only
`tests/test_stage12_ra_g1_native.py::test_new_source_compiles_with_reviewed_controls`.
Keep the temporary tree separate from operational records. The test
fixtures contain invented actors and cannot serve as authority records.
