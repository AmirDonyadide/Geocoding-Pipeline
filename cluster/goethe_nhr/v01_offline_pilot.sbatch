#!/usr/bin/env bash
#SBATCH --job-name=safe-v01-offline
#SBATCH --partition=sgeneral1
#SBATCH --account=footprint
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=2
#SBATCH --mem=8G
#SBATCH --time=02:00:00
#SBATCH --no-requeue
#SBATCH --output=/work/footprint/donyadidegan/safe_geocoding_pipeline/logs/slurm/%x_%j.out
#SBATCH --error=/work/footprint/donyadidegan/safe_geocoding_pipeline/logs/slurm/%x_%j.err

set -euo pipefail
umask 077
ulimit -c 0
: "${SLURM_JOB_ID:?scheduled execution required}"
[[ "${SLURM_RESTART_COUNT:-0}" == 0 ]]
[[ "$#" == 3 || "$#" == 4 ]]
readonly checkout="$1" campaign="$2" commit="$3"
pilot_args=()
if [[ "$#" == 4 ]]; then
    [[ "$4" == --approved-148582-pair ]]
    pilot_args+=("$4")
fi
readonly project=/panfs/vdura1/footprint/donyadidegan/safe_geocoding_pipeline
readonly stage1_root="${project}/staging/controlled/phase02_v1/runs/phase02_20260826T174646Z_396e7af7"
readonly pinned="${project}/runtimes/stage06/stage06_development_20260828T223804Z_f39047cc825d/venv"
readonly test_library="${project}/.venv-goethe-nhr/lib/python3.14/site-packages"
readonly python="${pinned}/bin/python"
[[ "${commit}" =~ ^[a-f0-9]{40}$ ]]
[[ "$(realpath -e -- "${checkout}")" == "${checkout}" ]]
[[ "$(dirname -- "${checkout}")" == "${project}/integration" ]]
[[ "$(realpath -e -- "${campaign}")" == "${campaign}" ]]
[[ "$(dirname -- "${campaign}")" == "${project}/derived/controlled" ]]
[[ -O "${campaign}" && "$(stat -c %a -- "${campaign}")" == 700 ]]
chmod 0600 "${project}/logs/slurm/${SLURM_JOB_NAME}_${SLURM_JOB_ID}".{out,err}
cd "${checkout}"
[[ "$(git rev-parse HEAD)" == "${commit}" ]]
[[ -z "$(git symbolic-ref -q HEAD || true)" && -z "$(git status --porcelain)" ]]

export SAFE_EXECUTION_SITE=goethe-nhr PYTHONDONTWRITEBYTECODE=1 PYTHONUTF8=1
export PYTHONNOUSERSITE=1 PYTHONHASHSEED=0 LANG=C.UTF-8 LC_ALL=C.UTF-8
export PYTEST_DISABLE_PLUGIN_AUTOLOAD=1
export OMP_NUM_THREADS="${SLURM_CPUS_PER_TASK:-1}" OPENBLAS_NUM_THREADS="${SLURM_CPUS_PER_TASK:-1}"
export PYTHONPATH="${checkout}/src:${pinned}/lib/python3.14/site-packages:${test_library}"
unset SAFE_PELIAS_API_KEY SAFE_PELIAS_API_KEY_FILE
printf 'job_id=%s implementation_git_sha=%s partition=%s
' "${SLURM_JOB_ID}" "${commit}" "${SLURM_JOB_PARTITION}"
findmnt --noheadings --output TARGET,FSTYPE --target "${campaign}"
"${python}" -B - <<'PY'
import json
import sys
import unicodedata
from importlib.metadata import version

from safe_geocoding_pipeline.preprocessing.stages.s03_cleaning import validate_stage03_runtime
from safe_geocoding_pipeline.preprocessing.stages.s04_lowercase import validate_stage04_runtime
from safe_geocoding_pipeline.preprocessing.stages.s05_reconstruction import validate_stage05_runtime

validate_stage03_runtime()
validate_stage04_runtime()
validate_stage05_runtime()
if version("pytest") != "8.4.2":
    raise RuntimeError("PYTEST_VERSION_MISMATCH")
print(json.dumps({
    "runtime_guards": "PASS", "python": sys.version.split()[0],
    "unicode": unicodedata.unidata_version, "ftfy": version("ftfy"),
    "pyarrow": version("pyarrow"), "pytest": version("pytest")
}, sort_keys=True))
PY

# Each allocation keeps its own preflight artifacts on the campaign filesystem.
readonly preflight="${campaign}/preflight-${SLURM_JOB_ID}"
mkdir -m 700 -- "${preflight}"
tests=(tests/test_delivery_v01.py tests/test_delivery_v01_pilot.py)
if [[ "${#pilot_args[@]}" == 0 ]]; then
    tests+=(tests/test_stage03_cleaning.py tests/test_stage04_lowercase.py
            tests/test_stage05_reconstruction.py tests/test_stage05_reporting.py)
else
    printf '%s\n' 'stage3_to_5_regression_evidence_job=1828972'
fi
"${python}" -B -m pytest -q -p no:cacheprovider --basetemp="${preflight}/pytest" "${tests[@]}"

for phase in before-commit after-commit; do
    run_dir="${preflight}/${phase}"
    if "${python}" -B -m safe_geocoding_pipeline.delivery_v01 example-parquet \
        --run-dir "${run_dir}" --interrupt "${phase}"; then
        exit 1
    else
        [[ "$?" == 75 ]]
    fi
    "${python}" -B -m safe_geocoding_pipeline.delivery_v01 example-parquet \
        --run-dir "${run_dir}" --status > "${preflight}/${phase}-interrupted.json"
    "${python}" -B -m safe_geocoding_pipeline.delivery_v01 example-parquet \
        --run-dir "${run_dir}" > "${preflight}/${phase}-resumed.json"
    "${python}" -B -m safe_geocoding_pipeline.delivery_v01 example-parquet \
        --run-dir "${run_dir}" > "${preflight}/${phase}-reopened.json"
    cmp -- "${preflight}/${phase}-resumed.json" "${preflight}/${phase}-reopened.json"
done
"${python}" -B - "${preflight}" <<'PY'
import json
import sys
from pathlib import Path

from safe_geocoding_pipeline.delivery_v01.demo_parquet import DEMO_RECORD_BYTES

root = Path(sys.argv[1])
for boundary, completed in (("before-commit", 1), ("after-commit", 2)):
    interrupted = json.loads((root / f"{boundary}-interrupted.json").read_bytes())
    resumed = json.loads((root / f"{boundary}-resumed.json").read_bytes())
    run_root = root / boundary
    manifest = json.loads((run_root / "manifest.json").read_bytes())
    singleton_sizes = [
        chunk["input_bytes"]
        for source in manifest["source_manifests"]
        for chunk in json.loads((run_root / source).read_bytes())["chunks"]
        if chunk["chunk_kind"] == "OVERSIZED_SINGLETON"
        and chunk["first_record"] == chunk["last_record"] == 2
    ]
    if (
        interrupted["checkpointed_rows"] != completed
        or resumed["checkpointed_rows"] != 5
        or resumed["published_source_files"] != 2
        or resumed["unique_request_executions"] != 0
        or singleton_sizes != [DEMO_RECORD_BYTES]
    ):
        raise RuntimeError("SYNTHETIC_FILESYSTEM_RECOVERY_MISMATCH")
print("synthetic_filesystem_recovery=PASS")
PY
"${python}" -B -m safe_geocoding_pipeline.delivery_v01.pilot     --stage1-root "${stage1_root}" --campaign "${campaign}" --commit "${commit}" "${pilot_args[@]}"
