#!/bin/bash
# Existing macOS project environment only. The caller supplies no data files.
set -eu
umask 077
cd "$(dirname "$0")/.."
project=${V01_ENV:?set the absolute project environment path}
geo=${V01_GEO_ENV:?set the absolute geographic environment path}
if [[ ! -x /usr/bin/sandbox-exec ]]; then
  echo 'This wrapper requires the macOS sandbox. No unsandboxed fallback.' >&2
  exit 78
fi
for base in "$project" "$geo"; do
  if [[ $base != /* || $base == *:* || ! -d "$base/lib/python3.14/site-packages" ]]; then
    echo 'Expected absolute Python 3.14 environment directories without colons.' >&2
    exit 78
  fi
done
if [[ $PWD == *:* || ! -x "$project/bin/python" || ! -r "$geo/share/proj/proj.db" ]]; then
  echo 'Check the checkout path, project interpreter and geographic proj.db.' >&2
  exit 78
fi
entry=(-m safe_geocoding_pipeline.delivery_v01.files "$@")
extra=""
if [[ $# == 1 && $1 == rehearse-operator ]]; then
  entry=(-m operator_rehearsal)
  extra=":$PWD/scripts:$PWD"
fi
exec /usr/bin/sandbox-exec \
  -p '(version 1) (allow default) (deny network*) (deny file-read* (subpath "/panfs") (subpath "/scratch") (subpath "/work/footprint"))' \
  /usr/bin/env -i HOME="$HOME" PATH="$project/bin:/usr/bin:/bin" TMPDIR="$TMPDIR" \
  PROJ_NETWORK=OFF PROJ_DATA="$geo/share/proj" \
  OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 VECLIB_MAXIMUM_THREADS=1 \
  PYTHONPATH="$PWD/src:$project/lib/python3.14/site-packages:$geo/lib/python3.14/site-packages$extra" \
  "$project/bin/python" -B -P -S "${entry[@]}"
