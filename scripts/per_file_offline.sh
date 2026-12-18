#!/bin/bash
# Existing macOS project environment only. The caller supplies no data files.
set -eu
umask 077
cd "$(dirname "$0")/.."
project=$V01_ENV
geo=$V01_GEO_ENV
test -x "$project/bin/python"
test -d "$geo/share/proj"
exec /usr/bin/sandbox-exec \
  -p '(version 1) (allow default) (deny network*) (deny file-read* (subpath "/panfs") (subpath "/scratch") (subpath "/work/footprint"))' \
  /usr/bin/env -i HOME="$HOME" PATH="$project/bin:/usr/bin:/bin" TMPDIR="$TMPDIR" \
  PROJ_NETWORK=OFF PROJ_DATA="$geo/share/proj" \
  OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 VECLIB_MAXIMUM_THREADS=1 \
  PYTHONPATH="$PWD/src:$project/lib/python3.14/site-packages:$geo/lib/python3.14/site-packages" \
  "$project/bin/python" -B -P -m safe_geocoding_pipeline.delivery_v01.files "$@"
