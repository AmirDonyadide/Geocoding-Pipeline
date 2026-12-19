# Controlled comparison of Stage 2 and Stage 3

Use this guide only for the authorized fixed 500-row DEVELOPMENT review.
For an unrestricted example use [the synthetic walkthrough](../INSPECTING_RESULTS.md)
instead. The [reporting contract](../DEVELOPMENT_REPORTING.md) explains the
selection. Keep all values and identities in the approved environment.
These examples read existing review artifacts and print at most an aggregate
count. HOLDOUT and production are outside this procedure.

## Protected Stage 2 review artifact

The fixed review bundle contains:

```text
<DEVELOPMENT_REVIEW_BUNDLE>/
  selection/selected_identities.parquet
  stages/stage02/stage02_review.parquet
  review_subset_summary.json
  review_subset_summary.md
  development_review_manifest.json
  _SUCCESS.json
```

The Stage 2 view contains review order, stable/source provenance, source
address/geographic fields, prior-geocoding metadata, and the four Stage 2
structural fields. It does not transform source values.

## Protected Stage 3 review artifact

Stage 3 publishes a separate immutable review bundle containing
`stage03_review.parquet`, a protected manifest, summaries, and a terminal
success marker. The Parquet file contains the same fixed 500 identities in the
same review order, the 12 raw fields covered by cleaning, their 12
`stage03_clean_*` counterparts, change details, row-changed flag, and Stage 2
structural fields. It does not overwrite the Stage 2 review artifact.

Both directories must be owner-only (`0700`) and their files owner-only
(`0600`). Paths are environment-specific; do not commit personal absolute paths
as configuration.

## Small local inspection example

Only use a controlled DEVELOPMENT copy that is authorized for local
inspection. Never point this example at HOLDOUT or production. Set an
environment-specific root outside Git:

```bash
export SAFE_STAGE03_REVIEW_ROOT=/controlled/path/to/stage03_review_bundle
```

The example uses the installed PyArrow dependency and prints only a count.
Inspect the selected values only inside the authorized controlled environment.

```python
import os
from pathlib import Path

import pyarrow.parquet as pq

review_root = Path(os.environ["SAFE_STAGE03_REVIEW_ROOT"])
table = pq.read_table(review_root / "stage03_review.parquet")
comparison = table.filter(table["stage03_row_changed"]).select(
    [
        "stable_source_row_id_v1",
        "street_address_line_1",
        "stage03_clean_street_address_line_1",
        "stage03_change_details",
    ]
)
print(comparison.num_rows)
```

Do not print, paste, screenshot, or transmit protected values outside the
controlled review setting. For shared discussion, use the sanitized aggregate
reports or synthetic examples.

## Comparing Stage 2 and Stage 3 explicitly

Stage 3 already contains raw/clean pairs. To compare Stage 2-only fields, set
`SAFE_DEVELOPMENT_REVIEW_ROOT` to the authorized Stage 2 review bundle and align
the two tables by stable identity, checking uniqueness and complete membership:

```python
import os
from pathlib import Path

import pyarrow.compute as pc
import pyarrow.parquet as pq

stage2_root = Path(os.environ["SAFE_DEVELOPMENT_REVIEW_ROOT"])
stage3_root = Path(os.environ["SAFE_STAGE03_REVIEW_ROOT"])
stage2 = pq.read_table(stage2_root / "stages/stage02/stage02_review.parquet")
stage3 = pq.read_table(stage3_root / "stage03_review.parquet")
key = "stable_source_row_id_v1"
assert stage2.num_rows == stage3.num_rows == 500
assert stage2[key].null_count == stage3[key].null_count == 0
assert len(pc.unique(stage2[key])) == len(pc.unique(stage3[key])) == 500
positions = pc.index_in(stage2[key], value_set=stage3[key])
assert positions.null_count == 0
stage3_aligned = stage3.take(positions)
assert stage2[key].equals(stage3_aligned[key])
```

This preserves nested review columns and needs no optional pandas installation.
The aligned tables remain protected; do not emit their rows to shared logs.
