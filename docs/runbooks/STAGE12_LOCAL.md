# Stage 12 local synthetic run

Use this guide to inspect fixture calibration and retrieval-depth paths.
For the simpler per-file example including scoring and matching, start with
the [main quickstart](../../README.md#offline-quickstart).

Use an isolated checkout with the project development environment, including
pytest. Run from the checkout root. The command accepts no input location or
provider configuration. The directory is a **new output** or the same trusted,
private synthetic run for recovery. Keep the emitted digests separately.
Never use a received directory or a checkpoint discovered by status as trust.

```sh
umask 077
parent=$(mktemp -d "$HOME/Stage12.XXXXXXXX")
run="$parent/example"
python -IB scripts/stage12_offline.py run "$run" --rows 6 --fixture-n 3 --stop-after 1
python -IB scripts/stage12_offline.py status "$run"
# Set PIN to the checkpoint printed by run.
python -IB scripts/stage12_offline.py resume "$run" --pin "$PIN"
# Set FINAL to the verified digest printed by resume.
python -IB scripts/stage12_offline.py verify "$run" --pin "$FINAL"
python -IB scripts/stage12_offline.py run "$parent/reuse" --rows 100 --fixture-n 5
```

The two invented files share requests. Every third row has no query.
The bounded fixture uses 3–500 sources, standard and native representations,
invented reference evidence and simulated observations. The repeated addresses
stress many-to-many map-back. They produce only eight unique requests.
The Stage 10 families, Stage 11 semantic mapping and Stage 12 capture,
validation, calibration, closure, publication and reopening run locally.
The fixture uses the existing synthetic gate, clock and transform. Network
and credential ports are denied. No production port, real catalogue, key,
external endpoint or scheduler context is needed.

Fixture C is 5, T is 12. All eight calibration campaigns must close, including
paired and tail repeats. The depth report must permit the requested fixture
limit. 3 requires a separate complete direct observation. 5 reuses FULL_C.
The synthetic decision is never an operational N. The source-built Stage 13
fixture reader requires the pinned final projection and checks its bindings
and original evidence before and after scoring.

## Inspection and recovery

* Progress lines identify the synthetic scope, cumulative elapsed milliseconds,
  retained logical sizes, checkpoint and reopen passes. Peak RSS is in bytes.
  The scratch figure is residual logical storage before cleanup, not peak use.
  Start small and keep disk space available for repeated verification. The
  command checks for 8 GiB free before processing. The existing depth reader
  caps each of sources, semantic requests and map rows at 4,096. A 1,000-row
  fixture in this mix would already need more than 4,096 map rows.
* See `data/b2/depth.json`, `data/b2/segment_*/work_ledger.json` and the optional
  `data/b2/direct` segment. Attempts retain original response bytes and receipts.
  In the printed publication directory inspect `final/manifest.json`,
  `final/_COMMITTED` and `export/{summary.json,sources.csv,links.csv,candidates.csv}`.
  Original provider rank and synthetic scoring position are separate columns.
  Map-back counts include repeated links. A durable zero is a successful query.
  Only a fully verified run emits the final report with all requests successful.
* Stop at a campaign boundary with `--stop-after 1` through `8`, or use
  `--stop-after 0` for the closed observations before final publication.
  Already reached stop targets refuse without starting the next step.
  Resume on the same host path and software with the last retained digest.
  Only one writer may own the directory. Resume checks the inventory and
  identities before opening the catalogue read-only. Changed inputs, an
  interrupted mutable campaign or an ambiguous delivery block continuation.
  Preserve these attempts. Never remove receipts or reissue uncertain requests.
* A failed final publication or reopen leaves its generation separate. Resume
  with the observations-closed digest into a new generation without dispatching
  more requests. After completion use verify only. A complete marker alone is
  insufficient. Capture stdout privately. If the last message is PENDING_MARKER,
  use that provisional pin with verify when its marker exists. Without a marker,
  resume from the observations-closed digest. A provisional pin is never success.
  Verification reconstructs the original projection and compares
  fresh exports in scratch. Status shows unverified metadata only.
* Use a new directory for a new experiment. No synthetic result authorizes
  public or protected retrieval, acceptance, release or transition to Stage 14.
  Earlier Stage 12B release bindings do not transfer to this combined tree.
