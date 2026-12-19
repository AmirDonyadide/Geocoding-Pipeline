"""Verify the bounded metadata receipts for the reviewed 48-hour Stage 12A job."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import shlex
import subprocess

from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from typing import Any, Callable

from . import s12a_local_preparation as local
from . import s12a_public_object_validation as public
from . import s12a_reconciliation as rr
from . import s12a_retained_cost as cost
from . import s12a_retained_state as retained

JOB_ID = 1830962
SOURCE_SHA = "f9252216fa2ade96842daf1d7491097647a89f6b"
CONFIG_SHA = "fe38da88446e2b42a57771ec6439612bd39f63a34932075ccba754a17a02a889"
LAUNCHER_SHA = "af15e03a3c111d1732c7c86368622195c7422f6b717097b1b89b3efca1ca22d0"
PHASES = tuple(phase.lower() for phase in rr.PHASES)
PASS_FIELDS = {
    "reconciliation": {
        "counts",
        "selected_input_graph_sha256",
        "input_provenance_sha256",
        "public_object_validation",
        "catalog_sha256",
        "retained_identity_preserved",
        "relation_evidence",
        "initial_free_bytes",
    },
    "publication": {
        "seal",
        "seal_sha256",
        "catalog_bytes",
        "retained_identity_preserved",
    },
    "reopening": {
        "catalog_sha256",
        "counts",
        "additional_counts",
        "seal_sha256",
        "named_temp_bytes",
        "initial_free_bytes",
    },
}
MEMBERS = {"catalog.sqlite", "binding.json", "accepted_inputs.json", "_COMMITTED"}
TERMINAL = {
    "COMPLETED",
    "FAILED",
    "CANCELLED",
    "TIMEOUT",
    "BOOT_FAIL",
    "DEADLINE",
    "NODE_FAIL",
    "OUT_OF_MEMORY",
    "PREEMPTED",
    "REVOKED",
    "SPECIAL_EXIT",
}
PASSES = tuple(
    f"ACCEPTED_INPUT_PASS_{number}_{edge}"
    for number in range(1, 6)
    for edge in ("BEGIN", "END")
)
MAX_CAPTURE = 192 * 1024
STAGE10_MANIFEST = "stage10_remediated_manifest_1785683.json"
STAGE11_MANIFEST = "stage11_development_manifest_1788751.json"

# The earlier 24-hour reader already used sacct, owner-private bounded receipt
# reads, metadata-only hashes and retained stat. Gate all path access on terminal
# accounting, and explicitly limit progress output to the pinned emitter's schema.
COLLECT = r"""
set -euo pipefail
export LC_ALL=C TZ=UTC
job=$1
out=$2
control=$3
retained=$4
source=$5
[[ "$EUID" == 60099 ]]
accounting=$(sacct -n -P -j "$job" -o JobIDRaw,State,ExitCode,ElapsedRaw,Timelimit)
awk 'NF { print "ACCOUNTING|" $0 }' <<<"$accounting"
state=$(awk -F'|' -v id="$job" '$1 == id {print $2}' <<<"$accounting")
case "${state%% *}" in
  COMPLETED|FAILED|CANCELLED|TIMEOUT|BOOT_FAIL|DEADLINE|NODE_FAIL|OUT_OF_MEMORY|PREEMPTED|REVOKED|SPECIAL_EXIT) ;;
  *) exit 0 ;;
esac
private_file() {
  [[ -f "$1" && ! -L "$1" && "$(stat -c '%a:%u:%h' -- "$1")" == 600:60099:1 ]]
}
private_dir() {
  [[ -d "$1" && "$(realpath -e -- "$1")" == "$1" && "$(stat -c '%a:%u' -- "$1")" == 700:60099 ]]
}
read_receipt() {
  local name=$1 file=$2
  if [[ -e "$file" || -L "$file" ]]; then
    private_file "$file"
    [[ "$(stat -c '%s' -- "$file")" -le 16384 ]]
    printf 'RECEIPT|%s|' "$name"
    cat -- "$file"
  fi
}
private_dir "$control"
private_file "$control/CONFIGURATION.record"
private_file "$control/AUTHORIZATION.record"
printf 'CONFIGURATION|'; sha256sum -- "$control/CONFIGURATION.record" | cut -d' ' -f1
printf 'AUTHORIZATION|'; sha256sum -- "$control/AUTHORIZATION.record" | cut -d' ' -f1
private_dir "$source"
printf 'SOURCE|'; git -C "$source" rev-parse HEAD
log="$control/logs/slurm.out"
if [[ -e "$log" || -L "$log" ]]; then
  private_dir "$control/logs"
  private_file "$log"
  [[ "$(stat -c '%s' -- "$log")" -le 32768 ]]
  awk '/^\{"boundary":"ACCEPTED_INPUT_PASS_[1-5]_(BEGIN|END)","configuration_sha256":"[0-9a-f]+","elapsed_ms":[0-9]+,"job_id":[0-9]+,"schema_version":"stage12a_retained_reconciliation_v1","source_git_sha":"[0-9a-f]+"\}$/ { print "PROGRESS|" $0 }' "$log"
fi
if [[ -e "$out" || -L "$out" ]]; then
  private_dir "$out"
  for phase in reconciliation publication reopening; do
    for ext in start json; do read_receipt "$phase.$ext" "$out/$phase.$ext"; done
  done
  if [[ -e "$out/pending" || -L "$out/pending" ]]; then printf '%s\n' 'PENDING_COPY|yes'; fi
  artifact="$out/artifact"
  if [[ -e "$artifact" || -L "$artifact" ]]; then
    private_dir "$artifact"
    printf 'MEMBER_COUNT|'
    find "$artifact" -mindepth 1 -maxdepth 1 -printf '.' | wc -c
    for name in catalog.sqlite binding.json accepted_inputs.json _COMMITTED; do
      file="$artifact/$name"
      if [[ -e "$file" || -L "$file" ]]; then
        private_file "$file"
        size=$(stat -c '%s' -- "$file")
        printf 'MEMBER|%s|%s\n' "$name" "$size"
        if [[ "$name" != catalog.sqlite ]]; then
          [[ "$size" -le 16777216 ]]
          printf 'DIGEST|%s|' "$name"
          sha256sum -- "$file" | cut -d' ' -f1
        fi
      fi
    done
    read_receipt seal "$artifact/_COMMITTED"
  fi
fi
if [[ -e "$retained" || -L "$retained" ]]; then
  private_file "$retained"
  for suffix in -wal -journal -shm; do
    [[ ! -e "$retained$suffix" && ! -L "$retained$suffix" ]]
  done
  printf 'RETAINED|'
  stat -c '%i|%a|%u|%g|%h|%s|' -- "$retained" | tr -d '\n'
  printf '%s|' "$(date -u -d "$(stat -c '%y' -- "$retained")" '+%s%N')"
  date -u -d "$(stat -c '%z' -- "$retained")" '+%s%N'
fi
"""


def require(condition: object, reason: str) -> None:
    if not condition:
        raise ValueError(reason)


def read_bounded(path: Path, maximum: int=MAX_CAPTURE) -> bytes:
    with path.open("rb") as stream:
        raw = stream.read(maximum + 1)
    require(len(raw) <= maximum, "metadata exceeds the bound")
    return raw


def expected_provenance(config: dict[str, Any], assets: Path) -> dict[str, Any]:
    raw10 = read_bounded(assets / STAGE10_MANIFEST, 1024 * 1024)
    raw11 = read_bounded(assets / STAGE11_MANIFEST, 1024 * 1024)
    return provenance_from_originals(config, raw10, raw11)


def provenance_from_originals(config: dict[str, Any], raw10: Any, raw11: Any, *, fixture: bool=False) -> dict[str, Any]:
    require(
        max(len(raw10), len(raw11)) <= 1024 * 1024
        and (fixture or rr.b.sha(raw10).hex() == local.accepted10.MANIFEST_SHA)
        and rr.b.sha(raw11).hex() == config["input_binding"]["manifest_sha256"],
        "accepted manifest digest mismatch",
    )
    manifest11 = rr.io.metadata(raw11)
    lineage = rr.io.metadata(raw10)["input_binding"]
    identity = local.lineage.s10.identity(
        "stage10-input:v1", local.lineage.s10.canonical(lineage)
    ).hex()
    result = {
        "stage11_manifest": manifest11,
        "stage10_binding": manifest11["input_binding"],
        "lineage_binding": lineage,
        "lineage_projection_sha256": rr.b.digest(
            {
                "accepted_input_sha256": identity,
                "interpretation_sha256": rr.b.digest(local.INTERPRETATION),
                "algorithm": "stage12_accepted_lineage_projection_b2_v1",
            }
        ),
    }
    if fixture:
        require(config["population_scope"] == rr.b.SYNTHETIC, "fixture provenance scope")
    else:
        local.validate_provenance(result, config)
    return result


CONTROL_MEMBERS = (
    "replacement_receipt", "run_binding", "configuration", "authorization",
    "original_configuration", "retained_proof",
)
FIXTURE_JOB = 42
FIXTURE_SOURCE = "a" * 40


def load_control(root: Path) -> tuple[Any, ...]:
    paths = (
        root / "REPLACEMENT_RECEIPT.record",
        root / "RUN_BINDING.record",
        root / "CONFIGURATION.record",
        root / "AUTHORIZATION.record",
        root.parent / "compiled-projection-full-execution-20261207T061215Z"
        / "controls" / "CONFIGURATION.record",
        root.parent / "postprojection-retained-state-20261207T183424Z"
        / "validation-inspection-20261213T193800Z" / "result-read"
        / "originals" / "result.original",
    )
    receipt_raw, binding_raw, configuration_raw, authority_raw, original_raw = (
        read_bounded(path) for path in paths[:-1]
    )
    return control_from_originals(receipt_raw, binding_raw, configuration_raw, authority_raw, original_raw,
                                  lambda: read_bounded(paths[-1]))


def control_from_originals(receipt_raw: bytes, binding_raw: bytes, raw: bytes, authority: bytes, original_raw: bytes, proof_raw: bytes | Callable[[], bytes]) -> tuple[Any, ...]:
    require(max(map(len, (receipt_raw, binding_raw, raw, authority, original_raw)))
            <= MAX_CAPTURE, "control original exceeds the bound")
    receipt = json.loads(receipt_raw)
    binding = rr.io.metadata(binding_raw)
    config = rr.io.metadata(raw)
    require(
        rr.b.sha(original_raw).hex() == retained.ORIGINAL_CONFIG,
        "original configuration mismatch",
    )
    rr.validate_config(config, rr.io.metadata(original_raw))
    rr.validate_run_paths(config, Path(binding["configuration"]))
    require(
        receipt["job_id"] == JOB_ID
        and receipt["source_sha"] == binding["sha"] == config["source_git_sha"] == SOURCE_SHA
        and receipt["configuration_sha256"] == binding["config_sha"]
        == rr.b.sha(raw).hex() == CONFIG_SHA
        and receipt["launcher_sha256"] == binding["launcher_sha256"] == LAUNCHER_SHA
        and receipt["expected_artifact"] == config["output_path"] + "/artifact"
        and receipt["application_seconds"] == local.RETAINED_APPLICATION_SECONDS == 169200
        and receipt["scheduler_seconds"] == local.RETAINED_SCHEDULER_SECONDS == 172800
        and receipt["final_reserve_seconds"] == 3600
        and receipt["requeue"] is False
        and rr.b.sha(authority).hex() == config["authorization_record_sha256"]
        and authority == rr.b.canonical(rr.authorization(config)),
        "job, source, authority or run binding mismatch",
    )
    require(
        binding["controls"] == str(Path(binding["configuration"]).parent)
        and binding["output"] == config["output_path"]
        and Path(binding["source"])
        == local.CONTROLLED_ROOT.parents[3] / "integration_stage12"
        / f"source_{Path(config['output_path']).name}",
        "submitted path mismatch",
    )
    if callable(proof_raw):
        proof_raw = proof_raw()
    require(
        len(proof_raw) <= MAX_CAPTURE and rr.b.sha(proof_raw).hex() == rr.EVIDENCE["result_sha256"],
        "retained proof digest mismatch",
    )
    proof = rr.validate_proof(rr.io.metadata(proof_raw))
    return binding, config, proof


def fixture_control_from_originals(receipt_raw: bytes, binding_raw: bytes, raw: bytes, authority: bytes, original_raw: bytes, proof_raw: bytes) -> tuple[Any, ...]:
    """Same control-file roles, with deliberately disjoint fixture identities."""
    b, io = rr.b, rr.io
    receipt, binding, config = map(io.metadata, (receipt_raw, binding_raw, raw))
    proof = io.metadata(proof_raw)
    output = Path(config["output_path"])
    require(
        raw == b.canonical(config)
        and config["population_scope"] == config["input_binding"]["population_scope"] == b.SYNTHETIC
        and config["source_git_sha"] == FIXTURE_SOURCE
        and output.is_absolute()
        and output.parent.name == "fixture-producer"
        and output.name == "fixture-run"
        and receipt == {
            "job_id": FIXTURE_JOB, "source_sha": FIXTURE_SOURCE,
            "configuration_sha256": b.digest(config), "launcher_sha256": "1" * 64,
            "expected_artifact": str(output / "artifact"),
            "application_seconds": 169200, "scheduler_seconds": 172800,
            "final_reserve_seconds": 3600, "requeue": False,
        }
        and binding == {
            "sha": FIXTURE_SOURCE, "config_sha": b.digest(config),
            "launcher_sha256": "1" * 64, "output": str(output),
            "configuration": str(output.parent / "controls" / "CONFIGURATION.record"),
            "controls": str(output.parent / "controls"),
            "source": str(output.parent / "fictional-source"),
        }
        and authority == b.canonical({"origin": "SYNTHETIC_ONLY", "job_id": FIXTURE_JOB})
        and b.sha(authority).hex() == config["authorization_record_sha256"]
        and original_raw == b.canonical({"origin": "SYNTHETIC_ONLY", "job_id": 41})
        and proof["origin"] == "SYNTHETIC_ONLY",
        "fixture control binding mismatch",
    )
    return binding, config, proof


def parse_capture(raw: bytes) -> dict[str, Any]:
    require(len(raw) <= MAX_CAPTURE, "capture exceeds the bound")
    result: dict[str, Any] = {kind: {} for kind in ("ACCOUNTING", "MEMBER", "DIGEST", "RECEIPT")}
    result["PROGRESS"] = []
    value: str | dict[str, Any]
    for line in raw.decode("utf-8").splitlines():
        kind, data = line.split("|", 1)
        if kind == "PROGRESS":
            result[kind].append(rr.io.metadata((data + "\n").encode()))
        elif kind in {"ACCOUNTING", "MEMBER", "DIGEST", "RECEIPT"}:
            name, value = data.split("|", 1)
            require(name not in result[kind], f"duplicate {kind} record")
            if kind == "RECEIPT":
                value = rr.io.metadata((value + "\n").encode())
            result[kind][name] = value
        else:
            require(
                kind
                in {
                    "CONFIGURATION",
                    "AUTHORIZATION",
                    "SOURCE",
                    "PENDING_COPY",
                    "MEMBER_COUNT",
                    "RETAINED",
                }
                and kind not in result,
                "unexpected or repeated capture field",
            )
            result[kind] = data
    require(
        set(result["MEMBER"]) <= MEMBERS
        and set(result["DIGEST"]) <= MEMBERS - {"catalog.sqlite"}
        and set(result["RECEIPT"])
        <= {
            "seal",
            *(f"{phase}.{ext}" for phase in PHASES for ext in ("start", "json")),
        },
        "unexpected artifact member or receipt",
    )
    return result


def validate_phases(evidence: dict[str, Any], common: dict[str, Any], config: dict[str, Any], scheduler_ms: int) -> dict[str, Any]:
    phases = {}
    last_finish = 0
    encountered_gap = False
    receipts = evidence["RECEIPT"]
    maximum = config["resources"]["max_duration_seconds"] * 1000
    for name in PHASES:
        start, finish = (receipts.get(f"{name}.{ext}") for ext in ("start", "json"))
        require(start is not None or finish is None, "completion without phase start")
        if start is None:
            encountered_gap = True
            phases[name] = "MISSING"
            continue
        require(not encountered_gap, "phase appears after an incomplete predecessor")
        require(
            start
            == {
                **common,
                "phase": name.upper(),
                "started_after_ms": start.get("started_after_ms"),
            }
            and type(start.get("started_after_ms")) is int
            and last_finish <= start["started_after_ms"] <= min(maximum, scheduler_ms),
            "phase start identity or timing mismatch",
        )
        if finish is None:
            encountered_gap = True
            phases[name] = "INTERRUPTED"
            continue
        require(
            all(finish.get(key) == value for key, value in start.items())
            and finish.get("status") in {"PASS", "FAIL"}
            and type(finish.get("elapsed_ms")) is int
            and finish["elapsed_ms"] >= 0,
            "phase completion identity or timing mismatch",
        )
        last_finish = start["started_after_ms"] + finish["elapsed_ms"]
        require(
            last_finish <= scheduler_ms, "phase receipt exceeds scheduler elapsed time"
        )
        base_fields = set(start) | {"status", "elapsed_ms"}
        if finish["status"] == "PASS":
            require(
                last_finish <= maximum
                and set(finish) == base_fields | PASS_FIELDS[name],
                "successful phase shape or deadline mismatch",
            )
            if name != "publication":
                storage = finish["initial_free_bytes"]
                require(
                    type(storage) is dict
                    and set(storage) == {"artifact", "temporary"}
                    and all(
                        type(value) is int
                        and value >= config["resources"]["minimum_free_bytes"]
                        for value in storage.values()
                    ),
                    "initial free-space evidence malformed",
                )
        else:
            require(
                set(finish) == base_fields | {"code", "sqlite_errorcode"}
                and type(finish["code"]) is str
                and re.fullmatch(r"[A-Z][A-Z0-9_]{0,79}", finish["code"])
                and (
                    finish["sqlite_errorcode"] is None
                    or type(finish["sqlite_errorcode"]) is int
                    and 0 <= finish["sqlite_errorcode"] <= 65535
                ),
                "failed phase evidence malformed",
            )
            encountered_gap = True
        phases[name] = finish["status"]
    return phases


def verify(raw: bytes, job: int, config: dict[str, Any], proof: dict[str, Any], provenance: dict[str, Any]) -> Any:
    return _verify(raw, job, config, proof, provenance, rr.EVIDENCE, retained.EXPECTED["bytes"])


def verify_fixture(raw: bytes, config: dict[str, Any], proof: dict[str, Any], provenance: dict[str, Any]) -> dict[str, Any]:
    require(
        config["population_scope"] == rr.b.SYNTHETIC
        and config["source_git_sha"] == FIXTURE_SOURCE
        and proof["origin"] == "SYNTHETIC_ONLY",
        "fixture verifier scope",
    )
    size = rr.b.uint(proof["input_identity_after"]["bytes"], True)
    evidence = proof["relation_evidence"]
    rr.b.validate_type(evidence["catalog_sha256"], "D")
    require(evidence["origin"] == "SYNTHETIC_ONLY", "fixture relation evidence scope")
    return _verify(raw, FIXTURE_JOB, config, proof, provenance, evidence, size)


def _verify(raw: bytes, job: int, config: dict[str, Any], proof: dict[str, Any], provenance: dict[str, Any], relation_evidence: dict[str, Any], catalog_bytes: int) -> dict[str, Any]:
    ev = parse_capture(raw)
    rows = ev["ACCOUNTING"]
    require(
        set(rows) <= {str(job), f"{job}.batch", f"{job}.extern"},
        "unexpected accounting row",
    )
    state, status, elapsed, limit = rows[str(job)].split("|")
    state = state.split()[0].rstrip("+")
    require(limit in {"2-00:00:00", "48:00:00"}, "Slurm time limit mismatch")
    require(
        re.fullmatch(r"[0-9]+:[0-9]+", status) and elapsed.isdecimal(),
        "bad Slurm accounting",
    )
    summary = {
        "job_id": job,
        "scheduler_state": state,
        "scheduler_exit_code": status,
        "scheduler_elapsed_seconds": int(elapsed),
        "source_sha": config["source_git_sha"],
        "expected_artifact": config["output_path"] + "/artifact",
    }
    if state not in TERMINAL:
        require(
            state in {"PENDING", "RUNNING", "CONFIGURING", "COMPLETING", "SUSPENDED"},
            "unrecognized Slurm state",
        )
        require(
            set(ev) == {"ACCOUNTING", "MEMBER", "DIGEST", "RECEIPT", "PROGRESS"}
            and not any(ev[key] for key in ("RECEIPT", "MEMBER", "DIGEST", "PROGRESS")),
            "terminal evidence present for active job",
        )
        return {**summary, "verification": "ACTIVE"}
    common = {
        "job_id": job,
        "source_git_sha": config["source_git_sha"],
        "configuration_sha256": rr.b.digest(config),
        "schema_version": rr.VERSION,
    }
    require(
        ev.get("CONFIGURATION") == common["configuration_sha256"]
        and ev.get("AUTHORIZATION") == config["authorization_record_sha256"]
        and ev.get("SOURCE") == common["source_git_sha"],
        "native configuration, authority or source digest mismatch",
    )
    # Slurm reports integer seconds, and the launcher converts from a
    # whole-second start timestamp to monotonic time in each process.
    scheduler_ms = (int(elapsed) + 2) * 1000
    phases = validate_phases(ev, common, config, scheduler_ms)
    summary.update(phases=phases, verified_pass_boundaries=0)
    progress = ev["PROGRESS"]
    require(len(progress) <= len(PASSES), "extra accepted-input progress")
    last_ms = 0
    expected: str | dict[str, Any]
    for event, expected in zip(progress, PASSES):
        when = event.get("elapsed_ms")
        require(
            event == {**common, "boundary": expected, "elapsed_ms": when}
            and type(when) is int
            and last_ms <= when <= scheduler_ms,
            "accepted-input pass binding, order or timing mismatch",
        )
        last_ms = when
    summary["verified_pass_boundaries"] = len(progress)
    summary["last_pass_boundary"] = progress[-1]["boundary"] if progress else None
    receipts = ev["RECEIPT"]
    identity = proof["input_identity_after"]
    expected_identity = "|".join(
        str(value)
        for value in (
            identity["inode"],
            format(identity["mode"], "o"),
            identity["uid"],
            identity["gid"],
            identity["nlink"],
            identity["bytes"],
            identity["mtime_ns"],
            identity["ctime_ns"],
        )
    )

    observed_identity = ev.get("RETAINED")
    summary["retained_identity"] = (
        "MISSING"
        if observed_identity is None
        else "MATCHED"
        if observed_identity == expected_identity
        else "MISMATCH"
    )
    summary["phase_elapsed_ms"] = {
        name: receipts[f"{name}.json"]["elapsed_ms"]
        for name in PHASES
        if f"{name}.json" in receipts
    }
    if progress:
        require(
            "reconciliation.start" in receipts
            and progress[0]["elapsed_ms"]
            >= receipts["reconciliation.start"]["started_after_ms"],
            "accepted-input progress precedes reconciliation",
        )
    sha = relation_evidence["catalog_sha256"]
    seal = local.artifact_seal(config, sha, rr.b.digest(provenance))
    frozen_counts = proof["outcomes"]["VALIDATE_RELATIONS"]["value"]
    if phases["reconciliation"] == "PASS":
        rec = receipts["reconciliation.json"]
        expected = {
            key: frozen_counts[key]
            for key in (
                "sources",
                "contexts",
                "hypothesis_links",
                "family_decisions",
                "semantic_requests",
                "mapping_links",
            )
        }
        counts = rec["counts"]
        require(
            "channels" in counts
            and type(counts["channels"]) is int
            and counts["channels"] >= 0
            and counts == {**expected, "channels": counts["channels"]}
            and rec["retained_identity_preserved"] is True
            and rec["catalog_sha256"] == sha
            and rec["relation_evidence"] == relation_evidence
            and rec["input_provenance_sha256"] == seal["input_provenance_sha256"]
            and rec["selected_input_graph_sha256"]
            == rr.b.digest(local.input_graph(provenance))
            and last_ms <= rec["started_after_ms"] + rec["elapsed_ms"],
            "accepted-input reconciliation receipt mismatch",
        )
        public.validate_report(rec["public_object_validation"], provenance)
    if phases["publication"] == "PASS":
        pub = receipts["publication.json"]
        require(
            pub["retained_identity_preserved"] is True
            and pub["catalog_bytes"] == catalog_bytes
            and pub["seal"] == seal
            and pub["seal_sha256"] == rr.b.digest(seal),
            "publication receipt mismatch",
        )
        require(
            ev.get("PENDING_COPY") is None
            and ev.get("MEMBER_COUNT", "").strip() == "4"
            and set(ev["MEMBER"]) == MEMBERS
            and ev["MEMBER"]["catalog.sqlite"] == str(catalog_bytes)
            and receipts.get("seal") == seal
            and ev["DIGEST"]
            == {
                "accepted_inputs.json": seal["input_provenance_sha256"],
                "binding.json": seal["input_binding_sha256"],
                "_COMMITTED": rr.b.digest(seal),
            },
            "published artifact inventory, seal or metadata digest mismatch",
        )
        require(summary["retained_identity"] == "MATCHED", "retained identity mismatch")
    if phases["reopening"] == "PASS":
        reopened = receipts["reopening.json"]
        derived = {
            "channel": receipts["reconciliation.json"]["counts"]["channels"],
            **{
                name: proof["observations"][name]["rows"]
                for name in ("occurrence_tuple", "stratum")
            },
        }
        require(
            reopened["counts"] == frozen_counts
            and reopened["additional_counts"] == derived
            and reopened["catalog_sha256"] == sha
            and reopened["seal_sha256"] == rr.b.digest(seal)
            and reopened["named_temp_bytes"] == cost.MAX_NAMED_TEMP,
            "independent reopen receipt mismatch",
        )
    summary["phase_failures"] = {
        name: receipts[f"{name}.json"]["code"]
        for name, state in phases.items()
        if state == "FAIL"
    }
    if state != "COMPLETED" or status != "0:0":
        return {**summary, "verification": "JOB_FAILED"}
    batch = rows.get(f"{job}.batch")
    for step in (batch, rows.get(f"{job}.extern")):
        if step is not None:
            require(
                step.split("|")[:2] == ["COMPLETED", "0:0"], "Slurm step exit mismatch"
            )
    if not batch or set(phases.values()) != {"PASS"} or len(progress) != len(PASSES):
        return {**summary, "verification": "INCOMPLETE"}
    return {
        **summary,
        "verification": "COMPLETION_EVIDENCE_VERIFIED",
        "artifact": config["output_path"] + "/artifact",
        "catalog_sha256": sha,
        "seal_sha256": rr.b.digest(seal),
        "population_scope": config["population_scope"],
    }


def main(argv: list[str] | None=None) -> Any:
    command = argparse.ArgumentParser(description=__doc__)
    command.add_argument("--controls", type=Path, required=True)
    evidence = command.add_mutually_exclusive_group(required=True)
    evidence.add_argument(
        "--capture",
        type=Path,
        help="perform one status/metadata read and save the original",
    )
    evidence.add_argument(
        "--verify", type=Path, help="verify a saved capture without contacting Goethe"
    )
    args = command.parse_args(argv)
    try:
        binding, config, proof = load_control(args.controls)
        assets = Path(__file__).resolve().parents[4] / "docs" / "scientific_assets"
        provenance = expected_provenance(config, assets)
        if args.capture is not None:
            remote = shlex.join(
                (
                    "bash",
                    "-s",
                    "--",
                    str(JOB_ID),
                    config["output_path"],
                    binding["controls"],
                    str(retained.CATALOG_PATH),
                    binding["source"],
                )
            )
            with os.fdopen(
                os.open(args.capture, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "wb"
            ) as stream:
                captured = subprocess.run(
                    [
                        "ssh",
                        "-T",
                        "-o",
                        "BatchMode=yes",
                        "-o",
                        "ConnectTimeout=15",
                        "goethe",
                        remote,
                    ],
                    input=COLLECT.encode(),
                    stdout=stream,
                    stderr=subprocess.PIPE,
                    timeout=60,
                    check=False,
                )
            require(
                captured.returncode == 0,
                "native metadata check failed; incomplete capture preserved",
            )
        result = verify(
            read_bounded(args.capture or args.verify), JOB_ID, config, proof, provenance
        )
    except (
        OSError,
        ValueError,
        KeyError,
        TypeError,
        subprocess.SubprocessError,
    ) as error:
        print(
            json.dumps(
                {
                    "job_id": JOB_ID,
                    "verification": "INVALID_OR_UNAVAILABLE_EVIDENCE",
                    "reason": str(error)
                    if type(error) is ValueError
                    else type(error).__name__,
                }
            )
        )
        return 2
    print(json.dumps(result, sort_keys=True))
    return (
        0 if result["verification"] in {"ACTIVE", "COMPLETION_EVIDENCE_VERIFIED"} else 2
    )


if __name__ == "__main__":
    raise SystemExit(main())
