"""Bounded immutable local phase output and sealed-campaign observation readers."""

from __future__ import annotations
import os
from itertools import zip_longest
from typing import TYPE_CHECKING, Protocol
if TYPE_CHECKING:
    from typing import Any, Callable, Iterable, Generator
    from pathlib import Path
    from . import s12_b2_pipeline as pipeline

from . import s12_b2_contract as b
from . import s12_b2_allocation_limits as limits
from . import s12_b2_inventory as metadata
from . import s12_b2_catalog as catalog_module
from . import s12_b2_calibration as cal
from . import s12_b2_audit as audit
from . import s12_b2_recovery as recovery
from . import s12_b2_evidence as evidence
from . import s12_b2_operations as o
from . import s12_public_journal as journal
from . import s12_storage as io
from . import s11_semantic_contract as s11


class ReceiptView(Protocol):
    segment: Path
    plan: dict[str, Any]
    rules: pipeline.ResponseRules
    control_adapters: dict[int, Any]

    def locate(self, work: int, ordinal: int) -> Path:
        """Find the retained original attempt."""


class PhaseOutput:
    """Single bounded writer; failed output is preserved and cannot be reused."""

    def __init__(self, root: Path, *, writer_guard_ms: int, max_bytes: int, max_rows: int, secret_guard: Callable[[bytes], None]) -> None:
        for x in (writer_guard_ms, max_bytes, max_rows):
            b.uint(x, True)
        self.root, self.maximum, self.rows_max, self.guard = (
            root,
            max_bytes,
            max_rows,
            secret_guard,
        )
        self.writer = journal.Writer(root, 1, writer_guard_ms, lambda: None)
        self.rows = 0
        self.bytes = 0
        self.fd: int | None = None
        self.writer.call(self._open)

    def _open(self) -> None:
        limits.claim("COMPARISON_FILE")
        self.fd = os.open(
            self.root / "comparisons.json",
            os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW,
            0o600,
        )
        self._write(b"[")

    def _write(self, raw: bytes) -> None:
        self.writer.assert_owner()
        assert self.fd is not None
        self.guard(raw)
        b.require(self.bytes + len(raw) <= self.maximum, "B2_PHASE_STORAGE_BUDGET")
        io.charge_write(self.root / "comparisons.json", len(raw))
        view = memoryview(raw)
        while view:
            n = os.write(self.fd, view)
            b.require(n > 0, "B2_PHASE_WRITE_FAILED")
            view = view[n:]
        self.bytes += len(raw)

    def append(self, row: Any) -> None:
        raw = b.canonical(row)[:-1]
        b.require(
            len(raw) <= b.MAX_METADATA and self.rows < self.rows_max,
            "B2_PHASE_ROW_BUDGET",
        )
        self.writer.call(lambda: self._write((b"," if self.rows else b"") + raw))
        self.rows += 1

    def finish(self, result: dict[str, Any], *, inputs: Iterable[Any]) -> Any:
        b.validate(result, "stage12_calibration_result_b2_v1")

        def finish() -> Any:
            self._write(b"]\n")
            assert self.fd is not None
            os.fsync(self.fd)
            os.close(self.fd)
            self.fd = None
            b.require(
                s11.sha256_file(self.root / "comparisons.json")
                == result["comparison_inventory_sha256"],
                "B2_COMPARISON_HASH",
            )
            for name, obj in (("result.json", result), ("inputs.json", inputs)):
                raw = b.canonical(obj)
                self.guard(raw)
                b.require(
                    self.bytes + len(raw) <= self.maximum, "B2_PHASE_STORAGE_BUDGET"
                )
                self.bytes += len(raw)
                io.write(self.root / name, raw)
            manifest = {
                "schema_version": "stage12_calibration_phase_output_b2_v1",
                "scope": result["population_scope"],
                "result_sha256": b.digest(result),
                "inputs_sha256": b.digest(inputs),
                "comparison_sha256": result["comparison_inventory_sha256"],
                "comparison_rows": self.rows,
                "inventory": io.file_inventory(
                    self.root, ("comparisons.json", "result.json", "inputs.json")
                ),
            }
            raw = b.canonical(manifest)
            b.require(
                self.bytes + len(raw) + 1024 <= self.maximum, "B2_PHASE_STORAGE_BUDGET"
            )
            io.write(self.root / "manifest.json", raw)
            return b.digest(manifest)

        h = self.writer.call(finish)
        # Both markers are mandatory; an interrupted release cannot be reopened.
        self.writer.call(lambda: io.write(self.root / "_COMMITTED", b""))
        self.writer.release({"manifest_sha256": h}, segment_seal=False)
        return reopen_phase(self.root, h)

    def abort(self) -> None:
        if self.writer.closed:
            return
        self.writer.abort()
        # Never close a descriptor under an uncertain still-running disk write.
        if not self.writer.thread.is_alive() and self.fd is not None:
            os.close(self.fd)
            self.fd = None


def reopen_phase(root: Path, expected_hash: str) -> Any:
    raw = io.read(root / "manifest.json")
    b.require(b.sha(raw).hex() == expected_hash, "B2_PHASE_HASH")
    m = io.metadata(raw)
    b.require(
        set(m)
        == {
            "schema_version",
            "scope",
            "result_sha256",
            "inputs_sha256",
            "comparison_sha256",
            "comparison_rows",
            "inventory",
        }
        and m["schema_version"] == "stage12_calibration_phase_output_b2_v1",
        "B2_PHASE_SCHEMA",
    )
    io.verify_inventory(
        root,
        m["inventory"],
        extra={
            "manifest.json",
            "_WRITER_RESERVED",
            "_WRITER_RELEASED.json",
            "_COMMITTED",
        },
    )
    b.require(
        io.read(root / "_COMMITTED", limit=0) == b""
        and io.metadata(io.read(root / "_WRITER_RELEASED.json"))
        == {"manifest_sha256": expected_hash},
        "B2_PHASE_UNSEALED",
    )
    result = b.parse(io.read(root / "result.json"), "stage12_calibration_result_b2_v1")
    b.require(
        b.digest(result) == m["result_sha256"]
        and result["population_scope"] == m["scope"]
        and b.sha(io.read(root / "inputs.json")).hex() == m["inputs_sha256"],
        "B2_PHASE_HASH",
    )
    b.require(
        s11.sha256_file(root / "comparisons.json")
        == m["comparison_sha256"]
        == result["comparison_inventory_sha256"],
        "B2_COMPARISON_HASH",
    )
    b.require(
        sum(1 for _ in journal.read_array(root / "comparisons.json"))
        == m["comparison_rows"],
        "B2_COMPARISON_COUNT",
    )
    return result


class CaptureReader:
    """Reopen original capture history before campaign closure or publication.

    This reader accepts completed or cleanly paused sealed segments through the
    existing recovery validator. It never dispatches, repairs, or resumes work.
    Caller-supplied authority and fresh accounted scratch remain mandatory.
    """

    def __init__(
        self, segment: Path, *, start: dict[str, Any], profile: dict[str, Any],
        plan: dict[str, Any], rules: pipeline.ResponseRules,
        control_adapters: dict[int, Any],
    ) -> None:
        self.segment, self.start, self.profile, self.plan = segment, start, profile, plan
        self.rules, self.control_adapters = rules, control_adapters

    def works(self) -> Any:
        return metadata.read_role(self.segment, "work.json", self.plan)

    def locate(self: ReceiptView, work: int, ordinal: int) -> Path:
        node: Path | None = self.segment
        found = None
        while node is not None:
            unit = node / "attempts" / f"{work:020d}_{ordinal:02d}"
            if unit.exists():
                b.require(found is None, "B2_DUPLICATE_RECEIPT")
                found = unit
            node = journal.predecessor_root(node)
        b.require(found is not None, "B2_RECEIPT_MISSING")
        assert found is not None
        return found

    def receipt(self: ReceiptView, work: dict[str, Any], event: dict[str, Any]) -> Any:
        unit = self.locate(work["work_id"], event["attempt"])
        b.require(
            b.sha(io.read(unit / "receipt.json")).hex()
            == event["receipt_inventory_sha256"],
            "B2_RECEIPT_HASH",
        )
        if work["kind"] == "DATA":
            return audit.reopen(unit, **self.rules.kwargs())[0]
        recipe = next(
            x
            for x in self.plan["control_recipes"]
            if x["recipe_id"] == work["recipe_id"]
        )
        return audit.report_control(
            unit, recipe, self.control_adapters[work["recipe_id"]]
        )

    def reopen(
        self, *, scratch: Path, authority: evidence.RecordAuthority,
        works: Callable[[], Iterable[dict[str, Any]]] | None = None,
    ) -> Any:
        return recovery.reopen(
            self.segment, self.start, self.profile, self.plan,
            works=self.works if works is None else works, verify_receipt=self.receipt,
            scratch=scratch, authority=authority,
        )


class CampaignReader(CaptureReader):
    """Exact local terminal receipt joins; no user-supplied observation algorithm."""

    def __init__(
        self, segment: Any, *, catalog: catalog_module.Catalog, rules: pipeline.ResponseRules, gate: Any, closure_hash: str, scratch: Path, control_adapters: Any
    ) -> None:
        self.segment, self.catalog, self.rules, self.gate = (
            segment,
            catalog,
            rules,
            gate,
        )
        self.control_adapters = control_adapters
        self.closure_hash, self.scratch = closure_hash, scratch
        self.counter = 0
        io.reserve(scratch)
        self.start = o.parse_selected(io.read(segment / "campaign_start.json"))
        self.plan = o.parse_selected(io.read(segment / "plan.json"))
        self.profile = o.parse_selected(io.read(segment / "profile.json"))
        self.contract = o.for_profile(self.profile)
        self.science = b.parse(
            io.read(segment / "scientific_start.json"),
            "stage12_campaign_provenance_b2_v1",
        )
        self.validate()
        self.db = catalog_module.connect(scratch / "index.sqlite")
        self.db.execute(
            "create table selected(q blob primary key,work integer,ordinal integer,receipt text)"
        )
        for work, ledger in zip_longest(
            self.works(), metadata.read_role(segment, "work_ledger.json", self.plan)
        ):
            b.require(
                work is not None
                and ledger is not None
                and work["work_id"] == ledger["work_id"]
                and ledger["state"] == "DURABLE_SUCCESS",
                "B2_WORK_TOTALITY",
            )
            assert work is not None
            assert ledger is not None
            if work["kind"] == "DATA":
                ordinal = ledger["charged_ordinals"][-1]
                unit = self.locate(work["work_id"], ordinal)
                self.db.execute(
                    "insert into selected values(?,?,?,?)",
                    (
                        bytes.fromhex(work["query_semantic_id"]),
                        work["work_id"],
                        ordinal,
                        b.sha(io.read(unit / "receipt.json")).hex(),
                    ),
                )
        self.db.commit()
        self.observation = cal.Observation(
            self.plan["workload_kind"],
            self.plan["result_limit"],
            self.plan["repetition"],
            self.plan["population_scope"],
            self.plan["window_plan_sha256"],
            self.db.execute("select count(*) from selected").fetchone()[0],
            o.manifest_digest(q.hex() for q in self.ids()),
            b.sha(io.read(segment / "snapshot.json")).hex(),
            closure_hash,
            b.digest(self.plan),
            self.read,
            self.ids,
            self.validate,
        )

    def validate(self) -> Any:
        self.counter += 1
        self.catalog.verify()
        result = self.reopen(
            scratch=self.scratch / ("verify_" + str(self.counter) + ".sqlite"),
            authority=self.gate,
        )
        b.require(
            result["snapshot"]["disposition"] == "COMPLETED", "B2_CAMPAIGN_INCOMPLETE"
        )
        node: Path | None = self.segment
        closures = []
        while node is not None:
            closures.append(
                self.contract.parse(
                    io.read(node / "snapshot.json"), self.contract.SNAPSHOT
                )["segment_closure_sha256"]
            )
            node = journal.predecessor_root(node)
        evidence.campaign_closure(
            self.gate.records,
            self.closure_hash,
            plan=self.plan,
            start=self.science,
            segments=list(reversed(closures)),
            authority=self.gate,
            population_scope=self.plan["population_scope"],
        )
        return result

    def ids(self) -> Generator[Any, None, None]:
        for (q,) in self.db.execute("select q from selected order by q"):
            yield q

    def read(self, q: Any) -> tuple[Any, ...]:
        row = self.db.execute(
            "select work,ordinal,receipt from selected where q=?", (q,)
        ).fetchone()
        b.require(row is not None, "B2_CALIBRATION_TOTALITY")
        assert row is not None
        unit = self.locate(row[0], row[1])
        b.require(
            b.sha(io.read(unit / "receipt.json")).hex() == row[2], "B2_RECEIPT_HASH"
        )
        receipt, projection, raw = audit.reopen(unit, **self.rules.kwargs())
        begin, work, science, admission = audit.context(unit)
        b.require(
            work["query_semantic_id"] == q.hex()
            and science == self.science
            and projection is not None
            and receipt["outcome"] in b.SUCCESS,
            "B2_RECEIPT_BINDING",
        )
        assert projection is not None
        return projection, raw

    def close(self) -> None:
        self.db.close()
