"""Cross-window checks on a successor to the independently verified final reader.

Never open a path or accept a real publication here. The registered Stage 12A
catalogue and live execution guard remain outside the synthetic consumer.
"""

from __future__ import annotations

from dataclasses import dataclass
from ..preprocessing.stages import s12_b2_contract as b2
from . import boundary
from .model import Receipt, Row, check, digest

OWNER = "61472f4bb860e2956e69a4b468e61e4b5ae887e33625b46d17748b639ca07eb3"
COMPLETION = "2cb6c1a2302a6598b8f0f8f1ee753fd0e10b2f72881e983b135cf43c7971a910"
DEVELOPMENT = (OWNER, COMPLETION, 35_000, 105_805)


@dataclass(frozen=True)
class FinalInput:
    """Expected pins for a fully drained R × K projection, including empty R."""

    scope: str
    population: tuple[str, str, int, int]
    publication: bytes
    evidence: bytes
    capabilities: bytes

    def verify(self, receipt: Receipt, requests: int, capabilities: Row) -> None:
        if self.scope != b2.SYNTHETIC:
            check(self.population == DEVELOPMENT, "ACCEPTED_12A_REQUIRED")
            check(False, "DEVELOPMENT_READER_DISABLED")
        b = receipt.binding
        check(
            receipt.domain == "SYNTHETIC" and b["projection_kind"] != boundary.FIXTURE,
            "B2_FINAL_ONLY",
        )
        boundary.check_binding(b)
        check(
            self.population
            == (
                b["catalog_sha256"],
                b["lineage_binding_sha256"],
                receipt.count,
                requests,
            )
            and 0 < receipt.count <= 100
            and 0 < requests <= 8,
            "INCOMPLETE_POPULATION",
        )
        check(
            digest(b) == self.publication and digest(receipt) == self.evidence,
            "FINAL_OR_WINDOW_CHANGED",
        )
        check(
            bool(capabilities) and digest(capabilities) == self.capabilities,
            "CAPABILITY_MISMATCH",
        )
