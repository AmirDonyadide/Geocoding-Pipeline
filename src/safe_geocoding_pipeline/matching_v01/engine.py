"""S14.2 gate order. Ranking selects a witness only after geographic resolution."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from typing import Callable

from ..scoring_v01.policy import CandidateScore
from . import authority, boundary, spatial
from .authority import A, S, P, L, R, PARENTS, positive, entity, parent
from .model import (
    BLOCKERS,
    DIRECT,
    LAYERS,
    REQUIRED,
    TARGETS,
    VERSION,
    Geography,
    Packet,
    Result,
    Row,
    check,
    key,
    ordered,
    ref,
    source_key,
)

MATCH = {
    A: "CIVIC_MATCH",
    S: "STREET_MATCH",
    P: "POSTCODE_MATCH",
    L: "LOCALITY_MATCH",
    R: "ADMIN_MATCH",
}
FIELD_REASON = {
    "SOURCE_CONFLICT": "SOURCE_CONFLICT",
    "CANDIDATE_CONFLICT": "IDENTITY_CONFLICT",
    "STRONG_CONTRADICTION": "COUNTRY_CONFLICT",
    "COMPATIBLE": "PARSER_ONLY",
    "MISSING_SOURCE": "MISSING_FIELD",
    "MISSING_CANDIDATE": "MISSING_FIELD",
    "DISAGREEMENT": "DISAGREEMENT",
    "NOT_COMPARABLE": "NOT_COMPARABLE",
}


@dataclass
class Test:
    target: str
    reasons: set[str] = field(default_factory=set)
    code: str | None = None
    sufficient: bool = False
    live: bool = False
    veto: bool = False
    contradiction: bool = False
    exact: str | None = None
    witness: bool = False

    def disposition(self) -> str:
        if self.witness:
            return "WITNESS"
        if self.sufficient:
            return "SUPPORT"
        if self.live:
            return "RIVAL"
        if self.veto:
            return "EXCLUDED"
        return "INSUFFICIENT"


@dataclass
class Hit:
    candidate: CandidateScore
    geo: Geography
    position: int
    tie: int
    evidence: list[Row]
    tests: dict[str, Test] = field(default_factory=dict)
    uncertainty: Row | None = None

    def assessment(self, item: Packet, terminal: str | None) -> Row:
        c = self.candidate
        tests = []
        for t, x in self.tests.items():
            value = x.exact or x.code
            tests.append(
                dict(
                    target=t,
                    disposition="NOT_EVALUATED" if terminal else x.disposition(),
                    entity=entity(item.authority.country, t, value) if value else None,
                    reasons=ordered(x.reasons),
                    evidence=self.evidence,
                )
            )
        return dict(
            **source_key(item.row.source),
            **key(c.key),
            query_semantic_id=c.semantic_id,
            score_position=self.position,
            evidence_tie_group=self.tie,
            response_sha256=c.feature["response_sha256"],
            raw_feature_sha256=c.feature["raw_feature_sha256"],
            tests=tests,
        )


def terminal(counts: Row) -> tuple[str | None, set[str]]:
    if not sum(counts.values()):
        return "NO_QUERY", {"NO_ELIGIBLE_QUERY"}
    failures = {
        code
        for name, code in (
            ("failed", "PROCESSING_FAILURE"),
            ("uncertain", "UNKNOWN_DELIVERY"),
            ("pending", "PENDING"),
        )
        if counts[name]
    }
    if failures:
        return ("FAILED" if counts["failed"] else "INCOMPLETE"), failures
    if not counts["returned"]:
        return "EMPTY", {"ZERO_RESULTS"}
    return None, set()


def attempted(c: CandidateScore) -> set[str]:
    layer = c.feature["layer"]
    return {
        t
        for t in LAYERS.get(layer, ())
        if DIRECT[t] == layer
        or (layer == "address" and t == S)
        or c.evidence[authority.FIELDS[t]]["candidate_present"]
    }


def evaluate(item: Packet, h: Hit, target: str, quarantine: bool) -> Test:
    c, g = h.candidate, h.geo
    a = item.authority
    fields = REQUIRED[target]
    x = Test(target)
    good = all(positive(c, f) for f in fields)
    x.live = good
    for f in fields:
        ev = c.evidence[f]
        if ev["state"] in FIELD_REASON:
            x.reasons.add(FIELD_REASON[ev["state"]])
        if ev["state"] == "MATCH" and not positive(c, f):
            x.reasons.add("CLAIM_REUSED")
    memberships = {s.target: s for s in g.scopes}
    scope = memberships.get(target)
    if (
        scope
        and scope.current(a.epoch)
        and scope.unique
        and scope.source_code == scope.feature_code
    ):
        x.code = scope.feature_code
    elif scope and not scope.current(a.epoch):
        x.reasons.add("TIME_UNRESOLVED")
    else:
        x.reasons.add("SCOPE_UNPROVEN")
    if not good:
        x.reasons.discard("SCOPE_UNPROVEN")
    if target in (A, S) and a.box_number and not a.street_supplied:
        x.reasons.add("BOX_ONLY")
        x.veto = True
        x.live = False
    if quarantine and DIRECT[target] == c.feature["layer"]:
        x.reasons.add("IDENTITY_CONFLICT")
        x.veto = True
        x.contradiction = True
    for exclusion in g.exclusions:
        affected = {exclusion.target}
        if exclusion.target == P:
            affected.add(A)
        if exclusion.target == R:
            affected.update((L, S, A))
        if target in affected or exclusion.target in PARENTS[target]:
            x.veto = True
            x.live = False
            x.contradiction = all(
                positive(c, f) for f in REQUIRED[exclusion.target][:-1]
            )
            x.reasons.add(exclusion.reason)
    if g.required_region and target in (L, S, A):
        region = memberships.get(R)
        if not (
            region
            and region.source_code == region.feature_code == g.required_region
            and positive(c, "admin")
            and region.current(a.epoch)
        ):
            x.reasons.add(
                "PARENT_CONFLICT"
                if region and region.feature_code != g.required_region
                else "SCOPE_UNPROVEN"
            )
            x.veto = True
    if target in (L, S, A) and c.evidence["admin"]["state"] in (
        "DISAGREEMENT",
        "SOURCE_CONFLICT",
    ):
        x.veto = True
        x.reasons.add(
            "SOURCE_CONFLICT"
            if c.evidence["admin"]["state"] == "SOURCE_CONFLICT"
            else "DISAGREEMENT"
        )
    if target == A:
        if (
            c.evidence["postcode"]["state"] in ("DISAGREEMENT", "SOURCE_CONFLICT")
            and not g.postal_change
        ):
            x.veto = True
            x.reasons.add(
                "SOURCE_CONFLICT"
                if c.evidence["postcode"]["state"] == "SOURCE_CONFLICT"
                else "DISAGREEMENT"
            )
        if g.record not in ("OBSERVED", "INTERPOLATED"):
            x.veto = True
            x.reasons.add(
                {"CENTROID": "CENTROID", "FALLBACK": "FALLBACK_METHOD"}.get(
                    g.record, "METHOD_UNKNOWN"
                )
            )
        if g.record == "INTERPOLATED":
            x.reasons.add("INTERPOLATION")
        if g.unit == "ESSENTIAL_UNRESOLVED":
            x.veto = True
            x.reasons.add("UNIT_UNRESOLVED")
        if good and not authority.civic_designation(
            a.country, c.values["house"], g.range_verified
        ):
            x.reasons.add("SCOPE_UNPROVEN")
            x.veto = True
    if target == S and not c.evidence["house"]["source_present"]:
        x.reasons.add("MISSING_FIELD")
    if g.record == "CENTROID":
        x.reasons.add("CENTROID")
    x.sufficient = good and x.code is not None and not x.veto
    if x.sufficient:
        x.reasons.add(MATCH[target])
        if target == A:
            if (
                g.record == "OBSERVED"
                and g.exact_key
                and g.unit in ("NONE", "RESOLVED")
            ):
                x.exact = g.exact_key
                x.reasons.add("EXACT_MATCH")
            else:
                x.reasons.add("EXACT_UNPROVEN")
                if g.unit == "COMMON_ONLY":
                    x.reasons.add("TARGET_AMBIGUOUS")
    return x


def classify(
    item: Packet,
    hits: list[Hit],
    reasons: set[str],
    quarantine: Callable[[CandidateScore], bool],
) -> tuple[set[str], bool]:
    attempts = {alt.target for alt in item.authority.alternatives}
    rejected_country = False
    compatible = False
    review = False
    for h in hits:
        c = h.candidate
        f = c.feature
        targets = attempted(c)
        attempts.update(targets)
        country = c.evidence["country"]["state"]
        if positive(c, "country") and item.authority.country is None:
            h.tests["ALL"] = Test("ALL", {"SCOPE_UNPROVEN"})
            reasons.add("SCOPE_UNPROVEN")
            compatible = True
            continue
        if not positive(c, "country") or item.authority.country != c.values["country"]:
            code = (
                FIELD_REASON.get(country, "COUNTRY_UNKNOWN")
                if country in ("STRONG_CONTRADICTION", "SOURCE_CONFLICT")
                else "COUNTRY_UNKNOWN"
            )
            rejected_country |= code == "COUNTRY_CONFLICT"
            review |= code == "SOURCE_CONFLICT"
            h.tests["ALL"] = Test("ALL", {code}, veto=True)
            reasons.add(code)
            continue
        compatible = True
        if not targets:
            h.tests["ALL"] = Test("ALL", {"INELIGIBLE_LAYER"}, veto=True)
            continue
        quarantined = quarantine(c)
        for t in TARGETS:
            if t not in targets:
                continue
            x = evaluate(item, h, t, quarantined)
            h.tests[t] = x
            if x.reasons & {"SOURCE_CONFLICT", "UNIT_UNRESOLVED", "TARGET_AMBIGUOUS"}:
                review = True
            if quarantined and DIRECT[t] == f["layer"]:
                review = True
            if (
                x.reasons & {"PARENT_CONFLICT", "IDENTITY_CONFLICT"}
                and not x.contradiction
            ):
                review = True
    if rejected_country and not compatible:
        review = True
    if all(
        "ALL" in h.tests and "INELIGIBLE_LAYER" in h.tests["ALL"].reasons for h in hits
    ):
        reasons.add("INELIGIBLE_LAYER")
    return attempts, review


def resolve(
    item: Packet, hits: list[Hit], reasons: set[str]
) -> tuple[dict[str, list[Hit]], bool]:
    """Collect live keys before selecting any tier. Eliminate conflicts simultaneously."""
    live: dict[str, set[str | None]] = {t: set() for t in TARGETS}
    supported: dict[str, list[Hit]] = {t: [] for t in TARGETS}
    postal: dict[str, set[str]] = {}
    review = False
    for h in hits:
        for t, x in h.tests.items():
            if t == "ALL":
                continue
            if x.sufficient:
                supported[t].append(h)
            if x.live:
                live[t].add(x.code)
                for ancestor in PARENTS[t]:
                    # A lost finer key need not erase a directly resolved parent.
                    inherited = (
                        parent(x.code, ancestor)
                        if x.code
                        else (h.tests[ancestor].code if ancestor in h.tests else None)
                    )
                    live[ancestor].add(inherited)
                if h.geo.required_region and t in (L, S, A):
                    live[R].add(h.geo.required_region)
                if t == A and x.code:
                    assigned = h.geo.postal_assignment
                    if assigned:
                        postal.setdefault(x.code, set()).add(assigned)
    for alt in item.authority.alternatives:
        live[alt.target].update(alt.codes)
        for t in PARENTS[alt.target]:
            live[t].update(parent(value, t) for value in alt.codes)
        for t, value in alt.parents:
            live[t].add(value)
            if t == P and alt.target == A:
                for civic in alt.codes:
                    postal.setdefault(civic, set()).add(value)
        reasons.add(
            {"UNIT": "UNIT_UNRESOLVED", "VINTAGE": "TIME_UNRESOLVED"}.get(
                alt.fork, "DISTINCT_ALTERNATIVES"
            )
        )
        review = True
    blocked = set()
    for t, keys in live.items():
        if len(keys) > 1:
            blocked.add(t)
            review = True
            reasons.add("DISTINCT_ALTERNATIVES")
        if not supported[t] and any(
            t in h.tests and h.tests[t].contradiction for h in hits
        ):
            review = True
        if None in keys or not supported[t]:
            blocked.add(t)
    if supported[P]:
        p = supported[P][0].tests[P].code
        if len(live[A]) > 1 and any(not k or postal.get(k) != {p} for k in live[A]):
            blocked.add(P)
            reasons.add("SCOPE_UNPROVEN")
        elif len(live[A]) == 1:
            only_civic = next(iter(live[A]))
            if only_civic and postal.get(only_civic) and postal[only_civic] != {p}:
                blocked.update((A, P))
                reasons.add("POSTAL_CONFLICT")
                review = True
    for t in (L, S, A):
        if (
            any(
                t in h.tests and h.tests[t].live and h.geo.required_region for h in hits
            )
            and R in blocked
        ):
            blocked.add(t)
        if blocked.intersection(PARENTS[t]):
            blocked.add(t)
    for t in blocked:
        for h in supported[t]:
            h.tests[t].reasons.add(
                "DISTINCT_ALTERNATIVES" if len(live[t]) > 1 else "SCOPE_UNPROVEN"
            )
    survivors = {t: supported[t] for t in TARGETS if t not in blocked}
    return survivors, review


def select_address(
    item: Packet,
    hits: list[Hit],
    eligible: list[Hit],
    domain: str,
    reuse: Callable[[CandidateScore], tuple[bool, Row]],
    reasons: set[str],
) -> tuple[Hit, bool, bool]:
    first = eligible[0]
    contenders = [h for h in hits if A in h.tests and h.tests[A].live]
    exact = {h.tests[A].exact for h in contenders if h.tests[A].exact}
    if len(exact) > 1 or any(
        h.geo.unit in ("COMMON_ONLY", "ESSENTIAL_UNRESOLVED") for h in contenders
    ):
        reasons.add("TARGET_AMBIGUOUS")
        for h in eligible:
            test = h.tests[A]
            test.exact = None
            test.reasons.discard("EXACT_MATCH")
            test.reasons.update(("EXACT_UNPROVEN", "TARGET_AMBIGUOUS"))
        return first, False, True
    resolved = [h for h in eligible if h.tests[A].exact]
    if not resolved:
        return first, False, False
    first = resolved[0]
    conflicts = set()
    positions = [
        (h.candidate, h.geo)
        for h in contenders
        if h.geo.record not in ("INTERPOLATED", "FALLBACK", "CENTROID")
    ]
    controls = [control for _, geo in positions for control in geo.controls]
    if (
        len({name for control in controls for name in control.entrances}) > 1
        or len({control.method for control in controls}) > 1
        or any(control.target != first.tests[A].exact for control in controls)
        or any(
            geo.exact_key and geo.exact_key != first.tests[A].exact
            for _, geo in positions
        )
    ):
        conflicts.add("TARGET_AMBIGUOUS")
    if spatial.competing(positions, item.authority.epoch):
        conflicts.add("SPATIAL_CONFLICT")
    for candidate, geo in positions:
        if geo.controls:
            problems, _ = spatial.point_test(
                candidate, geo, item.authority.epoch, first.evidence[0]
            )
            conflicts.update(
                problems
                & {"SPATIAL_CONFLICT", "BOUNDARY_UNCERTAIN", "TARGET_AMBIGUOUS"}
            )
    for h in resolved:
        c = h.candidate
        blocked, group = reuse(c)
        h.evidence.append(group)
        if blocked:
            conflicts.add("SPATIAL_CONFLICT")
        errors, u = spatial.point_test(c, h.geo, item.authority.epoch, h.evidence[0])
        h.tests[A].reasons.update(errors)
        conflicts.update(
            errors.intersection(
                {"SPATIAL_CONFLICT", "BOUNDARY_UNCERTAIN", "TARGET_AMBIGUOUS"}
            )
        )
        if not errors and domain == "SYNTHETIC":
            h.uncertainty = u
    if conflicts:
        reasons.update(conflicts)
        for h in resolved:
            h.uncertainty = None
            h.tests[A].reasons.update(conflicts)
        return first, True, True
    return next((h for h in resolved if h.uncertainty), first), True, False


def decide(
    item: Packet,
    domain: str,
    reuse: Callable[[CandidateScore], tuple[bool, Row]],
    input_asset: bytes,
    score_asset: bytes,
    quarantine: Callable[[CandidateScore], bool],
) -> Result:
    check(domain in ("SYNTHETIC", "DIAGNOSTIC"), "DOMAIN")
    source = item.row.source
    r = source_key(source)
    score = item.row.score
    counts = boundary.counts(item.row)
    status, reasons = terminal(counts)
    agreement = dict(
        zip(
            ("shared", "common", "distinct", "insufficient"),
            (score.agreements.get(name, 0) for name in boundary.AGREEMENT),
            strict=True,
        )
    )
    geo = dict(item.authority.by_feature)
    hits = []
    ties: Counter[tuple[int, ...]] = Counter()
    for position, c in enumerate(score.candidates, 1):
        ties[c.score] += 1
        h = Hit(
            c,
            geo.get(c.key, Geography()),
            position,
            len(ties),
            [
                ref(input_asset, "authority", (*item.r, *c.key)),
                ref(score_asset, "score", (*item.r, *c.key)),
            ],
        )
        if status:
            h.tests["ALL"] = Test("ALL", reasons.copy())
        hits.append(h)
    decision = dict(
        **r,
        id=source["id"],
        source_file_sha256=source["source_file_sha256"],
        decision_status=status or "ABSTAINED",
        granularity="UNRESOLVED",
        selected_entity=None,
        selected_representation=None,
        selected_query_semantic_id=None,
        selected_request_execution_id=None,
        pelias_rank=None,
        score_position=None,
        evidence_tie_group=None,
        request_counts=counts,
        candidate_count=len(hits),
        agreement=agreement,
        manual_review=False,
        geometry_class="NONE",
        longitude=None,
        latitude=None,
        uncertainty=None,
        point_usable=False,
        policy_version=VERSION,
    )
    scopes: list[Row] = []
    if not status:
        for k, reason in (
            ("shared", "SHARED_REQUEST"),
            ("common", "QUERY_AGREEMENT"),
            ("distinct", "QUERY_DIVERGENCE"),
        ):
            if agreement[k]:
                reasons.add(reason)
        if any(n > 1 for n in ties.values()):
            reasons.add("EVIDENCE_TIE")
        if any(
            w["reason"]
            in ("INDEPENDENT_ANCESTRY_UNVERIFIED", "WITNESS_ALREADY_USED_AS_ANCHOR")
            for h in hits
            for f in h.candidate.evidence.values()
            for w in f["reference_comparisons"]
        ):
            reasons.add("DEPENDENT_EVIDENCE")
        attempts, review = classify(item, hits, reasons, quarantine)
        survivors, rival = resolve(item, hits, reasons)
        review |= rival
        primary = next(iter(survivors), None)
        for t, eligible in survivors.items():
            winner = eligible[0]
            tier = t
            flags = set()
            if len(eligible) > 1:
                flags.add("SAME_ENTITY")
            if t == A:
                winner, is_exact, spatial_review = select_address(
                    item, hits, eligible, domain, reuse, reasons
                )
                review |= spatial_review
                tier = "EXACT_ADDRESS" if is_exact else "STREET_ADDRESS"
                flags.add("EXACT_MATCH" if is_exact else "CIVIC_MATCH")
            else:
                flags.add(MATCH[t])
            test = winner.tests[t]
            test.witness = True
            value = test.exact if tier == "EXACT_ADDRESS" else test.code
            assert value is not None
            target = entity(item.authority.country, t, value)
            c = winner.candidate
            if t == primary:
                if (
                    (A in attempts and t != A)
                    or (S in attempts and t in (P, L, R))
                    or (L in attempts and t == R)
                ):
                    flags.add("FALLBACK")
                if winner.position > 1:
                    flags.add("BYPASS")
                roles = {
                    link["representation"]
                    for link in item.row.links
                    if link["request_execution_id"] == c.key[0]
                }
                decision.update(
                    decision_status="ACCEPTED",
                    granularity=tier,
                    selected_entity=target,
                    selected_representation="BOTH"
                    if len(roles) == 2
                    else next(iter(roles)),
                    selected_query_semantic_id=c.semantic_id,
                    selected_request_execution_id=c.key[0],
                    pelias_rank=c.key[1],
                    score_position=winner.position,
                    evidence_tie_group=winner.tie,
                    geometry_class=spatial.geometry(c, winner.geo),
                )
                if winner.uncertainty is not None:
                    check(
                        tier == "EXACT_ADDRESS" and domain == "SYNTHETIC",
                        "POINT_RELEASE",
                    )
                    x, y = spatial.coords(c)
                    decision.update(
                        longitude=x,
                        latitude=y,
                        uncertainty=winner.uncertainty,
                        point_usable=True,
                    )
                    flags.add("POINT_VERIFIED")
            reasons.update(flags)
            reasons.update(
                test.reasons - {"EXACT_MATCH"}
                if tier == "STREET_ADDRESS"
                else test.reasons
            )
            scopes.append(
                dict(
                    **r,
                    target=t,
                    granularity=tier,
                    entity=target,
                    witness=key(c.key),
                    basis="DIRECT" if c.feature["layer"] == DIRECT[t] else "COMPONENT",
                    reasons=ordered(flags),
                    evidence=winner.evidence,
                )
            )
        decision["manual_review"] = review
        for h in hits:
            for t, assessment in h.tests.items():
                if t not in survivors:
                    reasons.update(
                        assessment.reasons - set(MATCH.values()) - {"EXACT_MATCH"}
                    )
        if primary is None and any("ALL" not in hit.tests for hit in hits):
            # A global veto on one hit is not the decisive row cause when
            # country-compatible eligible features reached competition.
            reasons.difference_update(
                {"COUNTRY_CONFLICT", "COUNTRY_UNKNOWN", "INELIGIBLE_LAYER"}
            )
        if primary is None and not reasons.intersection(
            set(BLOCKERS) - {"SCOPE_UNPROVEN"}
        ):
            reasons.add("INSUFFICIENT_SUPPORT")
    if decision["point_usable"]:
        for h in hits:
            if h.uncertainty and h.position == decision["score_position"]:
                h.tests[A].reasons.add("POINT_VERIFIED")
    decision["reasons"] = ordered(reasons)
    decision["abstention_reason"] = (
        None if scopes else next(x for x in BLOCKERS if x in reasons)
    )
    return Result(decision, scopes, [h.assessment(item, status) for h in hits])
