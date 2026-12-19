"""Explicit profile-only drilldown; timings overlap the unchanged v1 parents."""

from contextlib import contextmanager
from copy import deepcopy
import sys
import time

from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from typing import Any, Callable, Generator
    from . import s12_b2_lineage as lineage_module
    from . import s12a_profiling as profiling_module

from . import s12_b2_contract as b

VERSION = "stage12a_lookup_channel_work_v1"
SUMMARY_VERSION = "stage12a_disk_work_attribution_v1"
CATEGORIES = (
    "OBJECT_ACCESS",
    "LOOKUP_IDENTITY",
    "LOOKUP_INDEX",
    "LOOKUP_READ_DECODE",
    "POINT_FALLBACK",
    "MEMBER_STREAM",
    "CHANNEL_CANONICAL",
)


class Work:
    def __init__(self, owner: 'profiling_module.Recorder') -> None:
        self.owner = owner
        self.stack, self.bindings = [], []  # type: tuple[list[Any], list[Any]]
        self.object_scope: list[Any] | None = None
        self.operations = 0
        self.metrics = {
            name: dict(
                entered=0,
                returned=0,
                failed=0,
                inclusive_ns=0,
                exclusive_ns=0,
                max_ns=0,
                steps=0,
                items=0,
                closed_early=0,
                cleanup_steps=0,
                execute_calls=0,
                fetch_calls=0,
                arrow_batches=0,
                arrow_rows=0,
            )
            for name in CATEGORIES
        }

    def enabled(self) -> 'bool':
        return self.owner.context_started is not None and self.owner.reason is None

    @contextmanager
    def span(self, name: 'str', *, step: bool=False, closing: bool=False) -> 'Generator[Any, None, None]':
        bookkeeping = time.perf_counter_ns()
        if not closing:
            self.owner.check()
        now = self.owner.clock()
        with self.owner.lock:
            b.require(
                name in self.metrics and len(self.stack) < 64, "S12A_PROFILE_CATEGORY"
            )
            if not closing:
                if self.owner.operations >= self.owner.limits["max_operations"]:
                    from .s12a_profiling import ProfileStop

                    self.owner.request_stop("OPERATION_CAP")
                    raise ProfileStop(self.owner.reason)
                self.owner.operations += 1
                self.operations += 1
            metric = self.metrics[name]
            metric["steps" if step else "entered"] += 1
            if closing:
                metric["cleanup_steps"] += 1
            entry: list[Any] = [name, now, 0]
            self.stack.append(entry)
            self.owner.bookkeeping_ns += time.perf_counter_ns() - bookkeeping
        primary = None
        try:
            yield
        except BaseException as error:
            primary = error
            raise
        finally:
            try:
                bookkeeping = time.perf_counter_ns()
                duration = max(0, int((self.owner.clock() - now) * 1e9))
                with self.owner.lock:
                    b.require(self.stack.pop() is entry, "S12A_PROFILE_CATEGORY")
                    if not step:
                        metric["failed" if primary else "returned"] += 1
                    metric["inclusive_ns"] += duration
                    metric["exclusive_ns"] += max(0, duration - entry[2])
                    metric["max_ns"] = max(metric["max_ns"], duration)
                    if self.stack:
                        self.stack[-1][2] += duration
                    self.owner.bookkeeping_ns += time.perf_counter_ns() - bookkeeping
            except BaseException:
                if primary is None:
                    raise

    def event(self, field: 'str', amount: int=1) -> None:
        bookkeeping = time.perf_counter_ns()
        with self.owner.lock:
            if self.stack and field in {
                "execute_calls",
                "fetch_calls",
                "arrow_batches",
                "arrow_rows",
            }:
                self.metrics[self.stack[-1][0]][field] += amount
            self.owner.bookkeeping_ns += time.perf_counter_ns() - bookkeeping

    def wrap(self, name: 'str', function: 'Callable[..., Any]') -> 'Any':
        def call(*args: 'Any', **kwargs: 'Any') -> 'Any':
            if not self.enabled():
                return function(*args, **kwargs)
            with self.span(name):
                return function(*args, **kwargs)

        return call

    def material(self, function: 'Callable[..., Any]') -> 'Callable[..., Any]':
        def call(name: 'str', *args: 'Any', **kwargs: 'Any') -> 'Any':
            if name != "objects" or not self.enabled():
                return function(name, *args, **kwargs)
            with self.span("OBJECT_ACCESS"):
                b.require(self.object_scope is None, "S12A_PROFILE_CATEGORY")
                scope = self.object_scope = [None]
                try:
                    return function(name, *args, **kwargs)
                finally:
                    primary = sys.exc_info()[1]
                    self.object_scope = None
                    if scope[0] is not None:
                        try:
                            scope[0].__exit__(*sys.exc_info())
                        except BaseException:
                            if primary is None:
                                raise

        return call

    def get(self, function: 'Callable[..., Any]') -> 'Any':
        def call(*args: 'Any', **kwargs: 'Any') -> 'Any':
            value = function(*args, **kwargs)
            # An identity/index/decode failure never reaches this marker.
            if value is None and self.enabled() and self.object_scope is not None:
                cm = self.span("POINT_FALLBACK")
                cm.__enter__()
                self.object_scope[0] = cm
            return value

        return call

    def members(self, function: 'Callable[..., Any]') -> 'Any':
        def rows(*args: 'Any', **kwargs: 'Any') -> 'Generator[Any, None, None]':
            if not self.enabled():
                yield from function(*args, **kwargs)
                return
            stream = iter(function(*args, **kwargs))
            complete = failed = False
            with self.owner.lock:
                self.metrics["MEMBER_STREAM"]["entered"] += 1
            try:
                while True:
                    with self.span("MEMBER_STREAM", step=True):
                        try:
                            row = next(stream)
                        except StopIteration:
                            complete = True
                            with self.owner.lock:
                                self.metrics["MEMBER_STREAM"]["returned"] += 1
                            return
                    with self.owner.lock:
                        self.metrics["MEMBER_STREAM"]["items"] += 1
                    yield row
            except GeneratorExit:
                raise
            except BaseException:
                failed = True
                with self.owner.lock:
                    self.metrics["MEMBER_STREAM"]["failed"] += 1
                raise
            finally:
                primary = sys.exc_info()[1]
                started = False
                try:
                    with self.span(
                        "MEMBER_STREAM", step=True, closing=not self.enabled()
                    ):
                        started = True
                        stream.close()
                except BaseException:
                    if not started:
                        # A cap may refuse instrumentation; original cleanup
                        # still runs exactly once and retains the first error.
                        try:
                            stream.close()
                        except BaseException:
                            pass
                    if complete and started:
                        with self.owner.lock:
                            self.metrics["MEMBER_STREAM"]["failed"] += 1
                    if primary is None:
                        raise
                finally:
                    if not complete and not failed:
                        with self.owner.lock:
                            self.metrics["MEMBER_STREAM"]["closed_early"] += 1

        return rows

    def bind(self, obj: 'Any', name: 'str', function: 'Callable[..., Any]') -> None:
        self.bindings.append((obj, name, getattr(obj, name)))
        setattr(obj, name, function)

    def bind_projection(self, projection: 'lineage_module.LineageProjection') -> None:
        access = projection.access
        lookup = getattr(access, "object_lookup")
        b.require(lookup is not None, "S12A_PROFILE_CONFIGURATION")
        assert lookup is not None
        for name, category in (
            ("check", "LOOKUP_IDENTITY"),
            ("lower", "LOOKUP_INDEX"),
            ("material", "LOOKUP_READ_DECODE"),
        ):
            self.bind(lookup, name, self.wrap(category, getattr(lookup, name)))
        self.bind(lookup, "get_or_none", self.get(lookup.get_or_none))
        self.bind(access, "_material", self.material(access._material))
        self.bind(access, "members", self.members(access.members))

    def restore(self) -> None:
        failure = None
        while self.bindings:
            obj, name, value = self.bindings.pop()
            try:
                setattr(obj, name, value)
            except BaseException as error:
                if failure is None:
                    failure = error
        if failure is not None:
            raise failure

    def snapshot(self) -> 'Any':
        with self.owner.lock:
            now = self.owner.clock()
            return deepcopy(
                dict(
                    schema_version=VERSION,
                    timing="DETAIL_DRILLDOWN_OVERLAPS_V1_PARENTS_DO_NOT_ADD",
                    operations_scope="ACTIVE_SPANS_CHARGED_TO_V1_CAP_STOP_CLEANUP_TIMING_UNCHARGED",
                    identity_scope="CHECK_ENTRY_INCLUDES_FOUR_REAL_STATS_AND_COMPARISONS_ON_NORMAL_RETURN",
                    material_scope="SINGLE_RECORD_PREAD_AND_TYPED_DECODE_INCLUDES_CONSTANT_ENTRY_CHECKS",
                    member_scope="ENTERED_ITERATOR_RETURNED_ONLY_EOF_TIMED_NEXT_AND_CLOSE_STEPS_EXCLUDE_YIELDED_CONSUMER",
                    canonical_scope="SAME_TWO_CATALOG_CHANNEL_BODY_CALLS_WITH_UNCHANGED_ARGUMENTS",
                    elapsed_ns=self.owner.elapsed_ns(now),
                    operations_charged=self.operations,
                    metrics=self.metrics,
                    active=[
                        dict(category=name, elapsed_ns=max(0, int((now - start) * 1e9)))
                        for name, start, _ in self.stack
                    ],
                )
            )


def validate(value: 'Any') -> 'Any':
    """Pure closed scalar schema; does not authorize or perform an execution."""
    from .s12a_profiling import LIMITS

    fixed = dict(
        schema_version=VERSION,
        timing="DETAIL_DRILLDOWN_OVERLAPS_V1_PARENTS_DO_NOT_ADD",
        operations_scope="ACTIVE_SPANS_CHARGED_TO_V1_CAP_STOP_CLEANUP_TIMING_UNCHARGED",
        identity_scope="CHECK_ENTRY_INCLUDES_FOUR_REAL_STATS_AND_COMPARISONS_ON_NORMAL_RETURN",
        material_scope="SINGLE_RECORD_PREAD_AND_TYPED_DECODE_INCLUDES_CONSTANT_ENTRY_CHECKS",
        member_scope="ENTERED_ITERATOR_RETURNED_ONLY_EOF_TIMED_NEXT_AND_CLOSE_STEPS_EXCLUDE_YIELDED_CONSUMER",
        canonical_scope="SAME_TWO_CATALOG_CHANNEL_BODY_CALLS_WITH_UNCHANGED_ARGUMENTS",
    )

    def integer(x: 'Any') -> 'Any':
        return type(x) is int and 0 <= x < 2**63

    b.require(
        type(value) is dict
        and set(value)
        == set(fixed) | {"elapsed_ns", "operations_charged", "metrics", "active"}
        and all(value[key] == item for key, item in fixed.items())
        and integer(value["elapsed_ns"])
        and integer(value["operations_charged"])
        and value["operations_charged"] <= LIMITS["max_operations"]
        and type(value["metrics"]) is dict
        and set(value["metrics"]) == set(CATEGORIES)
        and type(value["active"]) is list
        and len(value["active"]) <= 64,
        "S12A_PROFILE_CATEGORY",
    )
    keys = {
        "entered",
        "returned",
        "failed",
        "inclusive_ns",
        "exclusive_ns",
        "max_ns",
        "steps",
        "items",
        "closed_early",
        "cleanup_steps",
        "execute_calls",
        "fetch_calls",
        "arrow_batches",
        "arrow_rows",
    }
    for name, metric in value["metrics"].items():
        b.require(
            type(metric) is dict
            and set(metric) == keys
            and all(integer(x) for x in metric.values())
            and metric["exclusive_ns"] <= metric["inclusive_ns"]
            and metric["max_ns"] <= metric["inclusive_ns"],
            "S12A_PROFILE_CATEGORY",
        )
        if name != "MEMBER_STREAM":
            b.require(
                metric["returned"] + metric["failed"] <= metric["entered"]
                and metric["steps"]
                == metric["items"]
                == metric["closed_early"]
                == metric["cleanup_steps"]
                == 0,
                "S12A_PROFILE_CATEGORY",
            )
    for item in value["active"]:
        b.require(
            type(item) is dict
            and set(item) == {"category", "elapsed_ns"}
            and item["category"] in CATEGORIES
            and integer(item["elapsed_ns"]),
            "S12A_PROFILE_CATEGORY",
        )
    members = value["metrics"]["MEMBER_STREAM"]
    b.require(
        members["cleanup_steps"] <= members["steps"]
        and members["items"] <= members["steps"]
        and value["operations_charged"]
        == sum(
            v["entered"] for k, v in value["metrics"].items() if k != "MEMBER_STREAM"
        )
        + members["steps"]
        - members["cleanup_steps"],
        "S12A_PROFILE_CATEGORY",
    )
    return value
