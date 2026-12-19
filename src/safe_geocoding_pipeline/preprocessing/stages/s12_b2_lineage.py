"""Concrete bounded Stage8/9 occurrence/witness projection for Stage12.

Consumes exact accepted artifacts through their existing guarded readers. It
never opens HOLDOUT, reruns reference questions, invents aliases or maps an
arbitrary source region to admin1. Unknown interpretation stays unevaluable.
"""

from typing import Any, Callable, Generator, TYPE_CHECKING
from safe_geocoding_pipeline.preprocessing.stages import s09_reference_input
from safe_geocoding_pipeline.preprocessing.stages import s09_reference_io
from safe_geocoding_pipeline.preprocessing.stages import s10_query_contract
import os
from pathlib import Path
import duckdb
import stat
import sys

if TYPE_CHECKING:
    from . import s12_public_operations as public

from . import s12_b2_contract as b
from . import s12_b2_allocation_limits as limits
from . import s12_storage as io
from . import s10_query_contract as _export_s10
from . import s10_query_input as _export_inputs
from . import s10_query_contexts as contexts
from . import s10_query_transliteration as unicode16
from . import s09_reference_contract as s9
from . import s11_semantic_io as sqlio
s10 = _export_s10
inputs = _export_inputs


def shape_bytes(row: 'Any') -> 'bytes':
    def convert(x: 'Any') -> 'Any':
        if isinstance(x, bytes):
            return {"bytes": x.hex()}
        if isinstance(x, dict):
            return {k: convert(v) for k, v in x.items()}
        if isinstance(x, (tuple, list)):
            return [convert(v) for v in x]
        return x

    return b.canonical(convert(row))


_PRODUCTION_CONSTRUCTION = object()
_TEST_CONSTRUCTION = object()


class _PointReferenceAccess(contexts.ReferenceAccess):
    """12A read-only owner: prepared scalar misses, unchanged bounded caches."""

    _keys = {
        "registry": "reference_version_id",
        "capabilities": "capability_id",
        "objects": "reference_object_id",
    }

    def __init__(self, db: 'Any') -> None:
        super().__init__(db)
        self.point: Any = None
        self.prepared_points: 'set[Any]' = set()
        self.object_lookup = None
        self.hot_path = False

    def close(self) -> None:
        point, self.point = self.point, None
        lookup, self.object_lookup = self.object_lookup, None
        self.prepared_points.clear()
        failure = None
        for item in (point, lookup):
            if item is not None:
                try:
                    item.close()
                except BaseException as error:
                    if failure is None:
                        failure = error
        if failure is not None:
            raise failure

    def _material(self, name: 'str', key: 'Any', identifier: 'bytes') -> 'Any':
        b.require(
            self.prepared is None and self._keys.get(name) == key,
            "B2_REFERENCE_LOOKUP_SCOPE",
        )
        s10_query_contract.require(
            type(identifier) is bytes and len(identifier) == 32,
            "STAGE10_EXACT_KEY_CARDINALITY_INVALID",
        )
        cache_key = name.encode() + identifier
        material = self.cache.get(cache_key)
        if material is None:
            try:
                if name == "objects" and self.object_lookup is not None:
                    material = self.object_lookup.get_or_none(identifier)
                if material is not None:
                    self.cache.put(cache_key, material, len(material[1]) * 2)
                    return material
                if self.point is None:
                    self.point = self.db.cursor()
                statement = "b2_point_" + name
                if name not in self.prepared_points:
                    self.point.execute(
                        f"PREPARE {statement} AS SELECT * FROM stage10_{name} WHERE {key}=$1"
                    )
                    self.prepared_points.add(name)
                # EXECUTE cannot bind a DB-API placeholder. Bytes.hex emits only
                # hex digits: the exact BLOB stays private and cannot inject SQL.
                result = self.point.execute(
                    f"EXECUTE {statement}(from_hex('{identifier.hex()}'))"
                )
                columns = [column[0] for column in result.description]
                row, extra = result.fetchone(), result.fetchone()
                s10_query_contract.require(
                    row is not None and extra is None,
                    "STAGE10_EXACT_KEY_CARDINALITY_INVALID",
                )
                record = dict(zip(columns, row))
                relation = {
                    "registry": "reference_registry",
                    "capabilities": "reference_capability",
                    "objects": "reference_object",
                }[name]
                payload = contexts.encoded(
                    s10_query_contract.ordered_values(
                        record, contexts.reference_schema(relation)
                    )
                )
                material = record, payload
                self.cache.put(cache_key, material, len(payload) * 2)
            except BaseException:
                try:
                    self.close()
                except BaseException:
                    pass
                raise
        return material[0], material[1]

    def members(self, identifier: 'bytes') -> 'Generator[Any, None, None]':
        if not self.hot_path or self.prepared is not None:
            yield from super().members(identifier)
            return
        cached = self.member_cache.get(identifier)
        if cached is not None:
            yield from cached
            return
        from . import s12a_hot_path as hot

        count = hot.batch_size(self.db, identifier)
        if count is None:
            yield from super().members(identifier)
            return
        saved, size = [], 0  # type: tuple[list[Any] | None, int]
        stream = hot.typed_members(self.db, identifier, count)
        try:
            for row in stream:
                if saved is not None:
                    size += 1024 + len(
                        contexts.encoded(
                            s10_query_contract.ordered_values(
                                row, contexts.reference_schema("reference_match_member")
                            )
                        )
                    )
                    if 1024 + 8 * size > self.member_cache.limit:
                        saved = None
                    else:
                        saved.append(row)
                yield row
            if saved is not None:
                self.member_cache.put(identifier, tuple(saved), size)
        finally:
            primary = sys.exc_info()[1]
            try:
                stream.close()
            except BaseException:
                if primary is None:
                    raise


class LineageProjection:
    _public_object_validation: Any
    @classmethod
    def synthetic(cls, accepted: 'Any', **kwargs: 'Any') -> 'Any':
        b.require(
            accepted.binding == {"SYNTHETIC_ONLY": True},
            "B2_SYNTHETIC_LINEAGE_REQUIRED",
        )
        return cls(accepted, _construction=_TEST_CONSTRUCTION, **kwargs)

    @classmethod
    def open(
        cls,
        *,
        stage08_root: 'Path',
        stage09_root: 'Path',
        stage06_root: 'Path',
        scratch: 'Path',
        memory_bytes: 'int',
        authority: 'public.Authority',
        interpretation: 'dict[str, Any]',
        interpretation_sha256: 'str',
        progress: 'Callable[..., Any] | None'=None,
        public_object_validation: 'Any'=None,
    ) -> 'Any':
        authority.require(
            "protected_lineage_input", interpretation_sha256, interpretation
        )
        if public_object_validation is not None:
            from .s12a_public_object_validation import PublicObjectValidation

            b.require(
                type(public_object_validation) is PublicObjectValidation
                and not public_object_validation._synthetic
                and public_object_validation._reader is inputs.consume_inputs
                and not public_object_validation._active
                and not public_object_validation._closed
                and not public_object_validation._poisoned,
                "S12A_PUBLIC_OBJECT_STATE",
            )

        # Existing consume_inputs enforces Goethe/DEVELOPMENT and all accepted identities.
        pass_number = 0

        def reload() -> 'Any':
            nonlocal pass_number
            try:
                if progress is not None:
                    pass_number += 1
                    progress(f"ACCEPTED_INPUT_PASS_{pass_number}_BEGIN")
                consumer = (
                    inputs.consume_inputs
                    if public_object_validation is None
                    else public_object_validation.consume
                )
                result = consumer(stage08_root, stage09_root, stage06_root)
                if progress is not None:
                    progress(f"ACCEPTED_INPUT_PASS_{pass_number}_END")
                return result
            except BaseException:
                if public_object_validation is not None:
                    try:
                        public_object_validation.invalidate()
                    except BaseException:
                        pass
                raise

        try:
            accepted = reload()
            result = cls(
                accepted,
                _construction=_PRODUCTION_CONSTRUCTION,
                scratch=scratch,
                memory_bytes=memory_bytes,
                reload_accepted=reload,
                authority=authority,
                interpretation=interpretation,
                interpretation_sha256=interpretation_sha256,
                progress=progress,
            )
            if public_object_validation is not None:
                result._public_object_validation = public_object_validation
            return result
        except BaseException:
            if public_object_validation is not None:
                try:
                    public_object_validation.invalidate()
                except BaseException:
                    pass
            raise

    def __init__(
        self,
        accepted: 'Any',
        *,
        scratch: 'Path',
        memory_bytes: 'int',
        reload_accepted: 'Callable[..., Any]',
        authority: 'public.Authority',
        interpretation: 'dict[str, Any]',
        interpretation_sha256: 'str',
        _construction: 'Any',
        progress: 'Callable[..., Any] | None'=None,
    ) -> None:
        b.require(
            _construction is _PRODUCTION_CONSTRUCTION
            or _construction is _TEST_CONSTRUCTION,
            "B2_LINEAGE_CONSTRUCTION",
        )
        self.progress = progress
        if progress is not None:
            progress("LINEAGE_CTOR_BEGIN")
        self.population_scope = (
            b.DEVELOPMENT if _construction is _PRODUCTION_CONSTRUCTION else b.SYNTHETIC
        )
        self.accepted = accepted
        if self.population_scope == b.DEVELOPMENT:
            self.assert_accepted_chain()
        b.require(
            set(interpretation)
            == {"country_namespace", "candidate_levels", "source_levels"},
            "B2_INTERPRETATION_FIELDS",
        )
        b.require(
            interpretation["country_namespace"]
            in ("ISO_ALPHA2", "ISO_ALPHA3", "UNKNOWN"),
            "B2_COUNTRY_NAMESPACE",
        )
        allowed = {"locality", "localadmin", "county", "region", "macroregion"}
        b.require(
            set(interpretation["candidate_levels"]) == allowed
            and set(interpretation["source_levels"]) == {"city", "region"},
            "B2_INTERPRETATION_FIELDS",
        )
        b.require(
            all(
                type(x) is str and x
                for x in [
                    *interpretation["candidate_levels"].values(),
                    *interpretation["source_levels"].values(),
                ]
            ),
            "B2_INTERPRETATION_FIELDS",
        )
        b.require(
            b.digest(interpretation) == interpretation_sha256, "B2_INTERPRETATION_HASH"
        )
        authority.require(
            "witness_interpretation", interpretation_sha256, interpretation
        )
        self.accepted, self.reload, self.interpretation = (
            accepted,
            reload_accepted,
            interpretation,
        )
        self.binding = {
            "accepted_input_sha256": accepted.identifier.hex(),
            "interpretation_sha256": interpretation_sha256,
            "algorithm": "stage12_accepted_lineage_projection_b2_v1",
        }
        self.binding_sha256 = b.digest(self.binding)
        io.reserve(scratch)
        b.uint(memory_bytes, True)
        self.db = limits.duck_connect(
            sqlio.connect, scratch, memory=str(memory_bytes) + "B", threads=1
        )
        accepted.register_views(self.db)
        # Explicit external keyed tables; no full reference object collection.
        for name, source, key in [
            ("registry", "reference_registry", "reference_version_id"),
            ("capabilities", "reference_capability", "capability_id"),
            ("objects", "reference_object", "reference_object_id"),
            ("members", "reference_match_member", "match_set_id"),
        ]:
            if progress is not None:
                progress("LINEAGE_REFERENCE_" + name.upper() + "_BEGIN")
            self.db.execute(
                f"create table stage10_{name} as select * from {source} order by {key}"
            )
            self.db.execute(f"create index b2_{name}_key on stage10_{name}({key})")
            if progress is not None:
                progress("LINEAGE_REFERENCE_" + name.upper() + "_END")
        self.access = contexts.ReferenceAccess(self.db)
        if progress is not None:
            progress("LINEAGE_EVIDENCE_BEGIN")
        self.db.execute(
            "create table b2_evidence as select * from candidate_reference_evidence order by stage06_exact_candidate_id,stable_source_row_id_v1,evidence_id"
        )
        self.db.execute(
            "create index b2_evidence_key on b2_evidence(stage06_exact_candidate_id,stable_source_row_id_v1)"
        )
        if progress is not None:
            progress("LINEAGE_EVIDENCE_END")
            progress("LINEAGE_SOURCE_RELATIONS_BEGIN")
        self.validate_source_relations()
        if progress is not None:
            progress("LINEAGE_SOURCE_RELATIONS_END")
            progress("LINEAGE_OCCURRENCES_BEGIN")
        self.db.execute(
            "create table b2_occurrences as select o.*,s as source,l as lines from stage08_occurrence o join source_candidate_map s using(stable_source_row_id_v1) join stage06_row_map l using(stable_source_row_id_v1)"
        )
        b.require(
            self.db.execute("select count(*) from b2_occurrences").fetchone()[0]
            == self.db.execute("select count(*) from stage08_occurrence").fetchone()[0],
            "B2_LINEAGE_TOTALITY",
        )
        if progress is not None:
            progress("LINEAGE_OCCURRENCES_END")
        self.validate()
        if progress is not None:
            progress("LINEAGE_CTOR_END")

    def validate_source_relations(self) -> None:
        """Check source population before any occurrence/query inner join.

        Accepted source rows without a representation remain in this population.
        The expected occurrence relation is reconstructed only from the accepted
        representation slots; no query outcome selects a source row or role.
        """
        checks = (
            "select count(*) from (select stable_source_row_id_v1 from source_candidate_map group by 1 having count(*)<>1)",
            "select count(*) from (select stable_source_row_id_v1 from stage06_row_map group by 1 having count(*)<>1)",
            "select count(*) from source_candidate_map s full outer join stage06_row_map l using(stable_source_row_id_v1) where s.stable_source_row_id_v1 is null or l.stable_source_row_id_v1 is null or s.stage06_standard_exact_candidate_id is distinct from l.stage06_standard_exact_candidate_id or s.stage06_native_exact_candidate_id is distinct from l.stage06_native_exact_candidate_id",
            "select count(*) from source_candidate_map where (stage08_standard_representation_status='PRESENT') is distinct from (stage06_standard_exact_candidate_id is not null) or (stage08_native_representation_status='PRESENT') is distinct from (stage06_native_exact_candidate_id is not null)",
        )
        for query in checks:
            b.require(self.db.execute(query).fetchone() == (0,), "B2_SOURCE_POPULATION")
        expected = """select stable_source_row_id_v1,'STANDARD' as stage08_representation,
            stage06_standard_exact_candidate_id as stage06_exact_candidate_id
            from source_candidate_map where stage08_standard_representation_status='PRESENT'
            union all select stable_source_row_id_v1,'NATIVE',stage06_native_exact_candidate_id
            from source_candidate_map where stage08_native_representation_status='PRESENT'"""
        actual = "select stable_source_row_id_v1,stage08_representation,stage06_exact_candidate_id from stage08_occurrence"
        for left, right in ((actual, expected), (expected, actual)):
            b.require(
                self.db.execute(
                    f"select count(*) from (({left}) except all ({right}))"
                ).fetchone()
                == (0,),
                "B2_OCCURRENCE_TOTALITY",
            )
        b.require(
            self.db.execute(
                "select count(*) from (select stable_source_row_id_v1,stage08_representation from stage08_occurrence group by all having count(*)<>1)"
            ).fetchone()
            == (0,),
            "B2_OCCURRENCE_TOTALITY",
        )
        if self.population_scope == b.DEVELOPMENT:
            b.require(
                self.db.execute("select count(*) from source_candidate_map").fetchone()
                == (35000,),
                "B2_SOURCE_POPULATION",
            )
            from .s01_identity import stable_source_row_id_v1

            for row in self.source_rows():
                b.require(
                    stable_source_row_id_v1(
                        bytes.fromhex(row["source_file_sha256"]),
                        row["source_logical_record_number"],
                    ).hex()
                    == row["stable_source_row_id_v1"],
                    "B2_SOURCE_LINEAGE",
                )

    def source_rows(self) -> 'Generator[Any, None, None]':
        """Exact original identity fields, independent of generated contexts."""
        for row in contexts.sql_rows(
            self.db,
            "select id,source_file,source_logical_record_number,stable_source_row_id_v1,source_file_sha256 from source_candidate_map order by stable_source_row_id_v1",
        ):
            yield {
                **row,
                "stable_source_row_id_v1": row["stable_source_row_id_v1"].hex(),
                "source_file_sha256": row["source_file_sha256"].hex(),
            }

    def assert_accepted_chain(self) -> None:
        b.require(
            self.population_scope == b.DEVELOPMENT
            and type(self.accepted) is inputs.AcceptedInputs,
            "B2_ACCEPTED_LINEAGE_REQUIRED",
        )
        value = self.accepted.binding
        expected = {
            "stage08": s09_reference_input.STAGE08_MANIFEST_SHA256,
            "stage09": inputs.STAGE09_MANIFEST,
            "stage06_row_map": inputs.STAGE06_MANIFEST,
        }
        b.require(
            value.get("split") == "DEVELOPMENT"
            and all(
                value.get(k, {}).get("manifest_sha256") == v
                for k, v in expected.items()
            )
            and value["stage09"].get("reference_pack", {}).get("manifest_sha256")
            == inputs.PUBLIC_MANIFEST,
            "B2_ACCEPTED_LINEAGE_REQUIRED",
        )

    def validate(self) -> None:
        try:
            if self.population_scope == b.DEVELOPMENT:
                self.assert_accepted_chain()
            current = self.reload()
            b.require(
                current.binding == self.accepted.binding
                and current.identifier == self.accepted.identifier,
                "B2_LINEAGE_CHANGED",
            )
            self.validate_source_relations()
        except BaseException:
            memo = getattr(self, "_public_object_validation", None)
            if memo is not None:
                try:
                    memo.invalidate()
                except BaseException:
                    pass
            raise

    def country(self, code: 'str') -> 'tuple[Any, ...]':
        # Exact accepted ISO country object fields, not a hand-maintained mapping.
        if not isinstance(code, str) or not code:
            return None, None
        wanted = s9.normalize(s9.ISO_NORM, code)
        found = None
        for row in contexts.sql_rows(
            self.db,
            """select * from {} where object_kind='ISO_COUNTRY' and (
                fields is null or list_count(fields) <> len(fields) or ? in (
                    list_extract([f.original_value for f in fields if f.field_name='alpha_2'],-1),
                    list_extract([f.original_value for f in fields if f.field_name='alpha_3'],-1)
                ))""".format(getattr(self, "_country_relation", "stage10_objects")),
            [wanted],
        ):
            fields = {x["field_name"]: x["original_value"] for x in row["fields"]}
            if wanted in (fields.get("alpha_2"), fields.get("alpha_3")):
                b.require(found is None, "B2_COUNTRY_AMBIGUOUS")
                found = fields
        if found is None:
            return None, None
        namespace = self.interpretation["country_namespace"]
        return found.get("alpha_2"), found.get(
            "alpha_2" if namespace == "ISO_ALPHA2" else "alpha_3"
        ) if namespace != "UNKNOWN" else None

    def capability(self, country: 'str') -> 'Any':
        vector: 'list[Any]' = []
        requests = []
        for question in s9.CATALOG:
            for reference in question.references:
                ordinal = len(vector)
                if reference == "NONE":
                    vector.append(
                        [
                            question.question_id,
                            reference,
                            False,
                            "UNAVAILABLE",
                            False,
                            False,
                        ]
                    )
                    continue
                scope = (
                    "GLOBAL"
                    if question.question_id in ("Q01", "Q14")
                    else country or "UNRESOLVED"
                )
                requests.append((ordinal, question.question_id, reference, scope))
                vector.append(None)
        # One fresh query per call; retain only two scalar result rows, never a
        # capability-object collection or a cross-context acceptance cache.
        query = (
            "select req.ordinal,c.enabled,c.granularity,c.positive_authority,c.negative_authority "
            "from (values "
            + ",".join("(?,?,?,?)" for _ in requests)
            + ") req(ordinal,question_id,reference_id,country_scope) "
            "join stage10_registry r on r.reference_id=req.reference_id "
            "join stage10_capabilities c on c.reference_version_id=r.reference_version_id "
            "and c.question_catalog_id=req.question_id and c.country_scope=req.country_scope "
            "where c.scope_locator='COUNTRY_MATRIX' order by req.ordinal"
        )
        stream = contexts.sql_rows(
            self.db, query, [value for request in requests for value in request]
        )
        try:
            current = next(stream, None)
            for ordinal, question_id, reference, _ in requests:
                s10_query_contract.require(
                    current is not None and current["ordinal"] == ordinal,
                    "STAGE10_EXACT_KEY_CARDINALITY_INVALID",
                )
                row = current
                current = next(stream, None)
                s10_query_contract.require(
                    current is None or current["ordinal"] != ordinal,
                    "STAGE10_EXACT_KEY_CARDINALITY_INVALID",
                )
                assert row is not None
                vector[ordinal] = [
                    question_id,
                    reference,
                    row["enabled"],
                    row["granularity"],
                    row["positive_authority"],
                    row["negative_authority"],
                ]
            s10_query_contract.require(current is None, "STAGE10_EXACT_KEY_CARDINALITY_INVALID")
        finally:
            stream.close()
        return vector

    def source_channels(self, source: 'Any', country: 'str', candidate_country: 'str') -> 'Generator[Any, None, None]':
        sid = source["stable_source_row_id_v1"]
        for (
            kind,
            field,
            source_field,
            value,
            granularity,
            candidate_granularity,
            method,
        ) in (
            (
                "SOURCE_COUNTRY",
                "country_a",
                "country_iso_code",
                candidate_country,
                "COUNTRY",
                "COUNTRY",
                s9.ISO_NORM if candidate_country else s9.NO_NORM,
            ),
            (
                "SOURCE_POSTCODE",
                "postalcode",
                "postcode",
                source["stage03_clean_postcode"],
                "FULL_POSTCODE",
                "FULL_POSTCODE",
                s9.SEPARATOR_NORM
                if country in s9.POSTCODE_SEPARATORS
                else s9.EXACT_NORM,
            ),
            (
                "SOURCE_LOCALITY",
                "locality",
                "city",
                source["stage03_clean_city"],
                self.interpretation["source_levels"]["city"],
                self.interpretation["candidate_levels"]["locality"],
                s9.NAME_NORM,
            ),
            (
                "SOURCE_ADMIN",
                "region",
                "region_in_country",
                source["stage03_clean_region_in_country"],
                self.interpretation["source_levels"]["region"],
                self.interpretation["candidate_levels"]["region"],
                s9.NAME_NORM,
            ),
        ):
            yield {
                "kind": kind,
                "candidate_field": field,
                "comparison_method": method,
                "source_value": value,
                "granularity": granularity,
                "candidate_granularity": candidate_granularity,
                "origin_claim_key": b.sha(b.framed([sid, source_field])).hex(),
                "ancestry_group": "ORBIS_SOURCE",
                "dependence_class": "SELF/DERIVED_FROM",
                "positive_reference": False,
                "origin_record_sha256": b.sha(shape_bytes(source)).hex(),
            }

    def channels(self, occurrence: 'Any', country: 'str', candidate_country: 'str') -> 'Generator[Any, None, None]':
        source = occurrence["source"]
        yield from self.source_channels(source, country, candidate_country)
        rows = contexts.sql_rows(
            self.db,
            "select * from b2_evidence where stage06_exact_candidate_id=? and ((evidence_scope='SOURCE_ROW' and stable_source_row_id_v1=?) or (evidence_scope='PARSER_CANDIDATE' and stable_source_row_id_v1 is null)) order by evidence_id",
            [
                occurrence["stage06_exact_candidate_id"],
                occurrence["stable_source_row_id_v1"],
            ],
        )
        for row in rows:
            if row["question_catalog_id"] not in (
                "Q01",
                "Q04",
                "Q05",
                "Q06",
                "Q07",
                "Q08",
                "Q09",
                "Q10",
                "Q11",
            ):
                continue
            # Unevaluable/nonpositive accepted states remain represented explicitly;
            # they cannot manufacture a compatibility or contradiction token.
            cap = (
                self.access.capability(row["capability_id"])
                if row["capability_id"]
                else None
            )
            if cap:
                b.require(
                    cap["reference_version_id"] == row["reference_version_id"]
                    and cap["question_catalog_id"] == row["question_catalog_id"],
                    "B2_WITNESS_BINDING",
                )
            registry = (
                self.access.registry(row["reference_version_id"])
                if row["reference_version_id"]
                else None
            )
            ancestry = (
                b.sha(
                    shape_bytes(
                        sorted(
                            registry["lineage"],
                            key=lambda x: (x["token"], x["parent_token"]),
                        )
                    )
                ).hex()
                if registry
                else "UNKNOWN"
            )
            # Unknown/shared external importer ancestry is never disjoint by default.
            dependence = (
                "POSSIBLE_SHARED" if registry and registry["lineage"] else "UNKNOWN"
            )
            for witness in self.access.witnesses(row):
                obj = self.access.object(witness["reference_object_id"])
                b.require(
                    obj["reference_version_id"] == row["reference_version_id"],
                    "B2_WITNESS_BINDING",
                )
                for pointer in witness["fields"]:
                    target = self.access.object(pointer["reference_object_id"])
                    b.require(
                        target["reference_version_id"] == row["reference_version_id"],
                        "B2_WITNESS_BINDING",
                    )
                    values = [
                        x
                        for x in target["fields"]
                        if x["field_name"] == pointer["field_name"]
                        and x["ordinal"] == pointer["ordinal"]
                    ]
                    b.require(len(values) == 1, "B2_WITNESS_POINTER")
                    field = values[0]
                    name = field["field_name"]
                    role = (
                        "COUNTRY"
                        if name in ("alpha_2", "alpha_3")
                        else "POSTCODE"
                        if name in ("postal_code", "postcode")
                        else "LOCALITY"
                        if name in ("place_name", "locality", "city")
                        else "LOCALITY"
                        if target["object_kind"]
                        in ("FORMAT_LOCALITY", "FORMAT_DEPENDENT_LOCALITY")
                        and field["alias_role"]
                        in ("EXPLICIT_KEY", "NATIVE_ALIAS", "LATIN_ALIAS")
                        else "ADMIN"
                        if name.startswith("admin_name")
                        or target["object_kind"] == "ISO_ADMIN"
                        or (
                            target["object_kind"] == "FORMAT_ADMIN"
                            and field["alias_role"]
                            in ("EXPLICIT_KEY", "NATIVE_ALIAS", "LATIN_ALIAS")
                        )
                        else None
                    )
                    if role is None:
                        continue
                    args = [
                        a
                        for a in row["arguments"]
                        if a["role"] == ("COUNTRY_CODE" if role == "COUNTRY" else role)
                    ]
                    for arg in args:
                        candidate_field = {
                            "COUNTRY": "country_a",
                            "POSTCODE": "postalcode",
                            "LOCALITY": "locality",
                            "ADMIN": "region",
                        }[role]
                        expected_level = (
                            "COUNTRY"
                            if role == "COUNTRY"
                            else "FULL_POSTCODE"
                            if role == "POSTCODE"
                            else self.interpretation["candidate_levels"][
                                candidate_field
                            ]
                        )
                        level = (
                            "COUNTRY"
                            if role == "COUNTRY"
                            else "FULL_POSTCODE"
                            if role == "POSTCODE"
                            and cap
                            and cap["granularity"] == "FULL_POSTCODE"
                            else field["geographic_level"] or "UNKNOWN"
                        )
                        value = field["original_value"]
                        if role == "COUNTRY":
                            _, value = self.country(value)
                        positive = (
                            row["evidence_scope"] == "SOURCE_ROW"
                            and row["result_state"] == "SUPPORTED"
                            and witness["witness_role"] == "SUPPORT"
                            and cap is not None
                            and cap["enabled"]
                            and cap["positive_authority"]
                            and cap["country_scope"] in ("GLOBAL", country)
                            and target["country_code"] in (None, country)
                        )
                        yield {
                            "kind": "ACCEPTED_REFERENCE",
                            "candidate_field": candidate_field,
                            "comparison_method": arg["normalization_id"],
                            "source_value": value,
                            "granularity": level,
                            "candidate_granularity": expected_level,
                            "origin_claim_key": b.sha(
                                b.framed(
                                    [
                                        occurrence["stable_source_row_id_v1"],
                                        row["question_catalog_id"],
                                        arg["origin_relation"],
                                        arg["origin_field"],
                                        arg["component_ordinal"],
                                    ]
                                )
                            ).hex(),
                            "ancestry_group": ancestry,
                            "dependence_class": dependence,
                            "positive_reference": positive,
                            "origin_record_sha256": b.sha(
                                shape_bytes(
                                    {
                                        "evidence": row,
                                        "witness": witness,
                                        "pointer": pointer,
                                    }
                                )
                            ).hex(),
                            "origin_detail": {
                                "accepted_evidence_id": row["evidence_id"].hex(),
                                "question": row["question_catalog_id"],
                                "result_state": row["result_state"],
                                "witness_object_id": witness[
                                    "reference_object_id"
                                ].hex(),
                                "field_object_id": pointer["reference_object_id"].hex(),
                                "field_name": pointer["field_name"],
                                "field_ordinal": pointer["ordinal"],
                                "argument_origin_relation": arg["origin_relation"],
                                "argument_origin_field": arg["origin_field"],
                                "argument_component_ordinal": arg["component_ordinal"],
                            },
                        }

    def rows(self) -> 'Generator[Any, None, None]':
        if self.progress is not None:
            self.progress("LINEAGE_CONTEXT_PROJECTION_BEGIN")
        for row in contexts.sql_rows(
            self.db,
            "select * from b2_occurrences order by stable_source_row_id_v1,stage08_representation",
        ):
            role = row["stage08_representation"]
            source = row["source"]
            lines = row["lines"]
            fields = inputs.source_line_fields(role)
            text = lines[fields[5]]
            b.require(
                lines[fields[0]] == row["stage06_exact_candidate_id"]
                and text == " ".join(lines[x] for x in fields[1:5] if lines[x]),
                "B2_SOURCE_LINEAGE",
            )
            country, code = self.country(source["stage03_clean_country_iso_code"])
            scripts = {unicode16.scripts().script_for(ch) for ch in text} - {
                "Common",
                "Inherited",
            }
            yield {
                "query_context_id": s10.context_id(
                    self.accepted.context_binding, row["stable_source_row_id_v1"], role
                ).hex(),
                "stable_source_row_id_v1": row["stable_source_row_id_v1"].hex(),
                "country": country or "UNRESOLVED",
                "script": "COMMON_ONLY"
                if not scripts
                else next(iter(scripts))
                if len(scripts) == 1
                else "MIXED",
                "capability": self.capability(country),
                "completeness": [
                    text != "",
                    source["stage03_clean_postcode"] != "",
                    source["stage03_clean_city"] != "",
                    source["stage03_clean_region_in_country"] != "",
                ],
                "representation": role,
                "channels": self.channels(row, country, code),
                "origin_sha256": b.sha(
                    shape_bytes({"binding": self.binding_sha256, "occurrence": row})
                ).hex(),
            }
        if self.progress is not None:
            self.progress("LINEAGE_CONTEXT_PROJECTION_END")

    def freeze_reference_inputs(self, workspace: 'Any', memory_bytes: 'int') -> None:
        """Explicit 12A local selector; default/general callers remain unchanged.

        All views were registered and all reference tables were constructed by
        the accepted owner. The exact country subset and every other private
        reference input now share one read-only database generation. No copied
        country table can survive an allowed same-owner SQL mutation.
        """
        b.require(not hasattr(self, "_country_relation"), "B2_REFERENCE_LOOKUP_SCOPE")
        b.uint(memory_bytes, True)
        workspace = Path(workspace)
        path = workspace / "working.duckdb"
        io.private_directory(workspace)
        io.private_directory(workspace / "spill")
        databases = self.db.execute("pragma database_list").fetchall()
        b.require(
            any(row[1] == "working" and row[2] == str(path) for row in databases)
            and self.db.execute("select current_database()").fetchone() == ("working",)
            and path.resolve(strict=True) == path,
            "B2_REFERENCE_GENERATION",
        )
        io._checkpoint()
        settings_query = "select " + ",".join(
            f"current_setting('{name}')"
            for name in (
                "memory_limit",
                "threads",
                "temp_directory",
                "preserve_insertion_order",
                "autoinstall_known_extensions",
                "autoload_known_extensions",
                "disabled_filesystems",
            )
        )
        settings = self.db.execute(settings_query).fetchone()
        self.db.execute(
            "create table b2_iso_countries as select * from stage10_objects where object_kind='ISO_COUNTRY'"
        )
        self.db.execute("checkpoint")

        def identity(info: 'os.stat_result') -> 'tuple[Any, ...]':
            b.require(
                stat.S_ISREG(info.st_mode)
                and info.st_uid == os.geteuid()
                and stat.S_IMODE(info.st_mode) == 0o600
                and info.st_nlink == 1,
                "B2_REFERENCE_GENERATION",
            )
            return info.st_dev, info.st_ino, info.st_uid, info.st_mode, info.st_nlink

        def final(info: 'os.stat_result') -> 'tuple[Any, ...]':
            return (*identity(info), info.st_size, info.st_mtime_ns, info.st_ctime_ns)

        b.require(path.resolve(strict=True) == path, "B2_REFERENCE_GENERATION")
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
        try:
            before = identity(os.fstat(fd))
            b.require(identity(path.lstat()) == before, "B2_REFERENCE_GENERATION")
            self.db.close()
            sealed = final(os.fstat(fd))
            b.require(
                sealed[:5] == before and final(path.lstat()) == sealed,
                "B2_REFERENCE_GENERATION",
            )
            db = limits.duck_connect(
                duckdb.connect, str(path), read_only=True
            )
            try:
                for setting in (
                    "memory_limit=" + s09_reference_io.sql_literal(str(memory_bytes) + "B"),
                    "threads=1",
                    "temp_directory="
                    + s09_reference_io.sql_literal(str(workspace / "spill")),
                    "preserve_insertion_order=false",
                    "autoinstall_known_extensions=false",
                    "autoload_known_extensions=false",
                    "disabled_filesystems='HTTPFileSystem'",
                ):
                    db.execute("SET " + setting)
                io.private_directory(workspace)
                b.require(
                    path.resolve(strict=True) == path
                    and final(path.lstat()) == sealed
                    and final(os.fstat(fd)) == sealed,
                    "B2_REFERENCE_GENERATION",
                )
                b.require(
                    db.execute(settings_query).fetchone() == settings,
                    "B2_REFERENCE_GENERATION",
                )
            except BaseException:
                try:
                    db.close()
                except BaseException:
                    pass
                raise
            self.db = db
            self.access = _PointReferenceAccess(db)
            self._country_relation = "b2_iso_countries"
            self._reference_generation = path, sealed
            io._checkpoint()
        finally:
            os.close(fd)

    def index_reference_objects(self, workspace: 'Any', *, hot_path: bool=False) -> None:
        """Explicit fresh 12A selection; no shared Stage10 closure/revision owner."""
        from . import s12a_reference_lookup as lookup

        b.require(type(hot_path) is bool, "B2_REFERENCE_LOOKUP_SCOPE")
        b.require(
            isinstance(self.access, _PointReferenceAccess)
            and self.access.object_lookup is None
            and hasattr(self, "_reference_generation"),
            "B2_REFERENCE_LOOKUP_SCOPE",
        )
        path, generation = self._reference_generation
        b.require(Path(workspace) == path.parent, "B2_REFERENCE_GENERATION")
        io.private_directory(path.parent)
        b.require(
            path.resolve(strict=True) == path
            and self.db.execute("select current_setting('access_mode')").fetchone()
            == ("read_only",)
            and self.db.execute("select current_database()").fetchone() == ("working",)
            and any(
                row[1] == "working" and row[2] == str(path)
                for row in self.db.execute("pragma database_list").fetchall()
            ),
            "B2_REFERENCE_GENERATION",
        )
        if self.population_scope == b.DEVELOPMENT:
            row_limit = next(
                row["row_count"]
                for row in self.accepted.binding["stage09"]["reference_pack"][
                    "relations"
                ]
                if row["name"] == "reference_object"
            )
        else:
            row_limit = self.db.execute(
                "select count(*) from stage10_objects"
            ).fetchone()[0]
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
        result = None
        primary = None
        try:
            b.require(
                lookup.identity(os.fstat(fd)) == generation
                and lookup.identity(path.lstat()) == generation,
                "B2_REFERENCE_GENERATION",
            )
            result = lookup.prepare(
                self.db,
                path.parent / "object_lookup",
                row_limit=row_limit,
                hot_path=hot_path,
            )
            b.require(
                path.resolve(strict=True) == path
                and lookup.identity(os.fstat(fd)) == generation
                and lookup.identity(path.lstat()) == generation,
                "B2_REFERENCE_GENERATION",
            )
            assert isinstance(self.access, _PointReferenceAccess)
            self.access.object_lookup = result
            self.access.hot_path = hot_path
        except BaseException as error:
            primary = error
            if result is not None:
                try:
                    result.close()
                except BaseException:
                    pass
            raise
        finally:
            try:
                os.close(fd)
            except BaseException:
                if primary is None:
                    raise

    def close(self) -> None:
        failure = None
        if isinstance(self.access, _PointReferenceAccess):
            try:
                self.access.close()
            except BaseException as error:
                failure = error
        try:
            self.db.close()
        except BaseException as error:
            if failure is None:
                failure = error
        memo = getattr(self, "_public_object_validation", None)
        if memo is not None:
            try:
                memo.close()
            except BaseException as error:
                if failure is None:
                    failure = error
        if failure is not None:
            raise failure
