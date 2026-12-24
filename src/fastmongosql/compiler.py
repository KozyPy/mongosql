"""Compile MongoDB-style filters and sorts into SQL for a given dialect."""

from __future__ import annotations

import re
from datetime import datetime
from typing import Any, Iterable, Mapping, Optional, Sequence, Tuple

from .dialects import Dialect
from .errors import QueryError, WriteError
from .paths import Path, canonical_path, parse_path
from .types import ObjectId, encode_value, id_key

SqlAndParams = Tuple[str, list]

_RANGE_OPS = {"$gt": ">", "$gte": ">=", "$lt": "<", "$lte": "<="}
_TYPE_NAMES = {"number", "string", "bool", "array", "object", "null"}
_REGEX_OPTIONS = set("ims")


def _has_operator_keys(value: Mapping[str, Any]) -> bool:
    keys = [k for k in value.keys() if isinstance(k, str) and k.startswith("$")]
    if not keys:
        return False
    if len(keys) != len(value):
        raise QueryError(
            "cannot mix query operators ($...) and plain fields in the same object"
        )
    return True


def _ensure_all_operator_keys(value: Mapping[str, Any]) -> None:
    for key in value.keys():
        if not isinstance(key, str) or not key.startswith("$"):
            raise QueryError(f"expected an operator key starting with '$', got {key!r}")


def _encode_value_for_query(value: Any) -> Any:
    try:
        return encode_value(value)
    except WriteError as exc:
        raise QueryError(str(exc)) from exc


def _range_value(value: Any) -> Any:
    if isinstance(value, bool) or value is None:
        raise QueryError("range operators do not support booleans or null")
    if isinstance(value, (int, float)):
        return value
    if isinstance(value, str):
        return value
    if isinstance(value, datetime):
        return encode_value(value)
    raise QueryError(
        "range operators support numbers, strings, and datetime values only"
    )


class QueryCompiler:
    """Compiles filters for a collection using its index metadata.

    ``indexes`` is a list of dictionaries as returned by the database's
    internal index registry. Each has ``kind`` (``"regular"`` or ``"array"``)
    and a parsed ``spec``.
    """

    def __init__(self, dialect: Dialect, indexes: Optional[Iterable[dict]] = None):
        self.dialect = dialect
        self.array_indexes: dict[str, dict] = {}
        self.regular_fields: set[str] = set()
        for meta in indexes or ():
            kind = meta.get("kind")
            spec = meta.get("spec") or {}
            if kind == "array":
                field = canonical_path(spec["field"])
                self.array_indexes[field] = meta
            else:
                for field, _direction in spec.get("fields", []):
                    self.regular_fields.add(canonical_path(field))

    # ------------------------------------------------------------------
    # Public compilation API
    # ------------------------------------------------------------------
    def compile_filter(self, filter: Any) -> SqlAndParams:
        if filter is None:
            return self.dialect.true_sql, []
        if not isinstance(filter, Mapping):
            raise QueryError(
                f"filter must be a mapping, got {type(filter).__name__}"
            )
        parts: list[str] = []
        params: list = []
        for key, value in filter.items():
            if not isinstance(key, str):
                raise QueryError("filter field names must be strings")
            if key in ("$and", "$or", "$nor"):
                sql, p = self._compile_logical(key, value)
            elif key.startswith("$"):
                raise QueryError(f"unsupported top-level query operator: {key!r}")
            else:
                sql, p = self._compile_field(key, value)
            parts.append(sql)
            params.extend(p)
        if not parts:
            return self.dialect.true_sql, []
        if len(parts) == 1:
            return parts[0], params
        return "(" + " AND ".join(parts) + ")", params

    def compile_sort(self, sort_spec: Sequence[Tuple[str, int]]) -> str:
        """Return the SQL fragment after ``ORDER BY`` (without the keyword)."""
        if not sort_spec:
            return ""
        terms = []
        for field, direction in sort_spec:
            segments = parse_path(field)
            canonical = canonical_path(segments)
            if canonical == "_id":
                expr = "id"
            else:
                expr = self.dialect.root_ref(segments)["expr"]
            terms.append(expr + (" ASC" if direction == 1 else " DESC"))
        return ", ".join(terms)

    # ------------------------------------------------------------------
    # Logical operators
    # ------------------------------------------------------------------
    def _compile_logical(self, op: str, value: Any) -> SqlAndParams:
        if not isinstance(value, (list, tuple)):
            raise QueryError(f"{op} requires a list of filter documents")
        if not value:
            if op == "$and":
                return self.dialect.true_sql, []
            if op == "$or":
                return self.dialect.false_sql, []
            return self.dialect.true_sql, []  # $nor: []
        compiled = []
        params: list = []
        for sub in value:
            if not isinstance(sub, Mapping):
                raise QueryError(f"{op} entries must be filter documents")
            sql, p = self.compile_filter(sub)
            compiled.append(sql)
            params.extend(p)
        joined = "(" + " OR ".join(compiled) + ")"
        if op == "$and":
            return "(" + " AND ".join(compiled) + ")", params
        if op == "$or":
            return joined, params
        return f"(NOT {joined})", params

    # ------------------------------------------------------------------
    # Field compilation
    # ------------------------------------------------------------------
    def _compile_field(self, field: str, condition: Any) -> SqlAndParams:
        segments = parse_path(field)
        canonical = canonical_path(segments)
        if canonical == "_id":
            return self._compile_id_field(segments, condition)

        is_ops = isinstance(condition, Mapping) and _has_operator_keys(condition)
        if is_ops:
            _ensure_all_operator_keys(condition)
            ops = dict(condition)
        else:
            ops = {"$eq": condition}
        return self._compile_field_ops(segments, canonical, ops, force_full=False)

    def _compile_id_field(self, segments: Path, condition: Any) -> SqlAndParams:
        is_ops = isinstance(condition, Mapping) and _has_operator_keys(condition)
        if is_ops:
            _ensure_all_operator_keys(condition)
            ops = dict(condition)
        else:
            ops = {"$eq": condition}
        # Fast path for plain _id equalities, $in, $ne, $nin, $exists.
        simple_ops = {"$eq", "$ne", "$in", "$nin", "$exists"}
        if all(op in simple_ops for op in ops) and "$options" not in ops:
            parts: list[str] = []
            params: list = []
            for op, value in ops.items():
                sql, p = self._compile_id_op(op, value)
                parts.append(sql)
                params.extend(p)
            if not parts:
                return self.dialect.true_sql, []
            if len(parts) == 1:
                return parts[0], params
            return "(" + " AND ".join(parts) + ")", params
        # Fallback to the generic JSON field compiler for uncommon operators.
        ref = self.dialect.root_ref(segments)
        return self._compile_ref_ops(ref, ops, canonical=None, force_full=True)

    def _compile_id_op(self, op: str, value: Any) -> SqlAndParams:
        ph = self.dialect.ph
        d = self.dialect
        if op == "$exists":
            if not isinstance(value, bool):
                raise QueryError("$exists requires a boolean")
            return (d.true_sql if value else d.false_sql), []
        if op == "$eq":
            if isinstance(value, list):
                raise QueryError("_id values may not be arrays")
            key = id_key(value)
            return d.normalize(f"id = {ph}"), [key]
        if op == "$ne":
            if isinstance(value, list):
                raise QueryError("_id values may not be arrays")
            key = id_key(value)
            return d.normalize(f"id != {ph}"), [key]
        if op in ("$in", "$nin"):
            if not isinstance(value, (list, tuple)):
                raise QueryError(f"{op} requires a list")
            keys = []
            for item in value:
                if isinstance(item, list):
                    raise QueryError("_id values may not be arrays")
                keys.append(id_key(item))
            if not keys:
                base = d.false_sql if op == "$in" else d.true_sql
            else:
                marks = ", ".join(ph for _ in keys)
                base = d.normalize(f"id IN ({marks})")
                if op == "$nin":
                    base = f"(NOT {base})"
            return base, keys
        raise QueryError(f"unsupported _id operator: {op!r}")

    def _compile_field_ops(
        self,
        segments: Path,
        canonical: str,
        ops: Mapping[str, Any],
        *,
        force_full: bool,
    ) -> SqlAndParams:
        ref = self.dialect.root_ref(segments)
        return self._compile_ref_ops(
            ref, ops, canonical=canonical, force_full=force_full, segments=segments
        )

    def _compile_ref_ops(
        self,
        ref: dict[str, str],
        ops: Mapping[str, Any],
        *,
        canonical: Optional[str],
        force_full: bool,
        segments: Optional[Path] = None,
        scalar_only: bool = False,
    ) -> SqlAndParams:
        d = self.dialect
        parts: list[str] = []
        params: list = []

        if "$options" in ops and "$regex" not in ops:
            raise QueryError("$options can only be used together with $regex")

        for op, value in ops.items():
            if not isinstance(op, str) or not op.startswith("$"):
                raise QueryError(f"invalid query operator: {op!r}")
            if op == "$options":
                continue

            if op == "$eq":
                encoded = _encode_value_for_query(value)
                sql, p = self._eq_sql(
                    ref, encoded, canonical, force_full or scalar_only, segments
                )
            elif op == "$ne":
                encoded = _encode_value_for_query(value)
                sql, p = self._eq_sql(ref, encoded, None, True, segments)
                sql = f"(NOT ({sql}))"  # already normalized
            elif op == "$in":
                sql, p = self._in_sql(
                    ref, value, canonical, force_full or scalar_only, segments,
                    negate=False,
                )
            elif op == "$nin":
                sql, p = self._in_sql(
                    ref, value, canonical, True, segments, negate=True
                )
            elif op in _RANGE_OPS:
                encoded = _range_value(value)
                sql, p = self._range_sql(
                    ref, _RANGE_OPS[op], encoded, canonical, force_full or scalar_only,
                    segments,
                )
            elif op == "$exists":
                if not isinstance(value, bool):
                    raise QueryError("$exists requires a boolean")
                pred = self._exists_sql(ref)
                sql = d.normalize(pred if value else f"NOT ({pred})")
                p = []
            elif op == "$size":
                if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                    raise QueryError("$size requires a non-negative integer")
                sql, p = self._size_sql(ref, value)
            elif op == "$all":
                sql, p = self._all_sql(ref, value, canonical, force_full or scalar_only, segments)
            elif op == "$elemMatch":
                if segments is None:
                    raise QueryError("$elemMatch is only valid on document fields")
                if scalar_only:
                    raise QueryError("$elemMatch cannot be nested directly inside $elemMatch")
                sql, p = self._elem_match_sql(ref, segments, value)
            elif op == "$not":
                if not isinstance(value, Mapping) or not _has_operator_keys(value):
                    raise QueryError("$not requires an operator expression")
                _ensure_all_operator_keys(value)
                inner, p = self._compile_ref_ops(
                    ref,
                    value,
                    canonical=None,
                    force_full=True,
                    segments=segments,
                    scalar_only=scalar_only,
                )
                sql = f"(NOT ({inner}))"
            elif op == "$regex":
                pattern, options = self._parse_regex(value, ops.get("$options", ""))
                sql, p = self._regex_sql(ref, pattern, options, True)
            elif op == "$type":
                sql, p = self._type_sql(ref, value, True)
            elif op == "$mod":
                if (
                    not isinstance(value, (list, tuple))
                    or len(value) != 2
                    or isinstance(value[0], bool)
                    or isinstance(value[1], bool)
                    or not isinstance(value[0], int)
                    or not isinstance(value[1], int)
                ):
                    raise QueryError("$mod requires [divisor, remainder] integers")
                if value[0] == 0:
                    raise QueryError("$mod divisor may not be zero")
                sql, p = self._mod_sql(ref, value[0], value[1], True)
            else:
                raise QueryError(f"unsupported query operator: {op!r}")
            parts.append(sql)
            params.extend(p)

        if not parts:
            return d.true_sql, []
        if len(parts) == 1:
            return parts[0], params
        return "(" + " AND ".join(parts) + ")", params

    # ------------------------------------------------------------------
    # Equality / membership
    # ------------------------------------------------------------------
    def _eq_sql(
        self,
        ref: dict[str, str],
        encoded: Any,
        canonical: Optional[str],
        force_full: bool,
        segments: Optional[Path],
    ) -> SqlAndParams:
        d = self.dialect
        if not force_full and canonical is not None:
            arr = self.array_indexes.get(canonical)
            if arr is not None:
                if encoded is None or isinstance(encoded, list):
                    pass  # side index cannot answer these safely: fall back
                else:
                    key = _encoded_key(encoded)
                    side = d.quote_ident(arr["side_table"])
                    sql = f"id IN (SELECT doc_id FROM {side} WHERE v_key = {d.ph})"
                    return d.normalize(sql), [key]
            elif canonical in self.regular_fields:
                # Indexed scalar field: use the expression index directly.
                # (Semantics are scalar-only; use an array index for arrays.)
                sql, p = d.scalar_eq(ref, encoded)
                return d.normalize(sql), p

        scalar_sql, scalar_params = d.scalar_eq(ref, encoded)
        arr_sql, arr_params = d.array_any(
            ref, lambda elem: d.scalar_eq(elem, encoded)
        )
        return d.normalize(f"({scalar_sql}) OR ({arr_sql})"), scalar_params + arr_params

    def _in_sql(
        self,
        ref: dict[str, str],
        value: Any,
        canonical: Optional[str],
        force_full: bool,
        segments: Optional[Path],
        *,
        negate: bool,
    ) -> SqlAndParams:
        d = self.dialect
        if not isinstance(value, (list, tuple)):
            raise QueryError("$in/$nin requires a list of values")
        if not value:
            base = d.false_sql if not negate else d.true_sql
            return base, []
        encoded_values = [_encode_value_for_query(v) for v in value]

        if not force_full and canonical is not None:
            arr = self.array_indexes.get(canonical)
            if arr is not None and all(
                v is not None and not isinstance(v, list) for v in encoded_values
            ):
                keys = [_encoded_key(v) for v in encoded_values]
                side = d.quote_ident(arr["side_table"])
                marks = ", ".join(d.ph for _ in keys)
                sql = d.normalize(
                    f"id IN (SELECT doc_id FROM {side} WHERE v_key IN ({marks}))"
                )
                if negate:
                    sql = f"(NOT ({sql}))"
                return sql, keys
            if (
                arr is None
                and canonical in self.regular_fields
                and all(v is not None for v in encoded_values)
            ):
                ors = []
                params: list = []
                for v in encoded_values:
                    s, p = d.scalar_eq(ref, v)
                    ors.append(f"({s})")
                    params.extend(p)
                sql = d.normalize(" OR ".join(ors))
                if negate:
                    sql = f"(NOT ({sql}))"
                return sql, params

        ors = []
        params = []
        for v in encoded_values:
            inner, p = self._eq_sql(ref, v, None, True, segments)
            ors.append(inner)
            params.extend(p)
        sql = "(" + " OR ".join(ors) + ")"
        if negate:
            sql = f"(NOT ({sql}))"
        return sql, params

    # ------------------------------------------------------------------
    # Range operators
    # ------------------------------------------------------------------
    def _range_sql(
        self,
        ref: dict[str, str],
        op_sql: str,
        encoded: Any,
        canonical: Optional[str],
        force_full: bool,
        segments: Optional[Path],
    ) -> SqlAndParams:
        d = self.dialect
        if not force_full and canonical is not None:
            arr = self.array_indexes.get(canonical)
            if arr is not None:
                side = d.quote_ident(arr["side_table"])
                if isinstance(encoded, (int, float)) and not isinstance(encoded, bool):
                    sql = d.normalize(
                        f"id IN (SELECT doc_id FROM {side} WHERE "
                        f"v_type IN ('int', 'float') AND v_num {op_sql} {d.ph})"
                    )
                    return sql, [encoded]
                if isinstance(encoded, str):
                    sql = d.normalize(
                        f"id IN (SELECT doc_id FROM {side} WHERE "
                        f"v_type = 'str' AND v_text {op_sql} {d.ph})"
                    )
                    return sql, [encoded]
                if isinstance(encoded, dict) and "$date" in encoded:
                    sql = d.normalize(
                        f"id IN (SELECT doc_id FROM {side} WHERE "
                        f"v_type = 'object' AND v_text {op_sql} {d.ph})"
                    )
                    return sql, [_encoded_key(encoded)]
                # unusually shaped value: fall through to a full scan
            elif canonical in self.regular_fields:
                sql, p = d.scalar_range(ref, op_sql, encoded)
                return d.normalize(sql), p

        scalar_sql, p1 = d.scalar_range(ref, op_sql, encoded)
        arr_sql, p2 = d.array_any(
            ref, lambda elem: d.scalar_range(elem, op_sql, encoded)
        )
        return d.normalize(f"({scalar_sql}) OR ({arr_sql})"), p1 + p2

    # ------------------------------------------------------------------
    # Other operators
    # ------------------------------------------------------------------
    def _exists_sql(self, ref: dict[str, str]) -> str:
        if self.dialect.name == "sqlite":
            return f"{ref['type']} IS NOT NULL"
        return f"{ref['expr']} IS NOT NULL"

    def _size_sql(self, ref: dict[str, str], size: int) -> SqlAndParams:
        d = self.dialect
        if d.name == "sqlite":
            return (
                d.normalize(
                    f"({ref['type']} = 'array' AND "
                    f"json_array_length({ref['expr']}) = {d.ph})"
                ),
                [size],
            )
        return (
            d.normalize(
                f"(CASE WHEN {ref['type']} = 'array' "
                f"THEN jsonb_array_length({ref['expr']}) END = {d.ph})"
            ),
            [size],
        )

    def _regex_sql(
        self, ref: dict[str, str], pattern: str, options: str, force_full: bool
    ) -> SqlAndParams:
        d = self.dialect
        if force_full:
            scalar_sql, p1 = d.scalar_regex(ref, pattern, options)
            arr_sql, p2 = d.array_any(
                ref, lambda elem: d.scalar_regex(elem, pattern, options)
            )
            return d.normalize(f"({scalar_sql}) OR ({arr_sql})"), p1 + p2
        sql, p = d.scalar_regex(ref, pattern, options)
        return d.normalize(sql), p

    def _parse_regex(self, pattern: Any, options: Any) -> tuple[str, str]:
        if not isinstance(pattern, str):
            raise QueryError("$regex requires a string pattern")
        if not isinstance(options, str):
            raise QueryError("$options must be a string")
        bad = set(options) - _REGEX_OPTIONS
        if bad:
            raise QueryError(
                f"unsupported $regex options: {''.join(sorted(bad))!r} "
                f"(supported: {''.join(sorted(_REGEX_OPTIONS))})"
            )
        flags = 0
        if "i" in options:
            flags |= re.IGNORECASE
        if "m" in options:
            flags |= re.MULTILINE
        if "s" in options:
            flags |= re.DOTALL
        try:
            re.compile(pattern, flags)
        except re.error as exc:
            raise QueryError(f"invalid regular expression: {exc}") from exc
        return pattern, options

    def _type_sql(
        self, ref: dict[str, str], value: Any, force_full: bool
    ) -> SqlAndParams:
        names = [value] if isinstance(value, str) else value
        if not isinstance(names, (list, tuple)) or not names:
            raise QueryError("$type requires a type name or a non-empty list of names")
        for name in names:
            if not isinstance(name, str) or name not in _TYPE_NAMES:
                raise QueryError(
                    f"unsupported $type name: {name!r} "
                    f"(supported: {', '.join(sorted(_TYPE_NAMES))})"
                )
        d = self.dialect

        def one(ref_: dict[str, str], name: str) -> SqlAndParams:
            return d.scalar_type(ref_, name)

        def combined(ref_: dict[str, str]) -> SqlAndParams:
            ors = []
            params: list = []
            for name in names:
                s, p = one(ref_, name)
                ors.append(f"({s})")
                params.extend(p)
            return " OR ".join(ors), params

        if force_full:
            scalar_sql, p1 = combined(ref)
            arr_sql, p2 = d.array_any(ref, combined)
            return d.normalize(f"({scalar_sql}) OR ({arr_sql})"), p1 + p2
        sql, p = combined(ref)
        return d.normalize(sql), p

    def _mod_sql(
        self, ref: dict[str, str], divisor: int, remainder: int, force_full: bool
    ) -> SqlAndParams:
        d = self.dialect
        if force_full:
            scalar_sql, p1 = d.scalar_mod(ref, divisor, remainder)
            arr_sql, p2 = d.array_any(
                ref, lambda elem: d.scalar_mod(elem, divisor, remainder)
            )
            return d.normalize(f"({scalar_sql}) OR ({arr_sql})"), p1 + p2
        sql, p = d.scalar_mod(ref, divisor, remainder)
        return d.normalize(sql), p

    def _all_sql(
        self,
        ref: dict[str, str],
        value: Any,
        canonical: Optional[str],
        force_full: bool,
        segments: Optional[Path],
    ) -> SqlAndParams:
        d = self.dialect
        if not isinstance(value, (list, tuple)):
            raise QueryError("$all requires a list of values")
        if not value:
            return d.false_sql, []

        has_elem_match = any(
            isinstance(item, Mapping)
            and set(item.keys()) == {"$elemMatch"}
            for item in value
        )
        if (
            not force_full
            and not has_elem_match
            and canonical is not None
            and canonical in self.array_indexes
        ):
            encoded_values = [_encode_value_for_query(v) for v in value]
            if all(
                v is not None and not isinstance(v, list) for v in encoded_values
            ):
                keys = {_encoded_key(v) for v in encoded_values}
                key_list = sorted(keys)
                marks = ", ".join(d.ph for _ in key_list)
                side = d.quote_ident(self.array_indexes[canonical]["side_table"])
                sql = d.normalize(
                    f"id IN (SELECT doc_id FROM {side} WHERE v_key IN ({marks}) "
                    f"GROUP BY doc_id HAVING COUNT(DISTINCT v_key) = {d.ph})"
                )
                return sql, key_list + [len(key_list)]

        parts: list[str] = []
        params: list = []
        for item in value:
            if isinstance(item, Mapping) and set(item.keys()) == {"$elemMatch"}:
                if segments is None:
                    raise QueryError("$all with $elemMatch requires a document field")
                sql, p = self._elem_match_sql(ref, segments, item["$elemMatch"])
            else:
                encoded = _encode_value_for_query(item)
                sql, p = self._eq_sql(ref, encoded, None, True, segments)
            parts.append(sql)
            params.extend(p)
        if len(parts) == 1:
            return parts[0], params
        return "(" + " AND ".join(parts) + ")", params

    # ------------------------------------------------------------------
    # $elemMatch
    # ------------------------------------------------------------------
    def _elem_match_sql(
        self, ref: dict[str, str], segments: Path, condition: Any
    ) -> SqlAndParams:
        d = self.dialect
        if not isinstance(condition, Mapping):
            raise QueryError("$elemMatch requires an object")
        if not condition:
            # Matches if the field has at least one element.
            return d.normalize(d.array_any(ref, lambda elem: (d.true_sql, []))[0]), []

        if _has_operator_keys(condition):
            _ensure_all_operator_keys(condition)
            ops = dict(condition)
            # Accept a subset of scalar operators against each element.
            def predicate(elem: dict[str, str]) -> SqlAndParams:
                return self._compile_scalar_ops(elem, ops)

            sql, params = d.array_any(ref, predicate)
            return d.normalize(sql), params

        # Embedded document condition: compile each field against element objects.
        sub_conditions: list[tuple[Path, Any]] = []
        for key, val in condition.items():
            if not isinstance(key, str) or key.startswith("$"):
                raise QueryError("invalid $elemMatch field condition")
            sub_conditions.append((parse_path(key), val))

        def predicate_doc(elem: dict[str, str]) -> SqlAndParams:
            obj_guard = (
                f"{elem['type']} = 'object'"
                if d.name == "sqlite"
                else f"jsonb_typeof({elem['expr']}) = 'object'"
            )
            parts = [f"({obj_guard})"]
            params: list = []
            for sub_segments, sub_condition in sub_conditions:
                sub_ref = d.path_ref(elem["expr"], sub_segments)
                if isinstance(sub_condition, Mapping) and _has_operator_keys(
                    sub_condition
                ):
                    _ensure_all_operator_keys(sub_condition)
                    sql, p = self._compile_ref_ops(
                        sub_ref,
                        dict(sub_condition),
                        canonical=None,
                        force_full=True,
                        segments=sub_segments,
                    )
                else:
                    sql, p = self._compile_ref_ops(
                        sub_ref,
                        {"$eq": sub_condition},
                        canonical=None,
                        force_full=True,
                        segments=sub_segments,
                    )
                parts.append(sql)
                params.extend(p)
            return "(" + " AND ".join(parts) + ")", params

        sql, params = d.array_any(ref, predicate_doc)
        return d.normalize(sql), params

    def _compile_scalar_ops(
        self, elem: dict[str, str], ops: Mapping[str, Any]
    ) -> SqlAndParams:
        """Compile operators against one array element (no array widening)."""
        d = self.dialect
        parts: list[str] = []
        params: list = []
        if "$options" in ops and "$regex" not in ops:
            raise QueryError("$options can only be used together with $regex")
        for op, value in ops.items():
            if op == "$options":
                continue
            if op == "$eq":
                sql, p = d.scalar_eq(elem, _encode_value_for_query(value))
            elif op == "$ne":
                inner, p = d.scalar_eq(elem, _encode_value_for_query(value))
                sql = f"(NOT ({d.normalize(inner)}))"
                p = p
            elif op in ("$in", "$nin"):
                if not isinstance(value, (list, tuple)):
                    raise QueryError(f"{op} requires a list")
                encoded = [_encode_value_for_query(v) for v in value]
                ors = []
                p = []
                for item in encoded:
                    inner, ip = d.scalar_eq(elem, item)
                    ors.append(f"({d.normalize(inner)})")
                    p.extend(ip)
                if not ors:
                    sql = d.true_sql if op == "$nin" else d.false_sql
                elif op == "$in":
                    sql = "(" + " OR ".join(ors) + ")"
                else:
                    sql = f"(NOT ({'(' + ' OR '.join(ors) + ')'}))"
            elif op in _RANGE_OPS:
                sql, p = d.scalar_range(elem, _RANGE_OPS[op], _range_value(value))
            elif op == "$regex":
                pattern, options = self._parse_regex(value, ops.get("$options", ""))
                sql, p = d.scalar_regex(elem, pattern, options)
            elif op == "$type":
                names = [value] if isinstance(value, str) else value
                if not isinstance(names, (list, tuple)) or not names:
                    raise QueryError("$type requires a type name or list of names")
                ors = []
                p = []
                for name in names:
                    if not isinstance(name, str) or name not in _TYPE_NAMES:
                        raise QueryError(f"unsupported $type name: {name!r}")
                    inner, ip = d.scalar_type(elem, name)
                    ors.append(f"({inner})")
                    p.extend(ip)
                sql = "(" + " OR ".join(ors) + ")"
            elif op == "$mod":
                if (
                    not isinstance(value, (list, tuple))
                    or len(value) != 2
                    or isinstance(value[0], bool)
                    or isinstance(value[1], bool)
                    or not isinstance(value[0], int)
                    or not isinstance(value[1], int)
                ):
                    raise QueryError("$mod requires [divisor, remainder] integers")
                if value[0] == 0:
                    raise QueryError("$mod divisor may not be zero")
                sql, p = d.scalar_mod(elem, value[0], value[1])
            elif op == "$not":
                if not isinstance(value, Mapping) or not _has_operator_keys(value):
                    raise QueryError("$not requires an operator expression")
                inner, p = self._compile_scalar_ops(elem, dict(value))
                sql = f"(NOT ({inner}))"
            else:
                raise QueryError(
                    f"unsupported operator inside $elemMatch: {op!r}"
                )
            parts.append(d.normalize(sql))
            params.extend(p)
        if not parts:
            return d.true_sql, []
        if len(parts) == 1:
            return parts[0], params
        return "(" + " AND ".join(parts) + ")", params


def _encoded_key(value: Any) -> str:
    import json

    return json.dumps(
        value,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    )
