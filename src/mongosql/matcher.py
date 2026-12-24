"""In-memory MongoDB-style matching used by aggregation and $pull."""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Any, Iterable, Mapping, Optional

from .errors import QueryError
from .paths import Path, get_path, parse_path
from .types import ObjectId

_NUMBER = (int, float)
_REGEX_FLAGS = {"i": re.IGNORECASE, "m": re.MULTILINE, "s": re.DOTALL, "x": re.VERBOSE}


def _is_op_dict(value: Any) -> bool:
    if not isinstance(value, Mapping):
        return False
    keys = [k for k in value if isinstance(k, str) and k.startswith("$")]
    if not keys:
        return False
    if len(keys) != len(value):
        raise QueryError("cannot mix operators and plain fields in the same object")
    return True


def eq_values(a: Any, b: Any) -> bool:
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, bool) or isinstance(b, bool):
        return isinstance(a, bool) and isinstance(b, bool) and a == b
    if isinstance(a, _NUMBER) and isinstance(b, _NUMBER):
        return a == b
    if isinstance(a, str) and isinstance(b, str):
        return a == b
    if isinstance(a, datetime) and isinstance(b, datetime):
        return _aware(a) == _aware(b)
    if isinstance(a, ObjectId) and isinstance(b, ObjectId):
        return a == b
    if isinstance(a, (bytes, bytearray)) and isinstance(b, (bytes, bytearray)):
        return bytes(a) == bytes(b)
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(eq_values(x, y) for x, y in zip(a, b))
    if isinstance(a, Mapping) and isinstance(b, Mapping):
        if len(a) != len(b):
            return False
        return all(
            k in b and eq_values(v, b[k]) for k, v in a.items()
        )
    return False


def _aware(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def compare_values(a: Any, b: Any) -> Optional[int]:
    """Type-bracketed comparison. Returns None when types are incomparable."""
    if a is None or b is None:
        return 0 if a is None and b is None else None
    if isinstance(a, bool) or isinstance(b, bool):
        if isinstance(a, bool) and isinstance(b, bool):
            return (a > b) - (a < b)
        return None
    if isinstance(a, _NUMBER) and isinstance(b, _NUMBER):
        return (a > b) - (a < b)
    if isinstance(a, str) and isinstance(b, str):
        return (a > b) - (a < b)
    if isinstance(a, datetime) and isinstance(b, datetime):
        aa, bb = _aware(a), _aware(b)
        return (aa > bb) - (aa < bb)
    if isinstance(a, ObjectId) and isinstance(b, ObjectId):
        return (a > b) - (a < b)
    if isinstance(a, (bytes, bytearray)) and isinstance(b, (bytes, bytearray)):
        aa, bb = bytes(a), bytes(b)
        return (aa > bb) - (aa < bb)
    return None


def type_matches(value: Any, type_name: str) -> bool:
    if type_name == "number":
        return isinstance(value, _NUMBER) and not isinstance(value, bool)
    if type_name == "string":
        return isinstance(value, str)
    if type_name == "bool":
        return isinstance(value, bool)
    if type_name == "array":
        return isinstance(value, list)
    if type_name == "object":
        return isinstance(value, Mapping)
    if type_name == "null":
        return value is None
    raise QueryError(f"unsupported $type name: {type_name!r}")


def _resolve(root: Any, segments: Path, pos: int) -> list[Any]:
    if pos == len(segments):
        return [root]
    segment = segments[pos]
    if isinstance(root, Mapping):
        key = str(segment)
        if key not in root:
            return []
        return _resolve(root[key], segments, pos + 1)
    if isinstance(root, list):
        if isinstance(segment, int):
            if 0 <= segment < len(root):
                return _resolve(root[segment], segments, pos + 1)
            return []
        out: list[Any] = []
        for item in root:
            out.extend(_resolve(item, segments, pos))
        return out
    return []


def resolve_values(doc: Any, field: str) -> list[Any]:
    return _resolve(doc, parse_path(field), 0)


def _iter_scalars(values: Iterable[Any]) -> Iterable[Any]:
    """Yield candidates plus elements of list candidates (Mongo array matching)."""
    for value in values:
        yield value
        if isinstance(value, list):
            for item in value:
                yield item


def _scalar_eq(value: Any, expected: Any) -> bool:
    return eq_values(value, expected)


def _field_eq(values: list[Any], expected: Any) -> bool:
    if expected is None:
        if not values:
            return True
        return any(_scalar_eq(v, None) for v in _iter_scalars(values))
    return any(_scalar_eq(v, expected) for v in _iter_scalars(values))


def _field_in(values: list[Any], candidates: Any) -> bool:
    if not isinstance(candidates, (list, tuple)):
        raise QueryError("$in/$nin requires a list")
    return any(_field_eq(values, item) for item in candidates)


def _range_match(value: Any, op: str, expected: Any) -> bool:
    # If value is an array, Mongo checks each element.
    candidates = value if isinstance(value, list) else [value]
    for item in candidates:
        cmp = compare_values(item, expected)
        if cmp is None:
            continue
        if op == "$gt" and cmp > 0:
            return True
        if op == "$gte" and cmp >= 0:
            return True
        if op == "$lt" and cmp < 0:
            return True
        if op == "$lte" and cmp <= 0:
            return True
    return False


def _compile_regex(pattern: Any, options: Any) -> "re.Pattern[str]":
    if not isinstance(pattern, str):
        raise QueryError("$regex requires a string pattern")
    if not isinstance(options, str):
        raise QueryError("$options must be a string")
    flags = 0
    for ch in options:
        if ch not in _REGEX_FLAGS:
            raise QueryError(f"unsupported $regex option: {ch!r}")
        flags |= _REGEX_FLAGS[ch]
    try:
        return re.compile(pattern, flags)
    except re.error as exc:
        raise QueryError(f"invalid regular expression: {exc}") from exc


def _regex_match(values: list[Any], regex: "re.Pattern[str]") -> bool:
    for candidate in _iter_scalars(values):
        if isinstance(candidate, str) and regex.search(candidate):
            return True
    return False


def _field_all(values: list[Any], required: Any) -> bool:
    if not isinstance(required, (list, tuple)):
        raise QueryError("$all requires a list")
    if not required:
        return False
    for candidate in values:
        if isinstance(candidate, list):
            ok = True
            for req in required:
                if isinstance(req, Mapping) and set(req.keys()) == {"$elemMatch"}:
                    if not any(matches_element(item, req["$elemMatch"]) for item in candidate):
                        ok = False
                        break
                elif not any(eq_values(item, req) for item in candidate):
                    ok = False
                    break
            if ok:
                return True
        else:
            if len(required) == 1 and not (
                isinstance(required[0], Mapping)
                and set(required[0].keys()) == {"$elemMatch"}
            ):
                if _field_eq([candidate], required[0]):
                    return True
    return False


def matches_element(element: Any, condition: Any) -> bool:
    """Match one element against an $elemMatch condition."""
    if isinstance(condition, Mapping):
        if not condition:
            return True
        if _is_op_dict(condition):
            return _field_condition([element], condition)
        if not isinstance(element, Mapping):
            return False
        return matches_document(element, condition)
    return eq_values(element, condition)


def _field_condition(values: list[Any], condition: Any) -> bool:
    if isinstance(condition, Mapping) and _is_op_dict(condition):
        ops = dict(condition)
        if "$options" in ops and "$regex" not in ops:
            raise QueryError("$options can only be used together with $regex")
        regex_flags = ops.get("$options", "")
        for op, expected in ops.items():
            if op == "$options":
                continue
            if op == "$exists":
                if not isinstance(expected, bool):
                    raise QueryError("$exists requires a boolean")
                if bool(values) != expected:
                    return False
            elif op == "$eq":
                if not _field_eq(values, expected):
                    return False
            elif op == "$ne":
                if _field_eq(values, expected):
                    return False
            elif op == "$in":
                if not _field_in(values, expected):
                    return False
            elif op == "$nin":
                if _field_in(values, expected):
                    return False
            elif op in ("$gt", "$gte", "$lt", "$lte"):
                if expected is None or isinstance(expected, bool):
                    raise QueryError("range operators do not support null/boolean values")
                if not any(_range_match(v, op, expected) for v in values):
                    return False
            elif op == "$regex":
                regex = _compile_regex(expected, regex_flags)
                if not _regex_match(values, regex):
                    return False
            elif op == "$size":
                if isinstance(expected, bool) or not isinstance(expected, int) or expected < 0:
                    raise QueryError("$size requires a non-negative integer")
                if not any(isinstance(v, list) and len(v) == expected for v in values):
                    return False
            elif op == "$all":
                if not any(_field_all([v], expected) for v in values):
                    return False
            elif op == "$elemMatch":
                if not isinstance(expected, Mapping):
                    raise QueryError("$elemMatch requires an object")
                if not any(
                    isinstance(v, list)
                    and any(matches_element(item, expected) for item in v)
                    for v in values
                ):
                    return False
            elif op == "$mod":
                if (
                    not isinstance(expected, (list, tuple))
                    or len(expected) != 2
                    or isinstance(expected[0], bool)
                    or isinstance(expected[1], bool)
                    or not isinstance(expected[0], int)
                    or not isinstance(expected[1], int)
                ):
                    raise QueryError("$mod requires [divisor, remainder] integers")
                if expected[0] == 0:
                    raise QueryError("$mod divisor may not be zero")
                found = False
                for candidate in _iter_scalars(values):
                    if (
                        isinstance(candidate, _NUMBER)
                        and not isinstance(candidate, bool)
                        and int(candidate) % expected[0] == expected[1]
                    ):
                        found = True
                        break
                if not found:
                    return False
            elif op == "$type":
                names = [expected] if isinstance(expected, str) else expected
                if not isinstance(names, (list, tuple)) or not names:
                    raise QueryError("$type requires a type name or a list of names")
                matched = False
                for candidate in _iter_scalars(values):
                    for name in names:
                        if not isinstance(name, str):
                            raise QueryError("$type names must be strings")
                        if type_matches(candidate, name):
                            matched = True
                            break
                    if matched:
                        break
                if not matched:
                    return False
            elif op == "$not":
                if isinstance(expected, str):
                    inner_condition: Any = {"$regex": expected}
                elif isinstance(expected, Mapping) and _is_op_dict(expected):
                    inner_condition = dict(expected)
                else:
                    raise QueryError("$not requires an operator expression")
                if _field_condition(values, inner_condition):
                    return False
            else:
                raise QueryError(f"unsupported query operator: {op!r}")
        return True
    # Plain equality (including embedded documents and arrays).
    return _field_eq(values, condition)


def matches_document(doc: Any, filter: Any) -> bool:
    if filter is None:
        return True
    if not isinstance(filter, Mapping):
        raise QueryError("filter must be a mapping")
    for key, condition in filter.items():
        if not isinstance(key, str):
            raise QueryError("filter field names must be strings")
        if key == "$and":
            if not isinstance(condition, (list, tuple)):
                raise QueryError("$and requires a list")
            if not all(matches_document(doc, sub) for sub in condition):
                return False
        elif key == "$or":
            if not isinstance(condition, (list, tuple)):
                raise QueryError("$or requires a list")
            if not condition or not any(matches_document(doc, sub) for sub in condition):
                return False
        elif key == "$nor":
            if not isinstance(condition, (list, tuple)):
                raise QueryError("$nor requires a list")
            if any(matches_document(doc, sub) for sub in condition):
                return False
        elif key.startswith("$"):
            raise QueryError(f"unsupported top-level query operator: {key!r}")
        else:
            values = resolve_values(doc, key)
            if not _field_condition(values, condition):
                return False
    return True


def pull_matches(element: Any, condition: Any) -> bool:
    """Whether an array element should be removed by ``$pull``."""
    if isinstance(condition, Mapping):
        if _is_op_dict(condition):
            return _field_condition([element], condition)
        return matches_element(element, condition)
    return eq_values(element, condition)
