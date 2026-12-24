"""Document path helpers, nested get/set/unset, and projections."""

from __future__ import annotations

import copy
import re
from typing import Any, Iterable, Mapping, Sequence, Union

from .errors import OperationError, QueryError, WriteError
from .types import MISSING

PathSegment = Union[str, int]
Path = Sequence[PathSegment]

_SIMPLE_FIELD = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_INDEX_SEGMENT = re.compile(r"^(0|[1-9][0-9]*)$")


def parse_path(path: Union[str, Sequence[PathSegment]]) -> list[PathSegment]:
    """Parse ``"a.b.0.c"`` into ``["a", "b", 0, "c"]``."""
    if isinstance(path, (list, tuple)):
        segments: list[PathSegment] = []
        for raw in path:
            if isinstance(raw, bool) or not isinstance(raw, (str, int)):
                raise QueryError(f"invalid path segment: {raw!r}")
            if isinstance(raw, int):
                if raw < 0:
                    raise QueryError("array index in a path may not be negative")
                segments.append(raw)
            else:
                segments.extend(_parse_string_segment(raw))
        if not segments:
            raise QueryError("field path may not be empty")
        return segments
    if not isinstance(path, str):
        raise QueryError(f"field path must be a string, got {type(path).__name__}")
    if path == "":
        raise QueryError("field path may not be empty")
    if path.startswith("$"):
        raise QueryError(f"field path may not start with '$': {path!r}")
    segments = []
    for part in path.split("."):
        segments.extend(_parse_string_segment(part))
    if not segments:
        raise QueryError("field path may not be empty")
    return segments


def _parse_string_segment(part: str) -> list[PathSegment]:
    if part == "":
        raise QueryError("field path contains an empty segment")
    if part.startswith("$"):
        raise QueryError(f"field path segment may not start with '$': {part!r}")
    if '"' in part or "\\" in part or "\x00" in part:
        raise QueryError(f"field path segment contains unsupported characters: {part!r}")
    if _INDEX_SEGMENT.match(part):
        return [int(part)]
    return [part]


def canonical_path(path: Union[str, Sequence[PathSegment]]) -> str:
    segments = parse_path(path)
    return ".".join(str(segment) for segment in segments)


def _coerce_segment_for_mapping(segment: PathSegment) -> str:
    return str(segment)


def get_path(doc: Any, segments: Path) -> Any:
    """Fetch a value; returns :data:`MISSING` when any part is missing."""
    current = doc
    for segment in segments:
        if isinstance(current, Mapping):
            key = _coerce_segment_for_mapping(segment)
            if key not in current:
                return MISSING
            current = current[key]
        elif isinstance(current, list):
            if not isinstance(segment, int):
                return MISSING
            if segment < 0 or segment >= len(current):
                return MISSING
            current = current[segment]
        else:
            return MISSING
    return current


def get_path_or_list_index(doc: Any, segments: Path) -> Any:
    return get_path(doc, segments)


def set_path(doc: dict, segments: Path, value: Any) -> None:
    """Set a dotted/nested path, creating intermediate containers and padding arrays."""
    if not segments:
        raise WriteError("cannot assign to an empty path")
    _set_path_simple(doc, list(segments), 0, value)


def _set_path_simple(current: Any, segments: Path, pos: int, value: Any) -> Any:
    """Recursive setter that returns the (possibly new) container."""
    if pos == len(segments):
        return value
    segment = segments[pos]
    if isinstance(segment, int):
        if not isinstance(current, list):
            if current is None:
                current = []
            elif isinstance(current, dict):
                # numeric key on object? not supported for insert path
                raise WriteError(f"cannot index into object with array index {segment}")
            else:
                raise WriteError(f"cannot index into non-array value with {segment}")
        while len(current) <= segment:
            current.append(None)
        current[segment] = _set_path_simple(current[segment], segments, pos + 1, value)
        return current
    # string segment
    if not isinstance(current, dict):
        if current is None:
            current = {}
        else:
            raise WriteError(f"cannot traverse through non-object value at {segment!r}")
    key = segment
    current[key] = _set_path_simple(current.get(key), segments, pos + 1, value)
    return current


def unset_path(doc: Any, segments: Path) -> bool:
    """Remove a field. Array elements are set to ``None`` (MongoDB behavior)."""
    if not segments:
        return False
    parent = doc
    for segment in segments[:-1]:
        if isinstance(parent, dict):
            key = str(segment)
            if key not in parent:
                return False
            parent = parent[key]
        elif isinstance(parent, list):
            if not isinstance(segment, int) or segment < 0 or segment >= len(parent):
                return False
            parent = parent[segment]
        else:
            return False
    last = segments[-1]
    if isinstance(parent, dict):
        key = str(last)
        if key in parent:
            del parent[key]
            return True
        return False
    if isinstance(parent, list):
        if isinstance(last, int) and 0 <= last < len(parent):
            if parent[last] is not None:
                parent[last] = None
                return True
        return False
    return False


# ---------------------------------------------------------------------------
# Projection
# ---------------------------------------------------------------------------

def _copy_value(value: Any) -> Any:
    return copy.deepcopy(value)


def normalize_projection(projection: Any) -> dict[str, Any]:
    if projection is None:
        return {}
    if isinstance(projection, (list, tuple, set)):
        result: dict[str, Any] = {}
        for field in projection:
            if not isinstance(field, str):
                raise OperationError("projection lists must contain field names")
            result[field] = 1
        return result
    if not isinstance(projection, Mapping):
        raise OperationError("projection must be a mapping or a list of field names")
    return dict(projection)


def project_document(doc: Mapping[str, Any], projection: Any) -> dict[str, Any]:
    """Apply a MongoDB-style inclusion/exclusion projection to a document."""
    spec = normalize_projection(projection)
    if not spec:
        return _copy_value(dict(doc))

    includes: list[str] = []
    excludes: list[str] = []
    for field, flag in spec.items():
        parse_path(field)  # validate
        if flag in (1, True):
            includes.append(field)
        elif flag in (0, False):
            excludes.append(field)
        else:
            raise OperationError(
                f"projection values must be 1/True or 0/False, got {flag!r} "
                f"for {field!r}; use aggregate() for computed fields"
            )

    if includes and excludes:
        # The _id field may be excluded while including other fields.
        if any(field != "_id" for field in excludes):
            raise OperationError(
                "projection cannot mix inclusion and exclusion (except for _id)"
            )
    include_mode = bool(includes)

    if include_mode:
        result: dict[str, Any] = {}
        if "_id" in doc and "_id" not in excludes:
            result["_id"] = _copy_value(doc["_id"])
        for field in includes:
            if field == "_id":
                continue
            segments = parse_path(field)
            extracted = _include_from_value(doc, segments)
            if extracted is not MISSING:
                _deep_merge(result, extracted)
        return result

    result = _copy_value(dict(doc))
    for field in excludes:
        segments = parse_path(field)
        _exclude_from_value(result, segments)
    return result


def _include_from_value(value: Any, segments: Path) -> Any:
    """Return a nested fragment containing only ``segments`` from ``value``."""
    if not segments:
        return _copy_value(value)
    segment = segments[0]
    rest = segments[1:]
    if isinstance(value, Mapping):
        key = str(segment)
        if key not in value:
            return MISSING
        child = _include_from_value(value[key], rest)
        if child is MISSING:
            return MISSING
        return {key: child}
    if isinstance(value, list):
        if isinstance(segment, int):
            if segment < 0 or segment >= len(value):
                return MISSING
            child = _include_from_value(value[segment], rest)
            return MISSING if child is MISSING else [child]
        out = []
        for item in value:
            child = _include_from_value(item, segments)
            if child is not MISSING:
                out.append(child)
        return out if out else MISSING
    return MISSING


def _deep_merge(target: Any, source: Any) -> Any:
    if isinstance(target, dict) and isinstance(source, dict):
        for key, value in source.items():
            if key in target:
                target[key] = _deep_merge(target[key], value)
            else:
                target[key] = value
        return target
    if isinstance(target, list) and isinstance(source, list) and len(target) == len(source):
        for index, value in enumerate(source):
            target[index] = _deep_merge(target[index], value)
        return target
    return source


def _exclude_from_value(value: Any, segments: Path) -> None:
    if not segments:
        return
    segment = segments[0]
    rest = segments[1:]
    if isinstance(value, dict):
        key = str(segment)
        if key not in value:
            return
        if not rest:
            del value[key]
        else:
            _exclude_from_value(value[key], rest)
        return
    if isinstance(value, list):
        if isinstance(segment, int):
            if 0 <= segment < len(value) and rest:
                _exclude_from_value(value[segment], rest)
        else:
            for item in value:
                _exclude_from_value(item, segments)
