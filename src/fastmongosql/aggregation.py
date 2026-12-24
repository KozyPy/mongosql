"""A practical subset of the MongoDB aggregation pipeline."""

from __future__ import annotations

import copy
import functools
from datetime import datetime, timezone
from typing import Any, Callable, Iterable, Mapping, Optional

from .errors import OperationError, QueryError
from .matcher import compare_values, eq_values, matches_document
from .paths import Path, get_path, parse_path, set_path, unset_path
from .types import MISSING, ObjectId, encode_value, encoded_json


def _sort_rank(value: Any) -> int:
    if value is MISSING or value is None:
        return 0
    if isinstance(value, bool):
        return 1
    if isinstance(value, (int, float)):
        return 2
    if isinstance(value, str):
        return 3
    if isinstance(value, datetime):
        return 4
    if isinstance(value, ObjectId):
        return 5
    if isinstance(value, (bytes, bytearray)):
        return 6
    if isinstance(value, list):
        return 7
    if isinstance(value, Mapping):
        return 8
    return 9


def compare_sort_values(a: Any, b: Any) -> int:
    ra, rb = _sort_rank(a), _sort_rank(b)
    if ra != rb:
        return -1 if ra < rb else 1
    if ra == 0:
        return 0
    if ra == 1:
        return (a > b) - (a < b)
    if ra in (2, 3, 4, 5, 6):
        if ra == 4:
            aa = a if a.tzinfo else a.replace(tzinfo=timezone.utc)
            bb = b if b.tzinfo else b.replace(tzinfo=timezone.utc)
            return (aa > bb) - (aa < bb)
        if ra == 1:
            return (a > b) - (a < b)
        return (a > b) - (a < b)
    try:
        ja = encoded_json(encode_value(a))
        jb = encoded_json(encode_value(b))
    except Exception:
        ja, jb = repr(a), repr(b)
    return (ja > jb) - (ja < jb)


def sort_documents(docs: list[dict], spec: Any) -> list[dict]:
    if not isinstance(spec, Mapping) or not spec:
        raise QueryError("$sort requires a non-empty mapping of field: 1/-1")
    fields: list[tuple[str, int]] = []
    for field, direction in spec.items():
        if not isinstance(field, str):
            raise QueryError("$sort field names must be strings")
        if direction not in (1, -1):
            raise QueryError("$sort direction must be 1 or -1")
        fields.append((field, int(direction)))

    def comparator(left: dict, right: dict) -> int:
        for field, direction in fields:
            lv = get_path(left, parse_path(field))
            rv = get_path(right, parse_path(field))
            cmp = compare_sort_values(lv, rv)
            if cmp:
                return cmp * direction
        return 0

    return sorted(docs, key=functools.cmp_to_key(comparator))


# ---------------------------------------------------------------------------
# Expression evaluation
# ---------------------------------------------------------------------------

def _to_number(value: Any) -> Any:
    if value is MISSING or value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise QueryError(f"expected a number, got {type(value).__name__}")
    return value


def _truthy(value: Any) -> bool:
    if value is MISSING or value is None or value is False:
        return False
    if isinstance(value, (int, float)) and not isinstance(value, bool) and value == 0:
        return False
    return True


def _require_list(value: Any, op: str) -> list:
    if not isinstance(value, (list, tuple)):
        raise QueryError(f"{op} requires a list expression")
    return list(value)


def _like_null(value: Any) -> Any:
    return None if value is MISSING else value


def eval_expr(expr: Any, doc: Mapping[str, Any], root: Optional[Mapping[str, Any]] = None) -> Any:
    """Evaluate an aggregation expression. Missing fields return ``MISSING``."""
    if root is None:
        root = doc
    if isinstance(expr, str):
        if expr == "$$ROOT" or expr == "$$CURRENT":
            return root
        if expr.startswith("$$"):
            raise QueryError(f"unsupported aggregation variable: {expr!r}")
        if expr.startswith("$"):
            if len(expr) == 1:
                return expr
            return get_path(doc, parse_path(expr[1:]))
        return expr
    if isinstance(expr, list):
        return [_like_null(eval_expr(item, doc, root)) for item in expr]
    if isinstance(expr, Mapping):
        if not expr:
            return {}
        dollar_keys = [k for k in expr if isinstance(k, str) and k.startswith("$")]
        if dollar_keys:
            if len(expr) != 1:
                raise QueryError(
                    "an aggregation expression object with an operator must have "
                    "exactly one key"
                )
            op, arg = next(iter(expr.items()))
            return _eval_operator(op, arg, doc, root)
        return {
            str(key): _like_null(eval_expr(value, doc, root))
            for key, value in expr.items()
        }
    return expr


def _eval_operator(op: str, arg: Any, doc: Mapping[str, Any], root: Mapping[str, Any]) -> Any:
    if op == "$literal":
        return arg

    if op in ("$add", "$multiply"):
        args = arg if isinstance(arg, (list, tuple)) else [arg]
        values = [_to_number(eval_expr(a, doc, root)) for a in args]
        if any(v is None for v in values):
            return None
        result = 0 if op == "$add" else 1
        for value in values:
            result = result + value if op == "$add" else result * value
        return result

    if op == "$subtract":
        args = _require_list(arg, op)
        if len(args) != 2:
            raise QueryError("$subtract requires exactly two arguments")
        a = _to_number(eval_expr(args[0], doc, root))
        b = _to_number(eval_expr(args[1], doc, root))
        if a is None or b is None:
            return None
        return a - b

    if op == "$divide":
        args = _require_list(arg, op)
        if len(args) != 2:
            raise QueryError("$divide requires exactly two arguments")
        a = _to_number(eval_expr(args[0], doc, root))
        b = _to_number(eval_expr(args[1], doc, root))
        if a is None or b is None:
            return None
        if b == 0:
            raise QueryError("$divide: division by zero")
        return a / b

    if op == "$mod":
        args = _require_list(arg, op)
        if len(args) != 2:
            raise QueryError("$mod requires exactly two arguments")
        a = _to_number(eval_expr(args[0], doc, root))
        b = _to_number(eval_expr(args[1], doc, root))
        if a is None or b is None:
            return None
        if b == 0:
            raise QueryError("$mod: division by zero")
        return a % b

    if op in ("$abs", "$ceil", "$floor"):
        value = _to_number(eval_expr(arg, doc, root))
        if value is None:
            return None
        if op == "$abs":
            return abs(value)
        import math

        return math.ceil(value) if op == "$ceil" else math.floor(value)

    if op == "$round":
        args = arg if isinstance(arg, (list, tuple)) else [arg]
        if len(args) not in (1, 2):
            raise QueryError("$round requires one or two arguments")
        value = _to_number(eval_expr(args[0], doc, root))
        place = int(_to_number(eval_expr(args[1], doc, root)) or 0) if len(args) == 2 else 0
        if value is None:
            return None
        return round(value, place)

    if op == "$concat":
        args = _require_list(arg, op)
        parts = []
        for a in args:
            value = eval_expr(a, doc, root)
            if value is MISSING or value is None:
                return None
            if not isinstance(value, str):
                raise QueryError("$concat arguments must be strings")
            parts.append(value)
        return "".join(parts)

    if op in ("$toUpper", "$toLower"):
        value = _like_null(eval_expr(arg, doc, root))
        if value is None:
            return ""
        if not isinstance(value, str):
            raise QueryError(f"{op} requires a string")
        return value.upper() if op == "$toUpper" else value.lower()

    if op == "$strLenCP":
        value = _like_null(eval_expr(arg, doc, root))
        if value is None:
            return 0
        if not isinstance(value, str):
            raise QueryError("$strLenCP requires a string")
        return len(value)

    if op in ("$substrCP", "$substr", "$substrBytes"):
        args = _require_list(arg, op)
        if len(args) != 3:
            raise QueryError(f"{op} requires three arguments")
        text = _like_null(eval_expr(args[0], doc, root))
        start = int(_to_number(eval_expr(args[1], doc, root)) or 0)
        length = int(_to_number(eval_expr(args[2], doc, root)) or 0)
        if text is None:
            return ""
        if not isinstance(text, str):
            raise QueryError(f"{op} requires a string")
        if start < 0:
            start = 0
        if length <= 0:
            return ""
        return text[start : start + length]

    if op == "$ifNull":
        args = _require_list(arg, op)
        if len(args) < 2:
            raise QueryError("$ifNull requires at least two arguments")
        for item in args[:-1]:
            value = eval_expr(item, doc, root)
            if value is not MISSING and value is not None:
                return value
        return _like_null(eval_expr(args[-1], doc, root))

    if op == "$cond":
        if isinstance(arg, Mapping):
            if set(arg.keys()) != {"if", "then", "else"}:
                raise QueryError("$cond requires if/then/else")
            condition = _truthy(eval_expr(arg["if"], doc, root))
            return eval_expr(arg["then"] if condition else arg["else"], doc, root)
        args = _require_list(arg, op)
        if len(args) != 3:
            raise QueryError("$cond requires three arguments")
        condition = _truthy(eval_expr(args[0], doc, root))
        return eval_expr(args[1] if condition else args[2], doc, root)

    if op in ("$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$cmp"):
        args = _require_list(arg, op)
        if len(args) != 2:
            raise QueryError(f"{op} requires exactly two arguments")
        a = eval_expr(args[0], doc, root)
        b = eval_expr(args[1], doc, root)
        if op == "$eq":
            return eq_values(a, b)
        if op == "$ne":
            return not eq_values(a, b)
        cmp = compare_values(a, b)
        if cmp is None:
            cmp = compare_sort_values(a, b)
        if op == "$cmp":
            return cmp
        if op == "$gt":
            return cmp > 0
        if op == "$gte":
            return cmp >= 0
        if op == "$lt":
            return cmp < 0
        return cmp <= 0

    if op == "$and":
        args = arg if isinstance(arg, (list, tuple)) else [arg]
        return all(_truthy(eval_expr(a, doc, root)) for a in args)

    if op == "$or":
        args = arg if isinstance(arg, (list, tuple)) else [arg]
        return any(_truthy(eval_expr(a, doc, root)) for a in args)

    if op == "$not":
        args = arg if isinstance(arg, (list, tuple)) else [arg]
        if len(args) != 1:
            raise QueryError("$not requires one argument")
        return not _truthy(eval_expr(args[0], doc, root))

    if op == "$in":
        args = _require_list(arg, op)
        if len(args) != 2:
            raise QueryError("$in requires two arguments")
        value = eval_expr(args[0], doc, root)
        array = _like_null(eval_expr(args[1], doc, root))
        if not isinstance(array, list):
            return False
        return any(eq_values(value, item) for item in array)

    if op == "$size":
        value = _like_null(eval_expr(arg, doc, root))
        if isinstance(value, list):
            return len(value)
        raise QueryError("$size requires an array")

    if op == "$isArray":
        value = _like_null(eval_expr(arg, doc, root))
        return isinstance(value, list)

    if op == "$arrayElemAt":
        args = _require_list(arg, op)
        if len(args) != 2:
            raise QueryError("$arrayElemAt requires two arguments")
        array = _like_null(eval_expr(args[0], doc, root))
        index = eval_expr(args[1], doc, root)
        if array is MISSING or array is None:
            return MISSING
        if not isinstance(array, list) or isinstance(index, bool) or not isinstance(index, int):
            raise QueryError("$arrayElemAt requires an array and an integer index")
        if index < 0:
            index = len(array) + index
        if index < 0 or index >= len(array):
            return MISSING
        return array[index]

    if op in ("$first", "$last"):
        value = _like_null(eval_expr(arg, doc, root))
        if value is None:
            return MISSING
        if not isinstance(value, list):
            raise QueryError(f"{op} requires an array")
        if not value:
            return MISSING
        return value[0] if op == "$first" else value[-1]

    if op == "$concatArrays":
        args = _require_list(arg, op)
        out: list[Any] = []
        for a in args:
            value = eval_expr(a, doc, root)
            if value is MISSING or value is None:
                return None
            if not isinstance(value, list):
                raise QueryError("$concatArrays requires arrays")
            out.extend(value)
        return out

    if op == "$mergeObjects":
        args = arg if isinstance(arg, (list, tuple)) else [arg]
        out: dict[str, Any] = {}
        for a in args:
            value = _like_null(eval_expr(a, doc, root))
            if value is None:
                continue
            if not isinstance(value, Mapping):
                raise QueryError("$mergeObjects requires objects")
            out.update(value)
        return out

    raise QueryError(f"unsupported aggregation expression operator: {op!r}")


# ---------------------------------------------------------------------------
# Pipeline stages
# ---------------------------------------------------------------------------

def _check_projection_expr(value: Any) -> tuple[str, Any]:
    if value in (1, True):
        return ("include", None)
    if value in (0, False):
        return ("exclude", None)
    return ("expr", value)


def _stage_project(docs: list[dict], spec: Any) -> list[dict]:
    if not isinstance(spec, Mapping) or not spec:
        raise QueryError("$project requires a non-empty mapping")
    parsed: list[tuple[str, Path, str, Any]] = []
    has_include = False
    has_exclude = False
    for field, value in spec.items():
        if not isinstance(field, str):
            raise QueryError("$project field names must be strings")
        segments = parse_path(field)
        kind, expr = _check_projection_expr(value)
        if kind == "include":
            has_include = True
        elif kind == "exclude":
            if field != "_id":
                has_exclude = True
        else:
            has_include = True
        parsed.append((field, segments, kind, expr))
    if has_include and has_exclude:
        raise QueryError("$project cannot mix inclusion and exclusion (except _id)")

    out_docs: list[dict] = []
    include_mode = has_include
    for doc in docs:
        if include_mode:
            new_doc: dict[str, Any] = {}
            id_excluded = any(
                field == "_id" and kind == "exclude" for field, _, kind, _ in parsed
            )
            if not id_excluded and "_id" in doc:
                new_doc["_id"] = copy.deepcopy(doc["_id"])
            for field, segments, kind, expr in parsed:
                if field == "_id" and kind == "exclude":
                    continue
                if kind == "include":
                    value = get_path(doc, segments)
                    if value is MISSING:
                        continue
                    value = copy.deepcopy(value)
                elif kind == "exclude":
                    continue
                else:
                    value = eval_expr(expr, doc)
                    if value is MISSING:
                        continue
                    value = copy.deepcopy(value)
                if segments == ["_id"] and "_id" in new_doc:
                    new_doc["_id"] = value
                else:
                    set_path(new_doc, segments, value)
            out_docs.append(new_doc)
        else:
            new_doc = copy.deepcopy(doc)
            for field, segments, kind, _ in parsed:
                if kind == "exclude":
                    unset_path(new_doc, segments)
            out_docs.append(new_doc)
    return out_docs


def _stage_add_fields(docs: list[dict], spec: Any) -> list[dict]:
    if not isinstance(spec, Mapping):
        raise QueryError("$addFields/$set requires a mapping")
    parsed = [(field, parse_path(field), value) for field, value in spec.items()]
    out = []
    for doc in docs:
        new_doc = copy.deepcopy(doc)
        for field, segments, expr in parsed:
            value = eval_expr(expr, doc)
            if value is MISSING:
                continue
            set_path(new_doc, segments, copy.deepcopy(value))
        out.append(new_doc)
    return out


def _stage_unset(docs: list[dict], spec: Any) -> list[dict]:
    fields = [spec] if isinstance(spec, str) else spec
    if not isinstance(fields, (list, tuple)):
        raise QueryError("$unset requires a field name or list of field names")
    parsed = [parse_path(f) for f in fields]
    out = []
    for doc in docs:
        new_doc = copy.deepcopy(doc)
        for segments in parsed:
            unset_path(new_doc, segments)
        out.append(new_doc)
    return out


def _stage_unwind(docs: list[dict], spec: Any) -> list[dict]:
    preserve = False
    include_index: Optional[str] = None
    if isinstance(spec, str):
        path = spec
    elif isinstance(spec, Mapping):
        path = spec.get("path")
        preserve = bool(spec.get("preserveNullAndEmptyArrays", False))
        include_index = spec.get("includeArrayIndex")
        if include_index is not None and not isinstance(include_index, str):
            raise QueryError("includeArrayIndex must be a string")
    else:
        raise QueryError("$unwind requires a path string or options object")
    if not isinstance(path, str) or not path.startswith("$"):
        raise QueryError("$unwind path must be a string starting with '$'")
    segments = parse_path(path[1:])
    out: list[dict] = []
    for doc in docs:
        value = get_path(doc, segments)
        if value is MISSING or value is None:
            if preserve:
                out.append(copy.deepcopy(doc))
            continue
        if not isinstance(value, list):
            out.append(copy.deepcopy(doc))
            continue
        if not value:
            if preserve:
                new_doc = copy.deepcopy(doc)
                unset_path(new_doc, segments)
                out.append(new_doc)
            continue
        for index, item in enumerate(value):
            new_doc = copy.deepcopy(doc)
            set_path(new_doc, segments, copy.deepcopy(item))
            if include_index:
                set_path(new_doc, parse_path(include_index), index)
            out.append(new_doc)
    return out


_GROUP_ACCUMULATORS = {
    "$sum",
    "$avg",
    "$min",
    "$max",
    "$first",
    "$last",
    "$push",
    "$addToSet",
    "$count",
}


def _group_key(value: Any) -> str:
    return encoded_json(encode_value(value))


def _stage_group(docs: list[dict], spec: Any) -> list[dict]:
    if not isinstance(spec, Mapping) or "_id" not in spec:
        raise QueryError("$group requires an _id expression")
    accumulators: list[tuple[str, str, Any]] = []
    for field, acc in spec.items():
        if field == "_id":
            continue
        if not isinstance(acc, Mapping) or len(acc) != 1:
            raise QueryError(f"$group accumulator for {field!r} must have one operator")
        op, expr = next(iter(acc.items()))
        if op not in _GROUP_ACCUMULATORS:
            raise QueryError(f"unsupported $group accumulator: {op!r}")
        accumulators.append((field, op, expr))

    groups: dict[str, dict] = {}
    for doc in docs:
        key_value = _like_null(eval_expr(spec["_id"], doc))
        key = _group_key(key_value)
        group = groups.get(key)
        if group is None:
            state = {
                "key": key_value,
                "count": 0,
                "acc": {},
            }
            for field, op, _expr in accumulators:
                if op in ("$sum", "$avg"):
                    state["acc"][field] = {"total": 0, "count": 0}
                elif op in ("$min", "$max"):
                    state["acc"][field] = {"value": MISSING}
                elif op == "$first":
                    state["acc"][field] = {"set": False, "value": None}
                elif op == "$last":
                    state["acc"][field] = {"value": None}
                elif op == "$push":
                    state["acc"][field] = []
                elif op == "$addToSet":
                    state["acc"][field] = {"seen": set(), "values": []}
                elif op == "$count":
                    state["acc"][field] = 0
            group = state
            groups[key] = group

        group["count"] += 1
        for field, op, expr in accumulators:
            value = eval_expr(expr, doc)
            slot = group["acc"][field]
            if op == "$sum":
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    slot["total"] += value
            elif op == "$avg":
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    slot["total"] += value
                    slot["count"] += 1
            elif op == "$min":
                if value is not MISSING and value is not None:
                    if slot["value"] is MISSING or compare_sort_values(value, slot["value"]) < 0:
                        slot["value"] = value
            elif op == "$max":
                if value is not MISSING and value is not None:
                    if slot["value"] is MISSING or compare_sort_values(value, slot["value"]) > 0:
                        slot["value"] = value
            elif op == "$first":
                if not slot["set"]:
                    slot["set"] = True
                    slot["value"] = _like_null(value)
            elif op == "$last":
                slot["value"] = _like_null(value)
            elif op == "$push":
                slot.append(_like_null(copy.deepcopy(value)))
            elif op == "$addToSet":
                key_val = _group_key(_like_null(value))
                if key_val not in slot["seen"]:
                    slot["seen"].add(key_val)
                    slot["values"].append(_like_null(copy.deepcopy(value)))
            elif op == "$count":
                group["acc"][field] += 1

    out: list[dict] = []
    for group in groups.values():
        result: dict[str, Any] = {"_id": group["key"]}
        for field, op, _expr in accumulators:
            slot = group["acc"][field]
            if op == "$sum":
                result[field] = slot["total"]
            elif op == "$avg":
                result[field] = (
                    slot["total"] / slot["count"] if slot["count"] else None
                )
            elif op in ("$min", "$max"):
                result[field] = None if slot["value"] is MISSING else slot["value"]
            elif op in ("$first", "$last"):
                result[field] = slot["value"]
            elif op == "$push":
                result[field] = slot
            elif op == "$addToSet":
                result[field] = slot["values"]
            elif op == "$count":
                result[field] = slot
        out.append(result)
    return out


def _stage_replace_root(docs: list[dict], spec: Any, *, expression_form: bool) -> list[dict]:
    if expression_form:
        expr = spec
    else:
        if not isinstance(spec, Mapping) or set(spec.keys()) != {"newRoot"}:
            raise QueryError("$replaceRoot requires {'newRoot': <expression>}")
        expr = spec["newRoot"]
    out: list[dict] = []
    for doc in docs:
        value = eval_expr(expr, doc)
        if not isinstance(value, Mapping):
            raise OperationError("$replaceRoot/$replaceWith expression must evaluate to an object")
        out.append(copy.deepcopy(dict(value)))
    return out


def run_pipeline(collection: Any, pipeline: Any) -> list[dict]:
    if not isinstance(pipeline, (list, tuple)):
        raise QueryError("aggregate() pipeline must be a list of stages")
    for stage in pipeline:
        if not isinstance(stage, Mapping) or len(stage) != 1:
            raise QueryError("each aggregation stage must be a single-key mapping")

    stages = list(pipeline)
    # Push a leading $match down to SQL so indexes can be used.
    if stages:
        first = stages[0]
        if "$match" in first:
            match_spec = first["$match"]
            collection._db._compiler_for(collection.name)  # ensure compiler valid
            docs = collection._fetch_documents(match_spec)
            stages = stages[1:]
        else:
            docs = collection._fetch_documents(None)
    else:
        docs = collection._fetch_documents(None)

    for stage in stages:
        name, spec = next(iter(stage.items()))
        if name == "$match":
            if not isinstance(spec, Mapping):
                raise QueryError("$match requires a filter mapping")
            docs = [doc for doc in docs if matches_document(doc, spec)]
        elif name == "$project":
            docs = _stage_project(docs, spec)
        elif name in ("$addFields", "$set"):
            docs = _stage_add_fields(docs, spec)
        elif name == "$unset":
            docs = _stage_unset(docs, spec)
        elif name == "$sort":
            docs = sort_documents(docs, spec)
        elif name == "$limit":
            if isinstance(spec, bool) or not isinstance(spec, int) or spec < 0:
                raise QueryError("$limit requires a non-negative integer")
            docs = docs[:spec]
        elif name == "$skip":
            if isinstance(spec, bool) or not isinstance(spec, int) or spec < 0:
                raise QueryError("$skip requires a non-negative integer")
            docs = docs[spec:]
        elif name == "$count":
            if (
                not isinstance(spec, str)
                or not spec
                or spec.startswith("$")
                or "." in spec
            ):
                raise QueryError("$count requires a valid field name")
            docs = [{spec: len(docs)}] if docs else []
        elif name == "$unwind":
            docs = _stage_unwind(docs, spec)
        elif name == "$group":
            docs = _stage_group(docs, spec)
        elif name == "$replaceRoot":
            docs = _stage_replace_root(docs, spec, expression_form=False)
        elif name == "$replaceWith":
            docs = _stage_replace_root(docs, spec, expression_form=True)
        else:
            raise QueryError(f"unsupported aggregation stage: {name!r}")
    return docs
