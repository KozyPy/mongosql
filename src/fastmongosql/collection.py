"""Collection API: documents, queries, updates, and indexes."""

from __future__ import annotations

import copy
import hashlib
import json
import re
import threading
import time
from datetime import datetime, timezone
from typing import Any, Iterable, Iterator, Mapping, Optional, Sequence, Tuple

from .aggregation import run_pipeline
from .compiler import QueryCompiler
from .database import Database, _SIDE_TABLE_PREFIX, _hash_name, validate_collection_name, _hash_name, validate_collection_name
from .dialects import DIALECTS
from .errors import (
    BulkWriteError,
    CollectionInvalid,
    DuplicateKeyError,
    OperationError,
    QueryError,
    WriteError,
)
from .matcher import eq_values, matches_document, pull_matches
from .paths import (
    canonical_path,
    get_path,
    parse_path,
    project_document,
    set_path,
    unset_path,
)
from .results import DeleteResult, InsertManyResult, InsertOneResult, UpdateResult
from .types import MISSING, ObjectId, decode_document, encode_document, encode_value, id_key


class Cursor:
    """A lazy cursor over the results of ``Collection.find``."""

    def __init__(
        self,
        collection: "Collection",
        filter: Any,
        projection: Any = None,
        sort: Any = None,
        skip: int = 0,
        limit: int = 0,
        batch_size: int = 1000,
    ) -> None:
        self._collection = collection
        self._filter = filter
        self._projection = projection
        self._sort = sort
        self._skip = int(skip)
        self._limit = int(limit)
        self._batch_size = int(batch_size) if batch_size else 1000
        self._executed = False
        self._cursor: Any = None
        self._rows: list[Any] = []
        self._pos = 0

    def sort(self, key_or_list: Any, direction: Optional[int] = None) -> "Cursor":
        if self._executed:
            raise OperationError("cannot sort after iteration has started")
        spec = self._normalize_sort(key_or_list, direction)
        if self._sort:
            self._sort = self._sort + spec
        else:
            self._sort = spec
        return self

    def skip(self, value: int) -> "Cursor":
        if self._executed:
            raise OperationError("cannot skip after iteration has started")
        self._skip = int(value)
        return self

    def limit(self, value: int) -> "Cursor":
        if self._executed:
            raise OperationError("cannot limit after iteration has started")
        self._limit = int(value)
        return self

    def projection(self, value: Any) -> "Cursor":
        if self._executed:
            raise OperationError("cannot change projection after iteration has started")
        self._projection = value
        return self

    def batch_size(self, value: int) -> "Cursor":
        self._batch_size = int(value)
        return self

    def _normalize_sort(self, key_or_list: Any, direction: Optional[int]) -> list[tuple[str, int]]:
        if isinstance(key_or_list, str):
            if direction is None:
                direction = 1
            return [(key_or_list, int(direction))]
        if isinstance(key_or_list, Mapping):
            return [(str(k), int(v)) for k, v in key_or_list.items()]
        if isinstance(key_or_list, (list, tuple)):
            result = []
            for item in key_or_list:
                if isinstance(item, (list, tuple)) and len(item) == 2:
                    result.append((str(item[0]), int(item[1])))
                elif isinstance(item, str):
                    result.append((item, 1))
                else:
                    raise OperationError("invalid sort specification")
            if direction is not None:
                result = [(f, int(direction)) for f, _ in result]
            return result
        raise OperationError("invalid sort specification")

    def _ensure_executed(self) -> None:
        if self._executed:
            return
        self._executed = True
        collection = self._collection
        table = collection._table()
        if table is None:
            self._rows = []
            return
        compiler = collection._compiler()
        sql, params = compiler.compile_filter(self._filter)
        order_by = compiler.compile_sort(self._sort or [])
        pieces = [f"SELECT doc FROM {collection._db.dialect.quote_ident(table)} WHERE {sql}"]
        if order_by:
            pieces.append(f"ORDER BY {order_by}")
        if self._limit:
            pieces.append(f"LIMIT {self._limit}")
        if self._skip:
            pieces.append(f"OFFSET {self._skip}")
        query = " ".join(pieces)
        cur = collection._db._backend.fetchmany_cursor(query, params)
        self._cursor = cur

    def _fetch_batch(self) -> None:
        if self._cursor is None:
            return
        rows = self._cursor.fetchmany(self._batch_size)
        if not rows:
            self._cursor.close()
            self._cursor = None
            return
        for row in rows:
            try:
                doc = decode_document(row[0])
            except Exception as exc:
                raise OperationError(f"could not decode document: {exc}") from exc
            if self._projection is not None:
                doc = project_document(doc, self._projection)
            self._rows.append(doc)

    def __iter__(self) -> "Cursor":
        self._ensure_executed()
        return self

    def __next__(self) -> dict[str, Any]:
        if self._pos >= len(self._rows):
            self._fetch_batch()
            if self._pos >= len(self._rows):
                raise StopIteration
        value = self._rows[self._pos]
        self._pos += 1
        return value

    def first(self) -> Optional[dict[str, Any]]:
        self._ensure_executed()
        if self._pos >= len(self._rows):
            self._fetch_batch()
        if self._pos >= len(self._rows):
            return None
        value = self._rows[self._pos]
        self._pos += 1
        return value

    def next(self) -> dict[str, Any]:
        value = self.__next__()
        return value

    def to_list(self) -> list[dict[str, Any]]:
        self._ensure_executed()
        while self._cursor is not None:
            self._fetch_batch()
        result = self._rows[self._pos :]
        self._pos = len(self._rows)
        return result

    def count(self) -> int:
        return self._collection.count_documents(self._filter)

    def close(self) -> None:
        if self._cursor is not None:
            try:
                self._cursor.close()
            except Exception:
                pass
            self._cursor = None

    def __del__(self) -> None:
        self.close()


class Collection:
    def __init__(self, database: Database, name: str) -> None:
        self._db = database
        self._name = name
        from .database import validate_collection_name

        validate_collection_name(name)
        self._lock = threading.RLock()

    @property
    def name(self) -> str:
        return self._name

    @property
    def database(self) -> Database:
        return self._db

    def __repr__(self) -> str:
        return f"Collection({self._name!r})"

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------
    def _table(self) -> Optional[str]:
        return self._db._table_for(self._name)

    def _ensure_table(self) -> str:
        return self._db._ensure_table(self._name)

    def _compiler(self) -> QueryCompiler:
        return self._db._compiler_for(self._name)

    def _indexes(self) -> list[dict]:
        return self._db._indexes_for(self._name)

    def _fetch_documents(self, filter: Any) -> list[dict]:
        table = self._table()
        if table is None:
            return []
        compiler = self._compiler()
        sql, params = compiler.compile_filter(filter)
        d = self._db.dialect
        query = f"SELECT doc FROM {d.quote_ident(table)} WHERE {sql}"
        rows = self._db._backend.fetchall(query, params)
        docs = []
        for row in rows:
            try:
                docs.append(decode_document(row[0]))
            except Exception as exc:
                raise OperationError(f"could not decode document: {exc}") from exc
        return docs

    def _side_table_for_index(self, meta: dict) -> Optional[str]:
        return meta.get("side_table")

    def _side_rows_for_field(self, field: str, doc: Mapping[str, Any]) -> list[tuple]:
        segments = parse_path(field)
        value = get_path(doc, segments)
        rows: list[tuple] = []
        if value is MISSING:
            return rows
        if isinstance(value, list):
            for item in value:
                if isinstance(item, list):
                    continue
                rows.append(self._side_row_for_value(doc_id=None, field=field, value=item))
            return rows
        rows.append(self._side_row_for_value(doc_id=None, field=field, value=value))
        return rows

    def _side_row_for_value(self, doc_id: str, field: str, value: Any) -> tuple:
        encoded = encode_value(value)
        key = json.dumps(encoded, ensure_ascii=False, separators=(",", ":"))
        if isinstance(value, bool):
            v_type = "bool"
        elif isinstance(value, int):
            v_type = "int"
        elif isinstance(value, float):
            v_type = "float"
        elif isinstance(value, str):
            v_type = "str"
        elif value is None:
            v_type = "null"
        elif isinstance(value, (datetime, ObjectId, bytes, bytearray)):
            v_type = "object"
        elif isinstance(value, Mapping):
            v_type = "object"
        else:
            v_type = "object"
        v_num = value if isinstance(value, (int, float)) and not isinstance(value, bool) else None
        v_text = value if isinstance(value, str) else (key if v_type == "object" else None)
        return (doc_id, key, v_type, v_num, v_text)

    def _maintain_side_indexes(
        self, doc_id: str, doc: Mapping[str, Any], *, delete: bool = False
    ) -> None:
        indexes = self._indexes()
        for meta in indexes:
            if meta.get("kind") != "array":
                continue
            side_table = meta.get("side_table")
            if not side_table:
                continue
            field = meta["spec"].get("field")
            if not field:
                continue
            d = self._db.dialect
            st = d.quote_ident(side_table)
            # Always clear existing rows for this document first.
            self._db._backend.execute(
                f"DELETE FROM {st} WHERE doc_id = {d.ph}", [doc_id]
            )
            if delete:
                continue
            rows = []
            for row in self._side_rows_for_field(field, doc):
                doc_id_val, key, v_type, v_num, v_text = row
                rows.append((doc_id, key, v_type, v_num, v_text))
            if rows:
                self._db._backend.executemany(
                    f"INSERT INTO {st} (doc_id, v_key, v_type, v_num, v_text) "
                    f"VALUES ({d.ph}, {d.ph}, {d.ph}, {d.ph}, {d.ph})",
                    rows,
                )

    def _prepare_document(self, doc: Mapping[str, Any], *, generate_id: bool = True) -> tuple[str, str, dict]:
        if not isinstance(doc, Mapping):
            raise WriteError(f"document must be a mapping, got {type(doc).__name__}")
        doc = dict(doc)
        if generate_id and "_id" not in doc:
            doc["_id"] = ObjectId()
        if "_id" not in doc:
            raise WriteError("document must contain an _id field")
        if isinstance(doc.get("_id"), list):
            raise WriteError("_id values may not be arrays")
        id_key_value, text = encode_document(doc)
        return id_key_value, text, doc

    def _handle_db_error(self, exc: BaseException) -> None:
        if self._db._backend.is_unique_violation(exc):
            index_name = self._db._backend.unique_constraint_name(exc)
            raise DuplicateKeyError(
                f"duplicate key error: {exc}",
                collection=self._name,
                index=index_name,
            ) from exc
        raise

    # ------------------------------------------------------------------
    # Insert
    # ------------------------------------------------------------------
    def insert_one(self, document: Mapping[str, Any]) -> InsertOneResult:
        table = self._ensure_table()
        id_key_value, text, prepared = self._prepare_document(document)
        d = self._db.dialect
        ph = d.ph
        with self._db._backend.transaction():
            try:
                self._db._backend.execute(
                    f"INSERT INTO {d.quote_ident(table)} (id, doc) VALUES ({ph}, {ph})",
                    [id_key_value, text],
                )
            except BaseException as exc:
                self._handle_db_error(exc)
            self._maintain_side_indexes(id_key_value, prepared)
        return InsertOneResult(inserted_id=prepared["_id"])

    def insert_many(
        self, documents: Sequence[Mapping[str, Any]], ordered: bool = True
    ) -> InsertManyResult:
        if not isinstance(documents, (list, tuple)):
            raise WriteError("insert_many requires a list of documents")
        if not documents:
            raise WriteError("insert_many requires at least one document")
        table = self._ensure_table()
        d = self._db.dialect
        ph = d.ph
        prepared_docs = []
        for doc in documents:
            id_key_value, text, prepared = self._prepare_document(doc)
            prepared_docs.append((id_key_value, text, prepared))

        inserted_ids: list[Any] = []
        errors: list[dict[str, Any]] = []
        with self._db._backend.transaction():
            for index, (id_key_value, text, prepared) in enumerate(prepared_docs):
                try:
                    with self._db._backend.transaction():
                        self._db._backend.execute(
                            f"INSERT INTO {d.quote_ident(table)} (id, doc) VALUES ({ph}, {ph})",
                            [id_key_value, text],
                        )
                        self._maintain_side_indexes(id_key_value, prepared)
                    inserted_ids.append(prepared["_id"])
                except BaseException as exc:
                    if self._db._backend.is_unique_violation(exc):
                        errors.append(
                            {
                                "index": index,
                                "code": 11000,
                                "errmsg": f"duplicate key error: {exc}",
                            }
                        )
                    else:
                        raise
                    if ordered:
                        break
        if errors:
            raise BulkWriteError(
                "bulk write error",
                inserted_ids=inserted_ids,
                write_errors=errors,
            )
        return InsertManyResult(inserted_ids=inserted_ids)

    # ------------------------------------------------------------------
    # Find
    # ------------------------------------------------------------------
    def find(
        self,
        filter: Any = None,
        projection: Any = None,
        *,
        sort: Any = None,
        skip: int = 0,
        limit: int = 0,
        batch_size: int = 1000,
    ) -> Cursor:
        cursor = Cursor(
            self,
            filter,
            projection=projection,
            skip=skip,
            limit=limit,
            batch_size=batch_size,
        )
        if sort is not None:
            cursor.sort(sort)
        return cursor

    def find_one(
        self,
        filter: Any = None,
        projection: Any = None,
        *,
        sort: Any = None,
        skip: int = 0,
    ) -> Optional[dict[str, Any]]:
        cursor = self.find(filter, projection=projection, sort=sort, skip=skip, limit=1)
        return cursor.first()

    def count_documents(self, filter: Any = None, *, skip: int = 0, limit: int = 0) -> int:
        table = self._table()
        if table is None:
            return 0
        compiler = self._compiler()
        sql, params = compiler.compile_filter(filter)
        d = self._db.dialect
        if limit and limit > 0:
            query = (
                f"SELECT COUNT(*) FROM ("
                f"SELECT 1 FROM {d.quote_ident(table)} WHERE {sql} "
                f"LIMIT {int(limit)} OFFSET {int(skip)})"
            )
            params = list(params)
        else:
            query = f"SELECT COUNT(*) FROM {d.quote_ident(table)} WHERE {sql}"
            params = list(params)
            if skip and skip > 0:
                query = (
                    f"SELECT COUNT(*) FROM ("
                    f"SELECT 1 FROM {d.quote_ident(table)} WHERE {sql} "
                    f"OFFSET {int(skip)})"
                )
        row = self._db._backend.fetchone(query, params)
        return int(row[0]) if row else 0

    def estimated_document_count(self) -> int:
        return self.count_documents(None)

    def distinct(self, field: str, filter: Any = None) -> list[Any]:
        segments = parse_path(field)
        docs = self._fetch_documents(filter)
        seen: set[str] = set()
        result: list[Any] = []
        for doc in docs:
            values = get_path(doc, segments)
            if values is MISSING:
                continue
            if isinstance(values, list):
                candidates = values
            else:
                candidates = [values]
            for candidate in candidates:
                key = json.dumps(
                    encode_value(candidate), ensure_ascii=False, separators=(",", ":")
                )
                if key in seen:
                    continue
                seen.add(key)
                result.append(candidate)
        return result

    # ------------------------------------------------------------------
    # Update
    # ------------------------------------------------------------------
    def _apply_update_operators(
        self, doc: dict[str, Any], update: Mapping[str, Any], *, is_upsert_insert: bool = False
    ) -> dict[str, Any]:
        new_doc = copy.deepcopy(doc)
        for op, payload in update.items():
            if op == "$set":
                if not isinstance(payload, Mapping):
                    raise WriteError("$set requires a mapping")
                for path, value in payload.items():
                    segments = parse_path(path)
                    if segments == ["_id"]:
                        raise WriteError("cannot modify _id via $set")
                    set_path(new_doc, segments, copy.deepcopy(value))
            elif op == "$unset":
                if not isinstance(payload, Mapping):
                    raise WriteError("$unset requires a mapping")
                for path in payload:
                    segments = parse_path(path)
                    if segments == ["_id"]:
                        raise WriteError("cannot unset _id")
                    unset_path(new_doc, segments)
            elif op == "$inc":
                if not isinstance(payload, Mapping):
                    raise WriteError("$inc requires a mapping")
                for path, value in payload.items():
                    if isinstance(value, bool) or not isinstance(value, (int, float)):
                        raise WriteError("$inc requires numeric values")
                    segments = parse_path(path)
                    if segments == ["_id"]:
                        raise WriteError("cannot modify _id via $inc")
                    current = get_path(new_doc, segments)
                    if current is MISSING or current is None:
                        current = 0
                    if isinstance(current, bool) or not isinstance(current, (int, float)):
                        raise WriteError(f"$inc target {path!r} is not numeric")
                    set_path(new_doc, segments, current + value)
            elif op == "$mul":
                if not isinstance(payload, Mapping):
                    raise WriteError("$mul requires a mapping")
                for path, value in payload.items():
                    if isinstance(value, bool) or not isinstance(value, (int, float)):
                        raise WriteError("$mul requires numeric values")
                    segments = parse_path(path)
                    if segments == ["_id"]:
                        raise WriteError("cannot modify _id via $mul")
                    current = get_path(new_doc, segments)
                    if current is MISSING or current is None:
                        current = 0
                    if isinstance(current, bool) or not isinstance(current, (int, float)):
                        raise WriteError(f"$mul target {path!r} is not numeric")
                    set_path(new_doc, segments, current * value)
            elif op == "$min":
                if not isinstance(payload, Mapping):
                    raise WriteError("$min requires a mapping")
                for path, value in payload.items():
                    segments = parse_path(path)
                    if segments == ["_id"]:
                        raise WriteError("cannot modify _id via $min")
                    current = get_path(new_doc, segments)
                    if current is MISSING:
                        set_path(new_doc, segments, copy.deepcopy(value))
                    elif compare_values(current, value) is not None and compare_values(current, value) > 0:
                        set_path(new_doc, segments, copy.deepcopy(value))
            elif op == "$max":
                if not isinstance(payload, Mapping):
                    raise WriteError("$max requires a mapping")
                for path, value in payload.items():
                    segments = parse_path(path)
                    if segments == ["_id"]:
                        raise WriteError("cannot modify _id via $max")
                    current = get_path(new_doc, segments)
                    if current is MISSING:
                        set_path(new_doc, segments, copy.deepcopy(value))
                    elif compare_values(current, value) is not None and compare_values(current, value) < 0:
                        set_path(new_doc, segments, copy.deepcopy(value))
            elif op == "$rename":
                if not isinstance(payload, Mapping):
                    raise WriteError("$rename requires a mapping")
                for old_path, new_path in payload.items():
                    if not isinstance(new_path, str):
                        raise WriteError("$rename values must be field names")
                    old_segments = parse_path(old_path)
                    new_segments = parse_path(new_path)
                    if old_segments == ["_id"] or new_segments == ["_id"]:
                        raise WriteError("cannot rename _id")
                    value = get_path(new_doc, old_segments)
                    if value is not MISSING:
                        set_path(new_doc, new_segments, value)
                        unset_path(new_doc, old_segments)
            elif op == "$push":
                if not isinstance(payload, Mapping):
                    raise WriteError("$push requires a mapping")
                for path, value in payload.items():
                    segments = parse_path(path)
                    if segments == ["_id"]:
                        raise WriteError("cannot modify _id via $push")
                    current = get_path(new_doc, segments)
                    if current is MISSING or current is None:
                        current = []
                    if not isinstance(current, list):
                        raise WriteError(f"$push target {path!r} is not an array")
                    if isinstance(value, Mapping) and "$each" in value:
                        items = value["$each"]
                        if not isinstance(items, (list, tuple)):
                            raise WriteError("$push $each requires a list")
                        items = [copy.deepcopy(v) for v in items]
                        position = value.get("$position")
                        slice_spec = value.get("$slice")
                        sort_spec = value.get("$sort")
                        if position is not None:
                            if not isinstance(position, int) or isinstance(position, bool):
                                raise WriteError("$position must be an integer")
                            pos = max(0, min(position, len(current)))
                            current[pos:pos] = items
                        else:
                            current.extend(items)
                        if sort_spec is not None:
                            # Best-effort sort for arrays of documents/numbers.
                            try:
                                reverse = False
                                if isinstance(sort_spec, int):
                                    reverse = sort_spec < 0
                                current.sort(reverse=reverse)
                            except Exception:
                                pass
                        if isinstance(slice_spec, int):
                            if slice_spec >= 0:
                                current[:] = current[:slice_spec]
                            else:
                                current[:] = current[slice_spec:]
                    else:
                        current.append(copy.deepcopy(value))
                    set_path(new_doc, segments, current)
            elif op == "$addToSet":
                if not isinstance(payload, Mapping):
                    raise WriteError("$addToSet requires a mapping")
                for path, value in payload.items():
                    segments = parse_path(path)
                    if segments == ["_id"]:
                        raise WriteError("cannot modify _id via $addToSet")
                    current = get_path(new_doc, segments)
                    if current is MISSING or current is None:
                        current = []
                    if not isinstance(current, list):
                        raise WriteError(f"$addToSet target {path!r} is not an array")
                    items = value["$each"] if isinstance(value, Mapping) and "$each" in value else [value]
                    if isinstance(value, Mapping) and "$each" in value and not isinstance(value["$each"], (list, tuple)):
                        raise WriteError("$addToSet $each requires a list")
                    for item in items:
                        item_copy = copy.deepcopy(item)
                        if not any(eq_values(existing, item_copy) for existing in current):
                            current.append(item_copy)
                    set_path(new_doc, segments, current)
            elif op == "$pop":
                if not isinstance(payload, Mapping):
                    raise WriteError("$pop requires a mapping")
                for path, value in payload.items():
                    if value not in (1, -1):
                        raise WriteError("$pop requires 1 or -1")
                    segments = parse_path(path)
                    if segments == ["_id"]:
                        raise WriteError("cannot modify _id via $pop")
                    current = get_path(new_doc, segments)
                    if current is MISSING or current is None:
                        continue
                    if not isinstance(current, list):
                        raise WriteError(f"$pop target {path!r} is not an array")
                    if not current:
                        continue
                    if value == 1:
                        current.pop()
                    else:
                        current.pop(0)
                    set_path(new_doc, segments, current)
            elif op == "$pull":
                if not isinstance(payload, Mapping):
                    raise WriteError("$pull requires a mapping")
                for path, condition in payload.items():
                    segments = parse_path(path)
                    if segments == ["_id"]:
                        raise WriteError("cannot modify _id via $pull")
                    current = get_path(new_doc, segments)
                    if current is MISSING or current is None:
                        continue
                    if not isinstance(current, list):
                        raise WriteError(f"$pull target {path!r} is not an array")
                    kept = [item for item in current if not pull_matches(item, condition)]
                    set_path(new_doc, segments, kept)
            elif op == "$pullAll":
                if not isinstance(payload, Mapping):
                    raise WriteError("$pullAll requires a mapping")
                for path, values in payload.items():
                    if not isinstance(values, (list, tuple)):
                        raise WriteError("$pullAll requires a list")
                    segments = parse_path(path)
                    if segments == ["_id"]:
                        raise WriteError("cannot modify _id via $pullAll")
                    current = get_path(new_doc, segments)
                    if current is MISSING or current is None:
                        continue
                    if not isinstance(current, list):
                        raise WriteError(f"$pullAll target {path!r} is not an array")
                    kept = [
                        item
                        for item in current
                        if not any(eq_values(item, v) for v in values)
                    ]
                    set_path(new_doc, segments, kept)
            elif op == "$setOnInsert":
                if not is_upsert_insert:
                    continue
                if not isinstance(payload, Mapping):
                    raise WriteError("$setOnInsert requires a mapping")
                for path, value in payload.items():
                    segments = parse_path(path)
                    if segments == ["_id"]:
                        continue
                    set_path(new_doc, segments, copy.deepcopy(value))
            elif op == "$currentDate":
                if not isinstance(payload, Mapping):
                    raise WriteError("$currentDate requires a mapping")
                for path, value in payload.items():
                    if value is True:
                        kind = "date"
                    elif isinstance(value, Mapping):
                        kind = value.get("$type", "date")
                    else:
                        raise WriteError("$currentDate value must be true or {$type: ...}")
                    if kind != "date":
                        raise WriteError("only $type: 'date' is supported for $currentDate")
                    segments = parse_path(path)
                    if segments == ["_id"]:
                        raise WriteError("cannot modify _id via $currentDate")
                    set_path(new_doc, segments, datetime.now(timezone.utc))
            else:
                raise WriteError(f"unsupported update operator: {op}")
        return new_doc

    def _is_operator_update(self, update: Any) -> bool:
        if not isinstance(update, Mapping) or not update:
            return False
        return all(isinstance(k, str) and k.startswith("$") for k in update)

    def _upsert_base_from_filter(self, filter: Any) -> dict[str, Any]:
        base: dict[str, Any] = {}
        if not isinstance(filter, Mapping):
            return base
        for key, value in filter.items():
            if key == "$and" and isinstance(value, (list, tuple)):
                for sub in value:
                    if isinstance(sub, Mapping):
                        base.update(self._upsert_base_from_filter(sub))
                continue
            if key in ("$or", "$nor"):
                continue
            if not isinstance(key, str) or key.startswith("$"):
                continue
            if isinstance(value, Mapping) and any(
                isinstance(k, str) and k.startswith("$") for k in value
            ):
                # Only extract plain $eq conditions.
                if set(value.keys()) == {"$eq"}:
                    try:
                        set_path(base, parse_path(key), copy.deepcopy(value["$eq"]))
                    except Exception:
                        pass
                continue
            try:
                set_path(base, parse_path(key), copy.deepcopy(value))
            except Exception:
                pass
        return base

    def update_one(
        self,
        filter: Any,
        update: Any,
        upsert: bool = False,
    ) -> UpdateResult:
        return self._update(
            filter, update, upsert=upsert, multi=False, replace=False
        )

    def update_many(
        self,
        filter: Any,
        update: Any,
        upsert: bool = False,
    ) -> UpdateResult:
        return self._update(
            filter, update, upsert=upsert, multi=True, replace=False
        )

    def replace_one(
        self,
        filter: Any,
        replacement: Any,
        upsert: bool = False,
    ) -> UpdateResult:
        return self._update(
            filter, replacement, upsert=upsert, multi=False, replace=True
        )

    def _update(
        self,
        filter: Any,
        update: Any,
        *,
        upsert: bool,
        multi: bool,
        replace: bool,
    ) -> UpdateResult:
        if not isinstance(update, Mapping):
            raise WriteError("update must be a mapping")
        table = self._table()
        if table is None and not upsert:
            return UpdateResult(0, 0)
        if table is None:
            table = self._ensure_table()

        # Validate replacement/update mode.
        operator_mode = self._is_operator_update(update)
        if replace:
            if operator_mode:
                raise WriteError("replacement document must not contain update operators")
        else:
            if not operator_mode and not replace:
                # Allow replacement-style updates only through replace_one.
                pass

        compiler = self._compiler()
        sql, params = compiler.compile_filter(filter)
        d = self._db.dialect
        ph = d.ph
        query = f"SELECT id, doc FROM {d.quote_ident(table)} WHERE {sql}"
        rows = self._db._backend.fetchall(query, params)

        matched = len(rows)
        modified = 0
        upserted_id = None

        if not rows and upsert:
            # Build a new document.
            if replace or not operator_mode:
                # replacement document
                base_doc = dict(update)
                if "_id" not in base_doc:
                    # try to reuse _id from filter
                    base_filter_id = None
                    if isinstance(filter, Mapping) and "_id" in filter and not isinstance(
                        filter["_id"], Mapping
                    ):
                        base_filter_id = filter["_id"]
                    if base_filter_id is not None:
                        base_doc["_id"] = base_filter_id
                if "_id" not in base_doc:
                    base_doc["_id"] = ObjectId()
                id_key_value, text, prepared = self._prepare_document(base_doc)
                with self._db._backend.transaction():
                    try:
                        self._db._backend.execute(
                            f"INSERT INTO {d.quote_ident(table)} (id, doc) VALUES ({ph}, {ph})",
                            [id_key_value, text],
                        )
                    except BaseException as exc:
                        self._handle_db_error(exc)
                    self._maintain_side_indexes(id_key_value, prepared)
                upserted_id = prepared["_id"]
                return UpdateResult(0, 0, upserted_id=upserted_id)

            base_doc = self._upsert_base_from_filter(filter)
            if "_id" not in base_doc:
                if isinstance(filter, Mapping) and "_id" in filter and not isinstance(
                    filter["_id"], Mapping
                ):
                    base_doc["_id"] = filter["_id"]
                else:
                    base_doc["_id"] = ObjectId()
            new_doc = self._apply_update_operators(
                base_doc, update, is_upsert_insert=True
            )
            id_key_value, text, prepared = self._prepare_document(new_doc)
            with self._db._backend.transaction():
                try:
                    self._db._backend.execute(
                        f"INSERT INTO {d.quote_ident(table)} (id, doc) VALUES ({ph}, {ph})",
                        [id_key_value, text],
                    )
                except BaseException as exc:
                    self._handle_db_error(exc)
                self._maintain_side_indexes(id_key_value, prepared)
            upserted_id = prepared["_id"]
            return UpdateResult(0, 0, upserted_id=upserted_id)

        if not rows:
            return UpdateResult(0, 0)

        target_rows = rows if multi else rows[:1]

        with self._db._backend.transaction():
            for row_id, row_doc in target_rows:
                old_doc = decode_document(row_doc)
                old_id_key = row_id
                if replace or not operator_mode:
                    # Replacement semantics.
                    new_doc = dict(update)
                    if "_id" in new_doc:
                        if id_key(new_doc["_id"]) != old_id_key:
                            raise WriteError("cannot change _id of an existing document")
                    else:
                        # preserve _id
                        new_doc["_id"] = old_doc["_id"]
                    new_id_key, text, prepared = self._prepare_document(new_doc)
                    if new_id_key != old_id_key:
                        raise WriteError("cannot change _id of an existing document")
                    if text != row_doc:
                        self._db._backend.execute(
                            f"UPDATE {d.quote_ident(table)} SET doc = {ph} WHERE id = {ph}",
                            [text, old_id_key],
                        )
                        modified += 1
                    self._maintain_side_indexes(old_id_key, prepared)
                else:
                    new_doc = self._apply_update_operators(old_doc, update)
                    # Ensure _id preserved.
                    new_doc["_id"] = old_doc["_id"]
                    new_id_key, text, prepared = self._prepare_document(new_doc)
                    if text != row_doc:
                        self._db._backend.execute(
                            f"UPDATE {d.quote_ident(table)} SET doc = {ph} WHERE id = {ph}",
                            [text, old_id_key],
                        )
                        modified += 1
                    self._maintain_side_indexes(old_id_key, prepared)
        return UpdateResult(matched, modified, upserted_id=upserted_id)

    def delete_one(self, filter: Any = None) -> DeleteResult:
        return self._delete(filter, multi=False)

    def delete_many(self, filter: Any = None) -> DeleteResult:
        return self._delete(filter, multi=True)

    def _delete(self, filter: Any, *, multi: bool) -> DeleteResult:
        table = self._table()
        if table is None:
            return DeleteResult(0)
        compiler = self._compiler()
        sql, params = compiler.compile_filter(filter)
        d = self._db.dialect
        ph = d.ph
        limit_clause = " LIMIT 1" if not multi else ""
        # SQLite and PostgreSQL support LIMIT in DELETE.
        query = f"SELECT id FROM {d.quote_ident(table)} WHERE {sql}{limit_clause}"
        rows = self._db._backend.fetchall(query, params)
        ids = [r[0] for r in rows]
        if not ids:
            return DeleteResult(0)
        with self._db._backend.transaction():
            for doc_id in ids:
                self._db._backend.execute(
                    f"DELETE FROM {d.quote_ident(table)} WHERE id = {ph}", [doc_id]
                )
                # Remove side-index rows.
                for meta in self._indexes():
                    if meta.get("kind") == "array" and meta.get("side_table"):
                        st = d.quote_ident(meta["side_table"])
                        self._db._backend.execute(
                            f"DELETE FROM {st} WHERE doc_id = {ph}", [doc_id]
                        )
        return DeleteResult(len(ids))

    # ------------------------------------------------------------------
    # Indexes
    # ------------------------------------------------------------------
    def create_index(
        self,
        keys: Any,
        *,
        name: Optional[str] = None,
        unique: bool = False,
        array: bool = False,
    ) -> str:
        # Normalize keys into list[(field, direction)].
        if isinstance(keys, str):
            keys = [(keys, 1)]
        elif isinstance(keys, Mapping):
            keys = [(str(k), int(v)) for k, v in keys.items()]
        elif isinstance(keys, (list, tuple)):
            normalized = []
            for item in keys:
                if isinstance(item, str):
                    normalized.append((item, 1))
                elif isinstance(item, (list, tuple)) and len(item) == 2:
                    normalized.append((str(item[0]), int(item[1])))
                elif isinstance(item, Mapping):
                    for k, v in item.items():
                        normalized.append((str(k), int(v)))
                else:
                    raise OperationError("invalid index key specification")
            keys = normalized
        else:
            raise OperationError("invalid index key specification")

        if not keys:
            raise OperationError("index must include at least one field")
        for field, direction in keys:
            parse_path(field)
            if direction not in (1, -1):
                raise OperationError("index direction must be 1 or -1")
        if array:
            if len(keys) != 1:
                raise OperationError("array indexes support a single field")
            if unique:
                raise OperationError("unique array indexes are not supported")
            field = canonical_path(parse_path(keys[0][0]))
            spec = {"field": field, "unique": False}
            kind = "array"
        else:
            spec = {
                "fields": [[canonical_path(parse_path(f)), d] for f, d in keys],
                "unique": bool(unique),
            }
            kind = "regular"

        table = self._ensure_table()
        d = self._db.dialect
        ph = d.ph

        # Determine a name.
        if name is None:
            if kind == "array":
                field = spec["field"]
                auto = field.replace(".", "_") + "_array"
            else:
                auto = "_".join(
                    f"{f.replace('.', '_')}_{direction}" for f, direction in keys
                )
            name = auto
        if not isinstance(name, str) or not name:
            raise OperationError("index name must be a non-empty string")

        # Idempotency / collision handling.
        existing = self._indexes()
        same_spec_exists = None
        for meta in existing:
            if meta["name"] == name:
                if meta["kind"] == kind and meta["spec"] == spec:
                    return name
                raise OperationError(
                    f"index {name!r} already exists with different options"
                )
        # Auto-generated name collision with a different spec: append a suffix.
        if name in {m["name"] for m in existing}:
            # Already handled above; reach here only for a brand-new name.
            pass

        # For array indexes, also prevent duplicate array indexes on the same field.
        if kind == "array":
            for meta in existing:
                if meta["kind"] == "array" and meta["spec"].get("field") == spec["field"]:
                    raise OperationError(
                        f"an array index on {spec['field']!r} already exists "
                        f"({meta['name']!r})"
                    )

        # If an auto-generated name collides with an existing different index,
        # make it unique.
        base_name = name
        suffix = 2
        existing_names = {m["name"] for m in existing}
        while name in existing_names:
            name = f"{base_name}_{suffix}"
            suffix += 1

        sql_name = _hash_name("ix_", self._name, name)
        side_table = None
        if kind == "array":
            side_table = _hash_name(_SIDE_TABLE_PREFIX, self._name, name)

        created_at = datetime.now(timezone.utc).isoformat()
        # Build DDL.
        try:
            with self._db._backend.transaction():
                if kind == "regular":
                    exprs = []
                    for field, direction in keys:
                        segments = parse_path(field)
                        ref = d.root_ref(segments)
                        dir_sql = "ASC" if direction == 1 else "DESC"
                        exprs.append(f"{ref['expr']} {dir_sql}")
                    unique_sql = "UNIQUE " if unique else ""
                    ddl = (
                        f"CREATE {unique_sql}INDEX IF NOT EXISTS "
                        f"{d.quote_ident(sql_name)} ON {d.quote_ident(table)} "
                        f"({', '.join(exprs)})"
                    )
                    self._db._backend.execute(ddl)
                else:
                    field = spec["field"]
                    st = d.quote_ident(side_table)
                    self._db._backend.execute(d.side_table_ddl(side_table))
                    for ddl in d.side_index_ddls(side_table, sql_name):
                        self._db._backend.execute(ddl)
                    # Backfill existing documents.
                    segments = parse_path(field)
                    rows = self._db._backend.fetchall(
                        f"SELECT id, doc FROM {d.quote_ident(table)}"
                    )
                    insert_rows = []
                    for row_id, row_doc in rows:
                        try:
                            decoded = decode_document(row_doc)
                        except Exception:
                            continue
                        side_rows = self._side_rows_for_field(field, decoded)
                        for _doc_id, key, v_type, v_num, v_text in side_rows:
                            insert_rows.append((row_id, key, v_type, v_num, v_text))
                    if insert_rows:
                        self._db._backend.executemany(
                            f"INSERT INTO {st} (doc_id, v_key, v_type, v_num, v_text) "
                            f"VALUES ({ph}, {ph}, {ph}, {ph}, {ph})",
                            insert_rows,
                        )
                # Register metadata.
                self._db._backend.execute(
                    "INSERT INTO _mongosql_indexes "
                    "(collection, name, kind, sql_name, side_table, spec, created_at) "
                    f"VALUES ({ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph})",
                    [
                        self._name,
                        name,
                        kind,
                        sql_name,
                        side_table,
                        json.dumps(spec, separators=(",", ":")),
                        created_at,
                    ],
                )
        except BaseException as exc:
            self._db._backend.is_unique_violation(exc)
            if self._db._backend.is_unique_violation(exc):
                raise DuplicateKeyError(
                    f"duplicate key error while creating index: {exc}",
                    collection=self._name,
                    index=name,
                ) from exc
            raise

        self._db._invalidate_index_cache(self._name)
        return name

    def drop_index(self, index_or_keys: Any) -> None:
        d = self._db.dialect
        ph = d.ph
        indexes = self._indexes()
        name = None
        if isinstance(index_or_keys, str):
            name = index_or_keys
        elif isinstance(index_or_keys, (list, tuple, Mapping)):
            # Resolve by spec.
            if isinstance(index_or_keys, Mapping):
                keys = [(str(k), int(v)) for k, v in index_or_keys.items()]
            else:
                keys = []
                for item in index_or_keys:
                    if isinstance(item, str):
                        keys.append((item, 1))
                    elif isinstance(item, (list, tuple)) and len(item) == 2:
                        keys.append((str(item[0]), int(item[1])))
            spec = {"fields": [[canonical_path(parse_path(f)), dir_] for f, dir_ in keys]}
            for meta in indexes:
                if meta["kind"] == "regular" and meta["spec"].get("fields") == spec["fields"]:
                    name = meta["name"]
                    break
        if name is None:
            raise OperationError(f"index not found: {index_or_keys!r}")
        meta = next((m for m in indexes if m["name"] == name), None)
        if meta is None:
            raise OperationError(f"index not found: {name!r}")
        with self._db._backend.transaction():
            if meta.get("kind") == "array" and meta.get("side_table"):
                self._db._backend.execute(
                    f"DROP TABLE IF EXISTS {d.quote_ident(meta['side_table'])}"
                )
            self._db._backend.execute(
                f"DROP INDEX IF EXISTS {d.quote_ident(meta['sql_name'])}"
            )
            self._db._backend.execute(
                f"DELETE FROM _mongosql_indexes WHERE collection = {ph} AND name = {ph}",
                [self._name, name],
            )
        self._db._invalidate_index_cache(self._name)

    def drop_indexes(self) -> None:
        for meta in list(self._indexes()):
            self.drop_index(meta["name"])

    def list_indexes(self) -> list[dict[str, Any]]:
        result = [
            {"name": "_id_", "key": {"_id": 1}, "unique": True, "array": False}
        ]
        for meta in self._indexes():
            if meta["kind"] == "array":
                key = {meta["spec"]["field"]: 1}
                result.append(
                    {
                        "name": meta["name"],
                        "key": key,
                        "unique": False,
                        "array": True,
                    }
                )
            else:
                key = {}
                for field, direction in meta["spec"].get("fields", []):
                    key[field] = direction
                result.append(
                    {
                        "name": meta["name"],
                        "key": key,
                        "unique": bool(meta["spec"].get("unique", False)),
                        "array": False,
                    }
                )
        return result

    def index_information(self) -> dict[str, dict[str, Any]]:
        info = {}
        for item in self.list_indexes():
            info[item["name"]] = {
                "key": list(item["key"].items()),
                "unique": item["unique"],
            }
        return info

    # ------------------------------------------------------------------
    # Aggregation
    # ------------------------------------------------------------------
    def aggregate(self, pipeline: Any) -> list[dict[str, Any]]:
        return run_pipeline(self, pipeline)

    # ------------------------------------------------------------------
    # Find one and update / delete / replace
    # ------------------------------------------------------------------
    def find_one_and_update(
        self,
        filter: Any,
        update: Any,
        *,
        projection: Any = None,
        sort: Any = None,
        upsert: bool = False,
        return_document: Any = False,
    ) -> Optional[dict[str, Any]]:
        from .types import ReturnDocument

        if isinstance(return_document, bool):
            rd = ReturnDocument.AFTER if return_document else ReturnDocument.BEFORE
        else:
            rd = return_document
        table = self._table()
        if table is None and not upsert:
            return None
        if table is None:
            table = self._ensure_table()
        compiler = self._compiler()
        sort_spec = []
        if sort is not None:
            cursor = Cursor(self, filter)
            sort_spec = cursor._normalize_sort(sort, None)
        sql, params = compiler.compile_filter(filter)
        d = self._db.dialect
        ph = d.ph
        order_by = compiler.compile_sort(sort_spec)
        query = f"SELECT id, doc FROM {d.quote_ident(table)} WHERE {sql}"
        if order_by:
            query += f" ORDER BY {order_by}"
        query += " LIMIT 1"
        rows = self._db._backend.fetchall(query, params)
        before_doc = None
        if rows:
            before_doc = decode_document(rows[0][1])
        # Perform update.
        result = self.update_one(filter, update, upsert=upsert)
        if rd == ReturnDocument.BEFORE:
            if before_doc is None:
                return None
            return project_document(before_doc, projection) if projection is not None else before_doc
        # AFTER
        if result.upserted_id is not None:
            doc = self.find_one({"_id": result.upserted_id})
        else:
            # Re-fetch the first matching document.
            rows = self._db._backend.fetchall(query, params)
            if not rows:
                return None
            doc = decode_document(rows[0][1])
        if doc is None:
            return None
        return project_document(doc, projection) if projection is not None else doc

    def find_one_and_delete(
        self,
        filter: Any,
        *,
        projection: Any = None,
        sort: Any = None,
    ) -> Optional[dict[str, Any]]:
        table = self._table()
        if table is None:
            return None
        compiler = self._compiler()
        sort_spec = []
        if sort is not None:
            cursor = Cursor(self, filter)
            sort_spec = cursor._normalize_sort(sort, None)
        sql, params = compiler.compile_filter(filter)
        d = self._db.dialect
        order_by = compiler.compile_sort(sort_spec)
        query = f"SELECT id, doc FROM {d.quote_ident(table)} WHERE {sql}"
        if order_by:
            query += f" ORDER BY {order_by}"
        query += " LIMIT 1"
        rows = self._db._backend.fetchall(query, params)
        if not rows:
            return None
        doc = decode_document(rows[0][1])
        self.delete_one({"_id": doc["_id"]})
        return project_document(doc, projection) if projection is not None else doc

    def find_one_and_replace(
        self,
        filter: Any,
        replacement: Any,
        *,
        projection: Any = None,
        sort: Any = None,
        upsert: bool = False,
        return_document: Any = False,
    ) -> Optional[dict[str, Any]]:
        return self.find_one_and_update(
            filter,
            replacement,
            projection=projection,
            sort=sort,
            upsert=upsert,
            return_document=return_document,
        )
