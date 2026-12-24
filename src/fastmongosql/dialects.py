"""SQL dialect abstractions for SQLite and PostgreSQL.

The dialects know how to store JSON documents, how to build path expressions,
and how a single scalar comparison should look. The query compiler builds
MongoDB-style filters on top of these primitives.
"""

from __future__ import annotations

import json
import re
from typing import Any, Callable, Iterable, Tuple

from .errors import QueryError
from .paths import Path
from .types import encoded_json

_SIMPLE_KEY = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

SqlAndParams = Tuple[str, list]


def _sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _json_path(segments: Iterable[Any]) -> str:
    parts = ["$"]
    for segment in segments:
        if isinstance(segment, int):
            parts.append(f"[{segment}]")
        elif _SIMPLE_KEY.match(segment):
            parts.append("." + segment)
        else:
            # Quotes, backslashes and NULs are rejected by parse_path().
            parts.append('."' + segment + '"')
    return "".join(parts)


class Dialect:
    name = "base"
    ph = "?"
    supports_direction_on_expr_index = True

    # -- identifiers / DDL -------------------------------------------------
    @staticmethod
    def quote_ident(name: str) -> str:
        return '"' + name.replace('"', '""') + '"'

    @property
    def true_sql(self) -> str:
        raise NotImplementedError

    @property
    def false_sql(self) -> str:
        raise NotImplementedError

    def normalize(self, sql: str) -> str:
        raise NotImplementedError

    def document_table_ddl(self, table: str) -> str:
        raise NotImplementedError

    def side_table_ddl(self, table: str) -> str:
        raise NotImplementedError

    def side_index_ddls(self, table: str, index_base: str) -> list[str]:
        raise NotImplementedError

    def insert_ignore_sql(self, table: str, columns: list[str]) -> str:
        raise NotImplementedError

    # -- JSON access -------------------------------------------------------
    def path_ref(self, base_sql: str, segments: Path) -> dict[str, str]:
        raise NotImplementedError

    def root_ref(self, segments: Path) -> dict[str, str]:
        return self.path_ref("doc", list(segments))

    # -- scalar predicates (no array widening) -----------------------------
    def scalar_eq(self, ref: dict[str, str], value: Any) -> SqlAndParams:
        raise NotImplementedError

    def scalar_null(self, ref: dict[str, str]) -> SqlAndParams:
        raise NotImplementedError

    def scalar_range(self, ref: dict[str, str], op: str, value: Any) -> SqlAndParams:
        raise NotImplementedError

    def scalar_type(self, ref: dict[str, str], type_name: str) -> SqlAndParams:
        raise NotImplementedError

    def scalar_regex(
        self, ref: dict[str, str], pattern: str, options: str
    ) -> SqlAndParams:
        raise NotImplementedError

    def scalar_mod(
        self, ref: dict[str, str], divisor: int, remainder: int
    ) -> SqlAndParams:
        raise NotImplementedError

    # -- array widening ----------------------------------------------------
    def array_any(
        self, array_ref: dict[str, str], predicate: Callable[[dict[str, str]], SqlAndParams]
    ) -> SqlAndParams:
        raise NotImplementedError


class SQLiteDialect(Dialect):
    name = "sqlite"
    ph = "?"

    @property
    def true_sql(self) -> str:
        return "1 = 1"

    @property
    def false_sql(self) -> str:
        return "1 = 0"

    def normalize(self, sql: str) -> str:
        return f"(COALESCE(({sql}), 0) = 1)"

    def document_table_ddl(self, table: str) -> str:
        q = self.quote_ident(table)
        return f"CREATE TABLE IF NOT EXISTS {q} (id TEXT PRIMARY KEY NOT NULL, doc TEXT NOT NULL)"

    def side_table_ddl(self, table: str) -> str:
        q = self.quote_ident(table)
        return (
            f"CREATE TABLE IF NOT EXISTS {q} ("
            "doc_id TEXT NOT NULL, v_key TEXT NOT NULL, v_type TEXT NOT NULL, "
            "v_num REAL, v_text TEXT)"
        )

    def side_index_ddls(self, table: str, index_base: str) -> list[str]:
        q = self.quote_ident(table)
        return [
            f"CREATE INDEX IF NOT EXISTS {self.quote_ident(index_base + '_key')} "
            f"ON {q} (v_key, doc_id)",
            f"CREATE INDEX IF NOT EXISTS {self.quote_ident(index_base + '_num')} "
            f"ON {q} (v_num, doc_id)",
            f"CREATE INDEX IF NOT EXISTS {self.quote_ident(index_base + '_text')} "
            f"ON {q} (v_text, doc_id)",
        ]

    def insert_ignore_sql(self, table: str, columns: list[str]) -> str:
        cols = ", ".join(self.quote_ident(c) for c in columns)
        marks = ", ".join("?" for _ in columns)
        return f"INSERT OR IGNORE INTO {self.quote_ident(table)} ({cols}) VALUES ({marks})"

    def path_ref(self, base_sql: str, segments: Path) -> dict[str, str]:
        path = _sql_string(_json_path(segments))
        return {
            "expr": f"json_extract({base_sql}, {path})",
            "type": f"json_type({base_sql}, {path})",
        }

    def scalar_null(self, ref: dict[str, str]) -> SqlAndParams:
        return f"{ref['expr']} IS NULL", []

    def scalar_eq(self, ref: dict[str, str], value: Any) -> SqlAndParams:
        expr = ref["expr"]
        type_sql = ref["type"]
        if value is None:
            return self.scalar_null(ref)
        if isinstance(value, bool):
            type_name = "true" if value else "false"
            return (
                f"({type_sql} = '{type_name}' AND {expr} = ?)",
                [1 if value else 0],
            )
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return (
                f"({type_sql} IN ('integer', 'real') AND {expr} = ?)",
                [value],
            )
        if isinstance(value, str):
            return f"({type_sql} = 'text' AND {expr} = ?)", [value]
        if isinstance(value, list):
            return (
                f"({type_sql} = 'array' AND {expr} = ?)",
                [encoded_json(value)],
            )
        if isinstance(value, dict):
            return (
                f"({type_sql} = 'object' AND {expr} = ?)",
                [encoded_json(value)],
            )
        raise QueryError(f"unsupported query value of type {type(value).__name__}")

    def scalar_range(self, ref: dict[str, str], op: str, value: Any) -> SqlAndParams:
        expr = ref["expr"]
        type_sql = ref["type"]
        if isinstance(value, bool):
            raise QueryError("range operators do not support boolean values")
        if isinstance(value, (int, float)):
            return (
                f"({type_sql} IN ('integer', 'real') AND {expr} {op} ?)",
                [value],
            )
        if isinstance(value, str):
            return f"({type_sql} = 'text' AND {expr} {op} ?)", [value]
        if isinstance(value, dict):
            return (
                f"({type_sql} = 'object' AND {expr} {op} ?)",
                [encoded_json(value)],
            )
        raise QueryError(
            "range operators support numbers, strings, and date/time values only"
        )

    def scalar_type(self, ref: dict[str, str], type_name: str) -> SqlAndParams:
        type_sql = ref["type"]
        if type_name == "number":
            return f"({type_sql} IN ('integer', 'real'))", []
        if type_name == "string":
            return f"({type_sql} = 'text')", []
        if type_name == "bool":
            return f"({type_sql} IN ('true', 'false'))", []
        if type_name == "array":
            return f"({type_sql} = 'array')", []
        if type_name == "object":
            return f"({type_sql} = 'object')", []
        if type_name == "null":
            return f"({type_sql} = 'null')", []
        raise QueryError(f"unsupported $type name: {type_name!r}")

    def scalar_regex(
        self, ref: dict[str, str], pattern: str, options: str
    ) -> SqlAndParams:
        return (
            f"({ref['type']} = 'text' AND regexp(?, {ref['expr']}, ?) = 1)",
            [pattern, options],
        )

    def scalar_mod(
        self, ref: dict[str, str], divisor: int, remainder: int
    ) -> SqlAndParams:
        return (
            f"({ref['type']} IN ('integer', 'real') AND "
            f"CAST({ref['expr']} AS INTEGER) % ? = ?)",
            [divisor, remainder],
        )

    def array_any(
        self, array_ref: dict[str, str], predicate: Callable[[dict[str, str]], SqlAndParams]
    ) -> SqlAndParams:
        elem_ref = {"expr": "je.value", "type": "je.type"}
        sql, params = predicate(elem_ref)
        array = array_ref["expr"]
        array_type = array_ref["type"]
        return (
            f"({array_type} = 'array' AND EXISTS ("
            f"SELECT 1 FROM json_each(CASE WHEN {array_type} = 'array' THEN {array} ELSE '[]' END) AS je WHERE {sql}))",
            params,
        )


class PostgresDialect(Dialect):
    name = "postgres"
    ph = "%s"

    @property
    def true_sql(self) -> str:
        return "TRUE"

    @property
    def false_sql(self) -> str:
        return "FALSE"

    def normalize(self, sql: str) -> str:
        return f"(COALESCE(({sql}), FALSE))"

    def document_table_ddl(self, table: str) -> str:
        q = self.quote_ident(table)
        return f"CREATE TABLE IF NOT EXISTS {q} (id TEXT PRIMARY KEY NOT NULL, doc JSONB NOT NULL)"

    def side_table_ddl(self, table: str) -> str:
        q = self.quote_ident(table)
        return (
            f"CREATE TABLE IF NOT EXISTS {q} ("
            "doc_id TEXT NOT NULL, v_key TEXT NOT NULL, v_type TEXT NOT NULL, "
            "v_num DOUBLE PRECISION, v_text TEXT)"
        )

    def side_index_ddls(self, table: str, index_base: str) -> list[str]:
        q = self.quote_ident(table)
        return [
            f"CREATE INDEX IF NOT EXISTS {self.quote_ident(index_base + '_key')} "
            f"ON {q} (v_key, doc_id)",
            f"CREATE INDEX IF NOT EXISTS {self.quote_ident(index_base + '_num')} "
            f"ON {q} (v_num, doc_id)",
            f"CREATE INDEX IF NOT EXISTS {self.quote_ident(index_base + '_text')} "
            f"ON {q} (v_text, doc_id)",
        ]

    def insert_ignore_sql(self, table: str, columns: list[str]) -> str:
        cols = ", ".join(self.quote_ident(c) for c in columns)
        marks = ", ".join("%s" for _ in columns)
        return (
            f"INSERT INTO {self.quote_ident(table)} ({cols}) VALUES ({marks}) "
            "ON CONFLICT DO NOTHING"
        )

    def path_ref(self, base_sql: str, segments: Path) -> dict[str, str]:
        expr = base_sql
        for segment in segments:
            if isinstance(segment, int):
                expr = f"({expr} -> {segment})"
            else:
                expr = f"({expr} -> {_sql_string(segment)})"
        return {"expr": expr, "type": f"jsonb_typeof({expr})"}

    def scalar_null(self, ref: dict[str, str]) -> SqlAndParams:
        expr = ref["expr"]
        return f"({expr} IS NULL OR {expr} = 'null'::jsonb)", []

    def scalar_eq(self, ref: dict[str, str], value: Any) -> SqlAndParams:
        expr = ref["expr"]
        if value is None:
            return self.scalar_null(ref)
        return f"({expr} = %s::jsonb)", [encoded_json(value)]

    def scalar_range(self, ref: dict[str, str], op: str, value: Any) -> SqlAndParams:
        expr = ref["expr"]
        type_sql = ref["type"]
        if isinstance(value, bool):
            raise QueryError("range operators do not support boolean values")
        if isinstance(value, (int, float)):
            return f"({type_sql} = 'number' AND {expr} {op} %s::jsonb)", [
                encoded_json(value)
            ]
        if isinstance(value, str):
            return f"({type_sql} = 'string' AND {expr} {op} %s::jsonb)", [
                encoded_json(value)
            ]
        if isinstance(value, dict):
            if "$date" not in value:
                raise QueryError(
                    "range operators support numbers, strings, and datetime values only"
                )
            return (
                f"({type_sql} = 'object' AND ({expr} ? '$date') AND "
                f"{expr} {op} %s::jsonb)",
                [encoded_json(value)],
            )
        raise QueryError(
            "range operators support numbers, strings, and datetime values only"
        )

    def scalar_type(self, ref: dict[str, str], type_name: str) -> SqlAndParams:
        type_sql = ref["type"]
        mapping = {
            "number": ["number"],
            "string": ["string"],
            "bool": ["boolean"],
            "array": ["array"],
            "object": ["object"],
            "null": ["null"],
        }
        if type_name not in mapping:
            raise QueryError(f"unsupported $type name: {type_name!r}")
        names = mapping[type_name]
        if len(names) == 1:
            return f"({type_sql} = {_sql_string(names[0])})", []
        placeholders = ", ".join("%s" for _ in names)
        return f"({type_sql} IN ({placeholders}))", list(names)

    def scalar_regex(
        self, ref: dict[str, str], pattern: str, options: str
    ) -> SqlAndParams:
        flags = ""
        insensitive = "i" in options
        inline = "".join(ch for ch in "ms" if ch in options)
        if inline:
            flags = f"(?{inline})"
        op = "~*" if insensitive else "~"
        text = f"({ref['expr']} #>> '{{}}')"
        return (
            f"({ref['type']} = 'string' AND {text} {op} %s)",
            [flags + pattern],
        )

    def scalar_mod(
        self, ref: dict[str, str], divisor: int, remainder: int
    ) -> SqlAndParams:
        return (
            f"({ref['type']} = 'number' AND "
            f"MOD(({ref['expr']} #>> '{{}}')::numeric, %s) = %s)",
            [divisor, remainder],
        )

    def array_any(
        self, array_ref: dict[str, str], predicate: Callable[[dict[str, str]], SqlAndParams]
    ) -> SqlAndParams:
        elem_ref = {"expr": "je.value", "type": "jsonb_typeof(je.value)"}
        sql, params = predicate(elem_ref)
        array = array_ref["expr"]
        return (
            f"(jsonb_typeof({array}) = 'array' AND EXISTS ("
            f"SELECT 1 FROM jsonb_array_elements("
            f"CASE WHEN jsonb_typeof({array}) = 'array' THEN {array} ELSE '[]'::jsonb END"
            f") AS je(value) WHERE {sql}))",
            params,
        )


SQLITE = SQLiteDialect()
POSTGRES = PostgresDialect()

DIALECTS = {"sqlite": SQLITE, "postgres": POSTGRES, "postgresql": POSTGRES}
