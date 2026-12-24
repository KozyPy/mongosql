"""Database object and collection registry management."""

from __future__ import annotations

import hashlib
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator, Mapping, Optional

from .backends import Backend, create_backend
from .compiler import QueryCompiler
from .errors import CollectionInvalid, ConfigurationError, ConnectionFailure, OperationError
from .types import dumps_json

_TABLE_PREFIX = "m_"
_SIDE_TABLE_PREFIX = "st_"


def _hash_name(prefix: str, *parts: str) -> str:
    digest = hashlib.sha1("\x00".join(parts).encode("utf-8")).hexdigest()[:24]
    return prefix + digest


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def validate_collection_name(name: Any) -> str:
    if not isinstance(name, str):
        raise CollectionInvalid(
            f"collection name must be a string, got {type(name).__name__}"
        )
    if not name:
        raise CollectionInvalid("collection name may not be empty")
    if len(name) > 200:
        raise CollectionInvalid("collection name may not exceed 200 characters")
    if "\x00" in name:
        raise CollectionInvalid("collection name may not contain NUL bytes")
    if name.startswith("system."):
        raise CollectionInvalid("collection names may not start with 'system.'")
    return name


class Database:
    """A MongoDB-style database backed by SQLite or PostgreSQL.

    Pass a filesystem path (or ``":memory:"``) for SQLite, or a
    ``postgresql://`` / ``postgres://`` URL for PostgreSQL (including Supabase,
    Neon, Railway, RDS, and other hosted PostgreSQL services).
    """

    def __init__(
        self,
        target: Any = ":memory:",
        *,
        backend: Optional[str] = None,
        timeout: Optional[float] = None,
        connect_args: Optional[dict] = None,
        pragmas: Optional[dict] = None,
    ) -> None:
        self._backend: Backend = create_backend(
            target,
            backend=backend,
            timeout=timeout,
            connect_args=connect_args,
            pragmas=pragmas,
        )
        self._backend.initialize()
        self._lock = threading.RLock()
        self._table_cache: dict[str, str] = {}
        self._index_cache: dict[str, list[dict]] = {}
        self._display = self._make_display(target, self._backend)
        self._closed = False

    @staticmethod
    def _make_display(target: Any, backend: Backend) -> str:
        if backend.dialect.name == "postgres":
            display_target = getattr(backend, "display_target", "postgresql://<hidden>")
            return display_target
        return str(target)

    # -- info -------------------------------------------------------------
    @property
    def backend_name(self) -> str:
        return self._backend.dialect.name

    @property
    def dialect(self):
        return self._backend.dialect

    @property
    def client(self) -> "Database":
        return self

    def __repr__(self) -> str:
        return f"Database({self._display!r})"

    # -- collection access -------------------------------------------------
    def __getitem__(self, name: str):
        from .collection import Collection

        validate_collection_name(name)
        return Collection(self, name)

    def __getattr__(self, name: str):
        if name.startswith("_"):
            raise AttributeError(name)
        return self[name]

    def get_collection(self, name: str):
        from .collection import Collection

        validate_collection_name(name)
        return Collection(self, name)

    def create_collection(self, name: str):
        from .collection import Collection

        validate_collection_name(name)
        if self._table_for(name) is not None:
            raise CollectionInvalid(f"collection {name!r} already exists")
        self._ensure_table(name)
        return Collection(self, name)

    def drop_collection(self, name: Any) -> None:
        from .collection import Collection

        if isinstance(name, Collection):
            name = name.name
        validate_collection_name(name)
        table = self._table_for(name)
        if table is None:
            return
        indexes = self._indexes_for(name)
        d = self.dialect
        with self._backend.transaction():
            for meta in indexes:
                if meta.get("side_table"):
                    self._backend.execute(
                        f"DROP TABLE IF EXISTS {d.quote_ident(meta['side_table'])}"
                    )
            self._backend.execute(f"DROP TABLE IF EXISTS {d.quote_ident(table)}")
            ph = d.ph
            self._backend.execute(
                f"DELETE FROM _mongosql_indexes WHERE collection = {ph}", [name]
            )
            self._backend.execute(
                f"DELETE FROM _mongosql_collections WHERE name = {ph}", [name]
            )
        with self._lock:
            self._table_cache.pop(name, None)
            self._index_cache.pop(name, None)

    def list_collection_names(self) -> list[str]:
        rows = self._backend.fetchall(
            "SELECT name FROM _mongosql_collections ORDER BY name"
        )
        return [row[0] for row in rows]

    def list_collections(self) -> list[Any]:
        from .collection import Collection

        return [Collection(self, name) for name in self.list_collection_names()]

    def drop_database(self) -> None:
        for name in self.list_collection_names():
            self.drop_collection(name)

    # -- transactions ------------------------------------------------------
    @contextmanager
    def transaction(self) -> Iterator["Database"]:
        with self._backend.transaction():
            yield self

    # -- Mongo-ish helpers -------------------------------------------------
    def command(self, command: Any) -> dict[str, Any]:
        if isinstance(command, str):
            command = {command: 1}
        if not isinstance(command, Mapping) or len(command) != 1:
            raise OperationError("command() expects a single-key mapping or command name")
        name, value = next(iter(command.items()))
        if name == "ping":
            return {"ok": 1.0}
        if name == "dropDatabase":
            self.drop_database()
            return {"ok": 1.0, "droppedDatabase": self._display}
        if name == "listCollections":
            batch = [
                {"name": coll, "type": "collection"}
                for coll in self.list_collection_names()
            ]
            return {"ok": 1.0, "cursor": {"id": 0, "firstBatch": batch}}
        raise OperationError(f"unsupported command: {name!r}")

    def stats(self) -> dict[str, Any]:
        collections = self.list_collection_names()
        documents = 0
        for name in collections:
            table = self._table_for(name)
            if table is None:
                continue
            row = self._backend.fetchone(
                f"SELECT COUNT(*) FROM {self.dialect.quote_ident(table)}"
            )
            documents += int(row[0]) if row else 0
        return {
            "backend": self.backend_name,
            "collections": len(collections),
            "objects": documents,
            "dataSize": None,
        }

    # -- lifecycle ---------------------------------------------------------
    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self._backend.close()

    def __enter__(self) -> "Database":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    # -- internal registry helpers ----------------------------------------
    def _ensure_table(self, name: str) -> str:
        table = self._table_for(name)
        if table is not None:
            return table
        d = self.dialect
        table = _hash_name(_TABLE_PREFIX, "coll", name)
        with self._backend.transaction():
            self._backend.execute(d.document_table_ddl(table))
            sql = d.insert_ignore_sql(
                "_mongosql_collections", ["name", "table_name", "created_at"]
            )
            self._backend.execute(sql, [name, table, _utc_now()])
            row = self._backend.fetchone(
                f"SELECT table_name FROM _mongosql_collections WHERE name = {d.ph}",
                [name],
            )
            if row is None:
                raise OperationError(f"could not register collection {name!r}")
            table = row[0]
        with self._lock:
            self._table_cache[name] = table
        return table

    def _table_for(self, name: str) -> Optional[str]:
        with self._lock:
            cached = self._table_cache.get(name)
        if cached is not None:
            return cached
        ph = self.dialect.ph
        row = self._backend.fetchone(
            f"SELECT table_name FROM _mongosql_collections WHERE name = {ph}", [name]
        )
        if row is None:
            return None
        with self._lock:
            self._table_cache[name] = row[0]
        return row[0]

    def _indexes_for(self, name: str) -> list[dict]:
        with self._lock:
            cached = self._index_cache.get(name)
        if cached is not None:
            return cached
        ph = self.dialect.ph
        rows = self._backend.fetchall(
            "SELECT name, kind, sql_name, side_table, spec "
            f"FROM _mongosql_indexes WHERE collection = {ph} ORDER BY created_at, name",
            [name],
        )
        indexes = []
        for row in rows:
            try:
                spec = __import__("json").loads(row[4])
            except Exception:
                spec = {}
            indexes.append(
                {
                    "collection": name,
                    "name": row[0],
                    "kind": row[1],
                    "sql_name": row[2],
                    "side_table": row[3],
                    "spec": spec,
                }
            )
        with self._lock:
            self._index_cache[name] = indexes
        return indexes

    def _invalidate_index_cache(self, name: str) -> None:
        with self._lock:
            self._index_cache.pop(name, None)

    def _compiler_for(self, name: str) -> QueryCompiler:
        return QueryCompiler(self.dialect, self._indexes_for(name))


def connect(target: Any = ":memory:", **kwargs: Any) -> Database:
    """Create a :class:`Database` connection.

    Examples::

        db = connect("app.db")                       # SQLite file
        db = connect(":memory:")                     # SQLite in-memory
        db = connect("postgresql://user:pw@host/db") # PostgreSQL / Supabase
    """
    return Database(target, **kwargs)
