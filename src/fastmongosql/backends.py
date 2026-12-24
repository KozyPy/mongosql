"""Connection and transaction management for SQLite and PostgreSQL."""

from __future__ import annotations

import re
import sqlite3
import threading
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator, Optional, Sequence

from .dialects import DIALECTS, Dialect
from .errors import ConfigurationError, ConnectionFailure, OperationError


def _sqlite_regexp(pattern: Optional[str], value: Any, options: str = "") -> int:
    if value is None or not isinstance(pattern, str):
        return 0
    text = value if isinstance(value, str) else str(value)
    flags = 0
    if "i" in options:
        flags |= re.IGNORECASE
    if "m" in options:
        flags |= re.MULTILINE
    if "s" in options:
        flags |= re.DOTALL
    try:
        return 1 if re.search(pattern, text, flags) else 0
    except re.error:
        return 0


class _State:
    __slots__ = ("conn", "depth", "savepoint_seq")

    def __init__(self, conn: Any) -> None:
        self.conn = conn
        self.depth = 0
        self.savepoint_seq = 0


class Backend:
    dialect: Dialect

    def __init__(self) -> None:
        self._local = threading.local()
        self._lock = threading.Lock()
        self._connections: set[Any] = set()
        self._closed = False
        self._anchor: Any = None

    # -- driver specific hooks ------------------------------------------
    def _connect_raw(self) -> Any:
        raise NotImplementedError

    def _configure_connection(self, conn: Any) -> None:
        pass

    def _begin_sql(self) -> str:
        return "BEGIN"

    def _cursor(self, conn: Any) -> Any:
        raise NotImplementedError

    def _close_raw(self, conn: Any) -> None:
        try:
            conn.close()
        except Exception:
            pass

    def _is_unique_violation(self, exc: BaseException) -> bool:
        raise NotImplementedError

    # -- connection management ------------------------------------------
    def _register(self, conn: Any) -> None:
        with self._lock:
            self._connections.add(conn)

    def _state(self) -> _State:
        if self._closed:
            raise ConnectionFailure("database connection is closed")
        state: Optional[_State] = getattr(self._local, "state", None)
        if state is not None and state.conn is not None:
            return state
        try:
            conn = self._connect_raw()
            self._configure_connection(conn)
        except Exception as exc:
            if isinstance(exc, ConfigurationError):
                raise
            raise ConnectionFailure(f"could not open database connection: {exc}") from exc
        self._register(conn)
        state = _State(conn)
        self._local.state = state
        return state

    def initialize(self) -> None:
        raise NotImplementedError

    def close(self) -> None:
        with self._lock:
            self._closed = True
            conns = list(self._connections)
            self._connections.clear()
        for conn in conns:
            self._close_raw(conn)
        self._anchor = None

    @property
    def closed(self) -> bool:
        return self._closed

    # -- low-level SQL ---------------------------------------------------
    def _run(self, state: _State, sql: str, params: Sequence[Any]) -> Any:
        try:
            cur = self._cursor(state.conn)
            if params:
                cur.execute(sql, list(params))
            else:
                cur.execute(sql)
            return cur
        except BaseException as exc:
            if self._is_unique_violation(exc):
                raise
            if isinstance(exc, (KeyboardInterrupt, SystemExit)):
                raise
            raise OperationError(f"database error: {exc}") from exc

    def execute(self, sql: str, params: Sequence[Any] = ()) -> None:
        state = self._state()
        cur = self._run(state, sql, params)
        try:
            cur.close()
        except Exception:
            pass

    def executemany(self, sql: str, seq_of_params: Sequence[Sequence[Any]]) -> None:
        if not seq_of_params:
            return
        state = self._state()
        try:
            cur = self._cursor(state.conn)
            cur.executemany(sql, [list(p) for p in seq_of_params])
            cur.close()
        except BaseException as exc:
            if self._is_unique_violation(exc):
                raise
            if isinstance(exc, (KeyboardInterrupt, SystemExit)):
                raise
            raise OperationError(f"database error: {exc}") from exc

    def fetchall(self, sql: str, params: Sequence[Any] = ()) -> list[tuple]:
        state = self._state()
        cur = self._run(state, sql, params)
        try:
            return list(cur.fetchall())
        finally:
            cur.close()

    def fetchone(self, sql: str, params: Sequence[Any] = ()) -> Optional[tuple]:
        state = self._state()
        cur = self._run(state, sql, params)
        try:
            return cur.fetchone()
        finally:
            cur.close()

    def fetchmany_cursor(self, sql: str, params: Sequence[Any] = ()) -> Any:
        """Return a live DB cursor; caller owns/closes it."""
        state = self._state()
        return self._run(state, sql, params)

    def is_unique_violation(self, exc: BaseException) -> bool:
        return self._is_unique_violation(exc)

    def unique_constraint_name(self, exc: BaseException) -> Optional[str]:
        return None

    # -- transactions ----------------------------------------------------
    @contextmanager
    def transaction(self) -> Iterator[None]:
        state = self._state()
        if state.depth == 0:
            try:
                cur = self._cursor(state.conn)
                cur.execute(self._begin_sql())
                cur.close()
            except BaseException as exc:
                if self._is_unique_violation(exc):
                    raise
                if isinstance(exc, (KeyboardInterrupt, SystemExit)):
                    raise
                raise ConnectionFailure(f"could not begin transaction: {exc}") from exc
            state.depth = 1
            try:
                yield
            except BaseException:
                state.depth = 0
                try:
                    cur = self._cursor(state.conn)
                    cur.execute("ROLLBACK")
                    cur.close()
                except Exception:
                    pass
                raise
            else:
                state.depth = 0
                try:
                    cur = self._cursor(state.conn)
                    cur.execute("COMMIT")
                    cur.close()
                except BaseException as exc:
                    try:
                        cur = self._cursor(state.conn)
                        cur.execute("ROLLBACK")
                        cur.close()
                    except Exception:
                        pass
                    if self._is_unique_violation(exc):
                        raise
                    raise OperationError(f"could not commit transaction: {exc}") from exc
        else:
            state.savepoint_seq += 1
            name = f"mongosql_sp_{state.savepoint_seq}"
            try:
                cur = self._cursor(state.conn)
                cur.execute(f"SAVEPOINT {name}")
                cur.close()
            except Exception as exc:
                raise OperationError(f"could not create savepoint: {exc}") from exc
            state.depth += 1
            try:
                yield
            except BaseException:
                state.depth -= 1
                try:
                    cur = self._cursor(state.conn)
                    cur.execute(f"ROLLBACK TO SAVEPOINT {name}")
                    cur.execute(f"RELEASE SAVEPOINT {name}")
                    cur.close()
                except Exception:
                    pass
                raise
            else:
                state.depth -= 1
                try:
                    cur = self._cursor(state.conn)
                    cur.execute(f"RELEASE SAVEPOINT {name}")
                    cur.close()
                except Exception as exc:
                    raise OperationError(f"could not release savepoint: {exc}") from exc


class SQLiteBackend(Backend):
    dialect = DIALECTS["sqlite"]

    def __init__(
        self,
        path: Any,
        *,
        timeout: float = 5.0,
        connect_args: Optional[dict] = None,
        pragmas: Optional[dict[str, Any]] = None,
    ) -> None:
        super().__init__()
        self.timeout = float(timeout)
        self.connect_args = dict(connect_args or {})
        self.pragmas = dict(pragmas or {})
        if isinstance(path, Path):
            path = str(path)
        if not isinstance(path, str):
            raise ConfigurationError("SQLite database path must be a string or Path")
        if path == "":
            raise ConfigurationError("SQLite database path may not be empty")
        # Accept common URL forms.
        if path.startswith("sqlite:///"):
            path = path[len("sqlite:///") :]
        elif path.startswith("sqlite://"):
            path = path[len("sqlite://") :]
        self.is_memory = path in (":memory:", "file::memory:") or path == ""
        if path == ":memory:" or path in ("", "file::memory:"):
            self._uri = f"file:mongosql_{uuid.uuid4().hex}?mode=memory&cache=shared"
            self._use_uri = True
            self.is_memory = True
        elif path.startswith("file:"):
            self._uri = path
            self._use_uri = True
        else:
            self._uri = path
            self._use_uri = False
        self.path = path

    def _connect_raw(self) -> sqlite3.Connection:
        kwargs = dict(self.connect_args)
        kwargs.setdefault("timeout", self.timeout)
        kwargs.setdefault("isolation_level", None)
        if self._use_uri:
            kwargs.setdefault("uri", True)
        conn = sqlite3.connect(self._uri, **kwargs)
        return conn

    def _configure_connection(self, conn: sqlite3.Connection) -> None:
        conn.create_function("regexp", 3, _sqlite_regexp)
        cur = conn.cursor()
        try:
            cur.execute(f"PRAGMA busy_timeout = {int(self.timeout * 1000)}")
            if not self.is_memory and not self._use_uri:
                try:
                    cur.execute("PRAGMA journal_mode = WAL")
                except sqlite3.Error:
                    pass
                cur.execute("PRAGMA synchronous = NORMAL")
            for key, value in self.pragmas.items():
                if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", str(key)):
                    raise ConfigurationError(f"invalid SQLite pragma name: {key!r}")
                cur.execute(f"PRAGMA {key} = {value}")
        finally:
            cur.close()

    def _begin_sql(self) -> str:
        return "BEGIN IMMEDIATE"

    def _cursor(self, conn: Any) -> Any:
        return conn.cursor()

    def _is_unique_violation(self, exc: BaseException) -> bool:
        if isinstance(exc, sqlite3.IntegrityError):
            msg = str(exc)
            if "UNIQUE constraint failed" in msg or "PRIMARY KEY constraint failed" in msg:
                return True
        return False

    def unique_constraint_name(self, exc: BaseException) -> Optional[str]:
        message = str(exc)
        if "UNIQUE constraint failed:" in message:
            return message.split("UNIQUE constraint failed:", 1)[1].strip()
        return None

    def initialize(self) -> None:
        if self.is_memory:
            # Keep one connection alive so shared in-memory data survives
            # between per-thread connections.
            anchor = self._state().conn
            self._anchor = anchor
        with self.transaction():
            self.execute(
                "CREATE TABLE IF NOT EXISTS _mongosql_collections ("
                "name TEXT PRIMARY KEY NOT NULL, "
                "table_name TEXT NOT NULL UNIQUE, "
                "created_at TEXT NOT NULL)"
            )
            self.execute(
                "CREATE TABLE IF NOT EXISTS _mongosql_indexes ("
                "collection TEXT NOT NULL, "
                "name TEXT NOT NULL, "
                "kind TEXT NOT NULL, "
                "sql_name TEXT NOT NULL, "
                "side_table TEXT, "
                "spec TEXT NOT NULL, "
                "created_at TEXT NOT NULL, "
                "PRIMARY KEY (collection, name))"
            )


class PostgresBackend(Backend):
    dialect = DIALECTS["postgres"]

    def __init__(
        self,
        dsn: str,
        *,
        timeout: float = 10.0,
        connect_args: Optional[dict] = None,
    ) -> None:
        super().__init__()
        if not isinstance(dsn, str) or not dsn:
            raise ConfigurationError("PostgreSQL DSN must be a non-empty string")
        if dsn.startswith("postgres://"):
            dsn = "postgresql://" + dsn[len("postgres://") :]
        if not dsn.startswith(("postgresql://", "postgresql+psycopg://")):
            # Allow libpq keyword strings as well as URLs.
            if "=" not in dsn:
                raise ConfigurationError(
                    "PostgreSQL target must be a postgresql:// URL or libpq "
                    "connection string"
                )
        self.dsn = dsn.replace("postgresql+psycopg://", "postgresql://", 1)
        self.timeout = timeout
        self.connect_args = dict(connect_args or {})
        self._psycopg = None
        try:
            import psycopg  # type: ignore

            self._psycopg = psycopg
        except ImportError:
            self._psycopg = None

    @property
    def display_target(self) -> str:
        dsn = self.dsn
        match = re.match(r"^(postgresql://)([^/@]+)@", dsn)
        if match:
            return match.group(1) + "***@" + dsn[match.end() :]
        return "postgresql://<hidden>"

    def _connect_raw(self) -> Any:
        if self._psycopg is None:
            raise ConfigurationError(
                "PostgreSQL support requires the optional 'psycopg' driver. "
                "Install it with: pip install 'mongosql[postgres]'"
            )
        kwargs = dict(self.connect_args)
        kwargs.setdefault("autocommit", True)
        kwargs.setdefault("connect_timeout", int(self.timeout) if self.timeout >= 1 else 1)
        return self._psycopg.connect(self.dsn, **kwargs)

    def _cursor(self, conn: Any) -> Any:
        return conn.cursor()

    def _is_unique_violation(self, exc: BaseException) -> bool:
        return getattr(exc, "sqlstate", None) == "23505"

    def unique_constraint_name(self, exc: BaseException) -> Optional[str]:
        diag = getattr(exc, "diag", None)
        return getattr(diag, "constraint_name", None)

    def initialize(self) -> None:
        with self.transaction():
            self.execute(
                "CREATE TABLE IF NOT EXISTS _mongosql_collections ("
                "name TEXT PRIMARY KEY NOT NULL, "
                "table_name TEXT NOT NULL UNIQUE, "
                "created_at TEXT NOT NULL)"
            )
            self.execute(
                "CREATE TABLE IF NOT EXISTS _mongosql_indexes ("
                "collection TEXT NOT NULL, "
                "name TEXT NOT NULL, "
                "kind TEXT NOT NULL, "
                "sql_name TEXT NOT NULL, "
                "side_table TEXT, "
                "spec TEXT NOT NULL, "
                "created_at TEXT NOT NULL, "
                "PRIMARY KEY (collection, name))"
            )


def create_backend(
    target: Any,
    *,
    backend: Optional[str] = None,
    timeout: Optional[float] = None,
    connect_args: Optional[dict] = None,
    pragmas: Optional[dict] = None,
) -> Backend:
    if isinstance(target, Path):
        target = str(target)
    if not isinstance(target, str):
        raise ConfigurationError("database target must be a string or pathlib.Path")

    chosen = backend.lower() if backend else None
    if chosen in ("postgres", "postgresql"):
        return PostgresBackend(
            target,
            timeout=10.0 if timeout is None else timeout,
            connect_args=connect_args,
        )
    if chosen in ("sqlite", "sqlite3"):
        return SQLiteBackend(
            target,
            timeout=5.0 if timeout is None else timeout,
            connect_args=connect_args,
            pragmas=pragmas,
        )
    if chosen is not None:
        raise ConfigurationError(f"unknown backend: {backend!r}")

    if target.startswith(("postgresql://", "postgres://", "postgresql+psycopg://")):
        return PostgresBackend(
            target,
            timeout=10.0 if timeout is None else timeout,
            connect_args=connect_args,
        )
    if target.startswith("mysql://") or target.startswith("mariadb://"):
        raise ConfigurationError(
            "MySQL/MariaDB is not implemented yet; choose SQLite or PostgreSQL"
        )
    return SQLiteBackend(
        target,
        timeout=5.0 if timeout is None else timeout,
        connect_args=connect_args,
        pragmas=pragmas,
    )
