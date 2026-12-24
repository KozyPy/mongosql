"""Exception hierarchy for mongosql."""

from __future__ import annotations

from typing import Any, Optional


class MongoSQLError(Exception):
    """Base class for every error raised by mongosql."""


class ConfigurationError(MongoSQLError):
    """Invalid client configuration, URL, or missing optional dependency."""


class ConnectionFailure(MongoSQLError):
    """Could not connect to, or stay connected to, the SQL backend."""


class CollectionInvalid(MongoSQLError):
    """A collection operation was invalid (for example, it already exists)."""


class OperationError(MongoSQLError):
    """Base class for invalid operations, queries, and writes."""


class QueryError(OperationError):
    """A filter, projection, sort, or aggregation pipeline is invalid."""


class UnsupportedOperation(OperationError):
    """The requested MongoDB feature is not implemented."""


class WriteError(OperationError):
    """A write operation could not be applied."""


class DuplicateKeyError(WriteError):
    """A unique index (or ``_id``) was violated."""

    def __init__(
        self,
        message: str,
        *,
        collection: Optional[str] = None,
        index: Optional[str] = None,
        key_value: Any = None,
    ) -> None:
        super().__init__(message)
        self.collection = collection
        self.index = index
        self.key_value = key_value


class BulkWriteError(WriteError):
    """One or more documents failed during an unordered/ordered bulk insert."""

    def __init__(
        self,
        message: str,
        *,
        inserted_ids: Optional[list] = None,
        write_errors: Optional[list] = None,
    ) -> None:
        super().__init__(message)
        self.inserted_ids = list(inserted_ids or [])
        self.write_errors = list(write_errors or [])
        self.details = {
            "nInserted": len(self.inserted_ids),
            "writeErrors": self.write_errors,
        }
