"""fastmongosql: MongoDB-style document API on top of SQL databases."""

from __future__ import annotations

from .collection import Collection, Cursor
from .database import Database, connect
from .errors import (
    BulkWriteError,
    CollectionInvalid,
    ConfigurationError,
    ConnectionFailure,
    DuplicateKeyError,
    MongoSQLError,
    OperationError,
    QueryError,
    UnsupportedOperation,
    WriteError,
)
from .paths import parse_path, project_document
from .results import (
    DeleteResult,
    InsertManyResult,
    InsertOneResult,
    UpdateResult,
)
from .types import ObjectId, ReturnDocument

__version__ = "0.1.0"

__all__ = [
    "Database",
    "Collection",
    "Cursor",
    "ObjectId",
    "ReturnDocument",
    "connect",
    "parse_path",
    "project_document",
    "InsertOneResult",
    "InsertManyResult",
    "UpdateResult",
    "DeleteResult",
    "MongoSQLError",
    "ConfigurationError",
    "ConnectionFailure",
    "CollectionInvalid",
    "OperationError",
    "QueryError",
    "UnsupportedOperation",
    "WriteError",
    "DuplicateKeyError",
    "BulkWriteError",
    "__version__",
]
