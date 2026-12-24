"""ObjectId, extended JSON codec, and MongoDB-compatible value types."""

from __future__ import annotations

import base64
import binascii
import json
import math
import os
import secrets
import time
from datetime import datetime
from enum import Enum
from typing import Any, Mapping

from .errors import QueryError, WriteError

_HEX = frozenset("0123456789abcdef")

MISSING = object()


class ObjectId:
    """A 12-byte MongoDB-style identifier rendered as 24 hex characters.

    The value is generated from ``os.urandom`` so it is globally unique and
    URL-safe. It can be used as a dictionary key and compared for ordering.
    """

    __slots__ = ("_hex",)

    def __init__(self, oid: Any = None) -> None:
        if oid is None:
            self._hex = os.urandom(12).hex()
        elif isinstance(oid, ObjectId):
            self._hex = oid._hex
        elif isinstance(oid, str):
            value = oid.lower()
            if len(value) != 24 or any(ch not in _HEX for ch in value):
                raise ValueError(f"invalid ObjectId: {oid!r}")
            self._hex = value
        elif isinstance(oid, (bytes, bytearray)):
            if len(oid) != 12:
                raise ValueError("ObjectId bytes must have length 12")
            self._hex = bytes(oid).hex()
        else:
            raise TypeError(
                "ObjectId() accepts None, ObjectId, a 24-character hex string, "
                "or 12 bytes"
            )

    @property
    def binary(self) -> bytes:
        return bytes.fromhex(self._hex)

    @classmethod
    def is_valid(cls, oid: Any) -> bool:
        if isinstance(oid, ObjectId):
            return True
        if not isinstance(oid, str) or len(oid) != 24:
            return False
        return all(ch in _HEX for ch in oid.lower())

    @classmethod
    def from_datetime(cls, value: datetime) -> "ObjectId":
        """Generate an ObjectId whose first 4 bytes encode a Unix timestamp."""
        ts = int(value.timestamp()) & 0xFFFFFFFF
        return cls(ts.to_bytes(4, "big") + secrets.token_bytes(8))

    @property
    def generation_time(self) -> datetime:
        from datetime import timezone

        ts = int.from_bytes(bytes.fromhex(self._hex)[:4], "big")
        return datetime.fromtimestamp(ts, tz=timezone.utc)

    def __str__(self) -> str:
        return self._hex

    def __repr__(self) -> str:
        return f"ObjectId('{self._hex}')"

    def __eq__(self, other: object) -> bool:
        if isinstance(other, ObjectId):
            return self._hex == other._hex
        return NotImplemented

    def __lt__(self, other: object) -> bool:
        if isinstance(other, ObjectId):
            return self._hex < other._hex
        return NotImplemented

    def __hash__(self) -> int:
        return hash(self._hex)

    def __reduce__(self):
        return (ObjectId, (self._hex,))


class ReturnDocument(Enum):
    """Where :meth:`Collection.find_one_and_update` should return from."""

    BEFORE = False
    AFTER = True


# ---------------------------------------------------------------------------
# Validation and encoding
# ---------------------------------------------------------------------------

def _validate_key(key: Any, *, where: str = "document") -> None:
    if not isinstance(key, str):
        raise WriteError(f"{where} keys must be strings, got {type(key).__name__}")
    if key == "":
        raise WriteError(f"{where} contains an empty field name")
    if key.startswith("$"):
        raise WriteError(
            f"{where} field names may not start with '$' (got {key!r}); "
            "use the update operators API for operator expressions"
        )
    if "." in key:
        raise WriteError(
            f"{where} field names may not contain '.' (got {key!r}); "
            "use nested dictionaries instead"
        )
    if "\x00" in key or '"' in key or "\\" in key:
        raise WriteError(
            f"{where} field names may not contain NUL, double quote, or "
            f"backslash characters (got {key!r})"
        )


def validate_document(value: Any, *, where: str = "document") -> None:
    """Validate field names and JSON-compatible values before storing."""
    if isinstance(value, Mapping):
        for key, item in value.items():
            _validate_key(key, where=where)
            validate_document(item, where=where)
    elif isinstance(value, (list, tuple)):
        for item in value:
            validate_document(item, where=where)
    elif value is None or isinstance(value, (bool, int, str, ObjectId, datetime, bytes)):
        if isinstance(value, float) and not math.isfinite(value):
            raise WriteError(f"{where} contains a non-finite float ({value!r})")
    elif isinstance(value, float):
        if not math.isfinite(value):
            raise WriteError(f"{where} contains a non-finite float ({value!r})")
    else:
        raise WriteError(
            f"{where} contains unsupported value of type {type(value).__name__}; "
            "supported: dict, list, str, int, float, bool, None, ObjectId, "
            "datetime, bytes"
        )


def encode_value(value: Any) -> Any:
    """Convert a Python value into JSON-ready data using extended markers."""
    if isinstance(value, ObjectId):
        return {"$oid": str(value)}
    if isinstance(value, datetime):
        return {"$date": value.isoformat()}
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
        return {"$binary": base64.b64encode(raw).decode("ascii")}
    if isinstance(value, Mapping):
        return {str(key): encode_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [encode_value(item) for item in value]
    if isinstance(value, float) and not math.isfinite(value):
        raise WriteError(f"cannot encode non-finite float {value!r}")
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    raise WriteError(f"cannot encode value of type {type(value).__name__}")


def _decode_marker(value: dict) -> Any:
    if len(value) != 1:
        return value
    if "$oid" in value:
        raw = value["$oid"]
        if isinstance(raw, str) and ObjectId.is_valid(raw):
            return ObjectId(raw)
        return value
    if "$date" in value:
        raw = value["$date"]
        if isinstance(raw, str):
            try:
                return datetime.fromisoformat(raw)
            except ValueError:
                return value
        return value
    if "$binary" in value:
        raw = value["$binary"]
        if isinstance(raw, str):
            try:
                return base64.b64decode(raw.encode("ascii"), validate=True)
            except (binascii.Error, ValueError):
                return value
        return value
    return value


def decode_value(value: Any) -> Any:
    """Inverse of :func:`encode_value`."""
    if isinstance(value, list):
        return [decode_value(item) for item in value]
    if isinstance(value, dict):
        marker = _decode_marker(value)
        if marker is not value:
            return marker
        return {key: decode_value(item) for key, item in value.items()}
    return value


def dumps_json(value: Any) -> str:
    """Canonical compact JSON used for documents and keys."""
    try:
        return json.dumps(
            value,
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        raise WriteError(f"value is not JSON serializable: {exc}") from exc


def encode_document(doc: Mapping[str, Any]) -> tuple[str, str]:
    """Return ``(id_key, encoded_json_text)`` for a user document.

    ``id_key`` is the canonical JSON encoding of the document's ``_id`` value.
    """
    if not isinstance(doc, Mapping):
        raise WriteError(f"document must be a mapping, got {type(doc).__name__}")
    validate_document(doc)
    encoded = encode_value(doc)
    text = dumps_json(encoded)
    id_key = dumps_json(encoded["_id"])
    return id_key, text


def decode_document(text: str) -> dict[str, Any]:
    return decode_value(json.loads(text))


def id_key(value: Any) -> str:
    """Canonical primary-key encoding of an ``_id`` value."""
    if isinstance(value, (list, tuple)):
        raise WriteError("_id values may not be arrays")
    try:
        return dumps_json(encode_value(value))
    except WriteError:
        raise
    except Exception as exc:  # pragma: no cover - defensive
        raise WriteError(f"invalid _id value: {exc}") from exc


def encoded_json(value: Any) -> str:
    """JSON text for an already-encoded value."""
    try:
        return json.dumps(
            value,
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        raise QueryError(f"value cannot be encoded for a query: {exc}") from exc
