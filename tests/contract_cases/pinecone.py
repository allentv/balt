"""Contract case for PineconeConnector."""

import sys
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.pinecone import PineconeConnector, PineconeStream
from balt.contracts import Connector, StreamSpec

CONNECTOR_NAME = "PineconeConnector"


class _Vector:
    def __init__(self, metadata: dict[str, Any]) -> None:
        self.metadata = metadata


class _Page:
    def __init__(self, vectors: dict[str, _Vector]) -> None:
        self.vectors = vectors
        self.pagination: None = None


class _PineconeError(Exception):
    """Stand-in for the SDK's base exception."""


class _NotFoundError(_PineconeError):
    """Stand-in for the SDK's 404 exception."""


class _PineconeConnectionError(_PineconeError):
    """Stand-in for the SDK's connection-failure exception."""


class _PineconeTimeoutError(_PineconeError):
    """Stand-in for the SDK's timeout exception."""


class _Index:
    """One spec-exact row inside the canonical window 00:00Z -> 01:00Z."""

    def fetch_by_metadata(
        self,
        *,
        filter: dict[str, Any],
        namespace: str = "",
        limit: int | None = None,
        pagination_token: str | None = None,
    ) -> _Page:
        del filter, namespace, limit, pagination_token
        return _Page({"event:0001": _Vector({"event_ts": "2026-01-01T00:30:00+00:00"})})

    def close(self) -> None:
        pass


class _Client:
    def __init__(self, **kwargs: Any) -> None:
        del kwargs

    def index(self, name: str | None = None) -> _Index:
        del name
        return _Index()


class _FakePineconeModule:
    """Stand-in for the ``pinecone`` module (any sys.modules object imports)."""

    PineconeError = _PineconeError
    NotFoundError = _NotFoundError
    PineconeConnectionError = _PineconeConnectionError
    PineconeTimeoutError = _PineconeTimeoutError
    Pinecone = _Client


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured PineconeConnector over a fake SDK module (one spec-exact row)."""
    spec = StreamSpec(
        name="events",
        schema=pa.schema(
            [
                pa.field("id", pa.string()),
                pa.field("event_ts", pa.timestamp("us", tz="UTC")),
            ]
        ),
    )
    monkeypatch.setitem(sys.modules, "pinecone", _FakePineconeModule())
    return PineconeConnector(
        "gate-index",
        api_key="gate-key",
        streams=(
            PineconeStream(
                spec=spec,
                time_field="event_ts",
                time_encoding="iso8601",
            ),
        ),
    )
