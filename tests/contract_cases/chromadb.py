"""Contract case for ChromadbConnector."""

from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.chromadb import ChromadbConnector, ChromadbSettings, ChromadbStream
from balt.contracts import Connector, StreamSpec

CONNECTOR_NAME = "ChromadbConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured ChromadbConnector over a fake client (one spec-exact row)."""
    del monkeypatch

    spec = StreamSpec(
        name="documents",
        schema=pa.schema(
            [
                pa.field("collection", pa.string()),
                pa.field("id", pa.string()),
                pa.field("document", pa.string()),
                pa.field("event_ts", pa.timestamp("us", tz="UTC")),
            ]
        ),
    )

    class _Collection:
        def get(
            self,
            ids: list[str] | None = None,
            where: dict[str, Any] | None = None,
            limit: int | None = None,
            offset: int | None = None,
            where_document: dict[str, Any] | None = None,
            include: list[str] | None = None,
        ) -> dict[str, list[Any]]:
            del ids, where, limit, offset, where_document, include
            return {
                "ids": ["1"],
                "documents": ["doc 1"],
                "metadatas": [{"event_ts": "2026-01-01T00:30:00+00:00"}],
            }

    class _Client:
        def list_collections(self, limit: int | None = None, offset: int | None = None) -> list[str]:
            del limit, offset
            return ["docs"]

        def get_collection(self, name: str) -> _Collection:
            del name
            return _Collection()

    def connect(settings: ChromadbSettings) -> Any:
        del settings
        return _Client()

    return ChromadbConnector(
        streams=(
            ChromadbStream(
                spec=spec,
                time_field="event_ts",
                time_encoding="iso8601",
                collection_pattern="docs",
            ),
        ),
        connect=connect,
    )
