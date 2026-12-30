"""Contract case for QdrantConnector."""

from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.qdrant import QdrantConnector, QdrantStream
from balt.contracts import Connector, StreamSpec

CONNECTOR_NAME = "QdrantConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured QdrantConnector over a fake scroll client (canonical window)."""
    import qdrant_client

    spec = StreamSpec(
        name="events",
        schema=pa.schema(
            [
                pa.field("id", pa.string()),
                pa.field("event_date", pa.string()),
                pa.field("event_ts", pa.timestamp("us", tz="UTC")),
                pa.field("payload", pa.string()),
            ]
        ),
        primary_key=("id",),
        partition_by=("event_date",),
    )

    class _Point:
        def __init__(self, ident: int, payload: dict[str, Any]) -> None:
            self.id = ident
            self.payload = payload
            self.vector: list[float] | None = None

    class _Client:
        def scroll(
            self,
            *,
            collection_name: str,
            limit: int,
            offset: int | None,
            with_payload: bool,
            with_vectors: bool,
        ) -> tuple[list[_Point], int | None]:
            del collection_name, limit, offset, with_payload, with_vectors
            point = _Point(
                1001,
                {
                    "id": "1",
                    "event_date": "2026-01-01",
                    "event_ts": "2026-01-01T00:30:00Z",
                    "payload": "canonical",
                },
            )
            return [point], None

        def close(self) -> None:
            pass

    def client_factory(
        *, url: str, api_key: str | None = None, **kwargs: Any
    ) -> _Client:
        del url, api_key, kwargs
        return _Client()

    monkeypatch.setattr(qdrant_client, "QdrantClient", client_factory)
    return QdrantConnector(
        streams=(
            QdrantStream(
                spec=spec,
                collection="events",
                time_field="event_ts",
                time_encoding="iso8601",
            ),
        ),
    )
