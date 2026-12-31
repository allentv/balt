"""Contract case for ElasticsearchConnector."""

import sys
from types import ModuleType
from typing import Any

import pyarrow as pa
import pytest

from balt.contracts import Connector, StreamSpec

CONNECTOR_NAME = "ElasticsearchConnector"


class _FakeConnectionError(Exception):
    """Stand-in for the client's transport-level ConnectionError."""


class _FakeApiError(Exception):
    """Stand-in for the client's ApiError."""


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured ElasticsearchConnector over a fake client (one spec-exact row).

    The official ``elasticsearch`` module is replaced by a stand-in whose
    ``Elasticsearch`` factory yields an in-memory client returning a single
    document at 2026-01-01T00:30:00Z — inside the canonical window
    2026-01-01T00:00Z → 2026-01-01T01:00Z.
    """
    from balt.connectors.elasticsearch import ElasticsearchConnector, ElasticsearchStream

    spec = StreamSpec(
        name="events",
        schema=pa.schema(
            [
                pa.field("id", pa.string()),
                pa.field("event_ts", pa.timestamp("us", tz="UTC")),
            ]
        ),
    )

    class _Client:
        def open_point_in_time(self, *, index: str, keep_alive: str) -> str:
            del index, keep_alive
            return "pit-1"

        def search(
            self,
            *,
            pit: dict[str, Any],
            query: dict[str, Any],
            sort: list[Any],
            size: int,
            source: list[str],
            search_after: list[Any] | None = None,
        ) -> dict[str, Any]:
            del pit, query, sort, size, source, search_after
            return {
                "pit_id": "pit-2",
                "hits": {
                    "hits": [
                        {
                            "_id": "0001",
                            "_source": {"id": "1", "event_ts": "2026-01-01T00:30:00Z"},
                            "sort": [0, 0],
                        }
                    ]
                },
            }

        def close_point_in_time(self, *, id: str) -> dict[str, Any]:
            del id
            return {"succeeded": True}

        def close(self) -> None:
            pass

    module = ModuleType("elasticsearch")

    def connect(url: str, **kwargs: Any) -> _Client:
        del url, kwargs
        return _Client()

    for attribute, value in (
        ("Elasticsearch", connect),
        ("ConnectionError", _FakeConnectionError),
        ("ApiError", _FakeApiError),
    ):
        setattr(module, attribute, value)
    monkeypatch.setitem(sys.modules, "elasticsearch", module)
    return ElasticsearchConnector(
        streams=(
            ElasticsearchStream(
                spec=spec,
                index="events",
                time_field="event_ts",
                time_encoding="iso8601",
            ),
        ),
    )
