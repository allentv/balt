"""Contract case for AlgoliaConnector."""

from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.algolia import AlgoliaConnector, AlgoliaStream
from balt.connectors.algolia import connector as algolia_connector
from balt.contracts import Connector, StreamSpec

CONNECTOR_NAME = "AlgoliaConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured AlgoliaConnector over a faked browse client (one spec-exact row)."""
    spec = StreamSpec(
        name="events",
        schema=pa.schema(
            [
                pa.field("event_ts", pa.timestamp("us", tz="UTC")),
                pa.field("title", pa.string()),
            ]
        ),
    )
    hit = {
        "objectID": "evt-0001",
        "event_ts": "2026-01-01T00:30:00+00:00",
        "title": "canonical window row",
    }

    class _Client:
        def browse(self, index_name: str, browse_params: dict[str, Any] | None = None) -> Any:
            del index_name, browse_params
            return SimpleNamespace(hits=[hit], cursor=None)

        def close(self) -> None:
            pass

    errors = SimpleNamespace(
        AlgoliaUnreachableHostException=type("AlgoliaUnreachableHostException", (Exception,), {}),
        RequestException=type("RequestException", (Exception,), {}),
    )

    def client(app_id: str, api_key: str) -> Any:
        del app_id, api_key
        return _Client(), errors

    monkeypatch.setattr(algolia_connector, "_client", client)
    monkeypatch.setenv("BALT_ALGOLIA_APP_ID", "gate-app-id")
    monkeypatch.setenv("BALT_ALGOLIA_API_KEY", "gate-api-key")
    monkeypatch.setenv("BALT_ALGOLIA_INDEX", "gate-index")
    return AlgoliaConnector(
        streams=(
            AlgoliaStream(spec=spec, time_field="event_ts", time_encoding="iso8601"),
        ),
    )
