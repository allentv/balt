"""Contract case for ValkeyConnector."""

from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.valkey import ValkeyConnector, ValkeyStream
from balt.contracts import Connector, StreamSpec

CONNECTOR_NAME = "ValkeyConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured ValkeyConnector over a fake client (one spec-exact row)."""
    import valkey

    spec = StreamSpec(
        name="events",
        schema=pa.schema(
            [
                pa.field("id", pa.string()),
                pa.field("event_ts", pa.timestamp("us", tz="UTC")),
            ]
        ),
    )

    def from_url(url: str, **kwargs: object) -> object:
        del url, kwargs

        class _Client:
            def scan_iter(self, match: str | None = None, count: int | None = None) -> Any:
                del match, count
                yield "event:0001"

            def type(self, key: str) -> str:
                del key
                return "hash"

            def hmget(self, key: str, fields: list[str]) -> list[str]:
                del key, fields
                return ["1", "2026-01-01T00:30:00+00:00"]

            def get(self, key: str) -> str:
                del key
                raise AssertionError("hash keys are read with hmget, never get")

            def close(self) -> None:
                pass

        return _Client()

    monkeypatch.setattr(valkey.Valkey, "from_url", from_url)
    return ValkeyConnector(
        streams=(
            ValkeyStream(
                spec=spec,
                pattern="event:*",
                time_field="event_ts",
                time_encoding="iso8601",
            ),
        ),
    )
