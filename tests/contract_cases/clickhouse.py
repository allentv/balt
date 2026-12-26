"""Contract case for ClickHouseConnector."""

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.clickhouse import ClickHouseConnector, ClickHouseStream
from balt.contracts import Connector, StreamSpec

CONNECTOR_NAME = "ClickHouseConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured ClickHouseConnector over a fake driver (one spec-exact row)."""
    import clickhouse_connect

    spec = StreamSpec(
        name="events",
        schema=pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("event_ts", pa.timestamp("us", tz="UTC")),
            ]
        ),
    )
    column_names = ("id", "event_ts")
    rows: list[tuple[Any, ...]] = [(1, datetime(2026, 1, 1, 0, 30, tzinfo=UTC))]

    class _StreamContext:
        """StreamContext-shaped row stream: context manager exposing .source."""

        def __init__(self) -> None:
            self.source = SimpleNamespace(column_names=column_names)
            self._rows = iter(rows)

        def __enter__(self) -> "_StreamContext":
            return self

        def __exit__(self, *exc_info: object) -> bool:
            return False

        def __iter__(self) -> "_StreamContext":
            return self

        def __next__(self) -> tuple[Any, ...]:
            return next(self._rows)

    class _Client:
        def query_rows_stream(
            self,
            query: str,
            parameters: dict[str, Any] | None = None,
            settings: dict[str, Any] | None = None,
            query_tz: str | None = None,
        ) -> _StreamContext:
            return _StreamContext()

        def close(self) -> None:
            pass

    def get_client(**call: Any) -> _Client:
        return _Client()

    monkeypatch.setattr(clickhouse_connect, "get_client", get_client)
    return ClickHouseConnector(
        dsn="clickhouse://gate",
        streams=(ClickHouseStream(spec=spec, relation="events", time_column="event_ts"),),
    )
