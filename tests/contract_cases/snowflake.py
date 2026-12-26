"""Contract case for SnowflakeConnector."""

from datetime import UTC, datetime

import pyarrow as pa
import pytest

from balt.connectors.snowflake import SnowflakeConnector, SnowflakeStream
from balt.contracts import Connector, StreamSpec

CONNECTOR_NAME = "SnowflakeConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured SnowflakeConnector over a fake connection (one spec-exact row)."""
    spec = StreamSpec(
        name="events",
        schema=pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("event_ts", pa.timestamp("us", tz="UTC")),
            ]
        ),
    )
    row: tuple[object, ...] = (1, datetime(2026, 1, 1, 0, 30, tzinfo=UTC))

    class _Cursor:
        def __init__(self) -> None:
            self._rows: list[tuple[object, ...]] = [row]

        def execute(self, query: object, params: object = None) -> None:
            pass  # the gate does not inspect the SQL

        def fetchmany(self, size: int) -> list[tuple[object, ...]]:
            chunk, self._rows = self._rows[:size], self._rows[size:]
            return chunk

        def close(self) -> None:
            pass

    class _Connection:
        def cursor(self) -> _Cursor:
            return _Cursor()

        def close(self) -> None:
            pass

    def connect(**kwargs: object) -> _Connection:
        del kwargs
        return _Connection()

    return SnowflakeConnector(
        streams=(SnowflakeStream(spec=spec, table="public.events", time_column="event_ts"),),
        connect=connect,
    )
