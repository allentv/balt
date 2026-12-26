"""Contract case for MySQLConnector."""

from datetime import UTC, datetime

import pyarrow as pa
import pytest

from balt.connectors.mysql import MySQLConnector, MySQLStream
from balt.contracts import Connector, StreamSpec

CONNECTOR_NAME = "MySQLConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured MySQLConnector over a fake driver (one spec-exact row)."""
    import pymysql

    spec = StreamSpec(
        name="events",
        schema=pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("event_ts", pa.timestamp("us", tz="UTC")),
            ]
        ),
    )
    rows: list[dict[str, object]] = [
        {"id": 1, "event_ts": datetime(2026, 1, 1, 0, 30, tzinfo=UTC)}
    ]

    class _Cursor:
        def __init__(self) -> None:
            self._rows = list(rows)

        def execute(self, query: str, params: object = None) -> None:
            pass  # the gate does not inspect the SQL

        def fetchmany(self, size: int) -> list[dict[str, object]]:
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
        return _Connection()

    monkeypatch.setattr(pymysql, "connect", connect)
    return MySQLConnector(
        "mysql://gate",
        streams=(MySQLStream(spec=spec, relation="public.events", time_column="event_ts"),),
    )
