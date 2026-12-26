"""Contract case for Neo4jConnector."""

from datetime import UTC, datetime

import pyarrow as pa
import pytest

from balt.connectors.neo4j import Neo4jConnector, Neo4jStream
from balt.contracts import Connector, StreamSpec

CONNECTOR_NAME = "Neo4jConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured Neo4jConnector over a fake driver (one spec-exact row)."""
    from neo4j import GraphDatabase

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

    class _Record:
        def __init__(self, data: dict[str, object]) -> None:
            self._data = data

        def data(self) -> dict[str, object]:
            return self._data

    class _Result:
        def __init__(self, records: list[_Record]) -> None:
            self._records = records

        def single(self) -> _Record:
            return self._records[0]

        def __iter__(self):
            return iter(self._records)

    class _Session:
        def __enter__(self):
            return self

        def __exit__(self, *exc: object) -> None:
            pass

        def run(self, query: str, parameters: dict[str, object] | None = None) -> _Result:
            # first call is the validation query, second the main projection
            if not hasattr(self, "_calls"):
                self._calls = 0
            self._calls += 1
            if self._calls == 1:
                return _Result([_Record({"bad": 0, "missing": []})])
            return _Result([_Record(row) for row in rows])

    class _Driver:
        def __enter__(self):
            return self

        def __exit__(self, *exc: object) -> None:
            pass

        def session(self) -> _Session:
            return _Session()

    def driver(uri: str, auth: object = None) -> _Driver:
        return _Driver()

    monkeypatch.setattr(GraphDatabase, "driver", driver, raising=False)
    return Neo4jConnector(
        "bolt://gate",
        ("gate-user", "gate-pw"),
        streams=(Neo4jStream(spec=spec, label="Event", time_property="event_ts"),),
    )
