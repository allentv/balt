"""Contract case for BigQueryConnector."""

from datetime import UTC, datetime

import pyarrow as pa
import pytest

from balt.connectors.bigquery import BigQueryConnector, BigQueryStream
from balt.contracts import Connector, StreamSpec

CONNECTOR_NAME = "BigQueryConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured BigQueryConnector over a fake client (one spec-exact row)."""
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

    class _Job:
        def result(self) -> object:
            return iter(rows)

    class _Client:
        def query(self, query: str, job_config: object | None = None) -> _Job:
            return _Job()

    return BigQueryConnector(
        "gate-project",
        streams=(BigQueryStream(spec=spec, table="public.events", time_column="event_ts"),),
        client_factory=lambda project, location: _Client(),
    )
