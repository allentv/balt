"""Contract case for IcebergConnector."""

from datetime import UTC, datetime

import pyarrow as pa
import pytest

from balt.connectors.iceberg import IcebergConnector, IcebergStream
from balt.contracts import Connector, StreamSpec

CONNECTOR_NAME = "IcebergConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured IcebergConnector over a fake catalog (one spec-exact row)."""
    from pyiceberg.schema import Schema
    from pyiceberg.types import LongType, NestedField, TimestamptzType

    import balt.connectors.iceberg.connector as iceberg_connector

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
    source_schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "event_ts", TimestamptzType(), required=False),
    )

    class _Scan:
        def to_arrow(self) -> object:
            return pa.Table.from_pylist(rows, schema=spec.schema)

    class _Table:
        def schema(self) -> Schema:
            return source_schema

        def scan(self, **kwargs: object) -> _Scan:
            return _Scan()

    class _Catalog:
        def load_table(self, identifier: str) -> _Table:
            return _Table()

    def load(name: str, config: dict[str, str]) -> _Catalog:
        return _Catalog()

    monkeypatch.setattr(iceberg_connector, "_load_catalog", load)
    return IcebergConnector(
        "gate-catalog",
        streams=(IcebergStream(spec=spec, table="public.events", time_column="event_ts"),),
    )
