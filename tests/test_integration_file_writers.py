"""Live tests for the file-backed writers: SQLite (stdlib) and DuckDB.

 Both targets are database *files*, so these need no compose service but still
 belong to the integration suite: they run in CI's integration job against
 real drivers and real files (tmp_path), proving all three write modes
 end-to-end exactly like the server-backed writer suites do.
"""

from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from balt import ExtractResult, ExtractWindow, StreamSpec

pytestmark = pytest.mark.integration

SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("event_date", pa.date32(), nullable=False),
        pa.field("event_ts", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("payload", pa.string()),
    ]
)

WIDE_WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 3, tzinfo=UTC),
    partition_column="event_date",
)

Row = tuple[int, str, str, str]  # (id, event_date, ts, payload)

SEED_ROWS: list[Row] = [
    (1, "2026-01-01", "2026-01-01T10:15:00Z", "one"),
    (2, "2026-01-01", "2026-01-01T11:00:00Z", "two"),
    (3, "2026-01-02", "2026-01-02T10:00:00Z", "three"),
]
DAY1_RELOAD_ROWS: list[Row] = [
    (1, "2026-01-01", "2026-01-01T10:30:00Z", "one-updated"),
    (4, "2026-01-01", "2026-01-01T11:30:00Z", "four"),
]
MERGE_ROWS: list[Row] = [
    (1, "2026-01-01", "2026-01-01T10:45:00Z", "one-merged"),
    (5, "2026-01-01", "2026-01-01T11:45:00Z", "five"),
]

APPEND_SPEC = StreamSpec(name="events", schema=SCHEMA, write_mode="append")
OVERWRITE_SPEC = StreamSpec(
    name="events", schema=SCHEMA, write_mode="overwrite_partition", partition_by=("event_date",)
)
MERGE_SPEC = StreamSpec(name="events", schema=SCHEMA, write_mode="merge", primary_key=("id",))


class _RowsConnector:
    """In-memory connector driving the writers (same shape as test_integration)."""

    name = "rows"

    def __init__(self, rows: list[Row]) -> None:
        self._rows = rows

    def streams(self) -> tuple[StreamSpec, ...]:
        return (APPEND_SPEC,)

    def extract(self, stream: str, window: ExtractWindow) -> ExtractResult:
        if stream != "events":
            raise KeyError(f"unknown stream {stream!r}")
        table = pa.table(
            {
                "id": pa.array([r[0] for r in self._rows], type=pa.int64()),
                "event_date": pa.array(
                    [date.fromisoformat(r[1]) for r in self._rows], type=pa.date32()
                ),
                "event_ts": pa.array(
                    [datetime.fromisoformat(r[2].replace("Z", "+00:00")) for r in self._rows],
                    type=pa.timestamp("us", tz="UTC"),
                ),
                "payload": pa.array([r[3] for r in self._rows], type=pa.string()),
            },
            schema=SCHEMA,
        )
        return iter(table.to_batches())


def _modes(write: Any, path: str) -> None:
    """Drive append → partition overwrite → rerun → merge against one target."""
    # (a) unpartitioned append creates the table from the declared schema
    write(APPEND_SPEC, SEED_ROWS, path, "events")
    # (b) partitioned overwrite: day-01 replaced, day-02 untouched
    write(OVERWRITE_SPEC, DAY1_RELOAD_ROWS, path, "events")
    # (d) merge on a PRIMARY KEY table (constraint emitted iff merge)
    write(MERGE_SPEC, SEED_ROWS, path, "events_merge")
    write(MERGE_SPEC, MERGE_ROWS, path, "events_merge")


def test_spec_4_1_sqlite_writer_live_load(tmp_path: Path) -> None:
    """write_sqlite against a real database file: all three write modes.

    Storage convention under test: date32 lands as 'YYYY-MM-DD' and the UTC
    timestamp as an ISO string ending '+00:00' (both TEXT in SQLite).
    """
    import sqlite3

    from balt.writers.sqlite import write_sqlite

    db = str(tmp_path / "balt.db")

    def write(spec: StreamSpec, rows: list[Row], path: str, table: str) -> None:
        write_sqlite(spec, _RowsConnector(rows).extract("events", WIDE_WINDOW), path=path, table=table)

    def rows(relation: str) -> list[tuple[Any, ...]]:
        connection = sqlite3.connect(db)
        try:
            return connection.execute(
                f'SELECT id, event_date, event_ts, payload FROM "{relation}" ORDER BY id'
            ).fetchall()
        finally:
            connection.close()

    _modes(write, db)

    assert rows("events") == [
        (1, "2026-01-01", "2026-01-01T10:30:00+00:00", "one-updated"),
        (3, "2026-01-02", "2026-01-02T10:00:00+00:00", "three"),
        (4, "2026-01-01", "2026-01-01T11:30:00+00:00", "four"),
    ]

    # (c) idempotent rerun of the same window/load
    write(OVERWRITE_SPEC, DAY1_RELOAD_ROWS, db, "events")
    assert rows("events") == [
        (1, "2026-01-01", "2026-01-01T10:30:00+00:00", "one-updated"),
        (3, "2026-01-02", "2026-01-02T10:00:00+00:00", "three"),
        (4, "2026-01-01", "2026-01-01T11:30:00+00:00", "four"),
    ]

    merged = {row[0]: row[3] for row in rows("events_merge")}
    assert merged == {1: "one-merged", 2: "two", 3: "three", 5: "five"}


def test_duckdb_writer_live_load(tmp_path: Path) -> None:
    """write_duckdb against a real database file: all three write modes.

    DuckDB stores DATE and TIMESTAMPTZ natively, so values round-trip as
    date objects and tz-aware datetimes (the UTC instant preserved).
    """
    duckdb = pytest.importorskip("duckdb")
    from balt.writers.duckdb import write_duckdb

    db = str(tmp_path / "balt.duckdb")

    def write(spec: StreamSpec, rows: list[Row], path: str, table: str) -> None:
        write_duckdb(spec, _RowsConnector(rows).extract("events", WIDE_WINDOW), path=path, table=table)

    def rows(relation: str) -> list[tuple[Any, ...]]:
        connection = duckdb.connect(db)
        try:
            return connection.execute(
                f'SELECT id, event_date, event_ts, payload FROM "{relation}" ORDER BY id'
            ).fetchall()
        finally:
            connection.close()

    _modes(write, db)

    assert rows("events") == [
        (1, date(2026, 1, 1), datetime(2026, 1, 1, 10, 30, tzinfo=UTC), "one-updated"),
        (3, date(2026, 1, 2), datetime(2026, 1, 2, 10, 0, tzinfo=UTC), "three"),
        (4, date(2026, 1, 1), datetime(2026, 1, 1, 11, 30, tzinfo=UTC), "four"),
    ]

    # (c) idempotent rerun of the same window/load
    write(OVERWRITE_SPEC, DAY1_RELOAD_ROWS, db, "events")
    assert rows("events") == [
        (1, date(2026, 1, 1), datetime(2026, 1, 1, 10, 30, tzinfo=UTC), "one-updated"),
        (3, date(2026, 1, 2), datetime(2026, 1, 2, 10, 0, tzinfo=UTC), "three"),
        (4, date(2026, 1, 1), datetime(2026, 1, 1, 11, 30, tzinfo=UTC), "four"),
    ]

    merged = {row[0]: row[3] for row in rows("events_merge")}
    assert merged == {1: "one-merged", 2: "two", 3: "three", 5: "five"}


def test_spec_4_4_predicate_empty_load_clears_matches(tmp_path: Path) -> None:
    """SPEC 4.4: an explicit predicate with an empty load clears exactly the
    rows it matches; unrelated partitions stay untouched (real file read-back)."""
    import sqlite3

    from balt.writers.sqlite import write_sqlite

    db = str(tmp_path / "balt.db")
    # Seed both partition days through an unpartitioned append.
    write_sqlite(
        APPEND_SPEC,
        _RowsConnector(SEED_ROWS).extract("events", WIDE_WINDOW),
        path=db,
        table="events",
    )
    # Empty load + explicit predicate: day-01 rows cleared, day-02 survives.
    write_sqlite(
        OVERWRITE_SPEC,
        _RowsConnector([]).extract("events", WIDE_WINDOW),
        path=db,
        table="events",
        predicate="event_date = '2026-01-01'",
    )
    connection = sqlite3.connect(db)
    try:
        survivors = connection.execute('SELECT id FROM "events" ORDER BY id').fetchall()
    finally:
        connection.close()
    assert survivors == [(3,)]  # id 3 lives on day-02: unrelated, untouched
