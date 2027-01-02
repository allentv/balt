"""End-to-end tests for the SQLite writer against real SQLite databases (tmp_path)."""

import logging
import sqlite3
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from balt import ExtractResult, StreamSpec
from balt.contracts import WriteMode
from balt.writers import sqlite as sqlite_writer
from balt.writers.sqlite import write_sqlite

SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("name", pa.string()),
        pa.field("score", pa.float64()),
        pa.field("active", pa.bool_()),
        pa.field("amount", pa.decimal128(9, 2)),
        pa.field("event_date", pa.date32()),
        pa.field("ts", pa.timestamp("us", tz="UTC")),
        pa.field("payload", pa.binary()),
    ]
)

# Declared Arrow → SQLite type map (design.md decision 3).
DECLARED_TYPES = {
    "id": "INTEGER",
    "name": "TEXT",
    "score": "REAL",
    "active": "INTEGER",
    "amount": "TEXT",
    "event_date": "TEXT",
    "ts": "TEXT",
    "payload": "BLOB",
}


def _spec(
    *,
    write_mode: WriteMode = "overwrite_partition",
    partition_by: tuple[str, ...] = ("event_date",),
    primary_key: tuple[str, ...] = (),
) -> StreamSpec:
    return StreamSpec(
        name="events",
        schema=SCHEMA,
        write_mode=write_mode,
        primary_key=primary_key,
        partition_by=partition_by,
    )


def _row(row_id: int, day: date, *, name: str = "alice") -> dict[str, object]:
    return {
        "id": row_id,
        "name": name,
        "score": 3.5,
        "active": True,
        "amount": Decimal("12.50"),
        "event_date": day,
        "ts": datetime(2026, 1, 1, 12, 30, tzinfo=UTC),
        "payload": b"\x00\x01",
    }


def _batch(rows: list[dict[str, object]]) -> pa.RecordBatch:
    return pa.RecordBatch.from_pylist(rows, schema=SCHEMA)


def _result(*batches: pa.RecordBatch) -> ExtractResult:
    return iter(batches)


def _fetch(path: str, sql: str) -> list[tuple[Any, ...]]:
    connection = sqlite3.connect(path)
    try:
        return connection.execute(sql).fetchall()
    finally:
        connection.close()


def _table_info(path: str, table: str) -> list[tuple[Any, ...]]:
    return _fetch(path, f"PRAGMA table_info({table})")


def _declared_columns(path: str, table: str) -> dict[str, str]:
    return {row[1]: row[2] for row in _table_info(path, table)}


# --- Table creation from the declared schema --------------------------------


def test_fresh_table_has_declared_schema(tmp_path: Path) -> None:
    path = str(tmp_path / "events.db")
    write_sqlite(
        _spec(write_mode="append", partition_by=()),
        _result(_batch([_row(1, date(2026, 1, 1))])),
        path=path,
        table="events",
    )
    assert _declared_columns(path, "events") == DECLARED_TYPES
    # append tables stay permissive: the PRIMARY KEY clause appears iff merge.
    assert all(row[5] == 0 for row in _table_info(path, "events"))


def test_spec_5_7_empty_load_still_creates_the_declared_table(tmp_path: Path) -> None:
    path = str(tmp_path / "events.db")
    write_sqlite(
        _spec(write_mode="append", partition_by=()),
        _result(_batch([])),
        path=path,
        table="events",
    )
    assert _declared_columns(path, "events") == DECLARED_TYPES
    assert _fetch(path, "SELECT count(*) FROM events") == [(0,)]


# --- Append -----------------------------------------------------------------


def test_spec_5_1_append_round_trips_values(tmp_path: Path) -> None:
    path = str(tmp_path / "events.db")
    spec = _spec(write_mode="append", partition_by=())
    write_sqlite(
        spec,
        _result(_batch([_row(1, date(2026, 1, 1)), _row(2, date(2026, 1, 2), name="bob")])),
        path=path,
        table="events",
    )
    write_sqlite(
        spec,
        _result(_batch([_row(3, date(2026, 1, 3), name="carol")])),
        path=path,
        table="events",
    )
    rows = _fetch(
        path,
        "SELECT id, name, score, active, amount, event_date, ts, payload FROM events ORDER BY id",
    )
    assert rows == [
        (1, "alice", 3.5, 1, "12.50", "2026-01-01", "2026-01-01T12:30:00+00:00", b"\x00\x01"),
        (2, "bob", 3.5, 1, "12.50", "2026-01-02", "2026-01-01T12:30:00+00:00", b"\x00\x01"),
        (3, "carol", 3.5, 1, "12.50", "2026-01-03", "2026-01-01T12:30:00+00:00", b"\x00\x01"),
    ]


# --- overwrite_partition ----------------------------------------------------


def test_spec_5_6_partitioned_overwrite_deletes_only_loaded_partition(tmp_path: Path) -> None:
    path = str(tmp_path / "events.db")
    seed = _batch(
        [_row(1, date(2026, 1, 1), name="old-1"), _row(2, date(2026, 1, 2), name="old-2")]
    )
    write_sqlite(_spec(write_mode="append"), _result(seed), path=path, table="events")
    write_sqlite(
        _spec(write_mode="overwrite_partition"),
        _result(_batch([_row(10, date(2026, 1, 1), name="new-1")])),
        path=path,
        table="events",
    )
    rows = _fetch(path, "SELECT id, name, event_date FROM events ORDER BY id")
    assert rows == [(2, "old-2", "2026-01-02"), (10, "new-1", "2026-01-01")]


def test_unpartitioned_overwrite_replaces_whole_table(tmp_path: Path) -> None:
    path = str(tmp_path / "events.db")
    spec = _spec(write_mode="overwrite_partition", partition_by=())
    write_sqlite(
        spec,
        _result(_batch([_row(1, date(2026, 1, 1)), _row(2, date(2026, 1, 2))])),
        path=path,
        table="events",
    )
    write_sqlite(spec, _result(_batch([_row(3, date(2026, 1, 3))])), path=path, table="events")
    assert _fetch(path, "SELECT id FROM events ORDER BY id") == [(3,)]


def test_spec_4_4_predicate_empty_load_clears_matches(tmp_path: Path) -> None:
    # SPEC 4.4: an explicit predicate with an empty load clears exactly the
    # rows it matches; unrelated rows are untouched.
    path = str(tmp_path / "events.db")
    write_sqlite(
        _spec(write_mode="append"),
        _result(_batch([_row(1, date(2026, 1, 1)), _row(2, date(2026, 1, 2))])),
        path=path,
        table="events",
    )
    write_sqlite(
        _spec(write_mode="overwrite_partition"),
        _result(_batch([])),
        path=path,
        table="events",
        predicate="event_date = '2026-01-01'",
    )
    assert _fetch(path, "SELECT id, event_date FROM events ORDER BY id") == [(2, "2026-01-02")]


def test_empty_partitioned_load_is_a_noop(tmp_path: Path) -> None:
    path = str(tmp_path / "events.db")
    write_sqlite(
        _spec(write_mode="append"),
        _result(_batch([_row(1, date(2026, 1, 1)), _row(2, date(2026, 1, 2))])),
        path=path,
        table="events",
    )
    write_sqlite(
        _spec(write_mode="overwrite_partition"),
        _result(_batch([])),
        path=path,
        table="events",
    )
    assert _fetch(path, "SELECT id FROM events ORDER BY id") == [(1,), (2,)]


# --- Merge ------------------------------------------------------------------


def test_merge_upserts_on_primary_key(tmp_path: Path) -> None:
    path = str(tmp_path / "events.db")
    spec = _spec(write_mode="merge", partition_by=(), primary_key=("id",))
    write_sqlite(
        spec,
        _result(_batch([_row(1, date(2026, 1, 1), name="old"), _row(2, date(2026, 1, 2))])),
        path=path,
        table="events",
    )
    write_sqlite(
        spec,
        _result(_batch([_row(1, date(2026, 1, 3), name="updated"), _row(3, date(2026, 1, 4))])),
        path=path,
        table="events",
    )
    assert _fetch(path, "SELECT id, name FROM events ORDER BY id") == [
        (1, "updated"),
        (2, "alice"),
        (3, "alice"),
    ]
    assert _fetch(path, "SELECT count(*) FROM events WHERE id = 1") == [(1,)]
    # PRIMARY KEY iff merge: the merged table carries it, on `id` only.
    assert [row[5] for row in _table_info(path, "events")] == [1, 0, 0, 0, 0, 0, 0, 0]


def test_merge_with_string_primary_key(tmp_path: Path) -> None:
    path = str(tmp_path / "kv.db")
    kv_schema = pa.schema([pa.field("key", pa.string()), pa.field("value", pa.string())])
    spec = StreamSpec(name="kv", schema=kv_schema, write_mode="merge", primary_key=("key",))
    first = pa.RecordBatch.from_pylist(
        [{"key": "a", "value": "one"}, {"key": "b", "value": "two"}], schema=kv_schema
    )
    second = pa.RecordBatch.from_pylist([{"key": "a", "value": "updated"}], schema=kv_schema)
    write_sqlite(spec, _result(first), path=path, table="kv")
    write_sqlite(spec, _result(second), path=path, table="kv")
    assert _fetch(path, "SELECT key, value FROM kv ORDER BY key") == [
        ("a", "updated"),
        ("b", "two"),
    ]
    # A string key stays TEXT (SQLite has no PK length bound) and carries the PK.
    assert {row[1]: (row[2], row[5]) for row in _table_info(path, "kv")} == {
        "key": ("TEXT", 1),
        "value": ("TEXT", 0),
    }


# --- Atomicity --------------------------------------------------------------


def test_spec_5_8_mid_load_failure_rolls_back_the_delete(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = str(tmp_path / "events.db")
    seed = _batch(
        [_row(1, date(2026, 1, 1), name="old-1"), _row(2, date(2026, 1, 2), name="old-2")]
    )
    write_sqlite(_spec(write_mode="append"), _result(seed), path=path, table="events")

    def boom(*args: object, **kwargs: object) -> None:
        raise RuntimeError("insert failed")

    monkeypatch.setattr(sqlite_writer, "_write_rows", boom)
    with pytest.raises(RuntimeError, match="insert failed"):
        write_sqlite(
            _spec(write_mode="overwrite_partition"),
            _result(_batch([_row(10, date(2026, 1, 1), name="new-1")])),
            path=path,
            table="events",
        )
    # The partition DELETE ran before the failure; the rollback restored it.
    assert _fetch(path, "SELECT id, name, event_date FROM events ORDER BY id") == [
        (1, "old-1", "2026-01-01"),
        (2, "old-2", "2026-01-02"),
    ]


# --- Data never drives the schema -------------------------------------------


def test_data_extra_column_never_reaches_the_table(tmp_path: Path) -> None:
    path = str(tmp_path / "events.db")
    extra_schema = SCHEMA.append(pa.field("extra", pa.string()))
    batch = pa.RecordBatch.from_pylist(
        [{**_row(1, date(2026, 1, 1)), "extra": "boom"}], schema=extra_schema
    )
    # Streaming append: declared columns are written, the data-extra column
    # is never bound.
    write_sqlite(
        _spec(write_mode="append", partition_by=()), _result(batch), path=path, table="events"
    )
    assert [row[1] for row in _table_info(path, "events")] == list(DECLARED_TYPES)
    assert _fetch(path, "SELECT id FROM events") == [(1,)]

    # The materialized path rejects the mismatched batch outright — before
    # any delete or insert runs.
    with pytest.raises(ValueError, match="does not match spec.schema"):
        write_sqlite(
            _spec(write_mode="overwrite_partition"),
            _result(batch),
            path=path,
            table="events",
        )
    assert [row[1] for row in _table_info(path, "events")] == list(DECLARED_TYPES)
    assert _fetch(path, "SELECT count(*) FROM events") == [(1,)]


# --- Argument and identifier validation -------------------------------------


def test_missing_arguments_name_the_argument(tmp_path: Path) -> None:
    path = str(tmp_path / "events.db")
    with pytest.raises((TypeError, ValueError), match="path"):
        write_sqlite(_spec(), _result())  # pyrefly: ignore[missing-argument]
    with pytest.raises((TypeError, ValueError), match="table"):
        write_sqlite(_spec(), _result(), path=path)  # pyrefly: ignore[missing-argument]


def test_invalid_table_identifier_is_rejected(tmp_path: Path) -> None:
    path = str(tmp_path / "events.db")
    for bad in ("1events", "bad-name", "a.b.c.d", "events; DROP TABLE events"):
        with pytest.raises(ValueError, match="table"):
            write_sqlite(_spec(), _result(_batch([])), path=path, table=bad)


# --- Load lifecycle logging (add-stdlib-logging 2.2) -------------------------


def _load_message(caplog: pytest.LogCaptureFixture) -> str:
    """Assert the load emitted exactly one balt.* INFO record; return its message."""
    records = [record for record in caplog.records if record.name.startswith("balt")]
    assert len(records) == 1, [record.getMessage() for record in records]
    record = records[0]
    assert record.levelno == logging.INFO
    assert record.name.startswith("balt.")
    message = record.getMessage()
    seconds = message.partition("seconds=")[2]
    assert seconds and float(seconds) >= 0, message
    return message


def test_completed_load_logs_one_info_record(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    path = str(tmp_path / "events.db")
    batches = _result(
        _batch([_row(1, date(2026, 1, 1))]),
        _batch([_row(2, date(2026, 1, 2), name="bob")]),
    )
    with caplog.at_level(logging.INFO, logger="balt"):
        write_sqlite(_spec(write_mode="append", partition_by=()), batches, path=path, table="events")
    message = _load_message(caplog)
    assert "relation=events mode=append rows=2 batches=2 seconds=" in message


def test_materialized_load_logs_info_record(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    path = str(tmp_path / "events.db")
    batches = _result(
        _batch([_row(1, date(2026, 1, 1))]),
        _batch([_row(2, date(2026, 1, 2), name="bob")]),
    )
    with caplog.at_level(logging.INFO, logger="balt"):
        write_sqlite(_spec(), batches, path=path, table="events")
    message = _load_message(caplog)
    assert "relation=events mode=overwrite_partition rows=2 batches=2 seconds=" in message


def test_empty_load_logs_zero_rows(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    path = str(tmp_path / "events.db")
    with caplog.at_level(logging.INFO, logger="balt"):
        write_sqlite(
            _spec(write_mode="append", partition_by=()), _result(_batch([])), path=path, table="events"
        )
    message = _load_message(caplog)
    assert "relation=events mode=append rows=0 batches=1 seconds=" in message


def test_batch_progress_is_debug_only(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    path = str(tmp_path / "events.db")
    batches = _result(
        _batch([_row(1, date(2026, 1, 1))]),
        _batch([_row(2, date(2026, 1, 2), name="bob")]),
    )
    with caplog.at_level(logging.DEBUG, logger="balt"):
        write_sqlite(_spec(write_mode="append", partition_by=()), batches, path=path, table="events")
    records = [record for record in caplog.records if record.name.startswith("balt")]
    debug = [record for record in records if record.levelno == logging.DEBUG]
    assert len([record for record in records if record.levelno == logging.INFO]) == 1
    assert len(debug) == 2
    assert all("load progress relation=events batch=" in record.getMessage() for record in debug)
