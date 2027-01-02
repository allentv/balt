"""End-to-end tests for the DuckDB writer against real DuckDB databases (tmp_path)."""

import logging
import sys
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pytest

from balt import ExtractResult, StreamSpec
from balt.contracts import WriteMode
from balt.writers import duckdb as duckdb_writer
from balt.writers.duckdb import write_duckdb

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

# Declared Arrow → DuckDB type map (design.md decision 3).
DECLARED_TYPES = {
    "id": "BIGINT",
    "name": "VARCHAR",
    "score": "DOUBLE",
    "active": "BOOLEAN",
    "amount": "DECIMAL(9,2)",
    "event_date": "DATE",
    "ts": "TIMESTAMP WITH TIME ZONE",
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
    connection = duckdb.connect(path, read_only=True)
    try:
        return connection.execute(sql).fetchall()
    finally:
        connection.close()


def _declared_columns(path: str, table: str) -> dict[str, str]:
    return {row[0]: row[1] for row in _fetch(path, f"DESCRIBE SELECT * FROM {table}")}


def _constraints(path: str, table: str) -> list[str]:
    rows = _fetch(
        path,
        "SELECT constraint_type FROM information_schema.table_constraints "
        f"WHERE table_name = '{table}'",
    )
    return [row[0] for row in rows]


# --- Table creation from the declared schema --------------------------------


def test_fresh_table_has_declared_schema(tmp_path: Path) -> None:
    path = str(tmp_path / "events.duckdb")
    write_duckdb(
        _spec(write_mode="append", partition_by=()),
        _result(_batch([_row(1, date(2026, 1, 1))])),
        path=path,
        table="events",
    )
    assert _declared_columns(path, "events") == DECLARED_TYPES
    # append tables stay permissive: the PRIMARY KEY clause appears iff merge.
    assert _constraints(path, "events") == []


def test_empty_load_still_creates_the_declared_table(tmp_path: Path) -> None:
    path = str(tmp_path / "events.duckdb")
    write_duckdb(
        _spec(write_mode="append", partition_by=()),
        _result(_batch([])),
        path=path,
        table="events",
    )
    assert _declared_columns(path, "events") == DECLARED_TYPES
    assert _fetch(path, "SELECT count(*) FROM events") == [(0,)]


# --- Append -----------------------------------------------------------------


def _expected(row_id: int, name: str, day: date) -> tuple[Any, ...]:
    ts = datetime(2026, 1, 1, 12, 30, tzinfo=UTC)
    return (row_id, name, 3.5, True, Decimal("12.50"), day, ts, b"\x00\x01")


def test_append_round_trips_values(tmp_path: Path) -> None:
    path = str(tmp_path / "events.duckdb")
    spec = _spec(write_mode="append", partition_by=())
    write_duckdb(
        spec,
        _result(_batch([_row(1, date(2026, 1, 1)), _row(2, date(2026, 1, 2), name="bob")])),
        path=path,
        table="events",
    )
    write_duckdb(
        spec,
        _result(_batch([_row(3, date(2026, 1, 3), name="carol")])),
        path=path,
        table="events",
    )
    rows = _fetch(
        path,
        "SELECT id, name, score, active, amount, event_date, ts, payload FROM events ORDER BY id",
    )
    # TIMESTAMPTZ round-trips as an instant; normalize to UTC before comparing.
    normalized = [
        (r[0], r[1], r[2], r[3], r[4], r[5], r[6].astimezone(UTC), r[7])
        for r in rows
    ]
    assert normalized == [
        _expected(1, "alice", date(2026, 1, 1)),
        _expected(2, "bob", date(2026, 1, 2)),
        _expected(3, "carol", date(2026, 1, 3)),
    ]


# --- overwrite_partition ----------------------------------------------------


def test_partitioned_overwrite_deletes_only_loaded_partition(tmp_path: Path) -> None:
    path = str(tmp_path / "events.duckdb")
    seed = _batch(
        [_row(1, date(2026, 1, 1), name="old-1"), _row(2, date(2026, 1, 2), name="old-2")]
    )
    write_duckdb(_spec(write_mode="append"), _result(seed), path=path, table="events")
    write_duckdb(
        _spec(write_mode="overwrite_partition"),
        _result(_batch([_row(10, date(2026, 1, 1), name="new-1")])),
        path=path,
        table="events",
    )
    rows = _fetch(path, "SELECT id, name, event_date FROM events ORDER BY id")
    assert rows == [(2, "old-2", date(2026, 1, 2)), (10, "new-1", date(2026, 1, 1))]


def test_unpartitioned_overwrite_replaces_whole_table(tmp_path: Path) -> None:
    path = str(tmp_path / "events.duckdb")
    spec = _spec(write_mode="overwrite_partition", partition_by=())
    write_duckdb(
        spec,
        _result(_batch([_row(1, date(2026, 1, 1)), _row(2, date(2026, 1, 2))])),
        path=path,
        table="events",
    )
    write_duckdb(spec, _result(_batch([_row(3, date(2026, 1, 3))])), path=path, table="events")
    assert _fetch(path, "SELECT id FROM events ORDER BY id") == [(3,)]


def test_spec_4_4_predicate_empty_load_clears_matches(tmp_path: Path) -> None:
    # SPEC 4.4: an explicit predicate with an empty load clears exactly the
    # rows it matches; unrelated rows are untouched.
    path = str(tmp_path / "events.duckdb")
    write_duckdb(
        _spec(write_mode="append"),
        _result(_batch([_row(1, date(2026, 1, 1)), _row(2, date(2026, 1, 2))])),
        path=path,
        table="events",
    )
    write_duckdb(
        _spec(write_mode="overwrite_partition"),
        _result(_batch([])),
        path=path,
        table="events",
        predicate="event_date = '2026-01-01'",
    )
    assert _fetch(path, "SELECT id, event_date FROM events ORDER BY id") == [
        (2, date(2026, 1, 2))
    ]


def test_empty_partitioned_load_is_a_noop(tmp_path: Path) -> None:
    path = str(tmp_path / "events.duckdb")
    write_duckdb(
        _spec(write_mode="append"),
        _result(_batch([_row(1, date(2026, 1, 1)), _row(2, date(2026, 1, 2))])),
        path=path,
        table="events",
    )
    write_duckdb(
        _spec(write_mode="overwrite_partition"),
        _result(_batch([])),
        path=path,
        table="events",
    )
    assert _fetch(path, "SELECT id FROM events ORDER BY id") == [(1,), (2,)]


# --- Merge ------------------------------------------------------------------


def test_merge_upserts_on_primary_key(tmp_path: Path) -> None:
    path = str(tmp_path / "events.duckdb")
    spec = _spec(write_mode="merge", partition_by=(), primary_key=("id",))
    write_duckdb(
        spec,
        _result(_batch([_row(1, date(2026, 1, 1), name="old"), _row(2, date(2026, 1, 2))])),
        path=path,
        table="events",
    )
    write_duckdb(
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
    assert "PRIMARY KEY" in _constraints(path, "events")


def test_merge_with_string_primary_key(tmp_path: Path) -> None:
    path = str(tmp_path / "kv.duckdb")
    kv_schema = pa.schema([pa.field("key", pa.string()), pa.field("value", pa.string())])
    spec = StreamSpec(name="kv", schema=kv_schema, write_mode="merge", primary_key=("key",))
    first = pa.RecordBatch.from_pylist(
        [{"key": "a", "value": "one"}, {"key": "b", "value": "two"}], schema=kv_schema
    )
    second = pa.RecordBatch.from_pylist([{"key": "a", "value": "updated"}], schema=kv_schema)
    write_duckdb(spec, _result(first), path=path, table="kv")
    write_duckdb(spec, _result(second), path=path, table="kv")
    assert _fetch(path, "SELECT key, value FROM kv ORDER BY key") == [
        ("a", "updated"),
        ("b", "two"),
    ]
    # A string key stays VARCHAR (no PK length bound in DuckDB) and carries the PK.
    assert _declared_columns(path, "kv") == {"key": "VARCHAR", "value": "VARCHAR"}
    assert "PRIMARY KEY" in _constraints(path, "kv")


# --- Atomicity --------------------------------------------------------------


def test_mid_load_failure_rolls_back_the_delete(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = str(tmp_path / "events.duckdb")
    seed = _batch(
        [_row(1, date(2026, 1, 1), name="old-1"), _row(2, date(2026, 1, 2), name="old-2")]
    )
    write_duckdb(_spec(write_mode="append"), _result(seed), path=path, table="events")

    def boom(*args: object, **kwargs: object) -> None:
        raise RuntimeError("insert failed")

    monkeypatch.setattr(duckdb_writer, "_write_rows", boom)
    with pytest.raises(RuntimeError, match="insert failed"):
        write_duckdb(
            _spec(write_mode="overwrite_partition"),
            _result(_batch([_row(10, date(2026, 1, 1), name="new-1")])),
            path=path,
            table="events",
        )
    # The partition DELETE ran before the failure; the rollback restored it.
    assert _fetch(path, "SELECT id, name, event_date FROM events ORDER BY id") == [
        (1, "old-1", date(2026, 1, 1)),
        (2, "old-2", date(2026, 1, 2)),
    ]


# --- Data never drives the schema -------------------------------------------


def test_data_extra_column_never_reaches_the_table(tmp_path: Path) -> None:
    path = str(tmp_path / "events.duckdb")
    extra_schema = SCHEMA.append(pa.field("extra", pa.string()))
    batch = pa.RecordBatch.from_pylist(
        [{**_row(1, date(2026, 1, 1)), "extra": "boom"}], schema=extra_schema
    )
    # Streaming append: declared columns are written, the data-extra column
    # is never bound.
    write_duckdb(
        _spec(write_mode="append", partition_by=()), _result(batch), path=path, table="events"
    )
    assert list(_declared_columns(path, "events")) == list(DECLARED_TYPES)
    assert _fetch(path, "SELECT id FROM events") == [(1,)]

    # The materialized path rejects the mismatched batch outright — before
    # any delete or insert runs.
    with pytest.raises(ValueError, match="does not match spec.schema"):
        write_duckdb(
            _spec(write_mode="overwrite_partition"),
            _result(batch),
            path=path,
            table="events",
        )
    assert list(_declared_columns(path, "events")) == list(DECLARED_TYPES)
    assert _fetch(path, "SELECT count(*) FROM events") == [(1,)]


# --- Argument and identifier validation -------------------------------------


def test_missing_arguments_name_the_argument(tmp_path: Path) -> None:
    path = str(tmp_path / "events.duckdb")
    with pytest.raises((TypeError, ValueError), match="path"):
        write_duckdb(_spec(), _result())  # pyrefly: ignore[missing-argument]
    with pytest.raises((TypeError, ValueError), match="table"):
        write_duckdb(_spec(), _result(), path=path)  # pyrefly: ignore[missing-argument]


def test_invalid_table_identifier_is_rejected(tmp_path: Path) -> None:
    path = str(tmp_path / "events.duckdb")
    for bad in ("1events", "bad-name", "a.b.c.d", "events; DROP TABLE events"):
        with pytest.raises(ValueError, match="table"):
            write_duckdb(_spec(), _result(_batch([])), path=path, table=bad)


def test_missing_extra_import_error_names_the_install_target(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A sys.modules entry of None makes `import duckdb` fail exactly like a
    # missing extra would, without uninstalling anything.
    monkeypatch.setitem(sys.modules, "duckdb", None)
    with pytest.raises(ImportError, match=r"balt-etl\[duckdb\]"):
        write_duckdb(
            _spec(),
            _result(),
            path=str(tmp_path / "events.duckdb"),
            table="events",
        )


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
    path = str(tmp_path / "events.duckdb")
    batches = _result(
        _batch([_row(1, date(2026, 1, 1))]),
        _batch([_row(2, date(2026, 1, 2), name="bob")]),
    )
    with caplog.at_level(logging.INFO, logger="balt"):
        write_duckdb(_spec(write_mode="append", partition_by=()), batches, path=path, table="events")
    message = _load_message(caplog)
    assert "relation=events mode=append rows=2 batches=2 seconds=" in message


def test_materialized_load_logs_info_record(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    path = str(tmp_path / "events.duckdb")
    batches = _result(
        _batch([_row(1, date(2026, 1, 1))]),
        _batch([_row(2, date(2026, 1, 2), name="bob")]),
    )
    with caplog.at_level(logging.INFO, logger="balt"):
        write_duckdb(_spec(), batches, path=path, table="events")
    message = _load_message(caplog)
    assert "relation=events mode=overwrite_partition rows=2 batches=2 seconds=" in message


def test_empty_load_logs_zero_rows(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    path = str(tmp_path / "events.duckdb")
    with caplog.at_level(logging.INFO, logger="balt"):
        write_duckdb(
            _spec(write_mode="append", partition_by=()), _result(_batch([])), path=path, table="events"
        )
    message = _load_message(caplog)
    assert "relation=events mode=append rows=0 batches=1 seconds=" in message


def test_batch_progress_is_debug_only(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    path = str(tmp_path / "events.duckdb")
    batches = _result(
        _batch([_row(1, date(2026, 1, 1))]),
        _batch([_row(2, date(2026, 1, 2), name="bob")]),
    )
    with caplog.at_level(logging.DEBUG, logger="balt"):
        write_duckdb(_spec(write_mode="append", partition_by=()), batches, path=path, table="events")
    records = [record for record in caplog.records if record.name.startswith("balt")]
    debug = [record for record in records if record.levelno == logging.DEBUG]
    assert len([record for record in records if record.levelno == logging.INFO]) == 1
    assert len(debug) == 2
    assert all("load progress relation=events batch=" in record.getMessage() for record in debug)
