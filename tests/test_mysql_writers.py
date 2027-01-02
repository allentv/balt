"""Unit tests for the MySQL writer: fake connections recording SQL and calls.

PyMySQL is monkeypatched at ``connect`` so no server is involved; the fake
connection records each statement's SQL and parameters plus commit/rollback/
close, and the assertions pin statement shape and call order — the house
pattern for the three server databases.
"""

import logging
import sys
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import pyarrow as pa
import pymysql
import pytest

from balt.contracts import ExtractResult, StreamSpec
from balt.writers.mysql import write_mysql

DSN = "mysql://user:secret@dbhost:3307/balt"

SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("event_date", pa.string()),
        pa.field("event_ts", pa.timestamp("us", tz="UTC")),
        pa.field("event_day", pa.date32()),
        pa.field("is_active", pa.bool_()),
        pa.field("score", pa.float64()),
        pa.field("amount", pa.decimal128(10, 2)),
        pa.field("payload", pa.string()),
    ]
)

KEYED_SCHEMA = pa.schema(
    [
        pa.field("slug", pa.string()),
        pa.field("hash", pa.binary()),
        pa.field("blob", pa.binary()),
        pa.field("payload", pa.string()),
    ]
)

ROWS: list[dict[str, Any]] = [
    {
        "id": 1,
        "event_date": "2026-01-01",
        "event_ts": datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
        "event_day": date(2026, 1, 1),
        "is_active": True,
        "score": 1.5,
        "amount": Decimal("10.25"),
        "payload": "a",
    },
    {
        "id": 2,
        "event_date": "2026-01-02",
        "event_ts": datetime(2026, 1, 1, 11, 30, tzinfo=UTC),
        "event_day": date(2026, 1, 2),
        "is_active": False,
        "score": 2.5,
        "amount": Decimal("20.75"),
        "payload": "b",
    },
]

KEYED_ROWS: list[dict[str, Any]] = [
    {"slug": "alpha", "hash": b"\x01\x02", "blob": b"\x03", "payload": "x"},
]

INSERT_PREFIX = (
    "INSERT INTO `events` (`id`, `event_date`, `event_ts`, `event_day`, "
    "`is_active`, `score`, `amount`, `payload`) VALUES "
)
INSERT_TUPLE = "(%s, %s, %s, %s, %s, %s, %s, %s)"


class _Boom(RuntimeError):
    """Injected statement failure."""


class _FakeCursor:
    def __init__(
        self,
        log: list[tuple[str, tuple[Any, ...]]],
        fail_on: str | None,
        unique_indexes: list[tuple[str, str]],
    ) -> None:
        self._log = log
        self._fail_on = fail_on
        self._unique_indexes = unique_indexes
        self._pending: list[tuple[str, str]] = []
        self.closed = False

    def execute(self, sql: str, params: tuple[Any, ...] | None = None) -> None:
        if self._fail_on is not None and sql.startswith(self._fail_on):
            raise _Boom(f"statement failed: {self._fail_on}")
        self._log.append((sql, params if params is not None else ()))
        if "information_schema.statistics" in sql:
            self._pending = list(self._unique_indexes)

    def fetchall(self) -> list[tuple[str, str]]:
        rows = self._pending
        self._pending = []
        return rows

    def close(self) -> None:
        self.closed = True


class _FakeConnection:
    def __init__(self, fail_on: str | None, unique_indexes: list[tuple[str, str]]) -> None:
        self.log: list[tuple[str, tuple[Any, ...]]] = []
        self.cursors: list[_FakeCursor] = []
        self.commits = 0
        self.rollbacks = 0
        self.closed = False
        self._fail_on = fail_on
        self._unique_indexes = unique_indexes

    def cursor(self) -> _FakeCursor:
        cursor = _FakeCursor(self.log, self._fail_on, self._unique_indexes)
        self.cursors.append(cursor)
        return cursor

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closed = True


def _install(
    monkeypatch: pytest.MonkeyPatch,
    *,
    fail_on: str | None = None,
    unique_indexes: list[tuple[str, str]] | None = None,
) -> tuple[_FakeConnection, list[dict[str, Any]]]:
    """Patch pymysql.connect with a fake; return it plus the connect-call log.

    ``unique_indexes`` scripts what ``information_schema.statistics`` returns
    for the merge pre-flight check (empty means "no unique index").
    """
    connection = _FakeConnection(fail_on, unique_indexes or [])
    calls: list[dict[str, Any]] = []

    def connect(**kwargs: Any) -> _FakeConnection:
        calls.append(kwargs)
        return connection

    monkeypatch.setattr(pymysql, "connect", connect)
    return connection, calls


def _spec(**kwargs: Any) -> StreamSpec:
    return StreamSpec(name="events", schema=SCHEMA, **kwargs)


def _result(rows: list[dict[str, Any]] | None = None, schema: pa.Schema = SCHEMA) -> ExtractResult:
    if not rows:
        return iter([])
    return iter([pa.RecordBatch.from_pylist(rows, schema=schema)])


# --- DDL --------------------------------------------------------------------


def test_create_table_ddl_from_declared_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(write_mode="append", primary_key=("event_date",))
    connection, _ = _install(monkeypatch)
    write_mysql(spec, _result(ROWS), dsn=DSN, table="events")
    ddl = connection.log[0][0]
    assert ddl.startswith("CREATE TABLE IF NOT EXISTS `events` (")
    for fragment in (
        "`id` BIGINT",
        "`event_date` TEXT",
        "`event_ts` DATETIME(6)",
        "`event_day` DATE",
        "`is_active` BOOLEAN",
        "`score` DOUBLE",
        "`amount` DECIMAL(10,2)",
        "`payload` TEXT",
    ):
        assert fragment in ddl
    # No PRIMARY KEY clause and no bounded key types without write_mode="merge".
    assert "PRIMARY KEY" not in ddl
    assert "VARCHAR(512)" not in ddl


def test_merge_ddl_bounds_string_and_binary_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = StreamSpec(
        name="keys", schema=KEYED_SCHEMA, write_mode="merge", primary_key=("slug", "hash")
    )
    connection, _ = _install(
        monkeypatch, unique_indexes=[("PRIMARY", "slug"), ("PRIMARY", "hash")]
    )
    write_mysql(spec, _result(KEYED_ROWS, schema=KEYED_SCHEMA), dsn=DSN, table="keys")
    ddl = connection.log[0][0]
    assert "`slug` VARCHAR(512)" in ddl
    assert "`hash` VARBINARY(800)" in ddl
    assert "`blob` BLOB" in ddl
    assert "PRIMARY KEY (`slug`, `hash`)" in ddl


# --- write modes ------------------------------------------------------------


def test_append_insert_sql_shape(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(write_mode="append")
    connection, _ = _install(monkeypatch)
    write_mysql(spec, _result(ROWS), dsn=DSN, table="events")
    assert len(connection.log) == 2
    sql, params = connection.log[1]
    assert sql == INSERT_PREFIX + ", ".join([INSERT_TUPLE] * len(ROWS))
    assert len(params) == len(ROWS) * len(SCHEMA.names)
    assert connection.commits == 1


def test_partitioned_overwrite_deletes_loaded_partitions_first(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    connection, _ = _install(monkeypatch)
    write_mysql(spec, _result(ROWS), dsn=DSN, table="events")
    delete_sql, delete_params = connection.log[1]
    insert_sql = connection.log[2][0]
    assert delete_sql == (
        "DELETE FROM `events` WHERE (`event_date` = %s OR `event_date` = %s)"
    )
    assert delete_params == ("2026-01-01", "2026-01-02")
    assert insert_sql.startswith("INSERT INTO `events`")
    assert connection.commits == 1


def test_unpartitioned_overwrite_replaces_whole_table(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(write_mode="overwrite_partition")
    connection, _ = _install(monkeypatch)
    write_mysql(spec, _result(ROWS), dsn=DSN, table="events")
    assert connection.log[1] == ("DELETE FROM `events`", ())
    assert connection.log[2][0].startswith("INSERT INTO `events`")


def test_unpartitioned_overwrite_empty_load_still_deletes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spec = _spec(write_mode="overwrite_partition")
    connection, _ = _install(monkeypatch)
    write_mysql(spec, _result(), dsn=DSN, table="events")
    assert connection.log[1] == ("DELETE FROM `events`", ())
    assert len(connection.log) == 2  # the empty load inserts nothing
    assert connection.commits == 1


def test_empty_load_with_predicate_deletes_only(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    connection, _ = _install(monkeypatch)
    write_mysql(
        spec, _result(), dsn=DSN, table="events", predicate="`event_date` = '2026-01-01'"
    )
    assert connection.log[1] == (
        "DELETE FROM `events` WHERE `event_date` = '2026-01-01'",
        (),
    )
    assert len(connection.log) == 2  # delete only: no INSERT for the empty load
    assert connection.commits == 1


def test_empty_partitioned_load_is_a_no_op(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    connection, _ = _install(monkeypatch)
    write_mysql(spec, _result(), dsn=DSN, table="events")
    assert len(connection.log) == 1  # only CREATE TABLE: no DELETE, no INSERT
    assert connection.log[0][0].startswith("CREATE TABLE IF NOT EXISTS")
    assert connection.commits == 1


def test_merge_uses_on_duplicate_key_update(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(write_mode="merge", primary_key=("id",))
    connection, _ = _install(monkeypatch, unique_indexes=[("PRIMARY", "id")])
    write_mysql(spec, _result(ROWS), dsn=DSN, table="events")
    ddl, check, insert = connection.log[0][0], connection.log[1][0], connection.log[2][0]
    assert "PRIMARY KEY (`id`)" in ddl
    assert "VARCHAR(512)" not in ddl  # int-only key: nothing to bound
    # the pre-flight reads full-column unique indexes before any row change
    assert "information_schema.statistics" in check
    assert "sub_part IS NULL" in check
    assert " AS balt_new_row ON DUPLICATE KEY UPDATE " in insert
    assert "`event_date` = balt_new_row.`event_date`" in insert
    assert "`payload` = balt_new_row.`payload`" in insert
    assert "`id` = balt_new_row.`id`" not in insert  # key columns are not updated
    assert connection.commits == 1


def test_merge_without_unique_index_refuses_before_any_row_change(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spec = _spec(write_mode="merge", primary_key=("id",))
    connection, _ = _install(monkeypatch)  # information_schema returns nothing
    with pytest.raises(ValueError, match="unique index"):
        write_mysql(spec, _result(ROWS), dsn=DSN, table="events")
    statements = [sql for sql, _ in connection.log]
    assert not any(
        sql.startswith(("INSERT", "DELETE")) for sql in statements
    ), statements  # only CREATE + the pre-flight SELECT ran
    assert connection.rollbacks == 1
    assert connection.commits == 0
    assert connection.cursors[0].closed


def test_merge_with_unique_index_on_wrong_columns_refuses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spec = _spec(write_mode="merge", primary_key=("id",))
    connection, _ = _install(monkeypatch, unique_indexes=[("idx_event_date", "event_date")])
    with pytest.raises(ValueError, match="primary key"):
        write_mysql(spec, _result(ROWS), dsn=DSN, table="events")
    assert connection.commits == 0


# --- transactions and errors ------------------------------------------------


def test_failure_after_delete_rolls_back_and_closes(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    connection, _ = _install(monkeypatch, fail_on="INSERT")
    with pytest.raises(_Boom):
        write_mysql(spec, _result(ROWS), dsn=DSN, table="events")
    assert connection.rollbacks == 1
    assert connection.commits == 0
    assert connection.closed
    assert connection.cursors[0].closed


def test_success_commits_and_closes(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(write_mode="append")
    connection, _ = _install(monkeypatch)
    write_mysql(spec, _result(ROWS), dsn=DSN, table="events")
    assert connection.commits == 1
    assert connection.rollbacks == 0
    assert connection.closed
    assert connection.cursors[0].closed


def test_missing_dsn_raises_before_connect(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(write_mode="append")
    _, calls = _install(monkeypatch)
    with pytest.raises(ValueError) as excinfo:
        write_mysql(spec, _result(ROWS), dsn="", table="events")
    assert "dsn" in str(excinfo.value)
    assert calls == []


def test_missing_driver_error_names_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(write_mode="append")
    monkeypatch.setitem(sys.modules, "pymysql", None)
    with pytest.raises(ImportError) as excinfo:
        write_mysql(spec, _result(ROWS), dsn=DSN, table="events")
    assert "balt-etl[mysql]" in str(excinfo.value)


# --- values and arguments ---------------------------------------------------


def test_extra_data_column_never_reaches_insert(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(write_mode="append")
    extended = SCHEMA.append(pa.field("region", pa.string()))
    rows = [{**row, "region": "eu"} for row in ROWS]
    connection, _ = _install(monkeypatch)
    write_mysql(
        spec,
        iter([pa.RecordBatch.from_pylist(rows, schema=extended)]),
        dsn=DSN,
        table="events",
    )
    insert_sql, params = connection.log[1]
    assert "region" not in insert_sql
    assert len(params) == len(ROWS) * len(SCHEMA.names)


def test_aware_datetimes_bound_utc_naive(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_ts",))
    shifted = datetime(2026, 1, 1, 12, 30, tzinfo=timezone(timedelta(hours=2)))
    rows = [{**row, "event_ts": shifted} for row in ROWS]
    connection, _ = _install(monkeypatch)
    write_mysql(spec, _result(rows), dsn=DSN, table="events")
    delete_sql, delete_params = connection.log[1]
    assert delete_sql == "DELETE FROM `events` WHERE `event_ts` = %s"
    assert delete_params == (datetime(2026, 1, 1, 10, 30),)
    assert delete_params[0].tzinfo is None
    insert_params = connection.log[2][1]
    bound = [value for value in insert_params if isinstance(value, datetime)]
    assert bound == [datetime(2026, 1, 1, 10, 30)] * len(ROWS)
    assert all(value.tzinfo is None for value in bound)


def test_dsn_parsing_defaults_and_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(write_mode="append")
    _, calls = _install(monkeypatch)
    write_mysql(spec, _result(ROWS), dsn="mysql://user:secret@dbhost/balt", table="events")
    kwargs = calls[0]
    assert kwargs["host"] == "dbhost"
    assert kwargs["port"] == 3306  # default when the DSN omits it
    assert kwargs["user"] == "user"
    assert kwargs["password"] == "secret"
    assert kwargs["database"] == "balt"
    assert kwargs["autocommit"] is False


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


def _two_batches() -> ExtractResult:
    """ROWS split across two batches, so per-batch counting is observable."""
    return iter(
        [
            pa.RecordBatch.from_pylist(ROWS[:1], schema=SCHEMA),
            pa.RecordBatch.from_pylist(ROWS[1:], schema=SCHEMA),
        ]
    )


def test_completed_load_logs_one_info_record(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _install(monkeypatch)
    with caplog.at_level(logging.INFO, logger="balt"):
        write_mysql(_spec(write_mode="append"), _two_batches(), dsn=DSN, table="events")
    message = _load_message(caplog)
    assert "relation=events mode=append rows=2 batches=2 seconds=" in message


def test_materialized_load_logs_info_record(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _install(monkeypatch)
    with caplog.at_level(logging.INFO, logger="balt"):
        write_mysql(_spec(), _two_batches(), dsn=DSN, table="events")
    message = _load_message(caplog)
    assert "relation=events mode=overwrite_partition rows=2 batches=2 seconds=" in message


def test_empty_load_logs_zero_rows(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _install(monkeypatch)
    empty = iter([pa.RecordBatch.from_pylist([], schema=SCHEMA)])
    with caplog.at_level(logging.INFO, logger="balt"):
        write_mysql(_spec(write_mode="append"), empty, dsn=DSN, table="events")
    message = _load_message(caplog)
    assert "relation=events mode=append rows=0 batches=1 seconds=" in message


def test_batch_progress_is_debug_only(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _install(monkeypatch)
    with caplog.at_level(logging.DEBUG, logger="balt"):
        write_mysql(_spec(write_mode="append"), _two_batches(), dsn=DSN, table="events")
    records = [record for record in caplog.records if record.name.startswith("balt")]
    debug = [record for record in records if record.levelno == logging.DEBUG]
    assert len([record for record in records if record.levelno == logging.INFO]) == 1
    assert len(debug) == 2
    assert all("load progress relation=events batch=" in record.getMessage() for record in debug)
