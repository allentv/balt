"""Unit tests for the SQL Server writer: fake connections recording SQL and calls.

python-tds is monkeypatched at ``connect`` so no server is involved; the fake
connection records each statement's SQL and parameters plus commit/rollback/
close, and the assertions pin statement shape and call order — the house
pattern for the three server databases.
"""

import sys
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any

import pyarrow as pa
import pytds
import pytest

from balt.contracts import ExtractResult, StreamSpec
from balt.writers.sqlserver import write_sqlserver

UTC = timezone.utc

DSN = "sqlserver://sa:secret@dbhost/balt"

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
    "INSERT INTO [events] ([id], [event_date], [event_ts], [event_day], "
    "[is_active], [score], [amount], [payload]) VALUES "
)
INSERT_TUPLE = "(%s, %s, %s, %s, %s, %s, %s, %s)"


class _Boom(RuntimeError):
    """Injected statement failure."""


class _FakeCursor:
    def __init__(self, log: list[tuple[str, tuple[Any, ...]]], fail_on: str | None) -> None:
        self._log = log
        self._fail_on = fail_on
        self.closed = False

    def execute(self, sql: str, params: tuple[Any, ...] | None = None) -> None:
        if self._fail_on is not None and sql.startswith(self._fail_on):
            raise _Boom(f"statement failed: {self._fail_on}")
        self._log.append((sql, params if params is not None else ()))

    def close(self) -> None:
        self.closed = True


class _FakeConnection:
    def __init__(self, fail_on: str | None) -> None:
        self.log: list[tuple[str, tuple[Any, ...]]] = []
        self.cursors: list[_FakeCursor] = []
        self.commits = 0
        self.rollbacks = 0
        self.closed = False
        self._fail_on = fail_on

    def cursor(self) -> _FakeCursor:
        cursor = _FakeCursor(self.log, self._fail_on)
        self.cursors.append(cursor)
        return cursor

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closed = True


def _install(
    monkeypatch: pytest.MonkeyPatch, *, fail_on: str | None = None
) -> tuple[_FakeConnection, list[dict[str, Any]]]:
    """Patch pytds.connect with a fake; return it plus the connect-call log."""
    connection = _FakeConnection(fail_on)
    calls: list[dict[str, Any]] = []

    def connect(**kwargs: Any) -> _FakeConnection:
        calls.append(kwargs)
        return connection

    monkeypatch.setattr(pytds, "connect", connect)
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
    write_sqlserver(spec, _result(ROWS), dsn=DSN, table="events")
    ddl = connection.log[0][0]
    # T-SQL has no CREATE TABLE IF NOT EXISTS: an OBJECT_ID guard stands in.
    assert ddl.startswith("IF OBJECT_ID(N'events', 'U') IS NULL CREATE TABLE [events] (")
    for fragment in (
        "[id] BIGINT",
        "[event_date] NVARCHAR(MAX)",
        "[event_ts] DATETIMEOFFSET(6)",
        "[event_day] DATE",
        "[is_active] BIT",
        "[score] FLOAT(53)",
        "[amount] DECIMAL(10,2)",
        "[payload] NVARCHAR(MAX)",
    ):
        assert fragment in ddl
    # No PRIMARY KEY clause and no bounded key types without write_mode="merge".
    assert "PRIMARY KEY" not in ddl
    assert "NVARCHAR(400)" not in ddl


def test_merge_ddl_bounds_string_and_binary_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = StreamSpec(
        name="keys", schema=KEYED_SCHEMA, write_mode="merge", primary_key=("slug", "hash")
    )
    connection, _ = _install(monkeypatch)
    write_sqlserver(spec, _result(KEYED_ROWS, schema=KEYED_SCHEMA), dsn=DSN, table="keys")
    ddl = connection.log[0][0]
    assert "[slug] NVARCHAR(400)" in ddl
    assert "[hash] VARBINARY(800)" in ddl
    assert "[blob] VARBINARY(MAX)" in ddl
    assert "PRIMARY KEY ([slug], [hash])" in ddl


# --- write modes ------------------------------------------------------------


def test_append_insert_sql_shape(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(write_mode="append")
    connection, _ = _install(monkeypatch)
    write_sqlserver(spec, _result(ROWS), dsn=DSN, table="events")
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
    write_sqlserver(spec, _result(ROWS), dsn=DSN, table="events")
    delete_sql, delete_params = connection.log[1]
    insert_sql = connection.log[2][0]
    assert delete_sql == (
        "DELETE FROM [events] WHERE ([event_date] = %s OR [event_date] = %s)"
    )
    assert delete_params == ("2026-01-01", "2026-01-02")
    assert insert_sql.startswith("INSERT INTO [events]")
    assert connection.commits == 1


def test_unpartitioned_overwrite_replaces_whole_table(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(write_mode="overwrite_partition")
    connection, _ = _install(monkeypatch)
    write_sqlserver(spec, _result(ROWS), dsn=DSN, table="events")
    assert connection.log[1] == ("DELETE FROM [events]", ())
    assert connection.log[2][0].startswith("INSERT INTO [events]")


def test_unpartitioned_overwrite_empty_load_still_deletes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spec = _spec(write_mode="overwrite_partition")
    connection, _ = _install(monkeypatch)
    write_sqlserver(spec, _result(), dsn=DSN, table="events")
    assert connection.log[1] == ("DELETE FROM [events]", ())
    assert len(connection.log) == 2  # the empty load inserts nothing
    assert connection.commits == 1


def test_empty_load_with_predicate_deletes_only(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    connection, _ = _install(monkeypatch)
    write_sqlserver(
        spec, _result(), dsn=DSN, table="events", predicate="[event_date] = '2026-01-01'"
    )
    assert connection.log[1] == (
        "DELETE FROM [events] WHERE [event_date] = '2026-01-01'",
        (),
    )
    assert len(connection.log) == 2  # delete only: no INSERT for the empty load
    assert connection.commits == 1


def test_empty_partitioned_load_is_a_no_op(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    connection, _ = _install(monkeypatch)
    write_sqlserver(spec, _result(), dsn=DSN, table="events")
    assert len(connection.log) == 1  # only CREATE TABLE: no DELETE, no INSERT
    assert connection.log[0][0].startswith("IF OBJECT_ID(N'events', 'U') IS NULL CREATE TABLE")
    assert connection.commits == 1


def test_merge_uses_tsql_merge(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(write_mode="merge", primary_key=("id",))
    connection, _ = _install(monkeypatch)
    write_sqlserver(spec, _result(ROWS), dsn=DSN, table="events")
    ddl, merge = connection.log[0][0], connection.log[1][0]
    assert "PRIMARY KEY ([id])" in ddl
    assert "NVARCHAR(400)" not in ddl  # int-only key: nothing to bound
    assert merge.startswith("MERGE INTO [events] AS target USING (VALUES (%s, %s")
    assert ") AS source ([id], [event_date]" in merge
    assert "ON target.[id] = source.[id]" in merge
    assert "WHEN NOT MATCHED THEN INSERT ([id], [event_date]" in merge
    assert merge.endswith(";")
    updates = merge.split("UPDATE SET ", 1)[1].split(" WHEN NOT MATCHED", 1)[0]
    assert "target.[event_date] = source.[event_date]" in updates
    assert "[id]" not in updates  # key columns are not updated
    assert connection.commits == 1


# --- transactions and errors ------------------------------------------------


def test_failure_after_delete_rolls_back_and_closes(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    connection, _ = _install(monkeypatch, fail_on="INSERT")
    with pytest.raises(_Boom):
        write_sqlserver(spec, _result(ROWS), dsn=DSN, table="events")
    assert connection.rollbacks == 1
    assert connection.commits == 0
    assert connection.closed
    assert connection.cursors[0].closed


def test_success_commits_and_closes(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(write_mode="append")
    connection, _ = _install(monkeypatch)
    write_sqlserver(spec, _result(ROWS), dsn=DSN, table="events")
    assert connection.commits == 1
    assert connection.rollbacks == 0
    assert connection.closed
    assert connection.cursors[0].closed


def test_missing_dsn_raises_before_connect(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(write_mode="append")
    _, calls = _install(monkeypatch)
    with pytest.raises(ValueError) as excinfo:
        write_sqlserver(spec, _result(ROWS), dsn="", table="events")
    assert "dsn" in str(excinfo.value)
    assert calls == []


def test_missing_driver_error_names_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(write_mode="append")
    monkeypatch.setitem(sys.modules, "pytds", None)
    with pytest.raises(ImportError) as excinfo:
        write_sqlserver(spec, _result(ROWS), dsn=DSN, table="events")
    assert "balt-etl[sqlserver]" in str(excinfo.value)


# --- values and arguments ---------------------------------------------------


def test_extra_data_column_never_reaches_insert(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(write_mode="append")
    extended = SCHEMA.append(pa.field("region", pa.string()))
    rows = [{**row, "region": "eu"} for row in ROWS]
    connection, _ = _install(monkeypatch)
    write_sqlserver(
        spec,
        iter([pa.RecordBatch.from_pylist(rows, schema=extended)]),
        dsn=DSN,
        table="events",
    )
    insert_sql, params = connection.log[1]
    assert "region" not in insert_sql
    assert len(params) == len(ROWS) * len(SCHEMA.names)


def test_connect_settings_use_utc_and_transactions(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(write_mode="append")
    _, calls = _install(monkeypatch)
    write_sqlserver(spec, _result(ROWS), dsn=DSN, table="events")
    kwargs = calls[0]
    assert kwargs["use_tz"] is timezone.utc  # required: pytds rejects tz-aware params otherwise
    assert kwargs["autocommit"] is False
    assert kwargs["dsn"] == "dbhost"
    assert kwargs["port"] == 1433  # default when the DSN omits it
    assert kwargs["user"] == "sa"
    assert kwargs["password"] == "secret"
    assert kwargs["database"] == "balt"


def test_tls_query_options_reach_connect(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(write_mode="append")
    _, calls = _install(monkeypatch)
    write_sqlserver(
        spec,
        _result(ROWS),
        dsn="sqlserver://sa:secret@dbhost:1444/balt"
        "?cafile=/etc/ssl/certs/ca.pem&validate_host=false&enc_login_only=true",
        table="events",
    )
    kwargs = calls[0]
    assert kwargs["port"] == 1444
    assert kwargs["cafile"] == "/etc/ssl/certs/ca.pem"
    assert kwargs["validate_host"] is False
    assert kwargs["enc_login_only"] is True
