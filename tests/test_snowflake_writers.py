"""Unit tests for the Snowflake writer: fake connection recording SQL and calls.

The module's ``_driver()`` seam is monkeypatched with a fake ``snowflake``
module exposing ``connect`` (the house pattern from
``tests/test_postgres_writers.py``), so no account, credentials, or network
are involved: the fake connection records each statement's SQL and parameters
plus commit/rollback/close, and the assertions pin statement shape, call
order, the SPEC 4.4 empty-load branches, transactional atomicity, and the
lazy-driver/argument-only contract.
"""

import importlib
import logging
import sys
from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pytest

import balt.writers
from balt.contracts import StreamSpec
from balt.writers.snowflake import write_snowflake

ACCOUNT = "xy12345.us-east-1"
USER = "etl_user"
PASSWORD = "secret"

SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("region", pa.string()),
        pa.field("event_date", pa.date32()),
        pa.field("event_ts", pa.timestamp("us", tz="UTC")),
        pa.field("payload", pa.string()),
    ]
)

DDL_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("flag", pa.bool_()),
        pa.field("score", pa.float64()),
        pa.field("label", pa.string()),
        pa.field("amount", pa.decimal128(18, 2)),
        pa.field("day", pa.date32()),
        pa.field("ts", pa.timestamp("us", tz="UTC")),
        pa.field("blob", pa.binary()),
    ]
)

DAY1 = date(2026, 1, 1)
DAY8 = date(2026, 1, 8)
TS1 = datetime(2026, 1, 1, 10, 30, tzinfo=UTC)
TS2 = datetime(2026, 1, 1, 11, 30, tzinfo=UTC)

R1 = {"id": 1, "region": "eu", "event_date": DAY1, "event_ts": TS1, "payload": "a"}
R2 = {"id": 2, "region": "eu", "event_date": DAY1, "event_ts": TS2, "payload": "b"}
R3 = {"id": 3, "region": "us", "event_date": DAY1, "event_ts": TS1, "payload": "c"}
R4 = {"id": 4, "region": "eu", "event_date": DAY8, "event_ts": TS2, "payload": "d"}

COLUMNS = '"id", "region", "event_date", "event_ts", "payload"'
INSERT_COLUMNS = f'INSERT INTO "events" ({COLUMNS})'
ROW_VALUES = "(%s, %s, %s, %s, %s)"
EVENTS_DDL = (
    'CREATE TABLE IF NOT EXISTS "events" '
    '("id" NUMBER(38,0), "region" VARCHAR, "event_date" DATE, '
    '"event_ts" TIMESTAMP_TZ, "payload" VARCHAR)'
)


def _spec(**kwargs: Any) -> StreamSpec:
    defaults: dict[str, Any] = {"name": "events", "schema": SCHEMA}
    defaults.update(kwargs)
    return StreamSpec(**defaults)


def _result(*batches: pa.RecordBatch) -> Iterator[pa.RecordBatch]:
    return iter(batches)


def _batch(rows: list[dict[str, Any]], schema: pa.Schema = SCHEMA) -> pa.RecordBatch:
    data = {name: [row[name] for row in rows] for name in schema.names}
    return pa.RecordBatch.from_pydict(data, schema=schema)


class _FakeCursor:
    def __init__(
        self,
        log: list[tuple[str, tuple[Any, ...]]],
        fail_when: Callable[[str], bool] | None,
    ) -> None:
        self._log = log
        self._fail_when = fail_when
        self.closed = False

    def execute(self, query: str, params: tuple[Any, ...] | None = None) -> None:
        self._log.append((query, params or ()))
        if self._fail_when is not None and self._fail_when(query):
            raise RuntimeError("simulated mid-load failure")

    def close(self) -> None:
        self.closed = True


class _FakeConnection:
    def __init__(self, fail_when: Callable[[str], bool] | None) -> None:
        self.log: list[tuple[str, tuple[Any, ...]]] = []
        self.cursors: list[_FakeCursor] = []
        self.commits = 0
        self.rollbacks = 0
        self.closed = False
        self._fail_when = fail_when

    def cursor(self) -> _FakeCursor:
        cursor = _FakeCursor(self.log, self._fail_when)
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
    fail_when: Callable[[str], bool] | None = None,
) -> tuple[_FakeConnection, list[dict[str, Any]]]:
    """Patch the writer's ``_driver()`` seam with a fake module; return connection + connect log."""
    connection = _FakeConnection(fail_when)
    calls: list[dict[str, Any]] = []

    def connect(**kwargs: Any) -> _FakeConnection:
        calls.append(kwargs)
        return connection

    monkeypatch.setattr(
        "balt.writers.snowflake._driver", lambda: SimpleNamespace(connect=connect)
    )
    return connection, calls


def _sql(connection: _FakeConnection) -> list[str]:
    return [query for query, _ in connection.log]


# --- DDL from the declared schema -------------------------------------------


def test_create_table_ddl_declares_the_schema_types(monkeypatch: pytest.MonkeyPatch) -> None:
    connection, _ = _install(monkeypatch)
    spec = _spec(schema=DDL_SCHEMA, write_mode="overwrite_partition")
    write_snowflake(
        spec,
        _result(),
        account=ACCOUNT,
        user=USER,
        password=PASSWORD,
        table="public.events",
    )
    ddl = [query for query in _sql(connection) if query.startswith("CREATE TABLE")]
    assert ddl == [
        'CREATE TABLE IF NOT EXISTS "public"."events" ('
        '"id" NUMBER(38,0), "flag" BOOLEAN, "score" FLOAT, "label" VARCHAR, '
        '"amount" NUMBER(18,2), "day" DATE, "ts" TIMESTAMP_TZ, "blob" BINARY)'
    ]
    assert "PRIMARY KEY" not in ddl[0]
    assert connection.log[0][0] == ddl[0]  # DDL runs before any mode SQL


def test_primary_key_created_only_for_merge(monkeypatch: pytest.MonkeyPatch) -> None:
    connection, _ = _install(monkeypatch)
    spec = _spec(write_mode="merge", primary_key=("id",))
    write_snowflake(
        spec, _result(), account=ACCOUNT, user=USER, password=PASSWORD, table="events"
    )
    ddl = next(query for query in _sql(connection) if query.startswith("CREATE TABLE"))
    assert '"id" NUMBER(38,0)' in ddl
    assert ddl.endswith(', PRIMARY KEY ("id"))')


# --- append: paged multi-row INSERT -----------------------------------------


def test_unpartitioned_append_streams_page_batched_inserts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection, _ = _install(monkeypatch)
    spec = _spec(write_mode="append")
    write_snowflake(
        spec,
        _result(_batch([R1, R2]), _batch([R3, R4])),
        account=ACCOUNT,
        user=USER,
        password=PASSWORD,
        table="events",
    )
    queries = _sql(connection)
    inserts = [query for query in queries if query.startswith("INSERT")]
    assert len(inserts) == 2  # one statement per Arrow batch
    assert not any("DELETE" in query for query in queries)
    assert "PRIMARY KEY" not in queries[0]  # append never declares a PK
    assert inserts[0] == f"{INSERT_COLUMNS} VALUES {ROW_VALUES},{ROW_VALUES}"
    _, first_params = connection.log[1]
    assert first_params == (
        1, "eu", DAY1, TS1, "a",
        2, "eu", DAY1, TS2, "b",
    )


def test_append_pages_large_batches_at_one_hundred_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection, _ = _install(monkeypatch)
    rows = [{**R1, "id": index} for index in range(250)]
    write_snowflake(
        _spec(write_mode="append"),
        _result(_batch(rows)),
        account=ACCOUNT,
        user=USER,
        password=PASSWORD,
        table="events",
    )
    insert_params = [params for query, params in connection.log if query.startswith("INSERT")]
    assert [len(params) // len(SCHEMA) for params in insert_params] == [100, 100, 50]
    assert connection.commits == 1


def test_empty_append_changes_no_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    connection, _ = _install(monkeypatch)
    write_snowflake(
        _spec(write_mode="append"),
        _result(),
        account=ACCOUNT,
        user=USER,
        password=PASSWORD,
        table="events",
    )
    assert _sql(connection) == [EVENTS_DDL]
    assert connection.commits == 1


# --- overwrite_partition -----------------------------------------------------


def test_partitioned_overwrite_deletes_distinct_tuples_then_inserts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection, _ = _install(monkeypatch)
    spec = _spec(write_mode="overwrite_partition", partition_by=("region", "event_date"))
    write_snowflake(
        spec,
        _result(_batch([R1, R2, R3, R4])),
        account=ACCOUNT,
        user=USER,
        password=PASSWORD,
        table="events",
    )
    queries = _sql(connection)
    delete_at = next(i for i, query in enumerate(queries) if query.startswith("DELETE"))
    insert_at = next(i for i, query in enumerate(queries) if query.startswith("INSERT"))
    assert delete_at < insert_at  # delete first, then insert
    delete_sql, delete_params = connection.log[delete_at]
    assert delete_sql == (
        'DELETE FROM "events" WHERE ('
        '("region" = %s AND "event_date" = %s) OR '
        '("region" = %s AND "event_date" = %s) OR '
        '("region" = %s AND "event_date" = %s))'
    )
    assert delete_params == ("eu", DAY1, "us", DAY1, "eu", DAY8)  # distinct tuples


def test_single_partition_column_deletes_with_one_clause(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection, _ = _install(monkeypatch)
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    write_snowflake(
        spec,
        _result(_batch([R1])),
        account=ACCOUNT,
        user=USER,
        password=PASSWORD,
        table="events",
    )
    delete_sql, delete_params = next(
        (query, params) for query, params in connection.log if query.startswith("DELETE")
    )
    assert delete_sql == 'DELETE FROM "events" WHERE "event_date" = %s'
    assert delete_params == (DAY1,)


def test_unpartitioned_overwrite_deletes_the_whole_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection, _ = _install(monkeypatch)
    spec = _spec(write_mode="overwrite_partition")
    write_snowflake(
        spec,
        _result(_batch([R1])),
        account=ACCOUNT,
        user=USER,
        password=PASSWORD,
        table="events",
    )
    assert 'DELETE FROM "events"' in _sql(connection)

    connection, _ = _install(monkeypatch)  # empty load still replaces the table (4.4)
    write_snowflake(
        spec,
        _result(),
        account=ACCOUNT,
        user=USER,
        password=PASSWORD,
        table="events",
    )
    assert _sql(connection) == [EVENTS_DDL, 'DELETE FROM "events"']


def test_empty_load_with_predicate_deletes_without_insert(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection, _ = _install(monkeypatch)
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    predicate = "region = 'eu' AND event_date < DATE '2026-02-01'"
    write_snowflake(
        spec,
        _result(),
        account=ACCOUNT,
        user=USER,
        password=PASSWORD,
        table="events",
        predicate=predicate,
    )
    queries = _sql(connection)
    assert f'DELETE FROM "events" WHERE {predicate}' in queries
    assert not any(query.startswith("INSERT") for query in queries)
    assert connection.commits == 1
    assert connection.rollbacks == 0


def test_empty_partitioned_load_issues_no_delete(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection, _ = _install(monkeypatch)
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    write_snowflake(
        spec,
        _result(),
        account=ACCOUNT,
        user=USER,
        password=PASSWORD,
        table="events",
    )
    queries = _sql(connection)
    assert not any("DELETE" in query for query in queries)  # no-op, unrelated partitions survive
    assert not any("INSERT" in query for query in queries)
    assert connection.commits == 1


# --- merge -------------------------------------------------------------------


def test_spec_5_9_merge_upserts_with_native_merge_into(monkeypatch: pytest.MonkeyPatch) -> None:
    connection, _ = _install(monkeypatch)
    spec = _spec(write_mode="merge", primary_key=("id",))
    write_snowflake(
        spec,
        _result(_batch([R1, R3])),
        account=ACCOUNT,
        user=USER,
        password=PASSWORD,
        table="events",
    )
    merges = [query for query in _sql(connection) if query.startswith("MERGE")]
    assert merges == [
        'MERGE INTO "events" AS target USING (SELECT * FROM (VALUES '
        f"{ROW_VALUES},{ROW_VALUES}) AS source_rows ({COLUMNS})) AS source "
        'ON target."id" = source."id" '
        'WHEN MATCHED THEN UPDATE SET target."region" = source."region", '
        'target."event_date" = source."event_date", '
        'target."event_ts" = source."event_ts", '
        'target."payload" = source."payload" '
        f"WHEN NOT MATCHED THEN INSERT ({COLUMNS}) VALUES "
        '(source."id", source."region", source."event_date", '
        'source."event_ts", source."payload")'
    ]
    _, merge_params = connection.log[1]
    assert merge_params == (
        1, "eu", DAY1, TS1, "a",
        3, "us", DAY1, TS1, "c",
    )
    assert not any("DELETE" in query for query in _sql(connection))
    assert connection.commits == 1


def test_empty_merge_changes_no_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    connection, _ = _install(monkeypatch)
    spec = _spec(write_mode="merge", primary_key=("id",))
    write_snowflake(
        spec,
        _result(),
        account=ACCOUNT,
        user=USER,
        password=PASSWORD,
        table="events",
    )
    queries = _sql(connection)
    assert not any("DELETE" in query or "INSERT" in query for query in queries)
    assert connection.commits == 1


# --- atomicity ---------------------------------------------------------------


def test_mid_load_failure_rolls_back_and_closes(monkeypatch: pytest.MonkeyPatch) -> None:
    connection, _ = _install(monkeypatch, fail_when=lambda query: query.startswith("INSERT"))
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    with pytest.raises(RuntimeError, match="simulated mid-load failure"):
        write_snowflake(
            spec,
            _result(_batch([R1])),
            account=ACCOUNT,
            user=USER,
            password=PASSWORD,
            table="events",
        )
    assert connection.rollbacks == 1
    assert connection.commits == 0
    assert connection.cursors[0].closed
    assert connection.closed


def test_success_commits_and_closes(monkeypatch: pytest.MonkeyPatch) -> None:
    connection, _ = _install(monkeypatch)
    write_snowflake(
        _spec(write_mode="append"),
        _result(_batch([R1])),
        account=ACCOUNT,
        user=USER,
        password=PASSWORD,
        table="events",
    )
    assert connection.commits == 1
    assert connection.rollbacks == 0
    assert connection.cursors[0].closed
    assert connection.closed


# --- connection arguments and lazy driver -----------------------------------


def test_missing_argument_names_the_argument(monkeypatch: pytest.MonkeyPatch) -> None:
    def driver() -> Any:
        pytest.fail("the driver must not load when an argument is missing")

    monkeypatch.setattr("balt.writers.snowflake._driver", driver)
    with pytest.raises((TypeError, ValueError), match="account"):
        write_snowflake(_spec(), _result(), table="events")  # pyrefly: ignore[missing-argument]
    with pytest.raises((TypeError, ValueError), match="user"):
        write_snowflake(  # pyrefly: ignore[missing-argument]
            _spec(), _result(), account=ACCOUNT, table="events"
        )
    with pytest.raises((TypeError, ValueError), match="password"):
        write_snowflake(  # pyrefly: ignore[missing-argument]
            _spec(), _result(), account=ACCOUNT, user=USER, table="events"
        )
    with pytest.raises((TypeError, ValueError), match="table"):
        write_snowflake(  # pyrefly: ignore[missing-argument]
            _spec(), _result(), account=ACCOUNT, user=USER, password=PASSWORD
        )
    with pytest.raises(ValueError, match="account"):
        write_snowflake(
            _spec(), _result(), account="", user=USER, password=PASSWORD, table="events"
        )


def test_invalid_table_identifier_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    def driver() -> Any:
        pytest.fail("the driver must not load on an invalid table id")

    monkeypatch.setattr("balt.writers.snowflake._driver", driver)
    for bad in ("1events", "bad-name", "a.b.c.d", "events; DROP TABLE events"):
        with pytest.raises(ValueError, match="table"):
            write_snowflake(
                _spec(),
                _result(),
                account=ACCOUNT,
                user=USER,
                password=PASSWORD,
                table=bad,
            )


def test_connection_settings_come_from_arguments(monkeypatch: pytest.MonkeyPatch) -> None:
    _, calls = _install(monkeypatch)
    write_snowflake(
        _spec(write_mode="append"),
        _result(),
        account=ACCOUNT,
        user=USER,
        password=PASSWORD,
        database="analytics",
        schema="public",
        warehouse="etl_wh",
        role="etl_role",
        table="events",
    )
    assert calls == [
        {
            "account": ACCOUNT,
            "user": USER,
            "password": PASSWORD,
            "database": "analytics",
            "schema": "public",
            "warehouse": "etl_wh",
            "role": "etl_role",
        }
    ]

    _, calls = _install(monkeypatch)  # omitted optionals are simply not passed
    write_snowflake(
        _spec(write_mode="append"),
        _result(),
        account=ACCOUNT,
        user=USER,
        password=PASSWORD,
        table="events",
    )
    assert calls == [{"account": ACCOUNT, "user": USER, "password": PASSWORD}]


def test_missing_driver_names_the_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "snowflake", None)
    with pytest.raises(ImportError, match=r"balt-etl\[snowflake\]"):
        write_snowflake(
            _spec(),
            _result(),
            account=ACCOUNT,
            user=USER,
            password=PASSWORD,
            table="events",
        )


def test_importing_balt_writers_without_the_extra_succeeds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """balt.writers imports with the extra blocked: no driver import, no error."""
    monkeypatch.setitem(sys.modules, "snowflake", None)
    monkeypatch.delitem(sys.modules, "snowflake.connector", raising=False)
    monkeypatch.setattr(balt, "writers", balt.writers)  # restore the original module after
    monkeypatch.delitem(sys.modules, "balt.writers", raising=False)
    importlib.import_module("balt.writers")
    assert "snowflake.connector" not in sys.modules


# --- schema never inferred from data -----------------------------------------


def test_extra_data_column_never_reaches_insert_columns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection, _ = _install(monkeypatch)
    extra_schema = SCHEMA.append(pa.field("note", pa.string()))
    extra_batch = _batch([{**R1, "note": "private"}], schema=extra_schema)
    write_snowflake(
        _spec(write_mode="append"),
        _result(extra_batch),
        account=ACCOUNT,
        user=USER,
        password=PASSWORD,
        table="events",
    )
    inserts = [query for query in _sql(connection) if query.startswith("INSERT")]
    assert inserts == [f"{INSERT_COLUMNS} VALUES {ROW_VALUES}"]
    assert not any("note" in query for query in _sql(connection))


def test_extra_data_column_on_materialized_path_fails_before_insert(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection, _ = _install(monkeypatch)
    extra_schema = SCHEMA.append(pa.field("note", pa.string()))
    extra_batch = _batch([{**R1, "note": "private"}], schema=extra_schema)
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    with pytest.raises(ValueError, match="spec.schema"):
        write_snowflake(
            spec,
            _result(extra_batch),
            account=ACCOUNT,
            user=USER,
            password=PASSWORD,
            table="events",
        )
    assert not any("INSERT" in query for query in _sql(connection))
    assert connection.rollbacks == 1
    assert connection.commits == 0
    assert connection.closed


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


def _write_events(spec: StreamSpec, result: Iterator[pa.RecordBatch]) -> None:
    write_snowflake(spec, result, account=ACCOUNT, user=USER, password=PASSWORD, table="events")


def test_completed_load_logs_one_info_record(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _install(monkeypatch)
    with caplog.at_level(logging.INFO, logger="balt"):
        _write_events(_spec(write_mode="append"), _result(_batch([R1]), _batch([R2])))
    message = _load_message(caplog)
    assert "relation=events mode=append rows=2 batches=2 seconds=" in message


def test_materialized_load_logs_info_record(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _install(monkeypatch)
    with caplog.at_level(logging.INFO, logger="balt"):
        _write_events(_spec(), _result(_batch([R1]), _batch([R2])))
    message = _load_message(caplog)
    assert "relation=events mode=overwrite_partition rows=2 batches=2 seconds=" in message


def test_empty_load_logs_zero_rows(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _install(monkeypatch)
    with caplog.at_level(logging.INFO, logger="balt"):
        _write_events(_spec(write_mode="append"), _result(_batch([])))
    message = _load_message(caplog)
    assert "relation=events mode=append rows=0 batches=1 seconds=" in message


def test_batch_progress_is_debug_only(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _install(monkeypatch)
    with caplog.at_level(logging.DEBUG, logger="balt"):
        _write_events(_spec(write_mode="append"), _result(_batch([R1]), _batch([R2])))
    records = [record for record in caplog.records if record.name.startswith("balt")]
    debug = [record for record in records if record.levelno == logging.DEBUG]
    assert len([record for record in records if record.levelno == logging.INFO]) == 1
    assert len(debug) == 2
    assert all("load progress relation=events batch=" in record.getMessage() for record in debug)
