"""Unit tests for the PostgreSQL writer: fake psycopg recording SQL and calls.

psycopg itself is a dev dependency; ``connect`` is monkeypatched so no server
is involved (the house pattern from ``tests/test_postgres_connector.py``): the
fake connection records every statement's SQL text and params plus
commit/rollback/close calls, and the assertions check statement shape, order,
and the SPEC 4.4 empty-load branches.
"""

import logging
import sys
from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime
from typing import Any

import psycopg
import pyarrow as pa
import pytest

from balt.contracts import StreamSpec
from balt.writers.postgres import write_postgres

DSN = "postgresql://user:secret@db-host:5432/balt"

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

INSERT_COLUMNS = (
    'INSERT INTO "events" ("id", "region", "event_date", "event_ts", "payload")'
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

    def execute(self, query: str, params: tuple[Any, ...] | None = None) -> None:
        self._log.append((query, params or ()))
        if self._fail_when is not None and self._fail_when(query):
            raise RuntimeError("simulated mid-load failure")


class _FakeConnection:
    def __init__(self, fail_when: Callable[[str], bool] | None) -> None:
        self.log: list[tuple[str, tuple[Any, ...]]] = []
        self.commits = 0
        self.rollbacks = 0
        self.closed = False
        self.autocommit = False
        self.dsn: str | None = None
        self._fail_when = fail_when

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self.log, self._fail_when)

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
) -> _FakeConnection:
    """Patch psycopg.connect with a fake recording SQL, params, and lifecycle."""
    connection = _FakeConnection(fail_when)

    def connect(dsn: str) -> _FakeConnection:
        connection.dsn = dsn
        return connection

    monkeypatch.setattr(psycopg, "connect", connect)
    return connection


def _sql(connection: _FakeConnection) -> list[str]:
    return [query for query, _ in connection.log]


# --- DDL from the declared schema (3.2) -------------------------------------


def test_create_table_ddl_declares_the_schema_types(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _install(monkeypatch)
    spec = _spec(schema=DDL_SCHEMA, write_mode="overwrite_partition")
    write_postgres(spec, _result(), dsn=DSN, table="public.events")
    ddl = [query for query in _sql(connection) if query.startswith("CREATE TABLE")]
    assert ddl == [
        'CREATE TABLE IF NOT EXISTS "public"."events" ('
        '"id" BIGINT, "flag" BOOLEAN, "score" DOUBLE PRECISION, "label" TEXT, '
        '"amount" NUMERIC(18,2), "day" DATE, "ts" TIMESTAMPTZ, "blob" BYTEA)'
    ]
    assert "PRIMARY KEY" not in ddl[0]
    assert connection.log[0][0] == ddl[0]  # DDL runs before any mode SQL


def test_primary_key_created_only_for_merge(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _install(monkeypatch)
    spec = _spec(write_mode="merge", primary_key=("id",))
    write_postgres(spec, _result(), dsn=DSN, table="events")
    ddl = next(query for query in _sql(connection) if query.startswith("CREATE TABLE"))
    assert '"id" BIGINT' in ddl
    assert ddl.endswith(', PRIMARY KEY ("id"))')


# --- append: streaming, %s paramstyle, execute_values-style batching (3.2) ---

def test_unpartitioned_append_streams_page_batched_inserts(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _install(monkeypatch)
    spec = _spec(write_mode="append")
    write_postgres(spec, _result(_batch([R1, R2]), _batch([R3, R4])), dsn=DSN, table="events")
    inserts = [query for query in _sql(connection) if query.startswith("INSERT")]
    assert len(inserts) == 2  # one statement per Arrow batch
    assert not any("DELETE" in query for query in _sql(connection))
    assert "PRIMARY KEY" not in _sql(connection)[0]  # append never declares a PK
    assert inserts[0] == (
        f"{INSERT_COLUMNS} VALUES (%s, %s, %s, %s, %s),(%s, %s, %s, %s, %s)"
    )
    _, first_params = connection.log[1]
    assert first_params == (
        1, "eu", DAY1, TS1, "a",
        2, "eu", DAY1, TS2, "b",
    )


def test_append_pages_large_batches_at_one_hundred_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _install(monkeypatch)
    rows = [{**R1, "id": index} for index in range(250)]
    write_postgres(_spec(write_mode="append"), _result(_batch(rows)), dsn=DSN, table="events")
    insert_params = [params for query, params in connection.log if query.startswith("INSERT")]
    assert [len(params) // len(SCHEMA) for params in insert_params] == [100, 100, 50]
    assert connection.commits == 1


# --- overwrite_partition (3.2) ----------------------------------------------


def test_partitioned_overwrite_deletes_distinct_tuples_then_inserts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _install(monkeypatch)
    spec = _spec(write_mode="overwrite_partition", partition_by=("region", "event_date"))
    write_postgres(spec, _result(_batch([R1, R2, R3, R4])), dsn=DSN, table="events")
    queries = _sql(connection)
    delete_at = next(i for i, query in enumerate(queries) if query.startswith("DELETE"))
    insert_at = next(i for i, query in enumerate(queries) if query.startswith("INSERT"))
    assert delete_at < insert_at  # delete first, then insert
    delete_sql, delete_params = connection.log[delete_at]
    assert delete_sql == (
        'DELETE FROM "events" WHERE '
        '("region" = %s AND "event_date" = %s) OR '
        '("region" = %s AND "event_date" = %s) OR '
        '("region" = %s AND "event_date" = %s)'
    )
    assert delete_params == ("eu", DAY1, "us", DAY1, "eu", DAY8)  # distinct tuples


def test_unpartitioned_overwrite_deletes_the_whole_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _install(monkeypatch)
    spec = _spec(write_mode="overwrite_partition")
    write_postgres(spec, _result(_batch([R1])), dsn=DSN, table="events")
    assert "DELETE FROM \"events\"" in _sql(connection)

    connection = _install(monkeypatch)  # empty load still replaces the table (4.4)
    write_postgres(spec, _result(), dsn=DSN, table="events")
    assert _sql(connection) == [
        'CREATE TABLE IF NOT EXISTS "events" ("id" BIGINT, "region" TEXT, '
        '"event_date" DATE, "event_ts" TIMESTAMPTZ, "payload" TEXT)',
        'DELETE FROM "events"',
    ]


def test_empty_load_with_predicate_deletes_without_insert(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _install(monkeypatch)
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    predicate = "region = 'eu' AND event_date < DATE '2026-02-01'"
    write_postgres(spec, _result(), dsn=DSN, table="events", predicate=predicate)
    queries = _sql(connection)
    assert f"DELETE FROM \"events\" WHERE {predicate}" in queries
    assert not any(query.startswith("INSERT") for query in queries)
    assert connection.commits == 1
    assert connection.rollbacks == 0


def test_empty_partitioned_load_issues_no_delete(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _install(monkeypatch)
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    write_postgres(spec, _result(), dsn=DSN, table="events")
    queries = _sql(connection)
    assert not any("DELETE" in query for query in queries)  # no-op, unrelated partitions survive
    assert not any("INSERT" in query for query in queries)
    assert connection.commits == 1


# --- merge (3.2) -------------------------------------------------------------


def test_merge_upserts_with_on_conflict(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _install(monkeypatch)
    spec = _spec(write_mode="merge", primary_key=("id",))
    write_postgres(spec, _result(_batch([R1, R3])), dsn=DSN, table="events")
    inserts = [query for query in _sql(connection) if query.startswith("INSERT")]
    assert inserts == [
        f"{INSERT_COLUMNS} VALUES (%s, %s, %s, %s, %s),(%s, %s, %s, %s, %s)"
        ' ON CONFLICT ("id") DO UPDATE SET "region" = EXCLUDED."region", '
        '"event_date" = EXCLUDED."event_date", "event_ts" = EXCLUDED."event_ts", '
        '"payload" = EXCLUDED."payload"'
    ]
    assert not any("DELETE" in query for query in _sql(connection))
    assert connection.commits == 1


def test_empty_merge_changes_no_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _install(monkeypatch)
    spec = _spec(write_mode="merge", primary_key=("id",))
    write_postgres(spec, _result(), dsn=DSN, table="events")
    queries = _sql(connection)
    assert not any("DELETE" in query or "INSERT" in query for query in queries)
    assert connection.commits == 1


# --- atomicity (3.2) --------------------------------------------------------


def test_mid_load_failure_rolls_back_and_closes(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _install(monkeypatch, fail_when=lambda query: query.startswith("INSERT"))
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    with pytest.raises(RuntimeError, match="simulated mid-load failure"):
        write_postgres(spec, _result(_batch([R1])), dsn=DSN, table="events")
    assert connection.rollbacks == 1
    assert connection.commits == 0
    assert connection.closed


def test_success_commits_and_closes(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _install(monkeypatch)
    write_postgres(_spec(write_mode="append"), _result(_batch([R1])), dsn=DSN, table="events")
    assert connection.commits == 1
    assert connection.rollbacks == 0
    assert connection.closed
    assert connection.dsn == DSN


# --- connection arguments and lazy driver (3.2) -----------------------------


@pytest.mark.parametrize(
    "bad_dsn",
    ["", None, "mysql://user:pw@db-host/balt", "not-a-dsn"],
    ids=["empty", "none", "wrong-scheme", "not-a-url"],
)
def test_missing_or_invalid_dsn_names_the_argument(
    monkeypatch: pytest.MonkeyPatch, bad_dsn: Any
) -> None:
    def connect(dsn: str) -> _FakeConnection:
        pytest.fail("the driver must not connect on an invalid dsn")

    monkeypatch.setattr(psycopg, "connect", connect)
    with pytest.raises(ValueError, match="dsn"):
        write_postgres(_spec(), _result(), dsn=bad_dsn, table="events")


def test_postgres_scheme_alias_accepted(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _install(monkeypatch)
    write_postgres(
        _spec(write_mode="append"), _result(), dsn="postgres://localhost/balt", table="events"
    )
    assert connection.dsn == "postgres://localhost/balt"


def test_missing_driver_names_the_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "psycopg", None)
    with pytest.raises(ImportError, match=r"balt-etl\[postgres\]"):
        write_postgres(_spec(), _result(), dsn=DSN, table="events")


# --- schema never inferred from data (3.2) ----------------------------------


def test_extra_data_column_never_reaches_insert_columns(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _install(monkeypatch)
    extra_schema = SCHEMA.append(pa.field("note", pa.string()))
    extra_batch = _batch([{**R1, "note": "private"}], schema=extra_schema)
    write_postgres(_spec(write_mode="append"), _result(extra_batch), dsn=DSN, table="events")
    inserts = [query for query in _sql(connection) if query.startswith("INSERT")]
    assert inserts == [f"{INSERT_COLUMNS} VALUES (%s, %s, %s, %s, %s)"]
    assert not any("note" in query for query in _sql(connection))


def test_extra_data_column_on_materialized_path_fails_before_insert(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _install(monkeypatch)
    extra_schema = SCHEMA.append(pa.field("note", pa.string()))
    extra_batch = _batch([{**R1, "note": "private"}], schema=extra_schema)
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    with pytest.raises(ValueError, match="spec.schema"):
        write_postgres(spec, _result(extra_batch), dsn=DSN, table="events")
    assert not any("INSERT" in query for query in _sql(connection))
    assert connection.rollbacks == 1
    assert connection.commits == 0
    assert connection.closed


# --- partition values bound as native Python types (3.2) --------------------


def test_partition_values_bound_as_native_date_and_datetime(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _install(monkeypatch)
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date", "event_ts"))
    write_postgres(spec, _result(_batch([R1])), dsn=DSN, table="events")
    _, delete_params = next(
        (query, params) for query, params in connection.log if query.startswith("DELETE")
    )
    day_value, ts_value = delete_params
    assert isinstance(day_value, date) and not isinstance(day_value, datetime)
    assert isinstance(ts_value, datetime) and ts_value.tzinfo is not None
    _, insert_params = next(
        (query, params) for query, params in connection.log if query.startswith("INSERT")
    )
    assert insert_params[2] == DAY1  # date32 -> datetime.date, not an ISO string
    assert isinstance(insert_params[2], date) and not isinstance(insert_params[2], datetime)
    assert isinstance(insert_params[3], datetime) and insert_params[3].tzinfo is not None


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
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _install(monkeypatch)
    with caplog.at_level(logging.INFO, logger="balt"):
        write_postgres(
            _spec(write_mode="append"),
            _result(_batch([R1]), _batch([R2])),
            dsn=DSN,
            table="public.events",
        )
    message = _load_message(caplog)
    assert "relation=public.events mode=append rows=2 batches=2 seconds=" in message


def test_materialized_load_logs_info_record(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _install(monkeypatch)
    with caplog.at_level(logging.INFO, logger="balt"):
        write_postgres(_spec(), _result(_batch([R1]), _batch([R2])), dsn=DSN, table="public.events")
    message = _load_message(caplog)
    assert "relation=public.events mode=overwrite_partition rows=2 batches=2 seconds=" in message


def test_empty_load_logs_zero_rows(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _install(monkeypatch)
    with caplog.at_level(logging.INFO, logger="balt"):
        write_postgres(_spec(write_mode="append"), _result(_batch([])), dsn=DSN, table="public.events")
    message = _load_message(caplog)
    assert "relation=public.events mode=append rows=0 batches=1 seconds=" in message


def test_batch_progress_is_debug_only(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _install(monkeypatch)
    with caplog.at_level(logging.DEBUG, logger="balt"):
        write_postgres(
            _spec(write_mode="append"),
            _result(_batch([R1]), _batch([R2])),
            dsn=DSN,
            table="public.events",
        )
    records = [record for record in caplog.records if record.name.startswith("balt")]
    debug = [record for record in records if record.levelno == logging.DEBUG]
    assert len([record for record in records if record.levelno == logging.INFO]) == 1
    assert len(debug) == 2
    assert all(
        "load progress relation=public.events batch=" in record.getMessage() for record in debug
    )
