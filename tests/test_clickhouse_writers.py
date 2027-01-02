"""Unit tests for the ClickHouse writer: a fake client recording statements.

clickhouse-connect itself is a dev dependency; the ``_client()`` seam is
monkeypatched so no server is involved (the house pattern from
``tests/test_postgres_writers.py``): the fake records every ``command`` and
``insert_arrow`` call in arrival order, and the assertions check statement
shape, delete-before-insert ordering, the SPEC 4.4 empty-load branches, the
DDL-from-spec rules, and the lazy-import contract.
"""

import logging
import subprocess
import sys
from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime
from typing import Any

import pyarrow as pa
import pytest

from balt.contracts import StreamSpec
from balt.writers import clickhouse
from balt.writers.clickhouse import write_clickhouse

DSN = "clickhouse://user:secret@ch-host:8123/balt"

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


def _spec(**kwargs: Any) -> StreamSpec:
    defaults: dict[str, Any] = {"name": "events", "schema": SCHEMA}
    defaults.update(kwargs)
    return StreamSpec(**defaults)


def _result(*batches: pa.RecordBatch) -> Iterator[pa.RecordBatch]:
    return iter(batches)


def _batch(rows: list[dict[str, Any]], schema: pa.Schema = SCHEMA) -> pa.RecordBatch:
    data = {name: [row[name] for row in rows] for name in schema.names}
    return pa.RecordBatch.from_pydict(data, schema=schema)


class _FakeClient:
    def __init__(self, fail_when: Callable[[str], bool] | None) -> None:
        self.log: list[tuple[str, str, Any]] = []
        self.dsn: str | None = None
        self.closed = False
        self._fail_when = fail_when

    def command(self, sql: str, settings: dict[str, Any] | None = None) -> None:
        self.log.append(("command", sql, settings))
        if self._fail_when is not None and self._fail_when(sql):
            raise RuntimeError("simulated mid-load failure")

    def insert_arrow(self, table: str, arrow_table: Any, **kwargs: Any) -> None:
        self.log.append(("insert", table, arrow_table))

    def close(self) -> None:
        self.closed = True


def _install(
    monkeypatch: pytest.MonkeyPatch,
    *,
    fail_when: Callable[[str], bool] | None = None,
) -> _FakeClient:
    """Patch the ``_client()`` seam with a fake recording calls in arrival order."""
    client = _FakeClient(fail_when)

    def factory(dsn: str) -> _FakeClient:
        client.dsn = dsn
        return client

    monkeypatch.setattr(clickhouse, "_client", factory)
    return client


def _sql(client: _FakeClient) -> list[str]:
    """The ``command`` SQL texts in order."""
    return [sql for kind, sql, _ in client.log if kind == "command"]


def _inserts(client: _FakeClient) -> list[Any]:
    """The Arrow payloads handed to ``insert_arrow``, in order."""
    return [payload for kind, _, payload in client.log if kind == "insert"]


def _kinds(client: _FakeClient) -> list[str]:
    return [kind for kind, _, _ in client.log]


# --- DDL from the declared schema -------------------------------------------


def test_create_table_ddl_declares_the_schema_types(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _install(monkeypatch)
    spec = _spec(schema=DDL_SCHEMA, write_mode="overwrite_partition", partition_by=("day",))
    write_clickhouse(spec, _result(), dsn=DSN, table="events")
    assert _sql(client) == [
        "CREATE TABLE IF NOT EXISTS `events` ("
        "`id` Int64, `flag` Bool, `score` Float64, `label` String, "
        "`amount` Decimal(18, 2), `day` Date, `ts` DateTime64(3, 'UTC'), `blob` String) "
        "ENGINE = MergeTree ORDER BY tuple() PARTITION BY `day`"
    ]
    assert client.log[0][0] == "command"  # DDL runs before any mode SQL


def test_replacing_merge_tree_engine_only_for_merge(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _install(monkeypatch)
    write_clickhouse(
        _spec(write_mode="merge", primary_key=("id",)), _result(), dsn=DSN, table="events"
    )
    assert _sql(client)[0].endswith("ENGINE = ReplacingMergeTree ORDER BY (`id`)")

    client = _install(monkeypatch)
    write_clickhouse(_spec(write_mode="append"), _result(), dsn=DSN, table="events")
    ddl = _sql(client)[0]
    assert ddl.endswith("ENGINE = MergeTree ORDER BY tuple()")
    assert "ReplacingMergeTree" not in ddl


def test_order_key_and_first_partition_column_come_from_the_spec(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _install(monkeypatch)
    spec = _spec(
        write_mode="merge",
        primary_key=("id", "region"),
        partition_by=("region", "event_date"),
    )
    write_clickhouse(spec, _result(), dsn=DSN, table="analytics.events")
    ddl = _sql(client)[0]
    assert ddl.startswith("CREATE TABLE IF NOT EXISTS `analytics`.`events`")
    assert ddl.endswith(
        "ENGINE = ReplacingMergeTree ORDER BY (`id`, `region`) PARTITION BY `region`"
    )


# --- write modes -------------------------------------------------------------


def test_unpartitioned_append_streams_one_insert_per_batch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _install(monkeypatch)
    spec = _spec(write_mode="append")
    write_clickhouse(spec, _result(_batch([R1, R2]), _batch([R3, R4])), dsn=DSN, table="events")
    inserts = _inserts(client)
    assert [batch.num_rows for batch in inserts] == [2, 2]  # one Arrow insert per batch
    assert [batch.schema.names for batch in inserts] == [list(SCHEMA.names)] * 2
    assert not any("DELETE" in sql or "TRUNCATE" in sql for sql in _sql(client))
    assert client.closed


def test_partitioned_append_materializes_one_insert_without_deletes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _install(monkeypatch)
    spec = _spec(write_mode="append", partition_by=("event_date",))
    write_clickhouse(spec, _result(_batch([R1, R4])), dsn=DSN, table="events")
    assert _kinds(client) == ["command", "insert"]  # DDL, then the load
    assert _inserts(client)[0].num_rows == 2


def test_spec_5_11_predicate_overwrite_runs_synchronous_mutation_then_inserts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _install(monkeypatch)
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    write_clickhouse(spec, _result(_batch([R1])), dsn=DSN, table="events", predicate="region = 'eu'")
    assert client.log[1] == (
        "command",
        "ALTER TABLE `events` DELETE WHERE region = 'eu'",
        {"mutations_sync": 1},
    )
    assert _kinds(client) == ["command", "command", "insert"]  # delete fully before insert


def test_partitioned_overwrite_drops_each_distinct_partition(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _install(monkeypatch)
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    write_clickhouse(spec, _result(_batch([R1, R2, R3, R4])), dsn=DSN, table="events")
    assert _sql(client)[1:] == [
        "ALTER TABLE `events` DROP PARTITION '2026-01-01'",
        "ALTER TABLE `events` DROP PARTITION '2026-01-08'",
    ]
    assert _kinds(client) == ["command", "command", "command", "insert"]


@pytest.mark.parametrize(
    ("column", "schema", "row_value", "literal"),
    [
        ("region_id", pa.schema([pa.field("region_id", pa.int64())]), 7, "7"),
        ("weight", pa.schema([pa.field("weight", pa.float64())]), 1.5, "1.5"),
        ("active", pa.schema([pa.field("active", pa.bool_())]), True, "true"),
        ("region", pa.schema([pa.field("region", pa.string())]), "o'brien", "'o''brien'"),
        ("event_date", pa.schema([pa.field("event_date", pa.date32())]), DAY1, "'2026-01-01'"),
        (
            "event_ts",
            pa.schema([pa.field("event_ts", pa.timestamp("us", tz="UTC"))]),
            TS1,
            "'2026-01-01 10:30:00'",
        ),
    ],
    ids=["int", "float", "bool", "string", "date", "timestamp"],
)
def test_partition_literals_render_per_declared_type(
    monkeypatch: pytest.MonkeyPatch,
    column: str,
    schema: pa.Schema,
    row_value: Any,
    literal: str,
) -> None:
    client = _install(monkeypatch)
    spec = _spec(schema=schema, write_mode="overwrite_partition", partition_by=(column,))
    batch = pa.RecordBatch.from_pydict({column: [row_value]}, schema=schema)
    write_clickhouse(spec, _result(batch), dsn=DSN, table="events")
    assert _sql(client)[1] == f"ALTER TABLE `events` DROP PARTITION {literal}"


def test_unpartitioned_overwrite_truncates_before_inserting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _install(monkeypatch)
    spec = _spec(write_mode="overwrite_partition")
    write_clickhouse(spec, _result(_batch([R1])), dsn=DSN, table="events")
    assert _sql(client)[1] == "TRUNCATE TABLE `events`"
    assert _kinds(client) == ["command", "command", "insert"]


def test_merge_inserts_without_any_delete(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _install(monkeypatch)
    spec = _spec(write_mode="merge", primary_key=("id",))
    write_clickhouse(spec, _result(_batch([R1, R3])), dsn=DSN, table="events")
    assert _sql(client)[0].endswith("ENGINE = ReplacingMergeTree ORDER BY (`id`)")
    assert len(_inserts(client)) == 1
    assert _kinds(client) == ["command", "insert"]  # no DELETE / DROP / TRUNCATE


# --- SPEC 4.4 empty loads ----------------------------------------------------


def test_empty_partitioned_overwrite_is_a_noop(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _install(monkeypatch)
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    write_clickhouse(spec, _result(), dsn=DSN, table="events")
    assert _kinds(client) == ["command"]  # only the DDL: no drop, no insert
    assert not any("DROP" in sql or "TRUNCATE" in sql for sql in _sql(client))


def test_empty_predicate_overwrite_still_runs_the_mutation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _install(monkeypatch)
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    write_clickhouse(spec, _result(), dsn=DSN, table="events", predicate="region = 'eu'")
    assert client.log[1] == (
        "command",
        "ALTER TABLE `events` DELETE WHERE region = 'eu'",
        {"mutations_sync": 1},
    )
    assert _kinds(client) == ["command", "command"]  # mutation runs, nothing inserted


def test_empty_unpartitioned_overwrite_still_truncates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _install(monkeypatch)
    spec = _spec(write_mode="overwrite_partition")
    write_clickhouse(spec, _result(), dsn=DSN, table="events")
    assert _sql(client) == [
        "CREATE TABLE IF NOT EXISTS `events` (`id` Int64, `region` String, "
        "`event_date` Date, `event_ts` DateTime64(3, 'UTC'), `payload` String) "
        "ENGINE = MergeTree ORDER BY tuple()",
        "TRUNCATE TABLE `events`",
    ]


def test_empty_append_and_merge_insert_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _install(monkeypatch)
    write_clickhouse(_spec(write_mode="append"), _result(), dsn=DSN, table="events")
    assert _kinds(client) == ["command"]

    client = _install(monkeypatch)
    write_clickhouse(
        _spec(write_mode="merge", primary_key=("id",)), _result(), dsn=DSN, table="events"
    )
    assert _kinds(client) == ["command"]  # DDL only: no rows, no insert


# --- statement atomicity: deletes finish before inserts ----------------------


def test_deletes_complete_before_any_insert(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _install(monkeypatch)
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    write_clickhouse(spec, _result(_batch([R1, R4])), dsn=DSN, table="events")
    kinds = _kinds(client)
    first_insert = kinds.index("insert")
    assert [kind for kind in kinds[:first_insert]] == ["command"] * 3  # DDL + two drops
    assert kinds[first_insert + 1 :] == []  # single insert, after every delete


def test_failed_delete_closes_the_client_and_never_inserts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _install(monkeypatch, fail_when=lambda sql: sql.startswith("ALTER TABLE"))
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    with pytest.raises(RuntimeError, match="simulated mid-load failure"):
        write_clickhouse(spec, _result(_batch([R1])), dsn=DSN, table="events")
    assert not _inserts(client)
    assert client.closed


# --- arguments, DSN, and lazy driver -----------------------------------------


def test_missing_arguments_name_the_argument(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises((TypeError, ValueError), match="dsn"):
        write_clickhouse(_spec(), _result(), table="events")  # pyrefly: ignore[missing-argument]
    with pytest.raises((TypeError, ValueError), match="table"):
        write_clickhouse(_spec(), _result(), dsn=DSN)  # pyrefly: ignore[missing-argument]


@pytest.mark.parametrize(
    "bad_dsn",
    ["", None, "mysql://user:pw@db-host/balt", "not-a-dsn", "clickhouse:///balt"],
    ids=["empty", "none", "wrong-scheme", "not-a-url", "no-host"],
)
def test_invalid_dsn_is_rejected_before_connecting(
    monkeypatch: pytest.MonkeyPatch, bad_dsn: Any
) -> None:
    def factory(dsn: str) -> Any:
        pytest.fail("the writer must not connect on an invalid dsn")

    monkeypatch.setattr(clickhouse, "_client", factory)
    with pytest.raises(ValueError, match="dsn"):
        write_clickhouse(_spec(), _result(), dsn=bad_dsn, table="events")


def test_valid_dsn_is_passed_to_the_client(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _install(monkeypatch)
    write_clickhouse(_spec(write_mode="append"), _result(_batch([R1])), dsn=DSN, table="events")
    assert client.dsn == DSN
    assert client.closed


def test_missing_extra_error_names_the_install_target(monkeypatch: pytest.MonkeyPatch) -> None:
    # A sys.modules entry of None makes `import clickhouse_connect` fail exactly
    # like a missing extra would, without uninstalling anything.
    monkeypatch.setitem(sys.modules, "clickhouse_connect", None)
    with pytest.raises(ImportError, match=r"balt-etl\[clickhouse\]"):
        write_clickhouse(_spec(), _result(), dsn=DSN, table="events")


def test_importing_writers_without_the_extra_succeeds() -> None:
    # A fresh interpreter where clickhouse_connect cannot be imported at all:
    # importing the package and the module must succeed and never pull the driver.
    code = (
        "import sys\n"
        "class _Block:\n"
        "    def find_spec(self, name, path=None, target=None):\n"
        "        if name.split('.')[0] == 'clickhouse_connect':\n"
        "            raise ImportError('blocked: no clickhouse extra')\n"
        "        return None\n"
        "sys.meta_path.insert(0, _Block())\n"
        "import balt.writers\n"
        "from balt.writers.clickhouse import write_clickhouse\n"
        "assert callable(write_clickhouse)\n"
        "assert not [n for n in sys.modules if n.split('.')[0] == 'clickhouse_connect']\n"
    )
    completed = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=False
    )
    assert completed.returncode == 0, completed.stderr


# --- schema never inferred from data -----------------------------------------


def test_extra_data_column_never_reaches_the_insert(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _install(monkeypatch)
    extra_schema = SCHEMA.append(pa.field("note", pa.string()))
    extra_batch = _batch([{**R1, "note": "private"}], schema=extra_schema)
    write_clickhouse(
        _spec(write_mode="append"), _result(extra_batch), dsn=DSN, table="events"
    )
    inserts = _inserts(client)
    assert [batch.schema.names for batch in inserts] == [list(SCHEMA.names)]
    assert not any("note" in sql for sql in _sql(client))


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
        write_clickhouse(
            _spec(write_mode="append"), _result(_batch([R1]), _batch([R2])), dsn=DSN, table="events"
        )
    message = _load_message(caplog)
    assert "relation=events mode=append rows=2 batches=2 seconds=" in message


def test_materialized_load_logs_info_record(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _install(monkeypatch)
    with caplog.at_level(logging.INFO, logger="balt"):
        write_clickhouse(
            _spec(), _result(_batch([R1]), _batch([R2])), dsn=DSN, table="events"
        )
    message = _load_message(caplog)
    assert "relation=events mode=overwrite_partition rows=2 batches=2 seconds=" in message


def test_empty_load_logs_zero_rows(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _install(monkeypatch)
    with caplog.at_level(logging.INFO, logger="balt"):
        write_clickhouse(_spec(write_mode="append"), _result(_batch([])), dsn=DSN, table="events")
    message = _load_message(caplog)
    assert "relation=events mode=append rows=0 batches=1 seconds=" in message


def test_batch_progress_is_debug_only(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _install(monkeypatch)
    with caplog.at_level(logging.DEBUG, logger="balt"):
        write_clickhouse(
            _spec(write_mode="append"), _result(_batch([R1]), _batch([R2])), dsn=DSN, table="events"
        )
    records = [record for record in caplog.records if record.name.startswith("balt")]
    debug = [record for record in records if record.levelno == logging.DEBUG]
    assert len([record for record in records if record.levelno == logging.INFO]) == 1
    assert len(debug) == 2
    assert all("load progress relation=events batch=" in record.getMessage() for record in debug)
