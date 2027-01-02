"""Unit tests for the BigQuery writer: fake client recording jobs, configs, and DML.

google-cloud-bigquery is a dev dependency; the writer's ``_client`` seam is
monkeypatched so no ADC credentials or network access are involved (the house
pattern from ``tests/test_bigquery_connector.py``). The fake records every job
submission and ``.result()`` completion in order, plus created/deleted tables,
job configs, and the staged Parquet bytes, so the assertions can check job
plans, DML text, the SPEC 4.4 empty-load branches, and job-level atomicity
ordering (SPEC 5.10).
"""

import io
import logging
import subprocess
import sys
from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime
from typing import Any

import google.cloud.bigquery as bq
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from balt.contracts import StreamSpec
from balt.writers import bigquery as bigquery_writer
from balt.writers.bigquery import write_bigquery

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
R5 = {"id": 5, "region": None, "event_date": DAY1, "event_ts": TS1, "payload": "e"}
R6 = {"id": 6, "region": "eu", "event_date": None, "event_ts": TS1, "payload": "f"}

DELETE_SQL = "DELETE FROM `balt`.`events` WHERE region = 'eu'"
MERGE_SQL = (
    "MERGE INTO `balt`.`events` AS t USING `balt`.`events__balt_staging` AS s ON t.`id` = s.`id` "
    "WHEN MATCHED THEN UPDATE SET `region` = s.`region`, `event_date` = s.`event_date`, "
    "`event_ts` = s.`event_ts`, `payload` = s.`payload` "
    "WHEN NOT MATCHED THEN INSERT (`id`, `region`, `event_date`, `event_ts`, `payload`) "
    "VALUES (s.`id`, s.`region`, s.`event_date`, s.`event_ts`, s.`payload`)"
)
STAGING = "balt.events__balt_staging"


def _spec(**kwargs: Any) -> StreamSpec:
    defaults: dict[str, Any] = {"name": "events", "schema": SCHEMA}
    defaults.update(kwargs)
    return StreamSpec(**defaults)


def _result(*batches: pa.RecordBatch) -> Iterator[pa.RecordBatch]:
    return iter(batches)


def _batch(rows: list[dict[str, Any]], schema: pa.Schema = SCHEMA) -> pa.RecordBatch:
    data = {name: [row[name] for row in rows] for name in schema.names}
    return pa.RecordBatch.from_pydict(data, schema=schema)


class _FakeJob:
    def __init__(self, log: list[tuple[str, str]], kind: str, payload: str) -> None:
        self._log = log
        self._kind = kind
        self._payload = payload

    def result(self) -> None:
        self._log.append((f"{self._kind}.done", self._payload))


class _FakeClient:
    """Records job submissions/completions in order plus table lifecycle calls."""

    def __init__(self, fail_when: Callable[[str], bool] | None) -> None:
        self.project = "adc-project"
        self.log: list[tuple[str, str]] = []
        self.seen: list[tuple[str | None, str | None]] = []
        self.created: list[tuple[Any, bool]] = []
        self.deleted: list[tuple[str, bool]] = []
        self.loads: list[dict[str, Any]] = []
        self._fail_when = fail_when

    def create_table(self, table: Any, exists_ok: bool = False) -> Any:
        self.created.append((table, exists_ok))
        return table

    def query(self, sql: str, job_config: Any | None = None) -> _FakeJob:
        self._submit("query", sql)
        return _FakeJob(self.log, "query", sql)

    def load_table_from_file(
        self,
        source: Any,
        destination: str,
        job_config: Any | None = None,
        rewind: bool = False,
        **kwargs: Any,
    ) -> _FakeJob:
        self._submit("load", destination)
        if rewind:
            source.seek(0)
        self.loads.append(
            {"destination": destination, "config": job_config, "bytes": source.read()}
        )
        return _FakeJob(self.log, "load", destination)

    def delete_table(self, table: str, not_found_ok: bool = False, **kwargs: Any) -> None:
        self.deleted.append((table, not_found_ok))

    def _submit(self, kind: str, payload: str) -> None:
        self.log.append((kind, payload))
        if self._fail_when is not None and self._fail_when(f"{kind}:{payload}"):
            raise RuntimeError("simulated job failure")


def _install(
    monkeypatch: pytest.MonkeyPatch, *, fail_when: Callable[[str], bool] | None = None
) -> _FakeClient:
    """Patch the writer's ``_client`` seam with a fake recording jobs and tables."""
    client = _FakeClient(fail_when)

    def factory(project: str | None, location: str | None) -> _FakeClient:
        client.seen.append((project, location))
        return client

    monkeypatch.setattr(bigquery_writer, "_client", factory)
    return client


def _parquet(load: dict[str, Any]) -> pa.Table:
    return pq.read_table(io.BytesIO(load["bytes"]))


# --- table creation from the declared schema (never from data) --------------


def test_fresh_table_created_from_declared_schema_with_partitioning(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _install(monkeypatch)
    spec = _spec(schema=DDL_SCHEMA, partition_by=("day",))
    write_bigquery(spec, _result(), table="balt.metrics")  # empty load: creation only
    (table, exists_ok), = client.created
    assert exists_ok is True
    assert (table.project, table.dataset_id, table.table_id) == ("adc-project", "balt", "metrics")
    assert [(field.name, field.field_type, field.mode) for field in table.schema] == [
        ("id", "INTEGER", "NULLABLE"),
        ("flag", "BOOLEAN", "NULLABLE"),
        ("score", "FLOAT", "NULLABLE"),
        ("label", "STRING", "NULLABLE"),
        ("amount", "NUMERIC", "NULLABLE"),
        ("day", "DATE", "NULLABLE"),
        ("ts", "TIMESTAMP", "NULLABLE"),
        ("blob", "BYTES", "NULLABLE"),
    ]
    assert (table.schema[4].precision, table.schema[4].scale) == (18, 2)
    assert table.time_partitioning.field == "day"
    assert table.time_partitioning.type_ == "DAY"
    assert client.log == []  # an empty partitioned load runs no jobs (4.4)


def test_extra_data_column_never_reaches_any_job(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _install(monkeypatch)
    extended = SCHEMA.append(pa.field("note", pa.string()))
    batch = _batch([{**R1, "note": "private"}], schema=extended)
    with pytest.raises(ValueError, match="spec.schema"):
        write_bigquery(_spec(write_mode="append"), _result(batch), table="balt.events")
    assert client.log == []
    assert client.created == []  # data is materialized before any table/job work


# --- append ------------------------------------------------------------------


def test_append_runs_one_write_append_load_with_valid_parquet(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _install(monkeypatch)
    write_bigquery(_spec(write_mode="append"), _result(_batch([R1, R2])), table="balt.events")
    assert client.log == [("load", "balt.events"), ("load.done", "balt.events")]
    (load,) = client.loads
    config = load["config"]
    assert config.source_format == bq.SourceFormat.PARQUET
    assert config.write_disposition == bq.WriteDisposition.WRITE_APPEND
    assert [(field.name, field.field_type) for field in config.schema] == [
        ("id", "INTEGER"),
        ("region", "STRING"),
        ("event_date", "DATE"),
        ("event_ts", "TIMESTAMP"),
        ("payload", "STRING"),
    ]
    loaded = _parquet(load)
    assert loaded.schema.equals(SCHEMA, check_metadata=False)
    assert loaded.to_pylist() == [R1, R2]


# --- overwrite_partition job plans ------------------------------------------


def test_partitioned_overwrite_truncates_each_affected_partition_decorator(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _install(monkeypatch)
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    write_bigquery(spec, _result(_batch([R1, R2, R3, R4])), table="balt.events")
    assert client.log == [
        ("load", "balt.events$20260101"),
        ("load.done", "balt.events$20260101"),
        ("load", "balt.events$20260108"),
        ("load.done", "balt.events$20260108"),
    ]
    assert all(
        load["config"].write_disposition == bq.WriteDisposition.WRITE_TRUNCATE
        for load in client.loads
    )
    # each decorator load carries exactly that partition's rows (the service
    # rejects a decorator that does not match the column values)
    assert [_parquet(load).num_rows for load in client.loads] == [3, 1]
    assert [row["id"] for row in _parquet(client.loads[0]).to_pylist()] == [1, 2, 3]
    assert _parquet(client.loads[1]).to_pylist() == [R4]


def test_null_partition_value_falls_back_to_delete_then_append(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _install(monkeypatch)
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    write_bigquery(spec, _result(_batch([R1, R6])), table="balt.events")
    delete = (
        "DELETE FROM `balt`.`events` WHERE "
        "(`event_date` = DATE '2026-01-01') OR (`event_date` IS NULL)"
    )
    assert client.log == [
        ("query", delete),
        ("query.done", delete),
        ("load", "balt.events"),
        ("load.done", "balt.events"),
    ]
    assert client.loads[0]["config"].write_disposition == bq.WriteDisposition.WRITE_APPEND


def test_non_day_partition_column_falls_back_to_delete_then_append(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _install(monkeypatch)
    spec = _spec(write_mode="overwrite_partition", partition_by=("region",))
    write_bigquery(spec, _result(_batch([R1, R3, R5])), table="balt.events")
    delete = (
        "DELETE FROM `balt`.`events` WHERE (`region` = 'eu') OR (`region` = 'us') "
        "OR (`region` IS NULL)"
    )
    assert client.log == [
        ("query", delete),
        ("query.done", delete),
        ("load", "balt.events"),
        ("load.done", "balt.events"),
    ]
    assert client.loads[0]["config"].write_disposition == bq.WriteDisposition.WRITE_APPEND


def test_composite_partition_delete_binds_date_and_timestamp_literals(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _install(monkeypatch)
    spec = _spec(write_mode="overwrite_partition", partition_by=("region", "event_date"))
    write_bigquery(spec, _result(_batch([R1, R2, R3, R4])), table="balt.events")
    delete = (
        "DELETE FROM `balt`.`events` WHERE "
        "(`region` = 'eu' AND `event_date` = DATE '2026-01-01') OR "
        "(`region` = 'us' AND `event_date` = DATE '2026-01-01') OR "
        "(`region` = 'eu' AND `event_date` = DATE '2026-01-08')"
    )
    assert client.log[0] == ("query", delete)

    client = _install(monkeypatch)
    spec = _spec(write_mode="overwrite_partition", partition_by=("region", "event_ts"))
    write_bigquery(spec, _result(_batch([R1, R2, R3, R4])), table="balt.events")
    delete = (
        "DELETE FROM `balt`.`events` WHERE "
        "(`region` = 'eu' AND `event_ts` = TIMESTAMP '2026-01-01 10:30:00+00:00') OR "
        "(`region` = 'eu' AND `event_ts` = TIMESTAMP '2026-01-01 11:30:00+00:00') OR "
        "(`region` = 'us' AND `event_ts` = TIMESTAMP '2026-01-01 10:30:00+00:00')"
    )
    assert client.log[0] == ("query", delete)


def test_spec_5_10_predicated_overwrite_deletes_first_then_appends(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _install(monkeypatch)
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    predicate = "region = 'eu' AND event_date < DATE '2026-02-01'"
    write_bigquery(spec, _result(_batch([R1])), table="balt.events", predicate=predicate)
    # job-level atomicity ordering: the delete's .result() completes before
    # the load job is even submitted
    assert client.log == [
        ("query", f"DELETE FROM `balt`.`events` WHERE {predicate}"),
        ("query.done", f"DELETE FROM `balt`.`events` WHERE {predicate}"),
        ("load", "balt.events"),
        ("load.done", "balt.events"),
    ]


def test_unpartitioned_overwrite_truncates_the_whole_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _install(monkeypatch)
    write_bigquery(_spec(), _result(_batch([R1])), table="balt.events")
    assert client.log == [("load", "balt.events"), ("load.done", "balt.events")]
    assert client.loads[0]["config"].write_disposition == bq.WriteDisposition.WRITE_TRUNCATE
    assert client.created[0][0].time_partitioning is None


# --- merge -------------------------------------------------------------------


def test_merge_stages_then_merges_on_primary_key(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _install(monkeypatch)
    spec = _spec(write_mode="merge", primary_key=("id",))
    write_bigquery(spec, _result(_batch([R1, R3])), table="balt.events")
    assert client.log == [
        ("load", STAGING),
        ("load.done", STAGING),
        ("query", MERGE_SQL),
        ("query.done", MERGE_SQL),
    ]
    # WRITE_TRUNCATE keeps reruns converging (SPEC 4.1): staging is replaced
    assert client.loads[0]["config"].write_disposition == bq.WriteDisposition.WRITE_TRUNCATE
    assert client.deleted == [(STAGING, True)]


def test_merge_staging_dropped_when_the_merge_job_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _install(monkeypatch, fail_when=lambda event: event.startswith("query:MERGE"))
    spec = _spec(write_mode="merge", primary_key=("id",))
    with pytest.raises(RuntimeError, match="simulated job failure"):
        write_bigquery(spec, _result(_batch([R1])), table="balt.events")
    assert client.log == [("load", STAGING), ("load.done", STAGING), ("query", MERGE_SQL)]
    assert client.deleted == [(STAGING, True)]  # cleanup runs in finally


def test_merge_staging_dropped_when_the_staging_load_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _install(monkeypatch, fail_when=lambda event: event.startswith("load:"))
    spec = _spec(write_mode="merge", primary_key=("id",))
    with pytest.raises(RuntimeError, match="simulated job failure"):
        write_bigquery(spec, _result(_batch([R1])), table="balt.events")
    assert client.log == [("load", STAGING)]  # no MERGE runs after a failed staging load
    assert client.deleted == [(STAGING, True)]


# --- SPEC 4.4 empty-load branches at job granularity -------------------------


def test_empty_partitioned_overwrite_runs_no_jobs(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _install(monkeypatch)
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    write_bigquery(spec, _result(), table="balt.events")
    assert client.log == []  # unrelated partitions survive; no error
    assert client.loads == []


def test_empty_predicated_overwrite_still_deletes(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _install(monkeypatch)
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    write_bigquery(spec, _result(), table="balt.events", predicate="region = 'eu'")
    assert client.log == [("query", DELETE_SQL), ("query.done", DELETE_SQL)]
    assert client.loads == []  # nothing to load, but the delete job ran


def test_empty_unpartitioned_overwrite_still_truncates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _install(monkeypatch)
    write_bigquery(_spec(), _result(), table="balt.events")
    truncate = "TRUNCATE TABLE `balt`.`events`"
    assert client.log == [("query", truncate), ("query.done", truncate)]
    assert client.loads == []


def test_empty_append_runs_no_jobs(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _install(monkeypatch)
    write_bigquery(_spec(write_mode="append"), _result(), table="balt.events")
    assert client.log == []


def test_empty_merge_runs_no_jobs(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _install(monkeypatch)
    spec = _spec(write_mode="merge", primary_key=("id",))
    write_bigquery(spec, _result(), table="balt.events")
    assert client.log == []
    assert client.deleted == []


# --- job-level atomicity (SPEC 5.10) ----------------------------------------


def test_failure_between_jobs_stops_the_plan_and_propagates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _install(monkeypatch, fail_when=lambda event: event.startswith("load:"))
    spec = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    with pytest.raises(RuntimeError, match="simulated job failure"):
        write_bigquery(spec, _result(_batch([R1])), table="balt.events", predicate="region = 'eu'")
    # the delete completed (partition cleared), the load failed atomically:
    # no rows written, no further jobs, and the failure surfaces to the caller
    assert client.log == [("query", DELETE_SQL), ("query.done", DELETE_SQL), ("load", "balt.events")]
    assert client.loads == []


# --- arguments and lazy client (SPEC 5.10) ----------------------------------


def test_missing_table_argument_names_the_argument() -> None:
    omitted: dict[str, Any] = {}  # call site genuinely passes no `table`
    with pytest.raises(TypeError) as excinfo:
        write_bigquery(_spec(), _result(), **omitted)
    assert "table" in str(excinfo.value)


@pytest.mark.parametrize(
    "bad_table",
    ["", None, "events", "a.b.c.d", "balt..events", "bad-name.events"],
    ids=["empty", "none", "one-part", "four-parts", "blank-part", "bad-ident"],
)
def test_invalid_table_id_names_the_table_argument(
    monkeypatch: pytest.MonkeyPatch, bad_table: Any
) -> None:
    client = _install(monkeypatch)
    with pytest.raises(ValueError) as excinfo:
        write_bigquery(_spec(write_mode="append"), _result(_batch([R1])), table=bad_table)
    assert "table" in str(excinfo.value)
    assert client.seen == []  # validated before any client is built
    assert client.log == [] and client.created == []


def test_missing_extra_error_names_the_install_target(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(sys.modules, "google.cloud.bigquery", None)
    with pytest.raises(ImportError) as excinfo:
        write_bigquery(_spec(write_mode="append"), _result(_batch([R1])), table="balt.events")
    assert "balt-etl[bigquery]" in str(excinfo.value)


def test_importing_balt_writers_never_pulls_the_bigquery_sdk() -> None:
    script = (
        "import sys\n"
        "\n"
        "class _Blocker:\n"
        "    def find_spec(self, fullname, path=None, target=None):\n"
        "        if fullname.startswith('google.cloud.bigquery'):\n"
        "            raise ImportError('google-cloud-bigquery is not installed')\n"
        "        return None\n"
        "\n"
        "sys.meta_path.insert(0, _Blocker())\n"
        "import balt.writers\n"
        "from balt.writers.bigquery import write_bigquery  # module import must be SDK-free\n"
        "assert 'google.cloud.bigquery' not in sys.modules\n"
    )
    completed = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=120
    )
    assert completed.returncode == 0, completed.stderr


def test_project_and_location_come_from_arguments_never_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BALT_BIGQUERY_PROJECT", "env-project")
    monkeypatch.setenv("BALT_BIGQUERY_LOCATION", "env-location")
    client = _install(monkeypatch)
    write_bigquery(
        _spec(write_mode="append"),
        _result(_batch([R1])),
        table="balt.events",
        project="arg-project",
        location="arg-region",
    )
    write_bigquery(_spec(write_mode="append"), _result(_batch([R1])), table="balt.events")
    assert client.seen == [("arg-project", "arg-region"), (None, None)]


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
        write_bigquery(
            _spec(write_mode="append"), _result(_batch([R1]), _batch([R2])), table="balt.events"
        )
    message = _load_message(caplog)
    assert "relation=balt.events mode=append rows=2 batches=2 seconds=" in message


def test_empty_load_logs_zero_rows(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _install(monkeypatch)
    with caplog.at_level(logging.INFO, logger="balt"):
        write_bigquery(_spec(write_mode="append"), _result(_batch([])), table="balt.events")
    message = _load_message(caplog)
    assert "relation=balt.events mode=append rows=0 batches=1 seconds=" in message


def test_no_per_batch_record_even_at_debug(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    # The materialized BigQuery path has no per-batch loop: even a DEBUG host
    # sees exactly the one completion record.
    _install(monkeypatch)
    with caplog.at_level(logging.DEBUG, logger="balt"):
        write_bigquery(
            _spec(write_mode="append"), _result(_batch([R1]), _batch([R2])), table="balt.events"
        )
    message = _load_message(caplog)
    assert "relation=balt.events mode=append rows=2 batches=2 seconds=" in message
