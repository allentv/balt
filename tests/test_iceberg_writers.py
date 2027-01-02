"""Unit tests for the Iceberg writer's load lifecycle logging (fake catalog).

pyiceberg is an optional extra, so each test skips without it; the catalog
and table are fakes recording what the writer hands pyiceberg (draining
readers exactly like the real append does), so no REST catalog or object
store is involved.
"""

import logging
from collections.abc import Iterator
from typing import Any

import pyarrow as pa
import pytest

from balt.contracts import StreamSpec

SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("name", pa.string()),
    ]
)

ROW1 = {"id": 1, "name": "alice"}
ROW2 = {"id": 2, "name": "bob"}


def _spec(**kwargs: Any) -> StreamSpec:
    defaults: dict[str, Any] = {"name": "events", "schema": SCHEMA}
    defaults.update(kwargs)
    return StreamSpec(**defaults)


def _batch(rows: list[dict[str, Any]]) -> pa.RecordBatch:
    return pa.RecordBatch.from_pylist(rows, schema=SCHEMA)


def _result(*batches: pa.RecordBatch) -> Iterator[pa.RecordBatch]:
    return iter(batches)


class _FakeTable:
    """Records each write as ``(kind, rows, batches)`` after draining the input."""

    def __init__(self) -> None:
        self.writes: list[tuple[str, int, int]] = []

    def append(self, data: pa.Table | pa.RecordBatchReader) -> None:
        self._consume("append", data)

    def overwrite(
        self, data: pa.Table | pa.RecordBatchReader, overwrite_filter: Any = None
    ) -> None:
        self._consume("overwrite", data)

    def _consume(self, kind: str, data: pa.Table | pa.RecordBatchReader) -> None:
        table = data.read_all() if isinstance(data, pa.RecordBatchReader) else data
        batches = table.to_batches()
        self.writes.append((kind, table.num_rows, len(batches)))


class _FakeCatalog:
    def __init__(self) -> None:
        self.tables: dict[str, _FakeTable] = {}

    def table_exists(self, identifier: str) -> bool:
        return identifier in self.tables

    def create_table(self, identifier: str, schema: pa.Schema) -> _FakeTable:
        self.tables[identifier] = _FakeTable()
        return self.tables[identifier]

    def load_table(self, identifier: str) -> _FakeTable:
        return self.tables[identifier]


def _install(monkeypatch: pytest.MonkeyPatch) -> _FakeCatalog:
    """Patch the writer's catalog seam with a fake; the import stays lazy."""
    catalog = _FakeCatalog()

    def fake_load_catalog(*args: Any, **kwargs: Any) -> _FakeCatalog:
        return catalog

    monkeypatch.setattr("balt.writers.iceberg.load_iceberg_catalog", fake_load_catalog)
    return catalog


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


# --- Load lifecycle logging (add-stdlib-logging 2.2) -------------------------


def test_completed_load_logs_one_info_record(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    pytest.importorskip("pyiceberg")
    from balt.writers.iceberg import write_iceberg

    catalog = _install(monkeypatch)
    with caplog.at_level(logging.INFO, logger="balt"):
        write_iceberg(
            _spec(write_mode="append"),
            _result(_batch([ROW1]), _batch([ROW2])),
            table="events",
        )
    message = _load_message(caplog)
    assert "relation=events mode=append rows=2 batches=2 seconds=" in message
    assert catalog.tables["events"].writes == [("append", 2, 2)]


def test_empty_load_logs_zero_rows(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    pytest.importorskip("pyiceberg")
    from balt.writers.iceberg import write_iceberg

    _install(monkeypatch)
    with caplog.at_level(logging.INFO, logger="balt"):
        write_iceberg(_spec(write_mode="append"), _result(_batch([])), table="events")
    message = _load_message(caplog)
    assert "relation=events mode=append rows=0 batches=1 seconds=" in message


def test_materialized_overwrite_logs_info_record(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    pytest.importorskip("pyiceberg")
    from balt.writers.iceberg import write_iceberg

    catalog = _install(monkeypatch)
    with caplog.at_level(logging.INFO, logger="balt"):
        write_iceberg(
            _spec(),
            _result(_batch([ROW1]), _batch([ROW2])),
            table="events",
        )
    message = _load_message(caplog)
    assert "relation=events mode=overwrite_partition rows=2 batches=2 seconds=" in message
    assert catalog.tables["events"].writes == [("overwrite", 2, 2)]


def test_batch_progress_is_debug_only(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    pytest.importorskip("pyiceberg")
    from balt.writers.iceberg import write_iceberg

    _install(monkeypatch)
    with caplog.at_level(logging.DEBUG, logger="balt"):
        write_iceberg(
            _spec(write_mode="append"),
            _result(_batch([ROW1]), _batch([ROW2])),
            table="events",
        )
    records = [record for record in caplog.records if record.name.startswith("balt")]
    debug = [record for record in records if record.levelno == logging.DEBUG]
    assert len([record for record in records if record.levelno == logging.INFO]) == 1
    assert len(debug) == 2
    assert all("load progress relation=events batch=" in record.getMessage() for record in debug)
