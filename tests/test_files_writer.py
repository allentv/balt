"""Unit tests for the flat-file writers (Parquet, CSV, JSONL): load lifecycle logging.

Every file writer materializes with ``to_table`` first, so its INFO record
counts rows and batches from Arrow table metadata. Only the JSONL dumper
iterates batches, so only it emits per-batch DEBUG progress.
"""

import logging
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from balt.contracts import ExtractResult, StreamSpec
from balt.writers.files import write_csv, write_jsonl, write_parquet

SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("name", pa.string()),
    ]
)

ROW1 = {"id": 1, "name": "alice"}
ROW2 = {"id": 2, "name": "bob"}

WRITERS: list[Callable[[StreamSpec, ExtractResult, str], None]] = [
    write_parquet,
    write_csv,
    write_jsonl,
]


def _spec(**kwargs: Any) -> StreamSpec:
    defaults: dict[str, Any] = {"name": "events", "schema": SCHEMA}
    defaults.update(kwargs)
    return StreamSpec(**defaults)


def _batch(rows: list[dict[str, Any]]) -> pa.RecordBatch:
    return pa.RecordBatch.from_pylist(rows, schema=SCHEMA)


def _result(*batches: pa.RecordBatch) -> Iterator[pa.RecordBatch]:
    return iter(batches)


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


@pytest.mark.parametrize("writer", WRITERS, ids=["parquet", "csv", "jsonl"])
def test_completed_load_logs_one_info_record(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, writer: Callable[[StreamSpec, ExtractResult, str], None]
) -> None:
    path = str(tmp_path / "events.out")
    with caplog.at_level(logging.INFO, logger="balt"):
        writer(_spec(), _result(_batch([ROW1]), _batch([ROW2])), path)
    message = _load_message(caplog)
    assert f"relation={path} mode=overwrite_partition rows=2 batches=2 seconds=" in message
    assert Path(path).is_file()


@pytest.mark.parametrize("writer", WRITERS, ids=["parquet", "csv", "jsonl"])
def test_empty_load_logs_zero_rows(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, writer: Callable[[StreamSpec, ExtractResult, str], None]
) -> None:
    path = str(tmp_path / "events.out")
    with caplog.at_level(logging.INFO, logger="balt"):
        writer(_spec(), _result(_batch([])), path)
    message = _load_message(caplog)
    assert f"relation={path} mode=overwrite_partition rows=0 batches=1 seconds=" in message


def test_jsonl_batch_progress_is_debug_only(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    path = str(tmp_path / "events.jsonl")
    with caplog.at_level(logging.DEBUG, logger="balt"):
        write_jsonl(_spec(), _result(_batch([ROW1]), _batch([ROW2])), path=path)
    records = [record for record in caplog.records if record.name.startswith("balt")]
    debug = [record for record in records if record.levelno == logging.DEBUG]
    assert len([record for record in records if record.levelno == logging.INFO]) == 1
    assert len(debug) == 2
    assert all(
        f"load progress relation={path} batch=" in record.getMessage() for record in debug
    )


def test_no_per_batch_record_even_at_debug(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    # Parquet and CSV write the table in one call: even a DEBUG host sees
    # exactly the one completion record.
    path = str(tmp_path / "events.parquet")
    with caplog.at_level(logging.DEBUG, logger="balt"):
        write_parquet(_spec(), _result(_batch([ROW1]), _batch([ROW2])), path=path)
    message = _load_message(caplog)
    assert f"relation={path} mode=overwrite_partition rows=2 batches=2 seconds=" in message
