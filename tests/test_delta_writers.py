"""Unit tests for the Delta Lake writer's load lifecycle logging (local storage).

deltalake is an optional extra, so each test skips without it (the house
pattern from tests/test_integration.py); the target is a plain local
directory, so no S3/compose service is involved.
"""

import logging
from collections.abc import Iterator
from pathlib import Path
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
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    pytest.importorskip("deltalake")
    from balt.writers.delta import write_delta

    location = str(tmp_path / "delta-events")
    with caplog.at_level(logging.INFO, logger="balt"):
        write_delta(
            _spec(write_mode="append"),
            _result(_batch([ROW1]), _batch([ROW2])),
            location=location,
        )
    message = _load_message(caplog)
    assert f"relation={location} mode=append rows=2 batches=2 seconds=" in message


def test_empty_load_logs_zero_rows(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    pytest.importorskip("deltalake")
    from balt.writers.delta import write_delta

    location = str(tmp_path / "delta-events")
    with caplog.at_level(logging.INFO, logger="balt"):
        write_delta(_spec(write_mode="append"), _result(_batch([])), location=location)
    message = _load_message(caplog)
    assert f"relation={location} mode=append rows=0 batches=1 seconds=" in message


def test_materialized_overwrite_logs_info_record(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    pytest.importorskip("deltalake")
    from balt.writers.delta import write_delta

    location = str(tmp_path / "delta-events")
    write_delta(_spec(write_mode="append"), _result(_batch([ROW1])), location=location)
    caplog.clear()
    with caplog.at_level(logging.INFO, logger="balt"):
        write_delta(
            _spec(),
            _result(_batch([ROW1]), _batch([ROW2])),
            location=location,
        )
    message = _load_message(caplog)
    assert f"relation={location} mode=overwrite_partition rows=2 batches=2 seconds=" in message


def test_no_per_batch_record_even_at_debug(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    # The Delta writer materializes with no per-batch loop: even a DEBUG host
    # sees exactly the one completion record.
    pytest.importorskip("deltalake")
    from balt.writers.delta import write_delta

    location = str(tmp_path / "delta-events")
    with caplog.at_level(logging.DEBUG, logger="balt"):
        write_delta(
            _spec(write_mode="append"),
            _result(_batch([ROW1]), _batch([ROW2])),
            location=location,
        )
    message = _load_message(caplog)
    assert f"relation={location} mode=append rows=2 batches=2 seconds=" in message
