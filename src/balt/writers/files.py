"""Flat-file writers (Parquet, CSV, JSONL) built on pyarrow.

All writers take ``(spec, result, path, ...)``: the extracted stream is converted
with the core contract helpers and validated against ``spec.schema`` first.
"""

import json
from collections.abc import Sequence
from datetime import date, time
from decimal import Decimal
from pathlib import Path
from typing import Any, BinaryIO

import pyarrow as pa
import pyarrow.csv
import pyarrow.parquet as pq
from pyarrow.fs import FileSystem

from balt.contracts import ExtractResult, StreamSpec, to_table

__all__ = ["write_csv", "write_jsonl", "write_parquet"]


def write_parquet(
    spec: StreamSpec,
    result: ExtractResult,
    path: str | Path,
    *,
    partition_by: Sequence[str] | None = None,
    filesystem: FileSystem | None = None,
) -> None:
    """Write a stream as Parquet, hive-partitioned when partition columns are set.

    ``partition_by`` defaults to ``spec.partition_by``; pass ``()`` to force a
    flat file. ``filesystem`` may target object storage (``pa.fs.S3FileSystem``).
    """
    columns = list(spec.partition_by if partition_by is None else partition_by)
    table = to_table(spec, result)
    if columns:
        pq.write_to_dataset(
            table, root_path=str(path), partition_cols=columns, filesystem=filesystem
        )
    else:
        pq.write_table(table, str(path), filesystem=filesystem)


def write_csv(
    spec: StreamSpec,
    result: ExtractResult,
    path: str | Path,
    *,
    filesystem: FileSystem | None = None,
) -> None:
    """Write a header CSV (timestamps ISO-8601) with ``pyarrow.csv``."""
    table = to_table(spec, result)
    if filesystem is None:
        pyarrow.csv.write_csv(table, str(path))
    else:
        with filesystem.open_output_stream(str(path)) as sink:
            pyarrow.csv.write_csv(table, sink)


def write_jsonl(
    spec: StreamSpec,
    result: ExtractResult,
    path: str | Path,
    *,
    filesystem: FileSystem | None = None,
) -> None:
    """Write newline-delimited JSON.

    pyarrow ships no JSON writer, so rows are serialized from Arrow batches with
    the standard library — batch by batch, never one flat Python list.
    """
    table = to_table(spec, result)
    if filesystem is None:
        with open(path, "wb") as sink:
            _dump_jsonl(table, sink)
    else:
        with filesystem.open_output_stream(str(path)) as sink:
            _dump_jsonl(table, sink)


def _dump_jsonl(table: pa.Table, sink: BinaryIO | pa.NativeFile) -> None:
    for batch in table.to_batches():
        payload = "".join(
            json.dumps(row, default=_json_default, ensure_ascii=False) + "\n"
            for row in batch.to_pylist()
        )
        sink.write(payload.encode("utf-8"))


def _json_default(value: Any) -> str:
    """JSON encoding for Arrow-derived Python values (dates, decimals, bytes)."""
    if isinstance(value, (date, time)):  # datetime is a date subclass
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8", errors="replace")
    raise TypeError(f"object of type {type(value).__name__} is not JSON serializable")
