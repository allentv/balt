"""BALT 0.1 core contract: extraction windows, stream specs, and the connector protocol.

This module stays dependency-light on purpose: pyarrow only. No pyiceberg, no
deltalake, no Airflow, no cloud SDKs — connectors must remain destination-agnostic
and importable in the smallest possible environment.
"""

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime
from typing import Literal, Protocol

import pyarrow as pa

__all__ = [
    "ArrowStreamExportable",
    "Connector",
    "ExtractResult",
    "ExtractWindow",
    "StreamSpec",
    "WriteMode",
    "as_batch_reader",
    "to_table",
]

WriteMode = Literal["append", "overwrite_partition", "merge"]


@dataclass(frozen=True, slots=True)
class ExtractWindow:
    """Half-open, timezone-aware extraction window ``[start, end)``."""

    start: datetime
    end: datetime
    partition_column: str | None = None

    def __post_init__(self) -> None:
        if self.start.tzinfo is None or self.start.utcoffset() is None:
            raise ValueError(
                f"ExtractWindow.start must be timezone-aware, got naive datetime: {self.start!r}"
            )
        if self.end.tzinfo is None or self.end.utcoffset() is None:
            raise ValueError(
                f"ExtractWindow.end must be timezone-aware, got naive datetime: {self.end!r}"
            )
        if self.end <= self.start:
            raise ValueError(
                f"ExtractWindow requires end > start, got start={self.start!r}, end={self.end!r}"
            )


@dataclass(frozen=True, slots=True)
class StreamSpec:
    """Declares one named stream: fixed schema plus how writers should load it.

    ``partition_by`` defaults drive idempotent ``overwrite_partition`` loads keyed
    on the window's partition column; ``merge`` requires a primary key so writers
    never need Iceberg v2 equality deletes.
    """

    name: str
    schema: pa.Schema
    write_mode: WriteMode = "overwrite_partition"
    primary_key: tuple[str, ...] = ()
    partition_by: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.write_mode not in ("append", "overwrite_partition", "merge"):
            raise ValueError(
                f"stream {self.name!r}: write_mode {self.write_mode!r} is not one of "
                "'append', 'overwrite_partition', 'merge'"
            )
        if self.write_mode == "merge" and not self.primary_key:
            raise ValueError(
                f"stream {self.name!r}: write_mode='merge' requires a non-empty primary_key"
            )
        for column in self.schema:
            if isinstance(column.type, pa.TimestampType) and column.type.tz != "UTC":
                raise ValueError(
                    f"stream {self.name!r}: timestamp field {column.name!r} must use tz='UTC', "
                    f"got tz={column.type.tz!r}"
                )
        for column in (*self.primary_key, *self.partition_by):
            if self.schema.get_field_index(column) < 0:
                raise ValueError(f"stream {self.name!r}: column {column!r} not in schema")


class ArrowStreamExportable(Protocol):
    """Anything exposing the Arrow PyCapsule stream interface (zero-copy interop).

    Rust extractors (PyO3) implement ``__arrow_c_stream__`` and plug into BALT
    without copying: ``pa.RecordBatchReader.from_stream`` consumes them directly.
    """

    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object: ...


ExtractResult = Iterator[pa.RecordBatch] | ArrowStreamExportable


class Connector(Protocol):
    """A BALT connector: named streams of Arrow batches over bounded windows."""

    name: str

    def streams(self) -> tuple[StreamSpec, ...]: ...

    def extract(self, stream: str, window: ExtractWindow) -> ExtractResult: ...


def as_batch_reader(spec: StreamSpec, result: ExtractResult) -> pa.RecordBatchReader:
    """Adapt any ``ExtractResult`` to a ``pa.RecordBatchReader``.

    ``ArrowStreamExportable`` sources (including Rust/PyO3 extractors) are wrapped
    zero-copy via ``pa.RecordBatchReader.from_stream``; plain iterators of
    ``pa.RecordBatch`` are wrapped against the declared ``spec.schema``.
    """
    if hasattr(result, "__arrow_c_stream__"):
        return pa.RecordBatchReader.from_stream(result)
    return pa.RecordBatchReader.from_batches(spec.schema, result)


def to_table(spec: StreamSpec, result: ExtractResult) -> pa.Table:
    """Materialize an ``ExtractResult`` into a ``pa.Table`` validated against ``spec.schema``.

    Writers use this for partitioned appends, filtered overwrites, and merges;
    the Iceberg unpartitioned append path streams instead and never calls this.
    """
    reader = as_batch_reader(spec, result)
    try:
        batches = list(reader)
    finally:
        reader.close()
    for batch in batches:
        if not batch.schema.equals(spec.schema, check_metadata=False):
            raise ValueError(
                f"stream {spec.name!r}: batch schema does not match spec.schema\n"
                f"  got:      {batch.schema}\n"
                f"  expected: {spec.schema}"
            )
    return pa.Table.from_batches(batches, schema=spec.schema)
