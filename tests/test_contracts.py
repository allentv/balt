"""Core contract tests: window validation, StreamSpec rules, PyCapsule streams."""

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta, timezone

import pyarrow as pa
import pytest

from balt import Connector, ExtractResult, ExtractWindow, StreamSpec, as_batch_reader, to_table

SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("event_ts", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("payload", pa.string()),
    ]
)


def _window(start: datetime, end: datetime) -> ExtractWindow:
    return ExtractWindow(start=start, end=end)


def _make_batch(offset: int, size: int) -> pa.RecordBatch:
    return pa.record_batch(
        [
            pa.array(range(offset, offset + size), type=pa.int64()),
            pa.array(
                [datetime(2026, 1, 1, 10, tzinfo=UTC)] * size,
                type=pa.timestamp("us", tz="UTC"),
            ),
            pa.array([f"row-{offset + i}" for i in range(size)], type=pa.string()),
        ],
        schema=SCHEMA,
    )


class _CapsuleExporter:
    """Minimal ArrowStreamExportable delegating to a pa.RecordBatchReader."""

    def __init__(self, batches: list[pa.RecordBatch]) -> None:
        self._reader = pa.RecordBatchReader.from_batches(batches[0].schema, iter(batches))

    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object:
        return self._reader.__arrow_c_stream__(requested_schema)


# --- ExtractWindow ---------------------------------------------------------


def test_window_accepts_timezone_aware_bounds() -> None:
    window = _window(datetime(2026, 1, 1, 10, tzinfo=UTC), datetime(2026, 1, 1, 11, tzinfo=UTC))
    assert window.start < window.end
    assert window.partition_column is None


def test_spec_3_2_window_rejects_naive_start() -> None:
    with pytest.raises(ValueError, match="ExtractWindow.start must be timezone-aware"):
        _window(datetime(2026, 1, 1, 10), datetime(2026, 1, 1, 11, tzinfo=UTC))


def test_window_rejects_naive_end() -> None:
    with pytest.raises(ValueError, match="ExtractWindow.end must be timezone-aware"):
        _window(datetime(2026, 1, 1, 10, tzinfo=UTC), datetime(2026, 1, 1, 11))


def test_window_rejects_equal_bounds() -> None:
    start = datetime(2026, 1, 1, 10, tzinfo=UTC)
    with pytest.raises(ValueError, match="end > start"):
        _window(start, start)


def test_window_rejects_end_before_start() -> None:
    start = datetime(2026, 1, 1, 10, tzinfo=UTC)
    with pytest.raises(ValueError, match="end > start"):
        _window(start, start - timedelta(hours=1))


def test_window_accepts_non_utc_offset() -> None:
    plus_five = timezone(timedelta(hours=5))
    window = _window(
        datetime(2026, 1, 1, 15, tzinfo=plus_five),
        datetime(2026, 1, 1, 16, tzinfo=UTC),
    )
    assert window.end > window.start


# --- StreamSpec ------------------------------------------------------------


def test_stream_spec_defaults() -> None:
    spec = StreamSpec(name="events", schema=SCHEMA)
    assert spec.write_mode == "overwrite_partition"
    assert spec.primary_key == ()
    assert spec.partition_by == ()


def test_spec_2_4_stream_spec_merge_requires_primary_key() -> None:
    with pytest.raises(ValueError, match="non-empty primary_key"):
        StreamSpec(name="events", schema=SCHEMA, write_mode="merge")


def test_stream_spec_merge_with_primary_key_is_allowed() -> None:
    spec = StreamSpec(name="events", schema=SCHEMA, write_mode="merge", primary_key=("id",))
    assert spec.primary_key == ("id",)


def test_spec_1_3_stream_spec_rejects_naive_timestamp() -> None:
    schema = pa.schema([pa.field("event_ts", pa.timestamp("us"))])
    with pytest.raises(ValueError, match="must use tz='UTC'"):
        StreamSpec(name="events", schema=schema)


def test_stream_spec_rejects_non_utc_timestamp() -> None:
    schema = pa.schema([pa.field("event_ts", pa.timestamp("us", tz="US/Eastern"))])
    with pytest.raises(ValueError, match="must use tz='UTC'"):
        StreamSpec(name="events", schema=schema)


def test_stream_spec_accepts_utc_timestamp() -> None:
    spec = StreamSpec(name="events", schema=SCHEMA)
    assert spec.schema.field("event_ts").type.tz == "UTC"


def test_spec_2_5_stream_spec_rejects_columns_missing_from_schema() -> None:
    with pytest.raises(ValueError, match="not in schema"):
        StreamSpec(name="events", schema=SCHEMA, write_mode="merge", primary_key=("nope",))
    with pytest.raises(ValueError, match="not in schema"):
        StreamSpec(name="events", schema=SCHEMA, partition_by=("nope",))


def test_spec_2_1_connector_protocol_is_satisfied_structurally() -> None:
    class _Connector:
        name = "structural"

        def streams(self) -> tuple[StreamSpec, ...]:
            return (StreamSpec(name="events", schema=SCHEMA),)

        def extract(self, stream: str, window: ExtractWindow) -> ExtractResult:
            return iter(())

    connector: Connector = _Connector()
    assert connector.name == "structural"
    assert connector.streams()[0].name == "events"


# --- as_batch_reader / to_table -------------------------------------------


def test_spec_1_5_as_batch_reader_wraps_iterator() -> None:
    spec = StreamSpec(name="events", schema=SCHEMA)
    reader = as_batch_reader(spec, iter([_make_batch(0, 3), _make_batch(3, 2)]))
    assert reader.schema.equals(SCHEMA, check_metadata=False)
    assert [batch.num_rows for batch in reader] == [3, 2]


def test_spec_1_6_as_batch_reader_wraps_empty_iterator_with_spec_schema() -> None:
    spec = StreamSpec(name="events", schema=SCHEMA)
    reader = as_batch_reader(spec, iter(()))
    assert reader.schema.equals(SCHEMA, check_metadata=False)
    assert list(reader) == []


def test_spec_1_7_as_batch_reader_consumes_py_capsule_exporter() -> None:
    spec = StreamSpec(name="events", schema=SCHEMA)
    reader = as_batch_reader(spec, _CapsuleExporter([_make_batch(0, 3)]))
    assert reader.schema.equals(SCHEMA, check_metadata=False)
    assert sum(batch.num_rows for batch in reader) == 3


def test_spec_1_2_to_table_materializes_and_validates() -> None:
    spec = StreamSpec(name="events", schema=SCHEMA)
    table = to_table(spec, iter([_make_batch(0, 2), _make_batch(2, 1)]))
    assert table.num_rows == 3
    assert table.schema.equals(SCHEMA, check_metadata=False)


def test_to_table_empty_window_keeps_schema() -> None:
    spec = StreamSpec(name="events", schema=SCHEMA)
    table = to_table(spec, iter(()))
    assert table.num_rows == 0
    assert table.schema.equals(SCHEMA, check_metadata=False)


def test_to_table_rejects_mismatched_batches() -> None:
    spec = StreamSpec(name="events", schema=SCHEMA)
    wrong_schema = pa.schema([pa.field("id", pa.int64())])
    wrong = pa.record_batch([pa.array([1], type=pa.int64())], schema=wrong_schema)
    with pytest.raises(ValueError, match="does not match spec.schema"):
        to_table(spec, iter([wrong]))


def test_spec_1_4_connector_batches_are_streamed_as_iterator() -> None:
    """The documented iterator form round-trips through the contract helpers."""

    class _BatchConnector:
        name = "batches"

        def streams(self) -> tuple[StreamSpec, ...]:
            return (StreamSpec(name="events", schema=SCHEMA),)

        def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
            return iter([_make_batch(0, 4)])

    connector: Connector = _BatchConnector()
    spec = connector.streams()[0]
    reader = as_batch_reader(spec, connector.extract(spec.name, _window(
        datetime(2026, 1, 1, 10, tzinfo=UTC), datetime(2026, 1, 1, 11, tzinfo=UTC)
    )))
    assert sum(batch.num_rows for batch in reader) == 4


def test_spec_1_1_stream_maps_onto_arrow_ipc_messages() -> None:
    """SPEC 1.1: one Schema message followed by zero or more RecordBatch messages."""
    spec = StreamSpec(name="events", schema=SCHEMA)
    sink = pa.BufferOutputStream()
    with pa.ipc.RecordBatchStreamWriter(sink, spec.schema) as writer:
        for batch in (_make_batch(0, 3), _make_batch(3, 2)):
            writer.write_batch(batch)
    kinds = [
        str(message.type)
        for message in pa.ipc.MessageReader.open_stream(sink.getvalue())
    ]
    assert kinds == ["schema", "record batch", "record batch"]

    # zero batches: the schema message alone is still a valid stream
    empty = pa.BufferOutputStream()
    with pa.ipc.RecordBatchStreamWriter(empty, spec.schema):
        pass
    empty_kinds = [
        str(message.type) for message in pa.ipc.MessageReader.open_stream(empty.getvalue())
    ]
    assert empty_kinds == ["schema"]


def test_spec_2_3_stream_spec_rejects_unknown_write_mode() -> None:
    with pytest.raises(ValueError, match="write_mode"):
        StreamSpec(name="events", schema=SCHEMA, write_mode="upsert")  # type: ignore[arg-type]
