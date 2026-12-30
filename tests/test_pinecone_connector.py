"""Unit tests for the Pinecone connector: checklist cases + window/filter scenarios.

The official SDK is faked at the ``pinecone.Pinecone`` seam (an in-memory
module injected into ``sys.modules`` — no live project or network is
involved): the fake index implements ``fetch_by_metadata``/``close``, records
every call, and its mutating methods raise, proving extraction is read-only.
The five-case checklist from AGENTS.md (populated / empty / idempotent /
error / schema drift) is joined by config precedence, server-filter
construction per time encoding, prefix scoping, pagination dedupe and id-sort
determinism, window boundary conversion, and batching.
"""

import math
import sys
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.pinecone import PineconeConnector, PineconeSettings, PineconeStream
from balt.contracts import ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("event_date", pa.string()),
        pa.field("event_ts", pa.timestamp("us", tz="UTC")),
        pa.field("payload", pa.string()),
    ]
)

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)

_ENV_VARS = (
    "BALT_PINECONE_API_KEY",
    "BALT_PINECONE_INDEX",
    "BALT_PINECONE_ENVIRONMENT",
    "BALT_PINECONE_NAMESPACE",
)


def _metadata(event_ts: Any = "2026-01-01T10:30:00+00:00", **extra: Any) -> dict[str, Any]:
    metadata: dict[str, Any] = {"event_date": "2026-01-01", "payload": "p"}
    metadata.update(extra)
    if event_ts is not None:
        metadata["event_ts"] = event_ts
    return metadata


def _time_value(encoding: str, hour: int, minute: int) -> Any:
    instant = datetime(2026, 1, 1, hour, minute, tzinfo=UTC)
    if encoding == "epoch_seconds":
        return int(instant.timestamp())
    if encoding == "epoch_millis":
        return int(instant.timestamp() * 1000)
    return instant.isoformat()


RECORDS: dict[str, dict[str, Any]] = {
    "1": _metadata("2026-01-01T10:30:00+00:00"),
    "2": _metadata("2026-01-01T11:30:00+00:00"),
}


class _PineconeError(Exception):
    """Stand-in for the SDK's base exception."""


class _NotFoundError(_PineconeError):
    """Stand-in for the SDK's 404 exception."""


class _PineconeConnectionError(_PineconeError):
    """Stand-in for the SDK's connection-failure exception."""


class _PineconeTimeoutError(_PineconeError):
    """Stand-in for the SDK's timeout exception."""


class _FakeVector:
    def __init__(self, metadata: dict[str, Any] | None) -> None:
        self.metadata = metadata


class _FakePagination:
    def __init__(self, next_token: str | None) -> None:
        self.next = next_token


class _FakePage:
    def __init__(
        self,
        vectors: dict[str, _FakeVector],
        pagination: _FakePagination | None = None,
    ) -> None:
        self.vectors = vectors
        self.pagination = pagination


class _FakeIndex:
    """In-memory index serving configured pages and recording every call.

    With ``pages`` each entry is one page of record ids, reached via opaque
    ``pagination_token`` values; without it every record ships on one page.
    ``fetch_error`` raises once ``fail_on_call`` (1-based) matches, letting a
    test fail mid-pagination. Every mutating method raises.
    """

    def __init__(
        self,
        records: dict[str, dict[str, Any]] | None = None,
        *,
        pages: list[list[str]] | None = None,
        fetch_error: Exception | None = None,
        fail_on_call: int | None = None,
    ) -> None:
        self.records = dict(records or {})
        self.pages = pages
        self.fetch_error = fetch_error
        self.fail_on_call = fail_on_call
        self.calls: list[dict[str, Any]] = []
        self.closed = False
        self.client_kwargs: dict[str, Any] = {}
        self.index_name: str | None = None

    def fetch_by_metadata(
        self,
        *,
        filter: dict[str, Any],
        namespace: str = "",
        limit: int | None = None,
        pagination_token: str | None = None,
    ) -> _FakePage:
        self.calls.append(
            {
                "filter": filter,
                "namespace": namespace,
                "limit": limit,
                "pagination_token": pagination_token,
            }
        )
        if self.fetch_error is not None and (
            self.fail_on_call is None or len(self.calls) == self.fail_on_call
        ):
            raise self.fetch_error
        if self.pages is None:
            return _FakePage(
                {ident: _FakeVector(meta) for ident, meta in self.records.items()}
            )
        position = 0 if pagination_token is None else int(pagination_token)
        token = str(position + 1) if position + 1 < len(self.pages) else None
        vectors = {ident: _FakeVector(self.records[ident]) for ident in self.pages[position]}
        return _FakePage(vectors, _FakePagination(token))

    def close(self) -> None:
        self.closed = True

    def upsert(self, *args: Any, **kwargs: Any) -> None:
        del args, kwargs
        raise AssertionError("extraction must never upsert")

    def update(self, *args: Any, **kwargs: Any) -> None:
        del args, kwargs
        raise AssertionError("extraction must never update")

    def delete(self, *args: Any, **kwargs: Any) -> None:
        del args, kwargs
        raise AssertionError("extraction must never delete")

    def start_import(self, *args: Any, **kwargs: Any) -> None:
        del args, kwargs
        raise AssertionError("extraction must never import")


class _FakeClient:
    """Stand-in for ``pinecone.Pinecone(...)``: resolves one index by name."""

    def __init__(self, owner: "_FakePineconeModule", **kwargs: Any) -> None:
        if owner.connect_error is not None:
            raise owner.connect_error
        owner.index_object.client_kwargs = kwargs
        self._owner = owner

    def index(self, name: str | None = None) -> _FakeIndex:
        self._owner.index_object.index_name = name
        if self._owner.index_error is not None:
            raise self._owner.index_error
        return self._owner.index_object


class _FakePineconeModule:
    """Stand-in for the ``pinecone`` module (any sys.modules object imports)."""

    PineconeError = _PineconeError
    NotFoundError = _NotFoundError
    PineconeConnectionError = _PineconeConnectionError
    PineconeTimeoutError = _PineconeTimeoutError

    def __init__(
        self,
        index: _FakeIndex,
        *,
        index_error: Exception | None = None,
        connect_error: Exception | None = None,
    ) -> None:
        self.index_object = index
        self.index_error = index_error
        self.connect_error = connect_error

    def Pinecone(self, **kwargs: Any) -> _FakeClient:  # noqa: N802 — mirrors the SDK
        return _FakeClient(self, **kwargs)


def _install(
    monkeypatch: pytest.MonkeyPatch,
    records: dict[str, dict[str, Any]] | None = None,
    *,
    pages: list[list[str]] | None = None,
    fetch_error: Exception | None = None,
    fail_on_call: int | None = None,
    index_error: Exception | None = None,
    connect_error: Exception | None = None,
) -> _FakeIndex:
    """Inject the fake ``pinecone`` module at the SDK seam; return its index."""
    index = _FakeIndex(records, pages=pages, fetch_error=fetch_error, fail_on_call=fail_on_call)
    module = _FakePineconeModule(index, index_error=index_error, connect_error=connect_error)
    monkeypatch.setitem(sys.modules, "pinecone", module)
    return index


def _stream(
    *,
    time_encoding: str = "iso8601",
    prefix: str | None = None,
    schema: pa.Schema = SCHEMA,
    time_field: str = "event_ts",
    name: str = "events",
) -> PineconeStream:
    return PineconeStream(
        spec=StreamSpec(name=name, schema=schema),
        time_field=time_field,
        time_encoding=time_encoding,
        prefix=prefix,
    )


def _connector(
    *,
    index: str | None = "gate-index",
    api_key: str | None = "sanitized-key",
    environment: str | None = None,
    namespace: str | None = None,
    streams: tuple[PineconeStream, ...] | None = None,
) -> PineconeConnector:
    return PineconeConnector(
        index,
        api_key=api_key,
        environment=environment,
        namespace=namespace,
        streams=streams if streams is not None else (_stream(),),
    )


def rows_of(*batches: pa.RecordBatch) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_pinecone_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ambient BALT_PINECONE_* variables must not leak into configuration tests."""
    for name in _ENV_VARS:
        monkeypatch.delenv(name, raising=False)


# --- configuration ----------------------------------------------------------


def test_settings_descriptions_name_environment_variables() -> None:
    for field, variable in (
        ("api_key", "BALT_PINECONE_API_KEY"),
        ("index", "BALT_PINECONE_INDEX"),
        ("environment", "BALT_PINECONE_ENVIRONMENT"),
        ("namespace", "BALT_PINECONE_NAMESPACE"),
    ):
        description = PineconeSettings.model_fields[field].description or ""
        assert variable in description


def test_env_only_resolution_reaches_the_fake_service(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_PINECONE_API_KEY", "env-key")
    monkeypatch.setenv("BALT_PINECONE_INDEX", "env-index")
    monkeypatch.setenv("BALT_PINECONE_ENVIRONMENT", "https://controller.env.test")
    monkeypatch.setenv("BALT_PINECONE_NAMESPACE", "env-ns")
    fake = _install(monkeypatch, RECORDS)
    list(_connector(index=None, api_key=None).extract("events", WINDOW))
    assert fake.client_kwargs == {
        "api_key": "env-key",
        "host": "https://controller.env.test",
    }
    assert fake.index_name == "env-index"
    assert fake.calls[0]["namespace"] == "env-ns"


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_PINECONE_API_KEY", "env-key")
    monkeypatch.setenv("BALT_PINECONE_INDEX", "env-index")
    monkeypatch.setenv("BALT_PINECONE_NAMESPACE", "env-ns")
    fake = _install(monkeypatch, RECORDS)
    list(
        _connector(
            index="ctor-index",
            api_key="ctor-key",
            namespace="ctor-ns",
        ).extract("events", WINDOW)
    )
    assert fake.client_kwargs == {"api_key": "ctor-key"}
    assert fake.index_name == "ctor-index"
    assert fake.calls[0]["namespace"] == "ctor-ns"


def test_default_namespace_is_the_index_default(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(monkeypatch, RECORDS)
    list(_connector().extract("events", WINDOW))
    assert fake.calls[0]["namespace"] == ""


def test_missing_api_key_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_PINECONE_API_KEY"):
        _connector(api_key=None).extract("events", WINDOW)


def test_missing_index_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_PINECONE_INDEX"):
        _connector(index=None).extract("events", WINDOW)


def test_missing_extra_names_the_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "pinecone", None)
    with pytest.raises(ImportError, match=r"balt-etl\[pinecone\]"):
        _connector().extract("events", WINDOW)


def test_unresolvable_index_names_env_var_and_preserves_cause(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    failure = _NotFoundError("No index named 'gate-index'")
    _install(monkeypatch, RECORDS, index_error=failure)
    with pytest.raises(ConnectionError, match="BALT_PINECONE_INDEX") as excinfo:
        _connector().extract("events", WINDOW)
    assert "No index named 'gate-index'" in str(excinfo.value)
    assert excinfo.value.__cause__ is failure


def test_connection_failure_is_chained(monkeypatch: pytest.MonkeyPatch) -> None:
    failure = _PineconeConnectionError("connection refused by service")
    _install(monkeypatch, RECORDS, connect_error=failure)
    with pytest.raises(ConnectionError, match="pinecone connection failed") as excinfo:
        _connector().extract("events", WINDOW)
    assert "connection refused by service" in str(excinfo.value)
    assert excinfo.value.__cause__ is failure


# --- streams ----------------------------------------------------------------


def test_streams_declares_the_spec() -> None:
    assert _connector().streams() == (_stream().spec,)


def test_unknown_stream_rejected() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "events" in str(excinfo.value)  # names the configured streams


def test_duplicate_stream_names_rejected_at_construction() -> None:
    with pytest.raises(ValueError, match="duplicate stream name"):
        _connector(streams=(_stream(), _stream()))


def test_bad_time_encoding_rejected_at_construction() -> None:
    with pytest.raises(ValueError, match="invalid time_encoding") as excinfo:
        _stream(time_encoding="unix_ms")
    assert "events" in str(excinfo.value)  # names the stream


def test_schema_missing_id_column_rejected_at_construction() -> None:
    schema = pa.schema(
        [
            pa.field("event_date", pa.string()),
            pa.field("event_ts", pa.timestamp("us", tz="UTC")),
        ]
    )
    with pytest.raises(ValueError, match="string 'id' column") as excinfo:
        _stream(schema=schema)
    assert "events" in str(excinfo.value)


def test_schema_non_string_id_column_rejected_at_construction() -> None:
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("event_ts", pa.timestamp("us", tz="UTC")),
        ]
    )
    with pytest.raises(ValueError, match="string 'id' column"):
        _stream(schema=schema)


def test_schema_missing_time_field_column_rejected_at_construction() -> None:
    with pytest.raises(ValueError, match="ingested_at") as excinfo:
        _stream(time_field="ingested_at")
    assert "events" in str(excinfo.value)  # names the stream


def test_schema_non_timestamp_time_field_rejected_at_construction() -> None:
    schema = pa.schema([pa.field("id", pa.string()), pa.field("event_ts", pa.string())])
    with pytest.raises(ValueError, match="timezone-aware timestamp") as excinfo:
        _stream(schema=schema)
    assert "event_ts" in str(excinfo.value)


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") -----


def test_1_populated_window_passes_contract(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 1 — populated window matching spec.schema."""
    _install(monkeypatch, RECORDS)
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": len(RECORDS)}


def test_2_empty_window_yields_valid_zero_row_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    _install(monkeypatch, {"1": _metadata("2026-01-01T09:00:00+00:00")})
    assert list(_connector().extract("events", WINDOW)) == []
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": 0}


def test_3_idempotent_rerun_emits_identical_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    _install(monkeypatch, RECORDS)
    first = rows_of(*_connector().extract("events", WINDOW))
    second = rows_of(*_connector().extract("events", WINDOW))
    assert first == second
    assert [row["id"] for row in first] == ["1", "2"]


def test_4_error_handling_raises_with_zero_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 4 — a refused page raises, chained, with zero batches emitted."""
    failure = _PineconeError("service refused the read")
    fake = _install(monkeypatch, RECORDS, fetch_error=failure, fail_on_call=2, pages=[["1"], ["2"]])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="pinecone read failed") as excinfo:
        emitted.extend(_connector().extract("events", WINDOW))
    assert "service refused the read" in str(excinfo.value)
    assert excinfo.value.__cause__ is failure
    assert emitted == []
    assert fake.closed


def test_5_schema_drift_missing_declared_column_raises_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Case 5 — a declared column missing from the source raises, never NULL-fills."""
    _install(monkeypatch, {"1": _metadata("2026-01-01T10:30:00+00:00", payload=None)})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="payload") as excinfo:
        emitted.extend(_connector().extract("events", WINDOW))
    assert "events" in str(excinfo.value)  # names the stream
    assert emitted == []


def test_source_gained_field_leaves_stream_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    """A metadata field added after the spec was declared never appears."""
    _install(
        monkeypatch,
        {"1": _metadata("2026-01-01T10:30:00+00:00", newly_added_col="x")},
    )
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert "newly_added_col" not in rows[0]
    assert list(rows[0]) == SCHEMA.names


# --- window semantics -------------------------------------------------------


def test_boundary_records_are_half_open(monkeypatch: pytest.MonkeyPatch) -> None:
    records = {
        "0959": _metadata("2026-01-01T09:59:00+00:00"),
        "1000": _metadata("2026-01-01T10:00:00+00:00"),
        "1159": _metadata("2026-01-01T11:59:59.999999+00:00"),
        "1200": _metadata("2026-01-01T12:00:00+00:00"),
    }
    _install(monkeypatch, records)
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["1000", "1159"]


def test_missing_time_field_is_excluded(monkeypatch: pytest.MonkeyPatch) -> None:
    records = {"1": _metadata(None), "2": _metadata("2026-01-01T10:30:00+00:00")}
    _install(monkeypatch, records)
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["2"]


def test_unparseable_time_raises_naming_stream_and_record_with_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install(monkeypatch, {"event#7": _metadata("yesterday")})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="not a valid iso8601 timestamp") as excinfo:
        emitted.extend(_connector().extract("events", WINDOW))
    message = str(excinfo.value)
    assert "events" in message and "event#7" in message
    assert emitted == []


@pytest.mark.parametrize("encoding", ["epoch_seconds", "epoch_millis", "iso8601"])
def test_time_encodings_select_the_same_window(
    monkeypatch: pytest.MonkeyPatch, encoding: str
) -> None:
    records = {
        "1": _metadata(_time_value(encoding, 9, 30)),
        "2": _metadata(_time_value(encoding, 10, 30)),
        "3": _metadata(_time_value(encoding, 11, 30)),
        "4": _metadata(_time_value(encoding, 12, 30)),
    }
    _install(monkeypatch, records)
    connector = _connector(streams=(_stream(time_encoding=encoding),))
    rows = rows_of(*connector.extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["2", "3"]
    assert rows[0]["event_ts"] == datetime(2026, 1, 1, 10, 30, tzinfo=UTC)


def test_historical_window_is_independent_of_current_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install(monkeypatch, {"1": _metadata("2020-06-01T12:00:00+00:00")})
    historical = ExtractWindow(
        start=datetime(2020, 6, 1, 11, tzinfo=UTC),
        end=datetime(2020, 6, 1, 13, tzinfo=UTC),
    )
    counts = assert_connector_contract(_connector(), historical)
    assert counts == {"events": 1}


# --- server-side filter construction ----------------------------------------


def test_epoch_seconds_filter_is_a_widened_half_open_range(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, 10, 0, 0, 500000, tzinfo=UTC),
        end=datetime(2026, 1, 1, 12, 0, 0, 500000, tzinfo=UTC),
    )
    records = {"1": _metadata(_time_value("epoch_seconds", 10, 30))}
    fake = _install(monkeypatch, records)
    connector = _connector(streams=(_stream(time_encoding="epoch_seconds"),))
    list(connector.extract("events", window))
    server_filter = fake.calls[0]["filter"]
    low = server_filter["$and"][0]["event_ts"]["$gte"]
    high = server_filter["$and"][1]["event_ts"]["$lt"]
    assert server_filter["$and"][0].keys() == {"event_ts"}
    assert server_filter["$and"][1].keys() == {"event_ts"}
    assert low == math.floor(window.start.timestamp())
    assert high == math.ceil(window.end.timestamp())
    assert low <= window.start.timestamp() < window.end.timestamp() < high + 1
    assert fake.calls[0]["limit"] == 10_000


def test_epoch_millis_filter_is_scaled_to_milliseconds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    records = {"1": _metadata(_time_value("epoch_millis", 10, 30))}
    fake = _install(monkeypatch, records)
    connector = _connector(streams=(_stream(time_encoding="epoch_millis"),))
    list(connector.extract("events", WINDOW))
    assert fake.calls[0]["filter"] == {
        "$and": [
            {"event_ts": {"$gte": math.floor(WINDOW.start.timestamp() * 1000)}},
            {"event_ts": {"$lt": math.ceil(WINDOW.end.timestamp() * 1000)}},
        ]
    }


def test_iso8601_filter_is_presence_only(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(monkeypatch, RECORDS)
    list(_connector().extract("events", WINDOW))
    assert fake.calls[0]["filter"] == {"event_ts": {"$exists": True}}


# --- prefix scoping and projection ------------------------------------------


def test_prefix_scopes_stream_to_record_family(monkeypatch: pytest.MonkeyPatch) -> None:
    records = {
        "event#1": _metadata("2026-01-01T10:30:00+00:00"),
        "event#2": _metadata("2026-01-01T11:30:00+00:00"),
        "other#9": _metadata("2026-01-01T10:45:00+00:00"),
    }
    _install(monkeypatch, records)
    connector = _connector(streams=(_stream(prefix="event#"),))
    rows = rows_of(*connector.extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["event#1", "event#2"]


def test_record_id_never_comes_from_metadata(monkeypatch: pytest.MonkeyPatch) -> None:
    records = {
        "a": _metadata("2026-01-01T10:30:00+00:00"),  # metadata has no id key
        "b": _metadata("2026-01-01T11:00:00+00:00", id="spoofed"),  # metadata id must not win
    }
    _install(monkeypatch, records)
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["a", "b"]


# --- determinism -------------------------------------------------------------


def test_overlapping_pages_deduplicate_and_sort(monkeypatch: pytest.MonkeyPatch) -> None:
    records = {ident: _metadata() for ident in ("3", "1", "2")}
    fake = _install(monkeypatch, records, pages=[["3", "1"], ["1", "2"]])
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["1", "2", "3"]
    assert [call["pagination_token"] for call in fake.calls] == [None, "1"]


def test_ids_are_sorted_lexicographically(monkeypatch: pytest.MonkeyPatch) -> None:
    records = {ident: _metadata() for ident in ("10", "2")}
    _install(monkeypatch, records, pages=[["10", "2"]])
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["10", "2"]  # lexical, not numeric


def test_batching_at_two_rows_keeps_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.pinecone.connector._BATCH_ROWS", 2)
    records = {ident: _metadata() for ident in ("1", "2", "3", "4", "5")}
    _install(monkeypatch, records)
    batches = list(_connector().extract("events", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    assert all(batch.schema.equals(SCHEMA, check_metadata=False) for batch in batches)


# --- read-only guarantees and client lifecycle --------------------------------


def test_extraction_never_calls_mutating_methods(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(monkeypatch, RECORDS)  # every mutating method raises AssertionError
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert len(rows) == len(RECORDS)
    assert fake.calls  # the read path really ran


def test_index_closed_after_success(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(monkeypatch, RECORDS)
    list(_connector().extract("events", WINDOW))
    assert fake.closed


def test_index_closed_after_validation_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(monkeypatch, {"1": _metadata("2026-01-01T10:30:00+00:00", payload=None)})
    with pytest.raises(ValueError, match="payload"):
        list(_connector().extract("events", WINDOW))
    assert fake.closed
