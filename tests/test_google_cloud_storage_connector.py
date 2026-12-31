"""Unit tests for the Google Cloud Storage connector: checklist cases + drift scenarios.

The official client is faked at the connector's module-level ``_client``
factory seam (no bucket, no network, no credentials): an in-memory bucket
whose blobs carry names, ``updated`` timestamps, and byte payloads opened
with ``open("rb")``. SDK wiring (ADC vs key-file client construction, the
missing extra) is exercised through fake ``google.cloud.storage`` /
``google.oauth2.service_account`` modules in ``sys.modules``. The five-case
checklist from AGENTS.md (populated / empty / idempotent / error / schema
drift) is joined by config precedence, half-open window boundaries,
prefix/suffix blob selection, format dispatch, lexicographic ordering,
projection/cast, and batching cases.
"""

import io
import json
import sys
import types
from collections.abc import Iterator
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from balt.connectors.google_cloud_storage import (
    GoogleCloudStorageConnector,
    GoogleCloudStorageStream,
)
from balt.connectors.google_cloud_storage.connector import GoogleCloudStorageSettings
from balt.contracts import ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("event_date", pa.date32()),
        pa.field("event_ts", pa.timestamp("us", tz="UTC")),
        pa.field("payload", pa.string()),
    ]
)

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)

_ENV_VARS = (
    "BALT_GCS_BUCKET",
    "BALT_GCS_PREFIX",
    "BALT_GCS_PROJECT",
    "BALT_GCS_CREDENTIALS",
)


@pytest.fixture(autouse=True)
def _no_gcs_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ambient BALT_GCS_* variables must not leak into configuration tests."""
    for name in _ENV_VARS:
        monkeypatch.delenv(name, raising=False)


# --- fixtures and helpers ---------------------------------------------------


def _ts(hour: int, minute: int) -> datetime:
    return datetime(2026, 1, 1, hour, minute, tzinfo=UTC)


def _row(ident: str, **extra: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "id": ident,
        "event_date": "2026-01-01",
        "event_ts": "2026-01-01T10:30:00+00:00",
        "payload": f"record-{ident}",
    }
    record.update(extra)
    return record


def _jsonl_bytes(rows: list[dict[str, Any]]) -> bytes:
    if not rows:
        return b""
    return ("\n".join(json.dumps(row) for row in rows) + "\n").encode()


def _csv_bytes(rows: list[dict[str, Any]]) -> bytes:
    names = tuple(rows[0])
    lines = [",".join(names)]
    for row in rows:
        lines.append(",".join("" if row[name] is None else str(row[name]) for name in names))
    return ("\n".join(lines) + "\n").encode()


def _parquet_bytes(rows: list[dict[str, Any]]) -> bytes:
    typed: list[dict[str, Any]] = []
    for row in rows:
        record = dict(row)
        value = record.get("event_ts")
        if isinstance(value, str):
            record["event_ts"] = datetime.fromisoformat(value)
        typed.append(record)
    sink = pa.BufferOutputStream()
    pq.write_table(pa.Table.from_pylist(typed), sink)
    return sink.getvalue().to_pybytes()


def _file_bytes(format: str, rows: list[dict[str, Any]]) -> bytes:
    if format == "parquet":
        return _parquet_bytes(rows)
    if format == "csv":
        return _csv_bytes(rows)
    return _jsonl_bytes(rows)


class _FakeBlob:
    """One listed object: name, ``updated`` timestamp, and byte payload.

    ``open`` is the connector's whole read surface: it must be called with
    ``"rb"`` (read-only) and yields a file-like context manager.
    """

    def __init__(
        self,
        name: str,
        updated: datetime | None,
        payload: bytes,
        *,
        open_error: OSError | None = None,
    ) -> None:
        self.name = name
        self.updated = updated
        self.payload = payload
        self.open_error = open_error
        self.opens = 0

    def open(self, mode: str = "rb", **kwargs: Any) -> io.BytesIO:
        del kwargs
        assert mode == "rb", f"the connector may only read blobs, got mode {mode!r}"
        self.opens += 1
        if self.open_error is not None:
            raise self.open_error
        return io.BytesIO(self.payload)


class _FakeBucket:
    """In-memory bucket: ``list_blobs`` yields blobs in insertion order.

    The prefix kwarg is recorded (to prove base+stream composition) and
    blobs outside it are filtered like the real service; ``list_error``
    fails the listing and ``repeat`` yields every blob twice, simulating a
    pagination overlap the connector must deduplicate.
    """

    def __init__(
        self,
        blobs: tuple[_FakeBlob, ...] = (),
        *,
        list_error: Exception | None = None,
        repeat: bool = False,
    ) -> None:
        self.blobs = list(blobs)
        self.list_error = list_error
        self.repeat = repeat
        self.prefixes: list[str] = []

    def list_blobs(self, prefix: str = "") -> Iterator[_FakeBlob]:
        self.prefixes.append(prefix)
        if self.list_error is not None:
            raise self.list_error
        matched = [blob for blob in self.blobs if blob.name.startswith(prefix)]
        sequence = matched * 2 if self.repeat else matched
        yield from sequence


class _FakeClient:
    """Storage client double exposing only the ``bucket(name)`` call."""

    def __init__(self, bucket: _FakeBucket) -> None:
        self.bucket_obj = bucket
        self.bucket_names: list[str] = []

    def bucket(self, name: str) -> _FakeBucket:
        self.bucket_names.append(name)
        return self.bucket_obj

    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f"unexpected storage client call: {name}")


def _install(
    monkeypatch: pytest.MonkeyPatch,
    blobs: tuple[_FakeBlob, ...] = (),
    **bucket_kwargs: Any,
) -> tuple[_FakeClient, list[GoogleCloudStorageSettings]]:
    """Patch the ``_client`` factory seam; return the fake and seen settings."""
    client = _FakeClient(_FakeBucket(blobs, **bucket_kwargs))
    seen: list[GoogleCloudStorageSettings] = []

    def factory(settings: GoogleCloudStorageSettings) -> _FakeClient:
        seen.append(settings)
        return client

    monkeypatch.setattr("balt.connectors.google_cloud_storage.connector._client", factory)
    return client, seen


def _blob(
    name: str,
    updated: datetime | None,
    rows: list[dict[str, Any]] | None = None,
    *,
    format: str = "jsonl",
    data: bytes | None = None,
    open_error: OSError | None = None,
) -> _FakeBlob:
    payload = data if data is not None else _file_bytes(format, rows or [])
    return _FakeBlob(name, updated, payload, open_error=open_error)


def _spec(name: str = "events", schema: pa.Schema = SCHEMA) -> StreamSpec:
    return StreamSpec(
        name=name,
        schema=schema,
        primary_key=("id",),
        partition_by=("event_date",),
    )


def _stream(
    spec: StreamSpec | None = None,
    *,
    format: str = "jsonl",
    prefix: str = "",
    suffix: str | None = None,
) -> GoogleCloudStorageStream:
    return GoogleCloudStorageStream(
        spec=spec if spec is not None else _spec(),
        format=format,
        prefix=prefix,
        suffix=suffix,
    )


def _connector(
    streams: tuple[GoogleCloudStorageStream, ...] | None = None,
    **overrides: Any,
) -> GoogleCloudStorageConnector:
    """Build a connector with test defaults unless the caller overrides them."""
    overrides.setdefault("bucket", "test-bucket")
    return GoogleCloudStorageConnector(
        streams=streams if streams is not None else (_stream(),),
        **overrides,
    )


def _rows_of(*batches: pa.RecordBatch) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


def _fake_sdk(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Install fake storage/auth modules; record how the real ``_client`` builds.

    The recorded state answers which kwargs ``storage.Client`` received
    (ADC path: no ``credentials``; key-file path: the loaded signer) and
    which key-file paths were handed to ``from_service_account_file``.
    """
    state: dict[str, Any] = {"client_kwargs": [], "key_paths": []}

    class Client:
        def __init__(self, **kwargs: Any) -> None:
            state["client_kwargs"].append(kwargs)

    class Credentials:
        @staticmethod
        def from_service_account_file(path: str) -> str:
            state["key_paths"].append(path)
            return "signed-credentials"

    storage_module: Any = types.ModuleType("google.cloud.storage")
    storage_module.Client = Client
    service_account_module: Any = types.ModuleType("google.oauth2.service_account")
    service_account_module.Credentials = Credentials
    monkeypatch.setitem(sys.modules, "google.cloud.storage", storage_module)
    monkeypatch.setitem(sys.modules, "google.oauth2.service_account", service_account_module)
    return state


# --- configuration (task 2.1) ------------------------------------------------


def test_settings_descriptions_name_environment_variables() -> None:
    for field, variable in (
        ("bucket", "BALT_GCS_BUCKET"),
        ("prefix", "BALT_GCS_PREFIX"),
        ("project", "BALT_GCS_PROJECT"),
        ("credentials", "BALT_GCS_CREDENTIALS"),
    ):
        description = GoogleCloudStorageSettings.model_fields[field].description or ""
        assert variable in description


def test_env_only_resolution_reaches_the_client(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_GCS_BUCKET", "env-bucket")
    monkeypatch.setenv("BALT_GCS_PREFIX", "datasets/")
    monkeypatch.setenv("BALT_GCS_PROJECT", "env-project")
    blob = _blob("datasets/a.jsonl", _ts(10, 30), [_row("1")])
    client, seen = _install(monkeypatch, (blob,))
    list(_connector(bucket=None).extract("events", WINDOW))
    settings = seen[0]
    assert (settings.bucket, settings.prefix, settings.project) == (
        "env-bucket",
        "datasets/",
        "env-project",
    )
    assert client.bucket_names == ["env-bucket"]  # the environment's bucket is listed


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_GCS_BUCKET", "env-bucket")
    monkeypatch.setenv("BALT_GCS_PREFIX", "env-prefix/")
    monkeypatch.setenv("BALT_GCS_PROJECT", "env-project")
    client, seen = _install(monkeypatch, ())
    list(
        _connector(bucket="ctor-bucket", prefix="ctor/", project="ctor-project").extract(
            "events", WINDOW
        )
    )
    settings = seen[0]
    assert (settings.bucket, settings.prefix, settings.project) == (
        "ctor-bucket",
        "ctor/",
        "ctor-project",
    )
    assert client.bucket_names == ["ctor-bucket"]


def test_missing_bucket_names_environment_variable() -> None:
    connector = GoogleCloudStorageConnector(streams=(_stream(),))
    with pytest.raises(ValueError) as excinfo:
        connector.extract("events", WINDOW)
    message = str(excinfo.value)
    assert "BALT_GCS_BUCKET" in message  # names the missing variable
    assert "BALT_GCS_CREDENTIALS" not in message  # names only what is missing


def test_unreadable_credentials_file_names_environment_variable() -> None:
    connector = _connector(credentials_path="/nonexistent/gcs-key.json")
    with pytest.raises(ValueError, match="BALT_GCS_CREDENTIALS"):
        connector.extract("events", WINDOW)


def test_adc_client_construction_when_credentials_unset(monkeypatch: pytest.MonkeyPatch) -> None:
    state = _fake_sdk(monkeypatch)
    # Real ``_client`` runs against the fake modules; the returned generator
    # is never iterated, so only client construction (the ADC path) runs.
    _connector(project="adc-project").extract("events", WINDOW)
    assert state["client_kwargs"] == [{"project": "adc-project"}]  # no credentials kwarg
    assert state["key_paths"] == []


def test_credentials_key_file_loaded_when_configured(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    key_file = tmp_path / "gcs-key.json"
    key_file.write_text("{}")
    monkeypatch.setenv("BALT_GCS_CREDENTIALS", str(key_file))
    state = _fake_sdk(monkeypatch)
    _connector().extract("events", WINDOW)
    assert state["key_paths"] == [str(key_file)]
    assert state["client_kwargs"] == [{"project": None, "credentials": "signed-credentials"}]


# --- streams and constructor validation (task 1.2) ---------------------------


def test_streams_returns_declared_specs() -> None:
    spec = _spec("custom")
    assert _connector(streams=(_stream(spec),)).streams() == (spec,)


def test_unknown_stream_lists_declared_streams() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'events'" in str(excinfo.value)  # names the configured streams


def test_duplicate_stream_names_rejected_at_construction() -> None:
    with pytest.raises(ValueError, match="duplicate stream name"):
        _connector(streams=(_stream(), _stream()))


def test_bad_format_rejected_at_construction_naming_the_stream() -> None:
    with pytest.raises(ValueError, match="invalid format") as excinfo:
        _stream(format="xml")
    message = str(excinfo.value)
    assert "events" in message  # names the stream
    assert "xml" in message  # names the invalid format


def test_suffix_defaults_to_the_format_extension() -> None:
    assert _stream(format="parquet").suffix == ".parquet"
    assert _stream(format="jsonl").suffix == ".jsonl"
    assert _stream(format="csv").suffix == ".csv"
    assert _stream(format="csv", suffix="_part").suffix == "_part"


# --- optional dependency (task 2.2) ------------------------------------------


def test_missing_extra_names_the_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "google.cloud.storage", None)
    with pytest.raises(ImportError, match=r"balt-etl\[google-cloud-storage\]"):
        _connector().extract("events", WINDOW)


# --- window semantics (task 3.1) ----------------------------------------------


def test_populated_window_passes_contract(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(
        monkeypatch,
        (
            _blob("a.jsonl", _ts(10, 30), [_row("1")]),
            _blob("b.jsonl", _ts(11, 30), [_row("2")]),
        ),
    )
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": 2}


def test_empty_window_yields_valid_zero_row_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, (_blob("outside.jsonl", _ts(9, 0), [_row("1")]),))
    assert list(_connector().extract("events", WINDOW)) == []
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": 0}


def test_half_open_window_keeps_start_and_drops_end(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(
        monkeypatch,
        (
            _blob("f_0959.jsonl", _ts(9, 59), [_row("0959")]),
            _blob("f_1000.jsonl", _ts(10, 0), [_row("1000")]),
            _blob("f_1159.jsonl", _ts(11, 59), [_row("1159")]),
            _blob("f_1200.jsonl", _ts(12, 0), [_row("1200")]),
        ),
    )
    rows = _rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["1000", "1159"]


def test_missing_updated_timestamp_is_excluded(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(
        monkeypatch,
        (
            _blob("notime.jsonl", None, [_row("1")]),
            _blob("ontime.jsonl", _ts(10, 30), [_row("2")]),
        ),
    )
    rows = _rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["2"]  # NULL-time blob skipped entirely


def test_historical_window_is_independent_of_current_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install(
        monkeypatch,
        (_blob("old.jsonl", datetime(2020, 6, 1, 12, tzinfo=UTC), [_row("1")]),),
    )
    past = ExtractWindow(
        start=datetime(2020, 6, 1, tzinfo=UTC),
        end=datetime(2020, 6, 2, tzinfo=UTC),
    )
    counts = assert_connector_contract(_connector(), past)
    assert counts == {"events": 1}


def test_records_are_emitted_whole_from_a_selected_blob(monkeypatch: pytest.MonkeyPatch) -> None:
    # In-record timestamp (2019) sits outside the window; blob membership is
    # decided by `updated` alone, so the record is still emitted whole.
    rows = [_row("1", event_ts="2019-06-01T12:00:00+00:00")]
    _install(monkeypatch, (_blob("data.jsonl", _ts(10, 30), rows),))
    emitted = _rows_of(*_connector().extract("events", WINDOW))
    assert emitted == [
        {
            "id": "1",
            "event_date": date(2026, 1, 1),
            "event_ts": datetime(2019, 6, 1, 12, 0, tzinfo=UTC),
            "payload": "record-1",
        }
    ]


# --- blob selection: prefix, suffix, order, pagination (task 3.2) -------------


def test_prefix_composes_base_and_stream_prefix(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_GCS_PREFIX", "datasets/")
    blobs = (
        _blob("datasets/events/in.jsonl", _ts(10, 30), [_row("1")]),
        _blob("datasets/other/out.jsonl", _ts(10, 30), [_row("2")]),
        _blob("events/unbased.jsonl", _ts(10, 30), [_row("3")]),
    )
    client, _seen = _install(monkeypatch, blobs)
    connector = _connector(streams=(_stream(prefix="events/"),))
    rows = _rows_of(*connector.extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["1"]  # only the composed prefix matches
    assert client.bucket_obj.prefixes == ["datasets/events/"]


def test_suffix_filters_marker_blobs(monkeypatch: pytest.MonkeyPatch) -> None:
    part = _blob("part-000.jsonl", _ts(10, 30), [_row("1")])
    marker = _blob("_SUCCESS", _ts(10, 30), [_row("2")])
    _install(monkeypatch, (part, marker))
    rows = _rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["1"]
    assert marker.opens == 0  # the marker never reached the parser


def test_lexicographic_blob_name_order_is_enforced(monkeypatch: pytest.MonkeyPatch) -> None:
    # Blobs deliberately inserted out of order; the connector must emit in
    # lexicographic blob-name order (a/1, a/10, b/2).
    blobs = (
        _blob("b/2.jsonl", _ts(10, 30), [_row("b2")]),
        _blob("a/10.jsonl", _ts(10, 31), [_row("a10")]),
        _blob("a/1.jsonl", _ts(10, 32), [_row("a1")]),
    )
    _install(monkeypatch, blobs)
    rows = _rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["a1", "a10", "b2"]


def test_listing_pagination_emits_each_blob_once(monkeypatch: pytest.MonkeyPatch) -> None:
    blobs = (
        _blob("a.jsonl", _ts(10, 30), [_row("1")]),
        _blob("b.jsonl", _ts(11, 0), [_row("2")]),
    )
    _install(monkeypatch, blobs, repeat=True)  # every blob yielded twice
    rows = _rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["1", "2"]  # each exactly once


# --- format dispatch (task 2.3) ------------------------------------------------


@pytest.mark.parametrize("format", ["parquet", "jsonl", "csv"])
def test_all_three_formats_select_and_parse_the_same_window(
    monkeypatch: pytest.MonkeyPatch, format: str
) -> None:
    rows = [_row("1"), _row("2")]
    _install(monkeypatch, (_blob(f"data.{format}", _ts(10, 30), rows, format=format),))
    connector = _connector(streams=(_stream(format=format),))
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"events": 2}
    batches = list(connector.extract("events", WINDOW))
    assert all(batch.schema.equals(SCHEMA, check_metadata=False) for batch in batches)


def test_format_is_declared_never_guessed(monkeypatch: pytest.MonkeyPatch) -> None:
    # A csv stream over a blob holding Parquet bytes must fail, not sniff.
    parquet_payload = _parquet_bytes([_row("1")])
    _install(monkeypatch, (_blob("data.csv", _ts(10, 30), data=parquet_payload),))
    connector = _connector(streams=(_stream(format="csv"),))
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in connector.extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    assert "data.csv" in str(excinfo.value)  # names the blob


# --- failure translation (task 2.4) -------------------------------------------


def test_listing_failure_is_chained_and_preserves_original(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    failure = OSError("Connection refused by endpoint https://storage.googleapis.com")
    _install(monkeypatch, (), list_error=failure)
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="google cloud storage listing failed") as excinfo:
        for batch in _connector().extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    assert excinfo.value.__cause__ is failure
    assert "Connection refused" in str(excinfo.value)  # original text surfaces


def test_download_failure_is_chained_with_zero_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    failure = OSError("socket closed mid-transfer")
    blob = _blob("data.jsonl", _ts(10, 30), [_row("1")], open_error=failure)
    _install(monkeypatch, (blob,))
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="google cloud storage download failed") as excinfo:
        for batch in _connector().extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    assert excinfo.value.__cause__ is failure
    assert "data.jsonl" in str(excinfo.value)  # names the blob


def test_credentials_failure_is_chained(monkeypatch: pytest.MonkeyPatch) -> None:
    failure = OSError("Could not automatically determine credentials")
    storage_module: Any = types.ModuleType("google.cloud.storage")

    class Client:
        def __init__(self, **kwargs: Any) -> None:
            del kwargs
            raise failure

    storage_module.Client = Client
    monkeypatch.setitem(sys.modules, "google.cloud.storage", storage_module)
    with pytest.raises(ConnectionError, match="google cloud storage credentials failed") as excinfo:
        _connector().extract("events", WINDOW)
    assert excinfo.value.__cause__ is failure


# --- five-case: idempotent rerun (task 3.1) -----------------------------------


def test_idempotent_rerun_emits_identical_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(
        monkeypatch,
        (
            _blob("a.jsonl", _ts(10, 30), [_row("1")]),
            _blob("b.jsonl", _ts(11, 30), [_row("2")]),
        ),
    )
    expected = [
        {
            "id": "1",
            "event_date": date(2026, 1, 1),
            "event_ts": datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
            "payload": "record-1",
        },
        {
            "id": "2",
            "event_date": date(2026, 1, 1),
            "event_ts": datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
            "payload": "record-2",
        },
    ]
    first = _rows_of(*_connector().extract("events", WINDOW))
    second = _rows_of(*_connector().extract("events", WINDOW))
    assert first == second == expected


# --- five-case: schema drift (task 3.1) ---------------------------------------


@pytest.mark.parametrize("format", ["parquet", "jsonl", "csv"])
def test_source_gained_column_leaves_stream_unchanged(
    monkeypatch: pytest.MonkeyPatch, format: str
) -> None:
    rows = [_row("1", newly_added_col="ignored")]
    _install(monkeypatch, (_blob(f"data.{format}", _ts(10, 30), rows, format=format),))
    connector = _connector(streams=(_stream(format=format),))
    batches = list(connector.extract("events", WINDOW))
    assert batches[0].schema.equals(SCHEMA, check_metadata=False)
    assert "newly_added_col" not in batches[0].schema.names
    assert "newly_added_col" not in batches[0].to_pylist()[0]


@pytest.mark.parametrize("format", ["parquet", "jsonl", "csv"])
def test_declared_column_missing_raises_naming_stream_column_blob(
    monkeypatch: pytest.MonkeyPatch, format: str
) -> None:
    row = _row("1")
    del row["payload"]  # absent from the parquet schema / CSV header / JSONL record
    _install(monkeypatch, (_blob(f"data.{format}", _ts(10, 30), [row], format=format),))
    connector = _connector(streams=(_stream(format=format),))
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in connector.extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    message = str(excinfo.value)
    assert "events" in message  # names the stream
    assert "payload" in message  # names the missing column
    assert f"data.{format}" in message  # names the blob


# --- projection and casting (task 3.2) -----------------------------------------


def test_naive_source_timestamps_are_read_as_utc(monkeypatch: pytest.MonkeyPatch) -> None:
    rows = [_row("1", event_ts="2026-01-01 10:30:00")]  # naive string
    _install(monkeypatch, (_blob("data.jsonl", _ts(10, 30), rows),))
    emitted = _rows_of(*_connector().extract("events", WINDOW))
    assert emitted[0]["event_ts"] == datetime(2026, 1, 1, 10, 30, tzinfo=UTC)


def test_cast_failure_names_stream_and_column(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = StreamSpec(
        name="events",
        schema=pa.schema([pa.field("id", pa.string()), pa.field("count", pa.int64())]),
        primary_key=("id",),
    )
    data = b"id,count\n1,not-a-number\n"
    _install(monkeypatch, (_blob("data.csv", _ts(10, 30), data=data),))
    connector = _connector(streams=(_stream(spec, format="csv"),))
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in connector.extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    message = str(excinfo.value)
    assert "events" in message
    assert "count" in message


def test_malformed_blob_raises_naming_blob_with_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install(monkeypatch, (_blob("broken.jsonl", _ts(10, 30), data=b'{"id": "1"'),))
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in _connector().extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    assert "broken.jsonl" in str(excinfo.value)


# --- batching ------------------------------------------------------------------


def test_batching_at_two_rows_keeps_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.google_cloud_storage.connector._BATCH_ROWS", 2)
    rows = [_row(str(index)) for index in range(1, 6)]
    _install(monkeypatch, (_blob("data.jsonl", _ts(10, 30), rows),))
    batches = list(_connector().extract("events", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    assert all(batch.schema.equals(SCHEMA, check_metadata=False) for batch in batches)
