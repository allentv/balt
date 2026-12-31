"""Unit tests for the Azure Blob connector: checklist cases + drift scenarios.

The official ``azure-storage-blob`` SDK is faked at the ``_container_client``
seam (no Azure, no network, no credentials): the fake stands in for an
in-memory container implementing ``list_blobs``/``download_blob`` over fixture
Parquet, JSONL, and CSV bytes. The five-case checklist from AGENTS.md
(populated / empty / idempotent / error / schema drift) is joined by config
precedence, blob window boundaries, prefix scoping, lexicographic ordering,
format dispatch and mismatch, the reserved ``blob_last_modified`` column, and
batching at ``_BATCH_ROWS=2``.
"""

import json
import sys
from datetime import UTC, date, datetime
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from balt.connectors.azure_blob_storage import (
    AzureBlobConnector,
    AzureBlobSettings,
    AzureBlobStream,
)
from balt.contracts import ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

ACCOUNT_URL = "https://testacct.blob.core.windows.net"
CONTAINER = "datasets"

SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("event_date", pa.date32()),
        pa.field("event_ts", pa.timestamp("us", tz="UTC")),
        pa.field("name", pa.string()),
    ]
)

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 0, tzinfo=UTC),
    end=datetime(2026, 1, 1, 1, tzinfo=UTC),
)

ROWS: list[dict[str, Any]] = [
    {"id": 1, "event_date": "2026-01-01", "event_ts": "2026-01-01T00:05:00+00:00", "name": "one"},
    {"id": 2, "event_date": "2026-01-01", "event_ts": "2026-01-01T00:15:00+00:00", "name": "two"},
    {"id": 3, "event_date": "2026-01-01", "event_ts": "2026-01-01T00:25:00+00:00", "name": "three"},
]

#: What every format's rows must look like after projection and casting.
EXPECTED: list[dict[str, Any]] = [
    {**row, "event_date": date(2026, 1, 1), "event_ts": datetime.fromisoformat(row["event_ts"])}
    for row in ROWS
]

_ENV_VARS = (
    "BALT_AZURE_BLOB_ACCOUNT_URL",
    "BALT_AZURE_BLOB_CONTAINER",
    "BALT_AZURE_BLOB_ACCOUNT_KEY",
)


@pytest.fixture(autouse=True)
def _no_azure_blob_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ambient BALT_AZURE_BLOB_* variables must not leak into configuration tests."""
    for name in _ENV_VARS:
        monkeypatch.delenv(name, raising=False)


# --- fixture builders ---------------------------------------------------------


def _jsonl(*rows: dict[str, Any]) -> bytes:
    return "".join(json.dumps(row) + "\n" for row in rows).encode()


def _csv(rows: list[dict[str, Any]]) -> bytes:
    header = ("id", "event_date", "event_ts", "name")
    lines = [",".join("" if row[key] is None else str(row[key]) for key in header) for row in rows]
    return ("\n".join((",".join(header), *lines)) + "\n").encode()


def _parquet(rows: list[dict[str, Any]]) -> bytes:
    sink = pa.BufferOutputStream()
    pq.write_table(pa.Table.from_pylist(rows), sink)
    return sink.getvalue().to_pybytes()


def _default_blobs() -> dict[str, tuple[bytes, datetime]]:
    """Two in-window dumps under ``dump/``, one out-of-window, one off-prefix."""
    return {
        "dump/a.jsonl": (_jsonl(*ROWS[:2]), datetime(2026, 1, 1, 0, 10, tzinfo=UTC)),
        "dump/b.jsonl": (_jsonl(*ROWS[2:]), datetime(2026, 1, 1, 0, 20, tzinfo=UTC)),
        "dump/later.jsonl": (_jsonl(*ROWS), datetime(2026, 1, 1, 2, 0, tzinfo=UTC)),
        "other/c.jsonl": (_jsonl(*ROWS), datetime(2026, 1, 1, 0, 30, tzinfo=UTC)),
    }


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
    prefix: str = "dump/",
    format: str = "jsonl",
) -> AzureBlobStream:
    return AzureBlobStream(
        spec=spec if spec is not None else _spec(),
        prefix=prefix,
        format=format,
    )


def _connector(
    *,
    streams: tuple[AzureBlobStream, ...] | None = None,
    account_url: str | None = ACCOUNT_URL,
    container: str | None = CONTAINER,
    account_key: str | None = None,
) -> AzureBlobConnector:
    return AzureBlobConnector(
        streams=streams if streams is not None else (_stream(),),
        account_url=account_url,
        container=container,
        account_key=account_key,
    )


def rows_of(*batches: pa.RecordBatch) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


# --- the faked SDK seam -------------------------------------------------------


class _ServiceRequestError(Exception):
    """Stand-in for azure.core.exceptions.ServiceRequestError."""


class _HttpResponseError(Exception):
    """Stand-in for azure.core.exceptions.HttpResponseError."""


class _ResourceNotFoundError(Exception):
    """Stand-in for azure.core.exceptions.ResourceNotFoundError."""


#: The ``azure.core.exceptions`` module as the fake seam returns it.
_ERRORS = SimpleNamespace(
    ServiceRequestError=_ServiceRequestError,
    HttpResponseError=_HttpResponseError,
    ResourceNotFoundError=_ResourceNotFoundError,
)


class _FakeDownloader:
    """Writes the fixture bytes into the staging file, like readinto() does."""

    def __init__(self, payload: bytes) -> None:
        self._payload = payload

    def readinto(self, file: Any) -> int:
        file.write(self._payload)
        return len(self._payload)


class _FakeContainerClient:
    """In-memory container standing in for ``azure.storage.blob.ContainerClient``.

    ``order`` overrides listing order (the connector's sort must not depend
    on the service's), ``ghosts`` list blobs that vanish before download, and
    the error knobs raise the fake's exception classes to exercise the
    translation paths.
    """

    def __init__(
        self,
        blobs: dict[str, tuple[bytes, datetime]],
        *,
        order: list[str] | None = None,
        list_error: Exception | None = None,
        download_error: Exception | None = None,
        ghosts: list[tuple[str, datetime]] | None = None,
    ) -> None:
        self._blobs = blobs
        self._entries: dict[str, tuple[int, datetime]] = {
            name: (len(payload), modified) for name, (payload, modified) in blobs.items()
        }
        for name, modified in ghosts or []:
            self._entries[name] = (0, modified)
        self._order = list(self._entries) if order is None else order
        self._list_error = list_error
        self._download_error = download_error
        self.listed_prefixes: list[str | None] = []
        self.downloaded: list[str] = []

    def list_blobs(
        self,
        name_starts_with: str | None = None,
        include: Any = None,
        **kwargs: Any,
    ) -> Any:
        del include, kwargs
        self.listed_prefixes.append(name_starts_with)
        if self._list_error is not None:
            raise self._list_error
        for name in self._order:
            if name_starts_with is None or name.startswith(name_starts_with):
                size, modified = self._entries[name]
                yield SimpleNamespace(name=name, last_modified=modified, size=size)

    def download_blob(self, name: str, **kwargs: Any) -> _FakeDownloader:
        del kwargs
        if self._download_error is not None:
            raise self._download_error
        if name not in self._blobs:
            raise _ResourceNotFoundError(f"The specified blob does not exist: {name}")
        self.downloaded.append(name)
        payload, _modified = self._blobs[name]
        return _FakeDownloader(payload)


def _install(
    monkeypatch: pytest.MonkeyPatch,
    blobs: dict[str, tuple[bytes, datetime]],
    **fake_kwargs: Any,
) -> tuple[_FakeContainerClient, list[tuple[str, str, str | None]]]:
    """Patch the ``_container_client`` seam with a fake over ``blobs``.

    Returns the fake plus the recorded ``(account_url, container,
    account_key)`` calls the connector passed to the seam.
    """
    fake = _FakeContainerClient(blobs, **fake_kwargs)
    calls: list[tuple[str, str, str | None]] = []

    def seam(account_url: str, container: str, account_key: str | None) -> tuple[Any, Any]:
        calls.append((account_url, container, account_key))
        return fake, _ERRORS

    monkeypatch.setattr("balt.connectors.azure_blob_storage.connector._container_client", seam)
    return fake, calls


# --- configuration ------------------------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_AZURE_BLOB_ACCOUNT_URL", ACCOUNT_URL)
    monkeypatch.setenv("BALT_AZURE_BLOB_CONTAINER", "env-container")
    monkeypatch.setenv("BALT_AZURE_BLOB_ACCOUNT_KEY", "env-key")
    settings = AzureBlobSettings()
    assert settings.account_url == ACCOUNT_URL
    assert settings.container == "env-container"
    assert settings.account_key == "env-key"


def test_settings_descriptions_name_environment_variables() -> None:
    descriptions = " ".join(
        str(field.description) for field in AzureBlobSettings.model_fields.values()
    )
    for name in _ENV_VARS:
        assert name in descriptions


def test_env_config_used_when_constructor_omits_it(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_AZURE_BLOB_ACCOUNT_URL", "https://env.blob.core.windows.net")
    monkeypatch.setenv("BALT_AZURE_BLOB_CONTAINER", "env-container")
    monkeypatch.setenv("BALT_AZURE_BLOB_ACCOUNT_KEY", "env-key")
    _fake, calls = _install(monkeypatch, {})
    list(_connector(account_url=None, container=None, account_key=None).extract("events", WINDOW))
    assert calls == [("https://env.blob.core.windows.net", "env-container", "env-key")]


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_AZURE_BLOB_ACCOUNT_URL", ACCOUNT_URL)
    monkeypatch.setenv("BALT_AZURE_BLOB_CONTAINER", "env-container")
    monkeypatch.setenv("BALT_AZURE_BLOB_ACCOUNT_KEY", "env-key")
    _fake, calls = _install(monkeypatch, {})
    list(
        _connector(account_url=None, container="ctor-container", account_key=None).extract(
            "events", WINDOW
        )
    )
    assert calls == [(ACCOUNT_URL, "ctor-container", "env-key")]


def test_missing_container_names_environment_variable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BALT_AZURE_BLOB_ACCOUNT_URL", ACCOUNT_URL)
    with pytest.raises(ValueError, match="BALT_AZURE_BLOB_CONTAINER"):
        _connector(container=None).extract("events", WINDOW)


def test_missing_account_url_names_environment_variable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BALT_AZURE_BLOB_CONTAINER", CONTAINER)
    with pytest.raises(ValueError, match="BALT_AZURE_BLOB_ACCOUNT_URL"):
        _connector(account_url=None).extract("events", WINDOW)


def test_missing_extra_names_the_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "azure", None)
    monkeypatch.setitem(sys.modules, "azure.storage.blob", None)
    with pytest.raises(ImportError, match=r"balt-etl\[azure-blob-storage\]"):
        _connector().extract("events", WINDOW)


# --- construction and stream lookup -------------------------------------------


def test_bad_format_rejected_at_construction() -> None:
    with pytest.raises(ValueError, match="invalid format"):
        _stream(format="xlsx")


def test_reserved_column_must_be_a_timestamp() -> None:
    schema = SCHEMA.append(pa.field("blob_last_modified", pa.string()))
    with pytest.raises(ValueError, match="blob_last_modified"):
        _stream(spec=_spec(schema=schema))


def test_duplicate_stream_names_rejected_at_construction() -> None:
    with pytest.raises(ValueError, match="duplicate stream name"):
        _connector(streams=(_stream(), _stream()))


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'events'" in str(excinfo.value)


def test_streams_returns_declared_specs() -> None:
    assert _connector().streams() == (_spec(),)


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") -------


def test_1_populated_window_passes_contract(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 1 — populated window matches spec.schema row for row."""
    _install(monkeypatch, _default_blobs())
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": len(EXPECTED)}
    batches = list(_connector().extract("events", WINDOW))
    assert rows_of(*batches) == EXPECTED


def test_2_empty_window_yields_valid_zero_row_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    _install(monkeypatch, _default_blobs())
    empty = ExtractWindow(
        start=datetime(2026, 1, 1, 3, tzinfo=UTC),
        end=datetime(2026, 1, 1, 4, tzinfo=UTC),
    )
    counts = assert_connector_contract(_connector(), empty)
    assert counts == {"events": 0}


def test_3_idempotent_rerun_emits_identical_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 3 — rerunning the exact ExtractWindow yields identical batches."""
    _install(monkeypatch, _default_blobs())
    first = list(_connector().extract("events", WINDOW))
    second = list(_connector().extract("events", WINDOW))
    assert [batch.num_rows for batch in first] == [batch.num_rows for batch in second]
    assert rows_of(*first) == rows_of(*second) == EXPECTED
    assert all(batch.schema.equals(SCHEMA, check_metadata=False) for batch in first)


def test_4_service_failure_raises_with_zero_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 4 — a service failure raises chained, with zero batches emitted."""
    failure = _ServiceRequestError("connection refused by server")
    _install(monkeypatch, _default_blobs(), list_error=failure)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="azure blob listing failed") as excinfo:
        for batch in _connector().extract("events", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert excinfo.value.__cause__ is failure
    assert "connection refused by server" in str(excinfo.value)


def test_5_declared_column_missing_raises_with_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Case 5 — a declared column missing from the source raises, never NULL-fills."""
    partial = {"id": 1, "event_date": "2026-01-01", "event_ts": "2026-01-01T00:05:00+00:00"}
    blobs = {"dump/a.jsonl": (_jsonl(partial), datetime(2026, 1, 1, 0, 10, tzinfo=UTC))}
    _install(monkeypatch, blobs)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in _connector().extract("events", WINDOW):
            emitted.append(batch)
    assert emitted == []
    message = str(excinfo.value)
    assert "'events'" in message
    assert "'name'" in message
    assert "'dump/a.jsonl'" in message


# --- failure translation -------------------------------------------------------


def test_connection_failure_is_chained_and_names_container(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    failure = _ServiceRequestError("could not resolve host")
    _install(monkeypatch, _default_blobs(), list_error=failure)
    with pytest.raises(ConnectionError, match="listing failed") as excinfo:
        list(_connector().extract("events", WINDOW))
    assert excinfo.value.__cause__ is failure
    assert CONTAINER in str(excinfo.value)


def test_download_failure_is_chained_and_names_blob(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    failure = _ServiceRequestError("broken pipe mid-download")
    _install(monkeypatch, _default_blobs(), download_error=failure)
    with pytest.raises(ConnectionError, match="download of 'dump/a.jsonl' failed") as excinfo:
        list(_connector().extract("events", WINDOW))
    assert excinfo.value.__cause__ is failure


def test_missing_container_is_named(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, {}, list_error=_ResourceNotFoundError("container not found"))
    with pytest.raises(FileNotFoundError) as excinfo:
        list(_connector().extract("events", WINDOW))
    message = str(excinfo.value)
    assert CONTAINER in message
    assert "BALT_AZURE_BLOB_CONTAINER" in message


def test_blob_vanished_before_download_is_named(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(
        monkeypatch,
        {},
        ghosts=[("dump/ghost.jsonl", datetime(2026, 1, 1, 0, 10, tzinfo=UTC))],
    )
    with pytest.raises(FileNotFoundError, match="dump/ghost.jsonl"):
        list(_connector().extract("events", WINDOW))


# --- window semantics ----------------------------------------------------------


def test_boundary_blobs_are_half_open(monkeypatch: pytest.MonkeyPatch) -> None:
    boundary = ExtractWindow(
        start=datetime(2026, 1, 1, 10, tzinfo=UTC),
        end=datetime(2026, 1, 1, 12, tzinfo=UTC),
    )
    # Names sort lexicographically in modification-time order so the emitted
    # ids double as proof of both the half-open test and the name ordering.
    blobs = {
        "dump/09-before.jsonl": (_jsonl(ROWS[0]), datetime(2026, 1, 1, 9, 59, tzinfo=UTC)),
        "dump/10-start.jsonl": (_jsonl(ROWS[1]), datetime(2026, 1, 1, 10, 0, tzinfo=UTC)),
        "dump/11-inside.jsonl": (_jsonl(ROWS[2]), datetime(2026, 1, 1, 11, 59, tzinfo=UTC)),
        "dump/12-end.jsonl": (_jsonl(ROWS[0]), datetime(2026, 1, 1, 12, 0, tzinfo=UTC)),
    }
    _install(monkeypatch, blobs)
    batches = list(_connector().extract("events", boundary))
    assert [row["id"] for row in rows_of(*batches)] == [2, 3]


def test_skipped_blobs_never_downloaded(monkeypatch: pytest.MonkeyPatch) -> None:
    fake, _calls = _install(monkeypatch, _default_blobs())
    list(_connector().extract("events", WINDOW))
    assert sorted(fake.downloaded) == ["dump/a.jsonl", "dump/b.jsonl"]


def test_prefix_scopes_the_listing(monkeypatch: pytest.MonkeyPatch) -> None:
    fake, _calls = _install(monkeypatch, _default_blobs())
    batches = list(_connector().extract("events", WINDOW))
    assert fake.listed_prefixes == ["dump/"]
    assert "other/c.jsonl" not in fake.downloaded
    assert len(rows_of(*batches)) == len(ROWS)  # two in-window dump/ blobs


def test_historical_window_is_independent_of_current_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    old = ExtractWindow(
        start=datetime(2020, 6, 1, 0, tzinfo=UTC),
        end=datetime(2020, 6, 2, 0, tzinfo=UTC),
    )
    blobs = {"dump/old.jsonl": (_jsonl(*ROWS), datetime(2020, 6, 1, 12, tzinfo=UTC))}
    _install(monkeypatch, blobs)
    counts = assert_connector_contract(_connector(), old)
    assert counts == {"events": len(ROWS)}


def test_blob_order_is_lexicographic_regardless_of_listing_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    blobs = _default_blobs()
    _install(monkeypatch, blobs, order=list(reversed(list(blobs))))
    batches = list(_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows_of(*batches)] == [1, 2, 3]


# --- formats and projection -----------------------------------------------------


def test_all_three_formats_project_identically(monkeypatch: pytest.MonkeyPatch) -> None:
    blobs = {
        "data/parquet/f.parquet": (_parquet(ROWS), datetime(2026, 1, 1, 0, 30, tzinfo=UTC)),
        "data/jsonl/f.jsonl": (_jsonl(*ROWS), datetime(2026, 1, 1, 0, 31, tzinfo=UTC)),
        "data/csv/f.csv": (_csv(ROWS), datetime(2026, 1, 1, 0, 32, tzinfo=UTC)),
    }
    streams = (
        _stream(_spec(name="parquet_events"), prefix="data/parquet/", format="parquet"),
        _stream(_spec(name="jsonl_events"), prefix="data/jsonl/", format="jsonl"),
        _stream(_spec(name="csv_events"), prefix="data/csv/", format="csv"),
    )
    _install(monkeypatch, blobs)
    connector = _connector(streams=streams)
    for name in ("parquet_events", "jsonl_events", "csv_events"):
        batches = list(connector.extract(name, WINDOW))
        assert rows_of(*batches) == EXPECTED
        assert all(batch.schema.equals(SCHEMA, check_metadata=False) for batch in batches)


def test_format_mismatch_raises_naming_the_blob(monkeypatch: pytest.MonkeyPatch) -> None:
    blobs = {"dump/mismatch": (_parquet(ROWS), datetime(2026, 1, 1, 0, 10, tzinfo=UTC))}
    _install(monkeypatch, blobs)
    connector = _connector(streams=(_stream(format="csv"),))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in connector.extract("events", WINDOW):
            emitted.append(batch)
    assert emitted == []
    message = str(excinfo.value)
    assert "'dump/mismatch'" in message
    assert "csv" in message


def test_malformed_payload_raises_naming_the_blob(monkeypatch: pytest.MonkeyPatch) -> None:
    blobs = {"dump/broken.jsonl": (b'{"id": 1, "event_da', datetime(2026, 1, 1, 0, 10, tzinfo=UTC))}
    _install(monkeypatch, blobs)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in _connector().extract("events", WINDOW):
            emitted.append(batch)
    assert emitted == []
    message = str(excinfo.value)
    assert "'events'" in message
    assert "'dump/broken.jsonl'" in message


def test_selected_blob_holding_no_rows_yields_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    empty = _csv([])
    assert empty == b"id,event_date,event_ts,name\n"
    blobs = {"dump/empty.csv": (empty, datetime(2026, 1, 1, 0, 5, tzinfo=UTC))}
    _install(monkeypatch, blobs)
    connector = _connector(streams=(_stream(format="csv"),))
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"events": 0}


def test_naive_string_timestamps_are_interpreted_as_utc(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    naive = [
        {"id": 1, "event_date": "2026-01-01", "event_ts": "2026-01-01 00:05:00", "name": "one"},
    ]
    blobs = {"dump/naive.parquet": (_parquet(naive), datetime(2026, 1, 1, 0, 10, tzinfo=UTC))}
    _install(monkeypatch, blobs)
    connector = _connector(streams=(_stream(format="parquet"),))
    rows = rows_of(*connector.extract("events", WINDOW))
    assert rows[0]["event_ts"] == datetime(2026, 1, 1, 0, 5, tzinfo=UTC)


def test_source_gained_field_leaves_stream_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    gained = {**ROWS[0], "newly_added_col": "extra"}
    blobs = {"dump/a.jsonl": (_jsonl(gained), datetime(2026, 1, 1, 0, 10, tzinfo=UTC))}
    _install(monkeypatch, blobs)
    batches = list(_connector().extract("events", WINDOW))
    assert all(batch.schema.equals(SCHEMA, check_metadata=False) for batch in batches)
    assert "newly_added_col" not in batches[0].schema.names


def test_null_cell_in_present_column_is_emitted(monkeypatch: pytest.MonkeyPatch) -> None:
    with_null = {**ROWS[0], "name": None}
    blobs = {
        "dump/a.jsonl": (
            _jsonl(with_null, ROWS[1]),
            datetime(2026, 1, 1, 0, 10, tzinfo=UTC),
        )
    }
    _install(monkeypatch, blobs)
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [row["name"] for row in rows] == [None, "two"]


# --- the reserved blob_last_modified column --------------------------------------


def test_reserved_column_filled_from_blob_last_modified(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = SCHEMA.append(pa.field("blob_last_modified", pa.timestamp("us", tz="UTC")))
    rows = [{**ROWS[0], "blob_last_modified": "1999-06-15T00:00:00+00:00"}, ROWS[1]]
    blobs = {"dump/a.jsonl": (_jsonl(*rows), datetime(2026, 1, 1, 0, 10, tzinfo=UTC))}
    _install(monkeypatch, blobs)
    connector = _connector(streams=(_stream(spec=_spec(schema=schema)),))
    emitted = rows_of(*connector.extract("events", WINDOW))
    assert len(emitted) == 2
    for row in emitted:
        assert row["blob_last_modified"] == datetime(2026, 1, 1, 0, 10, tzinfo=UTC)


def test_reserved_column_never_emitted_when_not_declared(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = [{**ROWS[0], "blob_last_modified": "1999-06-15T00:00:00+00:00"}]
    blobs = {"dump/a.jsonl": (_jsonl(*rows), datetime(2026, 1, 1, 0, 10, tzinfo=UTC))}
    _install(monkeypatch, blobs)
    batches = list(_connector().extract("events", WINDOW))
    assert all(batch.schema.equals(SCHEMA, check_metadata=False) for batch in batches)
    assert "blob_last_modified" not in batches[0].schema.names


# --- batching --------------------------------------------------------------------


def test_batching_at_two_rows_flushes_multiple_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("balt.connectors.azure_blob_storage.connector._BATCH_ROWS", 2)
    _install(monkeypatch, _default_blobs())
    batches = list(_connector().extract("events", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 1]
    assert all(batch.schema.equals(SCHEMA, check_metadata=False) for batch in batches)


def test_batches_span_blob_boundaries(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.azure_blob_storage.connector._BATCH_ROWS", 3)
    _install(monkeypatch, _default_blobs())
    batches = list(_connector().extract("events", WINDOW))
    assert [batch.num_rows for batch in batches] == [3]
    assert [row["id"] for row in rows_of(*batches)] == [1, 2, 3]
