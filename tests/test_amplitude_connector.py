"""Unit tests for the Amplitude connector: AGENTS.md's five mandated cases.

Every response is an in-memory ZIP of gzipped JSONL fixtures served through
the injectable transport seam, so no network is involved. The five-case
checklist (populated / empty / idempotent / error / schema drift) is joined
by the settings, hour-slice window, ZIP decoding, projection, ordering, and
error-translation cases from this change's tasks.
"""

import base64
import gzip
import io
import json
import urllib.error
import zipfile
from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.amplitude import (
    EVENTS_SPEC,
    AmplitudeConnector,
    AmplitudeSettings,
    TransportResponse,
)
from balt.contracts import ExtractWindow, to_table
from balt.testing import assert_connector_contract

API_KEY = "sanitized-amplitude-api-key"
SECRET_KEY = "sanitized-amplitude-secret-key"
EU_HOST = "https://analytics.eu.amplitude.com"
EXPORT_PATH = "/api/2/export"

#: Two hour slices (10:00 and 11:00) over a half-open window.
WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, 0, tzinfo=UTC),
)

#: A single inclusive hour slice: floor == start, ceil == end.
HOUR = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 11, tzinfo=UTC),
)


def _basic(api_key: str = API_KEY, secret_key: str = SECRET_KEY) -> str:
    return "Basic " + base64.b64encode(f"{api_key}:{secret_key}".encode()).decode("ascii")


def _event(server_upload_time: str, *, omit: tuple[str, ...] = (), **fields: Any) -> dict[str, Any]:
    """One sanitized Amplitude export record; ``fields`` override the declared defaults."""
    declared: dict[str, Any] = {
        "event_type": "Checkout Started",
        "event_time": server_upload_time,
        "server_upload_time": server_upload_time,
        "user_id": "user-001",
        "device_id": "device-001",
        "session_id": 1735737000000,
        "platform": "iOS",
        "event_properties": {"currency": "USD"},
        "user_properties": {"plan": "pro"},
        "$insert_id": f"insert-{server_upload_time}",
        "uuid": f"uuid-{server_upload_time}",
    }
    declared.update(fields)
    for key in omit:
        declared.pop(key, None)
    return declared


def _archive(*members: tuple[str, list[dict[str, Any]]]) -> TransportResponse:
    """Build one in-memory ZIP of gzipped JSONL members (as the Export API returns)."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for filename, events in members:
            payload = b"".join(json.dumps(event).encode("utf-8") + b"\n" for event in events)
            archive.writestr(filename, gzip.compress(payload))
    return TransportResponse(status=200, body=buffer.getvalue())


def _events(*events: dict[str, Any]) -> TransportResponse:
    return _archive(("amplitude-events-1.json.gz", list(events)))


def _no_data() -> TransportResponse:
    return TransportResponse(status=404, body=b"")


class _FakeTransport:
    """Records every call; replays canned responses (or 404 = empty hour by default)."""

    def __init__(
        self,
        responses: list[TransportResponse] | None = None,
        *,
        error: Exception | None = None,
    ) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self._responses = list(responses) if responses is not None else None
        self._error = error

    def __call__(self, url: str, headers: Mapping[str, str]) -> TransportResponse:
        self.calls.append((url, dict(headers)))
        if self._error is not None:
            raise self._error
        if self._responses is None:
            return _no_data()
        if self._responses:
            return self._responses.pop(0)
        raise AssertionError(f"unexpected transport call: {url}")


def _connector(transport: _FakeTransport | None = None) -> AmplitudeConnector:
    return AmplitudeConnector(
        API_KEY,
        SECRET_KEY,
        transport=transport if transport is not None else _FakeTransport(),
    )


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_amplitude_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "BALT_AMPLITUDE_API_KEY",
        "BALT_AMPLITUDE_SECRET_KEY",
        "BALT_AMPLITUDE_HOST",
    ):
        monkeypatch.delenv(name, raising=False)


# --- settings class (1.2) ----------------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_AMPLITUDE_API_KEY", "env-api-key")
    monkeypatch.setenv("BALT_AMPLITUDE_SECRET_KEY", "env-secret-key")
    monkeypatch.setenv("BALT_AMPLITUDE_HOST", EU_HOST)
    settings = AmplitudeSettings()  # no connector arguments involved
    assert settings.api_key == "env-api-key"
    assert settings.secret_key == "env-secret-key"
    assert settings.host == EU_HOST
    for name, field_info in AmplitudeSettings.model_fields.items():
        assert f"BALT_AMPLITUDE_{name.upper()}" in (field_info.description or "")


def test_host_defaults_to_default_host(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_AMPLITUDE_API_KEY", "env-api-key")
    monkeypatch.setenv("BALT_AMPLITUDE_SECRET_KEY", "env-secret-key")
    monkeypatch.delenv("BALT_AMPLITUDE_HOST", raising=False)
    assert AmplitudeSettings().host == "https://amplitude.com"


# --- configuration (1.2) -----------------------------------------------------


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_AMPLITUDE_API_KEY", "env-api-key")
    monkeypatch.setenv("BALT_AMPLITUDE_SECRET_KEY", "env-secret-key")
    transport = _FakeTransport()
    connector = AmplitudeConnector(transport=transport)
    _rows_of(connector.extract("events", HOUR))
    assert transport.calls[0][1]["Authorization"] == _basic("env-api-key", "env-secret-key")


def test_constructor_config_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_AMPLITUDE_API_KEY", "env-api-key")
    monkeypatch.setenv("BALT_AMPLITUDE_SECRET_KEY", "env-secret-key")
    transport = _FakeTransport()
    connector = AmplitudeConnector(API_KEY, SECRET_KEY, transport=transport)
    _rows_of(connector.extract("events", HOUR))
    assert transport.calls[0][1]["Authorization"] == _basic()


@pytest.mark.parametrize(
    ("config", "missing"),
    [
        ({}, "BALT_AMPLITUDE_API_KEY"),
        ({"api_key": API_KEY}, "BALT_AMPLITUDE_SECRET_KEY"),
    ],
)
def test_missing_config_names_environment_variable(
    config: dict[str, str], missing: str
) -> None:
    connector = AmplitudeConnector(**config, transport=_FakeTransport())
    with pytest.raises(ValueError, match=missing):
        connector.extract("events", HOUR)


def test_streams_declares_events_spec() -> None:
    assert _connector().streams() == (EVENTS_SPEC,)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", HOUR)
    assert "'events'" in str(excinfo.value)


# --- request construction (2.1) ----------------------------------------------


def test_transport_receives_urls_and_basic_authorization() -> None:
    transport = _FakeTransport()
    _rows_of(_connector(transport).extract("events", WINDOW))
    urls = [url for url, _ in transport.calls]
    assert urls == [
        f"https://amplitude.com{EXPORT_PATH}?start=20260101T10&end=20260101T10",
        f"https://amplitude.com{EXPORT_PATH}?start=20260101T11&end=20260101T11",
    ]
    for _, headers in transport.calls:
        assert headers["Authorization"] == _basic()


def test_regional_host_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_AMPLITUDE_HOST", EU_HOST)
    transport = _FakeTransport()
    _rows_of(AmplitudeConnector(API_KEY, SECRET_KEY, transport=transport).extract("events", HOUR))
    assert transport.calls[0][0] == f"{EU_HOST}{EXPORT_PATH}?start=20260101T10&end=20260101T10"


# --- window semantics (2.2) ---------------------------------------------------


def test_sub_hour_window_derives_exact_hour_slices() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, 10, 45, tzinfo=UTC),
        end=datetime(2026, 1, 1, 11, 15, tzinfo=UTC),
    )
    transport = _FakeTransport()
    _rows_of(_connector(transport).extract("events", window))
    urls = [url for url, _ in transport.calls]
    assert urls == [
        f"https://amplitude.com{EXPORT_PATH}?start=20260101T10&end=20260101T10",
        f"https://amplitude.com{EXPORT_PATH}?start=20260101T11&end=20260101T11",
    ]


def test_historical_window_is_independent_of_current_time() -> None:
    window = ExtractWindow(
        start=datetime(2023, 6, 15, 10, 30, tzinfo=UTC),
        end=datetime(2023, 6, 15, 12, 0, tzinfo=UTC),
    )
    transport = _FakeTransport(
        [_no_data(), _events(_event("2023-06-15T11:00:00+00:00"))]
    )
    rows = _rows_of(_connector(transport).extract("events", window))
    urls = [url for url, _ in transport.calls]
    assert urls == [
        f"https://amplitude.com{EXPORT_PATH}?start=20230615T10&end=20230615T10",
        f"https://amplitude.com{EXPORT_PATH}?start=20230615T11&end=20230615T11",
    ]
    assert [row["server_upload_time"] for row in rows] == [
        datetime(2023, 6, 15, 11, tzinfo=UTC)
    ]


def test_404_slice_is_skipped_and_the_rest_continued() -> None:
    transport = _FakeTransport(
        [
            _events(_event("2026-01-01T10:40:00+00:00")),
            _no_data(),  # hour 11 has no export files yet
        ]
    )
    rows = _rows_of(_connector(transport).extract("events", WINDOW))
    assert len(transport.calls) == 2
    assert [row["server_upload_time"] for row in rows] == [
        datetime(2026, 1, 1, 10, 40, tzinfo=UTC)
    ]


def test_all_404_window_yields_zero_batches() -> None:
    counts = assert_connector_contract(_connector(_FakeTransport()), WINDOW)
    assert counts == {"events": 0}
    assert list(_connector(_FakeTransport()).extract("events", WINDOW)) == []


def test_over_span_window_raises_before_any_request() -> None:
    window = ExtractWindow(
        start=datetime(2025, 1, 1, tzinfo=UTC),
        end=datetime(2026, 3, 1, tzinfo=UTC),  # > 365 days
    )
    transport = _FakeTransport()
    with pytest.raises(ValueError, match="365 days"):
        _connector(transport).extract("events", window)
    assert transport.calls == []


# --- ZIP/gzip/JSONL decoding (2.3) --------------------------------------------


def test_multi_file_archive_contributes_every_event_once() -> None:
    response = _archive(
        (
            "amplitude-events-1.json.gz",
            [
                _event("2026-01-01T10:10:00+00:00"),
                _event("2026-01-01T10:20:00+00:00"),
            ],
        ),
        ("amplitude-events-2.json.gz", [_event("2026-01-01T10:30:00+00:00")]),
    )
    # A directory entry inside the archive is skipped, never parsed.
    buffer = io.BytesIO(response.body)
    with zipfile.ZipFile(buffer, "a") as archive:
        archive.writestr("nested/", b"")
    transport = _FakeTransport([TransportResponse(status=200, body=buffer.getvalue())])
    rows = _rows_of(_connector(transport).extract("events", HOUR))
    assert [row["server_upload_time"] for row in rows] == [
        datetime(2026, 1, 1, 10, 10, tzinfo=UTC),
        datetime(2026, 1, 1, 10, 20, tzinfo=UTC),
        datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
    ]


def test_non_zip_payload_raises_with_zero_batches() -> None:
    transport = _FakeTransport([TransportResponse(status=200, body=b"not a zip archive")])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="not a valid ZIP archive"):
        emitted.extend(_connector(transport).extract("events", HOUR))
    assert emitted == []


def test_corrupt_gzip_member_raises_with_zero_batches() -> None:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("amplitude-events-1.json.gz", b"this is not gzip data")
    transport = _FakeTransport([TransportResponse(status=200, body=buffer.getvalue())])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="corrupt gzip member"):
        emitted.extend(_connector(transport).extract("events", HOUR))
    assert emitted == []


def test_malformed_json_line_raises_with_zero_batches() -> None:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        payload = json.dumps(_event("2026-01-01T10:10:00+00:00")).encode() + b"\n"
        archive.writestr(
            "amplitude-events-1.json.gz",
            gzip.compress(payload + b'{"event_type": "broken"\n'),
        )
    transport = _FakeTransport([TransportResponse(status=200, body=buffer.getvalue())])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="malformed JSON line"):
        emitted.extend(_connector(transport).extract("events", HOUR))
    assert emitted == []


# --- projection and the half-open filter (2.4) --------------------------------


def test_boundary_events_kept_at_start_dropped_at_end() -> None:
    transport = _FakeTransport(
        [
            _events(
                _event("2026-01-01T10:29:00+00:00"),
                _event("2026-01-01T10:30:00+00:00"),
            ),
            _events(
                _event("2026-01-01T11:59:00+00:00"),
                _event("2026-01-01T12:00:00+00:00"),
            ),
        ]
    )
    rows = _rows_of(_connector(transport).extract("events", WINDOW))
    assert [row["server_upload_time"] for row in rows] == [
        datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
        datetime(2026, 1, 1, 11, 59, tzinfo=UTC),
    ]


def test_event_time_outside_window_is_carried_as_a_column() -> None:
    transport = _FakeTransport(
        [_events(_event("2026-01-01T10:40:00+00:00", event_time="2026-01-01T09:00:00+00:00"))]
    )
    rows = _rows_of(_connector(transport).extract("events", HOUR))
    assert rows[0]["event_time"] == datetime(2026, 1, 1, 9, tzinfo=UTC)
    assert rows[0]["server_upload_time"] == datetime(2026, 1, 1, 10, 40, tzinfo=UTC)
    assert rows[0]["event_date"] == date(2026, 1, 1)


def test_documented_optional_fields_absent_map_to_null() -> None:
    transport = _FakeTransport(
        [_events(_event("2026-01-01T10:10:00+00:00", omit=("user_id", "device_id", "uuid")))]
    )
    rows = _rows_of(_connector(transport).extract("events", HOUR))
    assert rows[0]["user_id"] is None
    assert rows[0]["device_id"] is None
    assert rows[0]["uuid"] is None


def test_placeholder_session_id_maps_to_null() -> None:
    transport = _FakeTransport(
        [
            _events(
                _event("2026-01-01T10:10:00+00:00", session_id=-1),
            )
        ]
    )
    rows = _rows_of(_connector(transport).extract("events", HOUR))
    assert rows[0]["session_id"] is None


def test_undeclared_key_added_leaves_stream_unchanged() -> None:
    transport = _FakeTransport(
        [
            _events(
                _event(
                    "2026-01-01T10:10:00+00:00",
                    **{"new_source_field": {"nested": True}},
                )
            )
        ]
    )
    batches = list(_connector(transport).extract("events", HOUR))
    assert len(batches) == 1
    assert batches[0].schema.equals(EVENTS_SPEC.schema, check_metadata=False)
    assert "new_source_field" not in batches[0].schema.names


def test_missing_always_present_field_raises_with_zero_batches() -> None:
    transport = _FakeTransport([_events(_event("2026-01-01T10:10:00+00:00", omit=("event_type",)))])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="event_name"):
        emitted.extend(_connector(transport).extract("events", HOUR))
    assert emitted == []


def test_properties_rendered_as_canonical_compact_json() -> None:
    transport = _FakeTransport(
        [
            _events(
                _event(
                    "2026-01-01T10:10:00+00:00",
                    event_properties={"b": 1, "a": {"z": True, "y": 2}},
                    user_properties={"tier": "gold"},
                )
            )
        ]
    )
    rows = _rows_of(_connector(transport).extract("events", HOUR))
    assert rows[0]["event_properties"] == '{"a":{"y":2,"z":true},"b":1}'
    assert rows[0]["user_properties"] == '{"tier":"gold"}'


# --- ordering and batching (2.5) ----------------------------------------------


def test_shuffled_input_emits_deterministic_order() -> None:
    shuffled = [
        _event("2026-01-01T10:35:00+00:00", event_time="2026-01-01T10:34:00+00:00"),
        _event(
            "2026-01-01T10:35:00+00:00",
            event_time="2026-01-01T10:33:00+00:00",
            event_type="Plan Selected",
        ),
        _event("2026-01-01T10:30:00+00:00"),
        _event("2026-01-01T10:45:00+00:00"),
    ]
    first = _rows_of(_connector(_FakeTransport([_events(*shuffled)])).extract("events", HOUR))
    second = _rows_of(_connector(_FakeTransport([_events(*reversed(shuffled))])).extract("events", HOUR))
    assert first == second
    assert [row["server_upload_time"] for row in first] == [
        datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
        datetime(2026, 1, 1, 10, 35, tzinfo=UTC),
        datetime(2026, 1, 1, 10, 35, tzinfo=UTC),
        datetime(2026, 1, 1, 10, 45, tzinfo=UTC),
    ]
    # Same upload time falls through to event_time ascending.
    assert [row["event_time"] for row in first[1:3]] == [
        datetime(2026, 1, 1, 10, 33, tzinfo=UTC),
        datetime(2026, 1, 1, 10, 34, tzinfo=UTC),
    ]


def test_rows_chunk_into_batches_at_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.amplitude.connector._BATCH_ROWS", 2)
    events = [_event(f"2026-01-01T10:{minute:02d}:00+00:00") for minute in (5, 10, 15, 20, 25)]
    transport = _FakeTransport([_events(*events)])
    batches = list(_connector(transport).extract("events", HOUR))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(EVENTS_SPEC.schema, check_metadata=False)


# --- failure translation (3.1) ------------------------------------------------


@pytest.mark.parametrize("status", [401, 403])
def test_auth_failures_raise_permission_error_with_status_and_detail(status: int) -> None:
    transport = _FakeTransport([TransportResponse(status=status, body=b"Invalid credentials")])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError, match=f"HTTP {status}") as excinfo:
        emitted.extend(_connector(transport).extract("events", HOUR))
    assert "Invalid credentials" in str(excinfo.value)
    assert "BALT_AMPLITUDE_API_KEY" in str(excinfo.value)
    assert emitted == []


def test_400_raises_with_status_and_detail() -> None:
    transport = _FakeTransport(
        [TransportResponse(status=400, body=b"Export too large for the requested interval")]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError, match="HTTP 400") as excinfo:
        emitted.extend(_connector(transport).extract("events", HOUR))
    assert "Export too large" in str(excinfo.value)
    assert emitted == []


def test_429_raises_without_retrying_in_place() -> None:
    transport = _FakeTransport(
        [
            TransportResponse(
                status=429, body=b"Too many requests", headers={"Retry-After": "30"}
            )
        ]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError, match="HTTP 429") as excinfo:
        emitted.extend(_connector(transport).extract("events", HOUR))
    assert "Retry-After: 30" in str(excinfo.value)
    assert len(transport.calls) == 1  # no automatic retry
    assert emitted == []


@pytest.mark.parametrize("status", [500, 504])
def test_server_errors_raise_with_status_and_detail(status: int) -> None:
    transport = _FakeTransport([TransportResponse(status=status, body=b"Gateway timeout")])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError, match=f"HTTP {status}") as excinfo:
        emitted.extend(_connector(transport).extract("events", HOUR))
    assert "Gateway timeout" in str(excinfo.value)
    assert emitted == []


def test_transport_failure_raises_connection_error() -> None:
    transport = _FakeTransport(error=urllib.error.URLError("timed out"))
    with pytest.raises(ConnectionError, match="failed") as excinfo:
        _connector(transport).extract("events", HOUR)
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)


# --- contract acceptance (4.1-4.4) ---------------------------------------------


def test_populated_window_passes_contract() -> None:
    transport = _FakeTransport(
        [
            _events(
                _event("2026-01-01T10:35:00+00:00"),
                _event("2026-01-01T10:40:00+00:00"),
            ),
            _events(_event("2026-01-01T11:45:00+00:00")),
        ]
    )
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"events": 3}


def test_empty_window_yields_valid_zero_row_stream() -> None:
    transport = _FakeTransport()
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"events": 0}
    table = to_table(EVENTS_SPEC, _connector(transport).extract("events", WINDOW))
    assert table.schema.equals(EVENTS_SPEC.schema, check_metadata=False)
    assert table.num_rows == 0


def test_idempotent_rerun_emits_identical_batches() -> None:
    event = _event("2026-01-01T10:35:00+00:00")
    other = _event("2026-01-01T10:15:00+00:00")
    transport = _FakeTransport([_events(event, other), _events(other, event)])
    connector = _connector(transport)
    first = [batch.to_pylist() for batch in connector.extract("events", HOUR)]
    second = [batch.to_pylist() for batch in connector.extract("events", HOUR)]
    assert first == second
    assert first[0] == [row for batch in first for row in batch]
