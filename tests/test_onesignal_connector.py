"""Unit tests for the OneSignal connector: the five mandated cases plus export
lifecycle, cursor, projection, and drift scenarios.

All HTTP goes through a fake transport against sanitized inline fixtures, so
the suite never touches the network; export polling goes through an injected
sleeper, so it never sleeps.
"""

import csv
import gzip
import io
import json
from collections.abc import Callable, Mapping
from datetime import UTC, date, datetime
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pyarrow as pa
import pytest

import balt.connectors.onesignal.connector as onesignal_module
from balt.connectors.onesignal import (
    DEVICES_SCHEMA,
    DEVICES_SPEC,
    NOTIFICATIONS_SCHEMA,
    NOTIFICATIONS_SPEC,
    OnesignalApiError,
    OnesignalConnector,
    OnesignalSettings,
)
from balt.contracts import ExtractWindow, StreamSpec, as_batch_reader
from balt.testing import assert_connector_contract

APP_ID = "00000000-0000-0000-0000-000000000000"  # sanitized example app id
REST_KEY = "os-sanitized-test-key"
FILE_URL = "https://downloads.example.invalid/exports/device-export.csv.gz"
SEED = "2025-12-31T23:59:59.999Z"  # window.start minus one millisecond

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 0, tzinfo=UTC),
    end=datetime(2026, 1, 1, 1, tzinfo=UTC),
)
START_EPOCH = 1_767_225_600  # 2026-01-01T00:00:00Z
END_EPOCH = 1_767_229_200  # 2026-01-01T01:00:00Z

Handler = Callable[[str, dict[str, str], bytes], tuple[int, bytes]]


@pytest.fixture(autouse=True)
def _no_credentials_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_ONESIGNAL_APP_ID", raising=False)
    monkeypatch.delenv("BALT_ONESIGNAL_REST_API_KEY", raising=False)


# --- sanitized fixtures ------------------------------------------------------


_DEVICE_HEADER = [
    "id",
    "identifier",
    "session_count",
    "language",
    "device_type",
    "device_os",
    "device_model",
    "tags",
    "last_active",
    "created_at",
    "invalid_identifier",
    "playtime",
]


def _csv_payload(header: list[str], rows: list[list[str]]) -> bytes:
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    writer.writerow(header)
    writer.writerows(rows)
    return gzip.compress(buffer.getvalue().encode("utf-8"))


def _device_cells(sub_id: str, created_epoch: int, **overrides: str) -> list[str]:
    values = {
        "id": sub_id,
        "identifier": f"token-{sub_id}",
        "session_count": "3",
        "language": "en",
        "device_type": "1",
        "device_os": "15.1",
        "device_model": "Pixel 8",
        "tags": '{"plan":"pro","tier":"gold"}',
        "last_active": str(created_epoch + 60),
        "created_at": str(created_epoch),
        "invalid_identifier": "f",
        "playtime": "120",
    }
    values.update(overrides)
    return [values[column] for column in _DEVICE_HEADER]


def _window_device_rows() -> list[list[str]]:
    """Boundary rows at start-1s and end, window rows in scrambled CSV order."""
    return [
        _device_cells("device-d", END_EPOCH),  # == end, dropped
        _device_cells("device-b", START_EPOCH),  # == start, kept
        _device_cells("device-a", START_EPOCH - 1),  # start-1s, dropped
        _device_cells("device-c", START_EPOCH + 1_800),  # 00:30, kept
    ]


def _message(message_id: str, send_at: str, **overrides: Any) -> dict[str, Any]:
    message: dict[str, Any] = {
        "id": message_id,
        "name": f"Campaign {message_id}",
        "headings": {"en": f"Title {message_id}"},
        "contents": {"en": f"Body {message_id}"},
        "send_after": send_at,
        "queued_at": "2025-12-31T23:59:00.000Z",
        "successful": 10,
        "failed": 1,
        "errored": 0,
        "clicked": 2,
        # undeclared fields that must be dropped at projection time
        "big_picture": "https://example.invalid/pic.png",
        "large_icon": "https://example.invalid/icon.png",
        "segmentation": {"platform": "android"},
        "delivery_stats": {"successful_notifications": 10},
    }
    message.update(overrides)
    return message


def _window_messages() -> list[dict[str, Any]]:
    """Window messages in scrambled page order (page order is never trusted)."""
    return [
        _message("msg-mid", "2026-01-01T00:30:00+00:00"),
        _message("msg-start", "2026-01-01T00:00:00.000Z"),
    ]


def _json(status: int, payload: Any) -> tuple[int, bytes]:
    return status, json.dumps(payload).encode("utf-8")


class _FakeTransport:
    """Canned ``(status, body)`` transport recording every request it receives."""

    def __init__(self, handler: Handler) -> None:
        self._handler = handler
        self.calls: list[tuple[str, dict[str, str], bytes]] = []

    def __call__(self, url: str, headers: Mapping[str, str], body: bytes) -> tuple[int, bytes]:
        recorded = dict(headers)
        self.calls.append((url, recorded, body))
        return self._handler(url, dict(recorded), body)


def _default_handler() -> Handler:
    """Both streams served: export ready immediately, one notification page."""

    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        if "csv_export" in url:
            return _json(200, {"csv_file_url": FILE_URL})
        if url == FILE_URL:
            return 200, _csv_payload(_DEVICE_HEADER, _window_device_rows())
        if "/notifications" in url:
            offset = parse_qs(urlsplit(url).query)["time_offset"][0]
            if offset == SEED:
                return _json(
                    200,
                    {"notifications": _window_messages(), "next_time_offset": "opaque-2"},
                )
            return _json(200, {"notifications": []})
        raise AssertionError(f"unexpected url {url}")

    return handle


def _connector(handler: Handler | None = None, **kwargs: Any) -> OnesignalConnector:
    transport = _FakeTransport(handler if handler is not None else _default_handler())
    return OnesignalConnector(
        app_id=APP_ID, rest_api_key=REST_KEY, transport=transport, **kwargs
    )


def _rows(connector: OnesignalConnector, stream: str) -> list[dict[str, Any]]:
    return [row for batch in connector.extract(stream, WINDOW) for row in batch.to_pylist()]


def _batches(
    connector: OnesignalConnector, stream: str, window: ExtractWindow = WINDOW
) -> list[pa.RecordBatch]:
    return list(connector.extract(stream, window))


def _notification_calls(transport: _FakeTransport) -> list[tuple[str, dict[str, str], bytes]]:
    return [call for call in transport.calls if "/notifications" in call[0]]


# --- configuration (1.2) -----------------------------------------------------


def test_env_credentials_used_when_constructor_omits_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BALT_ONESIGNAL_APP_ID", "env-app-id")
    monkeypatch.setenv("BALT_ONESIGNAL_REST_API_KEY", "env-rest-key")
    transport = _FakeTransport(_default_handler())
    connector = OnesignalConnector(transport=transport)
    _rows(connector, "devices")
    url, headers, body = transport.calls[0]
    assert "app_id=env-app-id" in url
    assert headers["Authorization"] == "Key env-rest-key"
    assert body == b"{}"  # empty JSON submission body


def test_constructor_credentials_override_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BALT_ONESIGNAL_APP_ID", "env-app-id")
    monkeypatch.setenv("BALT_ONESIGNAL_REST_API_KEY", "env-rest-key")
    transport = _FakeTransport(_default_handler())
    connector = OnesignalConnector(app_id=APP_ID, rest_api_key=REST_KEY, transport=transport)
    _rows(connector, "devices")
    url, headers, _body = transport.calls[0]
    assert f"app_id={APP_ID}" in url
    assert "env-app-id" not in url
    assert headers["Authorization"] == f"Key {REST_KEY}"


def test_missing_configuration_names_environment_variables() -> None:
    transport = _FakeTransport(_default_handler())
    connector = OnesignalConnector(transport=transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in connector.extract("devices", WINDOW):
            emitted.append(batch)
    message = str(excinfo.value)
    assert "BALT_ONESIGNAL_APP_ID" in message
    assert "BALT_ONESIGNAL_REST_API_KEY" in message
    assert emitted == []
    assert transport.calls == []  # failed before any request


def test_missing_rest_api_key_names_environment_variable() -> None:
    connector = OnesignalConnector(app_id=APP_ID)
    with pytest.raises(ValueError) as excinfo:
        connector.extract("notifications", WINDOW)
    assert "BALT_ONESIGNAL_REST_API_KEY" in str(excinfo.value)


def test_settings_construct_directly_from_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BALT_ONESIGNAL_APP_ID", "settings-app-id")
    monkeypatch.setenv("BALT_ONESIGNAL_REST_API_KEY", "settings-rest-key")
    settings = OnesignalSettings()
    assert settings.app_id == "settings-app-id"
    assert settings.rest_api_key == "settings-rest-key"
    app_field = OnesignalSettings.model_fields["app_id"]
    key_field = OnesignalSettings.model_fields["rest_api_key"]
    assert app_field.description is not None
    assert key_field.description is not None
    assert "BALT_ONESIGNAL_APP_ID" in app_field.description
    assert "BALT_ONESIGNAL_REST_API_KEY" in key_field.description


def test_unknown_stream_lists_configured_names() -> None:
    connector = _connector()
    with pytest.raises(KeyError) as excinfo:
        connector.extract("players", WINDOW)
    assert "devices" in str(excinfo.value)
    assert "notifications" in str(excinfo.value)


# --- scaffold verification (1.1) ---------------------------------------------


def test_stream_spec_rejects_non_utc_timestamps() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(
            name="naive", schema=pa.schema([pa.field("created_at", pa.timestamp("us"))])
        )


def test_stream_specs_partition_on_event_date() -> None:
    for spec in (DEVICES_SPEC, NOTIFICATIONS_SPEC):
        assert spec.write_mode == "overwrite_partition"
        assert spec.partition_by == ("event_date",)
        assert spec.schema.field("event_date").type == pa.date32()
        for field in spec.schema:
            if isinstance(field.type, pa.TimestampType):
                assert field.type.tz == "UTC"


def test_streams_returns_both_declared_specs() -> None:
    assert _connector().streams() == (DEVICES_SPEC, NOTIFICATIONS_SPEC)


# --- devices export lifecycle (2.1) ------------------------------------------


def test_export_poll_download_happy_path() -> None:
    file_polls = 0

    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        nonlocal file_polls
        del headers, body
        if "csv_export" in url:
            return _json(200, {"csv_file_url": FILE_URL})
        if url == FILE_URL:
            file_polls += 1
            if file_polls <= 2:  # still generating: 404 NoSuchKey
                return 404, b"<Error><Code>NoSuchKey</Code></Error>"
            return 200, _csv_payload(_DEVICE_HEADER, _window_device_rows())
        raise AssertionError(f"unexpected url {url}")

    transport = _FakeTransport(handle)
    sleeps: list[float] = []
    connector = OnesignalConnector(
        app_id=APP_ID, rest_api_key=REST_KEY, transport=transport, sleeper=sleeps.append
    )
    rows = _rows(connector, "devices")
    assert [row["id"] for row in rows] == ["device-b", "device-c"]
    assert sleeps == [
        onesignal_module._POLL_INTERVAL_SECONDS,
        onesignal_module._POLL_INTERVAL_SECONDS,
    ]
    url, headers, body = transport.calls[0]
    assert "/players/csv_export" in url
    assert headers["Authorization"] == f"Key {REST_KEY}"
    assert body == b"{}"
    file_calls = [call for call in transport.calls if call[0] == FILE_URL]
    assert len(file_calls) == 3
    assert all("Authorization" not in headers for _url, headers, _body in file_calls)


def test_concurrent_export_400_names_condition() -> None:
    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        assert "csv_export" in url
        return 400, b"User already running another CSV export. Please try again later."

    transport = _FakeTransport(handle)
    connector = OnesignalConnector(app_id=APP_ID, rest_api_key=REST_KEY, transport=transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(OnesignalApiError) as excinfo:
        for batch in connector.extract("devices", WINDOW):
            emitted.append(batch)
    message = str(excinfo.value)
    assert "HTTP 400" in message
    assert "/players/csv_export" in message
    assert "already running another CSV export" in message  # OneSignal's own message
    assert "only one export per account at a time" in message  # named condition
    assert REST_KEY not in message
    assert emitted == []


def test_export_disabled_403_names_disabled_exports() -> None:
    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        assert "csv_export" in url
        return 403, b"Forbidden"

    transport = _FakeTransport(handle)
    connector = OnesignalConnector(app_id=APP_ID, rest_api_key=REST_KEY, transport=transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(OnesignalApiError) as excinfo:
        for batch in connector.extract("devices", WINDOW):
            emitted.append(batch)
    message = str(excinfo.value)
    assert "HTTP 403" in message
    assert "CSV exports are disabled" in message
    assert emitted == []


def test_download_failure_raises_with_status() -> None:
    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        if "csv_export" in url:
            return _json(200, {"csv_file_url": FILE_URL})
        return 500, b"<html>\n  Internal Server Error\n</html>"

    transport = _FakeTransport(handle)
    connector = OnesignalConnector(app_id=APP_ID, rest_api_key=REST_KEY, transport=transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(OnesignalApiError) as excinfo:
        for batch in connector.extract("devices", WINDOW):
            emitted.append(batch)
    message = str(excinfo.value)
    assert "HTTP 500" in message
    assert FILE_URL in message
    assert "Internal Server Error" in message
    assert emitted == []


def test_export_submission_without_file_url_raises() -> None:
    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        assert "csv_export" in url
        return 200, json.dumps({"id": "job-1"}).encode()

    connector = _connector(handle)
    with pytest.raises(ValueError, match="csv_file_url"):
        _batches(connector, "devices")


def test_export_submission_non_json_payload_raises() -> None:
    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        assert "csv_export" in url
        return 200, b"<html>bad gateway</html>"

    connector = _connector(handle)
    with pytest.raises(ValueError, match="not valid JSON"):
        _batches(connector, "devices")


def test_poll_deadline_gives_up_with_actionable_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(onesignal_module, "_POLL_MAX_ATTEMPTS", 3)

    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        if "csv_export" in url:
            return _json(200, {"csv_file_url": FILE_URL})
        return 404, b"<Error><Code>NoSuchKey</Code></Error>"

    sleeps: list[float] = []
    connector = OnesignalConnector(
        app_id=APP_ID, rest_api_key=REST_KEY, transport=_FakeTransport(handle),
        sleeper=sleeps.append,
    )
    with pytest.raises(ConnectionError, match="still generating"):
        _batches(connector, "devices")
    assert len(sleeps) == 3


# --- devices windowing (2.2) --------------------------------------------------


def test_devices_half_open_boundaries() -> None:
    rows = _rows(_connector(), "devices")
    assert [(row["id"], row["created_at"]) for row in rows] == [
        ("device-b", datetime(2026, 1, 1, 0, tzinfo=UTC)),
        ("device-c", datetime(2026, 1, 1, 0, 30, tzinfo=UTC)),
    ]


def test_devices_export_line_order_is_not_trusted() -> None:
    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        if "csv_export" in url:
            return _json(200, {"csv_file_url": FILE_URL})
        rows = [
            _device_cells("device-zz", START_EPOCH + 60),
            _device_cells("device-aa", START_EPOCH + 60),
            _device_cells("device-mm", START_EPOCH),
        ]
        return 200, _csv_payload(_DEVICE_HEADER, rows)

    rows = _rows(_connector(handle), "devices")
    assert [row["id"] for row in rows] == ["device-mm", "device-aa", "device-zz"]


def test_devices_typed_values_from_csv_cells() -> None:
    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        if "csv_export" in url:
            return _json(200, {"csv_file_url": FILE_URL})
        cells = _device_cells(
            "device-typed",
            START_EPOCH,
            invalid_identifier="t",
            last_active=str(START_EPOCH + 60),
        )
        return 200, _csv_payload(_DEVICE_HEADER, [cells])

    rows = _rows(_connector(handle), "devices")
    assert len(rows) == 1
    row = rows[0]
    assert row["created_at"] == datetime(2026, 1, 1, tzinfo=UTC)
    assert row["last_active"] == datetime(2026, 1, 1, 0, 1, tzinfo=UTC)
    assert row["event_date"] == date(2026, 1, 1)
    assert row["invalid_identifier"] is True
    assert row["device_type"] == 1
    assert row["session_count"] == 3
    assert row["playtime"] == 120
    assert row["tags"] == '{"plan":"pro","tier":"gold"}'


def test_extra_csv_columns_are_dropped() -> None:
    header = [*_DEVICE_HEADER, "amount_spent"]

    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        if "csv_export" in url:
            return _json(200, {"csv_file_url": FILE_URL})
        cells = _device_cells("device-extra", START_EPOCH)
        return 200, _csv_payload(header, [cells + ["1.50"]])

    batches = _batches(_connector(handle), "devices")
    assert len(batches) == 1
    projected = batches[0].to_pylist()[0]
    assert list(projected) == DEVICES_SCHEMA.names
    assert "amount_spent" not in projected


def test_missing_declared_header_column_raises_with_zero_batches() -> None:
    header = [column for column in _DEVICE_HEADER if column != "playtime"]
    full_cells = _device_cells("device-a", START_EPOCH)
    cells = [
        value
        for column, value in zip(_DEVICE_HEADER, full_cells, strict=True)
        if column != "playtime"
    ]

    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        if "csv_export" in url:
            return _json(200, {"csv_file_url": FILE_URL})
        return 200, _csv_payload(header, [cells])

    transport = _FakeTransport(handle)
    connector = OnesignalConnector(app_id=APP_ID, rest_api_key=REST_KEY, transport=transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in connector.extract("devices", WINDOW):
            emitted.append(batch)
    message = str(excinfo.value)
    assert "'devices'" in message
    assert "'playtime'" in message
    assert emitted == []


def test_header_only_csv_yields_zero_batches() -> None:
    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        if "csv_export" in url:
            return _json(200, {"csv_file_url": FILE_URL})
        return 200, _csv_payload(_DEVICE_HEADER, [])

    connector = _connector(handle)
    reader = as_batch_reader(DEVICES_SPEC, connector.extract("devices", WINDOW))
    try:
        assert reader.schema.equals(DEVICES_SPEC.schema, check_metadata=False)
        assert reader.read_all().num_rows == 0
    finally:
        reader.close()


def test_non_gzip_payload_raises_describing_kind() -> None:
    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        if "csv_export" in url:
            return _json(200, {"csv_file_url": FILE_URL})
        return 200, b"<Error><Code>AccessDenied</Code></Error>"

    connector = _connector(handle)
    with pytest.raises(ValueError, match="not gzip-compressed CSV"):
        _batches(connector, "devices")


def test_malformed_csv_value_raises_naming_column_with_zero_batches() -> None:
    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        if "csv_export" in url:
            return _json(200, {"csv_file_url": FILE_URL})
        cells = _device_cells("device-a", START_EPOCH, created_at="not-a-timestamp")
        return 200, _csv_payload(_DEVICE_HEADER, [cells])

    connector = _connector(handle)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in connector.extract("devices", WINDOW):
            emitted.append(batch)
    message = str(excinfo.value)
    assert "'devices'" in message
    assert "'created_at'" in message
    assert emitted == []


def test_devices_batching_at_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(onesignal_module, "_BATCH_ROWS", 2)
    rows = [
        _device_cells(f"device-{index}", START_EPOCH + index) for index in range(1, 6)
    ]

    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        if "csv_export" in url:
            return _json(200, {"csv_file_url": FILE_URL})
        return 200, _csv_payload(_DEVICE_HEADER, rows)

    batches = _batches(_connector(handle), "devices")
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    assert all(
        batch.schema.equals(DEVICES_SPEC.schema, check_metadata=False) for batch in batches
    )


# --- notifications cursor (3.1) -----------------------------------------------


def test_seed_is_start_minus_one_millisecond() -> None:
    transport = _FakeTransport(_default_handler())
    connector = OnesignalConnector(app_id=APP_ID, rest_api_key=REST_KEY, transport=transport)
    _rows(connector, "notifications")
    url, headers, body = _notification_calls(transport)[0]
    params = parse_qs(urlsplit(url).query)
    assert params["app_id"] == [APP_ID]
    assert params["limit"] == ["50"]
    assert params["time_offset"] == [SEED]
    assert "offset" not in params
    assert body == b""
    assert headers["Authorization"] == f"Key {REST_KEY}"


def test_message_exactly_at_window_start_is_emitted() -> None:
    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        assert "/notifications" in url
        return _json(
            200, {"notifications": [_message("msg-start", "2026-01-01T00:00:00.000Z")]}
        )

    rows = _rows(_connector(handle), "notifications")
    assert [row["id"] for row in rows] == ["msg-start"]


def test_cursor_pages_followed_in_sequence_without_offset() -> None:
    transport = _FakeTransport(_default_handler())
    connector = OnesignalConnector(app_id=APP_ID, rest_api_key=REST_KEY, transport=transport)
    rows = _rows(connector, "notifications")
    assert [row["id"] for row in rows] == ["msg-start", "msg-mid"]
    calls = _notification_calls(transport)
    assert len(calls) == 2
    offsets = [parse_qs(urlsplit(url).query)["time_offset"][0] for url, _h, _b in calls]
    assert offsets == [SEED, "opaque-2"]
    for url, _headers, _body in calls:
        params = parse_qs(urlsplit(url).query)
        assert params["limit"] == ["50"]
        assert "offset" not in params


def test_boundary_messages_start_before_end_emitted_end_stopped() -> None:
    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        assert "/notifications" in url
        return _json(
            200,
            {
                "notifications": [
                    _message("msg-start", "2026-01-01T00:00:00.000Z"),
                    _message("msg-before-end", "2026-01-01T00:59:59Z"),
                    _message("msg-at-end", "2026-01-01T01:00:00Z"),
                    _message("msg-after-end", "2026-01-01T01:30:00Z"),
                ],
                "next_time_offset": "opaque-never-fetched",
            },
        )

    transport = _FakeTransport(handle)
    connector = OnesignalConnector(app_id=APP_ID, rest_api_key=REST_KEY, transport=transport)
    rows = _rows(connector, "notifications")
    assert [row["id"] for row in rows] == ["msg-start", "msg-before-end"]
    # the walk stops at the first message >= window.end: page two is never fetched
    assert len(_notification_calls(transport)) == 1


def test_seed_gap_message_rechecked_out_of_window() -> None:
    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        assert "/notifications" in url
        return _json(
            200,
            {
                "notifications": [
                    _message("msg-gap", "2025-12-31T23:59:59.999500Z"),  # < start
                    _message("msg-start", "2026-01-01T00:00:00.000Z"),
                ]
            },
        )

    rows = _rows(_connector(handle), "notifications")
    assert [row["id"] for row in rows] == ["msg-start"]


@pytest.mark.parametrize(
    "overrides",
    [
        {"send_after": None},
        {"send_after": "not-a-timestamp"},
    ],
    ids=["null", "malformed"],
)
def test_missing_or_bad_send_after_raises_naming_message_id(
    overrides: dict[str, Any],
) -> None:
    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        assert "/notifications" in url
        broken = _message("msg-broken", "2026-01-01T00:10:00Z", **overrides)
        return _json(200, {"notifications": [broken]})

    transport = _FakeTransport(handle)
    connector = OnesignalConnector(app_id=APP_ID, rest_api_key=REST_KEY, transport=transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in connector.extract("notifications", WINDOW):
            emitted.append(batch)
    message = str(excinfo.value)
    assert "msg-broken" in message
    assert "'send_after'" in message
    assert emitted == []


# --- notifications projection (3.2) -------------------------------------------


def test_notification_projection_matches_declared_schema() -> None:
    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        assert "/notifications" in url
        return _json(
            200,
            {
                "notifications": [
                    _message(
                        "msg-projection",
                        "2026-01-01T00:15:00Z",
                        queued_at=None,
                        headings={"en": "Hello"},
                        contents={"en": "World"},
                    )
                ]
            },
        )

    batches = _batches(_connector(handle), "notifications")
    assert len(batches) == 1
    assert batches[0].schema.equals(NOTIFICATIONS_SPEC.schema, check_metadata=False)
    row = batches[0].to_pylist()[0]
    assert set(row) == set(NOTIFICATIONS_SPEC.schema.names)
    assert row["id"] == "msg-projection"
    assert row["title"] == "Hello"
    assert row["body"] == "World"
    assert row["send_after"] == datetime(2026, 1, 1, 0, 15, tzinfo=UTC)
    assert row["queued_at"] is None
    assert row["event_date"] == date(2026, 1, 1)
    assert row["successful"] == 10
    assert row["clicked"] == 2
    for dropped in ("big_picture", "segmentation", "delivery_stats", "images"):
        assert dropped not in row


def test_declared_field_missing_from_message_raises_with_zero_batches() -> None:
    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        assert "/notifications" in url
        message = _message("msg-drift", "2026-01-01T00:10:00Z")
        del message["queued_at"]
        return _json(200, {"notifications": [message]})

    transport = _FakeTransport(handle)
    connector = OnesignalConnector(app_id=APP_ID, rest_api_key=REST_KEY, transport=transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in connector.extract("notifications", WINDOW):
            emitted.append(batch)
    message = str(excinfo.value)
    assert "'notifications'" in message
    assert "'queued_at'" in message
    assert emitted == []


def test_failure_on_later_page_emits_zero_batches() -> None:
    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        assert "/notifications" in url
        offset = parse_qs(urlsplit(url).query)["time_offset"][0]
        if offset == SEED:
            return _json(
                200,
                {
                    "notifications": [_message("msg-one", "2026-01-01T00:10:00Z")],
                    "next_time_offset": "opaque-2",
                },
            )
        return 500, b"<html>\n  Internal Server Error\n</html>"

    transport = _FakeTransport(handle)
    connector = OnesignalConnector(app_id=APP_ID, rest_api_key=REST_KEY, transport=transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(OnesignalApiError) as excinfo:
        for batch in connector.extract("notifications", WINDOW):
            emitted.append(batch)
    message = str(excinfo.value)
    assert "HTTP 500" in message
    assert "/notifications" in message
    assert "Internal Server Error" in message
    assert emitted == []


def test_notifications_batching_at_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(onesignal_module, "_BATCH_ROWS", 2)
    messages = [
        _message(f"msg-{index}", f"2026-01-01T00:0{index}:00Z") for index in range(1, 6)
    ]

    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        assert "/notifications" in url
        return _json(200, {"notifications": messages})

    batches = _batches(_connector(handle), "notifications")
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    assert all(
        batch.schema.equals(NOTIFICATIONS_SPEC.schema, check_metadata=False)
        for batch in batches
    )


# --- failure translation (4.1) -------------------------------------------------


@pytest.mark.parametrize("stream", ["devices", "notifications"])
def test_401_names_rejected_key_without_echoing_it(stream: str) -> None:
    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        return 401, b'{"errors":["Your app id or rest api key is incorrect"]}'

    transport = _FakeTransport(handle)
    connector = OnesignalConnector(app_id=APP_ID, rest_api_key=REST_KEY, transport=transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(OnesignalApiError) as excinfo:
        for batch in connector.extract(stream, WINDOW):
            emitted.append(batch)
    message = str(excinfo.value)
    assert "HTTP 401" in message
    assert "/notifications" in message or "/players/csv_export" in message
    assert "REST API key was rejected" in message
    assert "BALT_ONESIGNAL_REST_API_KEY" in message
    assert REST_KEY not in message  # the key value is never echoed
    assert emitted == []


def test_transport_failure_raises_connection_error() -> None:
    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del url, headers, body
        raise OSError("connection refused")

    connector = _connector(handle)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="connection refused"):
        for batch in connector.extract("devices", WINDOW):
            emitted.append(batch)
    assert emitted == []


def test_non_json_notifications_payload_raises() -> None:
    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        assert "/notifications" in url
        return 200, b"<html>bad gateway</html>"

    connector = _connector(handle)
    with pytest.raises(ValueError, match="not valid JSON"):
        _batches(connector, "notifications")


# --- contract acceptance: the five mandated cases (3.3) -----------------------


def test_populated_window_passes_contract_on_both_streams() -> None:
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"devices": 2, "notifications": 2}


def test_empty_window_yields_valid_zero_row_streams() -> None:
    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        if "csv_export" in url:
            return _json(200, {"csv_file_url": FILE_URL})
        if url == FILE_URL:
            rows = [_device_cells("device-old", START_EPOCH - 60)]
            return 200, _csv_payload(_DEVICE_HEADER, rows)
        return _json(200, {"notifications": []})

    connector = _connector(handle)
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"devices": 0, "notifications": 0}
    for spec in (DEVICES_SPEC, NOTIFICATIONS_SPEC):
        reader = as_batch_reader(spec, connector.extract(spec.name, WINDOW))
        try:
            assert reader.schema.equals(spec.schema, check_metadata=False)
            assert reader.read_all().num_rows == 0
        finally:
            reader.close()


def test_idempotent_rerun_emits_identical_batches() -> None:
    connector = _connector()
    for spec in (DEVICES_SPEC, NOTIFICATIONS_SPEC):
        first = [batch.to_pylist() for batch in connector.extract(spec.name, WINDOW)]
        second = [batch.to_pylist() for batch in connector.extract(spec.name, WINDOW)]
        assert first == second


# --- schema drift: added source field leaves the stream unchanged --------------
# (the devices direction is test_extra_csv_columns_are_dropped above)


def test_extra_message_field_leaves_notifications_stream_unchanged() -> None:
    def handle(url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        assert "/notifications" in url
        return _json(200, {"notifications": [_message("msg-extra", "2026-01-01T00:10:00Z")]})

    rows = _rows(_connector(handle), "notifications")
    assert list(rows[0]) == NOTIFICATIONS_SCHEMA.names
    assert "big_picture" not in rows[0]
    assert "delivery_stats" not in rows[0]
