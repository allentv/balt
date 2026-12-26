"""Unit tests for the Google Play Console connector: checklist cases + drift and error scenarios.

All HTTP goes through a fake transport against sanitized inline fixtures, so
the suite never touches the network.
"""

import json
from collections.abc import Callable, Mapping
from datetime import date, datetime, timezone
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.google_play_console import (
    CRASH_RATE_SPEC,
    GooglePlayConsoleApiError,
    GooglePlayConsoleConnector,
    GooglePlayConsoleSettings,
)
from balt.contracts import ExtractWindow, StreamSpec, as_batch_reader
from balt.testing import assert_connector_contract

UTC = timezone.utc

PACKAGE = "com.example.sandbox"  # sanitized example package name
TOKEN = "ya29-sanitized-test-token"

WINDOW = ExtractWindow(
    start=datetime(2026, 3, 1, 10, tzinfo=UTC),
    end=datetime(2026, 3, 1, 12, tzinfo=UTC),
)

Handler = Callable[[str, dict[str, Any]], tuple[int, str]]


@pytest.fixture(autouse=True)
def _no_credentials_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_GOOGLE_PLAY_PACKAGE_NAME", raising=False)
    monkeypatch.delenv("BALT_GOOGLE_PLAY_ACCESS_TOKEN", raising=False)


# --- sanitized fixtures ------------------------------------------------------


def _dt(moment: datetime) -> dict[str, int | str]:
    """A ``google.type.DateTime`` object for an hour-aligned UTC instant."""
    return {
        "year": moment.year,
        "month": moment.month,
        "day": moment.day,
        "hours": moment.hour,
        "minutes": moment.minute,
        "seconds": moment.second,
        "timeZone": "UTC",
    }


def _dimensions(**overrides: str) -> list[dict[str, Any]]:
    """The declared dimension entries; overrides replace values by dimension name."""
    values = {
        "apiLevel": "35",
        "versionCode": "91200001",
        "deviceModel": "google/coral",
        "deviceBrand": "google",
        "deviceType": "PHONE",
        "countryCode": "US",
    }
    values.update(overrides)
    entries: list[dict[str, Any]] = []
    for name, value in values.items():
        entry: dict[str, Any] = {"dimension": name}
        entry["int64Value" if name == "versionCode" else "stringValue"] = value
        entries.append(entry)
    return entries


def _metrics(**values: str) -> list[dict[str, Any]]:
    return [
        {"metric": name, "decimalValue": {"value": value}} for name, value in values.items()
    ]


_CRASH_METRICS = {
    "crashRate": "0.0042",
    "crashRate7dUserWeighted": "0.0039",
    "userPerceivedCrashRate": "0.0031",
    "distinctUsers": "57000",
}
_ANR_METRICS = {
    "anrRate": "0.0021",
    "userPerceivedAnrRate": "0.0018",
    "distinctUsers": "57000",
}


def _row(
    moment: datetime,
    metrics: dict[str, str],
    dimensions: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {
        "startTime": _dt(moment),
        "dimensions": _dimensions() if dimensions is None else dimensions,
        "metrics": _metrics(**metrics),
    }


def _crash_rows() -> list[dict[str, Any]]:
    """Window rows plus boundary rows at 09:00 (before) and 12:00 (== end)."""
    return [
        _row(datetime(2026, 3, 1, 9, tzinfo=UTC), _CRASH_METRICS),
        _row(datetime(2026, 3, 1, 10, tzinfo=UTC), _CRASH_METRICS),
        _row(datetime(2026, 3, 1, 11, tzinfo=UTC), _CRASH_METRICS),
        _row(datetime(2026, 3, 1, 12, tzinfo=UTC), _CRASH_METRICS),
    ]


def _anr_rows() -> list[dict[str, Any]]:
    """One in-window row plus a boundary row at 12:00 (== end, dropped)."""
    return [
        _row(datetime(2026, 3, 1, 10, tzinfo=UTC), _ANR_METRICS),
        _row(datetime(2026, 3, 1, 12, tzinfo=UTC), _ANR_METRICS),
    ]


class _FakeTransport:
    """Canned ``(status, body)`` transport recording every request it receives."""

    def __init__(self, handler: Handler) -> None:
        self._handler = handler
        self.calls: list[tuple[str, dict[str, str], dict[str, Any]]] = []

    def __call__(self, url: str, headers: Mapping[str, str], body: bytes) -> tuple[int, str]:
        request = json.loads(body)
        self.calls.append((url, dict(headers), request))
        return self._handler(url, request)


def _metric_set_of(url: str) -> str:
    return url.rsplit("/", 1)[-1].split(":", 1)[0]


def _ok(rows_by_metric_set: dict[str, list[dict[str, Any]]]) -> Handler:
    def handle(url: str, request: dict[str, Any]) -> tuple[int, str]:
        del request
        return 200, json.dumps({"rows": rows_by_metric_set.get(_metric_set_of(url), [])})

    return handle


def _connector(transport: _FakeTransport | None = None) -> GooglePlayConsoleConnector:
    if transport is None:
        transport = _FakeTransport(
            _ok({"crashRateMetricSet": _crash_rows(), "anrRateMetricSet": _anr_rows()})
        )
    return GooglePlayConsoleConnector(
        package_name=PACKAGE, access_token=TOKEN, transport=transport
    )


def _rows(
    connector: GooglePlayConsoleConnector,
    stream: str,
    window: ExtractWindow = WINDOW,
) -> list[dict[str, Any]]:
    return [
        row for batch in connector.extract(stream, window) for row in batch.to_pylist()
    ]


# --- configuration (1.2) -----------------------------------------------------


def test_env_credentials_used_when_constructor_omits_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BALT_GOOGLE_PLAY_PACKAGE_NAME", "com.env.app")
    monkeypatch.setenv("BALT_GOOGLE_PLAY_ACCESS_TOKEN", "env-token")
    transport = _FakeTransport(_ok({"crashRateMetricSet": _crash_rows()}))
    connector = GooglePlayConsoleConnector(transport=transport)
    _rows(connector, "crash_rate")
    url, headers, _body = transport.calls[0]
    assert url == (
        "https://playdeveloperreporting.googleapis.com/v1beta1"
        "/apps/com.env.app/crashRateMetricSet:query"
    )
    assert headers["Authorization"] == "Bearer env-token"


def test_constructor_credentials_override_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_GOOGLE_PLAY_PACKAGE_NAME", "com.env.app")
    monkeypatch.setenv("BALT_GOOGLE_PLAY_ACCESS_TOKEN", "env-token")
    transport = _FakeTransport(_ok({"crashRateMetricSet": _crash_rows()}))
    connector = GooglePlayConsoleConnector(
        package_name=PACKAGE, access_token=TOKEN, transport=transport
    )
    _rows(connector, "crash_rate")
    url, headers, _body = transport.calls[0]
    assert f"/apps/{PACKAGE}/" in url
    assert "com.env.app" not in url
    assert headers["Authorization"] == f"Bearer {TOKEN}"


def test_missing_configuration_names_environment_variables() -> None:
    transport = _FakeTransport(_ok({}))
    connector = GooglePlayConsoleConnector(transport=transport)
    with pytest.raises(ValueError) as excinfo:
        connector.extract("crash_rate", WINDOW)
    message = str(excinfo.value)
    assert "BALT_GOOGLE_PLAY_PACKAGE_NAME" in message
    assert "BALT_GOOGLE_PLAY_ACCESS_TOKEN" in message
    assert transport.calls == []  # failed before any request


def test_settings_construct_directly_from_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BALT_GOOGLE_PLAY_PACKAGE_NAME", "com.settings.app")
    monkeypatch.setenv("BALT_GOOGLE_PLAY_ACCESS_TOKEN", "settings-token")
    settings = GooglePlayConsoleSettings()
    assert settings.package_name == "com.settings.app"
    assert settings.access_token == "settings-token"
    package_field = GooglePlayConsoleSettings.model_fields["package_name"]
    token_field = GooglePlayConsoleSettings.model_fields["access_token"]
    assert package_field.description is not None
    assert token_field.description is not None
    assert "BALT_GOOGLE_PLAY_PACKAGE_NAME" in package_field.description
    assert "BALT_GOOGLE_PLAY_ACCESS_TOKEN" in token_field.description


def test_unknown_stream_lists_configured_names() -> None:
    connector = _connector()
    with pytest.raises(KeyError) as excinfo:
        connector.extract("vitals", WINDOW)
    assert "crash_rate" in str(excinfo.value)
    assert "anr_rate" in str(excinfo.value)


def test_unsupported_metric_set_lists_supported_ids() -> None:
    with pytest.raises(ValueError) as excinfo:
        GooglePlayConsoleConnector(metric_sets={"stability": "vitalsFooMetricSet"})
    message = str(excinfo.value)
    assert "vitalsFooMetricSet" in message
    assert "crashRateMetricSet" in message
    assert "anrRateMetricSet" in message


# --- scaffold verification (1.1) ---------------------------------------------


def test_stream_spec_rejects_non_utc_timestamps() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(
            name="naive", schema=pa.schema([pa.field("bucket_start", pa.timestamp("us"))])
        )


# --- request construction (2.1) ----------------------------------------------


def test_request_carries_url_auth_and_hour_aligned_bounds() -> None:
    window = ExtractWindow(
        start=datetime(2026, 3, 1, 10, 30, tzinfo=UTC),
        end=datetime(2026, 3, 1, 12, 15, tzinfo=UTC),
    )
    transport = _FakeTransport(_ok({"crashRateMetricSet": []}))
    connector = _connector(transport)
    list(connector.extract("crash_rate", window))
    url, headers, body = transport.calls[0]
    assert url == (
        "https://playdeveloperreporting.googleapis.com/v1beta1"
        f"/apps/{PACKAGE}/crashRateMetricSet:query"
    )
    assert headers["Authorization"] == f"Bearer {TOKEN}"
    assert body["timeline_spec"] == {
        "aggregation_period": "HOURLY",
        # window.start floored to the hour, inclusive
        "start_time": {
            "year": 2026,
            "month": 3,
            "day": 1,
            "hours": 10,
            "minutes": 0,
            "seconds": 0,
            "timeZone": "UTC",
        },
        # window.end rounded up to the hour, exclusive
        "end_time": {
            "year": 2026,
            "month": 3,
            "day": 1,
            "hours": 13,
            "minutes": 0,
            "seconds": 0,
            "timeZone": "UTC",
        },
    }
    assert body["dimensions"] == [
        "apiLevel",
        "versionCode",
        "deviceModel",
        "deviceBrand",
        "deviceType",
        "countryCode",
    ]
    assert body["metrics"] == [
        "crashRate",
        "crashRate7dUserWeighted",
        "userPerceivedCrashRate",
        "distinctUsers",
    ]
    assert body["page_size"] == 10_000


# --- window semantics (2.2) ---------------------------------------------------


def test_boundary_buckets_kept_and_dropped() -> None:
    rows = _rows(_connector(), "crash_rate")
    assert [row["bucket_start"] for row in rows] == [
        datetime(2026, 3, 1, 10, tzinfo=UTC),
        datetime(2026, 3, 1, 11, tzinfo=UTC),
    ]


def test_pagination_emits_every_row_once_in_sorted_order() -> None:
    first_page = [
        _row(datetime(2026, 3, 1, 11, tzinfo=UTC), _CRASH_METRICS, _dimensions(versionCode="200")),
        _row(datetime(2026, 3, 1, 10, tzinfo=UTC), _CRASH_METRICS, _dimensions(versionCode="200")),
    ]
    second_page = [
        _row(datetime(2026, 3, 1, 10, tzinfo=UTC), _CRASH_METRICS, _dimensions(versionCode="100")),
        _row(datetime(2026, 3, 1, 11, tzinfo=UTC), _CRASH_METRICS, _dimensions(versionCode="100")),
    ]

    def handle(url: str, request: dict[str, Any]) -> tuple[int, str]:
        del url
        if request.get("page_token") == "page-2":
            return 200, json.dumps({"rows": second_page})
        return 200, json.dumps({"rows": first_page, "nextPageToken": "page-2"})

    transport = _FakeTransport(handle)
    rows = _rows(_connector(transport), "crash_rate")
    assert [(row["bucket_start"], row["versionCode"]) for row in rows] == [
        (datetime(2026, 3, 1, 10, tzinfo=UTC), 100),
        (datetime(2026, 3, 1, 10, tzinfo=UTC), 200),
        (datetime(2026, 3, 1, 11, tzinfo=UTC), 100),
        (datetime(2026, 3, 1, 11, tzinfo=UTC), 200),
    ]
    assert len(transport.calls) == 2
    assert transport.calls[1][2]["page_token"] == "page-2"


def test_batches_are_capped_at_ten_thousand_rows() -> None:
    rows = [
        _row(datetime(2026, 3, 1, 10, tzinfo=UTC), _CRASH_METRICS, _dimensions(versionCode=str(i)))
        for i in range(10_001)
    ]
    transport = _FakeTransport(_ok({"crashRateMetricSet": rows}))
    batches = list(_connector(transport).extract("crash_rate", WINDOW))
    assert [batch.num_rows for batch in batches] == [10_000, 1]
    assert all(
        batch.schema.equals(CRASH_RATE_SPEC.schema, check_metadata=False) for batch in batches
    )


def test_missing_declared_dimension_raises_with_zero_batches() -> None:
    row = _row(datetime(2026, 3, 1, 10, tzinfo=UTC), _CRASH_METRICS)
    row["dimensions"] = [
        entry for entry in row["dimensions"] if entry["dimension"] != "deviceModel"
    ]
    transport = _FakeTransport(_ok({"crashRateMetricSet": [row]}))
    connector = _connector(transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in connector.extract("crash_rate", WINDOW):
            emitted.append(batch)
    assert "crash_rate" in str(excinfo.value)
    assert "deviceModel" in str(excinfo.value)
    assert emitted == []


# --- typed values (2.3) -------------------------------------------------------


def test_decimal_dimension_and_event_date_types() -> None:
    window = ExtractWindow(
        start=datetime(2026, 3, 1, 14, tzinfo=UTC),
        end=datetime(2026, 3, 1, 15, tzinfo=UTC),
    )
    row = _row(
        datetime(2026, 3, 1, 14, tzinfo=UTC),
        {**_CRASH_METRICS, "crashRate": "0.0042"},
        _dimensions(versionCode="91200001"),
    )
    transport = _FakeTransport(_ok({"crashRateMetricSet": [row]}))
    rows = _rows(_connector(transport), "crash_rate", window)
    assert len(rows) == 1
    assert rows[0]["bucket_start"] == datetime(2026, 3, 1, 14, tzinfo=UTC)
    assert rows[0]["event_date"] == date(2026, 3, 1)
    assert rows[0]["crashRate"] == 0.0042
    assert rows[0]["versionCode"] == 91_200_001
    assert isinstance(rows[0]["versionCode"], int)


# --- failure translation (3.1, 3.2) -------------------------------------------


@pytest.mark.parametrize(
    ("http_status", "status_code", "message"),
    [
        (
            403,
            "PERMISSION_DENIED",
            "Caller does not have permission to execute the specified action.",
        ),
        (
            429,
            "RESOURCE_EXHAUSTED",
            "Quota exceeded for quota metric 'queries' and limit 'Queries per minute'.",
        ),
        (
            400,
            "INVALID_ARGUMENT",
            "Invalid field timeline_spec.aggregation_period",
        ),
    ],
)
def test_google_error_body_raises_with_reported_status(
    http_status: int, status_code: str, message: str
) -> None:
    body = json.dumps({"error": {"code": http_status, "message": message, "status": status_code}})
    transport = _FakeTransport(lambda url, request: (http_status, body))
    connector = _connector(transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(GooglePlayConsoleApiError) as excinfo:
        for batch in connector.extract("crash_rate", WINDOW):
            emitted.append(batch)
    text = str(excinfo.value)
    assert f"HTTP {http_status}" in text
    assert status_code in text
    assert message in text
    assert emitted == []


def test_non_json_error_body_raises_with_status_endpoint_and_snippet() -> None:
    transport = _FakeTransport(
        lambda url, request: (500, "<html>\n  Internal Server Error\n</html>")
    )
    connector = _connector(transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError) as excinfo:
        for batch in connector.extract("crash_rate", WINDOW):
            emitted.append(batch)
    text = str(excinfo.value)
    assert "HTTP 500" in text
    assert "crashRateMetricSet:query" in text  # endpoint
    assert "Internal Server Error" in text  # body snippet
    assert emitted == []


@pytest.mark.parametrize("body", ["<html>bad gateway</html>", "[1, 2, 3]"])
def test_malformed_success_payload_raises_parse_error(body: str) -> None:
    transport = _FakeTransport(lambda url, request: (200, body))
    connector = _connector(transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in connector.extract("crash_rate", WINDOW):
            emitted.append(batch)
    assert "google play console" in str(excinfo.value)
    assert emitted == []


def test_transport_failure_raises_connection_error() -> None:
    def handle(url: str, request: dict[str, Any]) -> tuple[int, str]:
        del url, request
        raise OSError("connection refused")

    connector = _connector(_FakeTransport(handle))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="connection refused"):
        for batch in connector.extract("crash_rate", WINDOW):
            emitted.append(batch)
    assert emitted == []


# --- contract acceptance (4.1-4.3) --------------------------------------------


def test_populated_window_passes_contract() -> None:
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"crash_rate": 2, "anr_rate": 1}


def test_empty_window_yields_valid_zero_row_stream() -> None:
    transport = _FakeTransport(_ok({"crashRateMetricSet": [], "anrRateMetricSet": []}))
    connector = _connector(transport)
    reader = as_batch_reader(CRASH_RATE_SPEC, connector.extract("crash_rate", WINDOW))
    try:
        assert reader.schema.equals(CRASH_RATE_SPEC.schema, check_metadata=False)
        assert reader.read_all().num_rows == 0
    finally:
        reader.close()


def test_idempotent_rerun_emits_identical_batches() -> None:
    connector = _connector()
    first = [batch.to_pylist() for batch in connector.extract("crash_rate", WINDOW)]
    second = [batch.to_pylist() for batch in connector.extract("crash_rate", WINDOW)]
    assert first == second


# --- schema drift (4.4) --------------------------------------------------------


def test_undeclared_dimension_leaves_stream_unchanged() -> None:
    row = _row(datetime(2026, 3, 1, 10, tzinfo=UTC), _CRASH_METRICS)
    row["dimensions"].append({"dimension": "deviceSocMake", "stringValue": "qcom"})
    row["dimensions"][0]["valueLabel"] = "Android 15"  # undeclared response field
    row["aggregationPeriod"] = "HOURLY"  # undeclared row field
    transport = _FakeTransport(_ok({"crashRateMetricSet": [row]}))
    batches = list(_connector(transport).extract("crash_rate", WINDOW))
    assert len(batches) == 1
    batch = batches[0]
    assert batch.schema.equals(CRASH_RATE_SPEC.schema, check_metadata=False)
    projected = batch.to_pylist()[0]
    assert set(projected) == set(CRASH_RATE_SPEC.schema.names)
    assert "deviceSocMake" not in projected


def test_declared_metric_missing_from_every_row_raises_with_zero_batches() -> None:
    partial = {name: value for name, value in _CRASH_METRICS.items() if name != "crashRate"}
    rows = [
        _row(datetime(2026, 3, 1, 10, tzinfo=UTC), partial),
        _row(datetime(2026, 3, 1, 11, tzinfo=UTC), partial),
    ]
    transport = _FakeTransport(_ok({"crashRateMetricSet": rows}))
    connector = _connector(transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in connector.extract("crash_rate", WINDOW):
            emitted.append(batch)
    assert "crash_rate" in str(excinfo.value)
    assert "crashRate" in str(excinfo.value)
    assert emitted == []


def test_sparse_declared_field_emits_null() -> None:
    full = _row(datetime(2026, 3, 1, 10, tzinfo=UTC), _CRASH_METRICS)
    sparse = _row(datetime(2026, 3, 1, 11, tzinfo=UTC), _CRASH_METRICS)
    sparse["dimensions"] = [
        entry for entry in sparse["dimensions"] if entry["dimension"] != "versionCode"
    ]
    transport = _FakeTransport(_ok({"crashRateMetricSet": [full, sparse]}))
    by_bucket = {row["bucket_start"]: row for row in _rows(_connector(transport), "crash_rate")}
    assert by_bucket[datetime(2026, 3, 1, 10, tzinfo=UTC)]["versionCode"] == 91_200_001
    assert by_bucket[datetime(2026, 3, 1, 11, tzinfo=UTC)]["versionCode"] is None
