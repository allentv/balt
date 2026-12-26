"""Unit tests for the HiBob connector: checklist cases + drift scenarios.

All HTTP is faked through the ``transport=`` seam: sanitized inline JSON
payloads, no network, no real credentials.
"""

import base64
import io
import json
from datetime import date, datetime, timezone
from email.message import Message
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit

import pyarrow as pa
import pytest

from balt.connectors.hibob import TIME_OFF_CHANGES_SPEC, HiBobConnector, HiBobSettings
from balt.contracts import ExtractWindow, StreamSpec, to_table
from balt.testing import assert_connector_contract

UTC = timezone.utc

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)

ENV_VARIABLES = (
    "BALT_HIBOB_SERVICE_USER_ID",
    "BALT_HIBOB_SERVICE_TOKEN",
    "BALT_HIBOB_BASE_URL",
)

_CHANGES_PATH = "/timeoff/requests/changes"


def _basic(user: str, token: str) -> str:
    return "Basic " + base64.b64encode(f"{user}:{token}".encode()).decode("ascii")


def _change(created_on: str, **overrides: Any) -> dict[str, Any]:
    """One sanitized HiBob change payload (as documented on apidocs.hibob.com)."""
    record: dict[str, Any] = {
        "changeType": "Created",
        "requestId": 42017707,
        "originalRequestId": None,
        "previousRequestId": None,
        "changeReason": "",
        "employeeId": "2834366722494955760",
        "employeeDisplayName": "Niall Finley",
        "employeeEmail": "niall.finley_572290@samplebob.com",
        "policyTypeDisplayName": "Holiday",
        "type": "specificHoursDayDurations",
        "durationUnit": "hours",
        "totalDuration": 0.333,
        "totalCost": 0.333,
        "startDate": "2026-01-05",
        "endDate": "2026-01-07",
        "timeZone": "America/New_York",
        "visibility": "Public",
        "createdOn": created_on,
        # Undeclared by the stream schema: must never reach the output.
        "durations": [
            {
                "date": "2026-01-05",
                "dayDuration": {
                    "localStartTime": "09:00:00",
                    "localEndTime": "10:00:00",
                    "dayDurationType": "specificHoursDayDuration",
                },
            }
        ],
    }
    record.update(overrides)
    return record


ROWS: list[dict[str, Any]] = [
    _change("2026-01-01T11:59:59.999999", requestId=1003, changeType="Deleted"),
    _change("2026-01-01T10:15:00", requestId=1004, changeType="Deleted"),
    _change("2026-01-01T10:00:00", requestId=1002, changeType="Created"),
    _change("2026-01-01T10:15:00", requestId=1004, changeType="Created"),
    _change("2026-01-01T10:00:00", requestId=1001, changeType="Created"),
]

# Ascending created_on, then request_id, then change_type.
EXPECTED_ORDER = [1001, 1002, 1004, 1004, 1003]


def _payload(changes: list[dict[str, Any]]) -> bytes:
    return json.dumps({"changes": changes}).encode()


class _FakeTransport:
    """Records every request and replays canned responses in order."""

    def __init__(self, pages: list[bytes | Exception] | None = None) -> None:
        self.requests: list[dict[str, Any]] = []
        self._pages = list(pages) if pages is not None else []

    def __call__(
        self, method: str, url: str, headers: dict[str, str] | Any, body: bytes | None
    ) -> bytes:
        self.requests.append(
            {"method": method, "url": url, "headers": dict(headers), "body": body}
        )
        if not self._pages:
            raise AssertionError(f"unexpected request: {url}")
        page = self._pages.pop(0)
        if isinstance(page, Exception):
            raise page
        return page


def _connector(transport: _FakeTransport, **overrides: Any) -> HiBobConnector:
    credentials: dict[str, Any] = {
        "service_user_id": "svc-user",
        "service_token": "svc-token",
    }
    credentials.update(overrides)
    return HiBobConnector(**credentials, transport=transport)


def _extract_rows(payload: bytes, window: ExtractWindow = WINDOW) -> list[dict[str, Any]]:
    transport = _FakeTransport([payload])
    connector = _connector(transport)
    return [
        row
        for batch in connector.extract("time_off_changes", window)
        for row in batch.to_pylist()
    ]


@pytest.fixture(autouse=True)
def _no_hibob_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for variable in ENV_VARIABLES:
        monkeypatch.delenv(variable, raising=False)


# --- scaffold + streams (1.1, 1.3) ------------------------------------------


def test_stream_spec_rejects_non_utc_timestamp_fields() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(
            name="bad_stream",
            schema=pa.schema([pa.field("event_ts", pa.timestamp("us", tz="America/New_York"))]),
        )


def test_streams_declares_time_off_changes() -> None:
    connector = HiBobConnector()
    specs = connector.streams()
    assert [spec.name for spec in specs] == ["time_off_changes"]
    assert specs[0] is TIME_OFF_CHANGES_SPEC


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match=r"unknown stream 'payments'.*time_off_changes"):
        HiBobConnector().extract("payments", WINDOW)


# --- configuration (1.2) ----------------------------------------------------


def test_env_credentials_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_HIBOB_SERVICE_USER_ID", "env-user")
    monkeypatch.setenv("BALT_HIBOB_SERVICE_TOKEN", "env-token")
    monkeypatch.setenv("BALT_HIBOB_BASE_URL", "https://env.hibob.test/v1")
    transport = _FakeTransport([_payload([])])
    connector = HiBobConnector(transport=transport)
    list(connector.extract("time_off_changes", WINDOW))
    request = transport.requests[0]
    assert request["url"].startswith("https://env.hibob.test/v1" + _CHANGES_PATH)
    assert request["headers"]["Authorization"] == _basic("env-user", "env-token")


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_HIBOB_SERVICE_USER_ID", "env-user")
    monkeypatch.setenv("BALT_HIBOB_SERVICE_TOKEN", "env-token")
    monkeypatch.setenv("BALT_HIBOB_BASE_URL", "https://env.hibob.test/v1")
    transport = _FakeTransport([_payload([])])
    connector = HiBobConnector(
        service_user_id="ctor-user",
        service_token="ctor-token",
        base_url="https://ctor.hibob.test/v1",
        transport=transport,
    )
    list(connector.extract("time_off_changes", WINDOW))
    request = transport.requests[0]
    assert request["url"].startswith("https://ctor.hibob.test/v1" + _CHANGES_PATH)
    assert request["headers"]["Authorization"] == _basic("ctor-user", "ctor-token")


def test_missing_credentials_name_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_HIBOB_SERVICE_USER_ID"):
        HiBobConnector().extract("time_off_changes", WINDOW)


def test_missing_service_token_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_HIBOB_SERVICE_TOKEN"):
        HiBobConnector(service_user_id="only-a-user").extract("time_off_changes", WINDOW)


def test_base_url_defaults_to_production_endpoint() -> None:
    transport = _FakeTransport([_payload([])])
    list(_connector(transport).extract("time_off_changes", WINDOW))
    url = transport.requests[0]["url"]
    assert url.split("?")[0] == "https://api.hibob.com/v1" + _CHANGES_PATH


# --- settings class (1.2) ---------------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_HIBOB_SERVICE_USER_ID", "env-user")
    monkeypatch.setenv("BALT_HIBOB_SERVICE_TOKEN", "env-token")
    monkeypatch.setenv("BALT_HIBOB_BASE_URL", "https://tenant.hibob.test/v1")
    settings = HiBobSettings()
    assert settings.service_user_id == "env-user"
    assert settings.service_token == "env-token"
    assert settings.base_url == "https://tenant.hibob.test/v1"


def test_settings_base_url_defaults_when_variable_unset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BALT_HIBOB_SERVICE_USER_ID", "env-user")
    monkeypatch.setenv("BALT_HIBOB_SERVICE_TOKEN", "env-token")
    settings = HiBobSettings()
    assert settings.base_url == "https://api.hibob.com/v1"


def test_settings_descriptions_name_environment_variables() -> None:
    for field_name, env_var in (
        ("service_user_id", "BALT_HIBOB_SERVICE_USER_ID"),
        ("service_token", "BALT_HIBOB_SERVICE_TOKEN"),
        ("base_url", "BALT_HIBOB_BASE_URL"),
    ):
        description = HiBobSettings.model_fields[field_name].description
        assert description is not None, field_name
        assert env_var in description


# --- transport seam + auth (2.1) --------------------------------------------


def test_request_url_auth_and_window_params_reach_transport() -> None:
    transport = _FakeTransport([_payload([])])
    list(_connector(transport).extract("time_off_changes", WINDOW))
    request = transport.requests[0]
    assert request["method"] == "GET"
    assert request["body"] is None
    assert request["url"].split("?")[0] == "https://api.hibob.com/v1" + _CHANGES_PATH
    params = parse_qs(urlsplit(request["url"]).query)
    assert params["since"] == ["2026-01-01T10:00:00+00:00"]
    assert params["to"] == ["2026-01-01T12:00:00+00:00"]
    assert params["includePending"] == ["true"]
    assert request["headers"]["Authorization"] == _basic("svc-user", "svc-token")


# --- window semantics (2.2, 2.3) --------------------------------------------


def test_half_open_window_keeps_start_drops_end() -> None:
    boundary = [
        _change("2026-01-01T09:59:59.999999", requestId=1),
        _change("2026-01-01T10:00:00", requestId=2),
        _change("2026-01-01T11:59:59.999999", requestId=3),
        _change("2026-01-01T12:00:00", requestId=4),
    ]
    rows = _extract_rows(_payload(boundary))
    assert [row["request_id"] for row in rows] == [2, 3]


def test_historical_window_returns_exactly_its_changes() -> None:
    # The window is months in the past; results must depend on it alone.
    payload = _payload(
        [
            _change("2025-12-31T23:59:59", requestId=2001),
            _change("2026-01-01T08:00:00", requestId=2002),
            _change("2026-01-01T10:30:00", requestId=2003),
            _change("2026-01-01T13:00:00", requestId=2004),
        ]
    )
    rows = _extract_rows(payload)
    assert [row["request_id"] for row in rows] == [2003]


def test_window_wider_than_six_months_raises_before_any_request() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 31, tzinfo=UTC),
        end=datetime(2026, 8, 1, tzinfo=UTC),
    )
    transport = _FakeTransport([_payload([])])
    connector = _connector(transport)
    with pytest.raises(ValueError, match="6-month"):
        connector.extract("time_off_changes", window)
    assert transport.requests == []


def test_exactly_six_month_window_is_accepted() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 31, tzinfo=UTC),
        end=datetime(2026, 7, 31, tzinfo=UTC),
    )
    transport = _FakeTransport([_payload([])])
    list(_connector(transport).extract("time_off_changes", window))
    assert len(transport.requests) == 1


def test_naive_created_on_parses_to_exact_utc_timestamp() -> None:
    window = ExtractWindow(
        start=datetime(2025, 8, 17, 18, tzinfo=UTC),
        end=datetime(2025, 8, 17, 19, tzinfo=UTC),
    )
    rows = _extract_rows(_payload([_change("2025-08-17T18:29:10.408597")]), window)
    assert [row["created_on"] for row in rows] == [
        datetime(2025, 8, 17, 18, 29, 10, 408597, tzinfo=UTC)
    ]
    assert [row["event_date"] for row in rows] == [date(2025, 8, 17)]


def test_offset_bearing_created_on_honors_the_offset() -> None:
    window = ExtractWindow(
        start=datetime(2025, 8, 17, 18, tzinfo=UTC),
        end=datetime(2025, 8, 17, 19, tzinfo=UTC),
    )
    rows = _extract_rows(_payload([_change("2025-08-17T14:29:10.408597-04:00")]), window)
    assert [row["created_on"] for row in rows] == [
        datetime(2025, 8, 17, 18, 29, 10, 408597, tzinfo=UTC)
    ]


# --- projection + ordering (2.4) --------------------------------------------


def test_declared_field_missing_from_every_change_raises_with_zero_batches() -> None:
    first = _change("2026-01-01T10:00:00")
    second = _change("2026-01-01T11:00:00")
    del first["timeZone"], second["timeZone"]
    transport = _FakeTransport([_payload([first, second])])
    connector = _connector(transport)
    batches: list[pa.RecordBatch] = []
    with pytest.raises(
        ValueError, match=r"stream 'time_off_changes': declared field 'time_zone'"
    ):
        for batch in connector.extract("time_off_changes", WINDOW):
            batches.append(batch)
    assert batches == []


def test_sparse_declared_field_emits_null() -> None:
    sparse = _change("2026-01-01T10:00:00")
    del sparse["changeReason"]  # absent from this change only: record-level sparsity
    full = _change("2026-01-01T11:00:00", changeReason="policy updated")
    rows = _extract_rows(_payload([sparse, full]))
    assert [row["change_reason"] for row in rows] == [None, "policy updated"]


def test_extra_response_fields_never_reach_the_stream() -> None:
    record = _change("2026-01-01T10:30:00", customTier="gold")
    rows = _extract_rows(_payload([record]))
    assert len(rows) == 1
    assert set(rows[0]) == set(TIME_OFF_CHANGES_SPEC.schema.names)
    assert "durations" not in rows[0]
    assert "customTier" not in rows[0]


def test_shuffled_response_order_emits_identical_batches() -> None:
    forward = [row["request_id"] for row in _extract_rows(_payload(ROWS))]
    shuffled = [row["request_id"] for row in _extract_rows(_payload(list(reversed(ROWS))))]
    assert forward == shuffled == EXPECTED_ORDER


# --- failure translation (3.1) ----------------------------------------------


def test_http_400_raises_runtime_error_with_status_endpoint_and_range() -> None:
    error = HTTPError(
        "https://api.hibob.com/v1/timeoff/requests/changes",
        400,
        "Bad Request",
        Message(),
        io.BytesIO(json.dumps({"error": "since/to range rejected"}).encode()),
    )
    transport = _FakeTransport([error])
    connector = _connector(transport)
    with pytest.raises(
        RuntimeError, match=r"failed with HTTP 400.*since/to range rejected"
    ) as exc_info:
        connector.extract("time_off_changes", WINDOW)
    message = str(exc_info.value)
    assert _CHANGES_PATH in message  # endpoint
    assert "since=" in message  # the rejected range


def test_http_401_raises_permission_error_with_status_and_context() -> None:
    error = HTTPError(
        "https://api.hibob.com/v1/timeoff/requests/changes",
        401,
        "Unauthorized",
        Message(),
        io.BytesIO(json.dumps({"error": "invalid service user token"}).encode()),
    )
    transport = _FakeTransport([error])
    connector = _connector(transport)
    batches: list[pa.RecordBatch] = []
    with pytest.raises(
        PermissionError, match=r"failed with HTTP 401.*invalid service user token"
    ):
        for batch in connector.extract("time_off_changes", WINDOW):
            batches.append(batch)
    assert batches == []


def test_http_429_raises_runtime_error_naming_rate_limit() -> None:
    error = HTTPError(
        "https://api.hibob.com/v1/timeoff/requests/changes",
        429,
        "Too Many Requests",
        Message(),
        io.BytesIO(json.dumps({"error": "rate limit exceeded"}).encode()),
    )
    transport = _FakeTransport([error])
    connector = _connector(transport)
    with pytest.raises(RuntimeError, match=r"failed with HTTP 429.*rate limit exceeded"):
        connector.extract("time_off_changes", WINDOW)


def test_connection_failure_raises_connection_error() -> None:
    transport = _FakeTransport([URLError("connection refused")])
    connector = _connector(transport)
    with pytest.raises(ConnectionError, match=r"could not be reached"):
        connector.extract("time_off_changes", WINDOW)


def test_malformed_payload_raises_without_partial_batch() -> None:
    transport = _FakeTransport([b"<html>gateway error</html>"])
    connector = _connector(transport)
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="not valid JSON"):
        for batch in connector.extract("time_off_changes", WINDOW):
            batches.append(batch)
    assert batches == []


def test_payload_without_changes_array_raises_value_error() -> None:
    transport = _FakeTransport([json.dumps({"items": []}).encode()])
    with pytest.raises(ValueError, match="no 'changes' array"):
        _connector(transport).extract("time_off_changes", WINDOW)
    transport = _FakeTransport([b'"just a string"'])
    with pytest.raises(ValueError, match="must be a JSON object"):
        _connector(transport).extract("time_off_changes", WINDOW)


# --- contract acceptance (4.1-4.5) ------------------------------------------


def test_populated_window_passes_contract() -> None:
    transport = _FakeTransport([_payload(ROWS)])
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"time_off_changes": len(ROWS)}


def test_empty_window_yields_valid_zero_row_stream() -> None:
    transport = _FakeTransport([_payload([])])
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"time_off_changes": 0}
    # The raw extract yields zero batches yet adapts to a spec-exact empty stream.
    raw_transport = _FakeTransport([_payload([])])
    empty = _connector(raw_transport).extract("time_off_changes", WINDOW)
    table = to_table(TIME_OFF_CHANGES_SPEC, empty)
    assert table.num_rows == 0
    assert table.schema.equals(TIME_OFF_CHANGES_SPEC.schema, check_metadata=False)


def test_idempotent_rerun_emits_identical_batches() -> None:
    def run() -> list[list[dict[str, Any]]]:
        transport = _FakeTransport([_payload(ROWS)])
        connector = _connector(transport)
        return [batch.to_pylist() for batch in connector.extract("time_off_changes", WINDOW)]

    first, second = run(), run()
    assert first == second
    assert [row["request_id"] for row in first[0]] == EXPECTED_ORDER


def test_error_responses_raise_actionable_errors_with_no_partial_batch() -> None:
    unauthorized = HTTPError(
        "https://api.hibob.com/v1/timeoff/requests/changes",
        401,
        "Unauthorized",
        Message(),
        io.BytesIO(json.dumps({"error": "invalid service user token"}).encode()),
    )
    transport = _FakeTransport([unauthorized])
    connector = _connector(transport)
    batches: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError, match=r"HTTP 401"):
        for batch in connector.extract("time_off_changes", WINDOW):
            batches.append(batch)
    assert batches == []

    malformed = _FakeTransport([b"not json at all"])
    connector = _connector(malformed)
    with pytest.raises(ValueError, match="not valid JSON"):
        list(connector.extract("time_off_changes", WINDOW))


def test_undeclared_field_added_to_payload_leaves_stream_unchanged() -> None:
    record = _change("2026-01-01T10:30:00", status="approved")
    transport = _FakeTransport([_payload([record])])
    connector = _connector(transport)
    batches = list(connector.extract("time_off_changes", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(TIME_OFF_CHANGES_SPEC.schema, check_metadata=False)
    assert "status" not in batches[0].schema.names
    assert "durations" not in batches[0].schema.names


def test_missing_declared_field_drift_raises_with_zero_batches() -> None:
    record = _change("2026-01-01T10:30:00")
    del record["startDate"]
    transport = _FakeTransport([_payload([record])])
    connector = _connector(transport)
    batches: list[pa.RecordBatch] = []
    with pytest.raises(
        ValueError, match=r"stream 'time_off_changes': declared field 'start_date'"
    ):
        for batch in connector.extract("time_off_changes", WINDOW):
            batches.append(batch)
    assert batches == []
