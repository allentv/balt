"""Unit tests for the Google Analytics connector: AGENTS.md's five mandated cases.

All HTTP is faked through the ``transport=`` seam: sanitized inline JSON
bodies in the GA4 ``runReport`` shape, no network, no real credentials. The
fake either replays a queued response, answers with a populated per-stream
report, or returns an empty report — see ``_FakeTransport``.
"""

import json
from collections.abc import Iterable, Mapping
from datetime import UTC, date, datetime
from typing import Any
from urllib.error import URLError

import pyarrow as pa
import pytest

from balt.connectors.google_analytics import (
    ACTIVE_USERS_SPEC,
    EVENTS_SPEC,
    SESSIONS_SPEC,
    GoogleAnalyticsConnector,
    GoogleAnalyticsSettings,
    TransportResponse,
)
from balt.contracts import ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

PROPERTY_ID = "123456"
ACCESS_TOKEN = "sanitized-access-token"
ENDPOINT = f"https://analyticsdata.googleapis.com/v1beta/properties/{PROPERTY_ID}:runReport"
EMPTY_REPORT = json.dumps({"rowCount": 0})

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 5, tzinfo=UTC),
)


def _report(row_count: int, rows: list[dict[str, Any]]) -> TransportResponse:
    return TransportResponse(status=200, body=json.dumps({"rowCount": row_count, "rows": rows}))


def _events_row(day: str, name: str, count: int) -> dict[str, Any]:
    return {
        "dimensionValues": [{"value": day}, {"value": name}],
        "metricValues": [{"value": str(count)}],
    }


def _sessions_row(day: str, sessions: int, views: int) -> dict[str, Any]:
    return {
        "dimensionValues": [{"value": day}],
        "metricValues": [{"value": str(sessions)}, {"value": str(views)}],
    }


def _active_users_row(day: str, active: int, new: int) -> dict[str, Any]:
    return {
        "dimensionValues": [{"value": day}],
        "metricValues": [{"value": str(active)}, {"value": str(new)}],
    }


EVENTS_ROWS: list[dict[str, Any]] = [
    _events_row("20260104", "purchase", 3),
    _events_row("20260101", "scroll", 7),
    _events_row("20260102", "page_view", 40),
    _events_row("20260101", "page_view", 120),
]


def _stream_report(body: bytes) -> str:
    """A populated runReport body (2026-01-01..02) for whichever stream was requested."""
    request = json.loads(body)
    dimensions = [dimension["name"] for dimension in request["dimensions"]]
    metrics = [metric["name"] for metric in request["metrics"]]
    if "eventName" in dimensions:
        rows: list[dict[str, Any]] = [
            _events_row("20260102", "page_view", 40),
            _events_row("20260101", "page_view", 120),
            _events_row("20260101", "scroll", 7),
        ]
    elif "screenPageViews" in metrics:
        rows = [
            _sessions_row("20260102", 25, 380),
            _sessions_row("20260101", 30, 450),
        ]
    else:
        rows = [
            _active_users_row("20260102", 9, 2),
            _active_users_row("20260101", 12, 4),
        ]
    return json.dumps({"rowCount": len(rows), "rows": rows})


class _FakeTransport:
    """Records every request; replays a queued response, a per-stream report, or an empty one."""

    def __init__(
        self,
        responses: list[TransportResponse] | None = None,
        *,
        per_stream: bool = False,
        error: Exception | None = None,
    ) -> None:
        self.requests: list[dict[str, Any]] = []
        self._responses = list(responses) if responses is not None else None
        self._per_stream = per_stream
        self._error = error

    def __call__(self, url: str, headers: Mapping[str, str], body: bytes) -> TransportResponse:
        self.requests.append({"url": url, "headers": dict(headers), "body": body})
        if self._error is not None:
            raise self._error
        if self._responses is not None:
            if self._responses:
                return self._responses.pop(0)
            raise AssertionError(f"unexpected transport call to {url}")
        if self._per_stream:
            return TransportResponse(status=200, body=_stream_report(body))
        return TransportResponse(status=200, body=EMPTY_REPORT)


def _connector(
    responses: list[TransportResponse] | None = None,
    *,
    per_stream: bool = False,
    error: Exception | None = None,
    **kwargs: Any,
) -> tuple[GoogleAnalyticsConnector, _FakeTransport]:
    transport = _FakeTransport(responses, per_stream=per_stream, error=error)
    kwargs.setdefault("access_token", ACCESS_TOKEN)
    kwargs.setdefault("property_id", PROPERTY_ID)
    return GoogleAnalyticsConnector(transport=transport, **kwargs), transport


def _rows_of(batches: Iterable[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for variable in ("BALT_GOOGLE_ANALYTICS_ACCESS_TOKEN", "BALT_GOOGLE_ANALYTICS_PROPERTY_ID"):
        monkeypatch.delenv(variable, raising=False)


# --- configuration and streams (1.1, 1.2) -----------------------------------


def test_settings_construct_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_GOOGLE_ANALYTICS_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_GOOGLE_ANALYTICS_PROPERTY_ID", "654321")
    settings = GoogleAnalyticsSettings()  # no connector arguments involved
    assert settings.access_token == "env-token"
    assert settings.property_id == "654321"


def test_settings_descriptions_name_environment_variables() -> None:
    for field_name, variable in (
        ("access_token", "BALT_GOOGLE_ANALYTICS_ACCESS_TOKEN"),
        ("property_id", "BALT_GOOGLE_ANALYTICS_PROPERTY_ID"),
    ):
        description = GoogleAnalyticsSettings.model_fields[field_name].description
        assert description is not None, field_name
        assert variable in description


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_GOOGLE_ANALYTICS_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_GOOGLE_ANALYTICS_PROPERTY_ID", "654321")
    transport = _FakeTransport()
    GoogleAnalyticsConnector(transport=transport).extract("events", WINDOW)
    request = transport.requests[0]
    assert request["headers"]["Authorization"] == "Bearer env-token"
    assert request["url"].endswith("/properties/654321:runReport")


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_GOOGLE_ANALYTICS_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_GOOGLE_ANALYTICS_PROPERTY_ID", "654321")
    transport = _FakeTransport()
    GoogleAnalyticsConnector(
        access_token="ctor-token",
        property_id="999999",
        transport=transport,
    ).extract("events", WINDOW)
    request = transport.requests[0]
    assert request["headers"]["Authorization"] == "Bearer ctor-token"
    assert request["url"].endswith("/properties/999999:runReport")


def test_missing_access_token_names_environment_variable() -> None:
    connector = GoogleAnalyticsConnector(property_id=PROPERTY_ID, transport=_FakeTransport())
    with pytest.raises(ValueError, match="BALT_GOOGLE_ANALYTICS_ACCESS_TOKEN"):
        connector.extract("events", WINDOW)


def test_missing_property_id_names_environment_variable() -> None:
    connector = GoogleAnalyticsConnector(access_token=ACCESS_TOKEN, transport=_FakeTransport())
    with pytest.raises(ValueError, match="BALT_GOOGLE_ANALYTICS_PROPERTY_ID"):
        connector.extract("events", WINDOW)


def test_streams_declare_the_three_declared_specs() -> None:
    connector, _ = _connector()
    assert connector.streams() == (EVENTS_SPEC, SESSIONS_SPEC, ACTIVE_USERS_SPEC)


def test_unknown_stream_lists_declared_names() -> None:
    connector, _ = _connector()
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        connector.extract("nope", WINDOW)
    message = str(excinfo.value)
    assert "'events'" in message
    assert "'sessions'" in message
    assert "'active_users'" in message


def test_streamspec_rejects_non_date32_event_date() -> None:
    # The contract rejects the only non-date32 event_date that would otherwise
    # slip through: a naive timestamp partition column (no UTC tz).
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(
            name="events",
            schema=pa.schema([pa.field("event_date", pa.timestamp("us"))]),
            partition_by=("event_date",),
        )


# --- transport seam + request construction (2.1) ----------------------------


@pytest.mark.parametrize(
    ("stream", "dimensions", "metrics"),
    [
        ("events", ["date", "eventName"], ["eventCount"]),
        ("sessions", ["date"], ["sessions", "screenPageViews"]),
        ("active_users", ["date"], ["activeUsers", "newUsers"]),
    ],
)
def test_request_url_headers_and_body_per_stream(
    stream: str, dimensions: list[str], metrics: list[str]
) -> None:
    connector, transport = _connector()
    list(connector.extract(stream, WINDOW))
    (request,) = transport.requests
    assert request["url"] == ENDPOINT
    headers = request["headers"]
    assert headers["Authorization"] == f"Bearer {ACCESS_TOKEN}"
    assert headers["Content-Type"] == "application/json"
    assert json.loads(request["body"]) == {
        "dateRanges": [{"startDate": "2026-01-01", "endDate": "2026-01-05"}],
        "dimensions": [{"name": name} for name in dimensions],
        "metrics": [{"name": name} for name in metrics],
        "limit": 250_000,
        "offset": 0,
    }


# --- window semantics + projection (2.2) ------------------------------------


def test_date_range_comes_from_the_window_only() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, 10, tzinfo=UTC),
        end=datetime(2026, 1, 3, 12, tzinfo=UTC),
    )
    connector, transport = _connector()
    list(connector.extract("events", window))
    body = json.loads(transport.requests[0]["body"])
    assert body["dateRanges"] == [{"startDate": "2026-01-01", "endDate": "2026-01-03"}]


def test_half_open_filtering_at_both_boundary_days() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC), end=datetime(2026, 1, 3, tzinfo=UTC)
    )
    rows = [
        _events_row("20251231", "page_view", 5),
        _events_row("20260101", "page_view", 10),
        _events_row("20260102", "page_view", 20),
        _events_row("20260103", "page_view", 30),
    ]
    connector, transport = _connector([_report(4, rows)])
    emitted = _rows_of(connector.extract("events", window))
    # only 2026-01-01 and 2026-01-02 lie in the half-open [start, end)
    assert [row["event_date"].isoformat() for row in emitted] == ["2026-01-01", "2026-01-02"]
    # ...while the query still over-fetches both boundary days inclusively
    body = json.loads(transport.requests[0]["body"])
    assert body["dateRanges"] == [{"startDate": "2026-01-01", "endDate": "2026-01-03"}]


def test_historical_window_independent_of_now() -> None:
    window = ExtractWindow(
        start=datetime(2024, 3, 1, tzinfo=UTC), end=datetime(2024, 3, 3, tzinfo=UTC)
    )
    rows = [
        _events_row("20240303", "page_view", 1),
        _events_row("20240301", "page_view", 2),
        _events_row("20240302", "page_view", 3),
    ]
    connector, _ = _connector([_report(3, rows)])
    emitted = _rows_of(connector.extract("events", window))
    assert [row["event_date"].isoformat() for row in emitted] == ["2024-03-01", "2024-03-02"]


def test_schema_drift_extra_fields_leave_stream_unchanged() -> None:
    row = _events_row("20260101", "page_view", 10)
    row["dimensionValues"] = [*row["dimensionValues"], {"value": "extra-dimension"}]
    row["metricValues"] = [*row["metricValues"], {"value": "99"}]
    body = json.dumps(
        {
            "kind": "analyticsData#runReport",
            "rowCount": 1,
            "metadata": {"dataSource": "GA4"},
            "rows": [row],
            "totals": [{"metricValues": [{"value": "10"}]}],
        }
    )
    connector, _ = _connector([TransportResponse(status=200, body=body)])
    batches = list(connector.extract("events", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(EVENTS_SPEC.schema, check_metadata=False)
    assert batches[0].to_pylist() == [
        {"event_date": date(2026, 1, 1), "event_name": "page_view", "event_count": 10}
    ]


def test_missing_dimension_value_raises_with_zero_batches() -> None:
    row = _events_row("20260101", "page_view", 10)
    row["dimensionValues"] = row["dimensionValues"][:1]  # eventName dropped
    connector, _ = _connector([_report(1, [row])])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=r"stream 'events': declared field 'event_name'"):
        emitted.extend(connector.extract("events", WINDOW))
    assert emitted == []


def test_missing_metric_value_raises_with_zero_batches() -> None:
    row = _events_row("20260101", "page_view", 10)
    dropped: list[dict[str, Any]] = []
    row["metricValues"] = dropped  # eventCount dropped
    connector, _ = _connector([_report(1, [row])])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=r"stream 'events': declared field 'event_count'"):
        emitted.extend(connector.extract("events", WINDOW))
    assert emitted == []


def test_string_metrics_convert_to_int64() -> None:
    connector, _ = _connector([_report(1, [_events_row("20260101", "page_view", 120)])])
    batches = list(connector.extract("events", WINDOW))
    record = batches[0].to_pylist()[0]
    assert record["event_count"] == 120
    assert isinstance(record["event_count"], int)


# --- pagination (2.3) --------------------------------------------------------


def test_pagination_advances_offset_until_row_count() -> None:
    page_one = [
        _sessions_row("20260101", 30, 450),
        _sessions_row("20260102", 25, 380),
    ]
    page_two = [_sessions_row("20260103", 20, 300)]
    connector, transport = _connector([_report(3, page_one), _report(3, page_two)])
    emitted = _rows_of(connector.extract("sessions", WINDOW))
    assert [row["event_date"].isoformat() for row in emitted] == [
        "2026-01-01",
        "2026-01-02",
        "2026-01-03",
    ]
    bodies = [json.loads(request["body"]) for request in transport.requests]
    assert len(bodies) == 2
    assert bodies[0]["offset"] == 0
    assert bodies[1]["offset"] == 2
    # the request body stays identical except for the advancing offset
    first, second = bodies
    first.pop("offset")
    second.pop("offset")
    assert second == first


def test_empty_report_yields_zero_batches() -> None:
    connector, transport = _connector()
    assert list(connector.extract("events", WINDOW)) == []
    assert len(transport.requests) == 1


def test_stops_when_a_page_returns_no_rows() -> None:
    # rowCount claims more rows but the page came back empty: stop, don't loop.
    connector, transport = _connector([_report(5, [])])
    assert list(connector.extract("events", WINDOW)) == []
    assert len(transport.requests) == 1


# --- ordering + batch emission (2.4) ----------------------------------------


def test_deterministic_order_under_shuffled_input() -> None:
    connector, _ = _connector([_report(len(EVENTS_ROWS), EVENTS_ROWS)])
    emitted = _rows_of(connector.extract("events", WINDOW))
    assert [(row["event_date"].isoformat(), row["event_name"]) for row in emitted] == [
        ("2026-01-01", "page_view"),
        ("2026-01-01", "scroll"),
        ("2026-01-02", "page_view"),
        ("2026-01-04", "purchase"),
    ]


def test_sessions_sorted_by_event_date() -> None:
    connector, _ = _connector(per_stream=True)
    emitted = _rows_of(connector.extract("sessions", WINDOW))
    assert [row["event_date"].isoformat() for row in emitted] == ["2026-01-01", "2026-01-02"]


def test_batches_slice_at_ten_thousand_rows_with_spec_schema() -> None:
    rows = [
        _events_row("20260101", f"event_{10_000 - index:05d}", index) for index in range(10_001)
    ]
    connector, _ = _connector([_report(len(rows), rows)])
    batches = list(connector.extract("events", WINDOW))
    assert [batch.num_rows for batch in batches] == [10_000, 1]
    for batch in batches:
        assert batch.schema.equals(EVENTS_SPEC.schema, check_metadata=False)
    names = [record["event_name"] for record in _rows_of(batches)]
    assert names == sorted(names)


# --- failure translation (3.1) ----------------------------------------------


def test_401_raises_permission_error_with_google_message() -> None:
    response = TransportResponse(
        status=401,
        body=json.dumps(
            {
                "error": {
                    "code": 401,
                    "message": "Request had invalid authentication credentials. The token has expired.",
                }
            }
        ),
    )
    connector, _ = _connector([response])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError, match=r"HTTP 401.*token has expired"):
        emitted.extend(connector.extract("events", WINDOW))
    assert emitted == []


def test_403_raises_permission_error_with_google_message() -> None:
    response = TransportResponse(
        status=403,
        body=json.dumps(
            {
                "error": {
                    "code": 403,
                    "message": (
                        "Permission denied on property 123456. "
                        "Ensure the token has the analytics.readonly scope."
                    ),
                }
            }
        ),
    )
    connector, _ = _connector([response])
    with pytest.raises(PermissionError, match=r"HTTP 403.*Permission denied on property"):
        connector.extract("events", WINDOW)


def test_400_invalid_property_raises_value_error() -> None:
    response = TransportResponse(
        status=400,
        body=json.dumps(
            {"error": {"code": 400, "message": "Invalid property ID: 123456."}}
        ),
    )
    connector, _ = _connector([response])
    with pytest.raises(ValueError, match=r"invalid runReport request.*HTTP 400.*Invalid property"):
        connector.extract("events", WINDOW)


def test_server_error_raises_runtime_error() -> None:
    response = TransportResponse(
        status=500,
        body=json.dumps({"error": {"code": 500, "message": "Backend error could not be fulfilled."}}),
    )
    connector, _ = _connector([response])
    with pytest.raises(RuntimeError, match=r"HTTP 500.*Backend error"):
        connector.extract("events", WINDOW)


def test_transport_failure_raises_connection_error() -> None:
    connector, _ = _connector(error=URLError("connection refused"))
    with pytest.raises(ConnectionError, match=r"runReport .*could not be reached"):
        connector.extract("events", WINDOW)


def test_malformed_json_raises_value_error() -> None:
    connector, _ = _connector([TransportResponse(status=200, body="<html>gateway error</html>")])
    with pytest.raises(ValueError, match="not valid JSON"):
        connector.extract("events", WINDOW)


def test_non_runreport_json_raises_value_error() -> None:
    connector, _ = _connector([TransportResponse(status=200, body=json.dumps({"error": "bad request"}))])
    with pytest.raises(ValueError, match=r"not the expected runReport JSON.*bad request"):
        connector.extract("events", WINDOW)


def test_non_object_payload_raises_value_error() -> None:
    connector, _ = _connector([TransportResponse(status=200, body='"just a string"')])
    with pytest.raises(ValueError, match="not the expected runReport JSON"):
        connector.extract("events", WINDOW)


def test_rows_not_a_list_raises_value_error() -> None:
    body = json.dumps({"rowCount": 1, "rows": "not-a-list"})
    connector, _ = _connector([TransportResponse(status=200, body=body)])
    with pytest.raises(ValueError, match=r"'rows' must be a list"):
        connector.extract("events", WINDOW)


# --- contract acceptance (4.1-4.4) ------------------------------------------


def test_populated_window_passes_contract() -> None:
    connector, _ = _connector(per_stream=True)
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"events": 3, "sessions": 2, "active_users": 2}


def test_empty_window_passes_contract() -> None:
    connector, _ = _connector()  # every call answers an empty report
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"events": 0, "sessions": 0, "active_users": 0}


def test_idempotent_rerun_emits_identical_batches() -> None:
    connector, _ = _connector(per_stream=True)

    def run() -> dict[str, list[list[dict[str, Any]]]]:
        return {
            spec.name: [batch.to_pylist() for batch in connector.extract(spec.name, WINDOW)]
            for spec in connector.streams()
        }

    first, second = run(), run()
    assert first == second
    assert first["events"]  # populated on both runs
