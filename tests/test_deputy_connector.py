"""Unit tests for the Deputy connector: AGENTS.md's five mandated cases.

HTTP is fully mocked: a fake transport replays sanitized inline QUERY payloads
for ``Employee``, ``Timesheet``, and ``Leave``. Covered: config resolution
(env/constructor/missing), QUERY body construction (widened ``Created``
search bounds, ``sort``, ``start``/``max``), offset pagination, the client-side
exact ``[start, end)`` filter on ``Created``, spec-driven projection and
deterministic ``(Created, Id)`` ordering, typed parsing, error translation
(401/403/429/malformed/URLError), the read-only QUERY posture, and the
contract acceptance cases via ``assert_connector_contract``.
"""

import json
import re
import urllib.error
from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.deputy import (
    EMPLOYEES_SPEC,
    LEAVE_SPEC,
    TIMESHEETS_SPEC,
    DeputyConnector,
    DeputySettings,
    TransportResponse,
)
from balt.contracts import ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

BASE_URL = "https://acme.au.deputy.com"
TOKEN = "sanitized-permanent-token"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
    partition_column="event_date",
)

# One second before the window, at the start, inside, exactly at the end, and
# one second past it — the half-open [start, end) boundary set.
BEFORE = "2025-12-31T23:59:59+00:00"
AT_START = "2026-01-01T10:00:00+00:00"
INSIDE = "2026-01-01T10:30:00+00:00"
AT_END = "2026-01-01T12:00:00+00:00"
AFTER = "2026-01-01T12:00:01+00:00"


def _employee(emp_id: int, created: str | None, **overrides: Any) -> dict[str, Any]:
    """One sanitized Deputy Employee payload; ``overrides`` replace declared defaults."""
    record: dict[str, Any] = {
        "Id": emp_id,
        "Company": 7,
        "FirstName": "Ada",
        "LastName": "Lovelace",
        "DisplayName": "Ada L.",
        "Active": True,
        "StartDate": "2024-03-01T00:00:00+11:00",
        "TerminationDate": None,
        "Role": 3,
        "User": 12,
        "Creator": 1,
        "Created": created,
        "Modified": "2026-01-01T00:05:00+00:00",
        "_DPMetaData": {"System": "Employee"},
    }
    record.update(overrides)
    return record


def _timesheet(ts_id: int, created: str, **overrides: Any) -> dict[str, Any]:
    """One sanitized Deputy Timesheet payload (``overrides`` replace defaults)."""
    record: dict[str, Any] = {
        "Id": ts_id,
        "Employee": 3,
        "Date": "2026-01-01T00:00:00+11:00",
        "StartTime": 1767225600,  # 2026-01-01T00:00:00Z
        "EndTime": 1767254400,  # 2026-01-01T08:00:00Z
        "Mealbreak": "2026-01-01T04:00:00+11:00",
        "TotalTime": 8.0,
        "Cost": 345.0,
        "Roster": 15,
        "OperationalUnit": 1,
        "IsInProgress": False,
        "IsLeave": False,
        "LeaveId": None,
        "TimeApproved": True,
        "PayRuleApproved": True,
        "Discarded": None,
        "ValidationFlag": 0,
        "Creator": 3,
        "Created": created,
        "Modified": "2026-01-01T00:05:00+00:00",
        "_DPMetaData": {"System": "Timesheet"},
    }
    record.update(overrides)
    return record


def _leave(leave_id: int, created: str, **overrides: Any) -> dict[str, Any]:
    """One sanitized Deputy Leave payload; ``overrides`` replace declared defaults."""
    record: dict[str, Any] = {
        "Id": leave_id,
        "Employee": 3,
        "EmployeeHistory": 2586,
        "Company": 7,
        "LeaveRule": 2,
        "DateStart": "2026-02-10T00:00:00+11:00",
        "DateEnd": "2026-02-12T00:00:00+11:00",
        "Days": 3.0,
        "ApproverTime": 3,
        "ApproverPay": None,
        "Comment": "family trip",
        "Status": 1,
        "ApprovalComment": "approved in advance",
        "TotalHours": 24.0,
        "ExternalID": None,
        "Creator": 3,
        "Created": created,
        "Modified": "2026-01-01T00:05:00+00:00",
        "_DPMetaData": {"System": "Leave"},
    }
    record.update(overrides)
    return record


def _ok(records: list[dict[str, Any]]) -> TransportResponse:
    return TransportResponse(status=200, body=json.dumps(records))


def _drop(record: dict[str, Any], key: str) -> None:
    """Remove one source key from a payload record."""
    record.pop(key, None)


class _FakeTransport:
    """Records every call; replays canned responses per Resource object.

    ``by_resource`` keys queues by the ``<Object>`` in
    ``/api/v1/resource/<Object>/QUERY``; ``pages`` is a single shared queue.
    With neither supplied, every call answers an empty 200 page.
    """

    def __init__(
        self,
        pages: list[TransportResponse] | None = None,
        *,
        by_resource: dict[str, list[TransportResponse]] | None = None,
        error: BaseException | None = None,
    ) -> None:
        self.calls: list[tuple[str, dict[str, str], bytes]] = []
        self._pages = list(pages) if pages is not None else None
        self._by_resource = {
            resource: list(queue) for resource, queue in (by_resource or {}).items()
        }
        self._error = error

    def __call__(self, url: str, headers: Mapping[str, str], body: bytes) -> TransportResponse:
        self.calls.append((url, dict(headers), body))
        if self._error is not None:
            raise self._error
        queue = self._by_resource.get(url.split("/resource/")[1].split("/")[0])
        if queue is None:
            if self._pages is None:
                return TransportResponse(status=200, body="[]")
            queue = self._pages
        if not queue:
            raise AssertionError(f"unexpected transport call: {url}")
        return queue.pop(0)


def _connector(transport: _FakeTransport | None = None) -> DeputyConnector:
    return DeputyConnector(
        base_url=BASE_URL,
        token=TOKEN,
        transport=transport if transport is not None else _FakeTransport(),
    )


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


def _body_of(call: tuple[str, dict[str, str], bytes]) -> dict[str, Any]:
    return json.loads(call[2])


@pytest.fixture(autouse=True)
def _no_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("BALT_DEPUTY_BASE_URL", "BALT_DEPUTY_TOKEN"):
        monkeypatch.delenv(name, raising=False)


# --- configuration (task 2.1) ------------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_DEPUTY_BASE_URL", "https://env.deputy.test")
    monkeypatch.setenv("BALT_DEPUTY_TOKEN", "env-token")
    settings = DeputySettings()  # no connector arguments involved
    assert settings.base_url == "https://env.deputy.test"
    assert settings.token == "env-token"
    for field_name, variable in (
        ("base_url", "BALT_DEPUTY_BASE_URL"),
        ("token", "BALT_DEPUTY_TOKEN"),
    ):
        description = DeputySettings.model_fields[field_name].description or ""
        assert variable in description


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_DEPUTY_BASE_URL", "https://env.deputy.test")
    monkeypatch.setenv("BALT_DEPUTY_TOKEN", "env-token")
    transport = _FakeTransport([_ok([])])
    list(DeputyConnector(transport=transport).extract("employees", WINDOW))
    url, headers, _body = transport.calls[0]
    assert url == "https://env.deputy.test/api/v1/resource/Employee/QUERY"
    assert headers["Authorization"] == "Bearer env-token"


def test_constructor_config_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_DEPUTY_BASE_URL", "https://env.deputy.test")
    monkeypatch.setenv("BALT_DEPUTY_TOKEN", "env-token")
    transport = _FakeTransport([_ok([])])
    connector = DeputyConnector(base_url=BASE_URL, token=TOKEN, transport=transport)
    list(connector.extract("employees", WINDOW))
    url, headers, _body = transport.calls[0]
    assert url == f"{BASE_URL}/api/v1/resource/Employee/QUERY"
    assert headers["Authorization"] == f"Bearer {TOKEN}"


@pytest.mark.parametrize(
    ("config", "missing"),
    [
        ({}, "BALT_DEPUTY_BASE_URL"),
        ({"token": TOKEN}, "BALT_DEPUTY_BASE_URL"),
        ({"base_url": ""}, "BALT_DEPUTY_BASE_URL"),
        ({"base_url": BASE_URL}, "BALT_DEPUTY_TOKEN"),
        ({"base_url": BASE_URL, "token": ""}, "BALT_DEPUTY_TOKEN"),
        ({"base_url": "", "token": ""}, "BALT_DEPUTY_BASE_URL"),
    ],
)
def test_missing_config_names_environment_variable(
    config: dict[str, str], missing: str
) -> None:
    connector = DeputyConnector(**config, transport=_FakeTransport())
    with pytest.raises(ValueError, match=missing):
        connector.extract("employees", WINDOW)


def test_base_url_trailing_slash_is_normalized() -> None:
    transport = _FakeTransport([_ok([])])
    connector = DeputyConnector(base_url=f"{BASE_URL}/", token=TOKEN, transport=transport)
    list(connector.extract("leave", WINDOW))
    url, _headers, _body = transport.calls[0]
    assert url == f"{BASE_URL}/api/v1/resource/Leave/QUERY"


# --- stream registry (task 1.2) ----------------------------------------------


def test_streams_declares_three_specs() -> None:
    assert _connector().streams() == (EMPLOYEES_SPEC, TIMESHEETS_SPEC, LEAVE_SPEC)


def test_stream_spec_rejects_non_utc_timestamps() -> None:
    # StreamSpec itself enforces tz="UTC" (and valid partition columns) at
    # construction, so a schema violating the rule never reaches a connector.
    bad_schema = pa.schema([pa.field("created", pa.timestamp("us")), pa.field("event_date", pa.date32())])
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(name="bad", schema=bad_schema, partition_by=("event_date",))


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'employees'" in str(excinfo.value)
    assert "'leave'" in str(excinfo.value)
    assert "'timesheets'" in str(excinfo.value)


# --- request construction (task 2.1) ------------------------------------------


def test_extract_posts_query_with_bearer_header() -> None:
    transport = _FakeTransport([_ok([])])
    list(_connector(transport).extract("employees", WINDOW))
    url, headers, _body = transport.calls[0]
    assert url == f"{BASE_URL}/api/v1/resource/Employee/QUERY"
    assert headers["Authorization"] == f"Bearer {TOKEN}"
    assert headers["Content-Type"] == "application/json"
    assert headers["Accept"] == "application/json"


def test_query_body_carries_widened_search_sort_and_paging() -> None:
    transport = _FakeTransport([_ok([])])
    list(_connector(transport).extract("timesheets", WINDOW))
    _url, _headers, body = transport.calls[0]
    assert _body_of(transport.calls[0]) == {
        # Window 2026-01-01T10:00Z -> 12:00Z, widened by -1/+2 days.
        "search": {
            "s1": {"field": "Created", "data": "2025-12-31", "type": "ge"},
            "s2": {"field": "Created", "data": "2026-01-03", "type": "lt"},
        },
        "sort": {"Id": "asc"},
        "start": 0,
        "max": 500,
    }
    assert body  # the payload really reached the transport


# --- pagination (task 2.2) ----------------------------------------------------


def test_short_page_terminates_pagination() -> None:
    transport = _FakeTransport([_ok([_employee(1, INSIDE)])])
    rows = _rows_of(_connector(transport).extract("employees", WINDOW))
    assert len(transport.calls) == 1
    assert [row["id"] for row in rows] == [1]


def test_full_page_advances_start_by_page_length() -> None:
    full_page = [_employee(n, "2026-01-01T09:00:00+00:00") for n in range(500)]
    transport = _FakeTransport([_ok(full_page), _ok([])])
    rows = _rows_of(_connector(transport).extract("employees", WINDOW))
    assert rows == []  # every full-page record sits outside the window
    assert len(transport.calls) == 2
    assert _body_of(transport.calls[0])["start"] == 0
    assert _body_of(transport.calls[1])["start"] == 500
    assert _body_of(transport.calls[1])["max"] == 500


# --- window semantics (task 2.2) ----------------------------------------------


def test_half_open_filtering_at_both_boundaries() -> None:
    transport = _FakeTransport(
        [
            _ok(
                [
                    _employee(1, BEFORE),
                    _employee(2, AT_START),
                    _employee(3, INSIDE),
                    _employee(4, AT_END),
                    _employee(5, AFTER),
                ]
            )
        ]
    )
    rows = _rows_of(_connector(transport).extract("employees", WINDOW))
    assert [row["id"] for row in rows] == [2, 3]


def test_null_created_records_are_excluded_without_failure() -> None:
    transport = _FakeTransport([_ok([_employee(1, None), _employee(2, INSIDE)])])
    rows = _rows_of(_connector(transport).extract("employees", WINDOW))
    assert [row["id"] for row in rows] == [2]


def test_historical_window_returns_exactly_its_records() -> None:
    # The window is entirely in the past relative to "today"; only records
    # inside it may appear regardless of current time.
    transport = _FakeTransport(
        [
            _ok(
                [
                    _employee(1, "2025-06-15T09:00:00+00:00"),
                    _employee(2, "2026-01-01T10:15:00+00:00"),
                    _employee(3, "2026-03-04T10:15:00+00:00"),
                ]
            )
        ]
    )
    rows = _rows_of(_connector(transport).extract("employees", WINDOW))
    assert [row["id"] for row in rows] == [2]
    assert all(WINDOW.start <= row["created"] < WINDOW.end for row in rows)


# --- projection, ordering, batching (task 2.2) --------------------------------


@pytest.mark.parametrize(
    ("extract_stream", "column", "source_key"),
    [
        ("employees", "last_name", "LastName"),
        ("timesheets", "total_time", "TotalTime"),
        ("leave", "status", "Status"),
    ],
)
def test_declared_missing_field_raises_with_zero_batches(
    extract_stream: str, column: str, source_key: str
) -> None:
    if extract_stream == "employees":
        payload_record = _employee(1, INSIDE)
    elif extract_stream == "timesheets":
        payload_record = _timesheet(1, INSIDE)
    else:
        payload_record = _leave(1, INSIDE)
    _drop(payload_record, source_key)
    transport = _FakeTransport([_ok([payload_record])])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=column) as excinfo:
        batches.extend(_connector(transport).extract(extract_stream, WINDOW))
    assert batches == []
    assert extract_stream in str(excinfo.value)


@pytest.mark.parametrize("extract_stream", ["employees", "timesheets", "leave"])
def test_undeclared_field_added_leaves_stream_unchanged(extract_stream: str) -> None:
    spec = {
        "employees": EMPLOYEES_SPEC,
        "timesheets": TIMESHEETS_SPEC,
        "leave": LEAVE_SPEC,
    }[extract_stream]
    if extract_stream == "employees":
        record = _employee(1, INSIDE, brandNewServerField={"nested": True})
    elif extract_stream == "timesheets":
        record = _timesheet(1, INSIDE, brandNewServerField=[1, 2, 3])
    else:
        record = _leave(1, INSIDE, brandNewServerField="anything")
    transport = _FakeTransport([_ok([record])])
    batches = list(_connector(transport).extract(extract_stream, WINDOW))
    assert batches
    assert batches[0].schema.equals(spec.schema, check_metadata=False)
    assert "brandNewServerField" not in batches[0].schema.names
    assert "_DPMetaData" not in batches[0].schema.names


def test_record_level_sparsity_is_not_schema_drift() -> None:
    terminated = _employee(1, "2026-01-01T10:05:00+00:00", TerminationDate="2026-01-02")
    active = _employee(2, "2026-01-01T10:10:00+00:00")
    _drop(active, "TerminationDate")  # absent in one record only -> NULL
    transport = _FakeTransport([_ok([terminated, active])])
    rows = _rows_of(_connector(transport).extract("employees", WINDOW))
    assert rows[0]["termination_date"] == date(2026, 1, 2)
    assert rows[1]["termination_date"] is None


def test_typed_parsing_of_timestamps_dates_and_numbers() -> None:
    transport = _FakeTransport(
        [
            _ok(
                [
                    _timesheet(1, "2026-01-01T21:30:00+10:00"),  # 11:30Z, in window
                ]
            )
        ]
    )
    rows = _rows_of(_connector(transport).extract("timesheets", WINDOW))
    row = rows[0]
    assert row["created"] == datetime(2026, 1, 1, 11, 30, tzinfo=UTC)
    assert row["start_time"] == datetime(2026, 1, 1, tzinfo=UTC)
    assert row["end_time"] == datetime(2026, 1, 1, 8, tzinfo=UTC)
    assert row["date"] == date(2026, 1, 1)
    assert row["mealbreak"] == "2026-01-01T04:00:00+11:00"
    assert row["total_time"] == 8.0
    assert row["cost"] == 345.0
    assert row["is_in_progress"] is False
    assert row["discarded"] is None
    assert row["event_date"] == date(2026, 1, 1)


@pytest.mark.parametrize(
    ("extract_stream", "source_key", "column", "value"),
    [
        ("employees", "Created", "created", "not-a-date"),
        ("employees", "Modified", "modified", {"not": "a timestamp"}),
        ("employees", "Active", "active", "yes"),
        ("employees", "Company", "company", "seven"),
        ("timesheets", "TotalTime", "total_time", "eight"),
        ("leave", "Comment", "comment", 42),
    ],
)
def test_unparseable_value_raises_naming_stream_and_column(
    extract_stream: str, source_key: str, column: str, value: Any
) -> None:
    if extract_stream == "employees":
        record = _employee(1, INSIDE, **{source_key: value})
    elif extract_stream == "timesheets":
        record = _timesheet(1, INSIDE, **{source_key: value})
    else:
        record = _leave(1, INSIDE, **{source_key: value})
    transport = _FakeTransport([_ok([record])])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=column) as excinfo:
        batches.extend(_connector(transport).extract(extract_stream, WINDOW))
    assert batches == []
    assert extract_stream in str(excinfo.value)


def test_rows_sorted_by_created_then_id() -> None:
    transport = _FakeTransport(
        [
            _ok(
                [
                    _employee(30, "2026-01-01T10:30:00+00:00"),
                    _employee(20, "2026-01-01T10:05:00+00:00"),
                    _employee(11, "2026-01-01T10:15:00+00:00"),
                    _employee(12, "2026-01-01T10:05:00+00:00"),
                ]
            )
        ]
    )
    rows = _rows_of(_connector(transport).extract("employees", WINDOW))
    assert [row["id"] for row in rows] == [12, 20, 11, 30]


def test_rows_accumulate_into_batches_of_batch_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("balt.connectors.deputy.connector._BATCH_ROWS", 2)
    transport = _FakeTransport(
        [
            _ok(
                [
                    _employee(1, "2026-01-01T10:01:00+00:00"),
                    _employee(2, "2026-01-01T10:02:00+00:00"),
                    _employee(3, "2026-01-01T10:03:00+00:00"),
                    _employee(4, "2026-01-01T10:04:00+00:00"),
                    _employee(5, "2026-01-01T10:05:00+00:00"),
                ]
            )
        ]
    )
    batches = list(_connector(transport).extract("employees", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(EMPLOYEES_SPEC.schema, check_metadata=False)


# --- read-only posture (task 2.3) ---------------------------------------------


def test_every_request_targets_resource_query_with_read_payload() -> None:
    transport = _FakeTransport(
        by_resource={
            "Employee": [_ok([_employee(1, INSIDE)])],
            "Timesheet": [_ok([_timesheet(1, INSIDE)])],
            "Leave": [_ok([_leave(1, INSIDE)])],
        }
    )
    connector = _connector(transport)
    for stream in ("employees", "timesheets", "leave"):
        list(connector.extract(stream, WINDOW))
    assert len(transport.calls) == 3
    for url, _headers, body in transport.calls:
        assert re.fullmatch(rf"{re.escape(BASE_URL)}/api/v1/resource/\w+/QUERY", url)
        payload = json.loads(body)
        assert set(payload) == {"search", "sort", "start", "max"}
        assert payload["sort"] == {"Id": "asc"}
        assert payload["search"]["s1"]["field"] == "Created"


# --- error handling (task 2.1, task 2.4) --------------------------------------


def test_401_raises_permission_error_with_endpoint_status_and_guidance() -> None:
    transport = _FakeTransport(
        [TransportResponse(status=401, body='{"error": "unauthorized"}')]
    )
    batches: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError) as excinfo:
        batches.extend(_connector(transport).extract("employees", WINDOW))
    message = str(excinfo.value)
    assert "HTTP 401" in message
    assert f"{BASE_URL}/api/v1/resource/Employee/QUERY" in message
    assert "BALT_DEPUTY_TOKEN" in message
    assert "revoked" in message
    assert batches == []


def test_403_raises_permission_error_mentioning_plan_permission() -> None:
    transport = _FakeTransport([TransportResponse(status=403, body="Forbidden")])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError) as excinfo:
        batches.extend(_connector(transport).extract("employees", WINDOW))
    message = str(excinfo.value)
    assert "HTTP 403" in message
    assert "plan" in message
    assert batches == []


def test_429_surfaces_rate_limit_headers_without_retry() -> None:
    transport = _FakeTransport(
        [
            TransportResponse(
                status=429,
                body='{"message": "slow down"}',
                headers={"Retry-After": "30", "X-RateLimit-Limit": "60"},
            )
        ]
    )
    batches: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        batches.extend(_connector(transport).extract("employees", WINDOW))
    message = str(excinfo.value)
    assert "HTTP 429" in message
    assert "Retry-After: 30" in message
    assert "X-RateLimit-Limit: 60" in message
    assert len(transport.calls) == 1  # no in-process retry
    assert batches == []


def test_500_raises_runtime_error_naming_endpoint_and_status() -> None:
    transport = _FakeTransport([TransportResponse(status=500, body="boom")])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError, match="HTTP 500") as excinfo:
        batches.extend(_connector(transport).extract("timesheets", WINDOW))
    assert f"{BASE_URL}/api/v1/resource/Timesheet/QUERY" in str(excinfo.value)
    assert batches == []


def test_transport_failure_raises_chained_connection_error() -> None:
    transport = _FakeTransport(error=urllib.error.URLError("connection refused"))
    with pytest.raises(ConnectionError, match="deputy request") as excinfo:
        list(_connector(transport).extract("employees", WINDOW))
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)


@pytest.mark.parametrize(
    ("body", "match", "names_endpoint"),
    [
        ("<html>not json</html>", "malformed JSON", True),
        ('{"data": []}', "JSON array", True),
        ("[1, 2]", "expected object records", False),
    ],
)
def test_malformed_body_raises_naming_endpoint_with_zero_batches(
    body: str, match: str, names_endpoint: bool
) -> None:
    transport = _FakeTransport([TransportResponse(status=200, body=body)])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=match) as excinfo:
        batches.extend(_connector(transport).extract("employees", WINDOW))
    message = str(excinfo.value)
    if names_endpoint:
        assert f"{BASE_URL}/api/v1/resource/Employee/QUERY" in message
    else:
        assert "employees" in message  # record shape is a stream-level error
    assert batches == []


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") ------


def test_1_populated_window_matches_spec() -> None:
    """Case 1 — populated window matching spec.schema for every stream."""
    transport = _FakeTransport(
        by_resource={
            "Employee": [_ok([_employee(1, BEFORE), _employee(2, AT_START), _employee(3, INSIDE)])],
            "Timesheet": [_ok([_timesheet(1, AT_START), _timesheet(2, INSIDE)])],
            "Leave": [_ok([_leave(1, INSIDE)])],
        }
    )
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"employees": 2, "timesheets": 2, "leave": 1}


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    connector = _connector()  # default fake transport answers empty pages
    assert list(connector.extract("employees", WINDOW)) == []
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"employees": 0, "timesheets": 0, "leave": 0}


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    fixtures: dict[str, list[dict[str, Any]]] = {
        "Employee": [_employee(9, INSIDE), _employee(8, AT_START)],
        "Timesheet": [_timesheet(5, INSIDE)],
        "Leave": [_leave(3, INSIDE)],
    }
    for stream, records in fixtures.items():
        first = _rows_of(
            _connector(_FakeTransport([_ok(records)])).extract(
                {"Employee": "employees", "Timesheet": "timesheets", "Leave": "leave"}[stream],
                WINDOW,
            )
        )
        second = _rows_of(
            _connector(_FakeTransport([_ok(records)])).extract(
                {"Employee": "employees", "Timesheet": "timesheets", "Leave": "leave"}[stream],
                WINDOW,
            )
        )
        assert first == second
        assert first != []


@pytest.mark.parametrize(
    ("scenario", "needle"),
    [
        ("missing-config", "BALT_DEPUTY_BASE_URL"),
        ("http-401", "HTTP 401"),
        ("http-429", "Retry-After"),
        ("malformed", "JSON"),
    ],
)
def test_4_error_handling_raises_with_zero_batches(scenario: str, needle: str) -> None:
    """Case 4 — a failed extract emits zero batches and names the problem."""
    emitted: list[pa.RecordBatch] = []
    if scenario == "missing-config":
        connector = DeputyConnector(transport=_FakeTransport())
        with pytest.raises(ValueError, match=needle):
            emitted.extend(connector.extract("employees", WINDOW))
    elif scenario == "http-401":
        transport = _FakeTransport([TransportResponse(status=401, body="unauthorized")])
        with pytest.raises(PermissionError, match=needle):
            emitted.extend(_connector(transport).extract("employees", WINDOW))
    elif scenario == "http-429":
        transport = _FakeTransport(
            [
                TransportResponse(
                    status=429,
                    body="rate limited",
                    headers={"Retry-After": "60"},
                )
            ]
        )
        with pytest.raises(RuntimeError, match=needle):
            emitted.extend(_connector(transport).extract("employees", WINDOW))
    else:
        transport = _FakeTransport([TransportResponse(status=200, body="<html>oops</html>")])
        with pytest.raises(ValueError, match=needle):
            emitted.extend(_connector(transport).extract("employees", WINDOW))
    assert emitted == []


def test_5_schema_drift_declared_missing_raises_extra_field_dropped() -> None:
    """Case 5 — added source fields leave the stream unchanged; a declared
    column missing from every record raises naming stream/column, zero batches."""
    # Direction A: undeclared fields (including _DPMetaData) are dropped.
    with_extra = _employee(1, INSIDE, futureField="new")
    transport = _FakeTransport([_ok([with_extra])])
    batches = list(_connector(transport).extract("employees", WINDOW))
    assert batches
    assert batches[0].schema.equals(EMPLOYEES_SPEC.schema, check_metadata=False)
    assert "futureField" not in batches[0].schema.names

    # Direction B: a declared column absent from the whole page raises.
    missing_last_name = _employee(2, INSIDE)
    _drop(missing_last_name, "LastName")
    transport = _FakeTransport([_ok([missing_last_name])])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="last_name") as excinfo:
        emitted.extend(_connector(transport).extract("employees", WINDOW))
    assert "employees" in str(excinfo.value)
    assert emitted == []
