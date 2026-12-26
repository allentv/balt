"""Unit tests for the Ashby connector: checklist cases + drift scenarios.

HTTP is fully mocked: a fake transport replays sanitized inline payloads for
``/application.list`` and ``/interviewSchedule.list``. Covered: config
resolution (env/constructor/missing), request construction, cursor
pagination, the client-side exact ``[start, end)`` filter on ``updatedAt``,
spec-driven projection and deterministic ordering, deterministic
``interview_events`` JSON, ISO-8601 parsing, error translation, and the
contract acceptance cases via ``assert_connector_contract``.
"""

import base64
import json
import urllib.error
from collections.abc import Iterator
from datetime import date, datetime, timezone
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.ashby import (
    APPLICATIONS_SPEC,
    INTERVIEW_SCHEDULES_SPEC,
    AshbyConnector,
    AshbySettings,
)
from balt.contracts import ExtractWindow
from balt.testing import assert_connector_contract

UTC = timezone.utc

BASE_URL = "https://api.ashbyhq.com"
API_KEY = "sanitized-ashby-api-key"

WINDOW = ExtractWindow(
    start=datetime(2026, 4, 25, 0, tzinfo=UTC),
    end=datetime(2026, 4, 26, 0, tzinfo=UTC),
    partition_column="event_date",
)


def _basic(key: str) -> str:
    return "Basic " + base64.b64encode(f"{key}:".encode()).decode("ascii")


def _application(app_id: str, updated_at: str, **overrides: Any) -> dict[str, Any]:
    """One sanitized Ashby application payload; ``overrides`` replace declared defaults."""
    record: dict[str, Any] = {
        "id": app_id,
        "createdAt": "2026-04-25T01:00:00.000Z",
        "updatedAt": updated_at,
        "status": "Active",
        "candidate": {
            "id": "00000000-0000-4000-8000-0000000000c1",
            "name": "Michael Bluth",
            "primaryEmailAddress": {
                "value": "michael@bluth.example",
                "type": "Personal",
                "isPrimary": True,
            },
            "primaryPhoneNumber": None,
        },
        "currentInterviewStage": {
            "id": "00000000-0000-4000-8000-0000000000s1",
            "title": "Application Review",
            "type": "PreInterviewScreen",
            "orderInInterviewPlan": 1,
        },
        "source": None,
        "archiveReason": None,
        "archivedAt": None,
        "job": {
            "id": "00000000-0000-4000-8000-0000000000j1",
            "title": "First Designer",
            "departmentId": None,
        },
        "creditedToUser": None,
        "hiringTeam": [],
        "appliedViaJobPostingId": None,
        "submitterClientIp": None,
        "submitterUserAgent": None,
        "customFields": [],
    }
    record.update(overrides)
    return record


def _schedule(sched_id: str, updated_at: str, **overrides: Any) -> dict[str, Any]:
    """One sanitized Ashby interview schedule payload."""
    record: dict[str, Any] = {
        "id": sched_id,
        "status": "Scheduled",
        "applicationId": "00000000-0000-4000-8000-0000000000a1",
        "interviewStageId": "00000000-0000-4000-8000-0000000000s1",
        "scheduledBy": None,
        "createdAt": "2026-04-25T02:46:41.817Z",
        "updatedAt": updated_at,
        "interviewEvents": [
            {
                "id": "00000000-0000-4000-8000-0000000000e1",
                "interviewId": "00000000-0000-4000-8000-0000000000i1",
                "interviewScheduleId": sched_id,
                "startTime": "2026-04-25T15:00:00.000Z",
                "endTime": "2026-04-25T15:45:00.000Z",
                "interviewers": [{"userId": "00000000-0000-4000-8000-0000000000u1"}],
                "hasSubmittedFeedback": False,
            }
        ],
    }
    record.update(overrides)
    return record


def _drop(record: dict[str, Any], path: str) -> None:
    """Remove the source field at a dotted ``path`` from a payload record."""
    parts = path.split(".")
    node: Any = record
    for part in parts[:-1]:
        node = node[part]
    node.pop(parts[-1], None)


def _page(
    results: list[dict[str, Any]], *, more: bool = False, cursor: str | None = None
) -> tuple[int, str]:
    payload: dict[str, Any] = {"success": True, "results": results, "moreDataAvailable": more}
    if more:
        payload["nextCursor"] = cursor
    return 200, json.dumps(payload)


class _FakeTransport:
    """Records every call; replays canned ``(status, body)`` responses per endpoint path."""

    def __init__(
        self,
        pages: list[tuple[int, str]] | None = None,
        *,
        by_path: dict[str, list[tuple[int, str]]] | None = None,
        error: BaseException | None = None,
    ) -> None:
        self.calls: list[tuple[str, dict[str, str], bytes]] = []
        self._pages = list(pages or [])
        self._by_path = {path: list(queue) for path, queue in (by_path or {}).items()}
        self._error = error

    def __call__(self, url: str, headers: dict[str, str], body: bytes) -> tuple[int, str]:
        self.calls.append((url, headers, body))
        if self._error is not None:
            raise self._error
        queue = self._by_path.get(url.rsplit("/", 1)[-1])
        if not queue:
            queue = self._pages
        if not queue:
            raise AssertionError(f"unexpected transport call: {url}")
        return queue.pop(0)


def _connector(transport: _FakeTransport | None = None) -> AshbyConnector:
    return AshbyConnector(
        api_key=API_KEY, base_url=BASE_URL, transport=transport or _FakeTransport()
    )


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_ashby_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("BALT_ASHBY_API_KEY", "BALT_ASHBY_BASE_URL"):
        monkeypatch.delenv(name, raising=False)


# --- settings class (1.2) ----------------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ASHBY_API_KEY", "env-api-key")
    monkeypatch.setenv("BALT_ASHBY_BASE_URL", "https://env.ashby.test")
    settings = AshbySettings()
    assert settings.api_key == "env-api-key"
    assert settings.base_url == "https://env.ashby.test"
    for field in AshbySettings.model_fields.values():
        assert "BALT_ASHBY_" in (field.description or "")


# --- configuration (1.2) -----------------------------------------------------


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ASHBY_API_KEY", "env-api-key")
    monkeypatch.setenv("BALT_ASHBY_BASE_URL", "https://env.ashby.test")
    transport = _FakeTransport([_page([])])
    connector = AshbyConnector(transport=transport)
    list(connector.extract("applications", WINDOW))
    url, headers, _body = transport.calls[0]
    assert url == "https://env.ashby.test/application.list"
    assert headers["Authorization"] == _basic("env-api-key")


def test_constructor_config_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ASHBY_API_KEY", "env-api-key")
    monkeypatch.setenv("BALT_ASHBY_BASE_URL", "https://env.ashby.test")
    transport = _FakeTransport([_page([])])
    connector = AshbyConnector(api_key=API_KEY, base_url=BASE_URL, transport=transport)
    list(connector.extract("applications", WINDOW))
    url, headers, _body = transport.calls[0]
    assert url == f"{BASE_URL}/application.list"
    assert headers["Authorization"] == _basic(API_KEY)


def test_base_url_defaults_to_ashby_host() -> None:
    transport = _FakeTransport([_page([])])
    connector = AshbyConnector(api_key=API_KEY, transport=transport)
    list(connector.extract("interview_schedules", WINDOW))
    url, _headers, _body = transport.calls[0]
    assert url == f"{BASE_URL}/interviewSchedule.list"


@pytest.mark.parametrize("config", [{}, {"base_url": "https://example.ashby.test"}])
def test_missing_config_names_environment_variable(config: dict[str, str]) -> None:
    connector = AshbyConnector(**config, transport=_FakeTransport())
    with pytest.raises(ValueError, match="BALT_ASHBY_API_KEY"):
        connector.extract("applications", WINDOW)


# --- stream registry (1.3) ---------------------------------------------------


def test_streams_declares_both_specs() -> None:
    assert _connector().streams() == (APPLICATIONS_SPEC, INTERVIEW_SCHEDULES_SPEC)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'applications'" in str(excinfo.value)
    assert "'interview_schedules'" in str(excinfo.value)


# --- request construction (2.1) ----------------------------------------------


def test_transport_receives_url_headers_and_body() -> None:
    transport = _FakeTransport([_page([])])
    list(_connector(transport).extract("applications", WINDOW))
    url, headers, body = transport.calls[0]
    assert url == f"{BASE_URL}/application.list"
    assert headers["Authorization"] == _basic(API_KEY)
    assert headers["Accept"] == "application/json; version=1"
    assert headers["Content-Type"] == "application/json"
    assert json.loads(body) == {"limit": 100}


def test_schedule_stream_posts_to_interview_schedule_endpoint() -> None:
    transport = _FakeTransport([_page([])])
    list(_connector(transport).extract("interview_schedules", WINDOW))
    url, _headers, _body = transport.calls[0]
    assert url == f"{BASE_URL}/interviewSchedule.list"


# --- pagination (2.2) --------------------------------------------------------


def test_multi_page_pagination_emits_every_record_once() -> None:
    transport = _FakeTransport(
        [
            _page([_application("app-1", "2026-04-25T10:05:00Z")], more=True, cursor="cursor-1"),
            _page([_application("app-2", "2026-04-25T10:15:00Z")]),
        ]
    )
    rows = _rows_of(_connector(transport).extract("applications", WINDOW))
    assert [row["application_id"] for row in rows] == ["app-1", "app-2"]


def test_follow_up_request_repeats_body_with_only_cursor_added() -> None:
    transport = _FakeTransport(
        [
            _page([_application("app-1", "2026-04-25T10:05:00Z")], more=True, cursor="cursor-1"),
            _page([]),
        ]
    )
    list(_connector(transport).extract("applications", WINDOW))
    assert len(transport.calls) == 2
    first_url, first_headers, first_body = transport.calls[0]
    second_url, second_headers, second_body = transport.calls[1]
    assert (second_url, second_headers) == (first_url, first_headers)
    assert json.loads(first_body) == {"limit": 100}
    assert json.loads(second_body) == {"limit": 100, "cursor": "cursor-1"}
    for _url, _headers, body in transport.calls:
        assert "syncToken" not in json.loads(body)


# --- window semantics (2.3) --------------------------------------------------


def test_half_open_filtering_at_both_boundaries() -> None:
    transport = _FakeTransport(
        [
            _page(
                [
                    _application("before", "2026-04-24T23:59:59Z"),
                    _application("at-start", "2026-04-25T00:00:00Z"),
                    _application("inside", "2026-04-25T12:00:00Z"),
                    _application("at-end", "2026-04-26T00:00:00Z"),
                    _application("after", "2026-04-26T00:00:01Z"),
                ]
            )
        ]
    )
    rows = _rows_of(_connector(transport).extract("applications", WINDOW))
    assert [row["application_id"] for row in rows] == ["at-start", "inside"]


def test_historical_window_returns_exactly_its_records() -> None:
    transport = _FakeTransport(
        [
            _page(
                [
                    _application("day-24", "2026-04-24T08:00:00Z"),
                    _application("day-25-a", "2026-04-25T08:00:00Z"),
                    _application("day-25-b", "2026-04-25T23:00:00Z"),
                    _application("day-26", "2026-04-26T08:00:00Z"),
                ]
            )
        ]
    )
    rows = _rows_of(_connector(transport).extract("applications", WINDOW))
    assert [row["application_id"] for row in rows] == ["day-25-a", "day-25-b"]
    assert all(WINDOW.start <= row["updated_at"] < WINDOW.end for row in rows)


def test_sub_second_bounds_are_exact() -> None:
    window = ExtractWindow(
        start=datetime(2026, 4, 25, 10, 0, 0, 250000, tzinfo=UTC),
        end=datetime(2026, 4, 25, 10, 0, 1, tzinfo=UTC),
        partition_column="event_date",
    )
    transport = _FakeTransport(
        [
            _page(
                [
                    _application("a", "2026-04-25T10:00:00.249Z"),
                    _application("b", "2026-04-25T10:00:00.250Z"),
                    _application("c", "2026-04-25T10:00:00.999Z"),
                    _application("d", "2026-04-25T10:00:01.000Z"),
                ]
            )
        ]
    )
    rows = _rows_of(_connector(transport).extract("applications", window))
    assert [row["application_id"] for row in rows] == ["b", "c"]


# --- projection, ordering, batching (2.4) ------------------------------------


@pytest.mark.parametrize(
    ("extract_stream", "column", "source_path"),
    [
        ("applications", "status", "status"),
        ("applications", "candidate_email", "candidate.primaryEmailAddress.value"),
        ("interview_schedules", "interview_stage_id", "interviewStageId"),
        ("interview_schedules", "interview_events", "interviewEvents"),
    ],
)
def test_declared_missing_field_raises_with_zero_batches(
    extract_stream: str, column: str, source_path: str
) -> None:
    if extract_stream == "applications":
        record = _application("app-1", "2026-04-25T10:00:00Z")
    else:
        record = _schedule("sch-1", "2026-04-25T10:00:00Z")
    _drop(record, source_path)
    transport = _FakeTransport([_page([record])])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=column) as excinfo:
        batches.extend(_connector(transport).extract(extract_stream, WINDOW))
    assert batches == []
    assert extract_stream in str(excinfo.value)


def test_undeclared_field_added_leaves_both_schemas_unchanged() -> None:
    app = _application("app-1", "2026-04-25T10:00:00Z")
    app["brandNewServerField"] = {"nested": True}
    sched = _schedule("sch-1", "2026-04-25T11:00:00Z")
    sched["anotherNewField"] = [1, 2, 3]
    transport = _FakeTransport(
        by_path={
            "application.list": [_page([app])],
            "interviewSchedule.list": [_page([sched])],
        }
    )
    connector = _connector(transport)
    app_batch = next(iter(connector.extract("applications", WINDOW)))
    sched_batch = next(iter(connector.extract("interview_schedules", WINDOW)))
    assert app_batch.schema.equals(APPLICATIONS_SPEC.schema, check_metadata=False)
    assert sched_batch.schema.equals(INTERVIEW_SCHEDULES_SPEC.schema, check_metadata=False)
    assert "brandNewServerField" not in app_batch.schema.names
    assert "anotherNewField" not in sched_batch.schema.names


def test_shuffled_page_arrival_emits_identical_batches() -> None:
    records = [
        _application("app-1", "2026-04-25T10:05:00Z"),
        _application("app-2", "2026-04-25T10:15:00Z"),
        _application("app-3", "2026-04-25T10:25:00Z"),
    ]
    forward = _FakeTransport(
        [
            _page(records[:2], more=True, cursor="c1"),
            _page(records[2:]),
        ]
    )
    shuffled = _FakeTransport(
        [
            _page([records[2]], more=True, cursor="c1"),
            _page([records[1], records[0]]),
        ]
    )
    forward_rows = _rows_of(_connector(forward).extract("applications", WINDOW))
    shuffled_rows = _rows_of(_connector(shuffled).extract("applications", WINDOW))
    assert forward_rows == shuffled_rows
    assert [row["application_id"] for row in forward_rows] == ["app-1", "app-2", "app-3"]


def test_ties_on_updated_at_break_by_id() -> None:
    stamp = "2026-04-25T10:00:00Z"
    transport = _FakeTransport(
        [_page([_application("app-b", stamp), _application("app-a", stamp)])]
    )
    rows = _rows_of(_connector(transport).extract("applications", WINDOW))
    assert [row["application_id"] for row in rows] == ["app-a", "app-b"]


def test_rows_accumulate_into_batches_of_batch_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("balt.connectors.ashby.connector._BATCH_ROWS", 2)
    records = [_application(f"app-{n}", f"2026-04-25T10:{n:02d}:00Z") for n in range(5)]
    transport = _FakeTransport([_page(records)])
    batches = list(_connector(transport).extract("applications", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(APPLICATIONS_SPEC.schema, check_metadata=False)


# --- deterministic JSON and event_date (2.5) ---------------------------------


def test_interview_events_json_is_byte_identical_and_event_date_derived() -> None:
    record = _schedule(
        "sch-1",
        "2026-04-25T02:46:46.230Z",
        interviewEvents=[
            {"id": "e2", "startTime": "2026-04-25T16:00:00.000Z", "title": "Debrief"},
            {"id": "e1", "startTime": "2026-04-25T15:00:00.000Z", "title": "Screen"},
        ],
    )
    first = _rows_of(
        _connector(_FakeTransport([_page([record])])).extract("interview_schedules", WINDOW)
    )
    second = _rows_of(
        _connector(_FakeTransport([_page([record])])).extract("interview_schedules", WINDOW)
    )
    first_json = first[0]["interview_events"]
    assert first_json == second[0]["interview_events"]
    # Sorted keys, fixed separators: no whitespace anywhere.
    assert first_json == (
        '[{"id":"e2","startTime":"2026-04-25T16:00:00.000Z","title":"Debrief"},'
        '{"id":"e1","startTime":"2026-04-25T15:00:00.000Z","title":"Screen"}]'
    )
    assert " " not in first_json
    assert json.loads(first_json)[0]["id"] == "e2"
    assert first[0]["event_date"] == date(2026, 4, 25)


# --- ISO-8601 parsing (2.6) --------------------------------------------------


def test_millisecond_timestamp_round_trips_to_exact_utc() -> None:
    record = _schedule("sch-1", "2026-04-25T02:46:46.230Z")
    batches = list(
        _connector(_FakeTransport([_page([record])])).extract("interview_schedules", WINDOW)
    )
    row = batches[0].to_pylist()[0]
    assert row["updated_at"] == datetime(2026, 4, 25, 2, 46, 46, 230000, tzinfo=UTC)
    field = INTERVIEW_SCHEDULES_SPEC.schema.field("updated_at")
    assert isinstance(field.type, pa.TimestampType)
    assert field.type.unit == "us"
    assert field.type.tz == "UTC"


# --- error handling (3.1) ----------------------------------------------------


def test_401_raises_with_status_endpoint_and_variable() -> None:
    transport = _FakeTransport([(401, '{"error": "unauthorized"}')])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError) as excinfo:
        batches.extend(_connector(transport).extract("applications", WINDOW))
    message = str(excinfo.value)
    assert "HTTP 401" in message
    assert f"{BASE_URL}/application.list" in message
    assert "BALT_ASHBY_API_KEY" in message
    assert batches == []


def test_403_missing_endpoint_permission_names_permission() -> None:
    body = '{"success": false, "errors": [{"code": "missing_endpoint_permission"}]}'
    transport = _FakeTransport([(403, body)])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError) as excinfo:
        batches.extend(_connector(transport).extract("interview_schedules", WINDOW))
    message = str(excinfo.value)
    assert "HTTP 403" in message
    assert f"{BASE_URL}/interviewSchedule.list" in message
    assert "missing_endpoint_permission" in message
    assert batches == []


def test_403_rejected_key_includes_status_and_body_text() -> None:
    transport = _FakeTransport([(403, "Invalid API key provided")])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError) as excinfo:
        batches.extend(_connector(transport).extract("applications", WINDOW))
    message = str(excinfo.value)
    assert "HTTP 403" in message
    assert "Invalid API key provided" in message
    assert batches == []


@pytest.mark.parametrize("code", ["cursor_invalid", "next_cursor_expired", "sync_token_expired"])
def test_success_false_raises_with_error_codes(code: str) -> None:
    payload = json.dumps(
        {"success": False, "errors": [{"code": code, "messages": [f"the {code} happened"]}]}
    )
    transport = _FakeTransport([(200, payload)])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        batches.extend(_connector(transport).extract("applications", WINDOW))
    message = str(excinfo.value)
    assert code in message
    assert f"the {code} happened" in message
    assert "HTTP 200" in message
    assert f"{BASE_URL}/application.list" in message
    assert batches == []


def test_success_false_with_message_shaped_errors_raises() -> None:
    payload = json.dumps({"success": False, "errors": [{"message": "Example error message"}]})
    transport = _FakeTransport([(200, payload)])
    with pytest.raises(ValueError, match="Example error message"):
        list(_connector(transport).extract("applications", WINDOW))


def test_failed_page_mid_pagination_emits_no_batches() -> None:
    payload = json.dumps(
        {"success": False, "errors": [{"code": "next_cursor_expired", "messages": ["expired"]}]}
    )
    transport = _FakeTransport(
        [
            _page([_application("app-1", "2026-04-25T10:05:00Z")], more=True, cursor="c1"),
            (200, payload),
        ]
    )
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="next_cursor_expired"):
        batches.extend(_connector(transport).extract("applications", WINDOW))
    assert batches == []


def test_transport_failure_raises_connection_error() -> None:
    transport = _FakeTransport(error=urllib.error.URLError("timed out"))
    with pytest.raises(ConnectionError, match="ashby request") as excinfo:
        list(_connector(transport).extract("applications", WINDOW))
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)


@pytest.mark.parametrize(
    ("body", "match"),
    [
        ("<html>not json</html>", "malformed JSON"),
        ('["not", "an", "object"]', "not the expected JSON object"),
        ('{"success": true}', "'results' list"),
    ],
)
def test_malformed_payload_raises_value_error_without_batches(body: str, match: str) -> None:
    transport = _FakeTransport([(200, body)])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=match) as excinfo:
        batches.extend(_connector(transport).extract("applications", WINDOW))
    assert "HTTP 200" in str(excinfo.value)
    assert batches == []


# --- contract acceptance (4.1-4.5) -------------------------------------------


def test_populated_window_passes_contract() -> None:
    transport = _FakeTransport(
        by_path={
            "application.list": [
                _page(
                    [
                        _application("app-1", "2026-04-25T09:30:00Z"),
                        _application("app-2", "2026-04-25T10:30:00Z"),
                        _application("app-3", "2026-04-25T11:30:00Z"),
                    ]
                )
            ],
            "interviewSchedule.list": [
                _page(
                    [
                        _schedule("sch-1", "2026-04-25T02:46:46.230Z"),
                        _schedule("sch-2", "2026-04-25T14:00:00Z"),
                    ]
                )
            ],
        }
    )
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"applications": 3, "interview_schedules": 2}


def test_empty_window_yields_valid_zero_row_stream() -> None:
    transport = _FakeTransport(
        by_path={
            "application.list": [_page([])],
            "interviewSchedule.list": [_page([])],
        }
    )
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"applications": 0, "interview_schedules": 0}
    transport2 = _FakeTransport([_page([])])
    assert list(_connector(transport2).extract("applications", WINDOW)) == []


def test_idempotent_rerun_emits_identical_batches() -> None:
    app = _application("app-1", "2026-04-25T10:05:00Z")
    sched = _schedule("sch-1", "2026-04-25T11:05:00Z")
    first_apps = [
        batch.to_pylist()
        for batch in _connector(_FakeTransport([_page([app])])).extract("applications", WINDOW)
    ]
    second_apps = [
        batch.to_pylist()
        for batch in _connector(_FakeTransport([_page([app])])).extract("applications", WINDOW)
    ]
    assert first_apps == second_apps
    first_sched = _rows_of(
        _connector(_FakeTransport([_page([sched])])).extract("interview_schedules", WINDOW)
    )
    second_sched = _rows_of(
        _connector(_FakeTransport([_page([sched])])).extract("interview_schedules", WINDOW)
    )
    assert first_sched == second_sched
    assert first_sched[0]["interview_events"] == second_sched[0]["interview_events"]


def test_403_rejected_credentials_emit_no_partial_batch() -> None:
    transport = _FakeTransport([(403, '{"error": "deactivated key"}')])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError) as excinfo:
        batches.extend(_connector(transport).extract("applications", WINDOW))
    assert "HTTP 403" in str(excinfo.value)
    assert batches == []


def test_malformed_payload_emits_no_partial_batch() -> None:
    transport = _FakeTransport([(200, "not-json{")])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="malformed JSON"):
        batches.extend(_connector(transport).extract("interview_schedules", WINDOW))
    assert batches == []


@pytest.mark.parametrize(
    ("extract_stream", "extra_field"),
    [("applications", "brandNewServerField"), ("interview_schedules", "anotherNewField")],
)
def test_undeclared_field_added_leaves_stream_unchanged(
    extract_stream: str, extra_field: str
) -> None:
    if extract_stream == "applications":
        record = _application("app-1", "2026-04-25T10:00:00Z")
        record[extra_field] = {"nested": True}
        spec = APPLICATIONS_SPEC
    else:
        record = _schedule("sch-1", "2026-04-25T10:00:00Z")
        record[extra_field] = [1, 2, 3]
        spec = INTERVIEW_SCHEDULES_SPEC
    transport = _FakeTransport([_page([record])])
    batches = list(_connector(transport).extract(extract_stream, WINDOW))
    assert batches
    assert batches[0].schema.equals(spec.schema, check_metadata=False)
    assert extra_field not in batches[0].schema.names


@pytest.mark.parametrize(
    ("extract_stream", "column", "source_path"),
    [
        ("applications", "job_title", "job.title"),
        ("interview_schedules", "status", "status"),
    ],
)
def test_declared_field_missing_from_payload_raises_with_zero_batches(
    extract_stream: str, column: str, source_path: str
) -> None:
    if extract_stream == "applications":
        record = _application("app-1", "2026-04-25T10:00:00Z")
    else:
        record = _schedule("sch-1", "2026-04-25T10:00:00Z")
    _drop(record, source_path)
    transport = _FakeTransport([_page([record])])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=column):
        batches.extend(_connector(transport).extract(extract_stream, WINDOW))
    assert batches == []


def test_record_level_sparsity_is_not_schema_drift() -> None:
    archived = _application(
        "app-1",
        "2026-04-25T10:00:00Z",
        archivedAt="2026-04-25T11:00:00Z",
        archiveReason="Accepted offer",
    )
    sparse = _application("app-2", "2026-04-25T12:00:00Z")
    _drop(sparse, "archivedAt")
    _drop(sparse, "archiveReason")
    transport = _FakeTransport([_page([archived, sparse])])
    rows = _rows_of(_connector(transport).extract("applications", WINDOW))
    assert rows[0]["archived_at"] == datetime(2026, 4, 25, 11, tzinfo=UTC)
    assert rows[0]["archive_reason"] == "Accepted offer"
    assert rows[1]["archived_at"] is None
    assert rows[1]["archive_reason"] is None
