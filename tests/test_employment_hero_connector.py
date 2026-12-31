"""Unit tests for the Employment Hero connector: the five mandated cases + window/auth/paging.

All HTTP goes through ``FakeTransport``, a canned implementation of the
refresh-token grant and ``GET /v1/organisations/{id}/employees`` /
``GET /v1/organisations/{id}/leave_requests`` with the real API's semantics
(exclusive ``updated_since``, inclusive ``submitted_from``/``submitted_to``
dates, ``page_index``/``item_per_page`` offset paging with a correct
``total_pages``). Fixtures are sanitized inline payloads; no network is ever
touched.
"""

import io
import json
import urllib.error
import urllib.parse
from collections.abc import Iterator, Mapping
from datetime import UTC, datetime, timedelta
from email.message import Message
from typing import Any

import pyarrow as pa
import pytest

from balt import ExtractWindow, StreamSpec, as_batch_reader
from balt.connectors.employment_hero import (
    EMPLOYEES_SPEC,
    LEAVE_REQUESTS_SPEC,
    EmploymentHeroConnector,
    EmploymentHeroSettings,
)
from balt.connectors.employment_hero.connector import EmploymentHeroAPIError
from balt.testing import assert_connector_contract

CLIENT_ID = "sanitized-client-id"
CLIENT_SECRET = "sanitized-client-secret"
REFRESH_TOKEN = "sanitized-refresh-token"
ORGANISATION_ID = "11111111-2222-3333-4444-555555555555"
ACCESS_TOKEN = "sanitized-access-token"
TOKEN_URL = "https://oauth.employmenthero.com/oauth2/token"
ENV_VARS = (
    "BALT_EMPLOYMENT_HERO_CLIENT_ID",
    "BALT_EMPLOYMENT_HERO_CLIENT_SECRET",
    "BALT_EMPLOYMENT_HERO_REFRESH_TOKEN",
    "BALT_EMPLOYMENT_HERO_ORGANISATION_ID",
)

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
    partition_column="event_date",
)


def make_employee(employee_id: str, updated_at: str | None, **overrides: Any) -> dict[str, Any]:
    """One sanitized employee payload covering every declared column; overrides inject drift."""
    employee: dict[str, Any] = {
        "id": employee_id,
        "account_email": f"{employee_id}@example.com",
        "first_name": "Ada",
        "last_name": "Lovelace",
        "middle_name": None,
        "known_as": None,
        "job_title": "Engineer",
        "country": "AU",
        "employing_entity": "Example Pty Ltd",
        "code": "EMP-1",
        "status": "active",
        "employment_type": "Full-time",
        "start_date": "2024-02-01T00:00:00+00:00",
        "termination_date": None,
        "updated_at": updated_at,
        # undeclared source fields: must never reach the emitted stream
        "avatar_url": "https://cdn.example.com/avatar.png",
        "teams": [{"id": "team-1", "name": "Group 1"}],
        "primary_manager": {"id": "mgr-1", "name": "Morgan Example"},
    }
    employee.update(overrides)
    return employee


def make_leave_request(request_id: str, created_at: str | None, **overrides: Any) -> dict[str, Any]:
    """One sanitized leave-request payload covering every declared column."""
    request: dict[str, Any] = {
        "id": request_id,
        "employee_id": "0139ebb7-6f3e-4bc0-954e-9e50614fccd1",
        "employee_name": "Alex Example",
        "leave_category_id": "c7d8e9f0-1a2b-4c3d-8e4f-5a6b7c8d9e0f",
        "leave_category_name": "Annual Leave",
        "status": "Approved",
        "comment": None,
        "reason": "Vacation",
        "unit_type": "hours",
        "total_hours": 8,
        "total_units": 8,
        "processed": True,
        "start_date": "2026-01-01T00:00:00+00:00",
        "end_date": "2026-01-01T00:00:00+00:00",
        "created_at": created_at,
        "updated_at": created_at,
        "edited_at": None,
        "processed_at": None,
        # undeclared source fields: must never reach the emitted stream
        "hours_per_day": [{"date": "2026-01-01", "hours": 7.6}],
        "approvers": [{"id": "mgr-1", "name": "Morgan Example"}],
    }
    request.update(overrides)
    return request


BOUNDARY_EMPLOYEES = [
    make_employee("e-0959", "2026-01-01T09:59:00Z"),
    make_employee("e-1000", "2026-01-01T10:00:00Z"),
    make_employee("e-1030", "2026-01-01T10:30:00Z"),
    make_employee("e-1159", "2026-01-01T11:59:59Z"),
    make_employee("e-1200", "2026-01-01T12:00:00Z"),
]
POPULATED_EMPLOYEES = BOUNDARY_EMPLOYEES  # 3 of the 5 fall inside WINDOW
BOUNDARY_LEAVES = [
    make_leave_request("l-1231", "2025-12-31T23:30:00+00:00"),  # passes the ±1-day pre-filter
    make_leave_request("l-0959", "2026-01-01T09:59:00+00:00"),
    make_leave_request("l-1000", "2026-01-01T10:00:00+00:00"),
    make_leave_request("l-1159", "2026-01-01T11:59:00+00:00"),
    make_leave_request("l-1200", "2026-01-01T12:00:00+00:00"),
]
POPULATED_LEAVES = BOUNDARY_LEAVES  # 2 of the 5 fall inside WINDOW

EMPLOYEES_MISSING_STATUS = [
    {key: value for key, value in record.items() if key != "status"}
    for record in POPULATED_EMPLOYEES
]
LEAVES_MISSING_UNIT_TYPE = [
    {key: value for key, value in record.items() if key != "unit_type"}
    for record in POPULATED_LEAVES
]


def _http_error(url: str, code: int, body: bytes, retry_after: str | None = None) -> urllib.error.HTTPError:
    headers = Message()
    if retry_after is not None:
        headers["Retry-After"] = retry_after
    return urllib.error.HTTPError(url, code, "Error", headers, io.BytesIO(body))


def _timestamp(value: str | None) -> datetime | None:
    """Server-side comparison of a record time; unparsable values pass through."""
    if value is None:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None  # the fake server passes it on; the client must reject it


class FakeTransport:
    """Canned Employment Hero API honoring the documented request semantics.

    The token endpoint always answers the refresh grant; data endpoints apply
    the documented server-side pre-filters (so out-of-window records beyond the
    pre-filter genuinely reach the client), slice pages of ``item_per_page``,
    and report an accurate ``total_pages``. Knobs inject HTTP/URL failures, raw
    bodies, an overstated ``total_pages`` (empty-page termination), or
    cross-page offset drift (de-duplication).
    """

    def __init__(
        self,
        employees: list[dict[str, Any]] | None = None,
        leave_requests: list[dict[str, Any]] | None = None,
        *,
        token_body: bytes | None = None,
        token_error_code: int | None = None,
        data_error_code: int | None = None,
        url_error: bool = False,
        raw_data_body: bytes | None = None,
        total_pages_override: int | None = None,
        duplicate_first: bool = False,
        duplicate_first_time: str | None = None,
    ) -> None:
        self.employees = employees if employees is not None else []
        self.leave_requests = leave_requests if leave_requests is not None else []
        self.token_body = token_body
        self.token_error_code = token_error_code
        self.data_error_code = data_error_code
        self.url_error = url_error
        self.raw_data_body = raw_data_body
        self.total_pages_override = total_pages_override
        self.duplicate_first = duplicate_first
        self.duplicate_first_time = duplicate_first_time
        self.calls: list[tuple[str, str, dict[str, str], bytes | None]] = []

    def __call__(self, method: str, url: str, headers: Mapping[str, str], body: bytes | None) -> bytes:
        self.calls.append((method, url, dict(headers), body))
        if self.url_error:
            raise urllib.error.URLError("name resolution failed")
        if url.startswith(TOKEN_URL):
            if self.token_error_code is not None:
                raise _http_error(url, self.token_error_code, b'{"error": "invalid_grant"}')
            if self.token_body is not None:
                return self.token_body
            token = {"access_token": ACCESS_TOKEN, "token_type": "Bearer", "expires_in": 900}
            return json.dumps(token).encode()
        if self.data_error_code is not None:
            code = self.data_error_code
            if code == 429:
                raise _http_error(
                    url, code, b'{"error": "rate limit exceeded"}', retry_after="30"
                )
            raise _http_error(url, code, b'{"error": "boom"}')
        if self.raw_data_body is not None:
            return self.raw_data_body
        return json.dumps(self._page(url)).encode()

    def _page(self, url: str) -> dict[str, Any]:
        parsed = urllib.parse.urlparse(url)
        query = urllib.parse.parse_qs(parsed.query)
        if parsed.path.endswith("/employees"):
            records = self._filtered_employees(query)
        else:
            records = self._filtered_leave_requests(query)
        page = int(query["page_index"][0])
        per_page = int(query["item_per_page"][0])
        total_pages = (len(records) + per_page - 1) // per_page
        if self.total_pages_override is not None:
            total_pages = self.total_pages_override
        chunk = records[(page - 1) * per_page : page * per_page]
        if page == 2 and self.duplicate_first and records:
            # offset drift: the first record shifted onto page 2 as well
            copied = dict(records[0])
            if self.duplicate_first_time is not None:
                copied["updated_at"] = self.duplicate_first_time
            chunk = [copied, *chunk]
        return {
            "data": {
                "items": chunk,
                "page_index": page,
                "item_per_page": per_page,
                "total_items": len(records),
                "total_pages": total_pages,
            }
        }

    def _filtered_employees(self, query: Mapping[str, list[str]]) -> list[dict[str, Any]]:
        records = self.employees
        if "updated_since" not in query:
            return list(records)
        since = datetime.fromisoformat(query["updated_since"][0])
        kept = []
        for record in records:
            updated = _timestamp(record.get("updated_at"))
            if updated is None or updated > since:  # "changed after" is exclusive
                kept.append(record)
        return kept

    def _filtered_leave_requests(self, query: Mapping[str, list[str]]) -> list[dict[str, Any]]:
        records = self.leave_requests
        if "submitted_from" not in query:
            return list(records)
        submitted_from = datetime.strptime(query["submitted_from"][0], "%Y-%m-%d").date()
        submitted_to = datetime.strptime(query["submitted_to"][0], "%Y-%m-%d").date()
        kept = []
        for record in records:
            created = _timestamp(record.get("created_at"))
            if created is None or submitted_from <= created.date() <= submitted_to:
                kept.append(record)
        return kept

    def data_calls(self) -> list[tuple[str, str, dict[str, str], bytes | None]]:
        return [call for call in self.calls if not call[1].startswith(TOKEN_URL)]


def _connector(transport: FakeTransport | None = None) -> EmploymentHeroConnector:
    return EmploymentHeroConnector(
        CLIENT_ID,
        CLIENT_SECRET,
        REFRESH_TOKEN,
        ORGANISATION_ID,
        transport=transport if transport is not None else FakeTransport(),
    )


def _rows_of(batches: Iterator[pa.RecordBatch] | list[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ENV_VARS:
        monkeypatch.delenv(name, raising=False)


# --- declarations and configuration (1.1, 1.2, 2.1) --------------------------


def test_streams_declares_both_fixed_specs() -> None:
    connector = _connector()
    assert connector.streams() == (EMPLOYEES_SPEC, LEAVE_REQUESTS_SPEC)
    assert [spec.name for spec in connector.streams()] == ["employees", "leave_requests"]
    for spec, time_field in ((EMPLOYEES_SPEC, "updated_at"), (LEAVE_REQUESTS_SPEC, "created_at")):
        assert spec.write_mode == "overwrite_partition"
        assert spec.partition_by == ("event_date",)
        assert spec.primary_key == ("id",)
        assert spec.schema.get_field_index(time_field) >= 0
        assert spec.schema.get_field_index("event_date") >= 0


def test_stream_spec_rejects_non_utc_timestamps() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(
            name="naive-ts",
            schema=pa.schema([pa.field("ts", pa.timestamp("us", tz="US/Eastern"))]),
        )


def test_stream_spec_rejects_unknown_partition_column() -> None:
    with pytest.raises(ValueError, match="not in schema"):
        StreamSpec(
            name="bad-partition",
            schema=pa.schema([pa.field("id", pa.string())]),
            partition_by=("event_date",),
        )


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_EMPLOYMENT_HERO_CLIENT_ID", "env-client-id")
    monkeypatch.setenv("BALT_EMPLOYMENT_HERO_CLIENT_SECRET", "env-client-secret")
    monkeypatch.setenv("BALT_EMPLOYMENT_HERO_REFRESH_TOKEN", "env-refresh-token")
    monkeypatch.setenv("BALT_EMPLOYMENT_HERO_ORGANISATION_ID", "env-org-id")
    settings = EmploymentHeroSettings()  # no connector arguments involved
    assert settings.client_id == "env-client-id"
    assert settings.client_secret == "env-client-secret"
    assert settings.refresh_token == "env-refresh-token"
    assert settings.organisation_id == "env-org-id"
    for field_name, variable in (
        ("client_id", "BALT_EMPLOYMENT_HERO_CLIENT_ID"),
        ("client_secret", "BALT_EMPLOYMENT_HERO_CLIENT_SECRET"),
        ("refresh_token", "BALT_EMPLOYMENT_HERO_REFRESH_TOKEN"),
        ("organisation_id", "BALT_EMPLOYMENT_HERO_ORGANISATION_ID"),
    ):
        description = EmploymentHeroSettings.model_fields[field_name].description or ""
        assert variable in description


def test_env_only_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_EMPLOYMENT_HERO_CLIENT_ID", "env-client-id")
    monkeypatch.setenv("BALT_EMPLOYMENT_HERO_CLIENT_SECRET", "env-client-secret")
    monkeypatch.setenv("BALT_EMPLOYMENT_HERO_REFRESH_TOKEN", "env-refresh-token")
    monkeypatch.setenv("BALT_EMPLOYMENT_HERO_ORGANISATION_ID", "env-org-id")
    transport = FakeTransport(POPULATED_EMPLOYEES, POPULATED_LEAVES)
    connector = EmploymentHeroConnector(transport=transport)
    list(connector.extract("employees", WINDOW))
    token_call = transport.calls[0]
    token_query = urllib.parse.parse_qs(urllib.parse.urlparse(token_call[1]).query)
    assert token_query["grant_type"] == ["refresh_token"]
    assert token_query["refresh_token"] == ["env-refresh-token"]
    assert token_call[3] is not None
    token_form = urllib.parse.parse_qs(token_call[3].decode())
    assert token_form["client_id"] == ["env-client-id"]
    assert "/organisations/env-org-id/employees" in transport.data_calls()[0][1]


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_EMPLOYMENT_HERO_CLIENT_ID", "env-client-id")
    monkeypatch.setenv("BALT_EMPLOYMENT_HERO_CLIENT_SECRET", "env-client-secret")
    monkeypatch.setenv("BALT_EMPLOYMENT_HERO_REFRESH_TOKEN", "env-refresh-token")
    monkeypatch.setenv("BALT_EMPLOYMENT_HERO_ORGANISATION_ID", "env-org-id")
    transport = FakeTransport(POPULATED_EMPLOYEES)
    connector = EmploymentHeroConnector(
        client_id="ctor-client-id",
        client_secret="ctor-client-secret",
        refresh_token="ctor-refresh-token",
        organisation_id="ctor-org-id",
        transport=transport,
    )
    list(connector.extract("employees", WINDOW))
    token_query = urllib.parse.parse_qs(urllib.parse.urlparse(transport.calls[0][1]).query)
    assert token_query["refresh_token"] == ["ctor-refresh-token"]
    request_body = transport.calls[0][3]
    assert request_body is not None
    token_form = urllib.parse.parse_qs(request_body.decode())
    assert token_form["client_id"] == ["ctor-client-id"]
    assert "/organisations/ctor-org-id/employees" in transport.data_calls()[0][1]


@pytest.mark.parametrize(
    "variable",
    [
        "BALT_EMPLOYMENT_HERO_CLIENT_ID",
        "BALT_EMPLOYMENT_HERO_CLIENT_SECRET",
        "BALT_EMPLOYMENT_HERO_REFRESH_TOKEN",
        "BALT_EMPLOYMENT_HERO_ORGANISATION_ID",
    ],
)
def test_missing_config_names_environment_variable(
    monkeypatch: pytest.MonkeyPatch, variable: str
) -> None:
    monkeypatch.setenv("BALT_EMPLOYMENT_HERO_CLIENT_ID", "env-client-id")
    monkeypatch.setenv("BALT_EMPLOYMENT_HERO_CLIENT_SECRET", "env-client-secret")
    monkeypatch.setenv("BALT_EMPLOYMENT_HERO_REFRESH_TOKEN", "env-refresh-token")
    monkeypatch.setenv("BALT_EMPLOYMENT_HERO_ORGANISATION_ID", "env-org-id")
    monkeypatch.delenv(variable)  # exactly one variable is missing: the error must name it
    connector = EmploymentHeroConnector(transport=FakeTransport())
    with pytest.raises(ValueError, match=variable):
        connector.extract("employees", WINDOW)


def test_missing_config_without_any_environment_names_every_variable() -> None:
    connector = EmploymentHeroConnector(transport=FakeTransport())
    with pytest.raises(ValueError) as excinfo:
        connector.extract("employees", WINDOW)
    for variable in ENV_VARS:
        assert variable in str(excinfo.value)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'employees'" in str(excinfo.value)
    assert "'leave_requests'" in str(excinfo.value)


# --- authentication and token exchange (2.1) ---------------------------------


def test_token_request_shape_and_order() -> None:
    transport = FakeTransport(POPULATED_EMPLOYEES, POPULATED_LEAVES)
    _connector(transport).extract("employees", WINDOW)
    method, url, headers, body = transport.calls[0]
    assert method == "POST"
    assert url.startswith(TOKEN_URL)
    query = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
    assert query["grant_type"] == ["refresh_token"]
    assert query["refresh_token"] == [REFRESH_TOKEN]
    assert headers["Content-Type"] == "application/x-www-form-urlencoded"
    assert body is not None
    form = urllib.parse.parse_qs(body.decode())
    assert form["client_id"] == [CLIENT_ID]
    assert form["client_secret"] == [CLIENT_SECRET]
    # every data request followed the token request and carries the bearer token
    for _method, data_url, data_headers, _body in transport.data_calls():
        assert data_url.startswith("https://api.employmenthero.com/api/v1/organisations/")
        assert data_headers["Authorization"] == f"Bearer {ACCESS_TOKEN}"


def test_token_response_without_access_token_raises_before_data_requests() -> None:
    transport = FakeTransport(token_body=b'{"token_type": "Bearer", "expires_in": 900}')
    with pytest.raises(ValueError, match="access_token"):
        _connector(transport).extract("employees", WINDOW)
    assert transport.data_calls() == []  # no data request was ever made


def test_token_failure_details_are_actionable() -> None:
    transport = FakeTransport(token_error_code=401)
    with pytest.raises(PermissionError, match=TOKEN_URL) as excinfo:
        _connector(transport).extract("employees", WINDOW)
    assert "401" in str(excinfo.value)
    assert isinstance(excinfo.value.__cause__, urllib.error.HTTPError)


# --- window semantics and query construction (2.2) ---------------------------


def test_employees_query_carries_widened_updated_since() -> None:
    transport = FakeTransport(POPULATED_EMPLOYEES)
    _connector(transport).extract("employees", WINDOW)
    url = transport.data_calls()[0][1]
    parsed = urllib.parse.urlparse(url)
    assert f"{parsed.scheme}://{parsed.netloc}{parsed.path}" == (
        f"https://api.employmenthero.com/api/v1/organisations/{ORGANISATION_ID}/employees"
    )
    query = urllib.parse.parse_qs(parsed.query)
    assert query["updated_since"] == ["2026-01-01T09:59:59+00:00"]  # start − 1 second
    assert query["page_index"] == ["1"]
    assert query["item_per_page"] == ["100"]


def test_leave_requests_query_carries_day_widened_submission_dates() -> None:
    transport = FakeTransport(leave_requests=POPULATED_LEAVES)
    _connector(transport).extract("leave_requests", WINDOW)
    url = transport.data_calls()[0][1]
    parsed = urllib.parse.urlparse(url)
    assert f"{parsed.scheme}://{parsed.netloc}{parsed.path}" == (
        f"https://api.employmenthero.com/api/v1/organisations/{ORGANISATION_ID}/leave_requests"
    )
    query = urllib.parse.parse_qs(parsed.query)
    assert query["submitted_from"] == ["2025-12-31"]  # window date − 1 day
    assert query["submitted_to"] == ["2026-01-02"]  # window date + 1 day
    assert query["page_index"] == ["1"]
    assert query["item_per_page"] == ["100"]


def test_half_open_window_filters_both_boundaries() -> None:
    rows = _rows_of(_connector(FakeTransport(POPULATED_EMPLOYEES)).extract("employees", WINDOW))
    assert [row["id"] for row in rows] == ["e-1000", "e-1030", "e-1159"]


def test_wider_prefilter_cannot_leak_records_into_result() -> None:
    # e-1200 passes the employees pre-filter and l-1231 passes the ±1-day
    # leave pre-filter, but both fall outside [start, end) client-side.
    employee_rows = _rows_of(
        _connector(FakeTransport(POPULATED_EMPLOYEES)).extract("employees", WINDOW)
    )
    leave_rows = _rows_of(
        _connector(FakeTransport(leave_requests=POPULATED_LEAVES)).extract("leave_requests", WINDOW)
    )
    assert "e-1200" not in [row["id"] for row in employee_rows]
    assert [row["id"] for row in leave_rows] == ["l-1000", "l-1159"]


def test_historical_window_is_independent_of_now() -> None:
    historical = ExtractWindow(
        start=datetime(2024, 3, 5, tzinfo=UTC), end=datetime(2024, 3, 6, tzinfo=UTC)
    )
    employees = [
        make_employee("e-old", "2024-03-05T12:00:00+00:00"),
        make_employee("e-new", "2026-01-01T10:30:00+00:00"),
    ]
    rows = _rows_of(_connector(FakeTransport(employees)).extract("employees", historical))
    assert [row["id"] for row in rows] == ["e-old"]


def test_pagination_stops_when_total_pages_reached() -> None:
    employees = [
        make_employee(f"e-{i:04d}", (WINDOW.start + timedelta(seconds=i)).isoformat())
        for i in range(250)
    ]
    transport = FakeTransport(employees)
    rows = _rows_of(_connector(transport).extract("employees", WINDOW))
    assert len(transport.data_calls()) == 3  # 100 + 100 + 50; page 4 never requested
    assert [row["id"] for row in rows] == [f"e-{i:04d}" for i in range(250)]


def test_pagination_stops_on_empty_page() -> None:
    employees = [make_employee("e-1", "2026-01-01T10:30:00+00:00")]
    transport = FakeTransport(employees, total_pages_override=9)
    rows = _rows_of(_connector(transport).extract("employees", WINDOW))
    assert len(transport.data_calls()) == 2  # page 2 is empty -> stop despite total_pages=9
    assert [row["id"] for row in rows] == ["e-1"]


def test_record_duplicated_across_pages_is_emitted_once_latest_time_wins() -> None:
    employees = [
        make_employee(f"e-{i:04d}", (WINDOW.start + timedelta(seconds=i)).isoformat())
        for i in range(101)
    ]
    transport = FakeTransport(
        employees, duplicate_first=True, duplicate_first_time="2026-01-01T10:45:00+00:00"
    )
    rows = _rows_of(_connector(transport).extract("employees", WINDOW))
    assert len(transport.data_calls()) == 2
    assert len(rows) == 101  # e-0000 emitted exactly once
    duplicated = next(row for row in rows if row["id"] == "e-0000")
    assert duplicated["updated_at"] == datetime(2026, 1, 1, 10, 45, tzinfo=UTC)  # later wins


def test_rows_sorted_by_time_then_id() -> None:
    employees = [
        make_employee("e-b", "2026-01-01T10:30:00+00:00"),
        make_employee("e-a", "2026-01-01T10:30:00+00:00"),
        make_employee("e-c", "2026-01-01T10:15:00+00:00"),
    ]
    rows = _rows_of(_connector(FakeTransport(employees)).extract("employees", WINDOW))
    assert [row["id"] for row in rows] == ["e-c", "e-a", "e-b"]


def test_event_date_derived_from_window_time_field() -> None:
    employee_rows = _rows_of(
        _connector(FakeTransport(POPULATED_EMPLOYEES)).extract("employees", WINDOW)
    )
    leave_rows = _rows_of(
        _connector(FakeTransport(leave_requests=POPULATED_LEAVES)).extract("leave_requests", WINDOW)
    )
    assert employee_rows and leave_rows
    for row in employee_rows:
        assert row["event_date"] == row["updated_at"].date()
    for row in leave_rows:
        assert row["event_date"] == row["created_at"].date()


def test_null_window_time_excludes_record() -> None:
    employees = [
        make_employee("e-null", None),
        make_employee("e-kept", "2026-01-01T10:30:00+00:00"),
    ]
    rows = _rows_of(_connector(FakeTransport(employees)).extract("employees", WINDOW))
    assert [row["id"] for row in rows] == ["e-kept"]


def test_unparsable_window_time_raises_naming_stream_and_field() -> None:
    employees = [make_employee("e-bad", "not-a-timestamp")]
    connector = _connector(FakeTransport(employees))
    with pytest.raises(ValueError, match="stream 'employees'.*'updated_at'"):
        connector.extract("employees", WINDOW)  # raises eagerly: zero batches emitted


def test_batches_flush_at_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.employment_hero.connector._BATCH_ROWS", 2)
    employees = [
        make_employee(f"e-{i}", (WINDOW.start + timedelta(minutes=i)).isoformat())
        for i in range(3)
    ]
    batches = list(_connector(FakeTransport(employees)).extract("employees", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 1]


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") ------


def test_1_populated_window_matches_spec() -> None:
    """Case 1 — populated window for both streams matching spec.schema."""
    transport = FakeTransport(POPULATED_EMPLOYEES, POPULATED_LEAVES)
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"employees": 3, "leave_requests": 2}


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    connector = _connector(FakeTransport([], []))
    assert list(connector.extract("employees", WINDOW)) == []
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"employees": 0, "leave_requests": 0}
    reader = as_batch_reader(EMPLOYEES_SPEC, connector.extract("employees", WINDOW))
    assert reader.schema.equals(EMPLOYEES_SPEC.schema, check_metadata=False)
    assert reader.read_all().num_rows == 0
    reader.close()


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    first = list(
        _connector(FakeTransport(POPULATED_EMPLOYEES, POPULATED_LEAVES)).extract(
            "employees", WINDOW
        )
    )
    second = list(
        _connector(FakeTransport(POPULATED_EMPLOYEES, POPULATED_LEAVES)).extract(
            "employees", WINDOW
        )
    )
    assert first and second
    assert pa.Table.from_batches(first).equals(pa.Table.from_batches(second))


@pytest.mark.parametrize(
    ("transport_kwargs", "expected", "needle"),
    [
        ({"raw_data_body": b"<html>not json</html>"}, ValueError, "not valid JSON"),
        ({"raw_data_body": b'{"message": "ok"}'}, ValueError, "no 'data' envelope"),
        ({"raw_data_body": b'{"data": {"total_items": 5}}'}, ValueError, "no 'data.items'"),
        ({"data_error_code": 500}, EmploymentHeroAPIError, "HTTP 500"),
        ({"data_error_code": 401}, PermissionError, "HTTP 401"),
        ({"data_error_code": 429}, EmploymentHeroAPIError, "HTTP 429"),
        ({"url_error": True}, ConnectionError, "name resolution failed"),
        ({"token_body": b'{"token_type": "Bearer"}'}, ValueError, "access_token"),
    ],
)
def test_4_error_handling_raises_with_zero_batches(
    transport_kwargs: dict[str, Any], expected: type[Exception], needle: str
) -> None:
    """Case 4 — failures raise actionable errors and emit zero batches."""
    transport = FakeTransport(POPULATED_EMPLOYEES, **transport_kwargs)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(expected, match=needle):
        emitted.extend(_connector(transport).extract("employees", WINDOW))
    assert emitted == []


def test_missing_config_is_error_handling_with_zero_batches() -> None:
    connector = EmploymentHeroConnector(transport=FakeTransport(POPULATED_EMPLOYEES))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="BALT_EMPLOYMENT_HERO_CLIENT_ID"):
        emitted.extend(connector.extract("employees", WINDOW))
    assert emitted == []


def test_rate_limited_response_is_actionable_and_not_retried() -> None:
    transport = FakeTransport(POPULATED_EMPLOYEES, data_error_code=429)
    connector = _connector(transport)
    with pytest.raises(EmploymentHeroAPIError) as excinfo:
        connector.extract("employees", WINDOW)
    message = str(excinfo.value)
    assert "429" in message
    assert "https://api.employmenthero.com" in message  # endpoint identified
    assert "rate limit exceeded" in message  # body error carried through
    assert "Retry-After: 30" in message
    assert len(transport.data_calls()) == 1  # no in-process retry


def test_connection_failure_is_chained() -> None:
    transport = FakeTransport(url_error=True)
    with pytest.raises(ConnectionError) as excinfo:
        _connector(transport).extract("employees", WINDOW)
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)


def test_5_schema_drift_extra_field_leaves_stream_unchanged() -> None:
    """Case 5a — a source field added after declaration is dropped, stream unchanged."""
    employee = make_employee(
        "e-1", "2026-01-01T10:30:00+00:00", freshly_added_field="ignored"
    )
    leave = make_leave_request(
        "l-1", "2026-01-01T10:30:00+00:00", freshly_added_field="ignored"
    )
    for stream in ("employees", "leave_requests"):
        transport = FakeTransport([employee], [leave])
        batches = list(_connector(transport).extract(stream, WINDOW))
        spec = EMPLOYEES_SPEC if stream == "employees" else LEAVE_REQUESTS_SPEC
        assert len(batches) == 1
        assert batches[0].schema.equals(spec.schema, check_metadata=False)
        assert "freshly_added_field" not in batches[0].schema.names
        assert "freshly_added_field" not in batches[0].to_pylist()[0]
    assert "teams" not in EMPLOYEES_SPEC.schema.names  # nested objects never flattened


@pytest.mark.parametrize(
    ("stream", "column", "employees", "leave_requests"),
    [
        ("employees", "status", EMPLOYEES_MISSING_STATUS, []),
        ("leave_requests", "unit_type", [], LEAVES_MISSING_UNIT_TYPE),
    ],
)
def test_5_schema_drift_missing_declared_column_raises_zero_batches(
    stream: str,
    column: str,
    employees: list[dict[str, Any]],
    leave_requests: list[dict[str, Any]],
) -> None:
    """Case 5b — a declared column missing from every record raises, never NULL-fills."""
    transport = FakeTransport(employees, leave_requests)
    connector = _connector(transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=f"stream '{stream}'.*'{column}'"):
        emitted.extend(connector.extract(stream, WINDOW))  # raises eagerly: zero batches
    assert emitted == []
