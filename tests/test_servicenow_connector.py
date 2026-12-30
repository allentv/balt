"""Unit tests for the ServiceNow connector: AGENTS.md's five mandated cases + API details.

All HTTP goes through ``_FakeTransport``, a canned implementation of
``GET /api/now/table/{table}`` with the real API's semantics (encoded-query
pre-filter, ``sysparm_*`` parameters, offset pagination, empty-page stop).
Fixtures are sanitized inline payloads; no network is ever touched.
"""

import base64
import io
import json
from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime
from email.message import Message
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit

import pyarrow as pa
import pytest

from balt.connectors.servicenow import (
    CHANGE_REQUEST_SPEC,
    INCIDENT_SPEC,
    SYS_USER_SPEC,
    ServiceNowAPIError,
    ServiceNowConnector,
    ServiceNowSettings,
)
from balt.connectors.servicenow import connector as connector_module
from balt.contracts import ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
    partition_column="event_date",
)


def _incident(sys_id: str, created_on: str, **overrides: Any) -> dict[str, Any]:
    """One sanitized incident payload as the Table API serializes it (all strings)."""
    record: dict[str, Any] = {
        "sys_id": sys_id,
        "number": "INC0010001",
        "state": "2",
        "priority": "3",
        "impact": "2",
        "urgency": "2",
        "severity": "3",
        "category": "software",
        "subcategory": "os",
        "short_description": "Sanitized incident summary",
        "description": "",
        "active": "true",
        "close_code": "",
        "caller_id": {"link": "https://acme.service-now.com/api/now/table/sys_user/x", "value": "caller-1"},
        "assignment_group": {"link": "https://acme.service-now.com/api/now/table/sys_user_group/g", "value": "grp-1"},
        "assigned_to": "",  # empty reference serialized as ""
        "opened_by": {"link": "https://acme.service-now.com/api/now/table/sys_user/y", "value": "opener-1"},
        "opened_at": created_on,
        "resolved_at": "",
        "closed_at": "",
        "sys_created_on": created_on,
        "sys_updated_on": created_on,
        "sys_tags": "sanitized",  # undeclared source field: must never reach the stream
    }
    record.update(overrides)
    return record


def _change(sys_id: str, created_on: str, **overrides: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "sys_id": sys_id,
        "number": "CHG0001001",
        "state": "3",
        "type": "normal",
        "risk": "low",
        "category": "software",
        "approval": "requested",
        "short_description": "Sanitized change summary",
        "description": "",
        "justification": "",
        "close_code": "",
        "assignment_group": {"link": "https://acme.service-now.com/api/now/table/sys_user_group/g", "value": "grp-1"},
        "assigned_to": "",
        "requested_by": {"link": "https://acme.service-now.com/api/now/table/sys_user/u", "value": "requester-1"},
        "closed_at": "",
        "sys_created_on": created_on,
        "sys_updated_on": created_on,
        "risk_assessment": "sanitized",  # undeclared source field
    }
    record.update(overrides)
    return record


def _user(sys_id: str, created_on: str, **overrides: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "sys_id": sys_id,
        "user_name": "ada.example",
        "name": "Ada Example",
        "email": "ada@example.test",
        "active": "true",
        "title": "Site Reliability Engineer",
        "department": "Engineering",
        "manager": {"link": "https://acme.service-now.com/api/now/table/sys_user/m", "value": "mgr-1"},
        "sys_created_on": created_on,
        "sys_updated_on": created_on,
        "phone": "sanitized",  # undeclared source field
    }
    record.update(overrides)
    return record


def _payload(records: list[dict[str, Any]]) -> bytes:
    return json.dumps({"result": records}).encode()


def _http_error(url: str, code: int, body: bytes = b"") -> HTTPError:
    return HTTPError(url, code, "error", Message(), io.BytesIO(body))


class _FakeTransport:
    """Records every request and replays canned per-table pages in order.

    A table's queue is exhausted once its pages run out; further requests get
    ``default`` (an empty ``result`` page), which terminates offset pagination
    exactly like the real API's end-of-results page.
    """

    def __init__(
        self,
        pages: dict[str, list[bytes | Exception]] | None = None,
        default: bytes | None = None,
    ) -> None:
        self.requests: list[dict[str, Any]] = []
        self._pages = {table: list(queue) for table, queue in (pages or {}).items()}
        self._default = _payload([]) if default is None else default

    def __call__(
        self, method: str, url: str, headers: Mapping[str, str], body: bytes | None
    ) -> bytes:
        self.requests.append(
            {"method": method, "url": url, "headers": dict(headers), "body": body}
        )
        table = url.split("/api/now/table/")[1].split("?")[0]
        queue = self._pages.get(table)
        if queue:
            page = queue.pop(0)
            if isinstance(page, Exception):
                raise page
            return page
        return self._default


def _connector(transport: _FakeTransport | None = None, **kwargs: Any) -> ServiceNowConnector:
    kwargs.setdefault("instance", "acme.service-now.com")
    kwargs.setdefault("username", "svc-balt")
    kwargs.setdefault("password", "sanitized-password")
    if transport is not None:
        kwargs["transport"] = transport
    return ServiceNowConnector(**kwargs)


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


def _offsets(transport: _FakeTransport) -> list[str]:
    return [
        parse_qs(urlsplit(request["url"]).query)["sysparm_offset"][0]
        for request in transport.requests
    ]


@pytest.fixture(autouse=True)
def _no_servicenow_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for variable in (
        "BALT_SERVICENOW_INSTANCE",
        "BALT_SERVICENOW_USERNAME",
        "BALT_SERVICENOW_PASSWORD",
    ):
        monkeypatch.delenv(variable, raising=False)


# --- configuration and streams ----------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SERVICENOW_INSTANCE", "env.service-now.com")
    monkeypatch.setenv("BALT_SERVICENOW_USERNAME", "env-user")
    monkeypatch.setenv("BALT_SERVICENOW_PASSWORD", "env-pass")
    settings = ServiceNowSettings()
    assert settings.instance == "env.service-now.com"
    assert settings.username == "env-user"
    assert settings.password == "env-pass"


def test_settings_descriptions_name_environment_variables() -> None:
    for field_name, variable in (
        ("instance", "BALT_SERVICENOW_INSTANCE"),
        ("username", "BALT_SERVICENOW_USERNAME"),
        ("password", "BALT_SERVICENOW_PASSWORD"),
    ):
        description = ServiceNowSettings.model_fields[field_name].description
        assert description is not None
        assert variable in description


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SERVICENOW_INSTANCE", "env.service-now.com")
    monkeypatch.setenv("BALT_SERVICENOW_USERNAME", "env-user")
    monkeypatch.setenv("BALT_SERVICENOW_PASSWORD", "env-pass")
    transport = _FakeTransport()
    ServiceNowConnector(transport=transport).extract("incident", WINDOW)
    request = transport.requests[0]
    assert request["url"].startswith("https://env.service-now.com/api/now/table/incident?")
    expected = base64.b64encode(b"env-user:env-pass").decode()
    assert request["headers"]["Authorization"] == f"Basic {expected}"


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SERVICENOW_INSTANCE", "env.service-now.com")
    monkeypatch.setenv("BALT_SERVICENOW_USERNAME", "env-user")
    monkeypatch.setenv("BALT_SERVICENOW_PASSWORD", "env-pass")
    transport = _FakeTransport()
    _connector(
        transport,
        instance="ctor.service-now.com",
        username="ctor-user",
        password="ctor-pass",
    ).extract("incident", WINDOW)
    request = transport.requests[0]
    assert request["url"].startswith("https://ctor.service-now.com/api/now/table/incident?")
    expected = base64.b64encode(b"ctor-user:ctor-pass").decode()
    assert request["headers"]["Authorization"] == f"Basic {expected}"


def test_missing_instance_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_SERVICENOW_INSTANCE"):
        _connector(_FakeTransport(), instance=None).extract("incident", WINDOW)


def test_missing_username_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_SERVICENOW_USERNAME"):
        _connector(_FakeTransport(), username=None).extract("incident", WINDOW)


def test_missing_password_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_SERVICENOW_PASSWORD"):
        _connector(_FakeTransport(), password=None).extract("incident", WINDOW)


def test_instance_normalization_strips_scheme_and_slash() -> None:
    transport = _FakeTransport()
    _connector(
        transport, instance="https://acme.service-now.com/"
    ).extract("incident", WINDOW)
    assert transport.requests[0]["url"].startswith(
        "https://acme.service-now.com/api/now/table/incident?"
    )


def test_streams_declare_exactly_three_fixed_specs() -> None:
    assert _connector().streams() == (INCIDENT_SPEC, CHANGE_REQUEST_SPEC, SYS_USER_SPEC)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match=r"unknown stream 'snc_cmdb'.*incident") as excinfo:
        _connector().extract("snc_cmdb", WINDOW)
    assert "change_request" in str(excinfo.value)
    assert "sys_user" in str(excinfo.value)


def test_stream_spec_rejects_non_utc_timestamp() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(
            name="bad",
            schema=pa.schema([pa.field("ts", pa.timestamp("us"))]),
            partition_by=("event_date",),
        )


def test_stream_spec_rejects_missing_partition_column() -> None:
    with pytest.raises(ValueError, match="not in schema"):
        StreamSpec(
            name="bad",
            schema=pa.schema([pa.field("a", pa.string())]),
            partition_by=("event_date",),
        )


# --- request shape: read-only GETs, projection, auth ------------------------


@pytest.mark.parametrize(
    ("stream", "spec"),
    [
        ("incident", INCIDENT_SPEC),
        ("change_request", CHANGE_REQUEST_SPEC),
        ("sys_user", SYS_USER_SPEC),
    ],
)
def test_query_string_construction(stream: str, spec: StreamSpec) -> None:
    transport = _FakeTransport()
    _connector(transport).extract(stream, WINDOW)
    request = transport.requests[0]
    assert request["method"] == "GET"
    assert f"/api/now/table/{stream}?" in request["url"]
    params = parse_qs(urlsplit(request["url"]).query)
    # Plain yyyy-MM-dd HH:mm:ss UTC bounds: floor on start, ceil on end, no Z.
    assert params["sysparm_query"] == [
        "sys_created_on>=2026-01-01 10:00:00"
        "^sys_created_on<2026-01-01 12:00:00"
        "^ORDERBYsys_created_on^ORDERBYsys_id"
    ]
    expected_fields = ",".join(name for name in spec.schema.names if name != "event_date")
    assert params["sysparm_fields"] == [expected_fields]
    assert params["sysparm_display_value"] == ["false"]
    assert params["sysparm_no_count"] == ["true"]
    assert params["sysparm_limit"] == ["1000"]
    assert params["sysparm_offset"] == ["0"]
    # The raw URL percent-encodes <, >, ^, and spaces.
    assert "%3C" in request["url"] and "%3E" in request["url"] and " " not in request["url"]


def test_query_bounds_floor_start_and_ceil_end() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, 10, 0, 0, 500_000, tzinfo=UTC),
        end=datetime(2026, 1, 1, 12, 0, 0, 500_000, tzinfo=UTC),
    )
    transport = _FakeTransport()
    _connector(transport).extract("incident", window)
    params = parse_qs(urlsplit(transport.requests[0]["url"]).query)
    assert params["sysparm_query"][0].startswith(
        "sys_created_on>=2026-01-01 10:00:00^sys_created_on<2026-01-01 12:00:01"
    )


def test_only_get_requests_against_table_api() -> None:
    transport = _FakeTransport(
        pages={
            "incident": [_payload([_incident("inc-1", "2026-01-01 10:30:00")])],
            "change_request": [_payload([_change("chg-1", "2026-01-01 10:30:00")])],
            "sys_user": [_payload([_user("usr-1", "2026-01-01 10:30:00")])],
        }
    )
    for stream in ("incident", "change_request", "sys_user"):
        _rows_of(_connector(transport).extract(stream, WINDOW))
    assert transport.requests
    for request in transport.requests:
        assert request["method"] == "GET"
        assert "/api/now/table/" in request["url"]
        assert request["body"] is None


def test_basic_auth_header_on_every_request() -> None:
    transport = _FakeTransport()
    _rows_of(_connector(transport).extract("incident", WINDOW))
    headers = transport.requests[0]["headers"]
    expected = base64.b64encode(b"svc-balt:sanitized-password").decode()
    assert headers["Authorization"] == f"Basic {expected}"
    assert headers["Accept"] == "application/json"


# --- window semantics and projection ----------------------------------------


def test_half_open_window_filters_boundary_records() -> None:
    records = [
        _incident("inc-before", "2026-01-01 09:59:59"),
        _incident("inc-at-start", "2026-01-01 10:00:00"),
        _incident("inc-near-end", "2026-01-01 11:59:59"),
        _incident("inc-at-end", "2026-01-01 12:00:00"),
    ]
    transport = _FakeTransport(pages={"incident": [_payload(records)]})
    rows = _rows_of(_connector(transport).extract("incident", WINDOW))
    assert [row["sys_id"] for row in rows] == ["inc-at-start", "inc-near-end"]


def test_null_window_time_excludes_record() -> None:
    records = [
        _incident("inc-null", ""),
        _incident("inc-ok", "2026-01-01 10:30:00"),
    ]
    transport = _FakeTransport(pages={"incident": [_payload(records)]})
    rows = _rows_of(_connector(transport).extract("incident", WINDOW))
    assert [row["sys_id"] for row in rows] == ["inc-ok"]


def test_reference_scalar_and_timestamp_normalization() -> None:
    record = _incident(
        "inc-1",
        "2026-01-01 10:30:00",
        active=True,  # JSON bool -> ServiceNow string form
        priority=3,  # JSON number -> string
        caller_id={"link": "https://acme.service-now.com/x", "value": "caller-9"},
    )
    transport = _FakeTransport(pages={"incident": [_payload([record])]})
    row = _rows_of(_connector(transport).extract("incident", WINDOW))[0]
    assert row["active"] == "true"
    assert row["priority"] == "3"
    assert row["caller_id"] == "caller-9"
    assert row["assigned_to"] == ""  # empty reference string passes through
    assert row["resolved_at"] is None  # empty nullable timestamp -> NULL
    assert row["closed_at"] is None
    assert row["sys_created_on"] == datetime(2026, 1, 1, 10, 30, tzinfo=UTC)
    assert row["event_date"] == date(2026, 1, 1)
    assert "sys_tags" not in row  # undeclared source field dropped


def test_unparsable_timestamp_raises_naming_stream_and_column() -> None:
    for bad_value in (12345, "not-a-timestamp"):
        record = _incident("inc-bad", "2026-01-01 10:30:00", closed_at=bad_value)
        transport = _FakeTransport(pages={"incident": [_payload([record])]})
        emitted: list[pa.RecordBatch] = []
        with pytest.raises(ValueError, match=r"stream 'incident'.*'closed_at'"):
            for batch in _connector(transport).extract("incident", WINDOW):
                emitted.append(batch)
        assert emitted == []


# --- pagination and batching -------------------------------------------------


def test_short_page_continues_until_empty_page() -> None:
    records = [
        _incident("inc-1", "2026-01-01 10:10:00"),
        _incident("inc-2", "2026-01-01 10:20:00"),
        _incident("inc-3", "2026-01-01 10:30:00"),
    ]
    transport = _FakeTransport(
        pages={"incident": [_payload(records[:2]), _payload(records[2:])]}
    )
    rows = _rows_of(_connector(transport).extract("incident", WINDOW))
    assert [row["sys_id"] for row in rows] == ["inc-1", "inc-2", "inc-3"]
    # The offset advances by the requested page size even after a short page,
    # and pagination stops only on the empty third page.
    assert _offsets(transport) == ["0", "1000", "2000"]
    assert len(transport.requests) == 3


def test_empty_first_page_stops_after_one_request() -> None:
    transport = _FakeTransport(pages={"incident": [_payload([])]})
    rows = _rows_of(_connector(transport).extract("incident", WINDOW))
    assert rows == []
    assert len(transport.requests) == 1


def test_rerun_after_failed_extract_restarts_at_offset_zero() -> None:
    records = [
        _incident("inc-1", "2026-01-01 10:10:00"),
        _incident("inc-2", "2026-01-01 10:20:00"),
    ]
    failing = _FakeTransport(
        pages={"incident": [_payload(records), URLError("connection reset")]}
    )
    with pytest.raises(ConnectionError, match="could not be reached"):
        _connector(failing).extract("incident", WINDOW)
    assert _offsets(failing) == ["0", "1000"]

    retried = _FakeTransport(pages={"incident": [_payload(records)]})
    rows = _rows_of(_connector(retried).extract("incident", WINDOW))
    assert [row["sys_id"] for row in rows] == ["inc-1", "inc-2"]
    assert _offsets(retried)[0] == "0"


def test_batches_flush_at_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(connector_module, "_BATCH_ROWS", 2)
    records = [
        _incident(f"inc-{index}", f"2026-01-01 10:0{index}:00") for index in range(5)
    ]
    transport = _FakeTransport(pages={"incident": [_payload(records)]})
    batches = list(_connector(transport).extract("incident", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(INCIDENT_SPEC.schema, check_metadata=False)


# --- failure translation (no in-process retry) --------------------------------


def test_401_raises_actionable_error_with_zero_batches() -> None:
    url = "https://acme.service-now.com/api/now/table/incident?x=1"
    transport = _FakeTransport(
        pages={"incident": [_http_error(url, 401, b'{"detail": "User not authenticated"}')]}
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ServiceNowAPIError, match="HTTP 401") as excinfo:
        for batch in _connector(transport).extract("incident", WINDOW):
            emitted.append(batch)
    assert emitted == []
    message = str(excinfo.value)
    assert "BALT_SERVICENOW_USERNAME" in message
    assert "BALT_SERVICENOW_PASSWORD" in message
    assert "/api/now/table/incident" in message


def test_403_names_roles_and_access_policies() -> None:
    url = "https://acme.service-now.com/api/now/table/incident?x=1"
    transport = _FakeTransport(pages={"incident": [_http_error(url, 403, b"ACL")]})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ServiceNowAPIError, match="HTTP 403.*read roles"):
        for batch in _connector(transport).extract("incident", WINDOW):
            emitted.append(batch)
    assert emitted == []


def test_503_names_endpoint_and_status_without_retry() -> None:
    url = "https://acme.service-now.com/api/now/table/incident?x=1"
    transport = _FakeTransport(pages={"incident": [_http_error(url, 503, b"unavailable")]})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ServiceNowAPIError, match="HTTP 503"):
        for batch in _connector(transport).extract("incident", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert len(transport.requests) == 1  # no in-process retry


def test_connection_failure_chains_original_error() -> None:
    transport = _FakeTransport(
        pages={"incident": [URLError("connection refused")]}
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="could not be reached") as excinfo:
        for batch in _connector(transport).extract("incident", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert isinstance(excinfo.value.__cause__, URLError)
    assert excinfo.value.__cause__.reason == "connection refused"  # type: ignore[union-attr]


@pytest.mark.parametrize(
    ("body", "needle"),
    [
        (b"<html>gateway error</html>", "not valid JSON"),
        (b'{"result": {"a": 1}}', "array 'result' member"),
        (b'"just a string"', "array 'result' member"),
    ],
)
def test_malformed_response_raises_with_zero_batches(body: bytes, needle: str) -> None:
    transport = _FakeTransport(default=body)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=needle):
        for batch in _connector(transport).extract("incident", WINDOW):
            emitted.append(batch)
    assert emitted == []


def test_missing_config_raises_with_zero_batches() -> None:
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="BALT_SERVICENOW_INSTANCE"):
        for batch in ServiceNowConnector(transport=_FakeTransport()).extract("incident", WINDOW):
            emitted.append(batch)
    assert emitted == []


# --- schema drift ------------------------------------------------------------


def test_extra_source_field_leaves_stream_unchanged() -> None:
    record = _incident("inc-1", "2026-01-01 10:30:00", some_new_field="added-later")
    transport = _FakeTransport(pages={"incident": [_payload([record])]})
    batches = list(_connector(transport).extract("incident", WINDOW))
    assert batches[0].num_rows == 1
    assert "some_new_field" not in batches[0].schema.names
    assert "sys_tags" not in batches[0].schema.names
    assert batches[0].schema.equals(INCIDENT_SPEC.schema, check_metadata=False)


def test_missing_declared_column_raises_with_zero_batches() -> None:
    record = _incident("inc-1", "2026-01-01 10:30:00")
    del record["short_description"]  # ACL-hidden / renamed / dropped server-side
    transport = _FakeTransport(pages={"incident": [_payload([record])]})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(
        ValueError, match=r"stream 'incident'.*'short_description'.*missing"
    ):
        for batch in _connector(transport).extract("incident", WINDOW):
            emitted.append(batch)
    assert emitted == []


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") -----


def test_1_populated_window_matches_spec_for_all_streams() -> None:
    """Case 1 — populated window matching spec.schema (all three streams)."""
    transport = _FakeTransport(
        pages={
            "incident": [
                _payload(
                    [
                        _incident("inc-3", "2026-01-01 11:00:00"),
                        _incident("inc-1", "2026-01-01 10:00:00"),
                        _incident("inc-4", "2026-01-01 11:59:59"),
                        _incident("inc-2", "2026-01-01 10:30:00"),
                    ]
                )
            ],
            "change_request": [
                _payload(
                    [
                        _change("chg-2", "2026-01-01 11:15:00"),
                        _change("chg-1", "2026-01-01 10:15:00"),
                    ]
                )
            ],
            "sys_user": [
                _payload(
                    [
                        _user("usr-2", "2026-01-01 10:45:00"),
                        _user("usr-1", "2026-01-01 10:05:00"),
                    ]
                )
            ],
        }
    )
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"incident": 4, "change_request": 2, "sys_user": 2}


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    transport = _FakeTransport()  # every stream answers an empty result page
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"incident": 0, "change_request": 0, "sys_user": 0}
    assert len(transport.requests) == 3  # one request per stream, then stop


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    def run() -> tuple[list[list[dict[str, Any]]], list[str]]:
        transport = _FakeTransport(
            pages={
                "incident": [
                    _payload(
                        [
                            _incident("inc-2", "2026-01-01 10:30:00"),
                            _incident("inc-4", "2026-01-01 11:59:59"),
                            _incident("inc-1", "2026-01-01 10:00:00"),
                            _incident("inc-3", "2026-01-01 11:00:00"),
                        ]
                    )
                ]
            }
        )
        batches = list(_connector(transport).extract("incident", WINDOW))
        return [batch.to_pylist() for batch in batches], [
            row["sys_id"] for batch in batches for row in batch.to_pylist()
        ]

    first_rows, first_ids = run()
    second_rows, second_ids = run()
    assert first_rows == second_rows
    assert first_ids == second_ids
    # Deterministic (sys_created_on, sys_id) order regardless of payload order.
    assert first_ids == ["inc-1", "inc-2", "inc-3", "inc-4"]


@pytest.mark.parametrize(
    "failure",
    ["missing-config", "http-401", "http-503", "malformed-json"],
)
def test_4_error_handling_raises_with_zero_batches(failure: str) -> None:
    """Case 4 — config/HTTP/payload failures raise before any batch is emitted."""
    emitted: list[pa.RecordBatch] = []
    if failure == "missing-config":
        connector = ServiceNowConnector(transport=_FakeTransport())
        expected: type[Exception] = ValueError
        match = "BALT_SERVICENOW_INSTANCE"
    else:
        if failure == "http-401":
            page: bytes | Exception = _http_error(
                "https://acme.service-now.com/api/now/table/incident?x=1", 401, b"denied"
            )
            expected = ServiceNowAPIError
            match = "HTTP 401"
        elif failure == "http-503":
            page = _http_error(
                "https://acme.service-now.com/api/now/table/incident?x=1", 503, b"unavailable"
            )
            expected = ServiceNowAPIError
            match = "HTTP 503"
        else:
            page = b"<html>not json</html>"
            expected = ValueError
            match = "not valid JSON"
        connector = _connector(_FakeTransport(pages={"incident": [page]}))
    with pytest.raises(expected, match=match):
        for batch in connector.extract("incident", WINDOW):
            emitted.append(batch)
    assert emitted == []


def test_5_schema_drift_extra_field_unchanged_missing_field_raises() -> None:
    """Case 5 — extra source field is dropped; missing declared column raises."""
    extra = _incident("inc-extra", "2026-01-01 10:30:00", brand_new_field="x")
    transport = _FakeTransport(pages={"incident": [_payload([extra])]})
    batches = list(_connector(transport).extract("incident", WINDOW))
    assert "brand_new_field" not in batches[0].schema.names
    assert batches[0].schema.equals(INCIDENT_SPEC.schema, check_metadata=False)

    missing = _incident("inc-missing", "2026-01-01 10:30:00")
    del missing["assigned_to"]
    transport = _FakeTransport(pages={"incident": [_payload([missing])]})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=r"stream 'incident'.*'assigned_to'.*missing"):
        for batch in _connector(transport).extract("incident", WINDOW):
            emitted.append(batch)
    assert emitted == []
