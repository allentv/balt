"""Unit tests for the Workday connector: AGENTS.md's five mandated cases.

All HTTP goes through ``_FakeTransport``, a canned implementation of the RaaS
report endpoint: one ``Report_Entry`` body per request, HTTP Basic auth
checked against the configured ISU credentials, no pagination (Workday
returns the whole report in one response). Fixtures are sanitized inline
payloads; no network is ever touched.
"""

import base64
import json
import urllib.error
from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime
from typing import Any

import pyarrow as pa
import pytest

from balt import ExtractWindow, StreamSpec, as_batch_reader
from balt.connectors.workday import (
    WORKERS_SPEC,
    TransportResponse,
    WorkdayAPIError,
    WorkdayConnector,
    WorkdaySettings,
)
from balt.testing import assert_connector_contract

REPORT_URL = "https://wd-tenant.example.com/tenant/isu/Worker_Hires"
USERNAME = "ISU_balt@example"
PASSWORD = "sanitized-isu-password"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
    partition_column="event_date",
)


def make_entry(
    hire_date: str | None = "2026-01-01T10:30:00+00:00", **overrides: Any
) -> dict[str, Any]:
    """One sanitized report row; ``overrides`` inject extras, nulls, or replacements."""
    entry: dict[str, Any] = {
        "Employee_ID": "E-0001",
        "Legal_First_Name": "Ada",
        "Legal_Last_Name": "Lovelace",
        "Hire_Date": hire_date,
        "Worker_Status": "Active",
        "Business_Title": "Data Engineer",
        # undeclared source fields: must never reach the emitted stream
        "National_ID": "XXX-XX-1234",
        "Cost_Center": {"name": "Engineering", "id": "CC-1"},
    }
    entry.update(overrides)
    return entry


BOUNDARY_ENTRIES = [
    make_entry("2026-01-01T09:59:00+00:00", Employee_ID="E-0959"),
    make_entry("2026-01-01T10:00:00+00:00", Employee_ID="E-1000"),
    make_entry("2026-01-01T11:59:00+00:00", Employee_ID="E-1159"),
    make_entry("2026-01-01T12:00:00+00:00", Employee_ID="E-1200"),
]

#: The boundary rows inside WINDOW, projected onto WORKERS_SCHEMA in emit order.
EXPECTED_ROWS: list[dict[str, Any]] = [
    {
        "Employee_ID": "E-1000",
        "Legal_First_Name": "Ada",
        "Legal_Last_Name": "Lovelace",
        "Hire_Date": datetime(2026, 1, 1, 10, 0, tzinfo=UTC),
        "Worker_Status": "Active",
        "Business_Title": "Data Engineer",
        "event_date": date(2026, 1, 1),
    },
    {
        "Employee_ID": "E-1159",
        "Legal_First_Name": "Ada",
        "Legal_Last_Name": "Lovelace",
        "Hire_Date": datetime(2026, 1, 1, 11, 59, tzinfo=UTC),
        "Worker_Status": "Active",
        "Business_Title": "Data Engineer",
        "event_date": date(2026, 1, 1),
    },
]


class _FakeTransport:
    """Records every call; replays a canned report body (or raises) per call."""

    def __init__(
        self,
        entries: list[dict[str, Any]] | None = None,
        *,
        status: int = 200,
        body: str | None = None,
        error: Exception | None = None,
    ) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self._status = status
        self._body = body if body is not None else json.dumps({"Report_Entry": entries or []})
        self._error = error

    def __call__(self, url: str, headers: Mapping[str, str]) -> TransportResponse:
        self.calls.append((url, dict(headers)))
        if self._error is not None:
            raise self._error
        return TransportResponse(status=self._status, body=self._body)


def _connector(transport: _FakeTransport | None = None) -> WorkdayConnector:
    return WorkdayConnector(
        REPORT_URL,
        USERNAME,
        PASSWORD,
        transport=transport if transport is not None else _FakeTransport(),
    )


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


def _basic(user: str, password: str) -> str:
    raw = base64.b64encode(f"{user}:{password}".encode()).decode("ascii")
    return f"Basic {raw}"


@pytest.fixture(autouse=True)
def _no_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "BALT_WORKDAY_REPORT_URL",
        "BALT_WORKDAY_USERNAME",
        "BALT_WORKDAY_PASSWORD",
    ):
        monkeypatch.delenv(name, raising=False)


# --- declarations and configuration (1.1, 1.2, 2.1) --------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_WORKDAY_REPORT_URL", REPORT_URL)
    monkeypatch.setenv("BALT_WORKDAY_USERNAME", "env-user")
    monkeypatch.setenv("BALT_WORKDAY_PASSWORD", "env-pass")
    settings = WorkdaySettings()  # no connector arguments involved
    assert settings.report_url == REPORT_URL
    assert settings.username == "env-user"
    assert settings.password == "env-pass"
    for field_name, variable in (
        ("report_url", "BALT_WORKDAY_REPORT_URL"),
        ("username", "BALT_WORKDAY_USERNAME"),
        ("password", "BALT_WORKDAY_PASSWORD"),
    ):
        description = WorkdaySettings.model_fields[field_name].description or ""
        assert variable in description


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_WORKDAY_REPORT_URL", REPORT_URL)
    monkeypatch.setenv("BALT_WORKDAY_USERNAME", "ISU_env@example")
    monkeypatch.setenv("BALT_WORKDAY_PASSWORD", "env-password")
    transport = _FakeTransport([make_entry()])
    next(WorkdayConnector(transport=transport).extract("workers", WINDOW))
    url, headers = transport.calls[0]
    assert url == REPORT_URL + "?format=json"
    assert headers["Authorization"] == _basic("ISU_env@example", "env-password")


def test_constructor_config_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_WORKDAY_REPORT_URL", "https://env.example.com/env_report")
    monkeypatch.setenv("BALT_WORKDAY_USERNAME", "ISU_env@example")
    monkeypatch.setenv("BALT_WORKDAY_PASSWORD", "env-password")
    transport = _FakeTransport([make_entry()])
    connector = WorkdayConnector(REPORT_URL, USERNAME, PASSWORD, transport=transport)
    list(connector.extract("workers", WINDOW))
    url, headers = transport.calls[0]
    assert url.startswith(REPORT_URL)  # ctor report_url wins over the env URL
    assert headers["Authorization"] == _basic(USERNAME, PASSWORD)


@pytest.mark.parametrize(
    ("config", "missing"),
    [
        ({"username": USERNAME, "password": PASSWORD}, "BALT_WORKDAY_REPORT_URL"),
        ({"report_url": REPORT_URL, "password": PASSWORD}, "BALT_WORKDAY_USERNAME"),
        ({"report_url": REPORT_URL, "username": USERNAME}, "BALT_WORKDAY_PASSWORD"),
    ],
)
def test_missing_config_names_environment_variable(
    config: dict[str, str], missing: str
) -> None:
    connector = WorkdayConnector(**config, transport=_FakeTransport())
    with pytest.raises(ValueError, match=missing):
        connector.extract("workers", WINDOW)


@pytest.mark.parametrize(
    "report_url",
    ["http://insecure.example.com/report", "insecure.example.com/report"],
)
def test_non_https_report_url_rejected_naming_env_var(report_url: str) -> None:
    connector = WorkdayConnector(
        report_url, USERNAME, PASSWORD, transport=_FakeTransport()
    )
    with pytest.raises(ValueError, match="BALT_WORKDAY_REPORT_URL"):
        connector.extract("workers", WINDOW)


def test_streams_declares_exactly_workers_spec() -> None:
    assert WorkdayConnector().streams() == (WORKERS_SPEC,)
    assert WORKERS_SPEC.partition_by == ("event_date",)
    assert WORKERS_SPEC.write_mode == "overwrite_partition"
    assert WORKERS_SPEC.schema.get_field_index("event_date") >= 0


def test_stream_spec_rejects_non_utc_timestamps() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(
            name="naive-hire",
            schema=pa.schema([pa.field("Hire_Date", pa.timestamp("us"))]),
        )


def test_stream_spec_rejects_unknown_partition_column() -> None:
    with pytest.raises(ValueError, match="not in schema"):
        StreamSpec(
            name="bad-partition",
            schema=pa.schema([pa.field("id", pa.string())]),
            partition_by=("event_date",),
        )


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("positions", WINDOW)
    assert "'workers'" in str(excinfo.value)


# --- request construction (2.1) ----------------------------------------------


def test_request_uses_report_url_with_format_json() -> None:
    transport = _FakeTransport([make_entry()])
    list(_connector(transport).extract("workers", WINDOW))
    url, headers = transport.calls[0]
    assert url == REPORT_URL + "?format=json"
    assert headers["Authorization"] == _basic(USERNAME, PASSWORD)
    assert headers["Accept"] == "application/json"


def test_format_json_appended_preserving_prompt_query() -> None:
    configured = REPORT_URL + "?Organization%21WID=abc123&Include_Subordinate=1"
    transport = _FakeTransport([make_entry()])
    connector = WorkdayConnector(configured, USERNAME, PASSWORD, transport=transport)
    list(connector.extract("workers", WINDOW))
    url = transport.calls[0][0]
    assert url.startswith(configured)  # raw prompt bytes preserved, then format appended
    assert url.endswith("&format=json")


def test_existing_format_json_not_duplicated() -> None:
    configured = REPORT_URL + "?format=json&Prompt%21WID=1"
    transport = _FakeTransport([make_entry()])
    connector = WorkdayConnector(configured, USERNAME, PASSWORD, transport=transport)
    list(connector.extract("workers", WINDOW))
    assert transport.calls[0][0] == configured


def test_stale_format_parameter_replaced() -> None:
    configured = REPORT_URL + "?format=csv&Prompt%21WID=1"
    transport = _FakeTransport([make_entry()])
    connector = WorkdayConnector(configured, USERNAME, PASSWORD, transport=transport)
    list(connector.extract("workers", WINDOW))
    url = transport.calls[0][0]
    assert "format=csv" not in url
    assert url.endswith("&format=json")


def test_transport_failure_raises_chained_connection_error() -> None:
    transport = _FakeTransport(error=urllib.error.URLError("name resolution failed"))
    with pytest.raises(ConnectionError, match="name resolution failed") as excinfo:
        _connector(transport).extract("workers", WINDOW)
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)


def test_401_raises_actionable_authentication_error() -> None:
    transport = _FakeTransport(status=401, body="Unauthorized")
    with pytest.raises(WorkdayAPIError) as excinfo:
        _connector(transport).extract("workers", WINDOW)
    message = str(excinfo.value)
    assert "HTTP 401" in message
    assert transport.calls[0][0] in message  # endpoint
    assert "credential" in message.lower()  # usual causes
    assert len(transport.calls) == 1  # no in-process retry


def test_403_raises_actionable_authorization_error() -> None:
    transport = _FakeTransport(status=403, body="Forbidden")
    with pytest.raises(WorkdayAPIError) as excinfo:
        _connector(transport).extract("workers", WINDOW)
    message = str(excinfo.value)
    assert "HTTP 403" in message
    assert "authorization" in message
    assert transport.calls[0][0] in message
    assert len(transport.calls) == 1


def test_500_includes_endpoint_status_and_snippet_without_retry() -> None:
    transport = _FakeTransport(status=500, body="upstream exploded")
    with pytest.raises(WorkdayAPIError) as excinfo:
        _connector(transport).extract("workers", WINDOW)
    message = str(excinfo.value)
    assert "HTTP 500" in message
    assert transport.calls[0][0] in message
    assert "upstream exploded" in message
    assert len(transport.calls) == 1  # no in-process retry


# --- window semantics and parsing (2.2) --------------------------------------


def test_half_open_window_filters_both_boundaries() -> None:
    rows = _rows_of(_connector(_FakeTransport(BOUNDARY_ENTRIES)).extract("workers", WINDOW))
    assert [row["Employee_ID"] for row in rows] == ["E-1000", "E-1159"]
    assert rows == EXPECTED_ROWS


def test_historical_window_is_independent_of_now() -> None:
    historical = ExtractWindow(
        start=datetime(2024, 3, 5, tzinfo=UTC), end=datetime(2024, 3, 6, tzinfo=UTC)
    )
    entries = [
        make_entry("2024-03-05T12:00:00+00:00", Employee_ID="E-old"),
        make_entry("2024-03-06T12:00:00+00:00", Employee_ID="E-next-day"),
        make_entry("2026-01-01T10:30:00+00:00", Employee_ID="E-current"),
    ]
    rows = _rows_of(_connector(_FakeTransport(entries)).extract("workers", historical))
    assert [row["Employee_ID"] for row in rows] == ["E-old"]


def test_null_or_absent_hire_date_excludes_row() -> None:
    absent = make_entry("2026-01-01T10:45:00+00:00", Employee_ID="E-absent")
    del absent["Hire_Date"]
    entries = [
        make_entry("2026-01-01T10:30:00+00:00", Employee_ID="E-valid"),
        make_entry(None, Employee_ID="E-null"),
        absent,
    ]
    rows = _rows_of(_connector(_FakeTransport(entries)).extract("workers", WINDOW))
    assert [row["Employee_ID"] for row in rows] == ["E-valid"]


def test_date_only_hire_date_lands_at_midnight_utc() -> None:
    day = ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 2, tzinfo=UTC),
        partition_column="event_date",
    )
    entries = [make_entry("2026-01-01", Employee_ID="E-day")]
    rows = _rows_of(_connector(_FakeTransport(entries)).extract("workers", day))
    assert rows[0]["Hire_Date"] == datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    assert rows[0]["event_date"] == date(2026, 1, 1)


@pytest.mark.parametrize("bad_value", ["not-a-date", 20260101])
def test_unparsable_hire_date_raises_naming_stream_and_column(bad_value: Any) -> None:
    entries = [make_entry("2026-01-01T10:30:00+00:00"), make_entry(bad_value)]
    transport = _FakeTransport(entries)
    with pytest.raises(ValueError, match="Hire_Date") as excinfo:
        _connector(transport).extract("workers", WINDOW)
    assert "'workers'" in str(excinfo.value)


def test_rows_sorted_by_hire_date_then_employee_id() -> None:
    entries = [
        make_entry("2026-01-01T11:00:00+00:00", Employee_ID="E-2"),
        make_entry("2026-01-01T10:15:00+00:00", Employee_ID="E-9"),
        make_entry("2026-01-01T10:15:00+00:00", Employee_ID="E-1"),
        make_entry("2026-01-01T11:30:00+00:00", Employee_ID="E-7"),
    ]
    rows = _rows_of(_connector(_FakeTransport(entries)).extract("workers", WINDOW))
    assert [row["Employee_ID"] for row in rows] == ["E-1", "E-9", "E-2", "E-7"]


def test_batching_slices_at_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.workday.connector._BATCH_ROWS", 2)
    entries = [
        make_entry(f"2026-01-01T10:{minute:02d}:00+00:00", Employee_ID=f"E-{minute}")
        for minute in range(5)
    ]
    batches = list(_connector(_FakeTransport(entries)).extract("workers", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    assert sum(batch.num_rows for batch in batches) == 5


def test_extra_source_fields_are_dropped() -> None:
    entry = make_entry()
    entry["Freshly_Added_Field"] = "ignored"
    batches = list(_connector(_FakeTransport([entry])).extract("workers", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(WORKERS_SPEC.schema, check_metadata=False)
    row = batches[0].to_pylist()[0]
    assert set(row) == set(WORKERS_SPEC.schema.names)
    assert "Freshly_Added_Field" not in row
    assert "National_ID" not in row
    assert "Cost_Center" not in row


def test_nested_value_in_scalar_column_raises() -> None:
    entries = [make_entry(Business_Title={"title": "Engineer"})]
    transport = _FakeTransport(entries)
    with pytest.raises(ValueError, match="Business_Title") as excinfo:
        _connector(transport).extract("workers", WINDOW)
    assert "'workers'" in str(excinfo.value)


def test_absent_non_time_column_emits_null() -> None:
    sparse = make_entry("2026-01-01T11:00:00+00:00", Employee_ID="E-sparse")
    del sparse["Business_Title"]
    entries = [make_entry("2026-01-01T10:30:00+00:00", Employee_ID="E-full"), sparse]
    rows = {row["Employee_ID"]: row for row in _rows_of(
        _connector(_FakeTransport(entries)).extract("workers", WINDOW)
    )}
    assert rows["E-full"]["Business_Title"] == "Data Engineer"
    assert rows["E-sparse"]["Business_Title"] is None


def test_declared_column_missing_from_every_row_raises_zero_batches() -> None:
    entries = [make_entry("2026-01-01T10:30:00+00:00")]
    del entries[0]["Business_Title"]
    transport = _FakeTransport(entries)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="Business_Title") as excinfo:
        emitted.extend(_connector(transport).extract("workers", WINDOW))
    assert "'workers'" in str(excinfo.value)
    assert emitted == []


@pytest.mark.parametrize(
    ("body", "needle"),
    [
        ("<html>not json</html>", "not valid JSON"),
        (json.dumps({"error": "bad request"}), "Report_Entry"),
        (json.dumps({"Report_Entry": {"row": 1}}), "not a JSON array"),
        (json.dumps({"Report_Entry": ["not-an-object"]}), "non-object entry"),
    ],
)
def test_malformed_bodies_raise_naming_endpoint(body: str, needle: str) -> None:
    transport = _FakeTransport(body=body)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=needle) as excinfo:
        emitted.extend(_connector(transport).extract("workers", WINDOW))
    assert transport.calls[0][0] in str(excinfo.value)  # endpoint named
    assert emitted == []


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") -----


def test_1_populated_window_matches_spec() -> None:
    """Case 1 — populated window matching spec.schema."""
    connector = _connector(_FakeTransport(BOUNDARY_ENTRIES))
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"workers": 2}
    rows = _rows_of(connector.extract("workers", WINDOW))
    assert rows == EXPECTED_ROWS


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    empty = _connector()  # default fake transport answers an empty Report_Entry
    assert list(empty.extract("workers", WINDOW)) == []
    counts = assert_connector_contract(empty, WINDOW)
    assert counts == {"workers": 0}

    # populated response, window excludes every row
    outside = _connector(_FakeTransport([make_entry("2026-01-01T09:00:00+00:00")]))
    reader = as_batch_reader(WORKERS_SPEC, outside.extract("workers", WINDOW))
    try:
        assert reader.schema.equals(WORKERS_SPEC.schema, check_metadata=False)
        assert reader.read_all().num_rows == 0
    finally:
        reader.close()


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    connector = _connector(_FakeTransport(BOUNDARY_ENTRIES))
    first = list(connector.extract("workers", WINDOW))
    second = list(connector.extract("workers", WINDOW))
    assert first and second
    assert pa.Table.from_batches(first).equals(pa.Table.from_batches(second))
    assert _rows_of(iter(first)) == EXPECTED_ROWS


@pytest.mark.parametrize(
    ("case", "expected", "needle"),
    [
        ("missing_config", ValueError, "BALT_WORKDAY_REPORT_URL"),
        ("http_401", WorkdayAPIError, "HTTP 401"),
        ("http_403", WorkdayAPIError, "HTTP 403"),
        ("http_500", WorkdayAPIError, "HTTP 500"),
        ("malformed_body", ValueError, "not valid JSON"),
    ],
)
def test_4_error_handling_raises_with_zero_batches(
    case: str, expected: type[Exception], needle: str
) -> None:
    """Case 4 — a failed request or payload raises with zero batches emitted."""
    if case == "missing_config":
        connector = WorkdayConnector(
            username=USERNAME, password=PASSWORD, transport=_FakeTransport()
        )
    elif case == "malformed_body":
        connector = _connector(_FakeTransport(body="<html>not json</html>"))
    else:
        status = int(case.split("_")[1])
        connector = _connector(_FakeTransport(status=status, body="denied"))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(expected, match=needle):
        emitted.extend(connector.extract("workers", WINDOW))
    assert emitted == []


def test_5_extra_report_field_leaves_stream_unchanged() -> None:
    """Case 5a — a source column added after the spec was declared is dropped."""
    entry = make_entry()
    entry["Bonus_Flag"] = "new-source-column"
    batches = list(_connector(_FakeTransport([entry])).extract("workers", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(WORKERS_SPEC.schema, check_metadata=False)
    assert "Bonus_Flag" not in batches[0].schema.names
    assert "Bonus_Flag" not in batches[0].to_pylist()[0]


def test_5_missing_declared_column_raises_zero_batches() -> None:
    """Case 5b — a declared column missing from the source raises, never NULL-fills."""
    entries = [make_entry("2026-01-01T10:30:00+00:00")]
    del entries[0]["Worker_Status"]
    transport = _FakeTransport(entries)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="Worker_Status"):
        emitted.extend(_connector(transport).extract("workers", WINDOW))
    assert emitted == []
