"""Unit tests for the Zoho connector: checklist cases + cap bisection and encoding.

HTTP is fully mocked through the injectable ``transport=`` seam with sanitized
inline JSON fixtures — no network access, no real credentials. The fake
transport records every ``(url, headers)`` request it receives so the
percent-encoded criteria, pagination/state parameters, and authentication are
asserted directly against the built URL.
"""

import json
import urllib.parse
from collections.abc import Callable, Mapping
from datetime import UTC, date, datetime
from typing import Any
from urllib.error import URLError

import pyarrow as pa
import pytest

from balt import ExtractWindow
from balt.connectors.zoho import (
    ZOHO_RECORD_SCHEMA,
    ZohoApiError,
    ZohoConnector,
    ZohoSettings,
    records_stream_spec,
)
from balt.connectors.zoho import connector as connector_module
from balt.contracts import StreamSpec
from balt.testing import assert_connector_contract

API_DOMAIN = "https://eu.example.zohoapis.test"
TOKEN = "sanitized-access-token"

# Fractional-second bounds exercise the second-precision criteria literals:
# floor(start) = 2026-01-01T10:00:00+00:00, ceil(end) = 2026-01-01T12:00:01+00:00.
WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, 0, 0, 250000, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, 0, 0, 750000, tzinfo=UTC),
    partition_column="event_date",
)

_FLOORED = datetime(2026, 1, 1, 10, 0, 0, tzinfo=UTC)  # == floored literal, < start
_AT_START = WINDOW.start
_OFFSET = datetime(2026, 1, 1, 10, 11, tzinfo=UTC)  # wire 15:41:00+05:30
_MICRO = datetime(2026, 1, 1, 10, 11, 12, 123456, tzinfo=UTC)
_MIDDAY = datetime(2026, 1, 1, 11, 30, tzinfo=UTC)
_AT_END = WINDOW.end
_AFTER_END = datetime(2026, 1, 1, 12, 0, 0, 999999, tzinfo=UTC)  # >= end, < ceiled literal


def _record(
    record_id: str,
    moment: datetime,
    *,
    created: datetime | None = None,
    **fields: Any,
) -> dict[str, Any]:
    record = {
        "Id": record_id,
        "Created_Time": (created if created is not None else moment).isoformat(),
        "Modified_Time": moment.isoformat(),
    }
    record.update(fields)
    return record


# Ascending (Modified_Time, Id) order as the search's sort_by guarantees,
# including records at both window boundaries and past them.
_LEADS = [
    _record("410000000000001", _FLOORED),
    _record("410000000000002", _AT_START),
    _record("410000000000003", _OFFSET, Modified_Time="2026-01-01T15:41:00+05:30"),
    _record("410000000000004", _MICRO),
    _record("410000000000005", _MIDDAY),
    _record("410000000000006", _AT_END),
    _record("410000000000007", _AFTER_END),
]
_CONTACTS = [
    _record("410000000000101", datetime(2026, 1, 1, 10, 30, tzinfo=UTC)),
    _record("410000000000102", datetime(2026, 1, 1, 11, 45, tzinfo=UTC)),
]
_RECORDS_BY_MODULE = {"Leads": _LEADS, "Contacts": _CONTACTS}

# The initial sub-window after floor/ceil, and the halves a bisection at the
# whole-second midpoint (11:00:00) of [10:00:00, 12:00:01) produces.
_FULL_CRITERIA = (
    "((Modified_Time:greater_equal:2026-01-01T10:00:00+00:00)"
    "and(Modified_Time:less_than:2026-01-01T12:00:01+00:00))"
)
_HALF_CRITERIA = (
    "((Modified_Time:greater_equal:2026-01-01T10:00:00+00:00)"
    "and(Modified_Time:less_than:2026-01-01T11:00:00+00:00))",
    "((Modified_Time:greater_equal:2026-01-01T11:00:00+00:00)"
    "and(Modified_Time:less_than:2026-01-01T12:00:01+00:00))",
)


@pytest.fixture(autouse=True)
def _no_zoho_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_ZOHO_API_DOMAIN", raising=False)
    monkeypatch.delenv("BALT_ZOHO_ACCESS_TOKEN", raising=False)


def _body(records: list[dict[str, Any]]) -> bytes:
    return json.dumps(
        {
            "data": records,
            "info": {"page": 1, "per_page": 200, "count": len(records), "more_records": False},
        }
    ).encode()


def _error(code: str, message: str) -> bytes:
    return json.dumps({"code": code, "message": message}).encode()


def _query(url: str) -> dict[str, str]:
    """The URL's query parameters, percent-decoded exactly once."""
    return {key: values[0] for key, values in urllib.parse.parse_qs(urllib.parse.urlsplit(url).query).items()}


def _module_of(url: str) -> str:
    # path is /crm/v8/{module_api_name}/search
    return urllib.parse.urlsplit(url).path.split("/")[3]


class _FakeTransport:
    """Canned-page transport recording every (url, headers) request it receives."""

    def __init__(self, handler: Callable[[str, Mapping[str, str]], tuple[int, bytes]]) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self._handler = handler

    def __call__(self, url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        self.calls.append((url, dict(headers)))
        return self._handler(url, headers)


def _by_module(records_by_module: dict[str, list[dict[str, Any]]]) -> _FakeTransport:
    """Serve each module's records page by page (a 204 ends an exhausted search)."""

    def handle(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        records = records_by_module.get(_module_of(url), [])
        page = int(_query(url)["page"])
        chunk = records[(page - 1) * 200 : page * 200]
        if not chunk:
            return 204, b""
        return 200, _body(chunk)

    return _FakeTransport(handle)


def _connector(
    transport: _FakeTransport | None = None,
    *,
    modules: dict[str, str] | None = None,
    api_domain: str | None = API_DOMAIN,
    access_token: str | None = TOKEN,
    date_field: str = "Modified_Time",
) -> ZohoConnector:
    return ZohoConnector(
        modules=modules if modules is not None else {"leads": "Leads", "contacts": "Contacts"},
        api_domain=api_domain,
        access_token=access_token,
        date_field=date_field,
        transport=transport if transport is not None else _by_module(_RECORDS_BY_MODULE),
    )


def _rows(connector: ZohoConnector, stream: str) -> list[dict[str, Any]]:
    return [row for batch in connector.extract(stream, WINDOW) for row in batch.to_pylist()]


# --- configuration and streams (1.2) ----------------------------------------


def test_env_credentials_used_when_constructor_omits_them(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ZOHO_API_DOMAIN", "https://env.example.zohoapis.test")
    monkeypatch.setenv("BALT_ZOHO_ACCESS_TOKEN", "env-token")
    transport = _by_module(_RECORDS_BY_MODULE)
    connector = ZohoConnector(modules={"leads": "Leads"}, transport=transport)
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"leads": 4}
    url, headers = transport.calls[0]
    assert url.startswith("https://env.example.zohoapis.test/crm/v8/Leads/search?")
    assert headers["Authorization"] == "Zoho-oauthtoken env-token"


def test_constructor_credentials_override_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ZOHO_API_DOMAIN", "https://env.example.zohoapis.test")
    monkeypatch.setenv("BALT_ZOHO_ACCESS_TOKEN", "env-token")
    transport = _by_module(_RECORDS_BY_MODULE)
    list(_connector(transport, modules={"leads": "Leads"}).extract("leads", WINDOW))
    url, headers = transport.calls[0]
    assert url.startswith(f"{API_DOMAIN}/crm/v8/Leads/search?")
    assert headers["Authorization"] == f"Zoho-oauthtoken {TOKEN}"


def test_missing_credentials_name_environment_variable() -> None:
    transport = _by_module(_RECORDS_BY_MODULE)
    connector = _connector(transport, modules={"leads": "Leads"}, access_token=None)
    with pytest.raises(ValueError, match="BALT_ZOHO_ACCESS_TOKEN") as excinfo:
        connector.extract("leads", WINDOW)
    assert "access_token" in str(excinfo.value)
    assert transport.calls == []  # failed before any request


def test_default_domain_used_when_none_configured() -> None:
    transport = _by_module(_RECORDS_BY_MODULE)
    connector = _connector(transport, modules={"leads": "Leads"}, api_domain=None)
    list(connector.extract("leads", WINDOW))
    url, _ = transport.calls[0]
    assert url.startswith("https://www.zohoapis.com/crm/v8/Leads/search?")


def test_invalid_module_name_raises_before_any_request() -> None:
    transport = _by_module(_RECORDS_BY_MODULE)
    with pytest.raises(ValueError, match="invalid Zoho module name"):
        _connector(transport, modules={"leads": "Leads; DROP TABLE Foo"})
    assert transport.calls == []


def test_invalid_date_field_raises_before_any_request() -> None:
    transport = _by_module(_RECORDS_BY_MODULE)
    with pytest.raises(ValueError, match="invalid Zoho date field 'SystemModstamp'"):
        _connector(transport, date_field="SystemModstamp")
    assert transport.calls == []


def test_unknown_stream_lists_configured_names() -> None:
    connector = _connector()
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        connector.extract("opportunities", WINDOW)
    assert "leads" in str(excinfo.value)
    assert "contacts" in str(excinfo.value)


def test_streams_declare_one_spec_per_module_without_requests() -> None:
    def boom(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        raise AssertionError("streams() must not contact the API")

    connector = _connector(_FakeTransport(boom))
    assert connector.streams() == (records_stream_spec("leads"), records_stream_spec("contacts"))


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ZOHO_API_DOMAIN", "https://env.example.zohoapis.test")
    monkeypatch.setenv("BALT_ZOHO_ACCESS_TOKEN", "env-token")
    settings = ZohoSettings()  # no connector, no other arguments
    assert settings.api_domain == "https://env.example.zohoapis.test"
    assert settings.access_token == "env-token"
    for field_name, variable in (
        ("api_domain", "BALT_ZOHO_API_DOMAIN"),
        ("access_token", "BALT_ZOHO_ACCESS_TOKEN"),
    ):
        description = ZohoSettings.model_fields[field_name].description or ""
        assert variable in description
    monkeypatch.delenv("BALT_ZOHO_API_DOMAIN")
    assert ZohoSettings(access_token="t").api_domain == "https://www.zohoapis.com"


# --- request construction (2.1) ---------------------------------------------


def test_request_url_carries_encoded_criteria_and_parameters() -> None:
    transport = _by_module(_RECORDS_BY_MODULE)
    list(_connector(transport, modules={"leads": "Leads"}).extract("leads", WINDOW))
    url, headers = transport.calls[0]
    assert url.startswith(f"{API_DOMAIN}/crm/v8/Leads/search?")
    # Wire-level percent-encoding of the literals: ':' -> %3A and '+' -> %2B
    # (a raw '+' in a query string would decode as a space).
    assert "Modified_Time%3Agreater_equal%3A2026-01-01T10%3A00%3A00%2B00%3A00" in url
    assert "Modified_Time%3Aless_than%3A2026-01-01T12%3A00%3A01%2B00%3A00" in url
    query = _query(url)
    assert query["criteria"] == _FULL_CRITERIA  # floored start, ceiled end, both comparators
    assert query["per_page"] == "200"
    assert query["page"] == "1"
    assert query["sort_by"] == "Modified_Time"
    assert query["sort_order"] == "asc"
    assert query["approved"] == "both"
    assert query["converted"] == "both"
    assert headers["Authorization"] == f"Zoho-oauthtoken {TOKEN}"


# --- window semantics and pagination (2.2) ----------------------------------


def test_boundary_records_kept_and_dropped() -> None:
    rows = _rows(_connector(modules={"leads": "Leads"}), "leads")
    assert [row["id"] for row in rows] == [
        "410000000000002",  # == start → kept
        "410000000000003",
        "410000000000004",
        "410000000000005",
    ]
    by_id = {row["id"] for row in rows}
    assert "410000000000001" not in by_id  # floored-literal edge, before start
    assert "410000000000006" not in by_id  # == end → dropped
    assert "410000000000007" not in by_id  # >= end → dropped


def test_multi_page_window_emits_every_record() -> None:
    page_one = [
        _record(f"41000000001{i:04d}", datetime(2026, 1, 1, 10, 30, tzinfo=UTC))
        for i in range(200)
    ]
    page_two = [
        _record(f"41000000002{i:04d}", datetime(2026, 1, 1, 10, 45, tzinfo=UTC))
        for i in range(50)
    ]
    transport = _by_module({"Leads": page_one + page_two})
    rows = _rows(_connector(transport, modules={"leads": "Leads"}), "leads")
    assert len(rows) == 250  # page 1 was full (200), page 2 short → done
    assert len(transport.calls) == 2
    assert _query(transport.calls[0][0])["page"] == "1"
    assert _query(transport.calls[1][0])["page"] == "2"


def test_empty_window_yields_valid_zero_row_stream() -> None:
    transport = _FakeTransport(lambda url, headers: (204, b""))  # documented no-content
    connector = _connector(transport)
    assert list(connector.extract("leads", WINDOW)) == []
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"leads": 0, "contacts": 0}


def test_over_cap_window_is_bisected_until_complete() -> None:
    first_half = [
        _record("410000000000041", datetime(2026, 1, 1, 10, 30, tzinfo=UTC)),
        _record("410000000000042", datetime(2026, 1, 1, 10, 45, tzinfo=UTC)),
    ]
    second_half = [
        _record("410000000000043", datetime(2026, 1, 1, 11, 15, tzinfo=UTC)),
        _record("410000000000044", datetime(2026, 1, 1, 11, 45, tzinfo=UTC)),
    ]

    def handle(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        criteria = _query(url)["criteria"]
        if criteria == _FULL_CRITERIA:  # the whole window exceeds the search cap
            return 400, _error("LIMIT_REACHED", "resultset limit reached")
        if criteria == _HALF_CRITERIA[0]:
            return 200, _body(first_half)  # each half is well under the cap
        if criteria == _HALF_CRITERIA[1]:
            return 200, _body(second_half)
        raise AssertionError(f"unexpected search: {criteria}")

    transport = _FakeTransport(handle)
    rows = _rows(_connector(transport, modules={"leads": "Leads"}), "leads")
    assert [row["id"] for row in rows] == [
        "410000000000041",
        "410000000000042",
        "410000000000043",
        "410000000000044",
    ]  # every in-window record exactly once, in (Modified_Time, id) order
    assert len(transport.calls) == 3  # capped window, then one search per half
    assert _query(transport.calls[0][0])["criteria"] == _FULL_CRITERIA
    assert _query(transport.calls[1][0])["criteria"] == _HALF_CRITERIA[0]
    assert _query(transport.calls[2][0])["criteria"] == _HALF_CRITERIA[1]


def test_unsplittable_capped_window_raises_with_zero_batches() -> None:
    transport = _FakeTransport(
        lambda url, headers: (400, _error("LIMIT_REACHED", "resultset limit reached"))
    )
    connector = _connector(transport, modules={"leads": "Leads"})
    # floor -> 10:00:00, ceil -> 10:00:01: a one-second sub-window cannot shrink.
    narrow = ExtractWindow(
        start=datetime(2026, 1, 1, 10, 0, 0, 100000, tzinfo=UTC),
        end=datetime(2026, 1, 1, 10, 0, 0, 600000, tzinfo=UTC),
        partition_column="event_date",
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="cannot be split further") as excinfo:
        for batch in connector.extract("leads", narrow):
            emitted.append(batch)
    assert emitted == []
    assert "2,000" in str(excinfo.value)  # names the cap that stopped the split


def test_duplicate_ids_across_sub_windows_collapse_to_one_row() -> None:
    shared = _record("410000000000002", _AT_START)

    def handle(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        if _query(url)["criteria"] == _FULL_CRITERIA:
            return 400, _error("LIMIT_REACHED", "resultset limit reached")
        return 200, _body([shared])  # both halves return the same record

    transport = _FakeTransport(handle)
    rows = _rows(_connector(transport, modules={"leads": "Leads"}), "leads")
    assert [row["id"] for row in rows] == ["410000000000002"]


def test_tied_timestamps_ordered_by_id() -> None:
    records = [
        _record("410000000000022", _MIDDAY),
        _record("410000000000019", datetime(2026, 1, 1, 10, 30, tzinfo=UTC)),
        _record("410000000000021", _MIDDAY),  # same Modified_Time as ...022
    ]
    transport = _FakeTransport(lambda url, headers: (200, _body(records)))
    rows = _rows(_connector(transport, modules={"leads": "Leads"}), "leads")
    assert [row["id"] for row in rows] == [
        "410000000000019",
        "410000000000021",
        "410000000000022",
    ]


# --- projection, precision, and batching (2.3) ------------------------------


def test_offset_timestamp_round_trips_to_utc_and_event_date() -> None:
    rows = _rows(_connector(modules={"leads": "Leads"}), "leads")
    offset = next(row for row in rows if row["id"] == "410000000000003")
    assert offset["modified_time"] == datetime(2026, 1, 1, 10, 11, tzinfo=UTC)
    assert offset["event_date"] == date(2026, 1, 1)
    micro = next(row for row in rows if row["id"] == "410000000000004")
    assert micro["modified_time"] == _MICRO
    assert micro["event_date"] == date(2026, 1, 1)


def test_numeric_record_id_normalized_to_string() -> None:
    record = _record("410000000000031", _MIDDAY)
    record["Id"] = 410000000000031  # Zoho can serialize the numeric id
    transport = _FakeTransport(lambda url, headers: (200, _body([record])))
    rows = _rows(_connector(transport, modules={"leads": "Leads"}), "leads")
    assert rows[0]["id"] == "410000000000031"


def test_created_time_selection_drives_criteria_and_event_date() -> None:
    record = _record(
        "410000000000032",
        datetime(2026, 1, 2, 9, 0, tzinfo=UTC),  # Modified_Time: the next day
        created=datetime(2026, 1, 1, 10, 45, tzinfo=UTC),  # in-window Created_Time
    )
    transport = _FakeTransport(lambda url, headers: (200, _body([record])))
    connector = _connector(transport, modules={"leads": "Leads"}, date_field="Created_Time")
    rows = _rows(connector, "leads")
    query = _query(transport.calls[0][0])
    assert query["criteria"] == (
        "((Created_Time:greater_equal:2026-01-01T10:00:00+00:00)"
        "and(Created_Time:less_than:2026-01-01T12:00:01+00:00))"
    )
    assert query["sort_by"] == "Created_Time"
    assert len(rows) == 1
    assert rows[0]["event_date"] == date(2026, 1, 1)  # derived from Created_Time
    assert rows[0]["modified_time"] == datetime(2026, 1, 2, 9, 0, tzinfo=UTC)


def test_batches_are_capped_at_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(connector_module, "_BATCH_ROWS", 2)
    records = [_record(f"41000000000003{i:02d}", _MIDDAY) for i in range(5)]
    transport = _FakeTransport(lambda url, headers: (200, _body(records)))
    batches = list(_connector(transport, modules={"leads": "Leads"}).extract("leads", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    spec = records_stream_spec("leads")
    assert all(batch.schema.equals(spec.schema, check_metadata=False) for batch in batches)


def test_undeclared_fields_leave_stream_unchanged() -> None:
    record = _record(
        "410000000000004",
        _MICRO,
        Email="pat@example.invalid",
        Company="Acme, Inc.",
        Owner="410000000000009",
    )
    transport = _FakeTransport(lambda url, headers: (200, _body([record])))
    batches = list(_connector(transport, modules={"leads": "Leads"}).extract("leads", WINDOW))
    spec = records_stream_spec("leads")
    assert batches
    for batch in batches:
        assert batch.schema.equals(spec.schema, check_metadata=False)
    assert "Email" not in batches[0].schema.names
    assert "Owner" not in batches[0].schema.names
    assert batches[0].to_pylist()[0]["id"] == "410000000000004"


def test_missing_declared_field_raises_with_zero_batches() -> None:
    record = _record("410000000000005", _MIDDAY)
    del record["Modified_Time"]
    transport = _FakeTransport(lambda url, headers: (200, _body([record])))
    connector = _connector(transport, modules={"leads": "Leads"})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="declared field 'modified_time'") as excinfo:
        for batch in connector.extract("leads", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert "leads" in str(excinfo.value)


# --- failure translation (spec: API failures raise actionable errors) -------


@pytest.mark.parametrize(
    ("code", "reason", "status"),
    [
        ("INVALID_AUTHORIZATION", "oauth token is invalid", 401),
        ("NO_PERMISSION", "not allowed to read Leads", 403),
        ("INVALID_QUERY", "invalid criteria", 400),
    ],
)
def test_zoho_error_body_raises_with_error_code(code: str, reason: str, status: int) -> None:
    transport = _FakeTransport(lambda url, headers: (status, _error(code, reason)))
    connector = _connector(transport, modules={"leads": "Leads"})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ZohoApiError) as excinfo:
        for batch in connector.extract("leads", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert code in str(excinfo.value)
    assert reason in str(excinfo.value)


def test_http_failure_raises_runtime_error_with_status() -> None:
    transport = _FakeTransport(lambda url, headers: (503, b"Service Unavailable"))
    connector = _connector(transport, modules={"leads": "Leads"})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError, match="HTTP 503"):
        for batch in connector.extract("leads", WINDOW):
            emitted.append(batch)
    assert emitted == []


def test_unreachable_endpoint_raises_connection_error() -> None:
    def handle(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        raise URLError("connection refused")

    transport = _FakeTransport(handle)
    connector = _connector(transport, modules={"leads": "Leads"})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="could not be reached"):
        for batch in connector.extract("leads", WINDOW):
            emitted.append(batch)
    assert emitted == []


def test_malformed_json_body_raises_parse_error() -> None:
    transport = _FakeTransport(lambda url, headers: (200, b"<html>bad gateway</html>"))
    connector = _connector(transport, modules={"leads": "Leads"})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="not valid JSON"):
        for batch in connector.extract("leads", WINDOW):
            emitted.append(batch)
    assert emitted == []


def test_non_object_payload_raises_parse_error() -> None:
    transport = _FakeTransport(lambda url, headers: (200, b"[1, 2, 3]"))
    connector = _connector(transport, modules={"leads": "Leads"})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="JSON object"):
        for batch in connector.extract("leads", WINDOW):
            emitted.append(batch)
    assert emitted == []


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") ----


def test_1_populated_window_matches_spec() -> None:
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"leads": 4, "contacts": 2}


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    connector = _connector()
    first = [batch.to_pylist() for batch in connector.extract("leads", WINDOW)]
    second = [batch.to_pylist() for batch in connector.extract("leads", WINDOW)]
    assert first  # the rerun compared real rows, not two empty results
    assert first == second


# Case 2 (empty window): test_empty_window_yields_valid_zero_row_stream above.
# Case 4 (error handling): the failure-translation tests above all assert
# zero batches emitted, covering rejected credentials and malformed payloads.
# Case 5 (schema drift): test_undeclared_fields_leave_stream_unchanged and
# test_missing_declared_field_raises_with_zero_batches above.


# --- scaffold verification (1.1) --------------------------------------------


def test_stream_spec_rejects_non_utc_timestamps() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(name="naive", schema=pa.schema([pa.field("event_ts", pa.timestamp("us"))]))


def test_stream_spec_merge_requires_primary_key() -> None:
    with pytest.raises(ValueError, match="primary_key"):
        StreamSpec(name="pkless", schema=ZOHO_RECORD_SCHEMA, write_mode="merge")


def test_records_stream_spec_is_partitioned_on_event_date() -> None:
    spec = records_stream_spec("leads")
    assert spec.schema == ZOHO_RECORD_SCHEMA
    assert spec.write_mode == "overwrite_partition"
    assert spec.partition_by == ("event_date",)
