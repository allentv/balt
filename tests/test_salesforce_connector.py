"""Unit tests for the Salesforce connector: checklist cases + drift and error scenarios.

HTTP is fully mocked through the injectable ``transport=`` seam with sanitized
inline JSON fixtures — no network access, no real credentials. The fake
transport records every ``(url, headers)`` request it receives so window
literals and authentication are asserted directly against the built query.
"""

import json
import urllib.parse
from collections.abc import Callable, Mapping
from datetime import date, datetime, timezone
from typing import Any
from urllib.error import URLError

import pyarrow as pa
import pytest

from balt import ExtractWindow
from balt.connectors.salesforce import (
    SalesforceApiError,
    SalesforceConnector,
    SalesforceSettings,
    records_stream_spec,
)
from balt.connectors.salesforce.connector import Transport
from balt.contracts import StreamSpec
from balt.testing import assert_connector_contract

UTC = timezone.utc

INSTANCE_URL = "https://sanitized-example.my.salesforce.com"
TOKEN = "00D-sanitized-test-token"

# Fractional-second bounds exercise the second-precision SOQL literals:
# floor(start) = 2026-05-04T10:00:00Z, ceil(end) = 2026-05-04T12:00:01Z.
WINDOW = ExtractWindow(
    start=datetime(2026, 5, 4, 10, 0, 0, 250000, tzinfo=UTC),
    end=datetime(2026, 5, 4, 12, 0, 0, 750000, tzinfo=UTC),
    partition_column="event_date",
)


def _z(moment: datetime) -> str:
    """Salesforce ``dateTime`` wire format for a moment, with microsecond precision."""
    return moment.strftime("%Y-%m-%dT%H:%M:%S.%f") + "Z"


_START_BEFORE = datetime(2026, 5, 4, 10, 0, 0, 0, tzinfo=UTC)  # == floored literal, < start
_AT_START = WINDOW.start
_MICRO = datetime(2026, 5, 4, 10, 11, 12, 123456, tzinfo=UTC)
_MIDDAY = datetime(2026, 5, 4, 11, 30, tzinfo=UTC)
_AT_END = WINDOW.end
_AFTER_END = datetime(2026, 5, 4, 12, 0, 0, 999999, tzinfo=UTC)  # >= end, < ceiled literal
_CONTACT_MORNING = datetime(2026, 5, 4, 10, 30, tzinfo=UTC)
_CONTACT_LATE = datetime(2026, 5, 4, 11, 45, tzinfo=UTC)


def _record(
    sobject: str,
    record_id: str,
    moment: datetime,
    *,
    created: datetime | None = None,
    **fields: Any,
) -> dict[str, Any]:
    stamp = _z(moment)
    record: dict[str, Any] = {
        "attributes": {
            "type": sobject,
            "url": f"/services/data/v68.0/sobjects/{sobject}/{record_id}",
        },
        "Id": record_id,
        "CreatedDate": _z(created) if created is not None else stamp,
        "LastModifiedDate": stamp,
    }
    record.update(fields)
    return record


# Ascending (date_field, Id) order as the API's ORDER BY guarantees, including
# records at both window boundaries and past them.
_ACCOUNTS = [
    _record("Account", "001000000000001", _START_BEFORE, Name="Before Start"),
    _record("Account", "001000000000002", _AT_START, Name="At Start"),
    _record("Account", "001000000000003", _MICRO, Name="Micro Precision"),
    _record("Account", "001000000000004", _MIDDAY, Name="Midday"),
    _record("Account", "001000000000005", _AT_END, Name="At End"),
    _record("Account", "001000000000006", _AFTER_END, Name="After End"),
]
_CONTACTS = [
    _record("Contact", "003000000000001", _CONTACT_MORNING, Email="pat@example.invalid"),
    _record("Contact", "003000000000002", _CONTACT_LATE, Email="sam@example.invalid"),
]
_RECORDS_BY_OBJECT = {"Account": _ACCOUNTS, "Contact": _CONTACTS}


@pytest.fixture(autouse=True)
def _no_salesforce_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_SALESFORCE_INSTANCE_URL", raising=False)
    monkeypatch.delenv("BALT_SALESFORCE_ACCESS_TOKEN", raising=False)


def _page(
    records: list[dict[str, Any]], *, done: bool = True, next_records_url: str = ""
) -> bytes:
    payload: dict[str, Any] = {"done": done, "records": records}
    if next_records_url:
        payload["nextRecordsUrl"] = next_records_url
    return json.dumps(payload).encode()


def _soql_of(url: str) -> str:
    return urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)["q"][0]


class _FakeTransport:
    """Canned-page transport recording every (url, headers) request it receives."""

    def __init__(self, handler: Callable[[str, Mapping[str, str]], tuple[int, bytes]]) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self._handler = handler

    def __call__(self, url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        self.calls.append((url, dict(headers)))
        return self._handler(url, headers)


def _by_object(records_by_object: dict[str, list[dict[str, Any]]]) -> _FakeTransport:
    """Route each request to canned records for the SOQL statement's FROM object."""

    def handle(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        object_name = _soql_of(url).split(" FROM ", 1)[1].split(" ", 1)[0]
        return 200, _page(records_by_object.get(object_name, []))

    return _FakeTransport(handle)


def _connector(
    transport: Transport | None = None,
    *,
    objects: dict[str, str] | None = None,
    instance_url: str | None = INSTANCE_URL,
    access_token: str | None = TOKEN,
    date_field: str = "LastModifiedDate",
) -> SalesforceConnector:
    return SalesforceConnector(
        objects=objects if objects is not None else {"accounts": "Account", "contacts": "Contact"},
        instance_url=instance_url,
        access_token=access_token,
        date_field=date_field,
        transport=transport if transport is not None else _by_object(_RECORDS_BY_OBJECT),
    )


def _rows(connector: SalesforceConnector, stream: str) -> list[dict[str, Any]]:
    return [row for batch in connector.extract(stream, WINDOW) for row in batch.to_pylist()]


# --- configuration (1.2) ----------------------------------------------------


def test_env_credentials_used_when_constructor_omits_them(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SALESFORCE_INSTANCE_URL", "https://env.salesforce.test")
    monkeypatch.setenv("BALT_SALESFORCE_ACCESS_TOKEN", "env-token")
    transport = _by_object(_RECORDS_BY_OBJECT)
    counts = assert_connector_contract(
        _connector(transport, instance_url=None, access_token=None), WINDOW
    )
    assert counts == {"accounts": 3, "contacts": 2}
    url, headers = transport.calls[0]
    assert url.startswith("https://env.salesforce.test/")
    assert headers["Authorization"] == "Bearer env-token"


def test_constructor_credentials_override_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SALESFORCE_INSTANCE_URL", "https://env.salesforce.test")
    monkeypatch.setenv("BALT_SALESFORCE_ACCESS_TOKEN", "env-token")
    transport = _by_object(_RECORDS_BY_OBJECT)
    list(_connector(transport).extract("accounts", WINDOW))
    url, headers = transport.calls[0]
    assert url.startswith(f"{INSTANCE_URL}/")
    assert headers["Authorization"] == f"Bearer {TOKEN}"


def test_missing_credentials_name_environment_variables() -> None:
    transport = _by_object(_RECORDS_BY_OBJECT)
    connector = _connector(transport, instance_url=None, access_token=None)
    with pytest.raises(ValueError) as excinfo:
        connector.extract("accounts", WINDOW)
    assert "BALT_SALESFORCE_INSTANCE_URL" in str(excinfo.value)
    assert "BALT_SALESFORCE_ACCESS_TOKEN" in str(excinfo.value)
    assert transport.calls == []  # failed before any request


def test_invalid_object_name_raises_before_any_request() -> None:
    transport = _by_object(_RECORDS_BY_OBJECT)
    with pytest.raises(ValueError, match="invalid Salesforce object name"):
        _connector(transport, objects={"accounts": "Account; DROP TABLE Foo"})
    assert transport.calls == []


def test_invalid_date_field_raises_before_any_request() -> None:
    transport = _by_object(_RECORDS_BY_OBJECT)
    with pytest.raises(ValueError, match="invalid Salesforce date field 'SystemModstamp'"):
        _connector(transport, date_field="SystemModstamp")
    assert transport.calls == []


def test_unknown_stream_lists_configured_names() -> None:
    connector = _connector()
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        connector.extract("opportunities", WINDOW)
    assert "accounts" in str(excinfo.value)
    assert "contacts" in str(excinfo.value)


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SALESFORCE_INSTANCE_URL", "https://env.salesforce.test")
    monkeypatch.setenv("BALT_SALESFORCE_ACCESS_TOKEN", "env-token")
    settings = SalesforceSettings()  # no connector, no other arguments
    assert settings.instance_url == "https://env.salesforce.test"
    assert settings.access_token == "env-token"
    instance_description = SalesforceSettings.model_fields["instance_url"].description
    assert instance_description is not None
    assert "BALT_SALESFORCE_INSTANCE_URL" in instance_description
    token_description = SalesforceSettings.model_fields["access_token"].description
    assert token_description is not None
    assert "BALT_SALESFORCE_ACCESS_TOKEN" in token_description


# --- request construction (2.1) ---------------------------------------------


def test_request_url_carries_auth_and_window_literals() -> None:
    transport = _by_object(_RECORDS_BY_OBJECT)
    list(_connector(transport).extract("accounts", WINDOW))
    url, headers = transport.calls[0]
    assert url.startswith(f"{INSTANCE_URL}/services/data/v68.0/query?")
    assert _soql_of(url) == (
        "SELECT Id, CreatedDate, LastModifiedDate FROM Account "
        "WHERE LastModifiedDate >= 2026-05-04T10:00:00Z "
        "AND LastModifiedDate < 2026-05-04T12:00:01Z "
        "ORDER BY LastModifiedDate ASC, Id ASC"
    )
    assert headers["Authorization"] == f"Bearer {TOKEN}"


# --- window semantics (2.2) -------------------------------------------------


def test_boundary_records_kept_and_dropped() -> None:
    rows = _rows(_connector(objects={"accounts": "Account"}), "accounts")
    assert [row["id"] for row in rows] == [
        "001000000000002",  # == start → kept
        "001000000000003",
        "001000000000004",
    ]
    assert rows[0]["last_modified_date"] == WINDOW.start
    by_id = {row["id"] for row in rows}
    assert "001000000000001" not in by_id  # floored-literal edge, before start
    assert "001000000000005" not in by_id  # == end → dropped
    assert "001000000000006" not in by_id  # >= end → dropped


def test_multi_locator_pagination_emits_every_record() -> None:
    early = _record("Account", "001000000000021", datetime(2026, 5, 4, 10, 15, tzinfo=UTC))
    late = _record("Account", "001000000000022", datetime(2026, 5, 4, 11, 45, tzinfo=UTC))

    def handle(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        if url.endswith("/query/01bEXAMPLE"):
            return 200, _page([late])
        return 200, _page(
            [early], done=False, next_records_url="/services/data/v68.0/query/01bEXAMPLE"
        )

    transport = _FakeTransport(handle)
    rows = _rows(_connector(transport, objects={"accounts": "Account"}), "accounts")
    assert [row["id"] for row in rows] == ["001000000000021", "001000000000022"]
    assert len(transport.calls) == 2
    assert transport.calls[1][0] == f"{INSTANCE_URL}/services/data/v68.0/query/01bEXAMPLE"


def test_batches_are_capped_at_ten_thousand_rows() -> None:
    moment = datetime(2026, 5, 4, 10, 30, tzinfo=UTC)
    records = [_record("Account", f"001{i:012d}", moment) for i in range(10_001)]
    transport = _FakeTransport(lambda url, headers: (200, _page(records)))
    connector = _connector(transport, objects={"accounts": "Account"})
    batches = list(connector.extract("accounts", WINDOW))
    assert [batch.num_rows for batch in batches] == [10_000, 1]
    spec = records_stream_spec("accounts")
    assert all(batch.schema.equals(spec.schema, check_metadata=False) for batch in batches)


def test_missing_date_field_raises_with_zero_batches() -> None:
    record = _record("Account", "001000000000003", _MICRO)
    del record["LastModifiedDate"]
    transport = _FakeTransport(lambda url, headers: (200, _page([record])))
    connector = _connector(transport, objects={"accounts": "Account"})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="declared field 'last_modified_date'") as excinfo:
        for batch in connector.extract("accounts", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert "accounts" in str(excinfo.value)


# --- timestamp precision and date field selection (2.3) ---------------------


def test_last_modified_round_trips_to_microsecond_utc_timestamp() -> None:
    rows = _rows(_connector(objects={"accounts": "Account"}), "accounts")
    micro = next(row for row in rows if row["id"] == "001000000000003")
    assert micro["last_modified_date"] == datetime(2026, 5, 4, 10, 11, 12, 123456, tzinfo=UTC)
    assert micro["event_date"] == date(2026, 5, 4)


def test_created_date_selection_drives_window_and_event_date() -> None:
    record = _record(
        "Account",
        "001000000000007",
        datetime(2026, 5, 5, 9, 0, tzinfo=UTC),  # LastModifiedDate: the next day
        created=datetime(2026, 5, 4, 10, 45, tzinfo=UTC),  # in-window CreatedDate
    )
    transport = _FakeTransport(lambda url, headers: (200, _page([record])))
    connector = _connector(
        transport, objects={"accounts": "Account"}, date_field="CreatedDate"
    )
    rows = _rows(connector, "accounts")
    soql = _soql_of(transport.calls[0][0])
    assert (
        "WHERE CreatedDate >= 2026-05-04T10:00:00Z AND CreatedDate < 2026-05-04T12:00:01Z"
        in soql
    )
    assert "ORDER BY CreatedDate ASC, Id ASC" in soql
    assert len(rows) == 1
    assert rows[0]["event_date"] == date(2026, 5, 4)  # derived from CreatedDate
    assert rows[0]["last_modified_date"] == datetime(2026, 5, 5, 9, 0, tzinfo=UTC)


# --- failure translation (3.1) ----------------------------------------------


@pytest.mark.parametrize(
    ("code", "reason"),
    [
        ("INVALID_SESSION_ID", "Session expired or invalid"),
        ("MALFORMED_QUERY", "error parsing the query"),
        ("INVALID_TYPE", "sObject type 'Accountt' is not supported"),
        ("INVALID_FIELD", "Column 'Bogus__c' does not exist"),
        ("REQUEST_LIMIT_EXCEEDED", "Query deadline exceeded"),
    ],
)
def test_salesforce_error_body_raises_with_error_code(code: str, reason: str) -> None:
    body = json.dumps([{"message": reason, "errorCode": code}]).encode()
    transport = _FakeTransport(lambda url, headers: (403, body))
    connector = _connector(transport, objects={"accounts": "Account"})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(SalesforceApiError) as excinfo:
        for batch in connector.extract("accounts", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert code in str(excinfo.value)
    assert reason in str(excinfo.value)


def test_http_failure_raises_runtime_error_with_status() -> None:
    transport = _FakeTransport(lambda url, headers: (503, b"Service Unavailable"))
    connector = _connector(transport, objects={"accounts": "Account"})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError, match="HTTP 503"):
        for batch in connector.extract("accounts", WINDOW):
            emitted.append(batch)
    assert emitted == []


def test_unreachable_endpoint_raises_connection_error() -> None:
    def handle(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        raise URLError("connection refused")

    transport = _FakeTransport(handle)
    connector = _connector(transport, objects={"accounts": "Account"})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="could not be reached"):
        for batch in connector.extract("accounts", WINDOW):
            emitted.append(batch)
    assert emitted == []


def test_malformed_json_body_raises_parse_error() -> None:
    transport = _FakeTransport(lambda url, headers: (200, b"<html>bad gateway</html>"))
    connector = _connector(transport, objects={"accounts": "Account"})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="not valid JSON"):
        for batch in connector.extract("accounts", WINDOW):
            emitted.append(batch)
    assert emitted == []


def test_non_object_payload_raises_parse_error() -> None:
    transport = _FakeTransport(lambda url, headers: (200, b"[1, 2, 3]"))
    connector = _connector(transport, objects={"accounts": "Account"})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="JSON object"):
        for batch in connector.extract("accounts", WINDOW):
            emitted.append(batch)
    assert emitted == []


# --- contract acceptance (4.1-4.3) ------------------------------------------


def test_populated_window_passes_contract() -> None:
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"accounts": 3, "contacts": 2}


def test_empty_window_yields_valid_zero_row_stream() -> None:
    connector = _connector(_by_object({}))
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"accounts": 0, "contacts": 0}
    batches = list(connector.extract("accounts", WINDOW))
    assert batches == []


def test_idempotent_rerun_emits_identical_batches() -> None:
    connector = _connector()
    first = [batch.to_pylist() for batch in connector.extract("accounts", WINDOW)]
    second = [batch.to_pylist() for batch in connector.extract("accounts", WINDOW)]
    assert first  # the rerun compared real rows, not two empty results
    assert first == second


# --- schema drift (4.4) -----------------------------------------------------


def test_undeclared_fields_leave_stream_unchanged() -> None:
    record = _record(
        "Account",
        "001000000000003",
        _MICRO,
        Name="Micro Precision",
        Custom_Field__c="extra",
        Rating="Hot",
    )
    transport = _FakeTransport(lambda url, headers: (200, _page([record])))
    connector = _connector(transport, objects={"accounts": "Account"})
    batches = list(connector.extract("accounts", WINDOW))
    spec = records_stream_spec("accounts")
    assert batches
    for batch in batches:
        assert batch.schema.equals(spec.schema, check_metadata=False)
    assert "Custom_Field__c" not in batches[0].schema.names
    assert "attributes" not in batches[0].schema.names
    assert batches[0].to_pylist()[0]["id"] == "001000000000003"


def test_missing_declared_field_raises_with_zero_batches() -> None:
    record = _record("Account", "001000000000004", _MIDDAY)
    del record["Id"]
    transport = _FakeTransport(lambda url, headers: (200, _page([record])))
    connector = _connector(transport, objects={"accounts": "Account"})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="declared field 'id'") as excinfo:
        for batch in connector.extract("accounts", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert "accounts" in str(excinfo.value)


# --- scaffold verification (1.1) --------------------------------------------


def test_stream_spec_rejects_non_utc_timestamps() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(name="naive", schema=pa.schema([pa.field("event_ts", pa.timestamp("us"))]))
