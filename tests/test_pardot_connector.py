"""Unit tests for the Pardot connector: AGENTS.md's five mandated cases.

HTTP is fully mocked through the injectable ``transport=`` seam with sanitized
inline JSON fixtures — no network access, no real credentials. The fake
transport records every ``(url, headers)`` request it receives so window
literals, pagination, and authentication are asserted directly against the
built requests.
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
from balt.connectors.pardot import (
    PARDOT_RECORD_SCHEMA,
    PardotApiError,
    PardotConnector,
    PardotSettings,
    Transport,
    TransportResponse,
    records_stream_spec,
)
from balt.contracts import StreamSpec
from balt.testing import assert_connector_contract

BASE_URL = "https://pi.pardot.com"
TOKEN = "sanitized-access-token"
BUSINESS_UNIT = "01vSanitizedBusinessUnit"

# Fractional-second bounds exercise the second-precision offset literals:
# floor(start) = 2026-01-01T10:00:00+00:00, ceil(end) = 2026-01-01T12:00:01+00:00.
WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, 0, 0, 250000, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, 0, 0, 750000, tzinfo=UTC),
    partition_column="event_date",
)

_BEFORE = datetime(2026, 1, 1, 9, 59, tzinfo=UTC)  # < floored literal
_AT_START = WINDOW.start  # == start → kept
_MICRO = datetime(2026, 1, 1, 10, 11, 12, 123456, tzinfo=UTC)
_MIDDAY = datetime(2026, 1, 1, 11, 30, tzinfo=UTC)
_AT_END = WINDOW.end  # == end → dropped
_AFTER_END = datetime(2026, 1, 1, 12, 0, 0, 999999, tzinfo=UTC)  # >= end, < ceiled literal


def _z(moment: datetime) -> str:
    """Pardot v5 offset ``DateTime`` wire format, with microsecond precision."""
    return moment.strftime("%Y-%m-%dT%H:%M:%S.%f+00:00")


def _record(
    record_id: int,
    moment: datetime,
    *,
    created: datetime | None = None,
    **fields: Any,
) -> dict[str, Any]:
    stamp = _z(moment)
    record: dict[str, Any] = {
        "id": record_id,
        "createdAt": _z(created) if created is not None else stamp,
        "updatedAt": stamp,
    }
    record.update(fields)
    return record


# Ascending (updatedAt, id) order as the query builds it, including records at
# both window boundaries and past them (the API fake ignores filters, so the
# client-side [start, end) re-check does the boundary work).
_PROSPECTS = [
    _record(101, _BEFORE),
    _record(102, _AT_START),
    _record(103, _MICRO),
    _record(104, _MIDDAY),
    _record(105, _AT_END),
    _record(106, _AFTER_END),
]
_OPPORTUNITIES = [
    _record(501, datetime(2026, 1, 1, 10, 30, tzinfo=UTC)),
    _record(502, datetime(2026, 1, 1, 11, 0, tzinfo=UTC)),
]
_RECORDS_BY_COLLECTION = {"prospects": _PROSPECTS, "opportunities": _OPPORTUNITIES}


@pytest.fixture(autouse=True)
def _no_pardot_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_PARDOT_ACCESS_TOKEN", raising=False)
    monkeypatch.delenv("BALT_PARDOT_BUSINESS_UNIT_ID", raising=False)


def _page(records: list[dict[str, Any]], *, token: str | None = None) -> str:
    payload: dict[str, Any] = {"values": records}
    if token is not None:
        payload["nextPageToken"] = token
    return json.dumps(payload)


def _collection_of(url: str) -> str:
    return urllib.parse.urlsplit(url).path.rsplit("/", 1)[-1]


def _query_of(url: str) -> dict[str, list[str]]:
    return urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)


def _fixed(status: int, body: str) -> Transport:
    """A transport answering every request with one canned response."""

    def handle(url: str, headers: Mapping[str, str]) -> TransportResponse:
        return TransportResponse(status=status, body=body)

    return handle


class _FakeTransport:
    """Canned-page transport recording every (url, headers) request it receives."""

    def __init__(self, handler: Callable[[str, Mapping[str, str]], TransportResponse]) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self._handler = handler

    def __call__(self, url: str, headers: Mapping[str, str]) -> TransportResponse:
        self.calls.append((url, dict(headers)))
        return self._handler(url, headers)


def _by_collection(records_by_collection: dict[str, list[dict[str, Any]]]) -> _FakeTransport:
    """Route each request to canned records for the object collection in the path."""

    def handle(url: str, headers: Mapping[str, str]) -> TransportResponse:
        records = records_by_collection.get(_collection_of(url), [])
        return TransportResponse(status=200, body=_page(records))

    return _FakeTransport(handle)


def _paged_transport() -> _FakeTransport:
    """A two-page window: page one carries a token, page two ends the sequence."""

    first = _page([_record(102, _AT_START)], token="page-2")
    second = _page([_record(104, _MIDDAY)])

    def handle(url: str, headers: Mapping[str, str]) -> TransportResponse:
        if "nextPageToken" in url:
            return TransportResponse(status=200, body=second)
        return TransportResponse(status=200, body=first)

    return _FakeTransport(handle)


def _connector(
    transport: Transport | None = None,
    *,
    objects: dict[str, str] | None = None,
    access_token: str | None = TOKEN,
    business_unit_id: str | None = BUSINESS_UNIT,
    date_field: str = "updatedAt",
) -> PardotConnector:
    return PardotConnector(
        objects=objects
        if objects is not None
        else {"prospects": "prospects", "opportunities": "opportunities"},
        access_token=access_token,
        business_unit_id=business_unit_id,
        date_field=date_field,
        transport=transport if transport is not None else _by_collection(_RECORDS_BY_COLLECTION),
    )


def _rows(connector: PardotConnector, stream: str) -> list[dict[str, Any]]:
    return [row for batch in connector.extract(stream, WINDOW) for row in batch.to_pylist()]


# --- configuration (1.2) ----------------------------------------------------


def test_env_credentials_used_when_constructor_omits_them(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_PARDOT_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_PARDOT_BUSINESS_UNIT_ID", "env-bu")
    transport = _by_collection(_RECORDS_BY_COLLECTION)
    counts = assert_connector_contract(
        _connector(transport, access_token=None, business_unit_id=None), WINDOW
    )
    assert counts == {"prospects": 3, "opportunities": 2}
    _url, headers = transport.calls[0]
    assert headers["Authorization"] == "Bearer env-token"
    assert headers["Pardot-Business-Unit-Id"] == "env-bu"


def test_constructor_credentials_override_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_PARDOT_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_PARDOT_BUSINESS_UNIT_ID", "env-bu")
    transport = _by_collection(_RECORDS_BY_COLLECTION)
    list(_connector(transport).extract("prospects", WINDOW))
    _url, headers = transport.calls[0]
    assert headers["Authorization"] == f"Bearer {TOKEN}"
    assert headers["Pardot-Business-Unit-Id"] == BUSINESS_UNIT


def test_missing_credentials_name_environment_variables() -> None:
    transport = _by_collection(_RECORDS_BY_COLLECTION)
    connector = _connector(transport, access_token=None, business_unit_id=None)
    with pytest.raises(ValueError) as excinfo:
        connector.extract("prospects", WINDOW)
    assert "BALT_PARDOT_ACCESS_TOKEN" in str(excinfo.value)
    assert "BALT_PARDOT_BUSINESS_UNIT_ID" in str(excinfo.value)
    assert transport.calls == []  # failed before any request


def test_invalid_collection_name_raises_before_any_request() -> None:
    transport = _by_collection(_RECORDS_BY_COLLECTION)
    with pytest.raises(ValueError, match="invalid Pardot object collection"):
        _connector(transport, objects={"prospects": "prospects; DROP TABLE Foo"})
    assert transport.calls == []


def test_invalid_date_field_raises_before_any_request() -> None:
    transport = _by_collection(_RECORDS_BY_COLLECTION)
    with pytest.raises(ValueError, match="invalid Pardot date field 'lastActivityDate'"):
        _connector(transport, date_field="lastActivityDate")
    assert transport.calls == []


def test_unknown_stream_lists_configured_names() -> None:
    connector = _connector()
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        connector.extract("activities", WINDOW)
    assert "prospects" in str(excinfo.value)
    assert "opportunities" in str(excinfo.value)


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_PARDOT_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_PARDOT_BUSINESS_UNIT_ID", "env-bu")
    settings = PardotSettings()  # no connector, no other arguments
    assert settings.access_token == "env-token"
    assert settings.business_unit_id == "env-bu"
    token_description = PardotSettings.model_fields["access_token"].description
    assert token_description is not None
    assert "BALT_PARDOT_ACCESS_TOKEN" in token_description
    bu_description = PardotSettings.model_fields["business_unit_id"].description
    assert bu_description is not None
    assert "BALT_PARDOT_BUSINESS_UNIT_ID" in bu_description


def test_streams_returns_declared_bindings_without_requests() -> None:
    transport = _by_collection(_RECORDS_BY_COLLECTION)
    connector = _connector(transport)
    assert [spec.name for spec in connector.streams()] == ["prospects", "opportunities"]
    assert transport.calls == []


# --- request construction (2.1) ---------------------------------------------


def test_request_url_carries_window_literals_sort_limit_and_fields() -> None:
    transport = _by_collection(_RECORDS_BY_COLLECTION)
    list(_connector(transport).extract("prospects", WINDOW))
    url, headers = transport.calls[0]
    assert url.startswith(f"{BASE_URL}/api/v5/objects/prospects?")
    assert "%2B00%3A00" in url  # the literal '+' must be URL-encoded
    query = _query_of(url)
    assert query["fields"] == ["id,createdAt,updatedAt"]
    assert query["updatedAtAfterOrEqualTo"] == ["2026-01-01T10:00:00+00:00"]  # floored start
    assert query["updatedAtBefore"] == ["2026-01-01T12:00:01+00:00"]  # ceiled end
    assert query["orderBy"] == ["updatedAt ASC"]
    assert query["limit"] == ["1000"]
    assert headers["Authorization"] == f"Bearer {TOKEN}"
    assert headers["Pardot-Business-Unit-Id"] == BUSINESS_UNIT


# --- pagination (2.2) -------------------------------------------------------


def test_multi_page_window_emits_every_record() -> None:
    transport = _paged_transport()
    rows = _rows(_connector(transport, objects={"prospects": "prospects"}), "prospects")
    assert [row["id"] for row in rows] == [102, 104]
    assert len(transport.calls) == 2


def test_token_follow_up_carries_only_token_and_fields() -> None:
    transport = _paged_transport()
    list(_connector(transport, objects={"prospects": "prospects"}).extract("prospects", WINDOW))
    follow_up = transport.calls[1][0]
    query = _query_of(follow_up)
    assert set(query) == {"fields", "nextPageToken"}  # no filter, limit, or sort
    assert query["nextPageToken"] == ["page-2"]
    assert query["fields"] == ["id,createdAt,updatedAt"]


def test_sequence_cap_raises_with_zero_batches() -> None:
    records = [_record(index + 1, _MIDDAY) for index in range(1000)]  # == limit, no token
    transport = _FakeTransport(_fixed(200, _page(records)))
    connector = _connector(transport, objects={"prospects": "prospects"})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(PardotApiError) as excinfo:
        for batch in connector.extract("prospects", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert "100,000-record sequence cap" in str(excinfo.value)
    assert "Export API" in str(excinfo.value)


# --- window semantics and projection (2.3) ----------------------------------


def test_boundary_records_kept_and_dropped() -> None:
    rows = _rows(_connector(objects={"prospects": "prospects"}), "prospects")
    assert [row["id"] for row in rows] == [
        102,  # == start → kept
        103,
        104,
    ]
    assert rows[0]["updated_at"] == WINDOW.start
    by_id = {row["id"] for row in rows}
    assert 101 not in by_id  # before the floored literal, < start
    assert 105 not in by_id  # == end → dropped
    assert 106 not in by_id  # >= end, < ceiled literal → dropped by the re-check


def test_non_utc_offset_round_trips_to_utc() -> None:
    record = {
        "id": 107,
        "createdAt": "2026-01-01T02:30:00-08:00",
        "updatedAt": "2026-01-01T02:30:00-08:00",
    }
    transport = _FakeTransport(_fixed(200, _page([record])))
    rows = _rows(_connector(transport, objects={"prospects": "prospects"}), "prospects")
    assert len(rows) == 1
    assert rows[0]["updated_at"] == datetime(2026, 1, 1, 10, 30, tzinfo=UTC)
    assert rows[0]["event_date"] == date(2026, 1, 1)


def test_created_at_selection_drives_window_and_event_date() -> None:
    record = _record(
        108,
        datetime(2026, 1, 2, 9, 0, tzinfo=UTC),  # updatedAt: the next day
        created=datetime(2026, 1, 1, 10, 45, tzinfo=UTC),  # in-window createdAt
    )
    transport = _FakeTransport(_fixed(200, _page([record])))
    connector = _connector(transport, objects={"prospects": "prospects"}, date_field="createdAt")
    rows = _rows(connector, "prospects")
    query = _query_of(transport.calls[0][0])
    assert query["createdAtAfterOrEqualTo"] == ["2026-01-01T10:00:00+00:00"]
    assert query["createdAtBefore"] == ["2026-01-01T12:00:01+00:00"]
    assert query["orderBy"] == ["createdAt ASC"]
    assert "updatedAtAfterOrEqualTo" not in query
    assert len(rows) == 1
    assert rows[0]["event_date"] == date(2026, 1, 1)  # derived from createdAt
    assert rows[0]["updated_at"] == datetime(2026, 1, 2, 9, 0, tzinfo=UTC)


def test_missing_declared_field_raises_with_zero_batches() -> None:
    record = {"id": 103, "createdAt": _z(_MICRO)}  # updatedAt dropped by the source
    transport = _FakeTransport(_fixed(200, _page([record])))
    connector = _connector(transport, objects={"prospects": "prospects"})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="declared field 'updated_at'") as excinfo:
        for batch in connector.extract("prospects", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert "prospects" in str(excinfo.value)


def test_undeclared_fields_leave_stream_unchanged() -> None:
    record = _record(103, _MICRO, email="pat@example.invalid", score=77.5)
    transport = _FakeTransport(_fixed(200, _page([record])))
    connector = _connector(transport, objects={"prospects": "prospects"})
    batches = list(connector.extract("prospects", WINDOW))
    spec = records_stream_spec("prospects")
    assert batches
    for batch in batches:
        assert batch.schema.equals(spec.schema, check_metadata=False)
    assert "email" not in batches[0].schema.names
    assert "score" not in batches[0].schema.names
    assert batches[0].to_pylist()[0]["id"] == 103


def test_tied_timestamps_ordered_by_id() -> None:
    tied = datetime(2026, 1, 1, 10, 30, tzinfo=UTC)
    records = [_record(200, tied), _record(199, tied)]  # server order interleaves ties
    transport = _FakeTransport(_fixed(200, _page(records)))
    rows = _rows(_connector(transport, objects={"prospects": "prospects"}), "prospects")
    assert [row["id"] for row in rows] == [199, 200]


def test_batches_are_capped_at_configured_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.pardot.connector._BATCH_ROWS", 2)
    moment = datetime(2026, 1, 1, 10, 30, tzinfo=UTC)
    records = [_record(300 + index, moment) for index in range(5)]
    transport = _FakeTransport(_fixed(200, _page(records)))
    connector = _connector(transport, objects={"prospects": "prospects"})
    batches = list(connector.extract("prospects", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    spec = records_stream_spec("prospects")
    assert all(batch.schema.equals(spec.schema, check_metadata=False) for batch in batches)


# --- API failure handling ---------------------------------------------------


def test_rejected_credentials_raise_with_reported_context() -> None:
    body = json.dumps({"errors": ["access_token is invalid, unknown, or malformed"]})
    transport = _FakeTransport(_fixed(401, body))
    connector = _connector(transport, objects={"prospects": "prospects"})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(PardotApiError) as excinfo:
        for batch in connector.extract("prospects", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert "HTTP 401" in str(excinfo.value)
    assert "access_token is invalid, unknown, or malformed" in str(excinfo.value)


def test_expired_page_token_raises_identifying_the_token() -> None:
    first = _page([_record(103, _MICRO)], token="expired-token-abc")

    def handle(url: str, headers: Mapping[str, str]) -> TransportResponse:
        if "nextPageToken" in url:
            return TransportResponse(
                status=400, body=json.dumps({"errors": ["nextPageToken is invalid or expired"]})
            )
        return TransportResponse(status=200, body=first)

    transport = _FakeTransport(handle)
    connector = _connector(transport, objects={"prospects": "prospects"})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(PardotApiError) as excinfo:
        for batch in connector.extract("prospects", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert "expired" in str(excinfo.value)  # the reported context names the token


def test_http_failure_raises_with_status() -> None:
    transport = _FakeTransport(_fixed(503, "Service Unavailable"))
    connector = _connector(transport, objects={"prospects": "prospects"})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(PardotApiError) as excinfo:
        for batch in connector.extract("prospects", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert "HTTP 503" in str(excinfo.value)
    assert "Service Unavailable" in str(excinfo.value)


def test_unreachable_endpoint_raises_connection_error() -> None:
    def handle(url: str, headers: Mapping[str, str]) -> TransportResponse:
        raise URLError("connection refused")

    transport = _FakeTransport(handle)
    connector = _connector(transport, objects={"prospects": "prospects"})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="could not be reached"):
        for batch in connector.extract("prospects", WINDOW):
            emitted.append(batch)
    assert emitted == []


def test_malformed_json_body_raises_parse_error() -> None:
    transport = _FakeTransport(_fixed(200, "<html>bad gateway</html>"))
    connector = _connector(transport, objects={"prospects": "prospects"})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="not valid JSON"):
        for batch in connector.extract("prospects", WINDOW):
            emitted.append(batch)
    assert emitted == []


def test_non_object_payload_raises_parse_error() -> None:
    transport = _FakeTransport(_fixed(200, "[1, 2, 3]"))
    connector = _connector(transport, objects={"prospects": "prospects"})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="JSON object"):
        for batch in connector.extract("prospects", WINDOW):
            emitted.append(batch)
    assert emitted == []


def test_payload_without_values_list_raises_parse_error() -> None:
    transport = _FakeTransport(_fixed(200, json.dumps({"items": []})))
    connector = _connector(transport, objects={"prospects": "prospects"})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="values"):
        for batch in connector.extract("prospects", WINDOW):
            emitted.append(batch)
    assert emitted == []


# --- contract acceptance (five mandated cases 1-3) --------------------------


def test_populated_window_passes_contract() -> None:
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"prospects": 3, "opportunities": 2}


def test_empty_window_yields_valid_zero_row_stream() -> None:
    connector = _connector(_by_collection({}))
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"prospects": 0, "opportunities": 0}
    batches = list(connector.extract("prospects", WINDOW))
    assert batches == []


def test_idempotent_rerun_emits_identical_batches() -> None:
    connector = _connector()
    first = [batch.to_pylist() for batch in connector.extract("prospects", WINDOW)]
    second = [batch.to_pylist() for batch in connector.extract("prospects", WINDOW)]
    assert first  # the rerun compared real rows, not two empty results
    assert first == second


# --- scaffold verification (1.1) --------------------------------------------


def test_stream_spec_rejects_non_utc_timestamps() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(name="naive", schema=pa.schema([pa.field("event_ts", pa.timestamp("us"))]))


def test_merge_stream_spec_requires_primary_key() -> None:
    with pytest.raises(ValueError, match="non-empty primary_key"):
        StreamSpec(name="mergeless", schema=PARDOT_RECORD_SCHEMA, write_mode="merge")
