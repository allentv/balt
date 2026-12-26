"""Unit tests for the HubSpot connector: checklist cases + drift scenarios.

All HTTP is faked through the ``transport=`` seam: sanitized inline JSON
pages, no network, no real credentials.
"""

import io
import json
from datetime import datetime, timedelta, timezone
from email.message import Message
from typing import Any
from urllib.error import HTTPError, URLError

import pyarrow as pa
import pytest

from balt.connectors.hubspot import (
    CONTACTS_SCHEMA,
    CONTACTS_SPEC,
    HubSpotConnector,
    HubSpotSettings,
)
from balt.contracts import ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

UTC = timezone.utc

SEARCH_URL = "https://api.hubspot.com/crm/objects/2026-09/contacts/search"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)

# 2026-01-01T10:00:00Z and 2026-01-01T12:00:00Z in epoch milliseconds.
WINDOW_START_MS = 1767261600000
WINDOW_END_MS = 1767268800000

PROJECTED_PROPERTIES = [
    "email",
    "firstname",
    "lastname",
    "lifecyclestage",
    "createdate",
    "lastmodifieddate",
]


def _ts(value: datetime) -> str:
    """HubSpot datetime properties serialize as epoch-millisecond strings."""
    return str(round(value.timestamp() * 1000))


def _record(record_id: str, modified: datetime, **properties: Any) -> dict[str, Any]:
    props: dict[str, Any] = {
        "email": f"{record_id}@example.test",
        "firstname": "Test",
        "lastname": "Contact",
        "lifecyclestage": "lead",
        "createdate": _ts(datetime(2026, 1, 1, 9, tzinfo=UTC)),
        "lastmodifieddate": _ts(modified),
    }
    props.update(properties)
    return {"id": record_id, "properties": props}


ROWS: list[dict[str, Any]] = [
    _record("ct-0003", datetime(2026, 1, 1, 10, tzinfo=UTC)),
    _record("ct-0001", datetime(2026, 1, 1, 10, 30, tzinfo=UTC)),
    _record("ct-0002", datetime(2026, 1, 1, 11, tzinfo=UTC)),
    _record("ct-0004", datetime(2026, 1, 1, 11, 59, 59, 999000, tzinfo=UTC)),
]


def _payload(
    records: list[dict[str, Any]], *, total: int | None = None, next_after: str | None = None
) -> bytes:
    body: dict[str, Any] = {
        "total": len(records) if total is None else total,
        "results": records,
    }
    if next_after is not None:
        body["paging"] = {"next": {"after": next_after, "link": "https://api.hubspot.test/next"}}
    return json.dumps(body).encode()


class _FakeTransport:
    """Records every request and replays canned search responses in order."""

    def __init__(self, pages: list[bytes | Exception]) -> None:
        self.requests: list[dict[str, Any]] = []
        self._pages = list(pages)

    def __call__(
        self, method: str, url: str, headers: dict[str, str] | Any, body: bytes | None
    ) -> bytes:
        self.requests.append(
            {"method": method, "url": url, "headers": dict(headers), "body": body}
        )
        if not self._pages:
            raise AssertionError(f"unexpected search request: {url}")
        page = self._pages.pop(0)
        if isinstance(page, Exception):
            raise page
        return page


def _connect(transport: _FakeTransport, token: str = "test-token") -> HubSpotConnector:
    return HubSpotConnector(token=token, transport=transport)


def _body(request: dict[str, Any]) -> dict[str, Any]:
    assert request["body"] is not None
    return json.loads(request["body"])


def _filters(request: dict[str, Any]) -> list[dict[str, Any]]:
    filter_groups = _body(request)["filterGroups"]
    assert len(filter_groups) == 1
    return filter_groups[0]["filters"]


def _emitted(connector: HubSpotConnector, window: ExtractWindow = WINDOW) -> list[dict[str, Any]]:
    return [
        record
        for batch in connector.extract("contacts", window)
        for record in batch.to_pylist()
    ]


@pytest.fixture(autouse=True)
def _no_hubspot_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_HUBSPOT_PRIVATE_APP_TOKEN", raising=False)


# --- scaffold + configuration (1.1, 1.2) ------------------------------------


def test_non_utc_timestamp_schema_rejected_by_stream_spec() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(
            name="bad",
            schema=pa.schema([pa.field("ts", pa.timestamp("us", tz="US/Eastern"))]),
        )


def test_env_token_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_HUBSPOT_PRIVATE_APP_TOKEN", "env-token")
    transport = _FakeTransport([_payload([])])
    list(HubSpotConnector(transport=transport).extract("contacts", WINDOW))
    assert transport.requests[0]["headers"]["Authorization"] == "Bearer env-token"


def test_constructor_token_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_HUBSPOT_PRIVATE_APP_TOKEN", "env-token")
    transport = _FakeTransport([_payload([])])
    list(_connect(transport, token="ctor-token").extract("contacts", WINDOW))
    assert transport.requests[0]["headers"]["Authorization"] == "Bearer ctor-token"


def test_missing_token_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_HUBSPOT_PRIVATE_APP_TOKEN"):
        HubSpotConnector().extract("contacts", WINDOW)


def test_unknown_stream_lists_contacts() -> None:
    with pytest.raises(KeyError, match=r"unknown stream 'deals'.*contacts"):
        HubSpotConnector().extract("deals", WINDOW)


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_HUBSPOT_PRIVATE_APP_TOKEN", "env-token")
    assert HubSpotSettings().private_app_token == "env-token"


def test_settings_description_names_environment_variable() -> None:
    description = HubSpotSettings.model_fields["private_app_token"].description
    assert description is not None
    assert "BALT_HUBSPOT_PRIVATE_APP_TOKEN" in description


# --- transport seam + request construction (2.1) ----------------------------


def test_search_request_url_auth_filters_sort_limit_properties() -> None:
    sub_ms_window = ExtractWindow(
        start=datetime(2026, 1, 1, 10, 0, 0, 123, tzinfo=UTC),  # floor to whole ms
        end=datetime(2026, 1, 1, 12, 0, 0, 456, tzinfo=UTC),  # ceil to whole ms
    )
    transport = _FakeTransport([_payload([])])
    list(_connect(transport).extract("contacts", sub_ms_window))
    request = transport.requests[0]
    assert request["method"] == "POST"
    assert request["url"] == SEARCH_URL
    assert request["headers"]["Authorization"] == "Bearer test-token"
    assert request["headers"]["Content-Type"] == "application/json"
    filters = _filters(request)
    assert filters == [
        {"propertyName": "lastmodifieddate", "operator": "GTE", "value": str(WINDOW_START_MS)},
        {"propertyName": "lastmodifieddate", "operator": "LT", "value": str(WINDOW_END_MS + 1)},
    ]
    body = _body(request)
    assert body["sorts"] == [{"propertyName": "lastmodifieddate", "direction": "ASCENDING"}]
    assert body["limit"] == 200
    assert body["properties"] == PROJECTED_PROPERTIES
    assert "after" not in body


# --- window semantics + pagination + projection (2.2) -----------------------


def test_half_open_boundary_records_kept_and_dropped() -> None:
    boundary_rows = [
        _record("before-start", datetime(2026, 1, 1, 9, 59, 59, tzinfo=UTC)),
        _record("at-start", datetime(2026, 1, 1, 10, tzinfo=UTC)),
        _record("near-end", datetime(2026, 1, 1, 11, 59, 59, 999000, tzinfo=UTC)),
        _record("at-end", datetime(2026, 1, 1, 12, tzinfo=UTC)),
    ]
    connector = _connect(_FakeTransport([_payload(boundary_rows)]))
    emitted = _emitted(connector)
    assert [record["id"] for record in emitted] == ["at-start", "near-end"]


def test_multi_page_window_follows_cursors_and_emits_all_records() -> None:
    page_one = [
        _record("ct-b", datetime(2026, 1, 1, 10, tzinfo=UTC)),
        _record("ct-z", datetime(2026, 1, 1, 10, 5, tzinfo=UTC)),
    ]
    page_two = [
        _record("ct-a", datetime(2026, 1, 1, 10, 5, tzinfo=UTC)),  # tie: id breaks
        _record("ct-c", datetime(2026, 1, 1, 10, 10, tzinfo=UTC)),
    ]
    transport = _FakeTransport(
        [_payload(page_one, total=4, next_after="200"), _payload(page_two, total=4)]
    )
    connector = _connect(transport)
    emitted = _emitted(connector)
    assert [record["id"] for record in emitted] == ["ct-b", "ct-a", "ct-z", "ct-c"]
    assert len(transport.requests) == 2
    assert "after" not in _body(transport.requests[0])
    assert _body(transport.requests[1])["after"] == "200"
    assert all(request["url"] == SEARCH_URL for request in transport.requests)


def test_record_repeated_across_page_boundary_emitted_once() -> None:
    repeated = _record("ct-dup", datetime(2026, 1, 1, 10, 5, tzinfo=UTC))
    transport = _FakeTransport(
        [
            _payload([repeated], total=2, next_after="200"),
            _payload(
                [
                    repeated,  # offset cursor repeats the boundary record
                    _record("ct-other", datetime(2026, 1, 1, 10, 10, tzinfo=UTC)),
                ],
                total=2,
            ),
        ]
    )
    connector = _connect(transport)
    emitted = _emitted(connector)
    assert [record["id"] for record in emitted] == ["ct-dup", "ct-other"]


def test_missing_declared_property_raises_with_zero_batches() -> None:
    record = _record("ct-0001", datetime(2026, 1, 1, 10, 30, tzinfo=UTC))
    del record["properties"]["lifecyclestage"]
    connector = _connect(_FakeTransport([_payload([record])]))
    batches = []
    with pytest.raises(ValueError, match=r"stream 'contacts': declared field 'lifecyclestage'"):
        for batch in connector.extract("contacts", WINDOW):
            batches.append(batch)
    assert batches == []


def test_large_window_flushes_multiple_batches() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 1, 12, tzinfo=UTC),
    )
    left = [
        _record(f"ct-l-{i}", datetime(2026, 1, 1, tzinfo=UTC) + timedelta(seconds=i))
        for i in range(5500)
    ]
    right = [
        _record(
            f"ct-r-{i}", datetime(2026, 1, 1, 6, tzinfo=UTC) + timedelta(seconds=i)
        )
        for i in range(5001)
    ]
    transport = _FakeTransport(
        [
            _payload([], total=10_000),  # at the search cap: split, discard
            _payload(left),
            _payload(right),
        ]
    )
    connector = _connect(transport)
    batches = list(connector.extract("contacts", window))
    assert [batch.num_rows for batch in batches] == [10_000, 501]
    for batch in batches:
        assert batch.schema.equals(CONTACTS_SPEC.schema, check_metadata=False)
    assert len(transport.requests) == 3


# --- search cap bisection (2.3) ----------------------------------------------


def test_capped_window_split_emits_every_record_once() -> None:
    left = [
        _record("ct-l1", datetime(2026, 1, 1, 10, 15, tzinfo=UTC)),
        _record("ct-l2", datetime(2026, 1, 1, 10, 45, tzinfo=UTC)),
    ]
    right = [
        _record("ct-r1", datetime(2026, 1, 1, 11, 15, tzinfo=UTC)),
        _record("ct-r2", datetime(2026, 1, 1, 11, 45, tzinfo=UTC)),
    ]
    transport = _FakeTransport(
        [
            _payload([], total=10_000),  # capped first query: split at the midpoint
            _payload(left),
            _payload(right),
        ]
    )
    connector = _connect(transport)
    emitted = _emitted(connector)
    assert [record["id"] for record in emitted] == ["ct-l1", "ct-l2", "ct-r1", "ct-r2"]
    assert len(emitted) == 4  # every record exactly once
    assert len(transport.requests) == 3
    midpoint_ms = WINDOW_START_MS + 3_600_000  # 2026-01-01T11:00:00Z
    assert [f["value"] for f in _filters(transport.requests[1])] == [
        str(WINDOW_START_MS),
        str(midpoint_ms),
    ]
    assert [f["value"] for f in _filters(transport.requests[2])] == [
        str(midpoint_ms),
        str(WINDOW_END_MS),
    ]


def test_unsplittable_capped_window_raises_naming_cap() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, 10, tzinfo=UTC),
        end=datetime(2026, 1, 1, 10, 0, 0, 1000, tzinfo=UTC),  # one millisecond wide
    )
    transport = _FakeTransport([_payload([], total=10_000)])
    connector = _connect(transport)
    with pytest.raises(ValueError, match="10,000"):
        list(connector.extract("contacts", window))
    assert len(transport.requests) == 1


# --- failure translation (3.1) -----------------------------------------------


def _http_error(url: str, code: int, reason: str, payload: dict[str, Any]) -> HTTPError:
    return HTTPError(
        url,
        code,
        reason,
        Message(),
        io.BytesIO(json.dumps(payload).encode()),
    )


def test_401_raises_permission_error_with_status_and_message() -> None:
    error = _http_error(
        SEARCH_URL,
        401,
        "Unauthorized",
        {"status": 401, "message": "The access token expired.", "correlationId": "corr-401"},
    )
    connector = _connect(_FakeTransport([error]))
    batches = []
    with pytest.raises(PermissionError) as info:
        for batch in connector.extract("contacts", WINDOW):
            batches.append(batch)
    message = str(info.value)
    assert "HTTP 401" in message
    assert "status=401" in message
    assert "The access token expired." in message
    assert "correlationId=corr-401" in message
    assert batches == []


def test_400_validation_error_includes_status_message_and_correlation_id() -> None:
    error = _http_error(
        SEARCH_URL,
        400,
        "Bad Request",
        {
            "status": "BAD_REQUEST",
            "message": "Property values were not valid",
            "correlationId": "corr-400",
        },
    )
    connector = _connect(_FakeTransport([error]))
    batches = []
    with pytest.raises(RuntimeError) as info:
        for batch in connector.extract("contacts", WINDOW):
            batches.append(batch)
    message = str(info.value)
    assert "HTTP 400" in message
    assert "status=BAD_REQUEST" in message
    assert "Property values were not valid" in message
    assert "correlationId=corr-400" in message
    assert batches == []


def test_429_rate_limit_raises_actionable_error() -> None:
    error = _http_error(
        SEARCH_URL,
        429,
        "Too Many Requests",
        {
            "status": 429,
            "message": "You have reached the secondly limit.",
            "correlationId": "corr-429",
        },
    )
    connector = _connect(_FakeTransport([error]))
    with pytest.raises(RuntimeError) as info:
        list(connector.extract("contacts", WINDOW))
    message = str(info.value)
    assert "HTTP 429" in message
    assert "rate limited" in message
    assert "5 requests per second" in message
    assert "You have reached the secondly limit." in message


def test_malformed_json_raises_value_error() -> None:
    connector = _connect(_FakeTransport([b"<html>gateway error</html>"]))
    with pytest.raises(ValueError, match="not valid JSON"):
        list(connector.extract("contacts", WINDOW))


def test_non_object_payload_raises_value_error() -> None:
    connector = _connect(_FakeTransport([b'"just a string"']))
    with pytest.raises(ValueError, match="must be a JSON object"):
        list(connector.extract("contacts", WINDOW))


def test_transport_failure_raises_connection_error() -> None:
    connector = _connect(_FakeTransport([URLError("connection refused")]))
    with pytest.raises(ConnectionError, match="could not be reached"):
        list(connector.extract("contacts", WINDOW))


def test_failed_second_page_emits_no_batches() -> None:
    error = _http_error(
        SEARCH_URL,
        500,
        "Internal Server Error",
        {"status": 500, "message": "temporarily unavailable", "correlationId": "corr-500"},
    )
    transport = _FakeTransport(
        [
            _payload(
                [_record("ct-0001", datetime(2026, 1, 1, 10, 5, tzinfo=UTC))],
                total=2,
                next_after="200",
            ),
            error,
        ]
    )
    connector = _connect(transport)
    batches = []
    with pytest.raises(RuntimeError, match="HTTP 500"):
        for batch in connector.extract("contacts", WINDOW):
            batches.append(batch)
    assert batches == []


# --- projection drift (2.2, 4.4) ---------------------------------------------


def test_undeclared_property_in_payload_leaves_stream_unchanged() -> None:
    record = _record(
        "ct-0001",
        datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
        hs_annual_revenue="1000",
    )
    connector = _connect(_FakeTransport([_payload([record])]))
    batches = list(connector.extract("contacts", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(CONTACTS_SPEC.schema, check_metadata=False)
    assert "hs_annual_revenue" not in batches[0].schema.names


def test_missing_declared_property_drift_raises_with_zero_batches() -> None:
    record = _record("ct-0001", datetime(2026, 1, 1, 10, 30, tzinfo=UTC))
    del record["properties"]["createdate"]
    connector = _connect(_FakeTransport([_payload([record])]))
    batches = []
    with pytest.raises(ValueError, match=r"stream 'contacts': declared field 'created_date'"):
        for batch in connector.extract("contacts", WINDOW):
            batches.append(batch)
    assert batches == []


def test_record_level_sparsity_emits_null_not_drift() -> None:
    sparse = _record("ct-0001", datetime(2026, 1, 1, 10, 30, tzinfo=UTC))
    del sparse["properties"]["lifecyclestage"]
    populated = _record("ct-0002", datetime(2026, 1, 1, 11, tzinfo=UTC))
    connector = _connect(_FakeTransport([_payload([sparse, populated])]))
    batches = list(connector.extract("contacts", WINDOW))
    assert len(batches) == 1
    by_id = {record["id"]: record for record in batches[0].to_pylist()}
    assert by_id["ct-0001"]["lifecyclestage"] is None
    assert by_id["ct-0002"]["lifecyclestage"] == "lead"


# --- contract acceptance (4.1-4.4) -------------------------------------------


def test_populated_window_passes_contract() -> None:
    connector = _connect(_FakeTransport([_payload(ROWS)]))
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"contacts": len(ROWS)}


def test_empty_window_yields_valid_zero_row_stream() -> None:
    connector = _connect(_FakeTransport([_payload([]), _payload([])]))
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"contacts": 0}
    batches = list(connector.extract("contacts", WINDOW))
    assert batches == []
    assert connector.streams()[0].schema.equals(CONTACTS_SCHEMA, check_metadata=False)


def test_idempotent_rerun_emits_identical_batches() -> None:
    def run() -> list[list[dict[str, Any]]]:
        connector = _connect(_FakeTransport([_payload(ROWS)]))
        return [batch.to_pylist() for batch in connector.extract("contacts", WINDOW)]

    first, second = run(), run()
    assert first == second
    assert [record["id"] for record in first[0]] == [
        "ct-0003",
        "ct-0001",
        "ct-0002",
        "ct-0004",
    ]


