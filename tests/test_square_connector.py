"""Unit tests for the Square connector: AGENTS.md's five mandated cases.

``GET /v2/payments`` and the three POST search endpoints are reached only
through the injectable transport seam, so every response is a sanitized
inline fixture and no network is involved. The five-case checklist
(populated / empty / idempotent / error / schema drift) from AGENTS.md is
joined by the request-construction, window, location, pagination, and
batching cases this change's tasks mandate.
"""

import json
import urllib.error
from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime
from typing import Any
from urllib.parse import parse_qs, urlparse

import pyarrow as pa
import pytest

from balt.connectors.square import (
    CATALOG_SPEC,
    CUSTOMERS_SPEC,
    ORDERS_SPEC,
    PAYMENTS_SPEC,
    SquareConnector,
    SquareSettings,
    TransportResponse,
)
from balt.contracts import ExtractWindow, StreamSpec, to_table
from balt.testing import assert_connector_contract

BASE_URL = "https://connect.example.com"
ACCESS_TOKEN = "sanitized-access-token"
LOCATION = "LOC-main"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)


# --- sanitized source fixtures -----------------------------------------------


def _payment(payment_id: str, created_at: str, **fields: Any) -> dict[str, Any]:
    declared: dict[str, Any] = {
        "updated_at": created_at,
        "app_id": "sq00app-000000000000000000000001",
        "location_id": LOCATION,
        "status": "COMPLETED",
        "amount_money": {"amount": 1500, "currency": "USD"},
    }
    declared.update(fields)
    return {"id": payment_id, "created_at": created_at, **declared}


def _order(order_id: str, created_at: str, **fields: Any) -> dict[str, Any]:
    declared: dict[str, Any] = {"updated_at": created_at, "location_id": LOCATION, "state": "OPEN"}
    declared.update(fields)
    return {"id": order_id, "created_at": created_at, **declared}


def _customer(customer_id: str, created_at: str, **fields: Any) -> dict[str, Any]:
    declared: dict[str, Any] = {"updated_at": created_at}
    declared.update(fields)
    return {"id": customer_id, "created_at": created_at, **declared}


def _object(object_id: str, created_at: str, **fields: Any) -> dict[str, Any]:
    declared: dict[str, Any] = {"type": "ITEM", "updated_at": created_at}
    declared.update(fields)
    return {"id": object_id, "created_at": created_at, **declared}


PAYMENT = _payment("pay-0001", "2026-01-01T10:30:00Z")
ORDER = _order("ord-0001", "2026-01-01T11:00:00Z")
CUSTOMER = _customer("cus-0001", "2026-01-01T10:15:00Z")
OBJECT = _object("obj-0001", "2026-01-01T10:45:00Z")

#: The same records as extract() must emit them, projected onto each spec
#: (``event_date`` derived from ``created_at``).
PAYMENT_ROW: dict[str, Any] = {
    "id": "pay-0001",
    "created_at": datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
    "updated_at": datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
    "app_id": "sq00app-000000000000000000000001",
    "location_id": LOCATION,
    "status": "COMPLETED",
    "amount": 1500,
    "currency": "USD",
    "event_date": date(2026, 1, 1),
}
ORDER_ROW: dict[str, Any] = {
    "id": "ord-0001",
    "created_at": datetime(2026, 1, 1, 11, 0, tzinfo=UTC),
    "updated_at": datetime(2026, 1, 1, 11, 0, tzinfo=UTC),
    "location_id": LOCATION,
    "state": "OPEN",
    "event_date": date(2026, 1, 1),
}
CUSTOMER_ROW: dict[str, Any] = {
    "id": "cus-0001",
    "created_at": datetime(2026, 1, 1, 10, 15, tzinfo=UTC),
    "updated_at": datetime(2026, 1, 1, 10, 15, tzinfo=UTC),
    "event_date": date(2026, 1, 1),
}
OBJECT_ROW: dict[str, Any] = {
    "id": "obj-0001",
    "type": "ITEM",
    "created_at": datetime(2026, 1, 1, 10, 45, tzinfo=UTC),
    "updated_at": datetime(2026, 1, 1, 10, 45, tzinfo=UTC),
    "event_date": date(2026, 1, 1),
}


def _page(key: str, records: list[dict[str, Any]], *, cursor: str | None = None) -> TransportResponse:
    payload: dict[str, Any] = {key: records}
    if cursor is not None:
        payload["cursor"] = cursor
    return TransportResponse(status=200, body=json.dumps(payload))


def _error(
    status: int, errors: list[dict[str, str]], *, headers: dict[str, str] | None = None
) -> TransportResponse:
    return TransportResponse(
        status=status, body=json.dumps({"errors": errors}), headers=headers or {}
    )


def _four_stream_pages() -> dict[str, list[TransportResponse]]:
    """One populated page per endpoint, as a fresh dict per run."""
    return {
        "/v2/payments": [_page("payments", [PAYMENT])],
        "/v2/orders/search": [_page("orders", [ORDER])],
        "/v2/customers/search": [_page("customers", [CUSTOMER])],
        "/v2/catalog/search": [_page("objects", [OBJECT])],
    }


class _FakeTransport:
    """Records every call; replays canned responses.

    ``responses`` (a flat FIFO) answers every call in order — the simple
    error-path tests. Otherwise responses route by URL path from ``pages``,
    each path holding a FIFO of responses; an exhausted or unlisted path
    answers an empty page for that endpoint, so windowed walks terminate.
    ``error`` raises instead of answering, simulating transport failures.
    """

    _EMPTY_KEYS = {
        "/v2/payments": "payments",
        "/v2/orders/search": "orders",
        "/v2/customers/search": "customers",
        "/v2/catalog/search": "objects",
        "/v2/locations": "locations",
    }

    def __init__(
        self,
        responses: list[TransportResponse] | None = None,
        *,
        pages: dict[str, list[TransportResponse]] | None = None,
        error: Exception | None = None,
    ) -> None:
        self.calls: list[tuple[str, dict[str, str], bytes | None]] = []
        self._responses = list(responses) if responses is not None else None
        self._pages = {path: list(queue) for path, queue in (pages or {}).items()}
        self._error = error

    def __call__(self, url: str, headers: Mapping[str, str], body: bytes | None) -> TransportResponse:
        self.calls.append((url, dict(headers), body))
        if self._error is not None:
            raise self._error
        if self._responses is not None:
            if not self._responses:
                raise AssertionError(f"unexpected transport call: {url}")
            return self._responses.pop(0)
        queue = self._pages.get(urlparse(url).path)
        if queue:
            return queue.pop(0)
        key = self._EMPTY_KEYS.get(urlparse(url).path)
        if key is None:
            raise AssertionError(f"unexpected transport call: {url}")
        return TransportResponse(status=200, body=json.dumps({key: []}))


def _connector(transport: _FakeTransport | None = None, **kwargs: Any) -> SquareConnector:
    kwargs.setdefault("access_token", ACCESS_TOKEN)
    kwargs.setdefault("base_url", BASE_URL)
    kwargs.setdefault("location_ids", (LOCATION,))
    return SquareConnector(
        **kwargs, transport=transport if transport is not None else _FakeTransport()
    )


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_square_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "BALT_SQUARE_ACCESS_TOKEN",
        "BALT_SQUARE_BASE_URL",
        "BALT_SQUARE_LOCATION_IDS",
        "BALT_SQUARE_API_VERSION",
    ):
        monkeypatch.delenv(name, raising=False)


# --- settings and configuration (2.1) ----------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SQUARE_ACCESS_TOKEN", "env-access-token")
    monkeypatch.setenv("BALT_SQUARE_BASE_URL", "https://env.example.com")
    monkeypatch.setenv("BALT_SQUARE_LOCATION_IDS", "LOC-a,LOC-b")
    monkeypatch.setenv("BALT_SQUARE_API_VERSION", "2026-06-01")
    settings = SquareSettings()  # no connector arguments involved
    assert settings.access_token == "env-access-token"
    assert settings.base_url == "https://env.example.com"
    assert settings.location_ids == ("LOC-a", "LOC-b")
    assert settings.api_version == "2026-06-01"
    for field_name, variable in (
        ("access_token", "BALT_SQUARE_ACCESS_TOKEN"),
        ("base_url", "BALT_SQUARE_BASE_URL"),
        ("location_ids", "BALT_SQUARE_LOCATION_IDS"),
        ("api_version", "BALT_SQUARE_API_VERSION"),
    ):
        description = SquareSettings.model_fields[field_name].description or ""
        assert variable in description


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SQUARE_ACCESS_TOKEN", "env-access-token")
    monkeypatch.setenv("BALT_SQUARE_BASE_URL", "https://env.example.com")
    transport = _FakeTransport(
        pages={"/v2/locations": [_page("locations", [{"id": "LOC-env"}])]}
    )
    list(SquareConnector(transport=transport).extract("payments", WINDOW))
    url, headers, _ = transport.calls[0]
    assert urlparse(url).netloc == "env.example.com"
    assert headers["Authorization"] == "Bearer env-access-token"
    assert urlparse(url).path == "/v2/locations"  # no override -> discovery first


def test_constructor_config_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SQUARE_ACCESS_TOKEN", "env-access-token")
    monkeypatch.setenv("BALT_SQUARE_BASE_URL", "https://env.example.com")
    transport = _FakeTransport(
        pages={"/v2/locations": [_page("locations", [{"id": "LOC-env"}])]}
    )
    list(
        SquareConnector(
            access_token=ACCESS_TOKEN, base_url=BASE_URL, transport=transport
        ).extract("payments", WINDOW)
    )
    url, headers, _ = transport.calls[0]
    assert urlparse(url).netloc == "connect.example.com"  # ctor base_url won over env
    assert headers["Authorization"] == f"Bearer {ACCESS_TOKEN}"  # ctor token won over env


def test_api_version_header_comes_from_constructor() -> None:
    transport = _FakeTransport()
    list(_connector(transport, api_version="2026-06-01").extract("payments", WINDOW))
    _, headers, _ = transport.calls[0]
    assert headers["Square-Version"] == "2026-06-01"


def test_location_ids_environment_override_skips_discovery(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SQUARE_ACCESS_TOKEN", ACCESS_TOKEN)
    monkeypatch.setenv("BALT_SQUARE_LOCATION_IDS", "LOC-a, LOC-b")
    transport = _FakeTransport()
    list(SquareConnector(base_url=BASE_URL, transport=transport).extract("payments", WINDOW))
    paths = [urlparse(url).path for url, _, _ in transport.calls]
    assert paths == ["/v2/payments", "/v2/payments"]
    location_ids = [parse_qs(urlparse(url).query)["location_id"] for url, _, _ in transport.calls]
    assert location_ids == [["LOC-a"], ["LOC-b"]]


def test_base_url_normalization_strips_slash_and_v2_suffix() -> None:
    transport = _FakeTransport()
    list(_connector(transport, base_url="https://square.example/v2/").extract("payments", WINDOW))
    url, _, _ = transport.calls[0]
    assert urlparse(url).netloc == "square.example"
    assert urlparse(url).path == "/v2/payments"


def test_base_url_without_scheme_rejected_naming_env_var() -> None:
    connector = _connector(base_url="square.example")
    with pytest.raises(ValueError, match="BALT_SQUARE_BASE_URL"):
        connector.extract("payments", WINDOW)


# --- streams and schema-as-code (1.2) ----------------------------------------


def test_streams_declares_the_four_fixed_specs() -> None:
    assert SquareConnector().streams() == (
        PAYMENTS_SPEC,
        ORDERS_SPEC,
        CUSTOMERS_SPEC,
        CATALOG_SPEC,
    )
    for spec in (PAYMENTS_SPEC, ORDERS_SPEC, CUSTOMERS_SPEC, CATALOG_SPEC):
        assert spec.write_mode == "overwrite_partition"
        assert spec.partition_by == ("event_date",)


def test_stream_spec_rejects_non_utc_timestamp() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(
            name="bad",
            schema=pa.schema([pa.field("created_at", pa.timestamp("us"))]),
        )


def test_stream_spec_rejects_partition_column_outside_schema() -> None:
    with pytest.raises(ValueError, match="not in schema"):
        StreamSpec(
            name="bad",
            schema=pa.schema([pa.field("id", pa.string())]),
            partition_by=("event_date",),
        )


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'payments'" in str(excinfo.value)
    assert "'catalog'" in str(excinfo.value)


# --- request construction (2.1, 2.2) ------------------------------------------


def test_payments_request_carries_window_query_sort_and_location() -> None:
    transport = _FakeTransport()
    list(_connector(transport).extract("payments", WINDOW))
    url, headers, body = transport.calls[0]
    parsed = urlparse(url)
    assert (parsed.scheme, parsed.netloc, parsed.path) == (
        "https",
        "connect.example.com",
        "/v2/payments",
    )
    query = parse_qs(parsed.query)
    assert query["begin_time"] == ["2026-01-01T10:00:00+00:00"]
    assert query["end_time"] == ["2026-01-01T12:00:00+00:00"]
    assert query["sort_field"] == ["CREATED_AT"]
    assert query["sort_order"] == ["ASC"]
    assert query["limit"] == ["100"]
    assert query["location_id"] == [LOCATION]
    assert "cursor" not in query
    assert headers["Authorization"] == f"Bearer {ACCESS_TOKEN}"
    assert headers["Square-Version"] == "2026-12-16"
    assert "Content-Type" not in headers  # GET carries no body
    assert body is None


def test_orders_request_body_filters_and_sorts() -> None:
    transport = _FakeTransport()
    list(_connector(transport, location_ids=("LOC-a", "LOC-b")).extract("orders", WINDOW))
    url, headers, body = transport.calls[0]
    assert urlparse(url).path == "/v2/orders/search"
    assert headers["Content-Type"] == "application/json"
    assert body is not None
    sent = json.loads(body)
    assert sent["location_ids"] == ["LOC-a", "LOC-b"]
    assert sent["query"]["filter"]["date_time_filter"]["created_at"] == {
        "start_at": "2026-01-01T10:00:00+00:00",
        "end_at": "2026-01-01T12:00:00+00:00",
    }
    assert sent["query"]["sort"] == {"field": "CREATED_AT", "order": "ASC"}
    assert sent["limit"] == 1000
    assert "cursor" not in sent


def test_customers_request_body_carries_created_at_filter() -> None:
    transport = _FakeTransport()
    list(_connector(transport).extract("customers", WINDOW))
    url, _, body = transport.calls[0]
    assert urlparse(url).path == "/v2/customers/search"
    assert body is not None
    sent = json.loads(body)
    assert sent["query"]["filter"]["created_at"] == {
        "start_at": "2026-01-01T10:00:00+00:00",
        "end_at": "2026-01-01T12:00:00+00:00",
    }
    assert sent["limit"] == 100


def test_catalog_begin_time_backs_off_one_millisecond() -> None:
    transport = _FakeTransport()
    list(_connector(transport).extract("catalog", WINDOW))
    url, _, body = transport.calls[0]
    assert urlparse(url).path == "/v2/catalog/search"
    assert body is not None
    sent = json.loads(body)
    assert sent["begin_time"] == "2026-01-01T09:59:59.999000+00:00"  # exclusive bound, 1 ms back
    assert sent["limit"] == 1000


# --- window semantics (2.2, spec "Window bounds drive every extraction") ------


def test_boundary_records_kept_at_start_dropped_at_end() -> None:
    payments = [
        _payment("pay-early", "2026-01-01T09:59:00Z"),
        _payment("pay-start", "2026-01-01T10:00:00Z"),
        _payment("pay-last", "2026-01-01T11:59:00Z"),
        _payment("pay-end", "2026-01-01T12:00:00Z"),
    ]
    transport = _FakeTransport(pages={"/v2/payments": [_page("payments", payments)]})
    rows = _rows_of(_connector(transport).extract("payments", WINDOW))
    # The server pre-filter returned all four; membership is decided client-side.
    assert [row["id"] for row in rows] == ["pay-start", "pay-last"]


def test_null_created_at_excludes_record_without_error() -> None:
    null_time = _payment("pay-null", "2026-01-01T10:10:00Z")
    null_time["created_at"] = None
    transport = _FakeTransport(
        pages={"/v2/payments": [_page("payments", [null_time, PAYMENT])]}
    )
    rows = _rows_of(_connector(transport).extract("payments", WINDOW))
    assert [row["id"] for row in rows] == ["pay-0001"]


def test_historical_window_bounds_drive_requests_not_wall_clock() -> None:
    window = ExtractWindow(
        start=datetime(2023, 6, 15, tzinfo=UTC),
        end=datetime(2023, 6, 16, tzinfo=UTC),
    )
    transport = _FakeTransport(
        pages={"/v2/payments": [_page("payments", [_payment("pay-0001", "2023-06-15T08:00:00Z")])]}
    )
    rows = _rows_of(_connector(transport).extract("payments", window))
    assert [row["id"] for row in rows] == ["pay-0001"]
    query = parse_qs(urlparse(transport.calls[0][0]).query)
    assert query["begin_time"] == ["2023-06-15T00:00:00+00:00"]
    assert query["end_time"] == ["2023-06-16T00:00:00+00:00"]


def test_offset_timestamp_parsed_to_utc_event_date() -> None:
    payment = _payment("pay-0001", "2026-01-01T12:30:00+02:00")
    transport = _FakeTransport(pages={"/v2/payments": [_page("payments", [payment])]})
    rows = _rows_of(_connector(transport).extract("payments", WINDOW))
    assert rows[0]["created_at"] == datetime(2026, 1, 1, 10, 30, tzinfo=UTC)
    assert rows[0]["event_date"] == date(2026, 1, 1)


def test_naive_timestamp_raises_naming_stream_and_column() -> None:
    payment = _payment("pay-0001", "2026-01-01T10:30:00")
    transport = _FakeTransport(pages={"/v2/payments": [_page("payments", [payment])]})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        emitted.extend(_connector(transport).extract("payments", WINDOW))
    message = str(excinfo.value)
    assert "'payments'" in message
    assert "'created_at'" in message
    assert "naive" in message
    assert emitted == []


# --- location scoping (2.2, spec "Location scopes are resolved") ---------------


def test_payments_walked_once_per_discovered_location() -> None:
    locations = _page("locations", [{"id": "LOC-a"}, {"id": "LOC-b"}])
    pages = {
        "/v2/locations": [locations],
        "/v2/payments": [
            _page("payments", [_payment("pay-0001", "2026-01-01T10:10:00Z")]),
            _page("payments", [_payment("pay-0002", "2026-01-01T10:20:00Z")]),
        ],
    }
    transport = _FakeTransport(pages=pages)
    rows = _rows_of(_connector(transport, location_ids=None).extract("payments", WINDOW))
    assert [row["id"] for row in rows] == ["pay-0001", "pay-0002"]
    calls = [(urlparse(url).path, parse_qs(urlparse(url).query)) for url, _, _ in transport.calls]
    assert [path for path, _ in calls] == ["/v2/locations", "/v2/payments", "/v2/payments"]
    assert calls[1][1]["location_id"] == ["LOC-a"]
    assert calls[2][1]["location_id"] == ["LOC-b"]
    # Both walks carry the identical window pre-filter.
    assert calls[1][1]["begin_time"] == calls[2][1]["begin_time"]


def test_order_location_ids_chunked_to_ten_per_request() -> None:
    locations = tuple(f"LOC-{index:02d}" for index in range(12))
    transport = _FakeTransport()
    list(_connector(transport, location_ids=locations).extract("orders", WINDOW))
    bodies = [body for _, _, body in transport.calls if body is not None]
    assert len(bodies) == 2
    sent = [json.loads(body) for body in bodies]
    assert [len(payload["location_ids"]) for payload in sent] == [10, 2]
    assert sent[0]["location_ids"] == list(locations[:10])
    assert sent[1]["location_ids"] == list(locations[10:])
    # Every chunk keeps the same filters and sort.
    for payload in sent:
        assert payload["query"]["sort"] == {"field": "CREATED_AT", "order": "ASC"}


# --- pagination, ordering, batching (2.2) --------------------------------------


def test_cursor_walk_repeats_original_query_with_only_cursor_added() -> None:
    pages = {
        "/v2/payments": [
            _page("payments", [_payment("pay-0001", "2026-01-01T10:10:00Z")], cursor="cursor-1"),
            _page("payments", [_payment("pay-0002", "2026-01-01T10:20:00Z")]),
        ]
    }
    transport = _FakeTransport(pages=pages)
    rows = _rows_of(_connector(transport).extract("payments", WINDOW))
    assert [row["id"] for row in rows] == ["pay-0001", "pay-0002"]
    assert len(transport.calls) == 2  # absent cursor terminates the walk
    first = parse_qs(urlparse(transport.calls[0][0]).query)
    second = parse_qs(urlparse(transport.calls[1][0]).query)
    assert "cursor" not in first
    assert second["cursor"] == ["cursor-1"]
    for query in (first, second):
        assert query["begin_time"] == ["2026-01-01T10:00:00+00:00"]
        assert query["end_time"] == ["2026-01-01T12:00:00+00:00"]
        assert query["location_id"] == [LOCATION]


def test_post_cursor_walk_resends_body_with_only_cursor_added() -> None:
    pages = {
        "/v2/orders/search": [
            _page("orders", [_order("ord-0001", "2026-01-01T10:10:00Z")], cursor="cursor-1"),
            _page("orders", [_order("ord-0002", "2026-01-01T10:20:00Z")]),
        ]
    }
    transport = _FakeTransport(pages=pages)
    rows = _rows_of(_connector(transport).extract("orders", WINDOW))
    assert [row["id"] for row in rows] == ["ord-0001", "ord-0002"]
    assert len(transport.calls) == 2
    first_body, second_body = transport.calls[0][2], transport.calls[1][2]
    assert first_body is not None and second_body is not None
    first = json.loads(first_body)
    second = json.loads(second_body)
    assert "cursor" not in first
    assert second["cursor"] == "cursor-1"
    del second["cursor"]
    assert second == first


def test_rows_flushed_at_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.square.connector._BATCH_ROWS", 2)
    payments = [
        _payment(f"pay-000{i}", f"2026-01-01T10:0{i}:00Z") for i in range(1, 6)
    ]
    transport = _FakeTransport(pages={"/v2/payments": [_page("payments", payments)]})
    batches = list(_connector(transport).extract("payments", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(PAYMENTS_SPEC.schema, check_metadata=False)


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") ------


def test_1_populated_window_matches_spec() -> None:
    transport = _FakeTransport(pages=_four_stream_pages())
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"payments": 1, "orders": 1, "customers": 1, "catalog": 1}


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    connector = _connector()  # default fake transport answers empty pages forever
    for spec in connector.streams():
        assert list(connector.extract(spec.name, WINDOW)) == []
        table = to_table(spec, connector.extract(spec.name, WINDOW))
        assert table.num_rows == 0
        assert table.schema.equals(spec.schema, check_metadata=False)
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"payments": 0, "orders": 0, "customers": 0, "catalog": 0}


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    def run() -> list[dict[str, Any]]:
        connector = _connector(_FakeTransport(pages=_four_stream_pages()))
        return [
            row
            for spec in connector.streams()
            for row in _rows_of(connector.extract(spec.name, WINDOW))
        ]

    first, second = run(), run()
    assert first == second
    assert first == [PAYMENT_ROW, ORDER_ROW, CUSTOMER_ROW, OBJECT_ROW]


@pytest.mark.parametrize(
    ("config", "missing"),
    [
        ({}, "BALT_SQUARE_ACCESS_TOKEN"),
        ({"access_token": ""}, "BALT_SQUARE_ACCESS_TOKEN"),
    ],
)
def test_4_missing_config_names_environment_variable(config: dict[str, str], missing: str) -> None:
    connector = SquareConnector(**config, transport=_FakeTransport())
    with pytest.raises(ValueError, match=missing):
        connector.extract("payments", WINDOW)


def test_4_401_raises_authentication_error_with_category_and_code() -> None:
    transport = _FakeTransport(
        responses=[
            _error(
                401,
                [
                    {
                        "category": "AUTHENTICATION",
                        "code": "UNAUTHORIZED",
                        "detail": "The provided access token has expired.",
                    }
                ],
            )
        ]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError) as excinfo:
        emitted.extend(_connector(transport).extract("payments", WINDOW))
    message = str(excinfo.value)
    assert "401" in message
    assert "/v2/payments" in message
    assert "AUTHENTICATION" in message
    assert "UNAUTHORIZED" in message
    assert "BALT_SQUARE_ACCESS_TOKEN" in message
    assert "expired" in message
    assert emitted == []
    assert len(transport.calls) == 1  # no in-process retry


def test_4_429_raises_rate_limited_code_without_retry() -> None:
    transport = _FakeTransport(
        responses=[
            _error(
                429,
                [
                    {
                        "category": "RATE_LIMIT_ERROR",
                        "code": "RATE_LIMITED",
                        "detail": "Too many requests.",
                    }
                ],
            )
        ]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        emitted.extend(_connector(transport).extract("payments", WINDOW))
    message = str(excinfo.value)
    assert "429" in message
    assert "/v2/payments" in message
    assert "RATE_LIMIT_ERROR" in message
    assert "RATE_LIMITED" in message
    assert "Too many requests." in message
    assert emitted == []
    assert len(transport.calls) == 1  # no in-process retry


def test_4_429_without_envelope_still_names_rate_limited() -> None:
    transport = _FakeTransport(
        responses=[TransportResponse(status=429, body=json.dumps({"errors": []}))]
    )
    with pytest.raises(RuntimeError, match="RATE_LIMITED") as excinfo:
        list(_connector(transport).extract("payments", WINDOW))
    assert "RATE_LIMIT_ERROR" in str(excinfo.value)
    assert len(transport.calls) == 1


@pytest.mark.parametrize(
    ("body", "needle"),
    [
        ("<html>not json</html>", "malformed JSON"),
        (json.dumps({"error": "bad request"}), "'payments' list"),
    ],
)
def test_4_malformed_payload_raises_value_error_naming_endpoint(
    body: str, needle: str
) -> None:
    transport = _FakeTransport([TransportResponse(status=200, body=body)])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=needle) as excinfo:
        emitted.extend(_connector(transport).extract("payments", WINDOW))
    assert "/v2/payments" in str(excinfo.value)
    assert emitted == []


def test_4_unreachable_host_preserves_original_failure() -> None:
    transport = _FakeTransport(error=urllib.error.URLError(ConnectionRefusedError(111, "refused")))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="refused") as excinfo:
        emitted.extend(_connector(transport).extract("payments", WINDOW))
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)
    assert emitted == []


def test_5_undeclared_source_fields_leave_stream_unchanged() -> None:
    payment = _payment(
        "pay-0001",
        "2026-01-01T10:30:00Z",
        note="customer asked for receipt",
        card_details={"card": {"brand": "VISA"}},
        external_id="ext-0001",
    )
    transport = _FakeTransport(pages={"/v2/payments": [_page("payments", [payment])]})
    batches = list(_connector(transport).extract("payments", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(PAYMENTS_SPEC.schema, check_metadata=False)
    for name in ("note", "card_details", "external_id"):
        assert name not in batches[0].schema.names


def test_5_declared_column_missing_from_every_record_raises_with_zero_batches() -> None:
    payment = _payment("pay-0001", "2026-01-01T10:30:00Z")
    del payment["status"]
    transport = _FakeTransport(pages={"/v2/payments": [_page("payments", [payment])]})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        emitted.extend(_connector(transport).extract("payments", WINDOW))
    message = str(excinfo.value)
    assert "'payments'" in message
    assert "'status'" in message
    assert emitted == []


def test_5_sparse_records_null_fill_instead_of_raising() -> None:
    sparse = _payment("pay-0002", "2026-01-01T10:40:00Z")
    del sparse["amount_money"]  # absent on this record, present on PAYMENT
    transport = _FakeTransport(pages={"/v2/payments": [_page("payments", [PAYMENT, sparse])]})
    rows = _rows_of(_connector(transport).extract("payments", WINDOW))
    assert [row["id"] for row in rows] == ["pay-0001", "pay-0002"]
    assert rows[0]["amount"] == 1500
    assert rows[1]["amount"] is None
    assert rows[1]["currency"] is None


