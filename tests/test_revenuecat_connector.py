"""Unit tests for the RevenueCat connector: checklist cases + drift scenarios.

Both v2 endpoints are reached only through the injectable transport seam, so
every response is a sanitized inline fixture and no network is involved. The
five-case checklist (populated / empty / idempotent / error / schema drift)
from AGENTS.md is joined by the window, pagination, fan-out, and ordering
cases from this change's tasks.
"""

import json
import urllib.error
from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime, timedelta
from typing import Any
from urllib.parse import parse_qs, urlparse

import pyarrow as pa
import pytest

from balt.connectors.revenuecat import (
    SUBSCRIBERS_SPEC,
    TRANSACTIONS_SPEC,
    RevenueCatConnector,
    RevenueCatSettings,
    TransportResponse,
)
from balt.connectors.revenuecat import connector as revenuecat_connector
from balt.contracts import ExtractWindow, to_table
from balt.testing import assert_connector_contract

API_KEY = "sk_sanitized-revenuecat-key"
PROJECT_ID = "test-project"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 0, tzinfo=UTC),
    end=datetime(2026, 1, 1, 1, tzinfo=UTC),
)

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _at(minute: int, *, millisecond: int = 0) -> datetime:
    """A timestamp inside the canonical window (minute 0-59 of 2026-01-01)."""
    return datetime(2026, 1, 1, 0, minute, tzinfo=UTC) + timedelta(milliseconds=millisecond)


def _ms(moment: datetime) -> int:
    """Exact epoch milliseconds of a datetime (no float rounding)."""
    return (moment - _EPOCH) // timedelta(milliseconds=1)


def _customer(customer_id: str, first_seen: datetime, **fields: Any) -> dict[str, Any]:
    """One sanitized customer payload; ``fields`` override the declared defaults."""
    declared: dict[str, Any] = {
        "id": customer_id,
        "first_seen_at": _ms(first_seen),
        "last_seen_at": _ms(first_seen) + 60_000,
        "last_seen_app_version": "1.4.2",
        "last_seen_country": "US",
        "last_seen_platform": "ios",
        "last_seen_platform_version": "17.3",
        # Nested/marker fields the connector must drop at parse time.
        "active_entitlements": {"pro": {"expiration_date": None}},
        "attributes": {"tenant": {"value": "gate", "updated_at_ms": _ms(first_seen)}},
        "experiment": {"assignment_id": "exp-1"},
        "object": "customer",
        "project_id": PROJECT_ID,
    }
    declared.update(fields)
    return declared


def _purchase(
    purchase_id: str, customer_id: str, purchased_at: datetime, **fields: Any
) -> dict[str, Any]:
    """One sanitized purchase payload; ``fields`` override the declared defaults."""
    declared: dict[str, Any] = {
        "id": purchase_id,
        "customer_id": customer_id,
        "original_customer_id": customer_id,
        "product_id": "prod_monthly",
        "purchased_at": _ms(purchased_at),
        "revenue_in_usd": {
            "currency": "USD",
            "gross": 4.99,
            "commission": 0.6,
            "tax": 0.35,
            "proceeds": 4.04,
        },
        "quantity": 1,
        "status": "owned",
        "environment": "Production",
        "store": "APP_STORE",
        "store_purchase_identifier": "GPA-1234-5678-9012",
        "ownership": "PURCHASED",
        "country": "US",
        # Nested/marker fields the connector must drop at parse time.
        "entitlements": {"pro": {"purchase_date": _ms(purchased_at)}},
        "redemption": None,
        "object": "purchase",
    }
    declared.update(fields)
    return declared


def _list_page(
    items: list[dict[str, Any]], *, next_page: str | None = None
) -> TransportResponse:
    payload = {"object": "list", "items": items, "next_page": next_page}
    return TransportResponse(status=200, body=json.dumps(payload))


def _error(
    status: int,
    body: dict[str, Any] | str = "",
    *,
    headers: dict[str, str] | None = None,
) -> TransportResponse:
    if not isinstance(body, str):
        body = json.dumps(body)
    if not body:
        body = json.dumps({"code": "error", "message": "sanitized failure"})
    return TransportResponse(status=status, body=body, headers=headers or {})


class _FakeTransport:
    """Routes each request by URL substring to scripted, replayable responses.

    Routes are matched in order (``/customers?`` is the customer list,
    ``/customers/<id>/purchases`` one fan-out). Within a route the responses
    are consumed in order and the last one repeats, so multi-extraction tests
    (contract, idempotent rerun) replay without re-scripting.
    """

    def __init__(
        self,
        routes: list[tuple[str, list[TransportResponse]]] | None = None,
        *,
        error: Exception | None = None,
    ) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self._routes: list[tuple[str, list[TransportResponse]]] = [
            (marker, list(responses)) for marker, responses in (routes or [])
        ]
        self._error = error

    def __call__(self, url: str, headers: Mapping[str, str]) -> TransportResponse:
        self.calls.append((url, dict(headers)))
        if self._error is not None:
            raise self._error
        for marker, responses in self._routes:
            if marker in url:
                if not responses:
                    break
                if len(responses) > 1:
                    return responses.pop(0)
                return responses[0]
        raise AssertionError(f"unexpected transport call: {url}")


def _connector(transport: _FakeTransport | None = None) -> RevenueCatConnector:
    return RevenueCatConnector(
        API_KEY,
        PROJECT_ID,
        transport=transport if transport is not None else _FakeTransport(),
    )


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_revenuecat_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("BALT_REVENUECAT_API_KEY", "BALT_REVENUECAT_PROJECT_ID"):
        monkeypatch.delenv(name, raising=False)


# --- settings class (1.2) ----------------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_REVENUECAT_API_KEY", "env-api-key")
    monkeypatch.setenv("BALT_REVENUECAT_PROJECT_ID", "env-project")
    settings = RevenueCatSettings()  # no connector arguments involved
    assert settings.api_key == "env-api-key"
    assert settings.project_id == "env-project"
    for name, variable in (
        ("api_key", "BALT_REVENUECAT_API_KEY"),
        ("project_id", "BALT_REVENUECAT_PROJECT_ID"),
    ):
        description = RevenueCatSettings.model_fields[name].description or ""
        assert variable in description


# --- configuration (1.2) -----------------------------------------------------


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_REVENUECAT_API_KEY", "env-api-key")
    monkeypatch.setenv("BALT_REVENUECAT_PROJECT_ID", "env-project")
    transport = _FakeTransport([("/customers?", [_list_page([])])])
    list(RevenueCatConnector(transport=transport).extract("subscribers", WINDOW))
    url, headers = transport.calls[0]
    parsed = urlparse(url)
    assert parsed.path == "/v2/projects/env-project/customers"
    assert headers["Authorization"] == "Bearer env-api-key"


def test_constructor_config_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_REVENUECAT_API_KEY", "env-api-key")
    monkeypatch.setenv("BALT_REVENUECAT_PROJECT_ID", "env-project")
    transport = _FakeTransport([("/customers?", [_list_page([])])])
    list(_connector(transport).extract("subscribers", WINDOW))
    url, headers = transport.calls[0]
    parsed = urlparse(url)
    assert parsed.path == f"/v2/projects/{PROJECT_ID}/customers"
    assert headers["Authorization"] == f"Bearer {API_KEY}"


@pytest.mark.parametrize(
    ("config", "missing"),
    [
        ({"project_id": PROJECT_ID}, "BALT_REVENUECAT_API_KEY"),
        ({"api_key": API_KEY}, "BALT_REVENUECAT_PROJECT_ID"),
    ],
)
def test_missing_config_names_environment_variable(config: dict[str, str], missing: str) -> None:
    connector = RevenueCatConnector(**config, transport=_FakeTransport())
    with pytest.raises(ValueError, match=missing):
        connector.extract("subscribers", WINDOW)


# --- streams (1.2) -----------------------------------------------------------


def test_streams_declares_both_specs() -> None:
    assert _connector().streams() == (SUBSCRIBERS_SPEC, TRANSACTIONS_SPEC)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'subscribers'" in str(excinfo.value)
    assert "'transactions'" in str(excinfo.value)


# --- request construction (2.1) ----------------------------------------------


def test_transport_receives_customers_url_limit_and_bearer_header() -> None:
    transport = _FakeTransport([("/customers?", [_list_page([])])])
    list(_connector(transport).extract("subscribers", WINDOW))
    url, headers = transport.calls[0]
    parsed = urlparse(url)
    assert parsed.scheme == "https"
    assert parsed.netloc == "api.revenuecat.com"
    assert parsed.path == f"/v2/projects/{PROJECT_ID}/customers"
    assert parse_qs(parsed.query) == {"limit": ["100"]}
    assert headers["Authorization"] == f"Bearer {API_KEY}"


def test_purchases_url_quotes_customer_id_exactly_once() -> None:
    customer = _customer("$RCAnonymousID:abc123", _at(15))
    transport = _FakeTransport(
        [
            ("/customers?", [_list_page([customer])]),
            ("/purchases", [_list_page([])]),
        ]
    )
    list(_connector(transport).extract("transactions", WINDOW))
    purchase_urls = [url for url, _ in transport.calls if "/purchases" in url]
    assert len(purchase_urls) == 1
    assert "/customers/%24RCAnonymousID%3Aabc123/purchases" in purchase_urls[0]
    assert "%2524" not in purchase_urls[0]  # percent-encoded exactly once


def test_secret_key_is_scrubbed_from_any_echoed_text() -> None:
    assert (
        revenuecat_connector._scrub(f"https://api.revenuecat.com/x?key={API_KEY}", API_KEY)
        == "https://api.revenuecat.com/x?key=***"
    )


def test_secret_key_never_appears_in_error_messages() -> None:
    transport = _FakeTransport(
        [("/customers?", [_error(500, {"message": f"upstream echoed {API_KEY}"})])]
    )
    with pytest.raises(RuntimeError) as excinfo:
        list(_connector(transport).extract("subscribers", WINDOW))
    message = str(excinfo.value)
    assert API_KEY not in message
    assert "***" in message


# --- pagination (2.2) --------------------------------------------------------


def test_multi_page_walk_follows_every_cursor_exactly_once() -> None:
    cursor_b = f"/v2/projects/{PROJECT_ID}/customers?limit=100&starting_after=cust-b"
    cursor_c = f"/v2/projects/{PROJECT_ID}/customers?limit=100&starting_after=cust-c"
    transport = _FakeTransport(
        [
            (
                "/customers?",
                [
                    _list_page([_customer("cust-a", _at(15))], next_page=cursor_b),
                    _list_page([_customer("cust-b", _at(45))], next_page=cursor_c),
                    _list_page([_customer("cust-c", _at(55))]),
                ],
            )
        ]
    )
    rows = _rows_of(_connector(transport).extract("subscribers", WINDOW))
    assert [row["id"] for row in rows] == ["cust-a", "cust-b", "cust-c"]
    assert len(transport.calls) == 3
    first, second, third = (parse_qs(urlparse(call[0]).query) for call in transport.calls)
    assert first == {"limit": ["100"]}
    assert second["starting_after"] == ["cust-b"]
    assert third["starting_after"] == ["cust-c"]
    assert len({call[0] for call in transport.calls}) == 3  # each cursor requested once


def test_encoded_anonymous_cursor_is_followed_byte_for_byte() -> None:
    cursor_path = (
        f"/v2/projects/{PROJECT_ID}/customers"
        f"?limit=100&starting_after=%24RCAnonymousID%3Aabc123"
    )
    transport = _FakeTransport(
        [
            (
                "/customers?",
                [
                    _list_page([_customer("cust-a", _at(15))], next_page=cursor_path),
                    _list_page([_customer("$RCAnonymousID:abc123", _at(45))]),
                ],
            )
        ]
    )
    rows = _rows_of(_connector(transport).extract("subscribers", WINDOW))
    assert [row["id"] for row in rows] == ["cust-a", "$RCAnonymousID:abc123"]
    assert transport.calls[1][0] == "https://api.revenuecat.com" + cursor_path
    assert "%2524" not in transport.calls[1][0]  # never double-encoded


def test_repeated_cursor_raises_instead_of_looping() -> None:
    repeat = f"/v2/projects/{PROJECT_ID}/customers?limit=100"  # == the request just made
    transport = _FakeTransport(
        [("/customers?", [_list_page([_customer("cust-a", _at(15))], next_page=repeat)])]
    )
    with pytest.raises(RuntimeError, match="repeated cursor") as excinfo:
        list(_connector(transport).extract("subscribers", WINDOW))
    assert repeat in str(excinfo.value)
    assert len(transport.calls) == 1  # the loop never starts


# --- window semantics (3.1, 3.2, spec) ---------------------------------------


def test_subscribers_half_open_boundaries() -> None:
    customers = [
        _customer("cust-before", WINDOW.start - timedelta(milliseconds=1)),
        _customer("cust-at-start", WINDOW.start),
        _customer("cust-at-end", WINDOW.end),
    ]
    transport = _FakeTransport([("/customers?", [_list_page(customers)])])
    rows = _rows_of(_connector(transport).extract("subscribers", WINDOW))
    assert [row["id"] for row in rows] == ["cust-at-start"]


def test_transactions_half_open_boundaries() -> None:
    customer = _customer("cust-a", _at(5))
    purchases = [
        _purchase("pur-before", "cust-a", WINDOW.start - timedelta(milliseconds=1)),
        _purchase("pur-at-start", "cust-a", WINDOW.start),
        _purchase("pur-at-end", "cust-a", WINDOW.end),
    ]
    transport = _FakeTransport(
        [
            ("/customers?", [_list_page([customer])]),
            ("/purchases", [_list_page(purchases)]),
        ]
    )
    rows = _rows_of(_connector(transport).extract("transactions", WINDOW))
    assert [row["id"] for row in rows] == ["pur-at-start"]


def test_historical_window_is_independent_of_the_current_time() -> None:
    window = ExtractWindow(
        start=datetime(2023, 6, 15, tzinfo=UTC),
        end=datetime(2023, 6, 16, tzinfo=UTC),
    )
    customers = [
        _customer("cust-in", datetime(2023, 6, 15, 8, tzinfo=UTC)),
        _customer("cust-out", datetime(2023, 6, 16, 8, tzinfo=UTC)),
    ]
    transport = _FakeTransport([("/customers?", [_list_page(customers)])])
    rows = _rows_of(_connector(transport).extract("subscribers", window))
    assert [row["id"] for row in rows] == ["cust-in"]
    assert rows[0]["event_date"] == date(2023, 6, 15)


# --- subscribers projection and batching (3.1) -------------------------------


def test_nested_and_marker_fields_are_dropped() -> None:
    transport = _FakeTransport([("/customers?", [_list_page([_customer("cust-a", _at(15))])])])
    batches = list(_connector(transport).extract("subscribers", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(SUBSCRIBERS_SPEC.schema, check_metadata=False)
    for name in ("active_entitlements", "attributes", "experiment", "object", "project_id"):
        assert name not in batches[0].schema.names


def test_failure_on_a_later_page_emits_zero_batches() -> None:
    transport = _FakeTransport(
        [
            (
                "/customers?",
                [
                    _list_page(
                        [_customer("cust-a", _at(15))],
                        next_page=f"/v2/projects/{PROJECT_ID}/customers"
                        "?limit=100&starting_after=cust-b",
                    ),
                    _error(500, {"code": "server_error", "message": "boom"}),
                ],
            )
        ]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        emitted.extend(_connector(transport).extract("subscribers", WINDOW))
    assert "500" in str(excinfo.value)
    assert emitted == []


def test_rows_accumulate_into_batches_of_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(revenuecat_connector, "_BATCH_ROWS", 2)
    customers = [_customer(f"cust-{i}", _at(i + 1)) for i in range(5)]
    transport = _FakeTransport([("/customers?", [_list_page(customers)])])
    batches = list(_connector(transport).extract("subscribers", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(SUBSCRIBERS_SPEC.schema, check_metadata=False)


def test_page_order_is_not_trusted_emits_sorted_rows() -> None:
    tie_a = _customer("cust-a", _at(30))
    tie_b = _customer("cust-b", _at(30))  # first_seen_at tie
    late = _customer("cust-c", _at(50))
    shuffled = _FakeTransport([("/customers?", [_list_page([late, tie_b, tie_a])])])
    ordered = _FakeTransport([("/customers?", [_list_page([tie_a, tie_b, late])])])
    rows_shuffled = _rows_of(_connector(shuffled).extract("subscribers", WINDOW))
    rows_ordered = _rows_of(_connector(ordered).extract("subscribers", WINDOW))
    assert rows_shuffled == rows_ordered  # sorted by (first_seen_at, id), not page order
    assert [row["id"] for row in rows_shuffled] == ["cust-a", "cust-b", "cust-c"]


# --- transactions fan-out (3.2) ----------------------------------------------


def test_purchases_requested_for_every_walked_customer() -> None:
    # cust-b was created outside the window but can still buy inside it:
    # the fan-out must not pre-filter customers on their first_seen_at.
    inside = _customer("cust-a", _at(5))
    outside = _customer("cust-b", datetime(2025, 12, 1, tzinfo=UTC))
    transport = _FakeTransport(
        [
            ("/customers?", [_list_page([inside, outside])]),
            ("/customers/cust-a/purchases", [_list_page([_purchase("pur-a", "cust-a", _at(20))])]),
            ("/customers/cust-b/purchases", [_list_page([_purchase("pur-b", "cust-b", _at(40))])]),
        ]
    )
    rows = _rows_of(_connector(transport).extract("transactions", WINDOW))
    assert [row["id"] for row in rows] == ["pur-a", "pur-b"]
    fan_out = [url for url, _ in transport.calls if "/purchases" in url]
    assert len(fan_out) == 2  # one request per walked customer, never zero
    assert any("/customers/cust-a/purchases" in url for url in fan_out)
    assert any("/customers/cust-b/purchases" in url for url in fan_out)


def test_revenue_columns_flattened_from_revenue_in_usd() -> None:
    purchase = _purchase("pur-a", "cust-a", _at(20))
    transport = _FakeTransport(
        [
            ("/customers?", [_list_page([_customer("cust-a", _at(5))])]),
            ("/purchases", [_list_page([purchase])]),
        ]
    )
    rows = _rows_of(_connector(transport).extract("transactions", WINDOW))
    assert len(rows) == 1
    row = rows[0]
    assert row["revenue_currency"] == "USD"
    assert row["revenue_gross"] == pytest.approx(4.99)
    assert row["revenue_commission"] == pytest.approx(0.6)
    assert row["revenue_tax"] == pytest.approx(0.35)
    assert row["revenue_proceeds"] == pytest.approx(4.04)
    assert row["quantity"] == 1
    assert row["purchased_at"] == _at(20)
    assert row["event_date"] == date(2026, 1, 1)
    assert row["customer_id"] == "cust-a"
    assert row["original_customer_id"] == "cust-a"
    assert row["product_id"] == "prod_monthly"
    for name in ("entitlements", "redemption", "revenue_in_usd", "object"):
        assert name not in TRANSACTIONS_SPEC.schema.names


def test_purchase_null_revenue_and_country_emit_null() -> None:
    purchase = _purchase(
        "pur-free", "cust-a", _at(20), revenue_in_usd=None, country=None
    )
    transport = _FakeTransport(
        [
            ("/customers?", [_list_page([_customer("cust-a", _at(5))])]),
            ("/purchases", [_list_page([purchase])]),
        ]
    )
    rows = _rows_of(_connector(transport).extract("transactions", WINDOW))
    assert rows[0]["revenue_currency"] is None
    assert rows[0]["revenue_gross"] is None
    assert rows[0]["revenue_commission"] is None
    assert rows[0]["country"] is None


# --- schema drift (3.1, 3.2, spec) -------------------------------------------


def test_added_api_field_leaves_stream_unchanged() -> None:
    customer = _customer("cust-a", _at(15), futureCustomerField={"nested": True})
    purchase = _purchase("pur-a", "cust-a", _at(20), futurePurchaseField=7)
    transport = _FakeTransport(
        [
            ("/customers?", [_list_page([customer])]),
            ("/purchases", [_list_page([purchase])]),
        ]
    )
    for stream, spec in (("subscribers", SUBSCRIBERS_SPEC), ("transactions", TRANSACTIONS_SPEC)):
        batches = list(_connector(transport).extract(stream, WINDOW))
        assert len(batches) == 1
        assert batches[0].schema.equals(spec.schema, check_metadata=False)
        assert "futureCustomerField" not in batches[0].schema.names
        assert "futurePurchaseField" not in batches[0].schema.names


def test_missing_declared_field_raises_with_zero_batches_subscribers() -> None:
    customer = _customer("cust-a", _at(15))
    del customer["last_seen_country"]
    transport = _FakeTransport([("/customers?", [_list_page([customer])])])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        emitted.extend(_connector(transport).extract("subscribers", WINDOW))
    message = str(excinfo.value)
    assert "'subscribers'" in message
    assert "'last_seen_country'" in message
    assert emitted == []


def test_missing_declared_field_raises_with_zero_batches_transactions() -> None:
    purchase = _purchase("pur-a", "cust-a", _at(20))
    del purchase["status"]
    transport = _FakeTransport(
        [
            ("/customers?", [_list_page([_customer("cust-a", _at(5))])]),
            ("/purchases", [_list_page([purchase])]),
        ]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        emitted.extend(_connector(transport).extract("transactions", WINDOW))
    message = str(excinfo.value)
    assert "'transactions'" in message
    assert "'status'" in message
    assert emitted == []


def test_null_in_non_null_field_raises_with_zero_batches() -> None:
    customer = _customer("cust-a", _at(15), first_seen_at=None)
    transport = _FakeTransport([("/customers?", [_list_page([customer])])])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="first_seen_at"):
        emitted.extend(_connector(transport).extract("subscribers", WINDOW))
    assert emitted == []


# --- empty window (3.3, spec) ------------------------------------------------


def test_empty_window_yields_valid_zero_row_stream() -> None:
    transport = _FakeTransport(
        [
            ("/customers?", [_list_page([_customer("cust-a", WINDOW.end)])]),
            ("/purchases", [_list_page([_purchase("pur-a", "cust-a", WINDOW.end)])]),
        ]
    )
    connector = _connector(transport)
    for spec in connector.streams():
        assert list(connector.extract(spec.name, WINDOW)) == []
        table = to_table(spec, connector.extract(spec.name, WINDOW))
        assert table.num_rows == 0
        assert table.schema.equals(spec.schema, check_metadata=False)
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"subscribers": 0, "transactions": 0}


# --- failure translation (4.1, spec) -----------------------------------------


def test_401_names_rejected_credential_with_zero_batches() -> None:
    transport = _FakeTransport(
        [
            (
                "/customers?",
                [_error(401, {"code": "unauthorized", "message": "The API key is invalid."})],
            )
        ]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError) as excinfo:
        emitted.extend(_connector(transport).extract("subscribers", WINDOW))
    message = str(excinfo.value)
    assert "401" in message
    assert f"/v2/projects/{PROJECT_ID}/customers" in message
    assert "BALT_REVENUECAT_API_KEY" in message
    assert API_KEY not in message
    assert emitted == []


def test_403_names_missing_permission() -> None:
    transport = _FakeTransport(
        [
            (
                "/customers?",
                [_error(403, {"code": "forbidden", "message": "Missing permission."})],
            )
        ]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError) as excinfo:
        emitted.extend(_connector(transport).extract("subscribers", WINDOW))
    message = str(excinfo.value)
    assert "403" in message
    assert "customer_information:customers:read" in message
    assert emitted == []


def test_404_names_project_id_and_endpoint() -> None:
    transport = _FakeTransport(
        [("/customers?", [_error(404, {"code": "not_found", "message": "No such project."})])]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        emitted.extend(_connector(transport).extract("subscribers", WINDOW))
    message = str(excinfo.value)
    assert "404" in message
    assert f"/v2/projects/{PROJECT_ID}/customers" in message
    assert PROJECT_ID in message
    assert emitted == []


def test_404_on_purchases_names_customer_id() -> None:
    transport = _FakeTransport(
        [
            ("/customers?", [_list_page([_customer("cust-a", _at(5))])]),
            ("/purchases", [_error(404, {"code": "not_found", "message": "No such customer."})]),
        ]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        emitted.extend(_connector(transport).extract("transactions", WINDOW))
    message = str(excinfo.value)
    assert "404" in message
    assert "cust-a" in message
    assert "/purchases" in message
    assert emitted == []


def test_429_names_domain_limit_and_preserves_original_response() -> None:
    transport = _FakeTransport(
        [
            (
                "/customers?",
                [
                    _error(
                        429,
                        {
                            "message": "Rate limit exceeded.",
                            "retryable": True,
                            "backoff_ms": 5000,
                        },
                        headers={"Retry-After": "30"},
                    )
                ],
            )
        ]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        emitted.extend(_connector(transport).extract("subscribers", WINDOW))
    message = str(excinfo.value)
    assert "429" in message
    assert "Customer Information" in message
    assert "480" in message
    assert "Retry-After" in message
    assert "30" in message
    assert "backoff_ms: 5000" in message  # original response preserved
    assert "api.revenuecat.com" in message
    assert emitted == []
    assert len(transport.calls) == 1  # no automatic retry


def test_500_raises_with_status_endpoint_and_body_snippet() -> None:
    transport = _FakeTransport(
        [("/customers?", [_error(500, "<html>Internal Server Error</html>")])]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        emitted.extend(_connector(transport).extract("subscribers", WINDOW))
    message = str(excinfo.value)
    assert "500" in message
    assert f"/v2/projects/{PROJECT_ID}/customers" in message
    assert "Internal Server Error" in message
    assert emitted == []


def test_transport_failure_raises_connection_error() -> None:
    transport = _FakeTransport(error=urllib.error.URLError("timed out"))
    with pytest.raises(ConnectionError, match="timed out") as excinfo:
        list(_connector(transport).extract("subscribers", WINDOW))
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)


@pytest.mark.parametrize(
    "body",
    [
        "<html>not json</html>",
        '["not", "an", "object"]',
        '{"items": "not a list"}',
        '{"object": "list", "items": [1, 2], "next_page": null}',
    ],
)
def test_malformed_payload_raises_value_error_without_batches(body: str) -> None:
    transport = _FakeTransport([("/customers?", [TransportResponse(status=200, body=body)])])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="JSON"):
        emitted.extend(_connector(transport).extract("subscribers", WINDOW))
    assert emitted == []


# --- contract acceptance (3.3) -----------------------------------------------


def _populated_routes() -> list[tuple[str, list[TransportResponse]]]:
    """Two customers in the window, one in-window purchase each."""
    return [
        (
            "/customers?",
            [
                _list_page(
                    [_customer("cust-a", _at(15)), _customer("cust-b", _at(45))],
                    next_page=None,
                )
            ],
        ),
        ("/customers/cust-a/purchases", [_list_page([_purchase("pur-a", "cust-a", _at(20))])]),
        ("/customers/cust-b/purchases", [_list_page([_purchase("pur-b", "cust-b", _at(50))])]),
    ]


def test_populated_window_passes_contract_on_both_streams() -> None:
    connector = _connector(_FakeTransport(_populated_routes()))
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"subscribers": 2, "transactions": 2}
    subscribers = _rows_of(connector.extract("subscribers", WINDOW))
    assert [row["id"] for row in subscribers] == ["cust-a", "cust-b"]
    assert subscribers[0]["first_seen_at"] == _at(15)
    assert subscribers[0]["event_date"] == date(2026, 1, 1)
    transactions = _rows_of(connector.extract("transactions", WINDOW))
    assert [row["id"] for row in transactions] == ["pur-a", "pur-b"]
    assert transactions[0]["customer_id"] == "cust-a"


def test_idempotent_rerun_emits_identical_batches() -> None:
    connector = _connector(_FakeTransport(_populated_routes()))
    for spec in connector.streams():
        first = list(connector.extract(spec.name, WINDOW))
        second = list(connector.extract(spec.name, WINDOW))
        assert first  # populated
        assert len(first) == len(second)
        for left, right in zip(first, second, strict=True):
            assert left.schema == right.schema
            assert left.to_pylist() == right.to_pylist()
