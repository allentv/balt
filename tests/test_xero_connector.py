"""Unit tests for the Xero connector: AGENTS.md's five mandated cases + design coverage.

All HTTP is faked through the ``transport=`` seam: a canned token response and
sanitized inline JSON envelopes for the three streams — no network, no real
credentials. Covers the five mandated cases (populated window, empty window,
idempotent rerun, error handling, schema drift) plus query-string construction,
boundary filtering, pagination termination, refresh-token shape and rotation
persistence, and 429 rate-limit surfacing without in-process retry.
"""

import io
import json
from base64 import b64encode
from collections.abc import Iterator
from datetime import UTC, date, datetime
from email.message import Message
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit

import pyarrow as pa
import pytest

from balt.connectors.xero import (
    CONTACTS_SPEC,
    INVOICES_SPEC,
    PAYMENTS_SPEC,
    XeroConnector,
    XeroSettings,
)
from balt.contracts import ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

TOKEN_URL = "https://identity.xero.com/connect/token"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)

_EPOCH_2026_01_01 = 1767225600  # 2026-01-01T00:00:00Z in epoch seconds


def _ms(hour: int, minute: int = 0, second: int = 0, millis: int = 0) -> int:
    """Epoch milliseconds for a wall time on 2026-01-01 (UTC)."""
    return (_EPOCH_2026_01_01 + hour * 3600 + minute * 60 + second) * 1000 + millis


def _invoice(updated_ms: int, **overrides: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "InvoiceID": "inv-0001",
        "InvoiceNumber": "INV-0001",
        "Type": "ACCREC",
        "Status": "AUTHORISED",
        "DateString": "2026-01-01",
        "DueDateString": "2026-01-15",
        "CurrencyCode": "USD",
        "SubTotal": "100.00",
        "Total": "110.00",
        "TotalTax": "10.00",
        "AmountPaid": "0.00",
        "AmountDue": "110.00",
        "Contact": {"ContactID": "contact-0001", "Name": "Acme Pty Ltd"},
        "UpdatedDateUTC": f"/Date({updated_ms}+0000)/",
        # Undeclared source fields — must never reach the output.
        "LineItems": [{"Description": "consulting"}],
        "Warnings": None,
    }
    record.update(overrides)
    return record


def _contact(updated_ms: int, **overrides: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "ContactID": "contact-0001",
        "ContactStatus": "ACTIVE",
        "Name": "Acme Pty Ltd",
        "EmailAddress": "ap@example.com",
        "IsSupplier": False,
        "IsCustomer": True,
        "DefaultCurrency": "USD",
        "UpdatedDateUTC": f"/Date({updated_ms}+0000)/",
        "Balances": {"AmountDue": 0.0},
    }
    record.update(overrides)
    return record


def _payment(updated_ms: int, **overrides: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "PaymentID": "pay-0001",
        "Date": "2026-01-01",
        "Amount": "110.00",
        "Reference": "INV-0001",
        "Status": "AUTHORISED",
        "PaymentType": "ACCREC",
        "IsReconciled": False,
        "UpdatedDateUTC": f"/Date({updated_ms}+0000)/",
    }
    record.update(overrides)
    return record


def _envelope(
    resource: str, records: list[dict[str, Any]], *, page: int = 1, page_count: int = 1
) -> bytes:
    return json.dumps(
        {
            "pagination": {
                "page": page,
                "pageSize": 100,
                "pageCount": page_count,
                "itemCount": len(records),
            },
            resource: records,
        }
    ).encode()


class _FakeTransport:
    """Records every request and replays canned token/data responses in order."""

    def __init__(
        self,
        *,
        token: bytes | Exception | None = None,
        pages: dict[str, list[bytes | Exception]] | None = None,
    ) -> None:
        self.requests: list[dict[str, Any]] = []
        self._token: bytes | Exception = (
            b'{"access_token": "test-access-token", "refresh_token": "test-refresh-2"}'
            if token is None
            else token
        )
        self._pages: dict[str, list[bytes | Exception]] | None = (
            {resource: list(queue) for resource, queue in pages.items()}
            if pages is not None
            else None
        )

    def __call__(
        self, method: str, url: str, headers: dict[str, str] | Any, body: bytes | None
    ) -> bytes:
        self.requests.append({"method": method, "url": url, "headers": dict(headers), "body": body})
        if url.endswith("/connect/token"):
            if isinstance(self._token, Exception):
                raise self._token
            return self._token
        resource = urlsplit(url).path.rsplit("/", 1)[-1]
        if self._pages is None:
            return _envelope(resource, [])  # default: a valid empty page per stream
        queue = self._pages.get(resource, [])
        if not queue:
            raise AssertionError(f"unexpected page request: {url}")
        page = queue.pop(0)
        if isinstance(page, Exception):
            raise page
        return page


def _token_requests(transport: _FakeTransport) -> list[dict[str, Any]]:
    return [request for request in transport.requests if request["method"] == "POST"]


def _data_requests(transport: _FakeTransport) -> list[dict[str, Any]]:
    return [request for request in transport.requests if request["method"] == "GET"]


def _connector(tmp_path: Path, transport: _FakeTransport | None = None) -> XeroConnector:
    token_file = tmp_path / "refresh_token"
    token_file.write_text("stored-refresh-token\n", encoding="utf-8")
    return XeroConnector(
        client_id="test-client-id",
        client_secret="test-client-secret",
        tenant_id="test-tenant-id",
        refresh_token_file=str(token_file),
        transport=transport if transport is not None else _FakeTransport(),
    )


def _set_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    token_file = tmp_path / "refresh_token"
    token_file.write_text("env-refresh-token\n", encoding="utf-8")
    monkeypatch.setenv("BALT_XERO_CLIENT_ID", "env-client-id")
    monkeypatch.setenv("BALT_XERO_CLIENT_SECRET", "env-client-secret")
    monkeypatch.setenv("BALT_XERO_TENANT_ID", "env-tenant-id")
    monkeypatch.setenv("BALT_XERO_REFRESH_TOKEN_FILE", str(token_file))
    return token_file


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for variable in (
        "BALT_XERO_CLIENT_ID",
        "BALT_XERO_CLIENT_SECRET",
        "BALT_XERO_TENANT_ID",
        "BALT_XERO_REFRESH_TOKEN_FILE",
    ):
        monkeypatch.delenv(variable, raising=False)


# --- configuration and streams (tasks 1.2, 2.1) ------------------------------


def test_streams_declare_exactly_the_three_fixed_specs() -> None:
    connector = XeroConnector(transport=_FakeTransport())
    assert connector.streams() == (INVOICES_SPEC, CONTACTS_SPEC, PAYMENTS_SPEC)
    assert [spec.name for spec in connector.streams()] == ["invoices", "contacts", "payments"]


def test_stream_spec_rejects_non_utc_timestamps_and_unknown_partition() -> None:
    naive = pa.schema(
        [pa.field("event_ts", pa.timestamp("us")), pa.field("event_date", pa.date32())]
    )
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(name="bad", schema=naive, partition_by=("event_date",))
    with pytest.raises(ValueError, match="not in schema"):
        StreamSpec(name="bad", schema=INVOICES_SPEC.schema, partition_by=("nope",))


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_XERO_CLIENT_ID", "env-client-id")
    monkeypatch.setenv("BALT_XERO_CLIENT_SECRET", "env-client-secret")
    monkeypatch.setenv("BALT_XERO_TENANT_ID", "env-tenant-id")
    monkeypatch.setenv("BALT_XERO_REFRESH_TOKEN_FILE", "/tmp/xero-refresh")
    settings = XeroSettings()
    assert settings.client_id == "env-client-id"
    assert settings.client_secret == "env-client-secret"
    assert settings.tenant_id == "env-tenant-id"
    assert settings.refresh_token_file == "/tmp/xero-refresh"
    for field_name, variable in (
        ("client_id", "BALT_XERO_CLIENT_ID"),
        ("client_secret", "BALT_XERO_CLIENT_SECRET"),
        ("tenant_id", "BALT_XERO_TENANT_ID"),
        ("refresh_token_file", "BALT_XERO_REFRESH_TOKEN_FILE"),
    ):
        description = XeroSettings.model_fields[field_name].description or ""
        assert variable in description


def test_env_config_used_when_constructor_omits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_env(tmp_path, monkeypatch)
    transport = _FakeTransport()
    list(XeroConnector(transport=transport).extract("invoices", WINDOW))
    token_request = _token_requests(transport)[0]
    assert token_request["url"] == TOKEN_URL
    form = parse_qs(token_request["body"].decode())
    assert form["grant_type"] == ["refresh_token"]
    assert form["refresh_token"] == ["env-refresh-token"]
    data_request = _data_requests(transport)[0]
    assert data_request["headers"]["Xero-Tenant-Id"] == "env-tenant-id"


def test_constructor_overrides_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_env(tmp_path, monkeypatch)
    transport = _FakeTransport()
    connector = XeroConnector(tenant_id="ctor-tenant-id", transport=transport)
    list(connector.extract("invoices", WINDOW))
    data_request = _data_requests(transport)[0]
    assert data_request["headers"]["Xero-Tenant-Id"] == "ctor-tenant-id"


@pytest.mark.parametrize(
    ("overrides", "missing"),
    [
        ({}, "BALT_XERO_CLIENT_ID"),
        ({"client_id": "only-id"}, "BALT_XERO_CLIENT_SECRET"),
        ({"client_id": "id", "client_secret": "secret"}, "BALT_XERO_TENANT_ID"),
        (
            {"client_id": "id", "client_secret": "secret", "tenant_id": "tenant"},
            "BALT_XERO_REFRESH_TOKEN_FILE",
        ),
    ],
)
def test_missing_config_names_environment_variable(
    overrides: dict[str, str], missing: str
) -> None:
    connector = XeroConnector(**overrides, transport=_FakeTransport())
    with pytest.raises(ValueError, match=missing):
        connector.extract("invoices", WINDOW)


def test_unusable_refresh_token_file_names_environment_variable(tmp_path: Path) -> None:
    empty = tmp_path / "empty_token"
    empty.write_text("  \n", encoding="utf-8")
    for token_file in (tmp_path / "missing_token", empty):
        connector = XeroConnector(
            client_id="id",
            client_secret="secret",
            tenant_id="tenant",
            refresh_token_file=str(token_file),
            transport=_FakeTransport(),
        )
        with pytest.raises(ValueError, match="BALT_XERO_REFRESH_TOKEN_FILE"):
            connector.extract("invoices", WINDOW)


def test_unknown_stream_lists_configured_names(tmp_path: Path) -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector(tmp_path).extract("journal_entries", WINDOW)
    for name in ("'invoices'", "'contacts'", "'payments'"):
        assert name in str(excinfo.value)


# --- authentication: refresh once per extract, rotation persisted (task 2.1) -


def test_token_request_shape_uses_basic_auth_and_refresh_grant(tmp_path: Path) -> None:
    transport = _FakeTransport()
    list(_connector(tmp_path, transport).extract("invoices", WINDOW))
    token_request = _token_requests(transport)[0]
    assert token_request["url"] == TOKEN_URL
    expected = b64encode(b"test-client-id:test-client-secret").decode()
    assert token_request["headers"]["Authorization"] == f"Basic {expected}"
    assert token_request["headers"]["Content-Type"] == "application/x-www-form-urlencoded"
    form = parse_qs(token_request["body"].decode())
    assert form["grant_type"] == ["refresh_token"]
    assert form["refresh_token"] == ["stored-refresh-token"]


def test_data_requests_are_get_only_with_bearer_tenant_and_accept(
    tmp_path: Path,
) -> None:
    transport = _FakeTransport()
    list(_connector(tmp_path, transport).extract("invoices", WINDOW))
    assert len(_token_requests(transport)) == 1
    data_request = _data_requests(transport)[0]
    assert data_request["method"] == "GET"
    assert data_request["headers"]["Authorization"] == "Bearer test-access-token"
    assert data_request["headers"]["Xero-Tenant-Id"] == "test-tenant-id"
    assert data_request["headers"]["Accept"] == "application/json"


def test_rotated_refresh_token_is_persisted_to_the_file(tmp_path: Path) -> None:
    transport = _FakeTransport()  # token body carries refresh_token "test-refresh-2"
    list(_connector(tmp_path, transport).extract("invoices", WINDOW))
    stored = (tmp_path / "refresh_token").read_text(encoding="utf-8")
    assert stored == "test-refresh-2\n"
    mode = (tmp_path / "refresh_token").stat().st_mode & 0o777
    assert mode == 0o600


def test_token_response_without_refresh_token_keeps_previous_value(tmp_path: Path) -> None:
    transport = _FakeTransport(token=b'{"access_token": "test-access-token"}')
    list(_connector(tmp_path, transport).extract("invoices", WINDOW))
    stored = (tmp_path / "refresh_token").read_text(encoding="utf-8")
    assert stored == "stored-refresh-token\n"


def test_token_response_without_access_token_raises_naming_token_endpoint(
    tmp_path: Path,
) -> None:
    transport = _FakeTransport(token=b'{"refresh_token": "test-refresh-2"}')
    connector = _connector(tmp_path, transport)
    with pytest.raises(ValueError, match=r"connect/token.*access_token"):
        connector.extract("invoices", WINDOW)


# --- window semantics + query construction (task 2.2) ------------------------


def test_query_string_where_widening_page_and_page_size(tmp_path: Path) -> None:
    transport = _FakeTransport()
    connector = _connector(tmp_path, transport)
    for stream in ("invoices", "contacts", "payments"):
        list(connector.extract(stream, WINDOW))
    # Floor -1 day; ceiling of 12:00 is 2026-01-02, +1 day.
    expected_where = (
        "UpdatedDateUTC>=DateTime(2025,12,31) and UpdatedDateUTC<DateTime(2026,01,03)"
    )
    data_requests = _data_requests(transport)
    assert len(data_requests) == 3
    for request, resource in zip(
        data_requests, ("Invoices", "Contacts", "Payments"), strict=True
    ):
        split = urlsplit(request["url"])
        assert split.scheme == "https"
        assert split.netloc == "api.xero.com"
        assert split.path == f"/api.xro/2.0/{resource}"
        params = parse_qs(split.query)
        assert params["where"] == [expected_where]  # one percent-encoding pass
        assert params["page"] == ["1"]
        assert params["pageSize"] == ["100"]
        assert "order" not in params  # API default already ties UpdatedDateUTC with id


def test_half_open_window_keeps_start_drops_end(tmp_path: Path) -> None:
    boundary = [
        _invoice(_ms(9, 59, 59, 999), InvoiceID="before-start"),
        _invoice(_ms(10), InvoiceID="at-start"),
        _invoice(_ms(11, 59, 59, 999), InvoiceID="near-end"),
        _invoice(_ms(12), InvoiceID="at-end"),
    ]
    transport = _FakeTransport(pages={"Invoices": [_envelope("Invoices", boundary)]})
    rows = _rows_of(_connector(tmp_path, transport).extract("invoices", WINDOW))
    assert [row["invoice_id"] for row in rows] == ["at-start", "near-end"]


def test_null_window_time_excludes_record(tmp_path: Path) -> None:
    records = [_invoice(_ms(9, 30), InvoiceID="null-updated"), _invoice(_ms(10, 30))]
    records[0]["UpdatedDateUTC"] = None
    transport = _FakeTransport(pages={"Invoices": [_envelope("Invoices", records)]})
    rows = _rows_of(_connector(tmp_path, transport).extract("invoices", WINDOW))
    assert [row["invoice_id"] for row in rows] == ["inv-0001"]
    assert rows[0]["updated_date_utc"] == datetime(2026, 1, 1, 10, 30, tzinfo=UTC)


@pytest.mark.parametrize("bad_value", ["/Date(not-a-number)/", 12345, "2026-01-01T10:30:00Z"])
def test_unparsable_window_time_raises_naming_stream_and_column(
    tmp_path: Path, bad_value: object
) -> None:
    record = _invoice(_ms(10, 30))
    record["UpdatedDateUTC"] = bad_value
    transport = _FakeTransport(pages={"Invoices": [_envelope("Invoices", [record])]})
    connector = _connector(tmp_path, transport)
    with pytest.raises(ValueError, match=r"stream 'invoices'.*updated_date_utc"):
        list(connector.extract("invoices", WINDOW))


def test_historical_window_independent_of_current_time(tmp_path: Path) -> None:
    # Records exist outside the requested window; only in-window rows come back,
    # regardless of what "now" is (no wall clock is read anywhere).
    records = [_invoice(_ms(11, 30)), _invoice(_ms(13), InvoiceID="inv-later")]
    transport = _FakeTransport(pages={"Invoices": [_envelope("Invoices", records)]})
    narrow = ExtractWindow(
        start=datetime(2026, 1, 1, 10, tzinfo=UTC),
        end=datetime(2026, 1, 1, 12, tzinfo=UTC),
    )
    rows = _rows_of(_connector(tmp_path, transport).extract("invoices", narrow))
    assert [row["invoice_id"] for row in rows] == ["inv-0001"]


# --- pagination + batching (task 2.2) ----------------------------------------


def test_short_page_terminates_without_further_requests(tmp_path: Path) -> None:
    pages: dict[str, list[bytes | Exception]] = {
        "Payments": [_envelope("Payments", [_payment(_ms(10, 30))], page=1, page_count=9)]
    }
    transport = _FakeTransport(pages=pages)
    rows = _rows_of(_connector(tmp_path, transport).extract("payments", WINDOW))
    assert len(rows) == 1
    assert len(_data_requests(transport)) == 1


def test_full_page_stops_at_reported_last_page(tmp_path: Path) -> None:
    records = [_payment(_ms(10) + i * 1000, PaymentID=f"pay-{i:03d}") for i in range(100)]
    pages: dict[str, list[bytes | Exception]] = {
        "Payments": [_envelope("Payments", records, page=1, page_count=1)]
    }
    transport = _FakeTransport(pages=pages)
    rows = _rows_of(_connector(tmp_path, transport).extract("payments", WINDOW))
    assert len(rows) == 100
    assert len(_data_requests(transport)) == 1  # full page, but pageCount says stop
    assert len(_token_requests(transport)) == 1  # one refresh per extract


def test_pages_continue_until_reported_last_page_with_deterministic_order(
    tmp_path: Path,
) -> None:
    page_one = [
        _payment(_ms(10) + i * 1000, PaymentID=f"pay-{i:03d}") for i in range(100)
    ]
    page_one.reverse()  # server order must not leak into the output
    page_two = [
        _payment(_ms(11, 30), PaymentID="pay-final-b"),
        _payment(_ms(11), PaymentID="pay-final-a"),
    ]
    pages: dict[str, list[bytes | Exception]] = {
        "Payments": [
            _envelope("Payments", page_one, page=1, page_count=2),
            _envelope("Payments", page_two, page=2, page_count=2),
        ]
    }
    transport = _FakeTransport(pages=pages)
    rows = _rows_of(_connector(tmp_path, transport).extract("payments", WINDOW))
    assert len(rows) == 102
    assert len(_data_requests(transport)) == 2
    keys = [(row["updated_date_utc"], row["payment_id"]) for row in rows]
    assert keys == sorted(keys)
    assert rows[-2]["payment_id"] == "pay-final-a"
    assert rows[-1]["payment_id"] == "pay-final-b"


@pytest.mark.parametrize(
    ("body", "needle"),
    [
        ("<html>not json</html>", "not valid JSON"),
        (json.dumps(["surprise"]), "must be a JSON object"),
        (json.dumps({"Invoices": []}), "lacks pagination metadata"),
        (json.dumps({"pagination": "full", "Invoices": []}), "lacks pagination metadata"),
        (json.dumps({"pagination": {"page": 1}, "Invoices": []}), "malformed pagination metadata"),
        (json.dumps({"pagination": {"page": 1, "pageCount": 1}, "Invoices": "nope"}), "not a list"),
    ],
)
def test_malformed_page_response_raises_with_zero_batches(
    tmp_path: Path, body: str, needle: str
) -> None:
    transport = _FakeTransport(pages={"Invoices": [body.encode()]})
    connector = _connector(tmp_path, transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=needle):
        emitted.extend(connector.extract("invoices", WINDOW))
    assert emitted == []


def test_envelope_without_resource_key_is_an_empty_page(tmp_path: Path) -> None:
    envelope = json.dumps({"pagination": {"page": 1, "pageSize": 100, "pageCount": 1}})
    transport = _FakeTransport(pages={"Invoices": [envelope.encode()]})
    assert list(_connector(tmp_path, transport).extract("invoices", WINDOW)) == []


def test_batching_slices_at_batch_rows_two(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.xero.connector._BATCH_ROWS", 2)
    source = [
        _invoice(_ms(10, 15), InvoiceID="inv-a"),
        _invoice(_ms(10), InvoiceID="inv-b"),
        _invoice(_ms(10, 20), InvoiceID="inv-c"),
        _invoice(_ms(10, 5), InvoiceID="inv-d"),
        _invoice(_ms(10, 10), InvoiceID="inv-e"),
    ]
    transport = _FakeTransport(pages={"Invoices": [_envelope("Invoices", source)]})
    batches = list(_connector(tmp_path, transport).extract("invoices", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    emitted = [row["invoice_id"] for batch in batches for row in batch.to_pylist()]
    assert emitted == ["inv-b", "inv-d", "inv-e", "inv-a", "inv-c"]
    for batch in batches:
        assert batch.schema.equals(INVOICES_SPEC.schema, check_metadata=False)


# --- failure translation: case 4, no in-process retry (tasks 2.1, 2.2) -------


def test_data_401_raises_permission_error_with_status_and_detail(tmp_path: Path) -> None:
    error = HTTPError(
        "https://api.xero.com/api.xro/2.0/Invoices",
        401,
        "Unauthorized",
        Message(),
        io.BytesIO(b'{"error": "oauth2_token_expired"}'),
    )
    transport = _FakeTransport(pages={"Invoices": [error]})
    connector = _connector(tmp_path, transport)
    with pytest.raises(
        PermissionError, match=r"api.xro/2.0/Invoices.*HTTP 401.*oauth2_token_expired"
    ):
        list(connector.extract("invoices", WINDOW))


def test_data_429_surfaces_rate_limit_headers_without_retry(tmp_path: Path) -> None:
    headers = Message()
    headers["X-Rate-Limit-Problem"] = "Minute"
    headers["Retry-After"] = "38"
    headers["X-MinLimit-Remaining"] = "0"
    error = HTTPError(
        "https://api.xero.com/api.xro/2.0/Invoices",
        429,
        "Too Many Requests",
        headers,
        io.BytesIO(b""),
    )
    transport = _FakeTransport(pages={"Invoices": [error]})
    connector = _connector(tmp_path, transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        emitted.extend(connector.extract("invoices", WINDOW))
    message = str(excinfo.value)
    for needle in (
        "HTTP 429",
        "X-Rate-Limit-Problem: Minute",
        "Retry-After: 38",
        "X-MinLimit-Remaining: 0",
    ):
        assert needle in message
    assert emitted == []
    assert len(_data_requests(transport)) == 1  # no in-process retry, no sleeping


def test_unreachable_data_endpoint_raises_chained_connection_error(
    tmp_path: Path,
) -> None:
    transport = _FakeTransport(pages={"Invoices": [URLError("connection refused")]})
    connector = _connector(tmp_path, transport)
    with pytest.raises(ConnectionError, match="api.xero.com") as excinfo:
        list(connector.extract("invoices", WINDOW))
    assert isinstance(excinfo.value.__cause__, URLError)


def test_token_endpoint_rejection_chains_error_naming_endpoint_and_file(
    tmp_path: Path,
) -> None:
    error = HTTPError(
        TOKEN_URL,
        400,
        "Bad Request",
        Message(),
        io.BytesIO(
            json.dumps(
                {"error": "invalid_grant", "error_description": "refresh token is invalid"}
            ).encode()
        ),
    )
    transport = _FakeTransport(token=error)
    connector = _connector(tmp_path, transport)
    with pytest.raises(RuntimeError) as excinfo:
        connector.extract("invoices", WINDOW)
    message = str(excinfo.value)
    assert "identity.xero.com/connect/token" in message
    assert "refresh token is invalid" in message
    assert str(tmp_path / "refresh_token") in message
    assert isinstance(excinfo.value.__cause__, RuntimeError)
    assert isinstance(excinfo.value.__cause__.__cause__, HTTPError)


def test_unreachable_token_endpoint_preserves_original_failure(tmp_path: Path) -> None:
    transport = _FakeTransport(token=URLError("dns failure"))
    connector = _connector(tmp_path, transport)
    with pytest.raises(ConnectionError, match="connect/token") as excinfo:
        connector.extract("invoices", WINDOW)
    assert isinstance(excinfo.value.__cause__, URLError)


# --- schema drift: case 5 (task 2.3) -----------------------------------------


def test_extra_source_fields_leave_the_stream_unchanged(tmp_path: Path) -> None:
    record = _invoice(_ms(10, 30), CurrencyRate="0.85")
    transport = _FakeTransport(pages={"Invoices": [_envelope("Invoices", [record])]})
    batches = list(_connector(tmp_path, transport).extract("invoices", WINDOW))
    assert len(batches) == 1
    batch = batches[0]
    assert batch.schema.equals(INVOICES_SPEC.schema, check_metadata=False)
    assert "LineItems" not in batch.schema.names
    assert "CurrencyRate" not in batch.schema.names
    assert batch.to_pylist() == [
        {
            "invoice_id": "inv-0001",
            "invoice_number": "INV-0001",
            "type": "ACCREC",
            "status": "AUTHORISED",
            "invoice_date": date(2026, 1, 1),
            "due_date": date(2026, 1, 15),
            "currency_code": "USD",
            "subtotal": 100.0,
            "total": 110.0,
            "total_tax": 10.0,
            "amount_paid": 0.0,
            "amount_due": 110.0,
            "contact_id": "contact-0001",
            "contact_name": "Acme Pty Ltd",
            "updated_date_utc": datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
            "event_date": date(2026, 1, 1),
        }
    ]


@pytest.mark.parametrize(("drop_key", "column"), [("DueDateString", "due_date"), ("Contact", "contact_id")])
def test_missing_declared_column_from_every_record_raises_zero_batches(
    tmp_path: Path, drop_key: str, column: str
) -> None:
    record = _invoice(_ms(10, 30))
    del record[drop_key]
    transport = _FakeTransport(pages={"Invoices": [_envelope("Invoices", [record])]})
    connector = _connector(tmp_path, transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=rf"stream 'invoices': declared column '{column}'"):
        emitted.extend(connector.extract("invoices", WINDOW))
    assert emitted == []


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") -----


def test_populated_window_matches_spec(tmp_path: Path) -> None:
    """Case 1 — populated window matching spec.schema for all three streams."""
    pages: dict[str, list[bytes | Exception]] = {
        "Invoices": [
            _envelope(
                "Invoices",
                [
                    _invoice(_ms(11, 30)),
                    _invoice(_ms(10), InvoiceID="inv-0002", InvoiceNumber="INV-0002"),
                ],
            )
        ],
        "Contacts": [
            _envelope(
                "Contacts",
                [
                    _contact(_ms(10, 30)),
                    _contact(_ms(11), ContactID="contact-0002", Name="Beta Corp"),
                ],
            )
        ],
        "Payments": [
            _envelope(
                "Payments",
                [
                    _payment(_ms(10, 30)),
                    _payment(_ms(11, 45), PaymentID="pay-0002", Reference="INV-0002"),
                ],
            )
        ],
    }
    counts = assert_connector_contract(_connector(tmp_path, _FakeTransport(pages=pages)), WINDOW)
    assert counts == {"invoices": 2, "contacts": 2, "payments": 2}
    # Fakes copy their queues, so a fresh fake replays the same invoice page
    # for a row-level order check (10:00 sorts before 11:30).
    again = _FakeTransport(pages={"Invoices": pages["Invoices"]})
    rows = _rows_of(_connector(tmp_path, again).extract("invoices", WINDOW))
    assert [row["invoice_id"] for row in rows] == ["inv-0002", "inv-0001"]


def test_empty_window_yields_valid_zero_row_stream(tmp_path: Path) -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    pages: dict[str, list[bytes | Exception]] = {
        "Invoices": [_envelope("Invoices", [_invoice(_ms(9))])],  # 09:00, before start
        "Contacts": [_envelope("Contacts", [_contact(_ms(13))])],  # 13:00, after end
        "Payments": [_envelope("Payments", [])],
    }
    counts = assert_connector_contract(_connector(tmp_path, _FakeTransport(pages=pages)), WINDOW)
    assert counts == {"invoices": 0, "contacts": 0, "payments": 0}
    # A default fake answering a valid empty envelope for every stream also passes.
    assert list(_connector(tmp_path).extract("contacts", WINDOW)) == []


def test_idempotent_rerun_emits_identical_batches(tmp_path: Path) -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    records = [
        _invoice(_ms(10, 30), InvoiceID="inv-c"),
        _invoice(_ms(10), InvoiceID="inv-a"),
        _invoice(_ms(11), InvoiceID="inv-b"),
    ]

    def run() -> list[dict[str, Any]]:
        transport = _FakeTransport(pages={"Invoices": [_envelope("Invoices", records)]})
        connector = _connector(tmp_path, transport)
        return _rows_of(connector.extract("invoices", WINDOW))

    first, second = run(), run()
    assert first == second
    assert [row["invoice_id"] for row in first] == ["inv-a", "inv-c", "inv-b"]
    assert first[0]["event_date"] == date(2026, 1, 1)
