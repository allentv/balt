"""Unit tests for the Zuora Billing connector: checklist cases + drift scenarios.

All HTTP is faked through the ``transport=`` seam: canned token responses and
sanitized inline JSON pages, no network, no real credentials.
"""

import io
import json
from datetime import datetime, timezone
from email.message import Message
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit

import pytest

from balt.connectors.zuora import INVOICES_SPEC, ZuoraConnector, ZuoraSettings
from balt.contracts import ExtractWindow
from balt.testing import assert_connector_contract

UTC = timezone.utc

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)

PROJECTED_FIELDS = [
    "id",
    "invoiceNumber",
    "accountId",
    "status",
    "invoiceDate",
    "dueDate",
    "amount",
    "updatedDate",
]


def _row(updated: str, **overrides: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "id": "inv-0001",
        "invoiceNumber": "INV-0001",
        "accountId": "acct-0001",
        "status": "Posted",
        "invoiceDate": "2026-01-01",
        "dueDate": "2026-01-15",
        "amount": 120.5,
        "updatedDate": updated,
    }
    record.update(overrides)
    return record


ROWS: list[dict[str, Any]] = [
    _row("2026-01-01T10:00:00Z", id="inv-0003", amount=120.5),
    _row("2026-01-01T10:30:00+00:00", id="inv-0001", amount=80.0, dueDate=None),
    _row("2026-01-01T11:00:00Z", id="inv-0002", amount=45.25),
    _row("2026-01-01T11:59:59Z", id="inv-0004", amount=0.0),
]


def _payload(records: list[dict[str, Any]], next_page: str | None = None) -> bytes:
    body: dict[str, Any] = {"success": True, "data": records}
    if next_page is not None:
        body["nextPage"] = next_page
    return json.dumps(body).encode()


class _FakeTransport:
    """Records every request and replays canned token/query responses in order."""

    def __init__(
        self,
        *,
        token: bytes | Exception | None = None,
        pages: list[bytes | Exception] | None = None,
    ) -> None:
        self.requests: list[dict[str, Any]] = []
        self._token = b'{"access_token": "test-token"}' if token is None else token
        self._pages = list(pages) if pages is not None else []

    def __call__(
        self, method: str, url: str, headers: dict[str, str] | Any, body: bytes | None
    ) -> bytes:
        self.requests.append(
            {"method": method, "url": url, "headers": dict(headers), "body": body}
        )
        if url.endswith("/oauth/token"):
            if isinstance(self._token, Exception):
                raise self._token
            return self._token
        if not self._pages:
            raise AssertionError(f"unexpected object query: {url}")
        page = self._pages.pop(0)
        if isinstance(page, Exception):
            raise page
        return page


def _queries(transport: _FakeTransport) -> list[dict[str, Any]]:
    return [request for request in transport.requests if request["method"] == "GET"]


@pytest.fixture(autouse=True)
def _no_zuora_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for variable in ("BALT_ZUORA_CLIENT_ID", "BALT_ZUORA_CLIENT_SECRET", "BALT_ZUORA_HOST"):
        monkeypatch.delenv(variable, raising=False)


# --- configuration (1.2) ----------------------------------------------------


def test_env_credentials_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ZUORA_CLIENT_ID", "env-client-id")
    monkeypatch.setenv("BALT_ZUORA_CLIENT_SECRET", "env-client-secret")
    monkeypatch.setenv("BALT_ZUORA_HOST", "https://tenant.zuora.test")
    transport = _FakeTransport(pages=[_payload([])])
    list(ZuoraConnector(transport=transport).extract("invoices", WINDOW))
    token_request = transport.requests[0]
    assert token_request["method"] == "POST"
    assert token_request["url"] == "https://tenant.zuora.test/oauth/token"
    form = parse_qs(token_request["body"].decode())
    assert form["grant_type"] == ["client_credentials"]
    assert form["client_id"] == ["env-client-id"]
    assert form["client_secret"] == ["env-client-secret"]


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ZUORA_CLIENT_ID", "env-client-id")
    monkeypatch.setenv("BALT_ZUORA_CLIENT_SECRET", "env-client-secret")
    monkeypatch.setenv("BALT_ZUORA_HOST", "https://env.zuora.test")
    transport = _FakeTransport(pages=[_payload([])])
    connector = ZuoraConnector(
        client_id="ctor-id",
        client_secret="ctor-secret",
        host="https://ctor.zuora.test",
        transport=transport,
    )
    list(connector.extract("invoices", WINDOW))
    token_request = transport.requests[0]
    assert token_request["url"] == "https://ctor.zuora.test/oauth/token"
    form = parse_qs(token_request["body"].decode())
    assert form["client_id"] == ["ctor-id"]
    assert form["client_secret"] == ["ctor-secret"]


def test_missing_client_id_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_ZUORA_CLIENT_ID"):
        ZuoraConnector().extract("invoices", WINDOW)


def test_missing_client_secret_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_ZUORA_CLIENT_SECRET"):
        ZuoraConnector(client_id="only-an-id").extract("invoices", WINDOW)


def test_host_defaults_to_official_rest_endpoint() -> None:
    transport = _FakeTransport(pages=[_payload([])])
    connector = ZuoraConnector(client_id="id", client_secret="secret", transport=transport)
    list(connector.extract("invoices", WINDOW))
    assert transport.requests[0]["url"] == "https://rest.zuora.com/oauth/token"


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match=r"unknown stream 'payments'.*invoices"):
        ZuoraConnector().extract("payments", WINDOW)


# --- settings class (6.1) ---------------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ZUORA_CLIENT_ID", "env-client-id")
    monkeypatch.setenv("BALT_ZUORA_CLIENT_SECRET", "env-client-secret")
    monkeypatch.setenv("BALT_ZUORA_HOST", "https://tenant.zuora.test")
    settings = ZuoraSettings()
    assert settings.client_id == "env-client-id"
    assert settings.client_secret == "env-client-secret"
    assert settings.host == "https://tenant.zuora.test"


def test_settings_host_defaults_when_variable_unset(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ZUORA_CLIENT_ID", "env-client-id")
    monkeypatch.setenv("BALT_ZUORA_CLIENT_SECRET", "env-client-secret")
    settings = ZuoraSettings()
    assert settings.host == "https://rest.zuora.com"


def test_settings_descriptions_name_environment_variables() -> None:
    for field_name, env_var in (
        ("client_id", "BALT_ZUORA_CLIENT_ID"),
        ("client_secret", "BALT_ZUORA_CLIENT_SECRET"),
        ("host", "BALT_ZUORA_HOST"),
    ):
        description = ZuoraSettings.model_fields[field_name].description
        assert description is not None, field_name
        assert env_var in description


# --- transport seam + auth (2.1) --------------------------------------------


def test_token_request_and_bearer_query_reach_transport() -> None:
    transport = _FakeTransport(pages=[_payload([])])
    connector = ZuoraConnector(
        client_id="id-1", client_secret="secret-1", transport=transport
    )
    list(connector.extract("invoices", WINDOW))
    token_request, query_request = transport.requests
    assert token_request["method"] == "POST"
    assert token_request["url"] == "https://rest.zuora.com/oauth/token"
    form = parse_qs(token_request["body"].decode())
    assert form["client_id"] == ["id-1"]
    assert form["client_secret"] == ["secret-1"]
    assert token_request["headers"]["Content-Type"] == "application/x-www-form-urlencoded"
    assert query_request["method"] == "GET"
    assert query_request["headers"]["Authorization"] == "Bearer test-token"
    assert "/object-query/invoices" in query_request["url"]


# --- window semantics + projection (2.2) ------------------------------------


def test_query_encodes_window_filters_sort_projection_and_page_size() -> None:
    transport = _FakeTransport(pages=[_payload([])])
    connector = ZuoraConnector(client_id="id", client_secret="secret", transport=transport)
    list(connector.extract("invoices", WINDOW))
    query_url = _queries(transport)[0]["url"]
    assert query_url.count("filter%5B%5D=") == 2  # repeated filter[] params
    params = parse_qs(urlsplit(query_url).query)
    assert params["filter[]"] == [
        "updateddate.GE:2026-01-01T10:00:00+00:00",
        "updateddate.LT:2026-01-01T12:00:00+00:00",
    ]
    assert params["sort[]"] == ["updateddate.ASC"]
    assert params["pageSize"] == ["99"]
    assert params["invoice.fields[]"] == PROJECTED_FIELDS
    assert "cursor" not in params


def test_half_open_refilter_drops_boundary_rows() -> None:
    boundary_rows = [
        _row("2026-01-01T09:59:59.999999Z", id="before-start"),
        _row("2026-01-01T10:00:00Z", id="at-start"),
        _row("2026-01-01T11:59:59.999000Z", id="near-end"),
        _row("2026-01-01T12:00:00Z", id="at-end"),
    ]
    transport = _FakeTransport(pages=[_payload(boundary_rows)])
    connector = ZuoraConnector(client_id="id", client_secret="secret", transport=transport)
    batches = list(connector.extract("invoices", WINDOW))
    emitted = [record["id"] for batch in batches for record in batch.to_pylist()]
    assert emitted == ["at-start", "near-end"]


def test_declared_field_missing_raises_with_zero_batches() -> None:
    record = _row("2026-01-01T10:30:00Z")
    del record["dueDate"]
    transport = _FakeTransport(pages=[_payload([record])])
    connector = ZuoraConnector(client_id="id", client_secret="secret", transport=transport)
    batches = []
    with pytest.raises(ValueError, match=r"stream 'invoices': declared field 'dueDate'"):
        for batch in connector.extract("invoices", WINDOW):
            batches.append(batch)
    assert batches == []


def test_custom_tenant_field_dropped_from_output() -> None:
    record = _row("2026-01-01T10:30:00Z", Custom_Tier__c="gold")
    transport = _FakeTransport(pages=[_payload([record])])
    connector = ZuoraConnector(client_id="id", client_secret="secret", transport=transport)
    batches = list(connector.extract("invoices", WINDOW))
    assert len(batches) == 1
    assert "Custom_Tier__c" not in batches[0].schema.names
    assert batches[0].schema.equals(INVOICES_SPEC.schema, check_metadata=False)


# --- pagination + ordering (2.3) --------------------------------------------


def test_multi_page_cursor_pagination_emits_all_rows_in_declared_order() -> None:
    page_one = [
        _row("2026-01-01T10:00:00Z", id="inv-b"),
        _row("2026-01-01T10:05:00Z", id="inv-z"),
    ]
    page_two = [
        _row("2026-01-01T10:05:00Z", id="inv-a"),  # tie with page one: id break
        _row("2026-01-01T10:10:00Z", id="inv-c"),
    ]
    transport = _FakeTransport(
        pages=[_payload(page_one, next_page="cursor-token-1"), _payload(page_two)]
    )
    connector = ZuoraConnector(client_id="id", client_secret="secret", transport=transport)
    batches = list(connector.extract("invoices", WINDOW))
    emitted = [record for batch in batches for record in batch.to_pylist()]
    assert [record["id"] for record in emitted] == ["inv-b", "inv-a", "inv-z", "inv-c"]
    assert len(emitted) == 4  # each invoice exactly once
    for batch in batches:
        assert batch.schema.equals(INVOICES_SPEC.schema, check_metadata=False)
    first, second = _queries(transport)
    assert "cursor" not in parse_qs(urlsplit(first["url"]).query)
    assert parse_qs(urlsplit(second["url"]).query)["cursor"] == ["cursor-token-1"]


# --- failure translation (3.1) ----------------------------------------------


def test_failed_token_fetch_names_auth_endpoint() -> None:
    error = HTTPError(
        "https://rest.zuora.com/oauth/token",
        400,
        "Bad Request",
        Message(),
        io.BytesIO(json.dumps({"reasons": [{"message": "invalid client credentials"}]}).encode()),
    )
    transport = _FakeTransport(token=error)
    connector = ZuoraConnector(client_id="id", client_secret="secret", transport=transport)
    with pytest.raises(RuntimeError, match=r"oauth/token failed with HTTP 400.*invalid client"):
        connector.extract("invoices", WINDOW)


def test_token_transport_failure_is_connection_error() -> None:
    transport = _FakeTransport(token=URLError("dns failure"))
    connector = ZuoraConnector(client_id="id", client_secret="secret", transport=transport)
    with pytest.raises(ConnectionError, match="oauth/token"):
        connector.extract("invoices", WINDOW)


def test_query_401_raises_permission_error_with_status_and_reasons() -> None:
    error = HTTPError(
        "https://rest.zuora.com/object-query/invoices",
        401,
        "Unauthorized",
        Message(),
        io.BytesIO(json.dumps({"reasons": [{"message": "invalid access token"}]}).encode()),
    )
    transport = _FakeTransport(pages=[error])
    connector = ZuoraConnector(client_id="id", client_secret="secret", transport=transport)
    with pytest.raises(
        PermissionError, match=r"object-query/invoices.*HTTP 401.*invalid access token"
    ):
        list(connector.extract("invoices", WINDOW))


def test_query_server_error_raises_runtime_error() -> None:
    error = HTTPError(
        "https://rest.zuora.com/object-query/invoices",
        500,
        "Internal Server Error",
        Message(),
        io.BytesIO(json.dumps({"reasons": [{"message": "temporarily unavailable"}]}).encode()),
    )
    transport = _FakeTransport(pages=[error])
    connector = ZuoraConnector(client_id="id", client_secret="secret", transport=transport)
    with pytest.raises(RuntimeError, match=r"HTTP 500.*temporarily unavailable"):
        list(connector.extract("invoices", WINDOW))


def test_query_transport_failure_raises_connection_error() -> None:
    transport = _FakeTransport(pages=[URLError("connection refused")])
    connector = ZuoraConnector(client_id="id", client_secret="secret", transport=transport)
    with pytest.raises(ConnectionError, match="object-query"):
        list(connector.extract("invoices", WINDOW))


def test_malformed_json_raises_value_error() -> None:
    transport = _FakeTransport(pages=[b"<html>gateway error</html>"])
    connector = ZuoraConnector(client_id="id", client_secret="secret", transport=transport)
    with pytest.raises(ValueError, match="not valid JSON"):
        list(connector.extract("invoices", WINDOW))


def test_non_object_payload_raises_value_error() -> None:
    transport = _FakeTransport(pages=[b'"just a string"'])
    connector = ZuoraConnector(client_id="id", client_secret="secret", transport=transport)
    with pytest.raises(ValueError, match="must be a JSON object"):
        list(connector.extract("invoices", WINDOW))


def test_failed_second_page_emits_no_batches() -> None:
    error = HTTPError(
        "https://rest.zuora.com/object-query/invoices",
        500,
        "Internal Server Error",
        Message(),
        io.BytesIO(json.dumps({"reasons": [{"message": "boom"}]}).encode()),
    )
    transport = _FakeTransport(
        pages=[_payload([_row("2026-01-01T10:05:00Z")], next_page="cursor-1"), error]
    )
    connector = ZuoraConnector(client_id="id", client_secret="secret", transport=transport)
    batches = []
    with pytest.raises(RuntimeError, match="HTTP 500"):
        for batch in connector.extract("invoices", WINDOW):
            batches.append(batch)
    assert batches == []


# --- contract acceptance (4.1-4.4) ------------------------------------------


def test_populated_window_passes_contract() -> None:
    transport = _FakeTransport(pages=[_payload(ROWS)])
    connector = ZuoraConnector(client_id="id", client_secret="secret", transport=transport)
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"invoices": len(ROWS)}


def test_empty_window_yields_valid_zero_row_stream() -> None:
    transport = _FakeTransport(pages=[_payload([])])
    connector = ZuoraConnector(client_id="id", client_secret="secret", transport=transport)
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"invoices": 0}


def test_idempotent_rerun_emits_identical_batches() -> None:
    def run() -> list[list[dict[str, Any]]]:
        transport = _FakeTransport(pages=[_payload(ROWS)])
        connector = ZuoraConnector(client_id="id", client_secret="secret", transport=transport)
        return [batch.to_pylist() for batch in connector.extract("invoices", WINDOW)]

    first, second = run(), run()
    assert first == second
    assert [record["id"] for record in first[0]] == [
        "inv-0003",
        "inv-0001",
        "inv-0002",
        "inv-0004",
    ]


def test_response_schema_drift_leaves_stream_unchanged() -> None:
    record = _row("2026-01-01T10:30:00Z", Custom_Tier__c="gold")
    transport = _FakeTransport(pages=[_payload([record])])
    connector = ZuoraConnector(client_id="id", client_secret="secret", transport=transport)
    batches = list(connector.extract("invoices", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(INVOICES_SPEC.schema, check_metadata=False)
    assert "Custom_Tier__c" not in batches[0].schema.names


def test_missing_declared_field_drift_raises_with_zero_batches() -> None:
    record = _row("2026-01-01T10:30:00Z")
    del record["invoiceNumber"]
    transport = _FakeTransport(pages=[_payload([record])])
    connector = ZuoraConnector(client_id="id", client_secret="secret", transport=transport)
    batches = []
    with pytest.raises(ValueError, match=r"stream 'invoices': declared field 'invoiceNumber'"):
        for batch in connector.extract("invoices", WINDOW):
            batches.append(batch)
    assert batches == []
