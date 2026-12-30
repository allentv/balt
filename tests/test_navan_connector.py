"""Unit tests for the Navan connector: AGENTS.md's five mandated cases.

Covers the populated/empty/idempotent/error/drift checklist plus request
construction (token grant, padded date ranges, documented ``size``), window
semantics (half-open boundaries, day-midnight membership), deterministic
slicing under the 93-/31-day range caps, cursor pagination, batching, and
failure translation. HTTP is reached only through the injectable transport
seam, so every response is a sanitized inline fixture and no network is
involved.
"""

import json
import urllib.error
import urllib.parse
from collections.abc import Mapping
from datetime import UTC, date, datetime
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.navan import (
    AUDIT_LOGS_SCHEMA,
    AUDIT_LOGS_SPEC,
    TRANSACTIONS_SCHEMA,
    TRANSACTIONS_SPEC,
    NavanAPIError,
    NavanConnector,
    NavanSettings,
    TransportResponse,
)
from balt.contracts import ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

CLIENT_ID = "sanitized-client-id"
CLIENT_SECRET = "sanitized-client-secret"
TOKEN_URL = "https://app.navan.com/ta-auth/oauth/token"
EU_TOKEN_URL = "https://app-fra.navan.com/ta-auth/oauth/token"
ACCESS_TOKEN = "sanitized-access-token"

#: Canonical hourly window (same bounds as the contract gate).
WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 0, tzinfo=UTC),
    end=datetime(2026, 1, 1, 1, tzinfo=UTC),
)
#: Full-day window: ``transaction_date`` is day-grained, so a day's records
#: land in the window containing that day's UTC midnight.
DAY_WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 2, tzinfo=UTC),
)

_ENV_VARS = (
    "BALT_NAVAN_CLIENT_ID",
    "BALT_NAVAN_CLIENT_SECRET",
    "BALT_NAVAN_REGION",
)


def make_transaction(txn_id: str, transaction_date: str | None, **overrides: Any) -> dict[str, Any]:
    """One sanitized expense transaction as the API returns it."""
    record: dict[str, Any] = {
        "_type": "NavanCardTransactionDetails",
        "id": txn_id,
        "transaction_type": "CARD",
        "activity_type": "MEALS_AND_ENTERTAINMENT",
        "transaction_date": transaction_date,
        "posted_date": transaction_date,
        "amount": 12.5,
        "currency": "USD",
        "approval_status": "APPROVED",
        "vendor_name": "Blue Bottle Coffee",
        "employee_id": "emp-001",
        "department": "Engineering",
        "modified_timestamp": f"{transaction_date}T12:00:00Z",
    }
    record.update(overrides)
    return record


def make_audit_log(audit_id: str, event_timestamp: str | None, **overrides: Any) -> dict[str, Any]:
    """One sanitized audit-log event as the API returns it."""
    record: dict[str, Any] = {
        "audit_log_uuid": audit_id,
        "event_timestamp": event_timestamp,
        "actor_id": "actor-1",
        "actor_name": "Gate User",
        "company_id": "company-1",
        "resource_id": "resource-1",
        "resource_category": "ACCOUNTING_SETTINGS",
        "event_name": "UPDATE",
        "resource_operation": "UPDATE",
        "event_details": {
            "subject": "accounting_settings",
            "field": "erp",
            "description": "Changed ERP integration",
            "old_value": "NETSUITE",
            "new_value": "SAGE_INTACCT",
        },
    }
    record.update(overrides)
    return record


#: The transaction projected onto TRANSACTIONS_SCHEMA — what extract() must emit.
EXPECTED_TRANSACTION_ROW: dict[str, Any] = {
    "_type": "NavanCardTransactionDetails",
    "id": "txn-1",
    "transaction_type": "CARD",
    "activity_type": "MEALS_AND_ENTERTAINMENT",
    "transaction_date": date(2026, 1, 1),
    "posted_date": date(2026, 1, 1),
    "amount": "12.5",
    "currency": "USD",
    "approval_status": "APPROVED",
    "vendor_name": "Blue Bottle Coffee",
    "employee_id": "emp-001",
    "department": "Engineering",
    "modified_timestamp": datetime(2026, 1, 1, 12, tzinfo=UTC),
}

#: The audit log projected onto AUDIT_LOGS_SCHEMA (``event_date`` derived).
EXPECTED_AUDIT_ROW: dict[str, Any] = {
    "audit_log_uuid": "log-1",
    "event_timestamp": datetime(2026, 1, 1, 0, 30, tzinfo=UTC),
    "event_date": date(2026, 1, 1),
    "actor_id": "actor-1",
    "actor_name": "Gate User",
    "company_id": "company-1",
    "resource_id": "resource-1",
    "resource_category": "ACCOUNTING_SETTINGS",
    "event_name": "UPDATE",
    "resource_operation": "UPDATE",
    "event_details.subject": "accounting_settings",
    "event_details.field": "erp",
    "event_details.description": "Changed ERP integration",
    "event_details.old_value": "NETSUITE",
    "event_details.new_value": "SAGE_INTACCT",
}


def _parse_bound(value: str | None) -> datetime | None:
    if value is None:
        return None
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


class FakeTransport:
    """Canned Navan API: token endpoint plus both cursor-paginated list endpoints.

    List responses honor the real API's server-side range filters and cursor
    pagination, so window slicing and paging behave against it like a tenant
    would. ``overrides`` short-circuit matching URLs with a canned response
    (error statuses, malformed bodies).
    """

    def __init__(
        self,
        transactions: list[dict[str, Any]] | None = None,
        audit_logs: list[dict[str, Any]] | None = None,
        *,
        page_size: int = 0,
        token_body: bytes | None = None,
        overrides: list[tuple[str, TransportResponse]] | None = None,
    ) -> None:
        self.transactions: list[dict[str, Any]] = transactions if transactions else []
        self.audit_logs: list[dict[str, Any]] = audit_logs if audit_logs else []
        self.page_size = page_size
        self.token_body = token_body
        self.overrides: list[tuple[str, TransportResponse]] = overrides if overrides else []
        self.calls: list[tuple[str, str, dict[str, str], bytes | None]] = []

    def __call__(
        self, method: str, url: str, headers: Mapping[str, str], body: bytes | None
    ) -> TransportResponse:
        self.calls.append((method, url, dict(headers), body))
        for substring, response in self.overrides:
            if substring in url:
                return response
        if url.endswith("/ta-auth/oauth/token"):
            payload = (
                self.token_body
                if self.token_body is not None
                else json.dumps(
                    {"access_token": ACCESS_TOKEN, "token_type": "bearer", "expires_in": 43199}
                ).encode()
            )
            return TransportResponse(status=200, body=payload)
        parsed = urllib.parse.urlparse(url)
        query = urllib.parse.parse_qs(parsed.query)
        if parsed.path.endswith("/transactions"):
            records = self._filter_transactions(query)
        elif parsed.path.endswith("/audit-logs"):
            records = self._filter_audit_logs(query)
        else:
            raise AssertionError(f"unexpected transport call: {url}")
        return self._page(records, query)

    def _page(self, records: list[dict[str, Any]], query: dict[str, list[str]]) -> TransportResponse:
        offset = int(query.get("cursor", ["0"])[0])
        if self.page_size:
            chunk = records[offset : offset + self.page_size]
            has_next = offset + self.page_size < len(records)
            next_cursor: str | None = str(offset + self.page_size) if has_next else None
        else:
            chunk = records[offset:] if offset == 0 else []
            has_next = False
            next_cursor = None
        envelope: dict[str, Any] = {
            "content": chunk,
            "next_cursor": next_cursor,
            "has_next": has_next,
            "page_size": len(chunk),
            "content_size": len(records),
        }
        return TransportResponse(status=200, body=json.dumps(envelope).encode())

    def _filter_transactions(self, query: dict[str, list[str]]) -> list[dict[str, Any]]:
        date_from = query.get("transaction_date.from", [None])[0]
        date_to = query.get("transaction_date.to", [None])[0]
        selected: list[dict[str, Any]] = []
        for record in self.transactions:
            value = record.get("transaction_date")
            if value is None:
                selected.append(record)  # null window time: returned, excluded client-side
                continue
            if date_from is not None and value < date_from:
                continue
            if date_to is not None and value > date_to:
                continue
            selected.append(record)
        return selected

    def _filter_audit_logs(self, query: dict[str, list[str]]) -> list[dict[str, Any]]:
        from_ts = _parse_bound(query.get("from", [None])[0])
        to_ts = _parse_bound(query.get("to", [None])[0])
        selected: list[dict[str, Any]] = []
        for record in self.audit_logs:
            value = record.get("event_timestamp")
            if value is None:
                selected.append(record)  # null window time: returned, excluded client-side
                continue
            ts = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            if from_ts is not None and ts < from_ts:
                continue
            if to_ts is not None and ts >= to_ts:
                continue
            selected.append(record)
        return selected


def _connector(transport: FakeTransport) -> NavanConnector:
    return NavanConnector(client_id=CLIENT_ID, client_secret=CLIENT_SECRET, transport=transport)


def _rows(
    connector: NavanConnector, stream: str, window: ExtractWindow = WINDOW
) -> list[dict[str, Any]]:
    return [row for batch in connector.extract(stream, window) for row in batch.to_pylist()]


def _urls(transport: FakeTransport, needle: str) -> list[str]:
    return [url for _method, url, _headers, _body in transport.calls if needle in url]


def _data_headers(transport: FakeTransport, needle: str) -> dict[str, str]:
    for _method, url, headers, _body in transport.calls:
        if needle in url:
            return headers
    raise AssertionError(f"no transport call matching {needle!r}")


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in _ENV_VARS:
        monkeypatch.delenv(name, raising=False)


# --- declarations and configuration (1.1, 1.2, 2.1) -------------------------


def test_streams_returns_both_declared_specs() -> None:
    assert _connector(FakeTransport()).streams() == (TRANSACTIONS_SPEC, AUDIT_LOGS_SPEC)


def test_declared_specs_follow_window_and_partition_rules() -> None:
    assert TRANSACTIONS_SPEC.primary_key == ("id",)
    assert TRANSACTIONS_SPEC.partition_by == ("transaction_date",)
    assert TRANSACTIONS_SPEC.write_mode == "overwrite_partition"
    assert TRANSACTIONS_SPEC.schema.field("transaction_date").type == pa.date32()
    assert AUDIT_LOGS_SPEC.primary_key == ("audit_log_uuid",)
    assert AUDIT_LOGS_SPEC.partition_by == ("event_date",)
    assert AUDIT_LOGS_SPEC.write_mode == "overwrite_partition"
    assert AUDIT_LOGS_SPEC.schema.field("event_date").type == pa.date32()
    for spec in (TRANSACTIONS_SPEC, AUDIT_LOGS_SPEC):
        for column in spec.schema:
            if isinstance(column.type, pa.TimestampType):
                assert column.type.tz == "UTC"


def test_stream_spec_rejects_non_utc_timestamp() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(name="bad", schema=pa.schema([pa.field("at", pa.timestamp("us"))]))


def test_stream_spec_rejects_unknown_partition_column() -> None:
    with pytest.raises(ValueError, match="not in schema"):
        StreamSpec(
            name="bad",
            schema=pa.schema([pa.field("id", pa.string())]),
            partition_by=("event_date",),
        )


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_NAVAN_CLIENT_ID", "env-client-id")
    monkeypatch.setenv("BALT_NAVAN_CLIENT_SECRET", "env-client-secret")
    monkeypatch.setenv("BALT_NAVAN_REGION", "EU")
    settings = NavanSettings()
    assert settings.client_id == "env-client-id"
    assert settings.client_secret == "env-client-secret"
    assert settings.region == "EU"
    for field_name, variable in (
        ("client_id", "BALT_NAVAN_CLIENT_ID"),
        ("client_secret", "BALT_NAVAN_CLIENT_SECRET"),
        ("region", "BALT_NAVAN_REGION"),
    ):
        description = NavanSettings.model_fields[field_name].description
        assert description is not None
        assert variable in description


def test_env_used_when_constructor_omits_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_NAVAN_CLIENT_ID", "env-client-id")
    monkeypatch.setenv("BALT_NAVAN_CLIENT_SECRET", "env-client-secret")
    transport = FakeTransport()
    _rows(NavanConnector(transport=transport), "transactions", DAY_WINDOW)
    form = _token_form(transport)
    assert form["client_id"] == ["env-client-id"]
    assert form["client_secret"] == ["env-client-secret"]


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_NAVAN_CLIENT_ID", "env-client-id")
    monkeypatch.setenv("BALT_NAVAN_CLIENT_SECRET", "env-client-secret")
    transport = FakeTransport()
    connector = NavanConnector(
        client_id=CLIENT_ID, client_secret=CLIENT_SECRET, transport=transport
    )
    _rows(connector, "transactions", DAY_WINDOW)
    form = _token_form(transport)
    assert form["client_id"] == [CLIENT_ID]
    assert form["client_secret"] == [CLIENT_SECRET]


def test_4_missing_client_id_names_environment_variable() -> None:
    connector = NavanConnector(client_secret=CLIENT_SECRET, transport=FakeTransport())
    with pytest.raises(ValueError, match="BALT_NAVAN_CLIENT_ID"):
        connector.extract("transactions", WINDOW)


def test_4_missing_client_secret_names_environment_variable() -> None:
    connector = NavanConnector(client_id=CLIENT_ID, transport=FakeTransport())
    with pytest.raises(ValueError, match="BALT_NAVAN_CLIENT_SECRET"):
        connector.extract("transactions", WINDOW)


def test_invalid_region_names_environment_variable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_NAVAN_CLIENT_ID", CLIENT_ID)
    monkeypatch.setenv("BALT_NAVAN_CLIENT_SECRET", CLIENT_SECRET)
    monkeypatch.setenv("BALT_NAVAN_REGION", "APAC")
    connector = NavanConnector(transport=FakeTransport())
    with pytest.raises(ValueError, match="BALT_NAVAN_REGION") as excinfo:
        connector.extract("transactions", WINDOW)
    assert "US or EU" in str(excinfo.value)


def _token_form(transport: FakeTransport) -> dict[str, list[str]]:
    for method, url, _headers, body in transport.calls:
        if url.endswith("/ta-auth/oauth/token"):
            assert method == "POST"
            assert body is not None
            return urllib.parse.parse_qs(body.decode("utf-8"))
    raise AssertionError("no token request was made")


def test_token_request_shape() -> None:
    transport = FakeTransport()
    _rows(_connector(transport), "transactions", WINDOW)
    token_calls = _urls(transport, "oauth/token")
    assert len(token_calls) == 1  # one token fetch per extract
    assert token_calls[0] == TOKEN_URL
    form = _token_form(transport)
    assert form["grant_type"] == ["client_credentials"]
    assert form["client_id"] == [CLIENT_ID]
    assert form["client_secret"] == [CLIENT_SECRET]
    assert "scope" not in form  # Navan: an explicit scope overrides/limits permissions
    headers = _data_headers(transport, "/transactions")
    assert "Content-Type" not in headers  # GETs carry no form body
    assert headers["Authorization"] == f"Bearer {ACCESS_TOKEN}"
    assert "X-ta-region" not in headers  # US region sends no region header


def test_token_response_without_access_token_raises() -> None:
    transport = FakeTransport(token_body=b'{"token_type": "bearer", "expires_in": 43199}')
    connector = _connector(transport)
    with pytest.raises(ValueError, match="does not carry an access_token"):
        connector.extract("transactions", WINDOW)
    assert _urls(transport, "/transactions") == []  # zero batches: fails before any data request


def test_eu_region_uses_fra_token_host_and_region_header() -> None:
    transport = FakeTransport(
        transactions=[make_transaction("txn-1", "2026-01-01")],
        audit_logs=[make_audit_log("log-1", "2026-01-01T00:30:00Z")],
    )
    connector = NavanConnector(
        client_id=CLIENT_ID, client_secret=CLIENT_SECRET, region="EU", transport=transport
    )
    _rows(connector, "transactions", DAY_WINDOW)
    _rows(connector, "audit_logs", WINDOW)
    assert set(_urls(transport, "oauth/token")) == {EU_TOKEN_URL}  # both extracts use the EU host
    assert len(_urls(transport, "oauth/token")) == 2  # one token fetch per extract
    for _method, url, headers, _body in transport.calls:
        assert headers["X-ta-region"] == "EU"
        if not url.endswith("/ta-auth/oauth/token"):
            assert headers["Authorization"] == f"Bearer {ACCESS_TOKEN}"


def test_unreachable_host_preserves_original_failure() -> None:
    def failing_transport(
        method: str, url: str, headers: Mapping[str, str], body: bytes | None
    ) -> TransportResponse:
        raise urllib.error.URLError("name resolution failed")

    connector = NavanConnector(
        client_id=CLIENT_ID, client_secret=CLIENT_SECRET, transport=failing_transport
    )
    with pytest.raises(ConnectionError, match="name resolution failed") as excinfo:
        connector.extract("transactions", WINDOW)
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector(FakeTransport()).extract("trips", WINDOW)
    assert "transactions" in str(excinfo.value)
    assert "audit_logs" in str(excinfo.value)


# --- request construction (2.2) ---------------------------------------------


def test_transactions_request_carries_types_and_padded_date_range() -> None:
    transport = FakeTransport(transactions=[make_transaction("txn-1", "2026-01-01")])
    _rows(_connector(transport), "transactions", DAY_WINDOW)
    url = _urls(transport, "/transactions")[0]
    query = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
    assert query["type"] == [
        "TRANSACTIONS,MANUAL_TRANSACTIONS,CONNECT,REPAYMENTS,FEES,"
        "ADJUSTMENTS,DAILY_REBATE,DISPUTE,STATEMENT_PAYMENTS"
    ]
    # ±1 day of padding around the window's dates (2026-01-01 .. 2026-01-02).
    assert query["transaction_date.from"] == ["2025-12-31"]
    assert query["transaction_date.to"] == ["2026-01-02"]
    assert "size" not in query  # size is undocumented on the transaction endpoints
    assert "cursor" not in query  # first page


def test_audit_logs_request_carries_verbatim_bounds_and_documented_size() -> None:
    transport = FakeTransport(audit_logs=[make_audit_log("log-1", "2026-01-01T00:30:00Z")])
    _rows(_connector(transport), "audit_logs", WINDOW)
    url = _urls(transport, "/audit-logs")[0]
    query = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
    assert query["from"] == ["2026-01-01T00:00:00Z"]
    assert query["to"] == ["2026-01-01T01:00:00Z"]
    assert query["size"] == ["500"]


# --- window semantics (spec: window bounds drive every extraction) ----------


def test_transactions_half_open_window_is_decided_client_side() -> None:
    # All three records are returned by the padded server-side pre-filter;
    # only the record whose day-midnight lies in [start, end) is emitted.
    transport = FakeTransport(
        transactions=[
            make_transaction("txn-before", "2025-12-31"),
            make_transaction("txn-in", "2026-01-01"),
            make_transaction("txn-after", "2026-01-02"),
        ]
    )
    assert [row["id"] for row in _rows(_connector(transport), "transactions", DAY_WINDOW)] == [
        "txn-in"
    ]


def test_transactions_window_start_after_day_midnight_excludes_the_day() -> None:
    # Day-grained membership: a window that contains no UTC midnight contains
    # none of that day's records.
    later = ExtractWindow(
        start=datetime(2026, 1, 1, 0, 30, tzinfo=UTC),
        end=datetime(2026, 1, 1, 1, tzinfo=UTC),
    )
    transport = FakeTransport(transactions=[make_transaction("txn-1", "2026-01-01")])
    assert _rows(_connector(transport), "transactions", later) == []


def test_audit_logs_half_open_window_filters_both_boundaries() -> None:
    transport = FakeTransport(
        audit_logs=[
            make_audit_log("log-before", "2025-12-31T23:59:59Z"),
            make_audit_log("log-start", "2026-01-01T00:00:00Z"),
            make_audit_log("log-end-minus", "2026-01-01T00:59:59Z"),
            make_audit_log("log-end", "2026-01-01T01:00:00Z"),
        ]
    )
    assert [row["audit_log_uuid"] for row in _rows(_connector(transport), "audit_logs")] == [
        "log-start",
        "log-end-minus",
    ]


def test_transactions_null_window_time_excluded() -> None:
    transport = FakeTransport(
        transactions=[
            make_transaction("txn-null", None),
            make_transaction("txn-in", "2026-01-01"),
        ]
    )
    assert [row["id"] for row in _rows(_connector(transport), "transactions", DAY_WINDOW)] == [
        "txn-in"
    ]


def test_audit_logs_null_window_time_excluded() -> None:
    transport = FakeTransport(
        audit_logs=[
            make_audit_log("log-null", None),
            make_audit_log("log-in", "2026-01-01T00:30:00Z"),
        ]
    )
    assert [
        row["audit_log_uuid"] for row in _rows(_connector(transport), "audit_logs")
    ] == ["log-in"]


def test_historical_window_is_independent_of_now() -> None:
    historical = ExtractWindow(
        start=datetime(2025, 6, 10, tzinfo=UTC),
        end=datetime(2025, 6, 11, tzinfo=UTC),
    )
    transport = FakeTransport(
        transactions=[
            make_transaction("old-1", "2025-06-10"),
            make_transaction("recent-1", "2026-01-01"),
        ]
    )
    rows = _rows(_connector(transport), "transactions", historical)
    assert [row["id"] for row in rows] == ["old-1"]


# --- slicing under the range caps (2.2) -------------------------------------


def test_transactions_window_wider_than_90_days_is_split_exactly_once() -> None:
    window = ExtractWindow(
        start=datetime(2025, 9, 1, tzinfo=UTC),
        end=datetime(2025, 12, 15, tzinfo=UTC),
    )
    transport = FakeTransport(
        transactions=[
            make_transaction("txn-a", "2025-09-01"),
            make_transaction("txn-b", "2025-11-30"),  # first slice's end boundary
            make_transaction("txn-c", "2025-12-14"),
        ]
    )
    rows = _rows(_connector(transport), "transactions", window)
    assert [row["id"] for row in rows] == ["txn-a", "txn-b", "txn-c"]
    assert len(_urls(transport, "/transactions")) == 2  # 105 days > 90-day slice


def test_audit_logs_window_wider_than_30_days_is_split_exactly_once() -> None:
    window = ExtractWindow(
        start=datetime(2025, 11, 1, tzinfo=UTC),
        end=datetime(2026, 1, 1, tzinfo=UTC),
    )
    transport = FakeTransport(
        audit_logs=[
            make_audit_log("log-a", "2025-11-01T00:00:00Z"),
            make_audit_log("log-b", "2025-12-01T00:00:00Z"),  # slice boundary
            make_audit_log("log-c", "2025-12-31T23:59:00Z"),
        ]
    )
    rows = _rows(_connector(transport), "audit_logs", window)
    assert [row["audit_log_uuid"] for row in rows] == ["log-a", "log-b", "log-c"]
    assert len(_urls(transport, "/audit-logs")) == 3  # 61 days -> three 30-day slices


# --- pagination, ordering, batching (2.2) -----------------------------------


def test_cursor_pagination_followed_to_exhaustion() -> None:
    records = [make_transaction(f"txn-{i:02d}", "2026-01-01") for i in range(5)]
    transport = FakeTransport(transactions=records, page_size=2)
    rows = _rows(_connector(transport), "transactions", DAY_WINDOW)
    assert [row["id"] for row in rows] == [f"txn-{i:02d}" for i in range(5)]
    assert len(_urls(transport, "/transactions")) == 3  # pages of 2, 2, 1
    assert len(_urls(transport, "oauth/token")) == 1  # one token per extract


def test_cursor_termination_when_next_cursor_absent() -> None:
    body = json.dumps(
        {
            "content": [make_transaction("txn-1", "2026-01-01")],
            "next_cursor": None,
            "has_next": True,
        }
    ).encode()
    transport = FakeTransport(
        overrides=[("/transactions", TransportResponse(status=200, body=body))]
    )
    rows = _rows(_connector(transport), "transactions", DAY_WINDOW)
    assert [row["id"] for row in rows] == ["txn-1"]
    assert len(_urls(transport, "/transactions")) == 1  # no further pages requested


def test_rows_sorted_by_time_then_id() -> None:
    transport = FakeTransport(
        transactions=[
            make_transaction("z", "2026-01-01"),
            make_transaction("m", "2026-01-03"),
            make_transaction("a", "2026-01-01"),
        ]
    )
    window = ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 5, tzinfo=UTC),
    )
    assert [row["id"] for row in _rows(_connector(transport), "transactions", window)] == [
        "a",
        "z",
        "m",
    ]


def test_audit_logs_ties_break_on_uuid() -> None:
    transport = FakeTransport(
        audit_logs=[
            make_audit_log("u-2", "2026-01-01T00:30:00Z"),
            make_audit_log("u-1", "2026-01-01T00:30:00Z"),
        ]
    )
    assert [row["audit_log_uuid"] for row in _rows(_connector(transport), "audit_logs")] == [
        "u-1",
        "u-2",
    ]


def test_batching_at_two_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.navan.connector._BATCH_ROWS", 2)
    records = [make_transaction(f"txn-{i}", "2026-01-01") for i in range(5)]
    connector = _connector(FakeTransport(transactions=records))
    batches = list(connector.extract("transactions", DAY_WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(TRANSACTIONS_SCHEMA, check_metadata=False)


# --- failure translation (spec: failures raise actionable errors) ----------


def _zero_batches(connector: NavanConnector, stream: str) -> list[pa.RecordBatch]:
    """Drive extract() collecting emitted batches; failures must emit none."""
    emitted: list[pa.RecordBatch] = []
    for batch in connector.extract(stream, WINDOW):
        emitted.append(batch)
    return emitted


def test_4_error_handling_400_surfaces_api_message() -> None:
    body = json.dumps(
        {"status": 400, "message": "Date range must not exceed 93 days"}
    ).encode()
    transport = FakeTransport(
        overrides=[("/transactions", TransportResponse(status=400, body=body))]
    )
    with pytest.raises(NavanAPIError, match="Date range must not exceed 93 days") as excinfo:
        _zero_batches(_connector(transport), "transactions")
    assert "400" in str(excinfo.value)


def test_4_error_handling_401_is_actionable() -> None:
    transport = FakeTransport(
        overrides=[
            (
                "/transactions",
                TransportResponse(
                    status=401, body=json.dumps({"message": "Invalid access token"}).encode()
                ),
            )
        ]
    )
    with pytest.raises(NavanAPIError, match="authentication failed") as excinfo:
        _zero_batches(_connector(transport), "transactions")
    assert "401" in str(excinfo.value)
    assert "/transactions" in str(excinfo.value)


def test_4_error_handling_403_names_eligibility_causes() -> None:
    transport = FakeTransport(
        overrides=[
            (
                "/audit-logs",
                TransportResponse(
                    status=403, body=json.dumps({"message": "Forbidden"}).encode()
                ),
            )
        ]
    )
    with pytest.raises(NavanAPIError, match="access denied") as excinfo:
        _zero_batches(_connector(transport), "audit_logs")
    message = str(excinfo.value)
    assert "403" in message
    assert "Expense API access" in message
    assert "audit" in message  # audit-log eligibility is a documented 403 cause


def test_4_error_handling_429_includes_headers_and_request_id_without_retry() -> None:
    transport = FakeTransport(
        overrides=[
            (
                "/transactions",
                TransportResponse(
                    status=429,
                    body=json.dumps({"message": "Rate limit exceeded"}).encode(),
                    headers={"Retry-After": "30", "ta-request-uuid": "req-429"},
                ),
            )
        ]
    )
    with pytest.raises(NavanAPIError, match="rate limit exceeded") as excinfo:
        _zero_batches(_connector(transport), "transactions")
    message = str(excinfo.value)
    assert "429" in message
    assert "Retry-After" in message
    assert "req-429" in message
    assert len(_urls(transport, "/transactions")) == 1  # no in-process retry


@pytest.mark.parametrize(
    ("body", "needle"),
    [
        (b"<html>not json</html>", "not valid JSON"),
        (b'["unexpected"]', "is not a JSON object"),
        (b'{"items": []}', "no 'content' list"),
        (b'{"content": ["not-an-object"]}', "non-object record entry"),
    ],
)
def test_4_error_handling_malformed_payload_raises_with_zero_batches(
    body: bytes, needle: str
) -> None:
    transport = FakeTransport(
        overrides=[("/transactions", TransportResponse(status=200, body=body))]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=needle) as excinfo:
        for batch in _connector(transport).extract("transactions", DAY_WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert "/transactions" in str(excinfo.value)


# --- contract acceptance: the five mandated cases (2.3) --------------------


def test_1_populated_window_matches_spec() -> None:
    transport = FakeTransport(
        transactions=[make_transaction("txn-1", "2026-01-01")],
        audit_logs=[make_audit_log("log-1", "2026-01-01T00:30:00Z")],
    )
    connector = _connector(transport)
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"transactions": 1, "audit_logs": 1}
    assert _rows(connector, "transactions") == [EXPECTED_TRANSACTION_ROW]
    assert _rows(connector, "audit_logs") == [EXPECTED_AUDIT_ROW]


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    connector = _connector(FakeTransport())
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"transactions": 0, "audit_logs": 0}
    assert list(connector.extract("transactions", WINDOW)) == []


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    transport = FakeTransport(
        transactions=[
            make_transaction("txn-2", "2026-01-01"),
            make_transaction("txn-1", "2026-01-01"),
        ],
        audit_logs=[
            make_audit_log("log-2", "2026-01-01T00:45:00Z"),
            make_audit_log("log-1", "2026-01-01T00:15:00Z"),
        ],
    )
    connector = _connector(transport)
    first_txn = list(connector.extract("transactions", DAY_WINDOW))
    second_txn = list(connector.extract("transactions", DAY_WINDOW))
    assert pa.Table.from_batches(first_txn).equals(pa.Table.from_batches(second_txn))
    first_audit = list(connector.extract("audit_logs", WINDOW))
    second_audit = list(connector.extract("audit_logs", WINDOW))
    assert pa.Table.from_batches(first_audit).equals(pa.Table.from_batches(second_audit))


def test_5_extra_source_fields_leave_stream_unchanged() -> None:
    transport = FakeTransport(
        transactions=[
            make_transaction("txn-1", "2026-01-01", future_field="shiny", extra={"a": 1})
        ],
        audit_logs=[make_audit_log("log-1", "2026-01-01T00:30:00Z", future_field="shiny")],
    )
    connector = _connector(transport)
    txn_rows = _rows(connector, "transactions", DAY_WINDOW)
    assert set(txn_rows[0]) == {field.name for field in TRANSACTIONS_SCHEMA}
    audit_rows = _rows(connector, "audit_logs", WINDOW)
    assert set(audit_rows[0]) == {field.name for field in AUDIT_LOGS_SCHEMA}


def test_5_missing_declared_column_raises_with_zero_batches() -> None:
    record = make_transaction("txn-1", "2026-01-01")
    del record["vendor_name"]
    transport = FakeTransport(transactions=[record])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="declared column 'vendor_name'") as excinfo:
        for batch in _connector(transport).extract("transactions", DAY_WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert "'transactions'" in str(excinfo.value)


def test_5_missing_declared_column_on_audit_logs_raises() -> None:
    record = make_audit_log("log-1", "2026-01-01T00:30:00Z")
    del record["actor_name"]
    transport = FakeTransport(audit_logs=[record])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="declared column 'actor_name'"):
        for batch in _connector(transport).extract("audit_logs", WINDOW):
            emitted.append(batch)
    assert emitted == []


# --- projection details (2.2, design decisions 11-12) -----------------------


def test_column_absent_from_some_records_is_null() -> None:
    sparse = make_transaction("txn-2", "2026-01-01")
    del sparse["department"]
    sparse["posted_date"] = None
    transport = FakeTransport(
        transactions=[make_transaction("txn-1", "2026-01-01"), sparse]
    )
    rows = _rows(_connector(transport), "transactions", DAY_WINDOW)
    by_id = {row["id"]: row for row in rows}
    assert by_id["txn-2"]["department"] is None
    assert by_id["txn-2"]["posted_date"] is None
    assert by_id["txn-1"]["department"] == "Engineering"


def test_null_other_timestamp_column_emits_null() -> None:
    record = make_transaction("txn-1", "2026-01-01", modified_timestamp=None)
    transport = FakeTransport(transactions=[record])
    rows = _rows(_connector(transport), "transactions", DAY_WINDOW)
    assert rows[0]["modified_timestamp"] is None


def test_unparsable_window_time_names_stream_and_column() -> None:
    record = make_transaction("txn-1", "2026-01-01")
    record["transaction_date"] = "not-a-date"
    body = json.dumps({"content": [record], "has_next": False}).encode()
    transport = FakeTransport(
        overrides=[("/transactions", TransportResponse(status=200, body=body))]
    )
    with pytest.raises(ValueError, match="transaction_date"):
        _connector(transport).extract("transactions", DAY_WINDOW)


def test_non_string_window_time_names_stream_and_column() -> None:
    record = make_audit_log("log-1", "2026-01-01T00:30:00Z")
    record["event_timestamp"] = 12345
    body = json.dumps({"content": [record], "has_next": False}).encode()
    transport = FakeTransport(
        overrides=[("/audit-logs", TransportResponse(status=200, body=body))]
    )
    with pytest.raises(ValueError, match="event_timestamp"):
        _connector(transport).extract("audit_logs", WINDOW)
