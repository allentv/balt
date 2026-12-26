"""Unit tests for the Google Ads connector: checklist cases + drift scenarios.

All HTTP is faked through the ``transport=`` seam: sanitized inline JSON
responses in the ``searchStream`` shape (one streamed array of result
objects), no network, no real credentials.
"""

import io
import json
from collections.abc import Mapping
from datetime import datetime, timezone
from email.message import Message
from typing import Any
from urllib.error import HTTPError, URLError

import pytest

from balt.connectors.google_ads import (
    CAMPAIGNS_SPEC,
    GoogleAdsConnector,
    GoogleAdsSettings,
)
from balt.contracts import ExtractWindow
from balt.testing import assert_connector_contract

UTC = timezone.utc

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 5, tzinfo=UTC),
)

_ENDPOINT = (
    "https://googleads.googleapis.com/v26/customers/[PHONE]/googleAds:searchStream"
)
_SELECT = (
    "SELECT campaign.id, campaign.name, campaign.status, segments.date, "
    "metrics.impressions, metrics.clicks, metrics.cost_micros"
)


def _row(day: str, campaign_id: str = "1001", **extra: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "campaign": {"id": campaign_id, "name": "Brand", "status": "ENABLED"},
        "segments": {"date": day},
        "metrics": {"impressions": "120", "clicks": "9", "cost_micros": "15000000"},
    }
    record.update(extra)
    return record


ROWS: list[dict[str, Any]] = [
    _row("2026-01-01", campaign_id="1002"),
    _row("2026-01-01", campaign_id="1001"),
    _row("2026-01-02", campaign_id="1001"),
    _row("2026-01-04", campaign_id="1003"),
]


def _response(*objects: list[dict[str, Any]]) -> bytes:
    """The searchStream body: one streamed JSON array of result objects."""
    return json.dumps([{"results": list(obj)} for obj in objects]).encode()


class _FakeTransport:
    """Records the request and replays one canned response (or raises)."""

    def __init__(self, response: bytes | Exception | None = None) -> None:
        self.requests: list[dict[str, Any]] = []
        self._response = b"[]" if response is None else response

    def __call__(
        self, method: str, url: str, headers: Mapping[str, str], body: bytes | None
    ) -> bytes:
        self.requests.append(
            {"method": method, "url": url, "headers": dict(headers), "body": body}
        )
        if isinstance(self._response, Exception):
            raise self._response
        return self._response


def _connector(
    response: bytes | Exception | None = None, **kwargs: Any
) -> tuple[GoogleAdsConnector, _FakeTransport]:
    transport = _FakeTransport(response)
    kwargs.setdefault("access_token", "test-token")
    kwargs.setdefault("customer_id", "[PHONE]")
    return GoogleAdsConnector(transport=transport, **kwargs), transport


def _http_error(url: str, code: int, reason: str, message: str | None) -> HTTPError:
    fp = (
        io.BytesIO(json.dumps({"error": {"code": code, "message": message}}).encode())
        if message is not None
        else None
    )
    return HTTPError(url, code, reason, Message(), fp)


@pytest.fixture(autouse=True)
def _no_google_ads_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for variable in (
        "BALT_GOOGLE_ADS_ACCESS_TOKEN",
        "BALT_GOOGLE_ADS_CUSTOMER_ID",
        "BALT_GOOGLE_ADS_LOGIN_CUSTOMER_ID",
    ):
        monkeypatch.delenv(variable, raising=False)


# --- configuration (1.2) ----------------------------------------------------


def test_settings_construct_directly_from_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BALT_GOOGLE_ADS_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_GOOGLE_ADS_CUSTOMER_ID", "[PHONE]")
    monkeypatch.setenv("BALT_GOOGLE_ADS_LOGIN_CUSTOMER_ID", "[PHONE]")
    settings = GoogleAdsSettings()
    assert settings.access_token == "env-token"
    assert settings.customer_id == "[PHONE]"
    assert settings.login_customer_id == "[PHONE]"


def test_settings_descriptions_name_environment_variables() -> None:
    for field_name, env_var in (
        ("access_token", "BALT_GOOGLE_ADS_ACCESS_TOKEN"),
        ("customer_id", "BALT_GOOGLE_ADS_CUSTOMER_ID"),
        ("login_customer_id", "BALT_GOOGLE_ADS_LOGIN_CUSTOMER_ID"),
    ):
        description = GoogleAdsSettings.model_fields[field_name].description
        assert description is not None, field_name
        assert env_var in description


def test_env_credentials_used_when_constructor_omits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BALT_GOOGLE_ADS_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_GOOGLE_ADS_CUSTOMER_ID", "[PHONE]")
    transport = _FakeTransport()
    connector = GoogleAdsConnector(transport=transport)
    list(connector.extract("campaigns", WINDOW))
    request = transport.requests[0]
    assert request["headers"]["Authorization"] == "Bearer env-token"
    assert "/customers/[PHONE]/" in request["url"]


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_GOOGLE_ADS_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_GOOGLE_ADS_CUSTOMER_ID", "[PHONE]")
    transport = _FakeTransport()
    connector = GoogleAdsConnector(
        access_token="ctor-token", customer_id="[PHONE]", transport=transport
    )
    list(connector.extract("campaigns", WINDOW))
    request = transport.requests[0]
    assert request["headers"]["Authorization"] == "Bearer ctor-token"
    assert "/customers/[PHONE]/" in request["url"]


def test_missing_access_token_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_GOOGLE_ADS_ACCESS_TOKEN"):
        GoogleAdsConnector().extract("campaigns", WINDOW)


def test_missing_customer_id_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_GOOGLE_ADS_CUSTOMER_ID"):
        GoogleAdsConnector(access_token="only-a-token").extract("campaigns", WINDOW)


def test_streams_declares_campaigns_spec() -> None:
    assert GoogleAdsConnector().streams() == (CAMPAIGNS_SPEC,)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match=r"unknown stream 'ad_groups'.*campaigns"):
        GoogleAdsConnector().extract("ad_groups", WINDOW)


# --- transport seam + auth (2.1) --------------------------------------------


def test_request_url_headers_and_query_body() -> None:
    connector, transport = _connector()
    list(connector.extract("campaigns", WINDOW))
    assert len(transport.requests) == 1
    request = transport.requests[0]
    assert request["method"] == "POST"
    assert request["url"] == _ENDPOINT
    headers = request["headers"]
    assert headers["Authorization"] == "Bearer test-token"
    assert headers["Content-Type"] == "application/json"
    assert "developer-token" not in headers  # sunset 2026-09-09: never sent
    assert "login-customer-id" not in headers
    assert json.loads(request["body"]) == {
        "query": (
            f"{_SELECT} FROM campaign "
            "WHERE segments.date >= '2026-01-01' AND segments.date <= '2026-01-05' "
            "ORDER BY segments.date ASC, campaign.id ASC"
        )
    }


def test_login_customer_id_header_only_when_configured() -> None:
    connector, transport = _connector(login_customer_id="[PHONE]")
    list(connector.extract("campaigns", WINDOW))
    assert transport.requests[0]["headers"]["login-customer-id"] == "[PHONE]"

    connector, transport = _connector()
    list(connector.extract("campaigns", WINDOW))
    assert "login-customer-id" not in transport.requests[0]["headers"]


def test_customer_id_hyphens_stripped_in_url() -> None:
    connector, transport = _connector(customer_id="[PHONE]")
    list(connector.extract("campaigns", WINDOW))
    assert transport.requests[0]["url"] == _ENDPOINT


# --- window semantics + projection (2.2) ------------------------------------


def test_query_encodes_inclusive_window_date_bounds() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC), end=datetime(2026, 1, 3, tzinfo=UTC)
    )
    connector, transport = _connector()
    list(connector.extract("campaigns", window))
    query = json.loads(transport.requests[0]["body"])["query"]
    assert query == (
        f"{_SELECT} FROM campaign "
        "WHERE segments.date >= '2026-01-01' AND segments.date <= '2026-01-03' "
        "ORDER BY segments.date ASC, campaign.id ASC"
    )


def test_half_open_filtering_at_both_boundary_days() -> None:
    rows = [
        _row("2025-12-31", campaign_id="0999"),
        _row("2026-01-01", campaign_id="1001"),
        _row("2026-01-02", campaign_id="1001"),
        _row("2026-01-03", campaign_id="1001"),
    ]
    window = ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC), end=datetime(2026, 1, 3, tzinfo=UTC)
    )
    connector, transport = _connector(_response(rows))
    batches = list(connector.extract("campaigns", window))
    emitted = [
        record["segments_date"].date().isoformat()
        for batch in batches
        for record in batch.to_pylist()
    ]
    # rows dated 2025-12-31 and 2026-01-03 (the end day) are dropped
    assert emitted == ["2026-01-01", "2026-01-02"]
    # ...while the query still over-fetches both boundary days inclusively
    query = json.loads(transport.requests[0]["body"])["query"]
    assert "segments.date >= '2026-01-01'" in query
    assert "segments.date <= '2026-01-03'" in query


def test_historical_window_independent_of_now() -> None:
    rows = [
        _row("2024-03-02", campaign_id="1001"),
        _row("2024-03-01", campaign_id="1002"),
        _row("2024-03-03", campaign_id="1003"),
    ]
    window = ExtractWindow(
        start=datetime(2024, 3, 1, tzinfo=UTC), end=datetime(2024, 3, 3, tzinfo=UTC)
    )
    connector, _ = _connector(_response(rows))
    batches = list(connector.extract("campaigns", window))
    emitted = [
        record["campaign_id"] for batch in batches for record in batch.to_pylist()
    ]
    # exactly the rows inside the historical [start, end): 03-01 then 03-02
    assert emitted == ["1002", "1001"]


def test_declared_field_missing_raises_with_zero_batches() -> None:
    row = _row("2026-01-02")
    del row["campaign"]["name"]
    connector, _ = _connector(_response([row]))
    batches: list[Any] = []
    with pytest.raises(
        ValueError, match=r"stream 'campaigns': declared field 'campaign_name'"
    ):
        for batch in connector.extract("campaigns", WINDOW):
            batches.append(batch)
    assert batches == []


def test_extra_response_fields_absent_from_output() -> None:
    row = _row("2026-01-02", quality_score="7")
    row["campaign"]["resourceName"] = "customers/[PHONE]/campaigns/1001"
    connector, _ = _connector(_response([row]))
    batches = list(connector.extract("campaigns", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(CAMPAIGNS_SPEC.schema, check_metadata=False)
    assert "quality_score" not in batches[0].schema.names
    assert "resourceName" not in batches[0].schema.names
    assert "quality_score" not in batches[0].to_pylist()[0]


def test_string_metrics_convert_to_int64() -> None:
    connector, _ = _connector(_response([_row("2026-01-02")]))
    batches = list(connector.extract("campaigns", WINDOW))
    record = batches[0].to_pylist()[0]
    assert record["impressions"] == 120
    assert record["clicks"] == 9
    assert record["cost_micros"] == 15000000


def test_ten_thousand_row_batches_after_stable_sort() -> None:
    rows = [_row("2026-01-02", campaign_id=f"{10000 - i:06d}") for i in range(10_001)]
    connector, _ = _connector(_response(rows))
    batches = list(connector.extract("campaigns", WINDOW))
    assert [batch.num_rows for batch in batches] == [10_000, 1]
    ids = [
        record["campaign_id"] for batch in batches for record in batch.to_pylist()
    ]
    assert len(ids) == 10_001
    assert ids == sorted(ids)


# --- multi-object response (2.3) --------------------------------------------


def test_multi_object_response_emits_each_row_once_in_order() -> None:
    object_one = [
        _row("2026-01-02", campaign_id="1009"),
        _row("2026-01-01", campaign_id="1005"),
    ]
    object_two = [
        _row("2026-01-01", campaign_id="1001"),
        _row("2026-01-02", campaign_id="1002"),
        _row("2026-01-04", campaign_id="1003"),
    ]
    connector, _ = _connector(_response(object_one, object_two))
    batches = list(connector.extract("campaigns", WINDOW))
    records = [record for batch in batches for record in batch.to_pylist()]
    assert [
        (record["segments_date"].date().isoformat(), record["campaign_id"])
        for record in records
    ] == [
        ("2026-01-01", "1001"),
        ("2026-01-01", "1005"),
        ("2026-01-02", "1002"),
        ("2026-01-02", "1009"),
        ("2026-01-04", "1003"),
    ]
    for batch in batches:
        assert batch.schema.equals(CAMPAIGNS_SPEC.schema, check_metadata=False)


# --- failure translation (3.1) ----------------------------------------------


def test_401_raises_permission_error_with_google_message() -> None:
    error = _http_error(
        _ENDPOINT,
        401,
        "Unauthorized",
        "Request had invalid authentication credentials. The token has expired.",
    )
    connector, _ = _connector(error)
    batches: list[Any] = []
    with pytest.raises(PermissionError, match=r"HTTP 401.*token has expired"):
        for batch in connector.extract("campaigns", WINDOW):
            batches.append(batch)
    assert batches == []


def test_403_inaccessible_customer_raises_permission_error() -> None:
    error = _http_error(
        _ENDPOINT,
        403,
        "Forbidden",
        "The customer does not have access or the customer id is invalid.",
    )
    connector, _ = _connector(error)
    with pytest.raises(PermissionError, match=r"HTTP 403.*does not have access"):
        connector.extract("campaigns", WINDOW)


def test_400_gaql_error_raises_value_error() -> None:
    error = _http_error(
        _ENDPOINT, 400, "Bad Request", "Invalid GAQL query: 'FROM camapaign'."
    )
    connector, _ = _connector(error)
    with pytest.raises(
        ValueError, match=r"invalid GAQL query.*HTTP 400.*Invalid GAQL query"
    ):
        connector.extract("campaigns", WINDOW)


def test_server_error_raises_runtime_error() -> None:
    error = _http_error(_ENDPOINT, 500, "Internal Server Error", "backendError")
    connector, _ = _connector(error)
    with pytest.raises(
        RuntimeError, match=r"google ads searchStream .*HTTP 500.*backendError"
    ):
        connector.extract("campaigns", WINDOW)


def test_transport_failure_raises_connection_error() -> None:
    connector, _ = _connector(URLError("connection refused"))
    with pytest.raises(
        ConnectionError, match=r"google ads searchStream .*could not be reached"
    ):
        connector.extract("campaigns", WINDOW)


def test_malformed_json_raises_value_error() -> None:
    connector, _ = _connector(b"<html>gateway error</html>")
    with pytest.raises(ValueError, match="not valid JSON"):
        connector.extract("campaigns", WINDOW)


def test_non_array_payload_raises_value_error() -> None:
    connector, _ = _connector(b'"just a string"')
    with pytest.raises(ValueError, match="must be a JSON array"):
        connector.extract("campaigns", WINDOW)


def test_result_object_without_results_raises_value_error() -> None:
    connector, _ = _connector(b'[{"unexpected": true}]')
    with pytest.raises(ValueError, match="without a 'results' array"):
        connector.extract("campaigns", WINDOW)


# --- contract acceptance (4.1-4.4) ------------------------------------------


def test_populated_window_passes_contract() -> None:
    connector, _ = _connector(_response(ROWS))
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"campaigns": len(ROWS)}


def test_empty_window_yields_valid_zero_row_stream() -> None:
    connector, _ = _connector()
    batches = list(connector.extract("campaigns", WINDOW))
    assert batches == []
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"campaigns": 0}


def test_idempotent_rerun_emits_identical_batches() -> None:
    def run() -> list[list[dict[str, Any]]]:
        connector, _ = _connector(_response(ROWS))
        return [batch.to_pylist() for batch in connector.extract("campaigns", WINDOW)]

    first, second = run(), run()
    assert first == second
    assert [record["campaign_id"] for record in first[0]] == [
        "1001",
        "1002",
        "1001",
        "1003",
    ]


def test_response_schema_drift_leaves_stream_unchanged() -> None:
    enriched = [_row("2026-01-02", quality_score="7"), _row("2026-01-03")]
    enriched[1]["segments"]["hour"] = "15"
    connector, _ = _connector(_response(enriched))
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"campaigns": 2}
    batches = list(connector.extract("campaigns", WINDOW))
    assert batches[0].schema.equals(CAMPAIGNS_SPEC.schema, check_metadata=False)
    assert "quality_score" not in batches[0].schema.names
    assert "hour" not in batches[0].schema.names


def test_missing_declared_field_drift_raises_with_zero_batches() -> None:
    row = _row("2026-01-02")
    del row["metrics"]["impressions"]
    connector, _ = _connector(_response([row]))
    batches: list[Any] = []
    with pytest.raises(
        ValueError, match=r"stream 'campaigns': declared field 'impressions'"
    ):
        for batch in connector.extract("campaigns", WINDOW):
            batches.append(batch)
    assert batches == []
