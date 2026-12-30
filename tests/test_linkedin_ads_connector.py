"""Unit tests for the LinkedIn Ads connector: checklist cases + drift scenarios.

Covers AGENTS.md's five mandated cases (populated window, empty window,
idempotent rerun, error handling, schema drift) through
``assert_connector_contract``, plus the change's specific behaviors: exact
half-open window filtering on daily rows, stream→pivot binding, URL encoding
of the ``dateRange`` finder expression, header/version propagation, the
15,000-element cap, config precedence and env-var naming, deterministic
ordering, and batching. HTTP is reached only through the injectable
transport seam, so every response is a sanitized inline fixture and no
network is involved.
"""

import json
from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime
from typing import Any
from urllib.error import URLError
from urllib.parse import parse_qs, urlencode, urlsplit

import pyarrow as pa
import pytest

from balt.connectors.linkedin_ads import (
    CAMPAIGNS_SPEC,
    CREATIVES_SPEC,
    LinkedInAdsApiError,
    LinkedInAdsConnector,
    LinkedInAdsSettings,
)
from balt.contracts import ExtractWindow
from balt.testing import assert_connector_contract

TOKEN = "test-access-token"
ACCOUNT_URN = "urn:li:sponsoredAccount:51234"
DEFAULT_VERSION = "202601"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 3, tzinfo=UTC),
)

_FIELDS = {"dateRange", "pivotValues", "impressions", "clicks", "costInLocalCurrency"}

ENV_VARS = (
    "BALT_LINKEDIN_ADS_ACCESS_TOKEN",
    "BALT_LINKEDIN_ADS_ACCOUNT_URN",
    "BALT_LINKEDIN_ADS_API_VERSION",
)


def _element(day: str, urn: str, **overrides: Any) -> dict[str, Any]:
    """One Ad Analytics element as the API returns it (overrides replace keys)."""
    year, month, dd = (int(part) for part in day.split("-"))
    record: dict[str, Any] = {
        "dateRange": {
            "start": {"year": year, "month": month, "day": dd},
            "end": {"year": year, "month": month, "day": dd},
        },
        "pivotValues": [urn],
        "impressions": 100,
        "clicks": 7,
        "costInLocalCurrency": 1.5,
    }
    record.update(overrides)
    return record


def _payload(elements: list[dict[str, Any]]) -> bytes:
    body: dict[str, Any] = {"elements": elements, "paging": {"count": len(elements)}}
    return json.dumps(body).encode()


#: Campaign elements in endpoint (unspecified) order; the last one sits on the
#: window's final boundary day and must be dropped by the half-open filter.
CAMPAIGN_ELEMENTS = [
    _element("2026-01-01", "urn:li:sponsoredCampaign:200", impressions=200, clicks=2,
             costInLocalCurrency=3.5),
    _element("2026-01-02", "urn:li:sponsoredCampaign:100", impressions=50, clicks=1,
             costInLocalCurrency=0.5),
    _element("2026-01-01", "urn:li:sponsoredCampaign:100"),
    _element("2026-01-03", "urn:li:sponsoredCampaign:100"),
]

#: The same elements projected onto the declared schema, in the required
#: stable (date, pivot_values) order.
CAMPAIGN_ROWS: list[dict[str, Any]] = [
    {"date": date(2026, 1, 1), "pivot_values": "urn:li:sponsoredCampaign:100",
     "impressions": 100, "clicks": 7, "cost_in_local_currency": 1.5},
    {"date": date(2026, 1, 1), "pivot_values": "urn:li:sponsoredCampaign:200",
     "impressions": 200, "clicks": 2, "cost_in_local_currency": 3.5},
    {"date": date(2026, 1, 2), "pivot_values": "urn:li:sponsoredCampaign:100",
     "impressions": 50, "clicks": 1, "cost_in_local_currency": 0.5},
]

CREATIVE_ELEMENTS = [
    _element("2026-01-02", "urn:li:sponsoredCreative:901", impressions=20, clicks=3,
             costInLocalCurrency=0.75),
    _element("2026-01-01", "urn:li:sponsoredCreative:901", impressions=10, clicks=1,
             costInLocalCurrency=0.25),
]

CREATIVE_ROWS: list[dict[str, Any]] = [
    {"date": date(2026, 1, 1), "pivot_values": "urn:li:sponsoredCreative:901",
     "impressions": 10, "clicks": 1, "cost_in_local_currency": 0.25},
    {"date": date(2026, 1, 2), "pivot_values": "urn:li:sponsoredCreative:901",
     "impressions": 20, "clicks": 3, "cost_in_local_currency": 0.75},
]


class _FakeTransport:
    """Records every request and replays canned ``(status, body)`` pairs in order."""

    def __init__(
        self,
        responses: list[tuple[int, bytes]] | None = None,
        *,
        error: Exception | None = None,
    ) -> None:
        self.requests: list[dict[str, Any]] = []
        self._responses = list(responses) if responses is not None else None
        self._error = error

    def __call__(self, url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        self.requests.append({"url": url, "headers": dict(headers)})
        if self._error is not None:
            raise self._error
        if self._responses is None:
            return 200, _payload([])  # an empty window by default
        if self._responses:
            return self._responses.pop(0)
        raise AssertionError(f"unexpected transport call: {url}")


def _connector(
    transport: _FakeTransport | None = None, **overrides: Any
) -> LinkedInAdsConnector:
    return LinkedInAdsConnector(
        TOKEN,
        ACCOUNT_URN,
        transport=transport if transport is not None else _FakeTransport(),
        **overrides,
    )


def _query(transport: _FakeTransport, index: int = 0) -> dict[str, list[str]]:
    return parse_qs(urlsplit(transport.requests[index]["url"]).query)


def _emitted(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_linkedin_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for variable in ENV_VARS:
        monkeypatch.delenv(variable, raising=False)


# --- configuration (1.2) ----------------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_LINKEDIN_ADS_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_LINKEDIN_ADS_ACCOUNT_URN", "urn:li:sponsoredAccount:51234")
    settings = LinkedInAdsSettings()  # no connector arguments involved
    assert settings.access_token == "env-token"
    assert settings.account_urn == "urn:li:sponsoredAccount:51234"
    assert settings.api_version == DEFAULT_VERSION  # defaults when unset


def test_settings_descriptions_name_environment_variables() -> None:
    for field_name, variable in (
        ("access_token", "BALT_LINKEDIN_ADS_ACCESS_TOKEN"),
        ("account_urn", "BALT_LINKEDIN_ADS_ACCOUNT_URN"),
        ("api_version", "BALT_LINKEDIN_ADS_API_VERSION"),
    ):
        description = LinkedInAdsSettings.model_fields[field_name].description or ""
        assert variable in description


def test_env_credentials_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_LINKEDIN_ADS_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_LINKEDIN_ADS_ACCOUNT_URN", "urn:li:sponsoredAccount:51234")
    monkeypatch.setenv("BALT_LINKEDIN_ADS_API_VERSION", "202511")
    transport = _FakeTransport()
    LinkedInAdsConnector(transport=transport).extract("campaigns", WINDOW)
    headers = transport.requests[0]["headers"]
    assert headers["Authorization"] == "Bearer env-token"
    assert headers["LinkedIn-Version"] == "202511"
    assert _query(transport)["accounts"] == ["List(urn:li:sponsoredAccount:51234)"]


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_LINKEDIN_ADS_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_LINKEDIN_ADS_ACCOUNT_URN", "urn:li:sponsoredAccount:51234")
    monkeypatch.setenv("BALT_LINKEDIN_ADS_API_VERSION", "202511")
    transport = _FakeTransport()
    LinkedInAdsConnector(
        access_token="ctor-token", api_version="202509", transport=transport
    ).extract("campaigns", WINDOW)
    headers = transport.requests[0]["headers"]
    assert headers["Authorization"] == "Bearer ctor-token"
    assert headers["LinkedIn-Version"] == "202509"


def test_missing_access_token_names_environment_variable() -> None:
    connector = LinkedInAdsConnector(account_urn=ACCOUNT_URN, transport=_FakeTransport())
    with pytest.raises(ValueError, match="BALT_LINKEDIN_ADS_ACCESS_TOKEN"):
        connector.extract("campaigns", WINDOW)


def test_missing_account_urn_names_environment_variable() -> None:
    connector = LinkedInAdsConnector(access_token=TOKEN, transport=_FakeTransport())
    with pytest.raises(ValueError, match="BALT_LINKEDIN_ADS_ACCOUNT_URN"):
        connector.extract("campaigns", WINDOW)


def test_malformed_account_urn_names_variable_and_expected_shape() -> None:
    connector = LinkedInAdsConnector(
        TOKEN, "sponsoredAccount:123", transport=_FakeTransport()
    )
    with pytest.raises(ValueError) as excinfo:
        connector.extract("campaigns", WINDOW)
    message = str(excinfo.value)
    assert "BALT_LINKEDIN_ADS_ACCOUNT_URN" in message
    assert "urn:li:sponsoredAccount:<id>" in message


def test_api_version_defaults_when_unset() -> None:
    transport = _FakeTransport()
    _connector(transport, api_version=None).extract("campaigns", WINDOW)
    assert transport.requests[0]["headers"]["LinkedIn-Version"] == DEFAULT_VERSION


def test_streams_declare_campaigns_and_creatives() -> None:
    assert _connector().streams() == (CAMPAIGNS_SPEC, CREATIVES_SPEC)


def test_unknown_stream_lists_declared_names() -> None:
    with pytest.raises(KeyError, match=r"unknown stream 'nope'.*campaigns.*creatives"):
        _connector().extract("nope", WINDOW)


# --- transport seam + request construction (2.1) ----------------------------


def test_request_carries_endpoint_auth_version_and_window_range() -> None:
    transport = _FakeTransport([(200, _payload([]))])
    _connector(transport).extract("campaigns", WINDOW)
    request = transport.requests[0]
    assert request["url"].startswith("https://api.linkedin.com/rest/adAnalytics?")
    query = parse_qs(urlsplit(request["url"]).query)
    assert query["q"] == ["analytics"]
    assert query["timeGranularity"] == ["DAILY"]
    assert query["dateRange"] == [
        "(start:(year:2026,month:1,day:1),end:(year:2026,month:1,day:3))"
    ]
    assert query["accounts"] == [f"List({ACCOUNT_URN})"]
    headers = request["headers"]
    assert headers["Authorization"] == f"Bearer {TOKEN}"
    assert headers["LinkedIn-Version"] == DEFAULT_VERSION
    assert headers["X-Restli-Protocol-Version"] == "2.0.0"


def test_date_range_is_percent_encoded_in_the_url() -> None:
    transport = _FakeTransport([(200, _payload([]))])
    _connector(transport).extract("campaigns", WINDOW)
    query = urlsplit(transport.requests[0]["url"]).query
    expected = "(start:(year:2026,month:1,day:1),end:(year:2026,month:1,day:3))"
    assert urlencode({"dateRange": expected}) in query
    assert "dateRange=(" not in query  # raw parens never break the query string


def test_each_stream_selects_its_pivot_and_declared_fields() -> None:
    transport = _FakeTransport(
        [(200, _payload(CAMPAIGN_ELEMENTS)), (200, _payload(CREATIVE_ELEMENTS))]
    )
    connector = _connector(transport)
    campaign_batches = list(connector.extract("campaigns", WINDOW))
    creative_batches = list(connector.extract("creatives", WINDOW))
    assert _query(transport, 0)["pivot"] == ["CAMPAIGN"]
    assert _query(transport, 1)["pivot"] == ["CREATIVE"]
    assert set(_query(transport, 0)["fields"][0].split(",")) == _FIELDS
    assert set(_query(transport, 1)["fields"][0].split(",")) == _FIELDS
    assert campaign_batches[0].schema.equals(CAMPAIGNS_SPEC.schema, check_metadata=False)
    assert creative_batches[0].schema.equals(CREATIVES_SPEC.schema, check_metadata=False)


def test_historical_window_query_ignores_current_date() -> None:
    window = ExtractWindow(
        start=datetime(2025, 6, 15, tzinfo=UTC),
        end=datetime(2025, 6, 17, tzinfo=UTC),
    )
    transport = _FakeTransport([(200, _payload([]))])
    _connector(transport).extract("campaigns", window)
    assert _query(transport)["dateRange"] == [
        "(start:(year:2025,month:6,day:15),end:(year:2025,month:6,day:17))"
    ]


# --- window semantics + projection (2.2) ------------------------------------


def test_boundary_days_kept_per_half_open_window() -> None:
    transport = _FakeTransport([(200, _payload(CAMPAIGN_ELEMENTS))])
    rows = _emitted(_connector(transport).extract("campaigns", WINDOW))
    # 2026-01-01 and 2026-01-02 kept; the inclusive end day 2026-01-03 dropped.
    assert rows == CAMPAIGN_ROWS
    assert {row["date"] for row in rows} == {date(2026, 1, 1), date(2026, 1, 2)}


def test_sub_day_window_yields_no_daily_row() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, 10, tzinfo=UTC),
        end=datetime(2026, 1, 1, 12, tzinfo=UTC),
    )
    transport = _FakeTransport([(200, _payload([_element("2026-01-01", "urn:li:sponsoredCampaign:100")]))])
    batches = list(_connector(transport).extract("campaigns", window))
    assert batches == []
    assert _query(transport)["dateRange"] == [
        "(start:(year:2026,month:1,day:1),end:(year:2026,month:1,day:1))"
    ]


def test_inactive_day_produces_no_row() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 4, tzinfo=UTC),
    )
    transport = _FakeTransport([(200, _payload([_element("2026-01-01", "urn:li:sponsoredCampaign:100")]))])
    batches = list(_connector(transport).extract("campaigns", window))
    # Only 2026-01-01 had activity: no zero-filled rows for 01-02/01-03,
    # and the schema is unchanged.
    assert [batch.num_rows for batch in batches] == [1]
    assert batches[0].schema.equals(CAMPAIGNS_SPEC.schema, check_metadata=False)


def test_response_at_element_cap_raises_with_zero_batches() -> None:
    elements = [_element("2026-01-01", "urn:li:sponsoredCampaign:1") for _ in range(15_000)]
    transport = _FakeTransport([(200, _payload(elements))])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="15000-element cap.*shorten the extraction window"):
        emitted.extend(_connector(transport).extract("campaigns", WINDOW))
    assert emitted == []


def test_deterministic_ordering_under_shuffled_elements() -> None:
    forward = _FakeTransport([(200, _payload(CAMPAIGN_ELEMENTS))])
    reversed_transport = _FakeTransport([(200, _payload(list(reversed(CAMPAIGN_ELEMENTS))))])
    first = _emitted(_connector(forward).extract("campaigns", WINDOW))
    second = _emitted(_connector(reversed_transport).extract("campaigns", WINDOW))
    assert first == second == CAMPAIGN_ROWS


def test_batching_at_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.linkedin_ads.connector._BATCH_ROWS", 2)
    elements = [
        _element("2026-01-01", f"urn:li:sponsoredCampaign:{100 + i}") for i in range(5)
    ]
    transport = _FakeTransport([(200, _payload(elements))])
    batches = list(_connector(transport).extract("campaigns", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    assert all(
        batch.schema.equals(CAMPAIGNS_SPEC.schema, check_metadata=False) for batch in batches
    )


# --- failure translation (3.1) ----------------------------------------------


def test_rejected_credentials_raise_with_status_and_message() -> None:
    body = json.dumps({"status": 401, "message": "Expired token."}).encode()
    transport = _FakeTransport([(401, body)])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError) as excinfo:
        emitted.extend(_connector(transport).extract("campaigns", WINDOW))
    message = str(excinfo.value)
    assert "401" in message
    assert "Expired token." in message
    assert "BALT_LINKEDIN_ADS_ACCESS_TOKEN" in message  # actionable hint
    assert isinstance(excinfo.value.__cause__, LinkedInAdsApiError)
    assert emitted == []


def test_rate_limited_response_raises_actionable_error() -> None:
    body = json.dumps({"status": 429, "message": "Throttled"}).encode()
    transport = _FakeTransport([(429, body)])
    with pytest.raises(ConnectionError, match="429.*rate limited"):
        list(_connector(transport).extract("campaigns", WINDOW))


def test_http_failure_without_json_body_raises_with_status_and_snippet() -> None:
    transport = _FakeTransport([(500, b"  Internal   Server Error  ")])
    with pytest.raises(ConnectionError, match="500.*Internal Server Error"):
        list(_connector(transport).extract("campaigns", WINDOW))


def test_malformed_json_raises_value_error() -> None:
    transport = _FakeTransport([(200, b"<html>gateway error</html>")])
    with pytest.raises(ValueError, match="not valid JSON"):
        list(_connector(transport).extract("campaigns", WINDOW))


def test_response_without_elements_array_raises_value_error() -> None:
    transport = _FakeTransport([(200, json.dumps({"paging": {}}).encode())])
    with pytest.raises(ValueError, match="elements"):
        list(_connector(transport).extract("campaigns", WINDOW))


def test_connection_failure_raises_connection_error() -> None:
    transport = _FakeTransport(error=URLError("dns failure"))
    with pytest.raises(ConnectionError, match="could not be reached"):
        list(_connector(transport).extract("campaigns", WINDOW))


# --- contract acceptance (4.1-4.5) ------------------------------------------


def test_populated_window_passes_contract() -> None:
    transport = _FakeTransport(
        [(200, _payload(CAMPAIGN_ELEMENTS)), (200, _payload(CREATIVE_ELEMENTS))]
    )
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"campaigns": len(CAMPAIGN_ROWS), "creatives": len(CREATIVE_ROWS)}


def test_empty_window_yields_valid_zero_row_stream() -> None:
    connector = _connector()  # default fake transport answers empty elements
    assert list(connector.extract("campaigns", WINDOW)) == []
    assert list(connector.extract("creatives", WINDOW)) == []
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"campaigns": 0, "creatives": 0}


def test_idempotent_rerun_emits_identical_batches() -> None:
    payload = _payload(CAMPAIGN_ELEMENTS)
    transport = _FakeTransport([(200, payload), (200, payload)])
    connector = _connector(transport)
    first = _emitted(connector.extract("campaigns", WINDOW))
    second = _emitted(connector.extract("campaigns", WINDOW))
    assert first == second == CAMPAIGN_ROWS


def test_401_and_malformed_payload_raise_with_zero_batches() -> None:
    emitted: list[pa.RecordBatch] = []
    rejected = _FakeTransport(
        [(401, json.dumps({"status": 401, "message": "Expired token."}).encode())]
    )
    with pytest.raises(ConnectionError, match="401"):
        emitted.extend(_connector(rejected).extract("campaigns", WINDOW))
    assert emitted == []

    malformed = _FakeTransport([(200, b"<html>gateway error</html>")])
    with pytest.raises(ValueError, match="not valid JSON"):
        emitted.extend(_connector(malformed).extract("campaigns", WINDOW))
    assert emitted == []


def test_undeclared_field_in_response_leaves_stream_unchanged() -> None:
    element = _element("2026-01-01", "urn:li:sponsoredCampaign:100", extraMetric=42)
    transport = _FakeTransport([(200, _payload([element]))])
    batches = list(_connector(transport).extract("campaigns", WINDOW))
    assert batches[0].schema.equals(CAMPAIGNS_SPEC.schema, check_metadata=False)
    rows = _emitted(iter(batches))
    assert set(rows[0]) == set(CAMPAIGNS_SPEC.schema.names)
    assert rows == [
        {"date": date(2026, 1, 1), "pivot_values": "urn:li:sponsoredCampaign:100",
         "impressions": 100, "clicks": 7, "cost_in_local_currency": 1.5}
    ]


def test_declared_field_missing_raises_with_zero_batches() -> None:
    element = _element("2026-01-01", "urn:li:sponsoredCampaign:100")
    del element["costInLocalCurrency"]
    transport = _FakeTransport([(200, _payload([element]))])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="'campaigns'.*'cost_in_local_currency'"):
        emitted.extend(_connector(transport).extract("campaigns", WINDOW))
    assert emitted == []
