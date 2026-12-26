"""Unit tests for the Facebook Ads connector: checklist cases + drift scenarios.

All HTTP is faked through the ``transport=`` seam: sanitized inline JSON
insight pages and canned ``(status, body)`` pairs, no network, no real
credentials.
"""

import json
from collections.abc import Mapping
from datetime import date, datetime, timezone
from typing import Any
from urllib.error import URLError
from urllib.parse import parse_qs, urlsplit

import pyarrow as pa
import pytest

from balt.connectors.facebook_ads import (
    ADS_SPEC,
    CAMPAIGNS_SPEC,
    FacebookAdsApiError,
    FacebookAdsConnector,
    FacebookAdsSettings,
)
from balt.contracts import ExtractWindow, as_batch_reader
from balt.testing import assert_connector_contract

UTC = timezone.utc

TOKEN = "test-access-token"
ACCOUNT = "[PHONE]"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 3, tzinfo=UTC),
)

CAMPAIGN_FIELDS = [
    "campaign_id",
    "campaign_name",
    "date_start",
    "impressions",
    "clicks",
    "spend",
]
AD_FIELDS = ["ad_id", "ad_name", "campaign_id", "date_start", "impressions", "clicks", "spend"]


def _campaign_row(day: str, **overrides: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "campaign_id": "1001",
        "campaign_name": "Example Campaign",
        "date_start": day,
        "impressions": "120",
        "clicks": "7",
        "spend": "12.5",
    }
    record.update(overrides)
    return record


def _ad_row(day: str, **overrides: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "ad_id": "2001",
        "ad_name": "Example Ad",
        "campaign_id": "1001",
        "date_start": day,
        "impressions": "60",
        "clicks": "3",
        "spend": "6.25",
    }
    record.update(overrides)
    return record


def _payload(records: list[dict[str, Any]], next_url: str | None = None) -> bytes:
    body: dict[str, Any] = {"data": records}
    if next_url is not None:
        body["paging"] = {
            "cursors": {"before": "cursor-1", "after": "cursor-2"},
            "next": next_url,
        }
    return json.dumps(body).encode()


CAMPAIGN_ROWS = [
    _campaign_row("2026-01-02", campaign_id="1002", campaign_name="Second Campaign"),
    _campaign_row("2026-01-01"),
    _campaign_row("2026-01-01", campaign_id="1003", campaign_name="Tie-Break Campaign"),
]

AD_ROWS = [
    _ad_row("2026-01-01"),
    _ad_row("2026-01-02", ad_id="2002", ad_name="Second Ad"),
]


class _FakeTransport:
    """Records every request and replays canned ``(status, body)`` pairs in order."""

    def __init__(self, pages: list[tuple[int, bytes] | Exception]) -> None:
        self.requests: list[dict[str, Any]] = []
        self._pages = list(pages)

    def __call__(self, url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        self.requests.append({"url": url, "headers": dict(headers)})
        if not self._pages:
            raise AssertionError(f"unexpected insights request: {url}")
        page = self._pages.pop(0)
        if isinstance(page, Exception):
            raise page
        return page


def _connector(transport: _FakeTransport) -> FacebookAdsConnector:
    return FacebookAdsConnector(
        access_token=TOKEN, ad_account_id=ACCOUNT, transport=transport
    )


def _query(transport: _FakeTransport, index: int = 0) -> dict[str, list[str]]:
    return parse_qs(urlsplit(transport.requests[index]["url"]).query)


def _time_ranges(transport: _FakeTransport, index: int = 0) -> list[dict[str, str]]:
    return json.loads(_query(transport, index)["time_ranges"][0])


def _emitted(batches: list[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_facebook_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for variable in ("BALT_FACEBOOK_ACCESS_TOKEN", "BALT_FACEBOOK_AD_ACCOUNT_ID"):
        monkeypatch.delenv(variable, raising=False)


# --- configuration (1.2) ----------------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_FACEBOOK_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_FACEBOOK_AD_ACCOUNT_ID", "act_[ACCOUNT]")
    settings = FacebookAdsSettings()
    assert settings.access_token == "env-token"
    assert settings.ad_account_id == "act_[ACCOUNT]"


def test_settings_descriptions_name_environment_variables() -> None:
    for field_name, env_var in (
        ("access_token", "BALT_FACEBOOK_ACCESS_TOKEN"),
        ("ad_account_id", "BALT_FACEBOOK_AD_ACCOUNT_ID"),
    ):
        description = FacebookAdsSettings.model_fields[field_name].description
        assert description is not None
        assert env_var in description


def test_env_credentials_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_FACEBOOK_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_FACEBOOK_AD_ACCOUNT_ID", "env-account")
    transport = _FakeTransport(pages=[(200, _payload([]))])
    list(FacebookAdsConnector(transport=transport).extract("campaigns", WINDOW))
    request = transport.requests[0]
    assert request["headers"]["Authorization"] == "Bearer env-token"
    assert request["url"].startswith(
        "https://graph.facebook.com/v27.0/act_env-account/insights?"
    )


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_FACEBOOK_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_FACEBOOK_AD_ACCOUNT_ID", "env-account")
    transport = _FakeTransport(pages=[(200, _payload([]))])
    connector = FacebookAdsConnector(
        access_token="ctor-token", ad_account_id="ctor-account", transport=transport
    )
    list(connector.extract("campaigns", WINDOW))
    request = transport.requests[0]
    assert request["headers"]["Authorization"] == "Bearer ctor-token"
    assert request["url"].startswith(
        "https://graph.facebook.com/v27.0/act_ctor-account/insights?"
    )


def test_missing_access_token_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_FACEBOOK_ACCESS_TOKEN"):
        FacebookAdsConnector().extract("campaigns", WINDOW)


def test_missing_ad_account_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_FACEBOOK_AD_ACCOUNT_ID"):
        FacebookAdsConnector(access_token="only-a-token").extract("campaigns", WINDOW)


def test_ad_account_id_normalized_without_act_prefix(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_FACEBOOK_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_FACEBOOK_AD_ACCOUNT_ID", "act_999")
    transport = _FakeTransport(pages=[(200, _payload([]))])
    list(FacebookAdsConnector(transport=transport).extract("campaigns", WINDOW))
    assert transport.requests[0]["url"].startswith(
        "https://graph.facebook.com/v27.0/act_999/insights?"
    )


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match=r"unknown stream 'payments'.*ads.*campaigns"):
        FacebookAdsConnector(access_token=TOKEN, ad_account_id=ACCOUNT).extract(
            "payments", WINDOW
        )


# --- transport seam + request construction (2.1) ----------------------------


def test_request_carries_endpoint_auth_level_and_window_range() -> None:
    transport = _FakeTransport(pages=[(200, _payload([]))])
    list(_connector(transport).extract("campaigns", WINDOW))
    request = transport.requests[0]
    assert request["url"].startswith(f"https://graph.facebook.com/v27.0/act_{ACCOUNT}/insights?")
    assert request["headers"]["Authorization"] == f"Bearer {TOKEN}"
    query = _query(transport)
    assert query["level"] == ["campaign"]
    assert query["time_increment"] == ["1"]
    assert query["fields"] == [",".join(CAMPAIGN_FIELDS)]
    assert query["limit"] == ["100"]
    assert _time_ranges(transport) == [{"since": "2026-01-01", "until": "2026-01-03"}]


# --- window semantics + projection (2.2) ------------------------------------


def test_boundary_days_kept_per_half_open_window() -> None:
    rows = [
        _campaign_row("2026-01-03", campaign_id="0004"),  # end day: fetched, then dropped
        _campaign_row("2025-12-31", campaign_id="0001"),  # before `since`: dropped
        _campaign_row("2026-01-02", campaign_id="0003"),
        _campaign_row("2026-01-01", campaign_id="0002"),
    ]
    transport = _FakeTransport(pages=[(200, _payload(rows))])
    emitted = _emitted(list(_connector(transport).extract("campaigns", WINDOW)))
    assert [(row["date_start"], row["campaign_id"]) for row in emitted] == [
        (datetime(2026, 1, 1, tzinfo=UTC), "0002"),
        (datetime(2026, 1, 2, tzinfo=UTC), "0003"),
    ]
    # The request bounds are inclusive dates derived from the window.
    assert _time_ranges(transport) == [{"since": "2026-01-01", "until": "2026-01-03"}]


def test_multi_page_pagination_emits_every_row_once() -> None:
    next_url = f"https://graph.facebook.com/v27.0/act_{ACCOUNT}/insights?page=2"
    pages: list[tuple[int, bytes] | Exception] = [
        (
            200,
            _payload([_campaign_row("2026-01-01", campaign_id="0001")], next_url=next_url),
        ),
        (200, _payload([_campaign_row("2026-01-02", campaign_id="0002")])),
    ]
    transport = _FakeTransport(pages=pages)
    emitted = _emitted(list(_connector(transport).extract("campaigns", WINDOW)))
    assert [row["campaign_id"] for row in emitted] == ["0001", "0002"]
    assert len(transport.requests) == 2
    assert transport.requests[1]["url"] == next_url
    assert transport.requests[1]["headers"]["Authorization"] == f"Bearer {TOKEN}"


def test_sub_day_window_emits_no_partial_row() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, 10, tzinfo=UTC),
        end=datetime(2026, 1, 1, 12, tzinfo=UTC),
    )
    transport = _FakeTransport(pages=[(200, _payload([_campaign_row("2026-01-01")]))])
    batches = list(_connector(transport).extract("campaigns", window))
    assert batches == []
    # The inclusive query still asks for that day; the client-side filter drops it.
    assert _time_ranges(transport) == [{"since": "2026-01-01", "until": "2026-01-01"}]


def test_string_metrics_convert_to_declared_types() -> None:
    transport = _FakeTransport(pages=[(200, _payload([_campaign_row("2026-01-01")]))])
    emitted = _emitted(list(_connector(transport).extract("campaigns", WINDOW)))
    row = emitted[0]
    assert row["impressions"] == 120 and isinstance(row["impressions"], int)
    assert row["clicks"] == 7 and isinstance(row["clicks"], int)
    assert row["spend"] == 12.5 and isinstance(row["spend"], float)
    assert row["event_date"] == date(2026, 1, 1)


# --- stream bindings (2.3) --------------------------------------------------


def test_each_stream_selects_its_level_and_declared_fields() -> None:
    transport = _FakeTransport(pages=[(200, _payload(CAMPAIGN_ROWS)), (200, _payload(AD_ROWS))])
    connector = _connector(transport)

    campaign_batches = list(connector.extract("campaigns", WINDOW))
    campaign_query = _query(transport, 0)
    assert campaign_query["level"] == ["campaign"]
    assert campaign_query["fields"] == [",".join(CAMPAIGN_FIELDS)]
    assert campaign_batches[0].schema.equals(CAMPAIGNS_SPEC.schema, check_metadata=False)

    ad_batches = list(connector.extract("ads", WINDOW))
    ad_query = _query(transport, 1)
    assert ad_query["level"] == ["ad"]
    assert ad_query["fields"] == [",".join(AD_FIELDS)]
    assert ad_batches[0].schema.equals(ADS_SPEC.schema, check_metadata=False)


# --- failure translation (3.1) ----------------------------------------------


def _error_payload(error: dict[str, Any]) -> bytes:
    return json.dumps({"error": error}).encode()


def test_graph_oauth_error_raises_with_type_code_and_message() -> None:
    body = _error_payload(
        {
            "message": "Invalid OAuth access token.",
            "type": "OAuthException",
            "code": 190,
            "error_subcode": 463,
            "fbtrace_id": "AbCdEfGhIjK",
        }
    )
    transport = _FakeTransport(pages=[(400, body)])
    with pytest.raises(FacebookAdsApiError) as excinfo:
        list(_connector(transport).extract("campaigns", WINDOW))
    message = str(excinfo.value)
    assert "OAuthException" in message
    assert "190" in message
    assert "Invalid OAuth access token." in message


def test_graph_permission_error_raises_with_type_code_and_message() -> None:
    body = _error_payload(
        {"message": "Permission denied", "type": "OAuthException", "code": 200}
    )
    transport = _FakeTransport(pages=[(403, body)])
    with pytest.raises(FacebookAdsApiError) as excinfo:
        list(_connector(transport).extract("ads", WINDOW))
    message = str(excinfo.value)
    assert "OAuthException" in message
    assert "200" in message
    assert "Permission denied" in message


def test_http_failure_raises_with_status_endpoint_and_body_snippet() -> None:
    transport = _FakeTransport(pages=[(500, b"  Internal   Server Error  ")])
    with pytest.raises(RuntimeError) as excinfo:
        list(_connector(transport).extract("campaigns", WINDOW))
    message = str(excinfo.value)
    assert "HTTP 500" in message
    assert f"https://graph.facebook.com/v27.0/act_{ACCOUNT}/insights" in message
    assert "Internal Server Error" in message


def test_http_403_without_error_object_raises_permission_error() -> None:
    transport = _FakeTransport(pages=[(403, b"Forbidden")])
    with pytest.raises(PermissionError, match="HTTP 403"):
        list(_connector(transport).extract("campaigns", WINDOW))


def test_malformed_json_raises_value_error() -> None:
    transport = _FakeTransport(pages=[(200, b"<html>gateway error</html>")])
    with pytest.raises(ValueError, match="not valid JSON"):
        list(_connector(transport).extract("campaigns", WINDOW))


def test_response_without_data_list_raises_value_error() -> None:
    transport = _FakeTransport(pages=[(200, b'"just a string"')])
    with pytest.raises(ValueError, match="'data' list"):
        list(_connector(transport).extract("campaigns", WINDOW))


def test_connection_failure_raises_connection_error() -> None:
    transport = _FakeTransport(pages=[URLError("dns failure")])
    with pytest.raises(ConnectionError, match="could not be reached"):
        list(_connector(transport).extract("campaigns", WINDOW))


def test_failed_second_page_emits_no_batches() -> None:
    next_url = f"https://graph.facebook.com/v27.0/act_{ACCOUNT}/insights?page=2"
    pages: list[tuple[int, bytes] | Exception] = [
        (200, _payload([_campaign_row("2026-01-01")], next_url=next_url)),
        (500, b"Internal Server Error"),
    ]
    transport = _FakeTransport(pages=pages)
    batches: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError, match="HTTP 500"):
        batches.extend(_connector(transport).extract("campaigns", WINDOW))
    assert batches == []


def test_failed_second_page_graph_error_emits_no_batches() -> None:
    next_url = f"https://graph.facebook.com/v27.0/act_{ACCOUNT}/insights?page=2"
    pages: list[tuple[int, bytes] | Exception] = [
        (200, _payload([_campaign_row("2026-01-01")], next_url=next_url)),
        (
            400,
            _error_payload(
                {
                    "message": "Application request limit reached",
                    "type": "OAuthException",
                    "code": 4,
                }
            ),
        ),
    ]
    transport = _FakeTransport(pages=pages)
    batches: list[pa.RecordBatch] = []
    with pytest.raises(FacebookAdsApiError, match="Application request limit reached"):
        batches.extend(_connector(transport).extract("campaigns", WINDOW))
    assert batches == []


# --- contract acceptance (4.1-4.4) ------------------------------------------


def test_populated_window_passes_contract() -> None:
    transport = _FakeTransport(pages=[(200, _payload(CAMPAIGN_ROWS)), (200, _payload(AD_ROWS))])
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"campaigns": len(CAMPAIGN_ROWS), "ads": len(AD_ROWS)}


def test_empty_window_yields_valid_zero_row_stream() -> None:
    transport = _FakeTransport(pages=[(200, _payload([]))])
    reader = as_batch_reader(CAMPAIGNS_SPEC, _connector(transport).extract("campaigns", WINDOW))
    try:
        assert reader.schema.equals(CAMPAIGNS_SPEC.schema, check_metadata=False)
        assert list(reader) == []
    finally:
        reader.close()


def test_idempotent_rerun_emits_identical_batches() -> None:
    def run() -> list[pa.RecordBatch]:
        transport = _FakeTransport(pages=[(200, _payload(CAMPAIGN_ROWS))])
        return list(_connector(transport).extract("campaigns", WINDOW))

    first, second = run(), run()
    assert len(first) == len(second)
    for left, right in zip(first, second, strict=True):
        assert left.schema.equals(right.schema, check_metadata=False)
        assert left.to_pylist() == right.to_pylist()


def test_undeclared_field_in_response_leaves_stream_unchanged() -> None:
    row = _campaign_row(
        "2026-01-01",
        actions=[{"action_type": "link_click", "value": "3"}],
        cpc="1.785714286",
    )
    transport = _FakeTransport(pages=[(200, _payload([row]))])
    batches = list(_connector(transport).extract("campaigns", WINDOW))
    assert batches[0].schema.equals(CAMPAIGNS_SPEC.schema, check_metadata=False)
    assert "actions" not in batches[0].schema.names
    assert set(batches[0].to_pylist()[0]) == set(CAMPAIGNS_SPEC.schema.names)


def test_declared_field_missing_raises_with_zero_batches() -> None:  # (2.2 / 4.4)
    row = _campaign_row("2026-01-01")
    del row["spend"]
    transport = _FakeTransport(pages=[(200, _payload([row]))])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="spend"):
        batches.extend(_connector(transport).extract("campaigns", WINDOW))
    assert batches == []
