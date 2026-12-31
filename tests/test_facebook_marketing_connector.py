"""Unit tests for the Facebook Marketing connector: checklist cases + drift scenarios.

All HTTP is faked through the ``transport=`` seam: sanitized inline JSON
object-metadata pages and canned ``(status, body)`` pairs, no network, no real
credentials.
"""

import json
import re
from collections.abc import Mapping
from datetime import UTC, date, datetime
from typing import Any
from urllib.error import URLError
from urllib.parse import parse_qs, urlsplit

import pyarrow as pa
import pytest

from balt.connectors.facebook_marketing import (
    AD_SETS_SPEC,
    CREATIVES_SPEC,
    CUSTOM_AUDIENCES_SPEC,
    FacebookMarketingApiError,
    FacebookMarketingConnector,
    FacebookMarketingSettings,
)
from balt.contracts import ExtractWindow, as_batch_reader
from balt.testing import assert_connector_contract

TOKEN = "test-access-token"
ACCOUNT = "[PHONE]"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 3, tzinfo=UTC),
)

# Epoch anchors (UTC): 2025-12-31, 2026-01-01, +6h, 2026-01-02, 2026-01-03.
_EPOCH_BEFORE = 1767139200
_EPOCH_START = 1767225600
_EPOCH_START_6H = 1767247200
_EPOCH_DAY_TWO = 1767312000
_EPOCH_END = 1767398400

AUDIENCE_FIELDS = "id,name,description,subtype,audience_size,time_created"
AD_SET_FIELDS = "id,name,campaign_id,configured_status,created_time"
CREATIVE_FIELDS = "creative{id,name,status,title,body,object_type},id,created_time"


def _audience_row(**overrides: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "id": "6001",
        "name": "Newsletter Subscribers",
        "description": "Signed up at checkout",
        "subtype": "EMAIL",
        "audience_size": 1200,
        "time_created": _EPOCH_START,
    }
    record.update(overrides)
    return record


def _ad_set_row(**overrides: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "id": "7001",
        "name": "Prospecting Ad Set",
        "campaign_id": "5001",
        "configured_status": "ACTIVE",
        "created_time": "2026-01-01T00:00:00+00:00",
    }
    record.update(overrides)
    return record


def _creative_row(**overrides: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "id": "3001",
        "created_time": "2026-01-01T00:30:00+00:00",
        "creative": {
            "id": "9001",
            "name": "Hero Banner",
            "status": "ACTIVE",
            "title": "Buy now",
            "body": "Sale ends Sunday",
            "object_type": "share",
        },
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


AUDIENCE_ROWS = [
    _audience_row(),  # == window.start: kept (half-open)
    _audience_row(id="6002", name="Second Audience", time_created=_EPOCH_DAY_TWO),
]
AD_SET_ROWS = [
    _ad_set_row(),
    _ad_set_row(id="7002", name="Second Ad Set", created_time="2026-01-02T12:00:00+00:00"),
]
CREATIVE_ROWS = [
    _creative_row(),
    _creative_row(id="3002", created_time="2026-01-02T00:30:00+00:00"),
]

#: One spec-exact in-window row per edge, keyed by the URL's final path segment.
POPULATED_BY_EDGE: dict[str, list[dict[str, Any]]] = {
    "customaudiences": AUDIENCE_ROWS,
    "adsets": AD_SET_ROWS,
    "ads": CREATIVE_ROWS,
}


class _FakeTransport:
    """Records every request and replays canned ``(status, body)`` pairs in order."""

    def __init__(self, pages: list[tuple[int, bytes] | Exception]) -> None:
        self.requests: list[dict[str, Any]] = []
        self._pages = list(pages)

    def __call__(self, url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        self.requests.append({"url": url, "headers": dict(headers)})
        if not self._pages:
            raise AssertionError(f"unexpected request: {url}")
        page = self._pages.pop(0)
        if isinstance(page, Exception):
            raise page
        return page


class _RoutingTransport:
    """Answers each stream's request by edge path with one canned page per edge."""

    def __init__(self, rows_by_edge: dict[str, list[dict[str, Any]]] | None = None) -> None:
        self.requests: list[dict[str, Any]] = []
        self._rows_by_edge = rows_by_edge

    def __call__(self, url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        self.requests.append({"url": url, "headers": dict(headers)})
        edge = urlsplit(url).path.rsplit("/", 1)[-1]
        rows = self._rows_by_edge.get(edge, []) if self._rows_by_edge is not None else []
        return 200, _payload(rows)


Transport = _FakeTransport | _RoutingTransport


def _connector(transport: Transport | None = None) -> FacebookMarketingConnector:
    return FacebookMarketingConnector(
        access_token=TOKEN, ad_account_id=ACCOUNT, transport=transport
    )


def _query(transport: Transport, index: int = 0) -> dict[str, list[str]]:
    return parse_qs(urlsplit(transport.requests[index]["url"]).query)


def _path(transport: Transport, index: int = 0) -> str:
    return urlsplit(transport.requests[index]["url"]).path


def _emitted(batches: list[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_facebook_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for variable in (
        "BALT_FACEBOOK_MARKETING_ACCESS_TOKEN",
        "BALT_FACEBOOK_MARKETING_AD_ACCOUNT_ID",
        # The archived facebook_ads connector's variables must never leak in.
        "BALT_FACEBOOK_ACCESS_TOKEN",
        "BALT_FACEBOOK_AD_ACCOUNT_ID",
    ):
        monkeypatch.delenv(variable, raising=False)


# --- configuration (1.2) ----------------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_FACEBOOK_MARKETING_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_FACEBOOK_MARKETING_AD_ACCOUNT_ID", "act_[ACCOUNT]")
    settings = FacebookMarketingSettings()
    assert settings.access_token == "env-token"
    assert settings.ad_account_id == "act_[ACCOUNT]"


def test_settings_descriptions_name_environment_variables() -> None:
    for field_name, env_var in (
        ("access_token", "BALT_FACEBOOK_MARKETING_ACCESS_TOKEN"),
        ("ad_account_id", "BALT_FACEBOOK_MARKETING_AD_ACCOUNT_ID"),
    ):
        description = FacebookMarketingSettings.model_fields[field_name].description
        assert description is not None
        assert env_var in description


def test_env_credentials_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_FACEBOOK_MARKETING_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_FACEBOOK_MARKETING_AD_ACCOUNT_ID", "env-account")
    transport = _FakeTransport(pages=[(200, _payload([]))])
    list(FacebookMarketingConnector(transport=transport).extract("custom_audiences", WINDOW))
    request = transport.requests[0]
    assert request["headers"]["Authorization"] == "Bearer env-token"
    assert _path(transport) == "/v27.0/act_env-account/customaudiences"


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_FACEBOOK_MARKETING_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_FACEBOOK_MARKETING_AD_ACCOUNT_ID", "env-account")
    transport = _FakeTransport(pages=[(200, _payload([]))])
    connector = FacebookMarketingConnector(
        access_token="ctor-token", ad_account_id="ctor-account", transport=transport
    )
    list(connector.extract("custom_audiences", WINDOW))
    request = transport.requests[0]
    assert request["headers"]["Authorization"] == "Bearer ctor-token"
    assert _path(transport) == "/v27.0/act_ctor-account/customaudiences"


def test_missing_access_token_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_FACEBOOK_MARKETING_ACCESS_TOKEN"):
        FacebookMarketingConnector().extract("custom_audiences", WINDOW)


def test_missing_ad_account_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_FACEBOOK_MARKETING_AD_ACCOUNT_ID"):
        FacebookMarketingConnector(access_token="only-a-token").extract(
            "custom_audiences", WINDOW
        )


@pytest.mark.parametrize("env_account", ["act_999", "999"])
def test_account_id_normalized_to_the_same_act_path(
    monkeypatch: pytest.MonkeyPatch, env_account: str
) -> None:
    monkeypatch.setenv("BALT_FACEBOOK_MARKETING_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_FACEBOOK_MARKETING_AD_ACCOUNT_ID", env_account)
    transport = _FakeTransport(pages=[(200, _payload([]))])
    list(FacebookMarketingConnector(transport=transport).extract("custom_audiences", WINDOW))
    assert _path(transport) == "/v27.0/act_999/customaudiences"


def test_archived_facebook_env_vars_do_not_configure_this_connector(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BALT_FACEBOOK_ACCESS_TOKEN", "archived-token")
    monkeypatch.setenv("BALT_FACEBOOK_AD_ACCOUNT_ID", "archived-account")
    with pytest.raises(ValueError, match="BALT_FACEBOOK_MARKETING_ACCESS_TOKEN"):
        FacebookMarketingConnector().extract("custom_audiences", WINDOW)


def test_streams_declares_the_three_metadata_specs() -> None:
    assert _connector().streams() == (
        CUSTOM_AUDIENCES_SPEC,
        AD_SETS_SPEC,
        CREATIVES_SPEC,
    )


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError) as excinfo:
        _connector().extract("payments", WINDOW)
    message = str(excinfo.value)
    for name in ("custom_audiences", "ad_sets", "creatives"):
        assert name in message


# --- transport seam + request construction (2.1) ----------------------------


def test_each_stream_selects_its_edge_auth_and_declared_fields() -> None:
    expected = {
        "custom_audiences": ("/customaudiences", AUDIENCE_FIELDS),
        "ad_sets": ("/adsets", AD_SET_FIELDS),
        "creatives": ("/ads", CREATIVE_FIELDS),
    }
    transport = _FakeTransport(pages=[(200, _payload([]))] * 3)
    connector = _connector(transport)
    for index, stream in enumerate(("custom_audiences", "ad_sets", "creatives")):
        list(connector.extract(stream, WINDOW))
        path, fields = expected[stream]
        assert _path(transport, index) == f"/v27.0/act_{ACCOUNT}{path}"
        assert _query(transport, index)["fields"] == [fields]
        assert _query(transport, index)["limit"] == ["100"]
        assert transport.requests[index]["headers"]["Authorization"] == f"Bearer {TOKEN}"


def test_insights_endpoint_is_never_called() -> None:
    transport = _RoutingTransport(POPULATED_BY_EDGE)
    connector = _connector(transport)
    for spec in connector.streams():
        list(connector.extract(spec.name, WINDOW))
    assert len(transport.requests) == 3
    assert all("insights" not in request["url"] for request in transport.requests)


# --- window semantics + projection (2.2) ------------------------------------


def test_boundary_instants_kept_per_half_open_window_custom_audiences() -> None:
    rows = [
        _audience_row(id="0001", time_created=_EPOCH_BEFORE),  # before start: dropped
        _audience_row(id="0002", time_created=_EPOCH_START),  # == start: kept
        _audience_row(id="0003", time_created=_EPOCH_START_6H),  # inside: kept
        _audience_row(id="0004", time_created=_EPOCH_END),  # == end: dropped
    ]
    transport = _FakeTransport(pages=[(200, _payload(rows))])
    emitted = _emitted(list(_connector(transport).extract("custom_audiences", WINDOW)))
    assert [row["audience_id"] for row in emitted] == ["0002", "0003"]


def test_boundary_instants_kept_per_half_open_window_ad_sets() -> None:
    rows = [
        _ad_set_row(id="0001", created_time="2025-12-31T23:59:59+00:00"),  # dropped
        _ad_set_row(id="0002", created_time="2026-01-01T00:00:00+00:00"),  # kept
        _ad_set_row(id="0003", created_time="2026-01-01T10:00:00+0000"),  # kept
        _ad_set_row(id="0004", created_time="2026-01-03T00:00:00+00:00"),  # dropped
    ]
    transport = _FakeTransport(pages=[(200, _payload(rows))])
    emitted = _emitted(list(_connector(transport).extract("ad_sets", WINDOW)))
    assert [row["ad_set_id"] for row in emitted] == ["0002", "0003"]
    # Offset without a colon still converts to the declared tz-aware UTC type.
    assert emitted[1]["created_at"] == datetime(2026, 1, 1, 10, tzinfo=UTC)
    assert emitted[1]["event_date"] == date(2026, 1, 1)


def test_epoch_and_iso_creation_times_convert_to_utc() -> None:
    audience_transport = _FakeTransport(
        pages=[(200, _payload([_audience_row(time_created=_EPOCH_START_6H)]))]
    )
    audience = _emitted(list(_connector(audience_transport).extract("custom_audiences", WINDOW)))[
        0
    ]
    assert audience["created_at"] == datetime(2026, 1, 1, 6, tzinfo=UTC)
    assert audience["event_date"] == date(2026, 1, 1)

    ad_set_transport = _FakeTransport(
        pages=[(200, _payload([_ad_set_row(created_time="2026-01-02T12:00:00Z")]))]
    )
    ad_set = _emitted(list(_connector(ad_set_transport).extract("ad_sets", WINDOW)))[0]
    assert ad_set["created_at"] == datetime(2026, 1, 2, 12, tzinfo=UTC)
    assert ad_set["event_date"] == date(2026, 1, 2)


def test_creatives_keyed_on_the_owning_ad_created_time() -> None:
    transport = _FakeTransport(
        pages=[(200, _payload([_creative_row(created_time="2026-01-02T09:30:00+00:00")]))]
    )
    emitted = _emitted(list(_connector(transport).extract("creatives", WINDOW)))
    assert len(emitted) == 1
    row = emitted[0]
    assert row["created_at"] == datetime(2026, 1, 2, 9, 30, tzinfo=UTC)
    assert row["event_date"] == date(2026, 1, 2)
    assert row["ad_id"] == "3001"
    assert row["creative_id"] == "9001"

    # An ad created outside the window drops its creative row with it.
    outside = _FakeTransport(pages=[(200, _payload([_creative_row(created_time="2026-01-03T00:00:00Z")]))])
    assert list(_connector(outside).extract("creatives", WINDOW)) == []


def test_multi_page_pagination_emits_every_row_once() -> None:
    next_url = f"https://graph.facebook.com/v27.0/act_{ACCOUNT}/customaudiences?page=2"
    pages: list[tuple[int, bytes] | Exception] = [
        (200, _payload([_audience_row(id="6001", time_created=_EPOCH_DAY_TWO)], next_url=next_url)),
        (200, _payload([_audience_row(id="6002", time_created=_EPOCH_START_6H)])),
    ]
    transport = _FakeTransport(pages=pages)
    emitted = _emitted(list(_connector(transport).extract("custom_audiences", WINDOW)))
    assert [row["audience_id"] for row in emitted] == ["6002", "6001"]
    assert len(transport.requests) == 2
    assert transport.requests[1]["url"] == next_url
    assert transport.requests[1]["headers"]["Authorization"] == f"Bearer {TOKEN}"


def test_failed_second_page_emits_no_batches() -> None:
    next_url = f"https://graph.facebook.com/v27.0/act_{ACCOUNT}/customaudiences?page=2"
    pages: list[tuple[int, bytes] | Exception] = [
        (200, _payload([_audience_row()], next_url=next_url)),
        (500, b"Internal Server Error"),
    ]
    transport = _FakeTransport(pages=pages)
    batches: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError, match="HTTP 500"):
        batches.extend(_connector(transport).extract("custom_audiences", WINDOW))
    assert batches == []


def test_historical_window_is_independent_of_current_time() -> None:
    window = ExtractWindow(
        start=datetime(2025, 6, 1, tzinfo=UTC),
        end=datetime(2025, 6, 2, tzinfo=UTC),
    )
    rows = [
        _audience_row(id="6010", time_created=1748779200),  # 2025-06-01T12:00:00Z
        _audience_row(id="6011", time_created=_EPOCH_START),  # 2026-01-01: outside
    ]
    transport = _FakeTransport(pages=[(200, _payload(rows))])
    emitted = _emitted(list(_connector(transport).extract("custom_audiences", window)))
    assert [row["audience_id"] for row in emitted] == ["6010"]
    assert emitted[0]["event_date"] == date(2025, 6, 1)


# --- spec-driven parsing, ordering, batching (2.3) --------------------------


def test_string_encoded_fields_convert_per_the_schema() -> None:
    transport = _FakeTransport(
        pages=[(200, _payload([_audience_row(audience_size="1200")]))]
    )
    row = _emitted(list(_connector(transport).extract("custom_audiences", WINDOW)))[0]
    assert row["audience_size"] == 1200
    assert isinstance(row["audience_size"], int)


def test_deterministic_ordering_under_shuffled_pages() -> None:
    rows = [
        _audience_row(id="6003", time_created=_EPOCH_DAY_TWO),
        _audience_row(id="6002", time_created=_EPOCH_START_6H),
        _audience_row(id="6001", time_created=_EPOCH_START),
    ]
    next_url = f"https://graph.facebook.com/v27.0/act_{ACCOUNT}/customaudiences?page=2"
    first_pages: list[tuple[int, bytes] | Exception] = [
        (200, _payload([rows[0]], next_url=next_url)),
        (200, _payload([rows[1], rows[2]])),
    ]
    second_pages: list[tuple[int, bytes] | Exception] = [
        (200, _payload([rows[2], rows[1]], next_url=next_url)),
        (200, _payload([rows[0]])),
    ]
    first = _emitted(list(_connector(_FakeTransport(first_pages)).extract("custom_audiences", WINDOW)))
    second = _emitted(
        list(_connector(_FakeTransport(second_pages)).extract("custom_audiences", WINDOW))
    )
    assert [row["audience_id"] for row in first] == ["6001", "6002", "6003"]
    assert first == second


def test_batching_flushes_at_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.facebook_marketing.connector._BATCH_ROWS", 2)
    rows = [
        _audience_row(id=f"600{index}", time_created=_EPOCH_START + index * 60)
        for index in range(5)
    ]
    transport = _FakeTransport(pages=[(200, _payload(rows))])
    batches = list(_connector(transport).extract("custom_audiences", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(CUSTOM_AUDIENCES_SPEC.schema, check_metadata=False)


# --- failure translation (3.1) ----------------------------------------------


def _error_payload(error: dict[str, Any]) -> bytes:
    return json.dumps({"error": error}).encode()


def test_graph_oauth_error_raises_with_zero_batches() -> None:  # (3.1 / 4.4)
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
    batches: list[pa.RecordBatch] = []
    with pytest.raises(FacebookMarketingApiError) as excinfo:
        batches.extend(_connector(transport).extract("custom_audiences", WINDOW))
    message = str(excinfo.value)
    assert "OAuthException" in message
    assert "190" in message
    assert "Invalid OAuth access token." in message
    assert batches == []


def test_graph_permission_error_raises_with_type_code_and_message() -> None:
    body = _error_payload({"message": "Permission denied", "type": "OAuthException", "code": 200})
    transport = _FakeTransport(pages=[(403, body)])
    with pytest.raises(FacebookMarketingApiError) as excinfo:
        list(_connector(transport).extract("ad_sets", WINDOW))
    message = str(excinfo.value)
    assert "OAuthException" in message
    assert "200" in message
    assert "Permission denied" in message


def test_http_failure_raises_with_status_endpoint_and_body_snippet() -> None:
    transport = _FakeTransport(pages=[(500, b"  Internal   Server Error  ")])
    with pytest.raises(RuntimeError) as excinfo:
        list(_connector(transport).extract("custom_audiences", WINDOW))
    message = str(excinfo.value)
    assert "HTTP 500" in message
    assert f"https://graph.facebook.com/v27.0/act_{ACCOUNT}/customaudiences" in message
    assert "Internal Server Error" in message


def test_http_403_without_error_object_raises_permission_error() -> None:
    transport = _FakeTransport(pages=[(403, b"Forbidden")])
    with pytest.raises(PermissionError, match="HTTP 403"):
        list(_connector(transport).extract("creatives", WINDOW))


@pytest.mark.parametrize(
    ("body", "needle"),
    [
        (b"<html>gateway error</html>", "not valid JSON"),
        (b'"just a string"', "'data' list"),
        (b'{"data": "not-a-list"}', "'data' list"),
    ],
)
def test_malformed_payload_raises_with_zero_batches(body: bytes, needle: str) -> None:  # (3.1 / 4.4)
    transport = _FakeTransport(pages=[(200, body)])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=re.escape(needle)):
        batches.extend(_connector(transport).extract("custom_audiences", WINDOW))
    assert batches == []


def test_connection_failure_raises_connection_error() -> None:
    transport = _FakeTransport(pages=[URLError("dns failure")])
    with pytest.raises(ConnectionError, match="could not be reached"):
        list(_connector(transport).extract("custom_audiences", WINDOW))


def test_failed_second_page_graph_error_emits_no_batches() -> None:
    next_url = f"https://graph.facebook.com/v27.0/act_{ACCOUNT}/customaudiences?page=2"
    pages: list[tuple[int, bytes] | Exception] = [
        (200, _payload([_audience_row()], next_url=next_url)),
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
    with pytest.raises(FacebookMarketingApiError, match="Application request limit reached"):
        batches.extend(_connector(transport).extract("custom_audiences", WINDOW))
    assert batches == []


# --- contract acceptance (4.1-4.5) ------------------------------------------


def test_populated_window_passes_contract() -> None:  # 4.1
    counts = assert_connector_contract(_connector(_RoutingTransport(POPULATED_BY_EDGE)), WINDOW)
    assert counts == {"custom_audiences": 2, "ad_sets": 2, "creatives": 2}


def test_empty_window_yields_valid_zero_row_stream() -> None:  # 4.2
    counts = assert_connector_contract(_connector(_RoutingTransport()), WINDOW)
    assert counts == {"custom_audiences": 0, "ad_sets": 0, "creatives": 0}

    reader = as_batch_reader(
        CUSTOM_AUDIENCES_SPEC,
        _connector(_RoutingTransport()).extract("custom_audiences", WINDOW),
    )
    try:
        assert reader.schema.equals(CUSTOM_AUDIENCES_SPEC.schema, check_metadata=False)
        assert list(reader) == []
    finally:
        reader.close()


def test_objects_outside_window_only_yield_zero_batches() -> None:
    by_edge = {
        "customaudiences": [_audience_row(time_created=_EPOCH_END)],
        "adsets": [_ad_set_row(created_time="2026-01-03T00:00:00+00:00")],
        "ads": [_creative_row(created_time="2025-12-31T00:00:00+00:00")],
    }
    counts = assert_connector_contract(_connector(_RoutingTransport(by_edge)), WINDOW)
    assert counts == {"custom_audiences": 0, "ad_sets": 0, "creatives": 0}


def test_idempotent_rerun_emits_identical_batches() -> None:  # 4.3
    def run() -> dict[str, list[pa.RecordBatch]]:
        connector = _connector(_RoutingTransport(POPULATED_BY_EDGE))
        return {spec.name: list(connector.extract(spec.name, WINDOW)) for spec in connector.streams()}

    first, second = run(), run()
    assert first.keys() == second.keys()
    for stream, left in first.items():
        right = second[stream]
        assert len(left) == len(right)
        for left_batch, right_batch in zip(left, right, strict=True):
            assert left_batch.schema.equals(right_batch.schema, check_metadata=False)
            assert left_batch.to_pylist() == right_batch.to_pylist()


def test_undeclared_field_in_response_leaves_stream_unchanged() -> None:  # 4.5
    creative = _creative_row()
    creative["creative"]["object_url"] = "https://example.com/ad"
    by_edge = {
        "customaudiences": [_audience_row(time_updated=_EPOCH_END, tasks=["LOOKALIKE"])],
        "adsets": [_ad_set_row(updated_time="2026-01-05T10:00:00+00:00", bid_amount="1.5")],
        "ads": [creative],
    }
    connector = _connector(_RoutingTransport(by_edge))
    for spec in connector.streams():
        batches = list(connector.extract(spec.name, WINDOW))
        assert batches  # the in-window row still extracts
        assert batches[0].schema.equals(spec.schema, check_metadata=False)
        assert set(batches[0].to_pylist()[0]) == set(spec.schema.names)


def test_declared_field_missing_raises_with_zero_batches() -> None:  # 4.5
    row = _audience_row()
    del row["subtype"]
    transport = _FakeTransport(pages=[(200, _payload([row]))])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="subtype"):
        batches.extend(_connector(transport).extract("custom_audiences", WINDOW))
    assert batches == []


def test_nested_declared_field_missing_raises_with_zero_batches() -> None:  # 4.5
    creative = _creative_row()
    del creative["creative"]["title"]
    transport = _FakeTransport(pages=[(200, _payload([creative]))])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="title"):
        batches.extend(_connector(transport).extract("creatives", WINDOW))
    assert batches == []
