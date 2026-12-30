"""Unit tests for the Apple Ads connector: AGENTS.md's five mandated cases.

All HTTP goes through a fake transport against sanitized inline fixtures, so
the suite never touches the network. Beyond the five cases it covers window
semantics, 90-day chunking, the single-day request shape, the two-pass ad
group flow, pagination, projection drift, configuration precedence, and error
translation (design.md Decision 11).
"""

import json
from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, date, datetime, timedelta
from typing import Any
from urllib.error import URLError

import pyarrow as pa
import pytest

from balt.connectors.apple_ads import (
    AD_GROUPS_SPEC,
    CAMPAIGNS_SPEC,
    AppleAdsApiError,
    AppleAdsConnector,
    AppleAdsSettings,
)
from balt.contracts import ExtractWindow, StreamSpec, as_batch_reader
from balt.testing import assert_connector_contract

TOKEN = "test-access-token"
ACCOUNT = "1234567890"
QUERY_BASE = "https://api.ads.apple.com/v1/reports/apps"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 3, tzinfo=UTC),
    partition_column="event_date",
)
#: Requested days for WINDOW: 2026-01-03 is the inclusive query end that the
#: half-open filter must drop.
DAYS = ["2026-01-01", "2026-01-02", "2026-01-03"]

Handler = Callable[[str, dict[str, Any]], tuple[int, str]]


@pytest.fixture(autouse=True)
def _no_apple_ads_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for variable in (
        "BALT_APPLE_ADS_ACCESS_TOKEN",
        "BALT_APPLE_ADS_AD_ACCOUNT_ID",
        "BALT_APPLE_ADS_TIME_ZONE",
    ):
        monkeypatch.delenv(variable, raising=False)


# --- sanitized fixtures ------------------------------------------------------


def _campaign_metadata(cid: str = "c-1", name: str = "Campaign One") -> dict[str, str]:
    return {"campaignId": cid, "campaignName": name}


def _adgroup_metadata(
    cid: str = "c-1", gid: str = "g-1", name: str = "Group One"
) -> dict[str, str]:
    return {
        "campaignId": cid,
        "campaignName": "Campaign One",
        "adGroupId": gid,
        "adGroupName": name,
    }


def _metrics(
    impressions: int = 10, taps: int = 2, spend: str = "1.50", currency: str = "USD"
) -> dict[str, Any]:
    return {"impressions": impressions, "taps": taps, "localSpend": {"amount": spend, "currency": currency}}


def _entry(day: str, impressions: int = 10, taps: int = 2, spend: str = "1.50") -> dict[str, Any]:
    return {"date": day, "impressions": impressions, "taps": taps, "localSpend": {"amount": spend, "currency": "USD"}}


def _daily_row(metadata: dict[str, Any], entries: list[dict[str, Any]]) -> dict[str, Any]:
    """A DAILY-granularity report row: identifiers plus one granular entry per day."""
    return {"metadata": metadata, "granularMetrics": entries}


def _single_day_row(metadata: dict[str, Any], metrics: dict[str, Any] | None = None) -> dict[str, Any]:
    """A no-granularity single-day report row: the aggregate is the day's row."""
    return {"metadata": metadata, "totalMetrics": metrics if metrics is not None else _metrics()}


def _envelope(rows: list[dict[str, Any]], *, total: int | None = None, offset: int = 0) -> str:
    return json.dumps(
        {
            "result": {"rows": rows, "summary": {"grandTotal": {}}},
            "pagination": {
                "offset": offset,
                "pageSize": 5000,
                "totalResults": len(rows) if total is None else total,
            },
        }
    )


def _entity(url: str) -> str:
    return url.split("/apps/")[1].split("/")[0]


CAMPAIGN_ROWS = [
    _daily_row(_campaign_metadata("c-1", "Campaign One"), [_entry(day) for day in DAYS]),
    _daily_row(
        _campaign_metadata("c-2", "Campaign Two"),
        [_entry(day, impressions=5, taps=1, spend="0.50") for day in DAYS],
    ),
]

AD_GROUP_ROWS = [
    _daily_row(_adgroup_metadata("c-1", "g-1", "Group One"), [_entry(day) for day in DAYS]),
]


def _handler(url: str, request: dict[str, Any]) -> tuple[int, str]:
    """Default fixture handler: campaigns enumerate/extract alike, ad groups per filter."""
    if _entity(url) == "campaigns":
        return 200, _envelope(CAMPAIGN_ROWS)
    campaign_id = request["filters"][0]["value"][0]
    rows = [
        row for row in AD_GROUP_ROWS if row["metadata"]["campaignId"] == campaign_id
    ]
    return 200, _envelope(rows)


class _FakeTransport:
    """Records every request and delegates to a canned ``(status, body)`` handler."""

    def __init__(self, handler: Handler) -> None:
        self._handler = handler
        self.calls: list[dict[str, Any]] = []

    def __call__(self, url: str, headers: Mapping[str, str], body: bytes) -> tuple[int, str]:
        request = json.loads(body)
        self.calls.append({"url": url, "headers": dict(headers), "body": request})
        return self._handler(url, request)


def _connector(handler: Handler = _handler) -> tuple[AppleAdsConnector, _FakeTransport]:
    transport = _FakeTransport(handler)
    connector = AppleAdsConnector(
        access_token=TOKEN, ad_account_id=ACCOUNT, transport=transport
    )
    return connector, transport


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


# --- configuration and streams (task 1.2) ------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_APPLE_ADS_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_APPLE_ADS_AD_ACCOUNT_ID", "env-account")
    monkeypatch.setenv("BALT_APPLE_ADS_TIME_ZONE", "ORTZ")
    settings = AppleAdsSettings()
    assert (settings.access_token, settings.ad_account_id, settings.time_zone) == (
        "env-token",
        "env-account",
        "ORTZ",
    )
    for field_name, env_var in (
        ("access_token", "BALT_APPLE_ADS_ACCESS_TOKEN"),
        ("ad_account_id", "BALT_APPLE_ADS_AD_ACCOUNT_ID"),
        ("time_zone", "BALT_APPLE_ADS_TIME_ZONE"),
    ):
        description = AppleAdsSettings.model_fields[field_name].description
        assert description is not None
        assert env_var in description


def test_env_time_zone_defaults_to_utc(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_APPLE_ADS_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_APPLE_ADS_AD_ACCOUNT_ID", "env-account")
    transport = _FakeTransport(lambda url, request: (200, _envelope([])))
    connector = AppleAdsConnector(transport=transport)
    list(connector.extract("campaigns", WINDOW))
    assert transport.calls[0]["body"]["timeRange"]["timeZone"] == "UTC"


def test_env_credentials_used_when_constructor_omits_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BALT_APPLE_ADS_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_APPLE_ADS_AD_ACCOUNT_ID", "env-account")
    transport = _FakeTransport(lambda url, request: (200, _envelope([])))
    connector = AppleAdsConnector(transport=transport)
    list(connector.extract("campaigns", WINDOW))
    headers = transport.calls[0]["headers"]
    assert headers["Authorization"] == "Bearer env-token"
    assert headers["X-AP-Context"] == "adAccountId=env-account"


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_APPLE_ADS_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_APPLE_ADS_AD_ACCOUNT_ID", "env-account")
    monkeypatch.setenv("BALT_APPLE_ADS_TIME_ZONE", "ORTZ")
    transport = _FakeTransport(lambda url, request: (200, _envelope([])))
    connector = AppleAdsConnector(
        access_token=TOKEN, ad_account_id=ACCOUNT, time_zone="UTC", transport=transport
    )
    list(connector.extract("campaigns", WINDOW))
    call = transport.calls[0]
    assert call["headers"]["Authorization"] == f"Bearer {TOKEN}"
    assert call["headers"]["X-AP-Context"] == f"adAccountId={ACCOUNT}"
    assert call["body"]["timeRange"]["timeZone"] == "UTC"


def test_missing_config_names_environment_variables() -> None:
    transport = _FakeTransport(lambda url, request: (200, _envelope([])))
    connector = AppleAdsConnector(transport=transport)
    with pytest.raises(ValueError) as excinfo:
        connector.extract("campaigns", WINDOW)
    message = str(excinfo.value)
    assert "BALT_APPLE_ADS_ACCESS_TOKEN" in message
    assert "BALT_APPLE_ADS_AD_ACCOUNT_ID" in message
    assert transport.calls == []  # failed before any request


def test_missing_single_config_names_only_that_variable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BALT_APPLE_ADS_ACCESS_TOKEN", "env-token")
    transport = _FakeTransport(lambda url, request: (200, _envelope([])))
    connector = AppleAdsConnector(transport=transport)
    with pytest.raises(ValueError, match="BALT_APPLE_ADS_AD_ACCOUNT_ID"):
        connector.extract("campaigns", WINDOW)
    assert transport.calls == []


def test_invalid_time_zone_names_environment_variable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BALT_APPLE_ADS_TIME_ZONE", "CET")
    transport = _FakeTransport(lambda url, request: (200, _envelope([])))
    connector = AppleAdsConnector(access_token=TOKEN, ad_account_id=ACCOUNT, transport=transport)
    with pytest.raises(ValueError, match="BALT_APPLE_ADS_TIME_ZONE"):
        connector.extract("campaigns", WINDOW)
    assert transport.calls == []


def test_streams_declares_both_specs() -> None:
    connector, _ = _connector()
    assert connector.streams() == (CAMPAIGNS_SPEC, AD_GROUPS_SPEC)


def test_unknown_stream_lists_declared_names() -> None:
    connector, _ = _connector()
    with pytest.raises(KeyError) as excinfo:
        connector.extract("payments", WINDOW)
    message = str(excinfo.value)
    assert "'campaigns'" in message
    assert "'ad_groups'" in message


# --- package scaffolding (task 1.1) ------------------------------------------


def test_stream_spec_rejects_missing_partition_column() -> None:
    with pytest.raises(ValueError, match="not in schema"):
        StreamSpec(
            name="naive",
            schema=pa.schema([pa.field("payload", pa.string())]),
            partition_by=("event_date",),
        )


# --- request construction and chunking (task 2.1) ----------------------------


def test_request_carries_url_headers_and_window_derived_time_range() -> None:
    connector, transport = _connector(lambda url, request: (200, _envelope(CAMPAIGN_ROWS)))
    list(connector.extract("campaigns", WINDOW))
    call = transport.calls[0]
    assert call["url"] == f"{QUERY_BASE}/campaigns/query"
    assert call["headers"]["Authorization"] == f"Bearer {TOKEN}"
    assert call["headers"]["X-AP-Context"] == f"adAccountId={ACCOUNT}"
    body = call["body"]
    assert body["timeRange"] == {
        "start": "2026-01-01",
        "end": "2026-01-03",
        "timeZone": "UTC",
    }
    assert body["granularity"] == "DAILY"
    assert body["fields"] == ["impressions", "taps", "localSpend"]
    assert body["pagination"] == {"offset": 0, "pageSize": 5000}
    assert body["sorting"] == [{"field": "campaignId", "sortOrder": "ASCENDING"}]


def test_time_zone_env_reaches_the_report_time_range(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_APPLE_ADS_TIME_ZONE", "ORTZ")
    transport = _FakeTransport(lambda url, request: (200, _envelope([])))
    connector = AppleAdsConnector(access_token=TOKEN, ad_account_id=ACCOUNT, transport=transport)
    list(connector.extract("campaigns", WINDOW))
    assert transport.calls[0]["body"]["timeRange"]["timeZone"] == "ORTZ"


def _daily_range_handler(url: str, request: dict[str, Any]) -> tuple[int, str]:
    """One campaign row with a granular entry for every requested day."""
    del url
    time_range = request["timeRange"]
    start = date.fromisoformat(time_range["start"])
    end = date.fromisoformat(time_range["end"])
    entries = []
    day = start
    while day <= end:
        entries.append(_entry(day.isoformat()))
        day += timedelta(days=1)
    return 200, _envelope([_daily_row(_campaign_metadata(), entries)])


def test_window_over_90_days_splits_into_consecutive_chunks() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC), end=datetime(2026, 5, 1, tzinfo=UTC)
    )
    connector, transport = _connector(_daily_range_handler)
    rows = _rows_of(connector.extract("campaigns", window))
    spans = [
        (
            date.fromisoformat(call["body"]["timeRange"]["start"]),
            date.fromisoformat(call["body"]["timeRange"]["end"]),
        )
        for call in transport.calls
    ]
    assert spans == [
        (date(2026, 1, 1), date(2026, 3, 31)),  # 90 days inclusive, the documented cap
        (date(2026, 4, 1), date(2026, 5, 1)),
    ]
    assert all((end - start).days + 1 <= 90 for start, end in spans)
    # Every in-window day emitted exactly once: 2026-01-01 .. 2026-04-30.
    emitted_days = [row["event_date"] for row in rows]
    assert len(emitted_days) == 120
    assert len(set(emitted_days)) == 120
    assert emitted_days[0] == date(2026, 1, 1)
    assert emitted_days[-1] == date(2026, 4, 30)


def test_single_day_chunk_omits_granularity_and_reads_total_metrics() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC), end=datetime(2026, 1, 1, 1, tzinfo=UTC)
    )
    connector, transport = _connector(
        lambda url, request: (200, _envelope([_single_day_row(_campaign_metadata())]))
    )
    rows = _rows_of(connector.extract("campaigns", window))
    body = transport.calls[0]["body"]
    assert "granularity" not in body
    assert body["timeRange"] == {
        "start": "2026-01-01",
        "end": "2026-01-01",
        "timeZone": "UTC",
    }
    assert len(rows) == 1
    assert rows[0]["event_date"] == date(2026, 1, 1)
    assert rows[0]["impressions"] == 10


# --- two-pass ad group flow (task 2.2) ---------------------------------------


def test_ad_groups_enumerates_campaigns_before_querying() -> None:
    connector, transport = _connector()
    _rows_of(connector.extract("ad_groups", WINDOW))
    urls = [_entity(call["url"]) for call in transport.calls]
    assert urls == ["campaigns", "adgroups", "adgroups"]
    first = transport.calls[0]["body"]
    assert first["options"] == {"includeRows": ["EMPTY_METRICS"]}
    assert "filters" not in first
    assert first["timeRange"] == transport.calls[1]["body"]["timeRange"]
    for call in transport.calls[1:]:
        campaign_filter = call["body"]["filters"]
        assert len(campaign_filter) == 1
        assert campaign_filter[0]["field"] == "campaignId"
        assert campaign_filter[0]["operator"] == "EQUALS"


def test_filter_is_carried_on_every_adgroups_request() -> None:
    connector, transport = _connector()
    _rows_of(connector.extract("ad_groups", WINDOW))
    filtered = [call for call in transport.calls if _entity(call["url"]) == "adgroups"]
    assert [call["body"]["filters"][0]["value"][0] for call in filtered] == ["c-1", "c-2"]
    assert all(call["body"]["filters"][0]["operator"] == "EQUALS" for call in filtered)


def test_inactive_campaign_ad_groups_are_still_extracted() -> None:
    inactive_row = {"metadata": _campaign_metadata("c-2", "Inactive")}  # no metrics at all
    ad_groups = {
        "c-1": [_daily_row(_adgroup_metadata("c-1", "g-1"), [_entry(day) for day in DAYS])],
        "c-2": [_daily_row(_adgroup_metadata("c-2", "g-2", "Group Two"), [_entry(day) for day in DAYS])],
    }

    def handler(url: str, request: dict[str, Any]) -> tuple[int, str]:
        if _entity(url) == "campaigns":
            # EMPTY_METRICS enumeration returns the inactive campaign too.
            return 200, _envelope([CAMPAIGN_ROWS[0], inactive_row])
        campaign_id = request["filters"][0]["value"][0]
        return 200, _envelope(ad_groups.get(campaign_id, []))

    connector, _ = _connector(handler)
    rows = _rows_of(connector.extract("ad_groups", WINDOW))
    assert {row["ad_group_id"] for row in rows} == {"g-1", "g-2"}
    assert all(row["campaign_id"] in {"c-1", "c-2"} for row in rows)


@pytest.mark.parametrize("failing_pass", ["enumeration", "adgroups"])
def test_failure_in_either_pass_raises_with_zero_batches(failing_pass: str) -> None:
    state = {"campaign_calls": 0}

    def handler(url: str, request: dict[str, Any]) -> tuple[int, str]:
        if _entity(url) == "campaigns":
            state["campaign_calls"] += 1
            if failing_pass == "enumeration":
                return 500, "Internal Server Error"
            return 200, _envelope(CAMPAIGN_ROWS)
        if failing_pass == "adgroups":
            return 401, json.dumps(
                {"error": {"code": "UNAUTHORIZED", "message": "Invalid access token provided."}}
            )
        return 200, _envelope([])

    connector, _ = _connector(handler)
    expected = RuntimeError if failing_pass == "enumeration" else AppleAdsApiError
    batches: list[pa.RecordBatch] = []
    with pytest.raises(expected):
        for batch in connector.extract("ad_groups", WINDOW):
            batches.append(batch)
    assert batches == []
    assert state["campaign_calls"] >= 1


# --- window semantics and projection (task 2.3) ------------------------------


def test_boundary_day_returned_by_inclusive_query_is_dropped() -> None:
    connector, _ = _connector()
    rows = _rows_of(connector.extract("campaigns", WINDOW))
    assert {row["event_date"] for row in rows} == {date(2026, 1, 1), date(2026, 1, 2)}
    assert len(rows) == 4  # two campaigns x two in-window days, 01-03 dropped


def test_sub_day_window_emits_no_partial_row() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, 12, tzinfo=UTC), end=datetime(2026, 1, 1, 18, tzinfo=UTC)
    )
    connector, transport = _connector(
        lambda url, request: (200, _envelope([_single_day_row(_campaign_metadata())]))
    )
    rows = _rows_of(connector.extract("campaigns", window))
    assert rows == []
    assert "granularity" not in transport.calls[0]["body"]  # still a single-day request


def test_pagination_follows_report_total() -> None:
    page_one = _daily_row(_campaign_metadata("c-1"), [_entry(day) for day in DAYS])
    page_two = _daily_row(_campaign_metadata("c-2"), [_entry(day) for day in DAYS])

    def handler(url: str, request: dict[str, Any]) -> tuple[int, str]:
        offset = request["pagination"]["offset"]
        page = [page_one, page_two][offset : offset + 1]
        return 200, _envelope(page, total=2, offset=offset)

    connector, transport = _connector(handler)
    rows = _rows_of(connector.extract("campaigns", WINDOW))
    offsets = [
        call["body"]["pagination"]["offset"]
        for call in transport.calls
        if _entity(call["url"]) == "campaigns"
    ]
    assert offsets == [0, 1]
    assert len(rows) == 4  # both report rows, both in-window days, each once


def test_order_is_deterministic_under_shuffled_pages() -> None:
    page_one = _daily_row(_campaign_metadata("c-1"), [_entry(day) for day in DAYS[:2]])
    page_two = _daily_row(_campaign_metadata("c-2"), [_entry(day) for day in DAYS[:2]])
    state = {"reversed": False}

    def handler(url: str, request: dict[str, Any]) -> tuple[int, str]:
        offset = request["pagination"]["offset"]
        ordered = [page_two, page_one] if state["reversed"] else [page_one, page_two]
        page = ordered[offset : offset + 1]
        return 200, _envelope(page, total=2, offset=offset)

    connector, _ = _connector(handler)
    first = _rows_of(connector.extract("campaigns", WINDOW))
    state["reversed"] = True
    second = _rows_of(connector.extract("campaigns", WINDOW))
    assert first == second
    assert [(row["event_date"], row["campaign_id"]) for row in first] == [
        (date(2026, 1, 1), "c-1"),
        (date(2026, 1, 1), "c-2"),
        (date(2026, 1, 2), "c-1"),
        (date(2026, 1, 2), "c-2"),
    ]


def test_string_encoded_spend_converts_to_declared_types() -> None:
    row = _daily_row(
        _campaign_metadata(),
        [{"date": "2026-01-01", "impressions": "7", "taps": "3", "localSpend": {"amount": "12.34", "currency": "EUR"}}],
    )
    connector, _ = _connector(lambda url, request: (200, _envelope([row])))
    emitted = _rows_of(connector.extract("campaigns", WINDOW))
    assert len(emitted) == 1
    assert emitted[0]["local_spend"] == 12.34
    assert isinstance(emitted[0]["local_spend"], float)
    assert emitted[0]["currency"] == "EUR"
    assert emitted[0]["impressions"] == 7
    assert emitted[0]["taps"] == 3


def test_batching_at_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.apple_ads.connector._BATCH_ROWS", 2)
    rows = [
        _daily_row(_campaign_metadata(f"c-{index}", f"Campaign {index}"), [_entry("2026-01-01")])
        for index in range(1, 6)
    ]
    connector, _ = _connector(lambda url, request: (200, _envelope(rows)))
    batches = list(connector.extract("campaigns", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    assert all(batch.schema.equals(CAMPAIGNS_SPEC.schema, check_metadata=False) for batch in batches)


# --- error translation (task 3.1) --------------------------------------------


def test_error_envelope_raises_with_status_endpoint_and_message() -> None:
    def handler(url: str, request: dict[str, Any]) -> tuple[int, str]:
        del url, request
        return 401, json.dumps(
            {"error": {"code": "UNAUTHORIZED", "message": "Invalid access token provided."}}
        )

    connector, _ = _connector(handler)
    with pytest.raises(AppleAdsApiError) as excinfo:
        list(connector.extract("campaigns", WINDOW))
    message = str(excinfo.value)
    assert "HTTP 401" in message
    assert "invalid access token" in message
    assert "UNAUTHORIZED" in message
    assert "Invalid access token provided." in message
    assert f"{QUERY_BASE}/campaigns/query" in message


def test_rate_limited_response_raises_with_status_and_message() -> None:
    def handler(url: str, request: dict[str, Any]) -> tuple[int, str]:
        del url, request
        return 429, json.dumps(
            {"error": {"code": "RATE_LIMITED", "message": "Too many requests. Try again later."}}
        )

    connector, _ = _connector(handler)
    with pytest.raises(AppleAdsApiError) as excinfo:
        list(connector.extract("campaigns", WINDOW))
    message = str(excinfo.value)
    assert "HTTP 429" in message
    assert "rate limited" in message
    assert "Too many requests. Try again later." in message


def test_invalid_input_response_raises_with_status_and_message() -> None:
    def handler(url: str, request: dict[str, Any]) -> tuple[int, str]:
        del url, request
        return 400, json.dumps(
            {"error": {"code": "INVALID_ARGUMENT", "message": "timeRange.start is invalid."}}
        )

    connector, _ = _connector(handler)
    with pytest.raises(AppleAdsApiError) as excinfo:
        list(connector.extract("campaigns", WINDOW))
    message = str(excinfo.value)
    assert "HTTP 400" in message
    assert "invalid input" in message
    assert "timeRange.start is invalid." in message


def test_http_401_without_envelope_raises_permission_error() -> None:
    connector, _ = _connector(lambda url, request: (401, "Unauthorized"))
    with pytest.raises(PermissionError, match="HTTP 401"):
        list(connector.extract("campaigns", WINDOW))


def test_malformed_json_raises_value_error() -> None:
    connector, _ = _connector(lambda url, request: (200, "<html>gateway error</html>"))
    with pytest.raises(ValueError, match="not valid JSON"):
        list(connector.extract("campaigns", WINDOW))


def test_response_without_result_envelope_raises_value_error() -> None:
    connector, _ = _connector(lambda url, request: (200, json.dumps({"pagination": {}})))
    with pytest.raises(ValueError, match="'result' envelope"):
        list(connector.extract("campaigns", WINDOW))


def test_connection_failure_raises_connection_error() -> None:
    def handler(url: str, request: dict[str, Any]) -> tuple[int, str]:
        del url, request
        raise URLError("dns failure")

    connector, _ = _connector(handler)
    with pytest.raises(ConnectionError, match="could not be reached"):
        list(connector.extract("campaigns", WINDOW))


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") -----


def test_1_populated_window_matches_spec() -> None:
    """Case 1 — populated window matching spec.schema."""
    connector, _ = _connector()
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"campaigns": 4, "ad_groups": 2}


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    connector, _ = _connector(lambda url, request: (200, _envelope([])))
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"campaigns": 0, "ad_groups": 0}


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""

    def run() -> list[dict[str, dict[str, Any]]]:
        connector, _ = _connector()
        return [batch.to_pylist() for batch in connector.extract("campaigns", WINDOW)]

    first, second = run(), run()
    assert first == second
    assert len(first[0]) == 4


def test_4_mid_extract_chunk_failure_raises_with_zero_batches() -> None:
    """Case 4 — a failed chunk raises and emits zero batches."""
    state = {"calls": 0}

    def handler(url: str, request: dict[str, Any]) -> tuple[int, str]:
        state["calls"] += 1
        if state["calls"] > 1:
            return 500, "Internal Server Error"
        return _daily_range_handler(url, request)

    window = ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC), end=datetime(2026, 5, 1, tzinfo=UTC)
    )
    connector, _ = _connector(handler)
    batches: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError, match="HTTP 500"):
        for batch in connector.extract("campaigns", window):
            batches.append(batch)
    assert batches == []


def test_4_malformed_payload_raises_with_zero_batches() -> None:
    """Case 4 — a malformed payload raises and emits zero batches."""
    connector, _ = _connector(lambda url, request: (200, "<html>gateway error</html>"))
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="not valid JSON"):
        for batch in connector.extract("campaigns", WINDOW):
            batches.append(batch)
    assert batches == []


def test_5_undeclared_field_added_leaves_stream_unchanged() -> None:
    """Case 5 — a source field added after declaration is dropped, never emitted."""
    row = _daily_row(_campaign_metadata(), [_entry(day) for day in DAYS])
    row["metadata"] = {**row["metadata"], "orgId": "org-99"}
    row["granularMetrics"] = [
        {**entry, "ttr": 0.031, "cpt": "1.25"} for entry in row["granularMetrics"]
    ]
    connector, _ = _connector(lambda url, request: (200, _envelope([row])))
    batches = list(connector.extract("campaigns", WINDOW))
    assert batches
    for batch in batches:
        assert batch.schema.equals(CAMPAIGNS_SPEC.schema, check_metadata=False)
    emitted = [key for batch in batches for key in batch.to_pylist()[0]]
    assert set(emitted) == set(CAMPAIGNS_SPEC.schema.names)


@pytest.mark.parametrize(
    ("drop", "needle"),
    [("taps", "'taps'"), ("campaignName", "'campaign_name'")],
)
def test_5_declared_field_missing_raises_with_zero_batches(drop: str, needle: str) -> None:
    """Case 5 — a declared column missing from the source raises, never NULL-fills."""
    row = _daily_row(_campaign_metadata(), [_entry(day) for day in DAYS])
    if drop == "campaignName":
        row["metadata"] = {key: value for key, value in row["metadata"].items() if key != drop}
    else:
        row["granularMetrics"] = [
            {key: value for key, value in entry.items() if key != drop}
            for entry in row["granularMetrics"]
        ]
    connector, _ = _connector(lambda url, request: (200, _envelope([row])))
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in connector.extract("campaigns", WINDOW):
            batches.append(batch)
    assert batches == []
    message = str(excinfo.value)
    assert needle in message
    assert "'campaigns'" in message


def test_zero_row_reader_schema_matches_spec() -> None:
    """A zero-row extract is a valid reader whose schema is exactly spec.schema."""
    connector, _ = _connector(lambda url, request: (200, _envelope([])))
    reader = as_batch_reader(CAMPAIGNS_SPEC, connector.extract("campaigns", WINDOW))
    try:
        assert reader.schema.equals(CAMPAIGNS_SPEC.schema, check_metadata=False)
        assert list(reader) == []
    finally:
        reader.close()
