"""Unit tests for the AppsFlyer connector: checklist cases + gate scenarios.

All HTTP is faked through the ``transport=`` seam: sanitized inline CSV
report fixtures and canned ``(status, body)`` pairs, no network, no real
credentials.
"""

import csv
import io
from collections.abc import Mapping
from datetime import UTC, date, datetime
from typing import Any
from urllib.error import URLError
from urllib.parse import parse_qs, urlsplit

import pyarrow as pa
import pytest

from balt.connectors.appsflyer import (
    AGGREGATES_SPEC,
    INSTALLS_SPEC,
    AppsflyerConnector,
    AppsflyerSettings,
)
from balt.contracts import ExtractWindow, StreamSpec, as_batch_reader
from balt.testing import assert_connector_contract

APP_ID = "com.example.app"
TOKEN = "test-api-token"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 3, tzinfo=UTC),
)

AGGREGATE_HEADER = [
    "Date",
    "Media Source (pid)",
    "Campaign",
    "Clicks",
    "Installs",
    "Sessions",
    "Loyal Users",
    "Total revenue",
]

INSTALLS_HEADER = [
    "Install Time",
    "Attributed Touch Type",
    "Attributed Touch Time",
    "Media Source",
    "Campaign",
    "Adset",
    "Ad",
    "Country Code",
    "Region",
    "Platform",
    "Device Type",
    "OS Version",
    "App Version",
    "AppsFlyer ID",
    "Advertising ID",
    "IDFA",
    "Customer User ID",
    "Is Retargeting",
    "Is Primary Attribution",
]

#: Representative default raw-data fields the stream does not declare —
#: contributor columns, identifiers, cost, and geo detail (the ~70 defaults
#: the design drops at parse time).
EXTRA_INSTALL_FIELDS = [
    "Contributor Source",
    "Contributor Source ID",
    "Contributor Media Source",
    "Contributor Campaign",
    "Contributor Campaign ID",
    "Contributor Adset",
    "Contributor Adset ID",
    "Contributor Ad",
    "Contributor Ad ID",
    "Contributor Touch Type",
    "Contributor Touch Time",
    "Contributor Click URL",
    "Original Network",
    "Original Network Type",
    "Original Campaign",
    "Original Campaign ID",
    "Original Adset",
    "Original Ad",
    "Original Sub-publisher",
    "Cost Model",
    "Cost Value",
    "Cost Currency",
    "Impressions",
    "Clicks",
    "Sessions",
    "Uninstalls",
    "Reinstalls",
    "Fraud Type",
    "Fraud Status",
    "City",
    "Postal Code",
    "IP",
    "HTTP Referrer",
    "Wifi Type",
    "Operator",
    "Carrier",
    "Device Model",
    "Device Brand",
    "Device OS",
    "Device Hardware",
    "Language",
    "Carrier Country",
    "First Open Time",
    "Last Open Time",
    "GP Referrer",
    "Amazon Referrer",
    "AF Site ID",
    "Ad Type",
    "Keyword ID",
    "Keyword Name",
    "Keyword Type",
    "Placement",
    "Ad Unit",
    "Series",
    "Channel",
    "Event",
    "Event Value",
    "Event Revenue",
    "Event Currency",
    "Deep Link Type",
    "Deferred Deep Link",
    "Uninstall Time",
    "Reinstall Time",
    "SDK Version",
    "IDFV",
    "Attribution Lookback",
    "Time Zone",
    "Click URL",
    "Deeplink URL",
    "Uninstall Date",
]


def _aggregate_row(day: str, **overrides: str) -> dict[str, str]:
    values = {
        "Date": day,
        "Media Source (pid)": "test_media",
        "Campaign": "cpc",
        "Clicks": "100",
        "Installs": "20",
        "Sessions": "50",
        "Loyal Users": "5",
        "Total revenue": "12.5",
    }
    values.update(overrides)
    return values


def _install_row(install_time: str, **overrides: str) -> dict[str, str]:
    values = {
        "Install Time": install_time,
        "Attributed Touch Type": "Click",
        "Attributed Touch Time": "2026-01-01 00:14:00",
        "Media Source": "test_media",
        "Campaign": "cpc",
        "Adset": "adset-1",
        "Ad": "ad-1",
        "Country Code": "US",
        "Region": "California",
        "Platform": "iOS",
        "Device Type": "iPhone",
        "OS Version": "17.2",
        "App Version": "4.1.0",
        "AppsFlyer ID": "1234567890",
        "Advertising ID": "advertising-1",
        "IDFA": "",
        "Customer User ID": "user-1",
        "Is Retargeting": "FALSE",
        "Is Primary Attribution": "TRUE",
    }
    values.update(overrides)
    return values


def _csv_bytes(header: list[str], rows: list[dict[str, str]]) -> bytes:
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(header)
    for values in rows:
        writer.writerow([values.get(label, "") for label in header])
    return buffer.getvalue().encode()


AGGREGATE_CSV = _csv_bytes(
    AGGREGATE_HEADER,
    [
        _aggregate_row("2026-01-01"),
        _aggregate_row("2026-01-02", **{"Media Source (pid)": "other_media"}),
    ],
)
INSTALLS_CSV = _csv_bytes(
    INSTALLS_HEADER,
    [
        _install_row("2026-01-01 00:30:00"),
        _install_row("2026-01-02 15:00:00", **{"Media Source": "other_media"}),
    ],
)


class _FakeTransport:
    """Records every request and replays canned ``(status, body)`` pairs in order."""

    def __init__(self, pages: list[tuple[int, bytes] | Exception]) -> None:
        self.requests: list[dict[str, Any]] = []
        self._pages = list(pages)

    def __call__(self, url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        self.requests.append({"url": url, "headers": dict(headers)})
        if not self._pages:
            raise AssertionError(f"unexpected report request: {url}")
        page = self._pages.pop(0)
        if isinstance(page, Exception):
            raise page
        return page


def _connector(transport: _FakeTransport) -> AppsflyerConnector:
    return AppsflyerConnector(app_id=APP_ID, api_token=TOKEN, transport=transport)


def _query(transport: _FakeTransport, index: int = 0) -> dict[str, list[str]]:
    return parse_qs(urlsplit(transport.requests[index]["url"]).query)


def _emitted(batches: list[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_appsflyer_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for variable in ("BALT_APPSFYER_APP_ID", "BALT_APPSFYER_API_TOKEN"):
        monkeypatch.delenv(variable, raising=False)


# --- configuration (1.2) ----------------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_APPSFYER_APP_ID", "env-app")
    monkeypatch.setenv("BALT_APPSFYER_API_TOKEN", "env-token")
    settings = AppsflyerSettings()
    assert settings.app_id == "env-app"
    assert settings.api_token == "env-token"


def test_settings_descriptions_name_environment_variables() -> None:
    for field_name, env_var in (
        ("app_id", "BALT_APPSFYER_APP_ID"),
        ("api_token", "BALT_APPSFYER_API_TOKEN"),
    ):
        description = AppsflyerSettings.model_fields[field_name].description
        assert description is not None
        assert env_var in description


def test_env_credentials_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_APPSFYER_APP_ID", "env-app")
    monkeypatch.setenv("BALT_APPSFYER_API_TOKEN", "env-token")
    transport = _FakeTransport(pages=[(200, _csv_bytes(AGGREGATE_HEADER, []))])
    list(AppsflyerConnector(transport=transport).extract("aggregates", WINDOW))
    request = transport.requests[0]
    assert request["headers"]["Authorization"] == "Bearer env-token"
    assert request["url"].startswith(
        "https://hq.appsflyer.com/export/env-app/partners_by_date_report/v5?"
    )


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_APPSFYER_APP_ID", "env-app")
    monkeypatch.setenv("BALT_APPSFYER_API_TOKEN", "env-token")
    transport = _FakeTransport(pages=[(200, _csv_bytes(AGGREGATE_HEADER, []))])
    connector = AppsflyerConnector(
        app_id="ctor-app", api_token="ctor-token", transport=transport
    )
    list(connector.extract("aggregates", WINDOW))
    request = transport.requests[0]
    assert request["headers"]["Authorization"] == "Bearer ctor-token"
    assert request["url"].startswith(
        "https://hq.appsflyer.com/export/ctor-app/partners_by_date_report/v5?"
    )


def test_missing_api_token_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_APPSFYER_API_TOKEN"):
        list(AppsflyerConnector(app_id=APP_ID).extract("aggregates", WINDOW))


def test_missing_app_id_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_APPSFYER_APP_ID"):
        list(AppsflyerConnector(api_token=TOKEN).extract("aggregates", WINDOW))


def test_both_missing_names_both_environment_variables() -> None:
    with pytest.raises(ValueError) as excinfo:
        list(AppsflyerConnector().extract("aggregates", WINDOW))
    message = str(excinfo.value)
    assert "BALT_APPSFYER_APP_ID" in message
    assert "BALT_APPSFYER_API_TOKEN" in message


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match=r"unknown stream 'payments'.*aggregates.*installs"):
        list(_connector(_FakeTransport(pages=[])).extract("payments", WINDOW))


def test_streams_declare_both_specs_with_partitioned_overwrite() -> None:
    connector = _connector(_FakeTransport(pages=[]))
    specs = connector.streams()
    assert specs == (AGGREGATES_SPEC, INSTALLS_SPEC)
    for spec in specs:
        assert spec.partition_by == ("event_date",)
        assert spec.write_mode == "overwrite_partition"


def test_stream_spec_rejects_non_utc_timestamps() -> None:
    for tz in (None, "Europe/Paris"):
        schema = pa.schema([pa.field("ts", pa.timestamp("us", tz=tz))])
        with pytest.raises(ValueError, match="tz='UTC'"):
            StreamSpec(name="bad", schema=schema)


# --- transport seam + request construction (2.1) ----------------------------


def test_aggregates_request_path_bounds_timezone_and_bearer_auth() -> None:
    transport = _FakeTransport(pages=[(200, _csv_bytes(AGGREGATE_HEADER, []))])
    list(_connector(transport).extract("aggregates", WINDOW))
    request = transport.requests[0]
    parts = urlsplit(request["url"])
    assert parts.netloc == "hq.appsflyer.com"
    assert parts.path == f"/export/{APP_ID}/partners_by_date_report/v5"
    query = parse_qs(parts.query)
    assert query["from"] == ["2026-01-01"]
    assert query["to"] == ["2026-01-03"]
    assert query["timezone"] == ["UTC"]
    assert "maximum_rows" not in query
    assert request["headers"]["Authorization"] == f"Bearer {TOKEN}"


def test_installs_request_path_bounds_timezone_and_row_cap() -> None:
    transport = _FakeTransport(pages=[(200, _csv_bytes(INSTALLS_HEADER, []))])
    list(_connector(transport).extract("installs", WINDOW))
    request = transport.requests[0]
    parts = urlsplit(request["url"])
    assert parts.netloc == "hq1.appsflyer.com"
    assert parts.path == f"/api/raw-data/export/app/{APP_ID}/installs_report/v5"
    query = parse_qs(parts.query)
    assert query["from"] == ["2026-01-01 00:00:00"]
    assert query["to"] == ["2026-01-03 00:00:00"]
    assert query["timezone"] == ["UTC"]
    assert query["maximum_rows"] == ["1000000"]
    assert request["headers"]["Authorization"] == f"Bearer {TOKEN}"


def test_mid_day_window_renders_exact_bounds_on_both_endpoints() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
        end=datetime(2026, 1, 1, 15, 45, tzinfo=UTC),
    )
    transport = _FakeTransport(
        pages=[
            (200, _csv_bytes(AGGREGATE_HEADER, [])),
            (200, _csv_bytes(INSTALLS_HEADER, [])),
        ]
    )
    connector = _connector(transport)
    list(connector.extract("aggregates", window))
    aggregate_query = _query(transport, 0)
    assert aggregate_query["from"] == ["2026-01-01"]
    assert aggregate_query["to"] == ["2026-01-01"]
    list(connector.extract("installs", window))
    installs_query = _query(transport, 1)
    assert installs_query["from"] == ["2026-01-01 10:30:00"]
    assert installs_query["to"] == ["2026-01-01 15:45:00"]


# --- window semantics (2.2) -------------------------------------------------


def test_aggregate_boundary_days_kept_or_dropped() -> None:
    rows = [
        _aggregate_row("2026-01-03"),  # end day: over-fetched, then excluded
        _aggregate_row("2025-12-31"),  # before the window: dropped
        _aggregate_row("2026-01-02"),
        _aggregate_row("2026-01-01"),
    ]
    transport = _FakeTransport(pages=[(200, _csv_bytes(AGGREGATE_HEADER, rows))])
    emitted = _emitted(list(_connector(transport).extract("aggregates", WINDOW)))
    assert [row["date"] for row in emitted] == [date(2026, 1, 1), date(2026, 1, 2)]
    query = _query(transport)
    assert query["from"] == ["2026-01-01"]
    assert query["to"] == ["2026-01-03"]


def test_install_boundary_timestamps_kept_kept_dropped() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC),
        end=datetime(2026, 1, 1, 1, 0, 0, tzinfo=UTC),
    )
    rows = [
        _install_row("2026-01-01 01:00:00"),  # exactly at end: excluded
        _install_row("2026-01-01 00:59:59"),  # end - 1s: kept
        _install_row("2026-01-01 00:00:00"),  # exactly at start: kept
    ]
    transport = _FakeTransport(pages=[(200, _csv_bytes(INSTALLS_HEADER, rows))])
    emitted = _emitted(list(_connector(transport).extract("installs", window)))
    assert [row["install_time"] for row in emitted] == [
        datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC),
        datetime(2026, 1, 1, 0, 59, 59, tzinfo=UTC),
    ]
    query = _query(transport)
    assert query["from"] == ["2026-01-01 00:00:00"]
    assert query["to"] == ["2026-01-01 01:00:00"]


def test_historical_window_is_independent_of_current_time() -> None:
    window = ExtractWindow(
        start=datetime(2025, 6, 10, tzinfo=UTC),
        end=datetime(2025, 6, 11, tzinfo=UTC),
    )
    rows = [
        _aggregate_row("2025-06-11"),  # end day: over-fetched, then excluded
        _aggregate_row("2025-06-10"),
        _aggregate_row("2025-06-09"),  # before the window: dropped
    ]
    transport = _FakeTransport(pages=[(200, _csv_bytes(AGGREGATE_HEADER, rows))])
    emitted = _emitted(list(_connector(transport).extract("aggregates", window)))
    assert [row["date"] for row in emitted] == [date(2025, 6, 10)]


# --- integrity gate (3.1) ---------------------------------------------------


def test_limit_reached_body_names_report_quota_with_zero_batches() -> None:
    body = b"Limit reached: too many report requests, try again later"
    transport = _FakeTransport(pages=[(200, body)])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError, match="report-generation quota") as excinfo:
        batches.extend(_connector(transport).extract("aggregates", WINDOW))
    assert "Limit reached" in str(excinfo.value)
    assert batches == []


def test_html_body_rejected_naming_payload_kind() -> None:
    body = b"<!DOCTYPE html><html><body><h1>502 Bad Gateway</h1></body></html>"
    transport = _FakeTransport(pages=[(200, body)])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="HTML") as excinfo:
        batches.extend(_connector(transport).extract("aggregates", WINDOW))
    assert "not CSV" in str(excinfo.value)
    assert batches == []


def test_plain_text_body_rejected_naming_payload_kind() -> None:
    transport = _FakeTransport(pages=[(200, b"Unauthorized")])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="plain-text") as excinfo:
        batches.extend(_connector(transport).extract("installs", WINDOW))
    assert "not CSV" in str(excinfo.value)
    assert batches == []


def test_missing_declared_column_raises_naming_stream_and_column() -> None:
    header = [label for label in AGGREGATE_HEADER if label != "Campaign"]
    body = _csv_bytes(header, [{label: "x" for label in header}])
    transport = _FakeTransport(pages=[(200, body)])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(
        ValueError, match=r"stream 'aggregates'.*'campaign'.*missing"
    ) as excinfo:
        batches.extend(_connector(transport).extract("aggregates", WINDOW))
    assert "Media Source (pid)" in str(excinfo.value) or "Campaign" in str(excinfo.value)
    assert batches == []


def test_ragged_row_raises_naming_row_index_with_zero_batches() -> None:
    body = (
        b"Date,Media Source (pid),Campaign,Clicks,Installs,Sessions,Loyal Users,"
        b"Total revenue\n"
        b"2026-01-01,test_media,cpc,10,2,5,1,3.50\n"
        b"2026-01-02,test_media\n"
    )
    transport = _FakeTransport(pages=[(200, body)])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(
        ValueError, match=r"report row 2 has 2 columns but the CSV header has 8"
    ):
        batches.extend(_connector(transport).extract("aggregates", WINDOW))
    assert batches == []


def test_row_cap_hit_raises_truncation_with_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("balt.connectors.appsflyer.connector._MAXIMUM_ROWS", 2)
    rows = [
        _install_row("2026-01-01 00:10:00"),
        _install_row("2026-01-01 00:20:00"),
    ]
    transport = _FakeTransport(pages=[(200, _csv_bytes(INSTALLS_HEADER, rows))])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="maximum_rows=2") as excinfo:
        batches.extend(_connector(transport).extract("installs", WINDOW))
    assert "narrow the ExtractWindow" in str(excinfo.value)
    assert batches == []
    assert _query(transport)["maximum_rows"] == ["2"]


# --- projection, drift, batching (3.2) --------------------------------------


def test_undeclared_default_fields_are_dropped() -> None:
    assert len(EXTRA_INSTALL_FIELDS) == 70  # the ~70 undeclared defaults
    values = _install_row("2026-01-01 00:30:00")
    for extra in EXTRA_INSTALL_FIELDS:
        values[extra] = f"extra {extra}"
    header = INSTALLS_HEADER + EXTRA_INSTALL_FIELDS
    transport = _FakeTransport(pages=[(200, _csv_bytes(header, [values]))])
    batches = list(_connector(transport).extract("installs", WINDOW))
    assert batches[0].schema.equals(INSTALLS_SPEC.schema, check_metadata=False)
    row = batches[0].to_pylist()[0]
    assert set(row) == set(INSTALLS_SPEC.schema.names)
    assert row["install_time"] == datetime(2026, 1, 1, 0, 30, tzinfo=UTC)
    assert row["attributed_touch_time"] == datetime(2026, 1, 1, 0, 14, tzinfo=UTC)
    assert row["event_date"] == date(2026, 1, 1)
    assert row["is_retargeting"] is False
    assert row["is_primary_attribution"] is True


def test_added_report_column_leaves_stream_unchanged() -> None:
    header = AGGREGATE_HEADER + ["New Metric"]
    values = {**_aggregate_row("2026-01-01"), "New Metric": "42"}
    transport = _FakeTransport(pages=[(200, _csv_bytes(header, [values]))])
    batches = list(_connector(transport).extract("aggregates", WINDOW))
    assert batches[0].schema.equals(AGGREGATES_SPEC.schema, check_metadata=False)
    assert "New Metric" not in batches[0].schema.names
    assert set(batches[0].to_pylist()[0]) == set(AGGREGATES_SPEC.schema.names)


def test_declared_column_missing_from_header_raises_with_zero_batches() -> None:
    header = [label for label in AGGREGATE_HEADER if label != "Total revenue"]
    body = _csv_bytes(header, [{label: "1" for label in header}])
    transport = _FakeTransport(pages=[(200, body)])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=r"stream 'aggregates'.*'revenue'.*missing"):
        batches.extend(_connector(transport).extract("aggregates", WINDOW))
    assert batches == []


def test_empty_cell_in_non_nullable_column_raises_naming_stream_and_column() -> None:
    rows = [_aggregate_row("2026-01-01", **{"Total revenue": ""})]
    transport = _FakeTransport(pages=[(200, _csv_bytes(AGGREGATE_HEADER, rows))])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(
        ValueError, match=r"stream 'aggregates'.*'revenue'.*empty"
    ) as excinfo:
        batches.extend(_connector(transport).extract("aggregates", WINDOW))
    assert "row 1" in str(excinfo.value)
    assert batches == []


def test_first_report_parses_then_later_request_failure_emits_zero_batches() -> None:
    # The first report pull parses; a later request in the same session
    # fails — the failing extract emits nothing and preserves the response.
    transport = _FakeTransport(
        pages=[
            (200, _csv_bytes(AGGREGATE_HEADER, [_aggregate_row("2026-01-01")])),
            (500, b"Internal   Server Error"),
        ]
    )
    connector = _connector(transport)
    assert len(list(connector.extract("aggregates", WINDOW))) == 1
    batches: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError, match="HTTP 500") as excinfo:
        batches.extend(connector.extract("installs", WINDOW))
    assert batches == []
    assert "Internal Server Error" in str(excinfo.value)


def test_rows_accumulate_into_batches_of_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.appsflyer.connector._BATCH_ROWS", 2)
    rows = [_aggregate_row(f"2026-01-0{day}") for day in (1, 1, 1, 2, 2)]
    transport = _FakeTransport(pages=[(200, _csv_bytes(AGGREGATE_HEADER, rows))])
    batches = list(_connector(transport).extract("aggregates", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(AGGREGATES_SPEC.schema, check_metadata=False)


def test_csv_line_order_is_not_trusted() -> None:
    rows = [
        _aggregate_row("2026-01-02", **{"Media Source (pid)": "b_media"}),
        _aggregate_row("2026-01-01", **{"Media Source (pid)": "b_media", "Campaign": "z"}),
        _aggregate_row("2026-01-01", **{"Media Source (pid)": "a_media"}),
        _aggregate_row("2026-01-01", **{"Media Source (pid)": "a_media", "Campaign": ""}),
    ]
    transport = _FakeTransport(pages=[(200, _csv_bytes(AGGREGATE_HEADER, rows))])
    emitted = _emitted(list(_connector(transport).extract("aggregates", WINDOW)))
    assert [
        (row["date"], row["media_source"], row["campaign"]) for row in emitted
    ] == [
        (date(2026, 1, 1), "a_media", None),  # NULL campaign sorts first
        (date(2026, 1, 1), "a_media", "cpc"),
        (date(2026, 1, 1), "b_media", "z"),
        (date(2026, 1, 2), "b_media", "cpc"),
    ]


# --- error translation (4.1) ------------------------------------------------


def test_401_names_rejected_token_and_endpoint_with_zero_batches() -> None:
    transport = _FakeTransport(pages=[(401, b"Unauthorized")])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError, match="HTTP 401") as excinfo:
        batches.extend(_connector(transport).extract("aggregates", WINDOW))
    message = str(excinfo.value)
    assert "token was rejected" in message
    assert f"/export/{APP_ID}/partners_by_date_report/v5" in message
    assert batches == []


def test_403_names_rejected_token() -> None:
    transport = _FakeTransport(pages=[(403, b"Forbidden")])
    with pytest.raises(PermissionError, match="HTTP 403"):
        list(_connector(transport).extract("installs", WINDOW))


def test_404_names_app_id_and_endpoint() -> None:
    transport = _FakeTransport(pages=[(404, b"Not Found")])
    with pytest.raises(RuntimeError, match="HTTP 404") as excinfo:
        list(_connector(transport).extract("aggregates", WINDOW))
    message = str(excinfo.value)
    assert repr(APP_ID) in message
    assert f"/export/{APP_ID}/partners_by_date_report/v5" in message


def test_429_names_report_quota_and_preserves_body() -> None:
    body = b"Limit reached, retry after the quota window resets"
    transport = _FakeTransport(pages=[(429, body)])
    with pytest.raises(RuntimeError, match="HTTP 429") as excinfo:
        list(_connector(transport).extract("installs", WINDOW))
    message = str(excinfo.value)
    assert "report-generation quota" in message
    assert "Limit reached" in message


def test_http_failure_names_status_endpoint_and_redacted_snippet() -> None:
    body = f"gateway exploded while echoing {TOKEN}".encode()
    transport = _FakeTransport(pages=[(500, body)])
    with pytest.raises(RuntimeError) as excinfo:
        list(_connector(transport).extract("aggregates", WINDOW))
    message = str(excinfo.value)
    assert "HTTP 500" in message
    assert f"/export/{APP_ID}/partners_by_date_report/v5" in message
    assert "gateway exploded" in message
    assert TOKEN not in message


def test_connection_failure_raises_connection_error() -> None:
    transport = _FakeTransport(pages=[URLError("dns failure")])
    with pytest.raises(ConnectionError, match="could not be reached"):
        list(_connector(transport).extract("aggregates", WINDOW))


# --- contract acceptance (3.3) ----------------------------------------------


def test_populated_window_passes_contract_on_both_streams() -> None:
    transport = _FakeTransport(pages=[(200, AGGREGATE_CSV), (200, INSTALLS_CSV)])
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"aggregates": 2, "installs": 2}


def test_empty_window_yields_valid_zero_row_stream() -> None:
    transport = _FakeTransport(
        pages=[
            (200, _csv_bytes(AGGREGATE_HEADER, [])),
            (200, _csv_bytes(INSTALLS_HEADER, [])),
        ]
    )
    connector = _connector(transport)
    for spec in (AGGREGATES_SPEC, INSTALLS_SPEC):
        reader = as_batch_reader(spec, connector.extract(spec.name, WINDOW))
        try:
            assert reader.schema.equals(spec.schema, check_metadata=False)
            assert list(reader) == []
        finally:
            reader.close()


def test_idempotent_rerun_emits_identical_batches() -> None:
    payloads = {"aggregates": AGGREGATE_CSV, "installs": INSTALLS_CSV}

    def run(stream: str) -> list[pa.RecordBatch]:
        transport = _FakeTransport(pages=[(200, payloads[stream])])
        return list(_connector(transport).extract(stream, WINDOW))

    for stream in ("aggregates", "installs"):
        first, second = run(stream), run(stream)
        assert len(first) == len(second)
        for left, right in zip(first, second, strict=True):
            assert left.schema.equals(right.schema, check_metadata=False)
            assert left.to_pylist() == right.to_pylist()
