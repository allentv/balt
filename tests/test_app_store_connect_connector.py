"""Unit tests for the App Store Connect connector: checklist cases + drift scenarios.

All HTTP is faked through the ``transport=`` seam: sanitized inline TSV
report fixtures and canned ``(status, body)`` pairs, no network. Token
minting runs for real against a pinned test ES256 key (decodes back to the
expected ``kid``/``iss``/``aud`` claims); no real credentials appear anywhere.
"""

import gzip
import json
import sys
from collections.abc import Iterable, Mapping
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

import jwt
import pyarrow as pa
import pytest

from balt.connectors.app_store_connect import (
    SALES_SPEC,
    SUBSCRIPTIONS_SPEC,
    AppStoreConnectConnector,
    AppStoreConnectSettings,
)
from balt.contracts import ExtractWindow, as_batch_reader
from balt.testing import assert_connector_contract

ISSUER = "test-issuer"
KEY_ID = "test-key-id"
VENDOR = "[PHONE]"

ISSUER_ENV = "BALT_APP_STORE_CONNECT_ISSUER_ID"
KEY_ID_ENV = "BALT_APP_STORE_CONNECT_KEY_ID"
PRIVATE_KEY_PATH_ENV = "BALT_APP_STORE_CONNECT_PRIVATE_KEY_PATH"
VENDOR_ENV = "BALT_APP_STORE_CONNECT_VENDOR_NUMBER"
_ENV_VARS = (ISSUER_ENV, KEY_ID_ENV, PRIVATE_KEY_PATH_ENV, VENDOR_ENV)

# Pinned, sanitized test-only ES256 (P-256) key pair; never a real Apple key.
PRIVATE_KEY_PEM = """-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgpN+r3472oUHG06OX
IGvPMKxt63BmNpqt4ubm6H/TSdGhRANCAASNCOKDAGgUkew7Jo+WLnc1fCE9LeC8
AN67ImrORSHJ2C+TgeUNFy8dGBb6l19xuY4LqY/io8jLFr3edhlRBBIQ
-----END PRIVATE KEY-----"""

PUBLIC_KEY_PEM = """-----BEGIN PUBLIC KEY-----
MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEjQjigwBoFJHsOyaPli53NXwhPS3g
vADeuyJqzkUhydgvk4HlDRcvHRgW+pdfcbmOC6mP4qPIyxa93nYZUQQSEA==
-----END PUBLIC KEY-----"""

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 3, tzinfo=UTC),
)

# Sanitized Summary Sales Report headers: declared columns plus undeclared
# Apple extras (Provider Country, End Date, Promo Code, Parent Identifier)
# that projection must drop.
SALES_HEADER = [
    "Provider",
    "Provider Country",
    "SKU",
    "Title",
    "Product Type Identifier",
    "Units",
    "Developer Proceeds",
    "Begin Date",
    "End Date",
    "Customer Currency",
    "Country Code",
    "Currency of Proceeds",
    "Customer Price",
    "Promo Code",
    "Parent Identifier",
    "CMB",
]

SUBSCRIPTIONS_HEADER = [
    "Provider",
    "Provider Country",
    "SKU",
    "Title",
    "Product Type Identifier",
    "Units",
    "Developer Proceeds",
    "Begin Date",
    "End Date",
    "Customer Currency",
    "Country Code",
    "Currency of Proceeds",
    "Customer Price",
    "Subscription",
    "Period",
    "Proceeds Reason",
    "Promo Code",
    "Parent Identifier",
]


def _sales_record(day: str, **overrides: str) -> dict[str, str]:
    record: dict[str, str] = {
        "Provider": "APPLE",
        "Provider Country": "US",
        "SKU": "com.example.app",
        "Title": "Example App",
        "Product Type Identifier": "1F",
        "Units": "10",
        "Developer Proceeds": ".70",
        "Begin Date": day,
        "End Date": day,
        "Customer Currency": "USD",
        "Country Code": "US",
        "Currency of Proceeds": "USD",
        "Customer Price": ".99",
        "Promo Code": "GP",
        "Parent Identifier": "",
        "CMB": "",
    }
    record.update(overrides)
    return record


def _subscription_record(day: str, **overrides: str) -> dict[str, str]:
    record: dict[str, str] = {
        "Provider": "APPLE",
        "Provider Country": "US",
        "SKU": "com.example.app.monthly",
        "Title": "1 Month Basic",
        "Product Type Identifier": "1AY",
        "Units": "5",
        "Developer Proceeds": "6.99",
        "Begin Date": day,
        "End Date": day,
        "Customer Currency": "USD",
        "Country Code": "US",
        "Currency of Proceeds": "USD",
        "Customer Price": "9.99",
        "Subscription": "Renewal",
        "Period": "1 month",
        "Proceeds Reason": "",
        "Promo Code": "",
        "Parent Identifier": "",
    }
    record.update(overrides)
    return record


def _tsv(header: list[str], records: list[dict[str, str]]) -> bytes:
    lines = ["\t".join(header)]
    lines.extend("\t".join(record.get(column, "") for column in header) for record in records)
    return ("\n".join(lines) + "\n").encode()


def _report(records: list[dict[str, str]], *, gzipped: bool = False) -> tuple[int, bytes]:
    body = _tsv(SALES_HEADER, records)
    return (200, gzip.compress(body) if gzipped else body)


def _subscription_report(records: list[dict[str, str]]) -> tuple[int, bytes]:
    return (200, _tsv(SUBSCRIPTIONS_HEADER, records))


class _FakeTransport:
    """Routes canned ``(status, body)`` pairs by report type + date and records requests.

    Dates without a canned response behave like unpublished days (404), which
    is what Apple answers for a report day with no report yet.
    """

    def __init__(
        self,
        responses: dict[str, tuple[int, bytes]],
        default: tuple[int, bytes] = (404, b""),
    ) -> None:
        self.responses = dict(responses)
        self.default = default
        self.requests: list[dict[str, Any]] = []

    def __call__(self, url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        query = parse_qs(urlsplit(url).query)
        self.requests.append({"url": url, "headers": dict(headers), "query": query})
        key = f"{query['filter[reportType]'][0]}|{query['filter[reportDate]'][0]}"
        return self.responses.get(key, self.default)


@pytest.fixture(autouse=True)
def _no_app_store_connect_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for variable in _ENV_VARS:
        monkeypatch.delenv(variable, raising=False)


@pytest.fixture
def key_path(tmp_path: Path) -> Path:
    path = tmp_path / "AuthKey_test.p8"
    path.write_text(PRIVATE_KEY_PEM, encoding="utf-8")
    return path


def _connector(
    transport: _FakeTransport,
    key_path: Path,
    *,
    issuer_id: str = ISSUER,
    key_id: str = KEY_ID,
    private_key_path: str | None = None,
    vendor_number: str = VENDOR,
) -> AppStoreConnectConnector:
    return AppStoreConnectConnector(
        issuer_id=issuer_id,
        key_id=key_id,
        private_key_path=private_key_path if private_key_path is not None else str(key_path),
        vendor_number=vendor_number,
        transport=transport,
    )


def _query(transport: _FakeTransport, index: int = 0) -> dict[str, list[str]]:
    return transport.requests[index]["query"]


def _emitted(batches: Iterable[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


def _token(transport: _FakeTransport, index: int = 0) -> str:
    return transport.requests[index]["headers"]["Authorization"].removeprefix("Bearer ")


# --- configuration (1.2) ----------------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(ISSUER_ENV, "env-issuer")
    monkeypatch.setenv(KEY_ID_ENV, "env-key")
    monkeypatch.setenv(PRIVATE_KEY_PATH_ENV, "/secrets/AuthKey_env.p8")
    monkeypatch.setenv(VENDOR_ENV, "[PHONE]")

    settings = AppStoreConnectSettings()
    assert settings.issuer_id == "env-issuer"
    assert settings.key_id == "env-key"
    assert settings.private_key_path == "/secrets/AuthKey_env.p8"
    assert settings.vendor_number == "[PHONE]"


def test_settings_descriptions_name_environment_variables() -> None:
    for field_name, env_var in (
        ("issuer_id", ISSUER_ENV),
        ("key_id", KEY_ID_ENV),
        ("private_key_path", PRIVATE_KEY_PATH_ENV),
        ("vendor_number", VENDOR_ENV),
    ):
        description = AppStoreConnectSettings.model_fields[field_name].description
        assert description is not None
        assert env_var in description


def test_env_config_used_when_constructor_omits(
    key_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(ISSUER_ENV, ISSUER)
    monkeypatch.setenv(KEY_ID_ENV, KEY_ID)
    monkeypatch.setenv(PRIVATE_KEY_PATH_ENV, str(key_path))
    monkeypatch.setenv(VENDOR_ENV, VENDOR)

    transport = _FakeTransport({"SALES|2026-01-01": _report([_sales_record("01/01/2026")])})
    connector = AppStoreConnectConnector(transport=transport)
    rows = _emitted(list(connector.extract("sales", WINDOW)))

    assert rows, "environment configuration must be enough to extract"
    assert _query(transport)["filter[vendorNumber]"] == [VENDOR]
    claims = jwt.decode(
        _token(transport), PUBLIC_KEY_PEM, algorithms=["ES256"], audience="appstoreconnect-v1"
    )
    assert claims["iss"] == ISSUER


def test_constructor_overrides_environment(key_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(ISSUER_ENV, "env-issuer")
    monkeypatch.setenv(KEY_ID_ENV, KEY_ID)
    monkeypatch.setenv(PRIVATE_KEY_PATH_ENV, str(key_path))
    monkeypatch.setenv(VENDOR_ENV, "[PHONE]")

    transport = _FakeTransport({"SALES|2026-01-01": _report([_sales_record("01/01/2026")])})
    # vendor_number comes from the constructor (wins over env); issuer_id is
    # omitted, so the environment still supplies it.
    connector = AppStoreConnectConnector(
        key_id=KEY_ID,
        private_key_path=str(key_path),
        vendor_number="87654321",
        transport=transport,
    )
    list(connector.extract("sales", WINDOW))

    assert _query(transport)["filter[vendorNumber]"] == ["87654321"]
    claims = jwt.decode(
        _token(transport), PUBLIC_KEY_PEM, algorithms=["ES256"], audience="appstoreconnect-v1"
    )
    assert claims["iss"] == "env-issuer"  # constructor omitted it: env wins there


def test_missing_config_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_APP_STORE_CONNECT_VENDOR_NUMBER"):
        AppStoreConnectConnector().extract("sales", WINDOW)


def test_unknown_stream_lists_configured_names(key_path: Path) -> None:
    transport = _FakeTransport({})
    with pytest.raises(KeyError, match=r"unknown stream 'payments'.*sales.*subscriptions"):
        _connector(transport, key_path).extract("payments", WINDOW)


# --- JWT authentication (2.1) ----------------------------------------------


def test_token_is_es256_with_expected_claims_and_kid(key_path: Path) -> None:
    transport = _FakeTransport({"SALES|2026-01-01": _report([_sales_record("01/01/2026")])})
    list(_connector(transport, key_path).extract("sales", WINDOW))

    token = _token(transport)
    header = jwt.get_unverified_header(token)
    assert header["alg"] == "ES256"
    assert header["kid"] == KEY_ID
    assert header["typ"] == "JWT"
    claims = jwt.decode(
        token, PUBLIC_KEY_PEM, algorithms=["ES256"], audience="appstoreconnect-v1"
    )
    assert claims["iss"] == ISSUER
    assert claims["aud"] == "appstoreconnect-v1"
    assert claims["exp"] - claims["iat"] <= 1200


def test_missing_extra_names_install_hint(key_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "jwt", None)  # simulate the extra not being installed
    transport = _FakeTransport({"SALES|2026-01-01": _report([_sales_record("01/01/2026")])})
    with pytest.raises(ImportError, match=r"balt-etl\[app-store-connect\]"):
        _connector(transport, key_path).extract("sales", WINDOW)


def test_private_key_contents_never_appear_in_exceptions(tmp_path: Path) -> None:
    sentinel = "SUPER-SECRET-KEY-MATERIAL-NEVER-LEAK"
    bad_key = tmp_path / "AuthKey_bad.p8"
    bad_key.write_text(f"{sentinel}\n", encoding="utf-8")

    transport = _FakeTransport({"SALES|2026-01-01": _report([_sales_record("01/01/2026")])})
    connector = AppStoreConnectConnector(
        issuer_id=ISSUER,
        key_id=KEY_ID,
        private_key_path=str(bad_key),
        vendor_number=VENDOR,
        transport=transport,
    )
    with pytest.raises(ValueError) as excinfo:
        list(connector.extract("sales", WINDOW))
    assert sentinel not in str(excinfo.value)


# --- request construction (2.2) ---------------------------------------------


def test_two_date_window_issues_one_request_per_date_with_expected_shape(key_path: Path) -> None:
    transport = _FakeTransport(
        {
            "SALES|2026-01-01": _report([_sales_record("01/01/2026")]),
            "SALES|2026-01-02": _report([_sales_record("01/02/2026")]),
        }
    )
    list(_connector(transport, key_path).extract("sales", WINDOW))

    # One request per fetched date: the two in-window days plus the end
    # boundary day, which is fetched and then excluded by the row filter.
    assert len(transport.requests) == 3
    assert [_query(transport, i)["filter[reportDate]"] for i in range(3)] == [
        ["2026-01-01"],
        ["2026-01-02"],
        ["2026-01-03"],
    ]
    first = transport.requests[0]
    split = urlsplit(first["url"])
    assert split.netloc == "api.appstoreconnect.apple.com"
    assert split.path == "/v1/salesReports"
    assert "filter%5BreportDate%5D=2026-01-01" in first["url"]  # URL-encoded bracket
    assert _query(transport, 0)["filter[frequency]"] == ["DAILY"]
    assert _query(transport, 0)["filter[reportType]"] == ["SALES"]
    assert _query(transport, 0)["filter[reportSubType]"] == ["SUMMARY"]
    assert _query(transport, 0)["filter[version]"] == ["1_0"]
    assert _query(transport, 0)["filter[vendorNumber]"] == [VENDOR]
    for request in transport.requests:
        assert request["headers"]["Accept"] == "application/a-gzip"
        assert request["headers"]["Authorization"].startswith("Bearer ")


def test_http_failure_raises_with_status_endpoint_and_body_snippet(key_path: Path) -> None:
    transport = _FakeTransport({"SALES|2026-01-01": (500, b"  Internal   Server Error  ")})
    batches: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        batches.extend(_connector(transport, key_path).extract("sales", WINDOW))
    assert batches == []
    message = str(excinfo.value)
    assert "HTTP 500" in message
    assert "api.appstoreconnect.apple.com/v1/salesReports" in message
    assert "Internal Server Error" in message


def test_jsonapi_error_body_first_title_and_detail_included(key_path: Path) -> None:
    body = json.dumps(
        {
            "errors": [
                {
                    "status": "401",
                    "code": "TOKEN_EXPIRED",
                    "title": "Unauthorized",
                    "detail": "The token provided is expired.",
                },
                {"title": "Ignored", "detail": "only the first error counts"},
            ]
        }
    ).encode()
    transport = _FakeTransport({"SALES|2026-01-01": (401, body)})
    batches: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError) as excinfo:
        batches.extend(_connector(transport, key_path).extract("sales", WINDOW))
    assert batches == []
    message = str(excinfo.value)
    assert "HTTP 401" in message
    assert "api.appstoreconnect.apple.com/v1/salesReports" in message
    assert "Unauthorized" in message
    assert "The token provided is expired." in message
    assert "Ignored" not in message


def test_failure_on_later_date_emits_zero_batches(key_path: Path) -> None:
    transport = _FakeTransport(
        {
            "SALES|2026-01-01": _report([_sales_record("01/01/2026")]),
            "SALES|2026-01-02": (503, b"Service Unavailable"),
        }
    )
    batches: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError, match="HTTP 503") as excinfo:
        batches.extend(_connector(transport, key_path).extract("sales", WINDOW))
    assert batches == []
    assert "2026-01-02" in str(excinfo.value)  # the failing date names itself


# --- TSV parsing and projection (3.1) ---------------------------------------


def test_gzipped_and_plain_tsv_both_parse(key_path: Path) -> None:
    transport = _FakeTransport(
        {
            "SALES|2026-01-01": _report([_sales_record("01/01/2026")], gzipped=True),
            "SALES|2026-01-02": _report([_sales_record("01/02/2026")]),
        }
    )
    rows = _emitted(_connector(transport, key_path).extract("sales", WINDOW))
    assert [row["report_date"] for row in rows] == [date(2026, 1, 1), date(2026, 1, 2)]


def test_projection_drops_undeclared_columns_and_coerces_types(key_path: Path) -> None:
    transport = _FakeTransport(
        {"SALES|2026-01-01": _report([_sales_record("01/01/2026")], gzipped=True)}
    )
    batches = list(_connector(transport, key_path).extract("sales", WINDOW))

    batch = batches[0]
    assert batch.schema.equals(SALES_SPEC.schema, check_metadata=False)
    row = batch.to_pylist()[0]
    assert set(row) == set(SALES_SPEC.schema.names)
    for undeclared in ("Promo Code", "Parent Identifier", "End Date", "Provider Country"):
        assert undeclared not in row
    assert row["report_date"] == date(2026, 1, 1)
    assert row["event_date"] == date(2026, 1, 1)
    assert isinstance(row["Units"], float) and row["Units"] == 10.0
    assert row["Developer Proceeds"] == 0.7
    assert row["Customer Price"] == 0.99
    assert row["Title"] == "Example App"


def test_missing_declared_header_column_raises_with_zero_batches(key_path: Path) -> None:
    header = [column for column in SALES_HEADER if column != "Developer Proceeds"]
    body = "\t".join(header) + "\n"
    transport = _FakeTransport({"SALES|2026-01-01": (200, body.encode())})
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="Developer Proceeds") as excinfo:
        batches.extend(_connector(transport, key_path).extract("sales", WINDOW))
    assert batches == []
    assert "sales" in str(excinfo.value)


def test_non_tsv_payload_raises_describing_payload_kind(key_path: Path) -> None:
    body = json.dumps(
        {"errors": [{"status": "500", "title": "Internal Error", "detail": "boom"}]}
    ).encode()
    transport = _FakeTransport({"SALES|2026-01-01": (200, body)})
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="not a tab-separated report") as excinfo:
        batches.extend(_connector(transport, key_path).extract("sales", WINDOW))
    assert batches == []
    assert "sales" in str(excinfo.value)


def test_404_date_alongside_populated_dates_yields_only_populated_rows(key_path: Path) -> None:
    three_day_window = ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 4, tzinfo=UTC),
    )
    transport = _FakeTransport(
        {
            "SALES|2026-01-01": _report([_sales_record("01/01/2026")]),
            "SALES|2026-01-02": (404, b'{"errors":[{"title":"NOT_FOUND","detail":"no report"}]}'),
            "SALES|2026-01-03": _report([_sales_record("01/03/2026")]),
        }
    )
    rows = _emitted(_connector(transport, key_path).extract("sales", three_day_window))
    assert [row["report_date"] for row in rows] == [date(2026, 1, 1), date(2026, 1, 3)]
    assert len(transport.requests) == 4  # the window's end boundary day too


# --- window semantics and emission (3.2) ------------------------------------


def test_boundary_day_fetched_but_excluded_per_half_open_rule(key_path: Path) -> None:
    transport = _FakeTransport(
        {
            "SALES|2026-01-01": _report([_sales_record("01/01/2026")]),
            "SALES|2026-01-02": _report([_sales_record("01/02/2026")]),
            "SALES|2026-01-03": _report([_sales_record("01/03/2026")]),
        }
    )
    rows = _emitted(_connector(transport, key_path).extract("sales", WINDOW))
    assert len(transport.requests) == 3  # end boundary day fetched...
    # ...and excluded by the half-open row filter.
    assert [row["report_date"] for row in rows] == [date(2026, 1, 1), date(2026, 1, 2)]


def test_historical_window_is_independent_of_current_time(key_path: Path) -> None:
    historical = ExtractWindow(
        start=datetime(2025, 6, 1, tzinfo=UTC),
        end=datetime(2025, 6, 2, tzinfo=UTC),
    )
    transport = _FakeTransport({"SALES|2025-06-01": _report([_sales_record("06/01/2025")])})
    rows = _emitted(_connector(transport, key_path).extract("sales", historical))
    assert [row["report_date"] for row in rows] == [date(2025, 6, 1)]


def test_sub_day_window_synthesizes_no_rows(key_path: Path) -> None:
    sub_day = ExtractWindow(
        start=datetime(2026, 1, 1, 6, tzinfo=UTC),
        end=datetime(2026, 1, 1, 7, tzinfo=UTC),
    )
    transport = _FakeTransport({"SALES|2026-01-01": _report([_sales_record("01/01/2026")])})
    batches = list(_connector(transport, key_path).extract("sales", sub_day))
    assert batches == []
    assert len(transport.requests) == 1  # the day is fetched, its row excluded


def test_idempotent_rerun_emits_byte_identical_batches(key_path: Path) -> None:
    def run() -> list[pa.RecordBatch]:
        transport = _FakeTransport(
            {
                "SALES|2026-01-01": _report([_sales_record("01/01/2026")], gzipped=True),
                "SALES|2026-01-02": _report(
                    [
                        _sales_record("01/02/2026", SKU="com.example.app.pro"),
                        _sales_record("01/02/2026"),
                    ]
                ),
            }
        )
        return list(_connector(transport, key_path).extract("sales", WINDOW))

    first, second = run(), run()
    assert len(first) == len(second) > 0
    for left, right in zip(first, second, strict=True):
        assert left.to_pylist() == right.to_pylist()
        assert bytes(left.serialize()) == bytes(right.serialize())


def test_batching_at_batch_rows_two(key_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from balt.connectors.app_store_connect import connector as connector_module

    assert connector_module._BATCH_ROWS == 10_000
    monkeypatch.setattr("balt.connectors.app_store_connect.connector._BATCH_ROWS", 2)
    transport = _FakeTransport(
        {
            "SALES|2026-01-01": _report(
                [
                    _sales_record("01/01/2026", SKU="com.example.app.a"),
                    _sales_record("01/01/2026", SKU="com.example.app.b"),
                    _sales_record("01/01/2026", SKU="com.example.app.c"),
                ]
            )
        }
    )
    batches = list(_connector(transport, key_path).extract("sales", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 1]


def test_order_is_report_date_then_columns_with_nulls_first(key_path: Path) -> None:
    day_one = _tsv(
        SALES_HEADER,
        [
            # NULL CMB must sort before "CMB"; rows arrive in reversed order.
            _sales_record("01/01/2026", SKU="same", Title="Tie", CMB="CMB"),
            _sales_record("01/01/2026", SKU="same", Title="Tie", CMB=""),
        ],
    )
    day_two = _tsv(SALES_HEADER, [_sales_record("01/02/2026", SKU="aaa-earlier-sku")])
    transport = _FakeTransport(
        {
            "SALES|2026-01-01": (200, day_one),
            "SALES|2026-01-02": (200, day_two),
        }
    )
    rows = _emitted(_connector(transport, key_path).extract("sales", WINDOW))
    assert [(row["report_date"], row["SKU"], row["CMB"]) for row in rows] == [
        (date(2026, 1, 1), "same", None),  # NULL before "CMB"
        (date(2026, 1, 1), "same", "CMB"),
        (date(2026, 1, 2), "aaa-earlier-sku", None),  # report_date leads the sort
    ]


# --- stream bindings (3.3) ---------------------------------------------------


def test_each_stream_uses_its_own_filters_and_schema(key_path: Path) -> None:
    transport = _FakeTransport(
        {
            "SALES|2026-01-01": _report([_sales_record("01/01/2026")]),
            "SALES|2026-01-02": _report([_sales_record("01/02/2026")]),
            "SUBSCRIPTION|2026-01-01": _subscription_report([_subscription_record("01/01/2026")]),
            "SUBSCRIPTION|2026-01-02": _subscription_report([_subscription_record("01/02/2026")]),
        }
    )
    connector = _connector(transport, key_path)

    sales_batches = list(connector.extract("sales", WINDOW))
    sales_query = _query(transport, 0)
    assert sales_query["filter[reportType]"] == ["SALES"]
    assert sales_query["filter[reportSubType]"] == ["SUMMARY"]
    assert sales_query["filter[frequency]"] == ["DAILY"]
    assert sales_query["filter[version]"] == ["1_0"]
    for batch in sales_batches:
        assert batch.schema.equals(SALES_SPEC.schema, check_metadata=False)

    subscription_batches = list(connector.extract("subscriptions", WINDOW))
    subscription_index = next(
        index
        for index, request in enumerate(transport.requests)
        if request["query"]["filter[reportType]"] == ["SUBSCRIPTION"]
    )
    subscription_query = _query(transport, subscription_index)
    assert subscription_query["filter[reportType]"] == ["SUBSCRIPTION"]
    assert subscription_query["filter[reportSubType]"] == ["SUMMARY"]
    assert subscription_query["filter[frequency]"] == ["DAILY"]
    assert subscription_query["filter[version]"] == ["1_3"]
    assert subscription_batches
    for batch in subscription_batches:
        assert batch.schema.equals(SUBSCRIPTIONS_SPEC.schema, check_metadata=False)


# --- contract acceptance: the five mandated cases ----------------------------


def test_populated_window_passes_contract(key_path: Path) -> None:
    transport = _FakeTransport(
        {
            "SALES|2026-01-01": _report(
                [_sales_record("01/01/2026"), _sales_record("01/01/2026", SKU="com.example.pro")]
            ),
            "SALES|2026-01-02": _report([_sales_record("01/02/2026")]),
            "SUBSCRIPTION|2026-01-01": _subscription_report([_subscription_record("01/01/2026")]),
            "SUBSCRIPTION|2026-01-02": _subscription_report([_subscription_record("01/02/2026")]),
        }
    )
    counts = assert_connector_contract(_connector(transport, key_path), WINDOW)
    assert counts == {"sales": 3, "subscriptions": 2}


def test_empty_window_yields_valid_zero_row_stream(key_path: Path) -> None:
    transport = _FakeTransport(
        {
            "SALES|2026-01-01": (404, b""),
            "SALES|2026-01-02": (404, b""),
            "SUBSCRIPTION|2026-01-01": (404, b""),
            "SUBSCRIPTION|2026-01-02": (404, b""),
        }
    )
    connector = _connector(transport, key_path)
    reader = as_batch_reader(SALES_SPEC, connector.extract("sales", WINDOW))
    try:
        assert reader.schema.equals(SALES_SPEC.schema, check_metadata=False)
        assert list(reader) == []
    finally:
        reader.close()
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"sales": 0, "subscriptions": 0}


def test_idempotent_rerun_through_contract(key_path: Path) -> None:
    responses = {
        "SALES|2026-01-01": _report([_sales_record("01/01/2026")]),
        "SALES|2026-01-02": _report([_sales_record("01/02/2026")]),
        "SUBSCRIPTION|2026-01-01": _subscription_report([_subscription_record("01/01/2026")]),
        "SUBSCRIPTION|2026-01-02": _subscription_report([_subscription_record("01/02/2026")]),
    }
    first = assert_connector_contract(_connector(_FakeTransport(responses), key_path), WINDOW)
    second = assert_connector_contract(_connector(_FakeTransport(responses), key_path), WINDOW)
    assert first == second == {"sales": 2, "subscriptions": 2}


def test_schema_drift_extra_column_leaves_stream_unchanged(key_path: Path) -> None:
    # Apple appended a brand-new column after the spec was declared.
    header = [*SALES_HEADER, "Brand New Apple Column"]
    record = {**_sales_record("01/01/2026"), "Brand New Apple Column": "surprise"}
    body = ("\n".join(["\t".join(header), "\t".join(record[c] for c in header)]) + "\n").encode()
    transport = _FakeTransport({"SALES|2026-01-01": (200, body)})
    batches = list(_connector(transport, key_path).extract("sales", WINDOW))
    assert batches[0].schema.equals(SALES_SPEC.schema, check_metadata=False)
    assert "Brand New Apple Column" not in batches[0].schema.names
    assert set(batches[0].to_pylist()[0]) == set(SALES_SPEC.schema.names)


def test_empty_non_nullable_value_raises_with_zero_batches(key_path: Path) -> None:
    record = _sales_record("01/01/2026", Units="")
    transport = _FakeTransport({"SALES|2026-01-01": _report([record])})
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=r"stream 'sales'.*Units"):
        batches.extend(_connector(transport, key_path).extract("sales", WINDOW))
    assert batches == []


def test_schema_drift_missing_declared_column_raises_with_zero_batches(key_path: Path) -> None:
    header = [column for column in SALES_HEADER if column != "Customer Price"]
    body = "\t".join(header) + "\n"
    transport = _FakeTransport({"SALES|2026-01-01": (200, body.encode())})
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=r"stream 'sales'.*Customer Price"):
        batches.extend(_connector(transport, key_path).extract("sales", WINDOW))
    assert batches == []
