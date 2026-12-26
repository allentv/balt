"""Unit tests for the X Ads connector: checklist cases + drift scenarios.

HTTP is fully mocked: the fake transport records every request and answers the
discovery and stats endpoints from sanitized inline fixtures (stats arrays are
built to the exact requested bucket count like the real API), so no network or
real credentials are involved.
"""

import json
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import parse_qs, urlparse

import pyarrow as pa
import pytest
from pydantic import ValidationError

from balt.connectors.x_ads import (
    CAMPAIGNS_SPEC,
    PROMOTED_TWEETS_SPEC,
    TransportResponse,
    XAdsConnector,
    XAdsSettings,
)
from balt.contracts import ExtractWindow, StreamSpec, as_batch_reader
from balt.testing import assert_connector_contract

UTC = timezone.utc

ACCESS_TOKEN_ENV = "BALT_X_ADS_ACCESS_TOKEN"
ACCOUNT_ID_ENV = "BALT_X_ADS_ACCOUNT_ID"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 1, 3, tzinfo=UTC),
)

WINDOW_45_DAYS = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 2, 15, tzinfo=UTC),
)

WINDOW_10001_HOURS = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 1, tzinfo=UTC) + timedelta(hours=10_001),
)

_DEFAULT_DISCOVERY: dict[str, list[str]] = {
    "CAMPAIGN": ["c-001", "c-002"],
    "PROMOTED_TWEET": ["t-001"],
}

# Sanitized stats metrics: scalar values repeat across every requested bucket;
# ``video_starts`` is undeclared and must never reach the output.
_DEFAULT_METRICS: dict[str, Any] = {
    "impressions": 100,
    "clicks": 10,
    "engagements": 25,
    "billed_charge_local_micro": 1_234_567,
    "video_starts": 7,
}

_ENTITY_COLUMNS = ["entity_id", "bucket_start", "event_date"]
_METRIC_COLUMNS = ["impressions", "clicks", "engagements", "billed_charge_local_micro"]


def _hours_between(start: str, end: str) -> int:
    start_dt = datetime.fromisoformat(start.replace("Z", "+00:00"))
    end_dt = datetime.fromisoformat(end.replace("Z", "+00:00"))
    return int((end_dt - start_dt).total_seconds() // 3600)


class _FakeTransport:
    """Canned X Ads transport recorded per request, routed by path.

    ``active_entities`` answers with the ids configured per entity type; stats
    responses are built from the requested ``entity_ids`` and bucket count, so
    metric arrays always align to the request like the real API. List-valued
    metrics pass through verbatim (pinning nulls, strings, or misaligned
    lengths), scalar values repeat across buckets. ``raw_body``/``status``/
    ``headers`` short-circuit every response for failure-mode tests, while
    ``stats_body`` overrides only the stats endpoint (leaving discovery valid).
    """

    def __init__(
        self,
        discovery: dict[str, list[str]] | None = None,
        metrics: dict[str, dict[str, Any]] | None = None,
        *,
        default_metrics: dict[str, Any] | None = None,
        status: int = 200,
        headers: dict[str, str] | None = None,
        raw_body: bytes | None = None,
        stats_body: bytes | None = None,
        error: Exception | None = None,
    ) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self._discovery = _DEFAULT_DISCOVERY if discovery is None else discovery
        self._metrics = {} if metrics is None else metrics
        self._default_metrics = _DEFAULT_METRICS if default_metrics is None else default_metrics
        self._status = status
        self._headers = {} if headers is None else headers
        self._raw_body = raw_body
        self._stats_body = stats_body
        self._error = error

    def __call__(self, url: str, headers: Mapping[str, str]) -> TransportResponse:
        self.calls.append((url, dict(headers)))
        if self._error is not None:
            raise self._error
        if self._raw_body is not None:
            return TransportResponse(self._status, self._raw_body, self._headers)
        parsed = urlparse(url)
        query = parse_qs(parsed.query)
        if parsed.path.endswith("/active_entities"):
            entity = query["entity"][0]
            ids = self._discovery.get(entity, [])
            body: Any = {
                "data": [
                    {
                        "entity_id": entity_id,
                        "start_time": query["start_time"][0],
                        "end_time": query["end_time"][0],
                    }
                    for entity_id in ids
                ]
            }
        elif self._stats_body is not None:
            return TransportResponse(self._status, self._stats_body, self._headers)
        else:
            entity_ids = query["entity_ids"][0].split(",")
            buckets = _hours_between(query["start_time"][0], query["end_time"][0])
            body = {"data": [self._stats_entry(entity_id, buckets) for entity_id in entity_ids]}
        return TransportResponse(self._status, json.dumps(body).encode(), self._headers)

    def _stats_entry(self, entity_id: str, buckets: int) -> dict[str, Any]:
        source = self._metrics.get(entity_id, self._default_metrics)
        metrics = {
            key: value if isinstance(value, list) else [value] * buckets
            for key, value in source.items()
        }
        return {
            "id": entity_id,
            "id_data": [{"segment": None, "metrics": metrics}],
            "entity_level": "ignored",  # undeclared entry field: dropped
        }


@pytest.fixture(autouse=True)
def _no_x_ads_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(ACCESS_TOKEN_ENV, raising=False)
    monkeypatch.delenv(ACCOUNT_ID_ENV, raising=False)


def _connector(
    discovery: dict[str, list[str]] | None = None,
    metrics: dict[str, dict[str, Any]] | None = None,
    **transport_kwargs: Any,
) -> XAdsConnector:
    return XAdsConnector(
        access_token="test-token",
        account_id="test-account",
        transport=_FakeTransport(discovery, metrics, **transport_kwargs),
    )


def _rows_of(batches: list[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


def _stats_calls(transport: _FakeTransport) -> list[tuple[str, dict[str, str]]]:
    return [call for call in transport.calls if "/active_entities" not in call[0]]


# --- configuration (task 1.2) ----------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(ACCESS_TOKEN_ENV, "env-token")
    monkeypatch.setenv(ACCOUNT_ID_ENV, "env-account")
    settings = XAdsSettings()
    assert settings.access_token == "env-token"
    assert settings.account_id == "env-account"


def test_settings_missing_environment_raises_validation_error() -> None:
    with pytest.raises(ValidationError) as excinfo:
        XAdsSettings()
    message = str(excinfo.value)
    assert "access_token" in message
    assert "account_id" in message


def test_settings_field_descriptions_name_their_environment_variables() -> None:
    assert ACCESS_TOKEN_ENV in (XAdsSettings.model_fields["access_token"].description or "")
    assert ACCOUNT_ID_ENV in (XAdsSettings.model_fields["account_id"].description or "")


def test_env_credentials_used_when_constructor_omits_them(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(ACCESS_TOKEN_ENV, "env-token")
    monkeypatch.setenv(ACCOUNT_ID_ENV, "env-account")
    transport = _FakeTransport()
    connector = XAdsConnector(transport=transport)
    list(connector.extract("campaigns", WINDOW))
    discovery_url, discovery_headers = transport.calls[0]
    assert discovery_headers["Authorization"] == "Bearer env-token"
    assert "/12/stats/accounts/env-account/active_entities" in discovery_url
    stats_url, stats_headers = _stats_calls(transport)[0]
    assert stats_headers["Authorization"] == "Bearer env-token"
    assert urlparse(stats_url).path == "/12/stats/accounts/env-account"


def test_constructor_credentials_override_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(ACCESS_TOKEN_ENV, "env-token")
    monkeypatch.setenv(ACCOUNT_ID_ENV, "env-account")
    transport = _FakeTransport()
    connector = XAdsConnector(
        access_token="ctor-token", account_id="ctor-account", transport=transport
    )
    list(connector.extract("campaigns", WINDOW))
    url, headers = transport.calls[0]
    assert headers["Authorization"] == "Bearer ctor-token"
    assert "/12/stats/accounts/ctor-account/" in url


def test_missing_access_token_names_environment_variable() -> None:
    connector = XAdsConnector(account_id="acct", transport=_FakeTransport())
    with pytest.raises(ValueError, match=ACCESS_TOKEN_ENV):
        connector.extract("campaigns", WINDOW)


def test_missing_account_id_names_environment_variable() -> None:
    connector = XAdsConnector(access_token="token", transport=_FakeTransport())
    with pytest.raises(ValueError, match=ACCOUNT_ID_ENV):
        connector.extract("campaigns", WINDOW)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError) as excinfo:
        _connector().extract("spend", WINDOW)
    message = str(excinfo.value)
    assert "unknown stream" in message
    for name in ("campaigns", "promoted_tweets"):
        assert name in message


# --- package layout (task 1.1) ---------------------------------------------


def test_streams_declare_fixed_utc_schemas_and_partitioning() -> None:
    specs = _connector().streams()
    assert specs == (CAMPAIGNS_SPEC, PROMOTED_TWEETS_SPEC)
    assert [spec.name for spec in specs] == ["campaigns", "promoted_tweets"]
    for spec in specs:
        assert spec.partition_by == ("event_date",)
        assert spec.write_mode == "overwrite_partition"
        assert spec.schema.names == _ENTITY_COLUMNS + _METRIC_COLUMNS
        for field in spec.schema:
            if pa.types.is_timestamp(field.type):
                assert field.type.tz == "UTC"
            if field.name in _METRIC_COLUMNS:
                assert pa.types.is_int64(field.type)
                assert field.nullable


def test_stream_spec_construction_rejects_non_utc_timestamps() -> None:
    with pytest.raises(ValueError, match="must use tz='UTC'"):
        StreamSpec(
            name="naive_tz",
            schema=pa.schema([pa.field("event_ts", pa.timestamp("us", tz="Europe/Paris"))]),
        )


# --- request construction (task 2.1) ----------------------------------------


def test_stats_request_url_auth_and_window_parameters() -> None:
    transport = _FakeTransport()
    connector = XAdsConnector(
        access_token="test-token", account_id="test-account", transport=transport
    )
    list(connector.extract("campaigns", WINDOW))
    stats = _stats_calls(transport)
    assert len(stats) == 1
    url, headers = stats[0]
    parsed = urlparse(url)
    assert parsed.scheme == "https"
    assert parsed.netloc == "ads-api.x.com"
    assert parsed.path == "/12/stats/accounts/test-account"
    query = parse_qs(parsed.query)
    assert query["entity"] == ["CAMPAIGN"]
    assert query["entity_ids"] == ["c-001,c-002"]
    assert query["start_time"] == ["2026-01-01T00:00:00Z"]
    assert query["end_time"] == ["2026-01-01T03:00:00Z"]
    assert query["granularity"] == ["HOUR"]
    assert query["metric_groups"] == ["ENGAGEMENT,BILLING"]
    assert query["placement"] == ["ALL_ON_TWITTER"]
    assert headers["Authorization"] == "Bearer test-token"


def test_discovery_request_targets_active_entities_with_same_window() -> None:
    transport = _FakeTransport()
    connector = XAdsConnector(
        access_token="test-token", account_id="test-account", transport=transport
    )
    list(connector.extract("promoted_tweets", WINDOW))
    url, headers = transport.calls[0]
    parsed = urlparse(url)
    assert parsed.path == "/12/stats/accounts/test-account/active_entities"
    query = parse_qs(parsed.query)
    assert query["entity"] == ["PROMOTED_TWEET"]
    assert query["start_time"] == ["2026-01-01T00:00:00Z"]
    assert query["end_time"] == ["2026-01-01T03:00:00Z"]
    assert "entity_ids" not in query
    assert "granularity" not in query
    assert headers["Authorization"] == "Bearer test-token"


# --- window semantics, tiling, and discovery (task 2.2) ---------------------


def test_half_open_window_keeps_only_buckets_starting_inside() -> None:
    # Request bounds snap outward to [13:00, 16:00) -> buckets 13:00, 14:00,
    # 15:00; the client-side filter must then keep only start <= bucket < end.
    window = ExtractWindow(
        start=datetime(2026, 1, 1, 13, 30, tzinfo=UTC),
        end=datetime(2026, 1, 1, 15, 30, tzinfo=UTC),
    )
    transport = _FakeTransport({"CAMPAIGN": ["c-001"]})
    connector = XAdsConnector(
        access_token="test-token", account_id="test-account", transport=transport
    )
    rows = _rows_of(list(connector.extract("campaigns", window)))
    url, _headers = _stats_calls(transport)[0]
    query = parse_qs(urlparse(url).query)
    assert query["start_time"] == ["2026-01-01T13:00:00Z"]
    assert query["end_time"] == ["2026-01-01T16:00:00Z"]
    assert [row["bucket_start"] for row in rows] == [
        datetime(2026, 1, 1, 14, tzinfo=UTC),
        datetime(2026, 1, 1, 15, tzinfo=UTC),
    ]


def test_day_aligned_window_covers_exactly_its_hours() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 2, tzinfo=UTC),
    )
    transport = _FakeTransport({"CAMPAIGN": ["c-001"]})
    connector = XAdsConnector(
        access_token="test-token", account_id="test-account", transport=transport
    )
    rows = _rows_of(list(connector.extract("campaigns", window)))
    url, _headers = _stats_calls(transport)[0]
    query = parse_qs(urlparse(url).query)
    assert query["start_time"] == ["2026-01-01T00:00:00Z"]
    assert query["end_time"] == ["2026-01-02T00:00:00Z"]
    assert len(rows) == 24
    assert rows[0]["bucket_start"] == datetime(2026, 1, 1, 0, tzinfo=UTC)
    assert rows[-1]["bucket_start"] == datetime(2026, 1, 1, 23, tzinfo=UTC)


def test_historical_window_is_independent_of_current_time() -> None:
    window = ExtractWindow(
        start=datetime(2025, 6, 15, 4, 30, tzinfo=UTC),
        end=datetime(2025, 6, 15, 6, tzinfo=UTC),
    )
    transport = _FakeTransport({"CAMPAIGN": ["c-001"]})
    connector = XAdsConnector(
        access_token="test-token", account_id="test-account", transport=transport
    )
    rows = _rows_of(list(connector.extract("campaigns", window)))
    url, _headers = _stats_calls(transport)[0]
    query = parse_qs(urlparse(url).query)
    assert query["start_time"] == ["2025-06-15T04:00:00Z"]
    assert query["end_time"] == ["2025-06-15T06:00:00Z"]
    assert [row["bucket_start"] for row in rows] == [
        datetime(2025, 6, 15, 5, tzinfo=UTC),
    ]


def test_forty_five_day_window_tiles_sub_windows_exactly() -> None:
    transport = _FakeTransport({"CAMPAIGN": ["c-001"]})
    connector = XAdsConnector(
        access_token="test-token", account_id="test-account", transport=transport
    )
    rows = _rows_of(list(connector.extract("campaigns", WINDOW_45_DAYS)))

    bounds: list[tuple[datetime, datetime]] = []
    for url, _headers in _stats_calls(transport):
        query = parse_qs(urlparse(url).query)
        bounds.append(
            (
                datetime.fromisoformat(query["start_time"][0].replace("Z", "+00:00")),
                datetime.fromisoformat(query["end_time"][0].replace("Z", "+00:00")),
            )
        )
    assert len(bounds) >= 2
    # each sub-window respects the 7-day cap and they tile [start, end) exactly
    for start, end in bounds:
        assert end - start <= timedelta(days=7)
    assert bounds[0][0] == WINDOW_45_DAYS.start
    assert bounds[-1][1] == WINDOW_45_DAYS.end
    assert all(bounds[i][1] == bounds[i + 1][0] for i in range(len(bounds) - 1))
    # every bucket is emitted exactly once, in bucket-start order
    bucket_starts = [row["bucket_start"] for row in rows]
    assert len(bucket_starts) == 45 * 24
    assert len(set(bucket_starts)) == len(bucket_starts)
    assert bucket_starts == sorted(bucket_starts)
    assert bucket_starts[0] == WINDOW_45_DAYS.start
    assert bucket_starts[-1] == WINDOW_45_DAYS.end - timedelta(hours=1)


def test_discovery_ids_chunked_at_twenty_per_stats_request() -> None:
    ids = [f"c-{index:03d}" for index in range(45)]
    transport = _FakeTransport({"CAMPAIGN": list(reversed(ids))})
    connector = XAdsConnector(
        access_token="test-token", account_id="test-account", transport=transport
    )
    rows = _rows_of(list(connector.extract("campaigns", WINDOW)))
    stats = _stats_calls(transport)
    chunks: list[list[str]] = []
    for url, _headers in stats:
        query = parse_qs(urlparse(url).query)
        chunk = query["entity_ids"][0].split(",")
        assert len(chunk) <= 20
        assert chunk == sorted(chunk)
        chunks.append(chunk)
    assert [len(chunk) for chunk in chunks] == [20, 20, 5]
    assert [entity_id for chunk in chunks for entity_id in chunk] == ids
    assert {row["entity_id"] for row in rows} == set(ids)


def test_empty_discovery_yields_valid_zero_row_stream() -> None:
    transport = _FakeTransport({"CAMPAIGN": [], "PROMOTED_TWEET": []})
    connector = XAdsConnector(
        access_token="test-token", account_id="test-account", transport=transport
    )
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"campaigns": 0, "promoted_tweets": 0}
    # no stats request was issued at all
    assert _stats_calls(transport) == []
    reader = as_batch_reader(CAMPAIGNS_SPEC, connector.extract("campaigns", WINDOW))
    try:
        assert reader.schema.equals(CAMPAIGNS_SPEC.schema, check_metadata=False)
        assert list(reader) == []
    finally:
        reader.close()


# --- spec-driven parsing, ordering, batching (task 2.3) ---------------------


def test_string_metrics_convert_to_declared_int64() -> None:
    metrics = {
        "c-001": {
            "impressions": ["10", "20", "30"],
            "clicks": "10",
            "engagements": ["25", "26", "27"],
            "billed_charge_local_micro": "1234567",
        }
    }
    rows = _rows_of(list(_connector({"CAMPAIGN": ["c-001"]}, metrics).extract(
        "campaigns", WINDOW
    )))
    assert [row["impressions"] for row in rows] == [10, 20, 30]
    assert all(isinstance(row["impressions"], int) for row in rows)
    assert rows[0]["clicks"] == 10
    assert rows[0]["billed_charge_local_micro"] == 1234567


def test_null_metric_values_emit_null() -> None:
    metrics = {
        "c-001": {
            "impressions": [10, 20, 30],
            "clicks": [None, 5, None],
            "engagements": 25,
            "billed_charge_local_micro": 1_234_567,
        }
    }
    rows = _rows_of(list(_connector({"CAMPAIGN": ["c-001"]}, metrics).extract(
        "campaigns", WINDOW
    )))
    assert [row["clicks"] for row in rows] == [None, 5, None]


def test_misaligned_metric_array_raises_with_zero_batches() -> None:
    metrics = {"c-001": {**_DEFAULT_METRICS, "impressions": [1, 2]}}  # window needs 3
    connector = _connector({"CAMPAIGN": ["c-001"]}, metrics)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in connector.extract("campaigns", WINDOW):
            emitted.append(batch)
    message = str(excinfo.value)
    assert "misaligned" in message
    assert "campaigns" in message
    assert "impressions" in message
    assert emitted == []


def test_extra_response_fields_absent_from_output() -> None:
    connector = _connector()
    batches = list(connector.extract("campaigns", WINDOW))
    assert batches
    for batch in batches:
        assert batch.schema.equals(CAMPAIGNS_SPEC.schema, check_metadata=False)
        for row in batch.to_pylist():
            assert list(row) == CAMPAIGNS_SPEC.schema.names
            assert "video_starts" not in row
            assert "entity_level" not in row


def test_rows_sorted_by_entity_then_bucket_and_batched_at_ten_thousand() -> None:
    transport = _FakeTransport({"CAMPAIGN": ["c-002", "c-001"]})
    connector = XAdsConnector(
        access_token="test-token", account_id="test-account", transport=transport
    )
    batches = list(connector.extract("campaigns", WINDOW_10001_HOURS))
    assert [batch.num_rows for batch in batches] == [10_000, 10_000, 2]
    for batch in batches:
        assert batch.schema.equals(CAMPAIGNS_SPEC.schema, check_metadata=False)
    rows = _rows_of(batches)
    assert len(rows) == 20_002
    keys = [(row["entity_id"], row["bucket_start"]) for row in rows]
    assert keys == sorted(keys)
    assert rows[0]["entity_id"] == "c-001"
    assert rows[10_001]["entity_id"] == "c-002"
    assert rows[10_000]["entity_id"] == "c-001"
    assert rows[0]["bucket_start"] == WINDOW_10001_HOURS.start
    assert rows[-1]["bucket_start"] == WINDOW_10001_HOURS.end - timedelta(hours=1)


# --- failure translation (task 3.1) -----------------------------------------


@pytest.mark.parametrize(
    ("status", "headers", "raw_body", "error", "expected", "patterns"),
    [
        (
            403,
            {},
            b'{"errors":[{"code":403,"message":"Unauthorized: token revoked"}]}',
            None,
            PermissionError,
            ("403", "Unauthorized: token revoked", "active_entities"),
        ),
        (
            400,
            {},
            b'{"errors":[{"message":"start_time must be a whole hour"}]}',
            None,
            ValueError,
            ("400", "start_time must be a whole hour", "stats/accounts"),
        ),
        (
            429,
            {"x-rate-limit-reset": "1767225600"},
            b"rate limited",
            None,
            ConnectionError,
            ("429", "x-rate-limit-reset: 1767225600"),
        ),
        (
            503,
            {"retry-after": "120"},
            b"service unavailable",
            None,
            ConnectionError,
            ("503", "120", "stats/accounts"),
        ),
        (
            400,
            {},
            b"<html>bad request</html>",
            None,
            ConnectionError,
            ("400", "<html>bad request</html>", "stats/accounts"),
        ),
        (
            401,
            {},
            b'{"detail":"expired"}',
            None,
            PermissionError,
            ("401", "BALT_X_ADS_ACCESS_TOKEN"),
        ),
        (200, {}, b"<html>not json</html>", None, ValueError, ("JSON", "stats/accounts")),
        (200, {}, b'["unexpected", "shape"]', None, ValueError, ("JSON object",)),
        (
            200,
            {},
            None,
            OSError("connection reset by peer"),
            ConnectionError,
            ("connection reset", "stats/accounts"),
        ),
        (
            200,
            {},
            None,
            None,
            ValueError,
            ("campaigns", "'data' list"),
        ),
    ],
)
def test_failure_modes_raise_actionable_errors_with_zero_batches(
    status: int,
    headers: dict[str, str],
    raw_body: bytes | None,
    error: Exception | None,
    expected: type[Exception],
    patterns: tuple[str, ...],
) -> None:
    kwargs: dict[str, Any] = {"status": status, "headers": headers, "error": error}
    if raw_body is not None:
        kwargs["raw_body"] = raw_body
    if status == 200 and raw_body is None and error is None:
        kwargs["stats_body"] = b'{"data": "not a list"}'  # discovery stays valid
    transport = _FakeTransport(**kwargs)
    connector = XAdsConnector(
        access_token="test-token", account_id="test-account", transport=transport
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(expected) as excinfo:
        for batch in connector.extract("campaigns", WINDOW):
            emitted.append(batch)
    message = str(excinfo.value)
    for pattern in patterns:
        assert pattern in message
    if error is not None:
        assert isinstance(excinfo.value.__cause__, OSError)
    assert emitted == []


# --- contract acceptance (tasks 4.1-4.4) ------------------------------------


def test_populated_window_passes_contract() -> None:
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"campaigns": 6, "promoted_tweets": 3}


def test_idempotent_rerun_emits_identical_batches() -> None:
    connector = _connector()

    def batches_by_stream(connector: XAdsConnector) -> dict[str, list[list[dict[str, Any]]]]:
        return {
            spec.name: [batch.to_pylist() for batch in connector.extract(spec.name, WINDOW)]
            for spec in connector.streams()
        }

    assert batches_by_stream(connector) == batches_by_stream(connector)


def test_undeclared_metric_added_to_response_leaves_stream_unchanged() -> None:
    drifted = {**_DEFAULT_METRICS, "brand_new_metric": 42}
    metrics = {entity_id: drifted for entity_id in ("c-001", "c-002", "t-001")}
    connector = _connector(metrics=metrics)
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"campaigns": 6, "promoted_tweets": 3}
    for spec in connector.streams():
        assert spec.schema.names == _ENTITY_COLUMNS + _METRIC_COLUMNS
        assert "brand_new_metric" not in spec.schema.names


def test_declared_metric_missing_raises_with_zero_batches() -> None:
    incomplete = {
        key: value
        for key, value in _DEFAULT_METRICS.items()
        if key != "clicks"
    }
    connector = _connector({"CAMPAIGN": ["c-001"]}, {"c-001": incomplete})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in connector.extract("campaigns", WINDOW):
            emitted.append(batch)
    message = str(excinfo.value)
    assert "campaigns" in message
    assert "clicks" in message
    assert emitted == []
