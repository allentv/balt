"""Unit tests for the YouTube Analytics connector: checklist cases + drift scenarios.

All HTTP is faked through the ``transport=`` seam: sanitized inline JSON
report fixtures and canned ``(status, body)`` pairs, no network, no real
credentials.
"""

import json
from collections.abc import Mapping
from datetime import UTC, date, datetime
from typing import Any
from urllib.error import URLError
from urllib.parse import parse_qs, urlsplit

import pyarrow as pa
import pytest

from balt.connectors.youtube_analytics import (
    DAILY_SPEC,
    VIDEO_DAILY_SPEC,
    YouTubeAnalyticsApiError,
    YouTubeAnalyticsConnector,
    YouTubeAnalyticsSettings,
)
from balt.contracts import ExtractWindow, as_batch_reader
from balt.testing import assert_connector_contract

TOKEN = "test-access-token"
CHANNEL = "UCxxxxxxxxxxxxxxxxxxxxxx"
ENDPOINT = "https://youtubeanalytics.googleapis.com/v2/reports"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 3, tzinfo=UTC),
)

METRICS = ["views", "likes", "estimatedMinutesWatched", "subscribersGained", "subscribersLost"]
DAILY_HEADERS = ["day", *METRICS]
VIDEO_HEADERS = ["day", "video", *METRICS]

_DATA_TYPES = {
    "day": "STRING",
    "video": "STRING",
    "views": "INTEGER",
    "likes": "INTEGER",
    "estimatedMinutesWatched": "FLOAT",
    "subscribersGained": "INTEGER",
    "subscribersLost": "INTEGER",
}


def _report_body(headers: list[str], rows: list[list[Any]] | None) -> bytes:
    """One sanitized ``reports.query`` JSON body; ``rows=None`` omits the element."""
    body: dict[str, Any] = {
        "kind": "youtubeAnalytics#resultTable",
        "columnHeaders": [
            {
                "name": name,
                "dataType": _DATA_TYPES.get(name, "STRING"),
                "columnType": "DIMENSION" if name in ("day", "video") else "METRIC",
            }
            for name in headers
        ],
    }
    if rows is not None:
        body["rows"] = rows
    return json.dumps(body).encode()


def _daily_values(day: str, **overrides: Any) -> dict[str, Any]:
    values: dict[str, Any] = {
        "day": day,
        "views": 100,
        "likes": 4,
        "estimatedMinutesWatched": 42.5,
        "subscribersGained": 2,
        "subscribersLost": 1,
    }
    values.update(overrides)
    return values


def _video_values(day: str, video: str, **overrides: Any) -> dict[str, Any]:
    return _daily_values(day, video=video, **overrides)


def _row(values: dict[str, Any], headers: list[str]) -> list[Any]:
    return [values[header] for header in headers]


class _FakeTransport:
    """Records every request and replays canned ``(status, body)`` pairs in order.

    With no canned pages it answers an empty report (``columnHeaders`` for the
    requested dimensions, no data rows) for each call.
    """

    def __init__(self, pages: list[tuple[int, bytes] | Exception] | None = None) -> None:
        self.requests: list[dict[str, Any]] = []
        self._pages = list(pages) if pages is not None else None

    def __call__(self, url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        self.requests.append({"url": url, "headers": dict(headers)})
        if self._pages is None:
            dimensions = parse_qs(urlsplit(url).query)["dimensions"][0].split(",")
            return 200, _report_body([*dimensions, *METRICS], [])
        if not self._pages:
            raise AssertionError(f"unexpected reports request: {url}")
        page = self._pages.pop(0)
        if isinstance(page, Exception):
            raise page
        return page


def _connector(transport: _FakeTransport | None = None, **kwargs: Any) -> YouTubeAnalyticsConnector:
    kwargs.setdefault("access_token", TOKEN)
    kwargs["transport"] = transport if transport is not None else _FakeTransport()
    return YouTubeAnalyticsConnector(**kwargs)


def _query(transport: _FakeTransport, index: int = 0) -> dict[str, list[str]]:
    return parse_qs(urlsplit(transport.requests[index]["url"]).query)


def _emitted(batches: list[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_youtube_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for variable in ("BALT_YOUTUBE_ANALYTICS_ACCESS_TOKEN", "BALT_YOUTUBE_ANALYTICS_CHANNEL_ID"):
        monkeypatch.delenv(variable, raising=False)


# --- configuration and streams (1.2) ----------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_YOUTUBE_ANALYTICS_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_YOUTUBE_ANALYTICS_CHANNEL_ID", "UCenv")
    settings = YouTubeAnalyticsSettings()  # no connector arguments involved
    assert settings.access_token == "env-token"
    assert settings.channel_id == "UCenv"
    for field_name, env_var in (
        ("access_token", "BALT_YOUTUBE_ANALYTICS_ACCESS_TOKEN"),
        ("channel_id", "BALT_YOUTUBE_ANALYTICS_CHANNEL_ID"),
    ):
        description = YouTubeAnalyticsSettings.model_fields[field_name].description
        assert description is not None
        assert env_var in description


def test_env_credentials_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_YOUTUBE_ANALYTICS_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_YOUTUBE_ANALYTICS_CHANNEL_ID", "UCenv")
    transport = _FakeTransport()
    list(YouTubeAnalyticsConnector(transport=transport).extract("daily", WINDOW))
    request = transport.requests[0]
    assert request["url"].startswith(f"{ENDPOINT}?")
    assert request["headers"]["Authorization"] == "Bearer env-token"
    assert _query(transport)["ids"] == ["channel==UCenv"]


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_YOUTUBE_ANALYTICS_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_YOUTUBE_ANALYTICS_CHANNEL_ID", "UCenv")
    transport = _FakeTransport()
    list(_connector(channel_id=CHANNEL, transport=transport).extract("daily", WINDOW))
    request = transport.requests[0]
    assert request["headers"]["Authorization"] == f"Bearer {TOKEN}"
    assert _query(transport)["ids"] == [f"channel=={CHANNEL}"]


def test_missing_access_token_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_YOUTUBE_ANALYTICS_ACCESS_TOKEN"):
        _connector(access_token=None).extract("daily", WINDOW)


def test_default_ids_is_channel_mine() -> None:
    transport = _FakeTransport()
    list(_connector(transport=transport).extract("daily", WINDOW))
    assert _query(transport)["ids"] == ["channel==MINE"]


def test_streams_declares_both_specs() -> None:
    assert _connector().streams() == (DAILY_SPEC, VIDEO_DAILY_SPEC)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'daily'" in str(excinfo.value)
    assert "'video_daily'" in str(excinfo.value)


# --- request construction (2.1) ---------------------------------------------


def test_request_carries_endpoint_auth_and_window_bounds() -> None:
    transport = _FakeTransport()
    list(_connector(transport=transport).extract("daily", WINDOW))
    request = transport.requests[0]
    assert request["url"].startswith(f"{ENDPOINT}?")
    assert request["headers"]["Authorization"] == f"Bearer {TOKEN}"
    query = _query(transport)
    assert query["ids"] == ["channel==MINE"]
    assert query["startDate"] == ["2026-01-01"]
    assert query["endDate"] == ["2026-01-03"]
    assert query["sort"] == ["day"]


def test_request_dates_come_from_a_historical_window_not_the_wall_clock() -> None:
    window = ExtractWindow(
        start=datetime(2025, 3, 10, tzinfo=UTC),
        end=datetime(2025, 3, 12, 6, tzinfo=UTC),
    )
    transport = _FakeTransport()
    list(_connector(transport=transport).extract("daily", window))
    query = _query(transport)
    assert query["startDate"] == ["2025-03-10"]
    assert query["endDate"] == ["2025-03-12"]


def test_each_stream_selects_its_dimensions_and_metrics() -> None:
    transport = _FakeTransport()
    connector = _connector(transport=transport)
    list(connector.extract("daily", WINDOW))
    daily_query = _query(transport, 0)
    assert daily_query["dimensions"] == ["day"]
    assert daily_query["metrics"] == [",".join(METRICS)]
    list(connector.extract("video_daily", WINDOW))
    video_query = _query(transport, 1)
    assert video_query["dimensions"] == ["day,video"]
    assert video_query["metrics"] == [",".join(METRICS)]


# --- window semantics + projection (2.2) ------------------------------------


def test_boundary_days_kept_per_half_open_window() -> None:
    rows = [
        _row(_daily_values("2026-01-03"), DAILY_HEADERS),  # end day: fetched, then dropped
        _row(_daily_values("2025-12-31"), DAILY_HEADERS),  # before startDate: dropped
        _row(_daily_values("2026-01-02"), DAILY_HEADERS),
        _row(_daily_values("2026-01-01"), DAILY_HEADERS),
    ]
    transport = _FakeTransport([(200, _report_body(DAILY_HEADERS, rows))])
    emitted = _emitted(list(_connector(transport).extract("daily", WINDOW)))
    assert [row["day"] for row in emitted] == [
        datetime(2026, 1, 1, tzinfo=UTC),
        datetime(2026, 1, 2, tzinfo=UTC),
    ]
    # The request bounds are inclusive dates derived from the window.
    assert _query(transport)["endDate"] == ["2026-01-03"]


def test_sub_day_window_emits_no_partial_day_row() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, 10, tzinfo=UTC),
        end=datetime(2026, 1, 1, 12, tzinfo=UTC),
    )
    rows = [_row(_daily_values("2026-01-01"), DAILY_HEADERS)]
    transport = _FakeTransport([(200, _report_body(DAILY_HEADERS, rows))])
    batches = list(_connector(transport).extract("daily", window))
    assert batches == []
    # The inclusive query still asks for that day; the client-side filter drops it.
    query = _query(transport)
    assert query["startDate"] == ["2026-01-01"]
    assert query["endDate"] == ["2026-01-01"]


def test_metric_values_coerce_to_declared_types_and_derive_event_date() -> None:
    rows = [_row(_daily_values("2026-01-01"), DAILY_HEADERS)]
    transport = _FakeTransport([(200, _report_body(DAILY_HEADERS, rows))])
    row = _emitted(list(_connector(transport).extract("daily", WINDOW)))[0]
    assert row["day"] == datetime(2026, 1, 1, tzinfo=UTC)
    assert row["event_date"] == date(2026, 1, 1)
    assert row["views"] == 100 and isinstance(row["views"], int)
    assert row["likes"] == 4 and isinstance(row["likes"], int)
    assert row["estimated_minutes_watched"] == 42.5
    assert isinstance(row["estimated_minutes_watched"], float)
    assert row["subscribers_gained"] == 2 and isinstance(row["subscribers_gained"], int)
    assert row["subscribers_lost"] == 1 and isinstance(row["subscribers_lost"], int)


def test_row_shorter_than_column_headers_raises_with_zero_batches() -> None:
    rows = [_row(_daily_values("2026-01-01"), DAILY_HEADERS)[:-1]]
    transport = _FakeTransport([(200, _report_body(DAILY_HEADERS, rows))])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=r"row 0 has 5 values, expected 6"):
        emitted.extend(_connector(transport).extract("daily", WINDOW))
    assert emitted == []


# --- ordering and batching (2.3) --------------------------------------------


def test_daily_rows_sorted_by_day_under_shuffled_response() -> None:
    rows = [
        _row(_daily_values("2026-01-02"), DAILY_HEADERS),
        _row(_daily_values("2026-01-01"), DAILY_HEADERS),
    ]
    transport = _FakeTransport([(200, _report_body(DAILY_HEADERS, rows))])
    emitted = _emitted(list(_connector(transport).extract("daily", WINDOW)))
    assert [row["day"] for row in emitted] == [
        datetime(2026, 1, 1, tzinfo=UTC),
        datetime(2026, 1, 2, tzinfo=UTC),
    ]


def test_video_daily_sorted_by_day_then_video() -> None:
    rows = [
        _row(_video_values("2026-01-02", "vid-b"), VIDEO_HEADERS),
        _row(_video_values("2026-01-01", "vid-c"), VIDEO_HEADERS),
        _row(_video_values("2026-01-01", "vid-a"), VIDEO_HEADERS),
        _row(_video_values("2026-01-02", "vid-a"), VIDEO_HEADERS),
    ]
    transport = _FakeTransport([(200, _report_body(VIDEO_HEADERS, rows))])
    emitted = _emitted(list(_connector(transport).extract("video_daily", WINDOW)))
    assert [(row["day"], row["video"]) for row in emitted] == [
        (datetime(2026, 1, 1, tzinfo=UTC), "vid-a"),
        (datetime(2026, 1, 1, tzinfo=UTC), "vid-c"),
        (datetime(2026, 1, 2, tzinfo=UTC), "vid-a"),
        (datetime(2026, 1, 2, tzinfo=UTC), "vid-b"),
    ]


def test_batching_splits_at_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.youtube_analytics.connector._BATCH_ROWS", 2)
    rows = [_row(_video_values("2026-01-01", f"vid-{index}"), VIDEO_HEADERS) for index in range(5)]
    transport = _FakeTransport([(200, _report_body(VIDEO_HEADERS, rows))])
    batches = list(_connector(transport).extract("video_daily", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]


# --- failure translation (3.1) ----------------------------------------------


def test_error_envelope_raises_with_code_message_and_reason() -> None:
    body = json.dumps(
        {
            "error": {
                "code": 401,
                "message": "Request had invalid authentication credentials.",
                "errors": [
                    {
                        "domain": "global",
                        "reason": "authError",
                        "message": "Invalid Credentials",
                    }
                ],
            }
        }
    ).encode()
    transport = _FakeTransport([(401, body)])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(YouTubeAnalyticsApiError) as excinfo:
        emitted.extend(_connector(transport).extract("daily", WINDOW))
    message = str(excinfo.value)
    assert "401" in message
    assert "Request had invalid authentication credentials." in message
    assert "authError" in message
    assert emitted == []


def test_http_failure_raises_with_status_endpoint_and_body_snippet() -> None:
    transport = _FakeTransport([(500, b"  Internal   Server Error  ")])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        emitted.extend(_connector(transport).extract("daily", WINDOW))
    message = str(excinfo.value)
    assert "HTTP 500" in message
    assert ENDPOINT in message
    assert "Internal Server Error" in message
    assert emitted == []


def test_http_401_without_error_envelope_raises_permission_error() -> None:
    transport = _FakeTransport([(401, b"Forbidden")])
    with pytest.raises(PermissionError, match="HTTP 401"):
        list(_connector(transport).extract("daily", WINDOW))


def test_malformed_json_raises_value_error() -> None:
    transport = _FakeTransport([(200, b"<html>gateway error</html>")])
    with pytest.raises(ValueError, match="not valid JSON"):
        list(_connector(transport).extract("daily", WINDOW))


def test_body_without_column_headers_raises_parse_error() -> None:
    transport = _FakeTransport([(200, b'"just a string"')])
    with pytest.raises(ValueError, match="columnHeaders"):
        list(_connector(transport).extract("daily", WINDOW))


def test_connection_failure_raises_connection_error() -> None:
    transport = _FakeTransport([URLError("dns failure")])
    with pytest.raises(ConnectionError, match="could not be reached"):
        list(_connector(transport).extract("daily", WINDOW))


# --- contract acceptance (4.1-4.4) ------------------------------------------


def test_1_populated_window_matches_spec() -> None:
    """Case 1 — populated window matching spec.schema for both streams."""
    daily_rows = [
        _row(_daily_values("2026-01-02"), DAILY_HEADERS),
        _row(_daily_values("2026-01-01"), DAILY_HEADERS),
    ]
    video_rows = [
        _row(_video_values("2026-01-01", "vid-0001"), VIDEO_HEADERS),
        _row(_video_values("2026-01-02", "vid-0002"), VIDEO_HEADERS),
    ]
    transport = _FakeTransport(
        [
            (200, _report_body(DAILY_HEADERS, daily_rows)),
            (200, _report_body(VIDEO_HEADERS, video_rows)),
        ]
    )
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"daily": len(daily_rows), "video_daily": len(video_rows)}


@pytest.mark.parametrize(
    ("stream", "rows"),
    [
        ("daily", None),  # the API omits `rows` entirely when no data is processed
        ("daily", []),
        ("video_daily", None),
        ("video_daily", []),
    ],
)
def test_2_empty_window_yields_valid_zero_row_stream(
    stream: str, rows: list[list[Any]] | None
) -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    spec = DAILY_SPEC if stream == "daily" else VIDEO_DAILY_SPEC
    headers = DAILY_HEADERS if stream == "daily" else VIDEO_HEADERS
    body = _report_body(headers, rows)
    transport = _FakeTransport([(200, body), (200, body)])
    connector = _connector(transport)
    assert list(connector.extract(stream, WINDOW)) == []
    reader = as_batch_reader(spec, connector.extract(stream, WINDOW))
    try:
        assert reader.schema.equals(spec.schema, check_metadata=False)
        assert list(reader) == []
    finally:
        reader.close()


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    rows = [
        _row(_daily_values("2026-01-02"), DAILY_HEADERS),
        _row(_daily_values("2026-01-01"), DAILY_HEADERS),
    ]
    body = _report_body(DAILY_HEADERS, rows)
    transport = _FakeTransport([(200, body), (200, body)])
    connector = _connector(transport)
    first = list(connector.extract("daily", WINDOW))
    second = list(connector.extract("daily", WINDOW))
    assert len(first) == len(second)
    for left, right in zip(first, second, strict=True):
        assert left.schema.equals(right.schema, check_metadata=False)
        assert left.to_pylist() == right.to_pylist()


@pytest.mark.parametrize(
    ("status", "body", "error", "needle"),
    [
        (200, b"<html>not json</html>", ValueError, "not valid JSON"),
        (
            401,
            json.dumps(
                {"error": {"code": 401, "message": "Invalid authentication credentials."}}
            ).encode(),
            YouTubeAnalyticsApiError,
            "Invalid authentication credentials.",
        ),
        (500, b"Internal Server Error", RuntimeError, "HTTP 500"),
    ],
)
def test_4_error_handling_raises_with_zero_batches(
    status: int, body: bytes, error: type[Exception], needle: str
) -> None:
    """Case 4 — error handling: a failed payload emits zero batches."""
    transport = _FakeTransport([(status, body)])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(error, match=needle):
        emitted.extend(_connector(transport).extract("daily", WINDOW))
    assert emitted == []


def test_5_schema_drift_added_column_leaves_stream_unchanged() -> None:
    """Case 5a — a source column added after the spec was declared never widens it."""
    headers = [*DAILY_HEADERS, "annotations"]
    values = _daily_values("2026-01-01", annotations="ignored")
    transport = _FakeTransport([(200, _report_body(headers, [_row(values, headers)]))])
    batches = list(_connector(transport).extract("daily", WINDOW))
    assert batches[0].schema.equals(DAILY_SPEC.schema, check_metadata=False)
    assert "annotations" not in batches[0].schema.names
    assert set(batches[0].to_pylist()[0]) == set(DAILY_SPEC.schema.names)


def test_5_schema_drift_missing_declared_column_raises_with_zero_batches() -> None:
    """Case 5b — a declared column missing from the source raises, never NULL-fills."""
    headers = [name for name in DAILY_HEADERS if name != "estimatedMinutesWatched"]
    rows = [_row(_daily_values("2026-01-01"), headers)]
    transport = _FakeTransport([(200, _report_body(headers, rows))])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        emitted.extend(_connector(transport).extract("daily", WINDOW))
    assert "daily" in str(excinfo.value)
    assert "estimated_minutes_watched" in str(excinfo.value)
    assert emitted == []
