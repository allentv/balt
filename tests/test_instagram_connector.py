"""Unit tests for the Instagram connector: AGENTS.md's five mandated cases.

``GET /v27.0/<account-id>/insights`` and ``/media`` are reached only through
the injectable transport seam, so every response is a sanitized inline
fixture and no network is involved. The five-case checklist (populated /
empty / idempotent / error / schema drift) is joined by the window,
reshaping, pagination, ordering, and configuration cases from this change's
tasks.
"""

import json
import urllib.error
from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime
from typing import Any
from urllib.parse import parse_qs, urlparse

import pyarrow as pa
import pytest

from balt.connectors.instagram import (
    ACCOUNT_INSIGHTS_SPEC,
    MEDIA_SPEC,
    InstagramConnector,
    InstagramSettings,
    TransportResponse,
)
from balt.contracts import ExtractWindow, StreamSpec, to_table
from balt.testing import assert_connector_contract

GRAPH = "https://graph.facebook.com"
ACCOUNT_ID = "sanitized-instagram-account-id"
TOKEN = "sanitized-instagram-access-token"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)


def _value(value: int, end_time: str) -> dict[str, Any]:
    """One time-series value as the insights edge returns it."""
    return {"value": value, "end_time": end_time}


def _metric(name: str, values: list[dict[str, Any]]) -> dict[str, Any]:
    return {"name": name, "period": "day", "values": values}


def _insights(*entries: dict[str, Any]) -> TransportResponse:
    return TransportResponse(status=200, body=json.dumps({"data": list(entries)}))


def _media(
    items: list[dict[str, Any]], *, next_url: str | None = None
) -> TransportResponse:
    payload: dict[str, Any] = {"data": items}
    if next_url is not None:
        payload["paging"] = {"next": next_url}
    return TransportResponse(status=200, body=json.dumps(payload))


def _post(media_id: str, timestamp: str, **fields: Any) -> dict[str, Any]:
    """One sanitized media object; ``fields`` override the declared defaults."""
    declared: dict[str, Any] = {
        "caption": f"Caption {media_id}",
        "media_type": "IMAGE",
        "permalink": f"https://www.instagram.com/p/{media_id}/",
    }
    declared.update(fields)
    return {"id": media_id, "timestamp": timestamp, **declared}


def _graph_error(
    code: int,
    message: str,
    *,
    type_: str = "OAuthException",
    status: int = 400,
) -> TransportResponse:
    error: dict[str, Any] = {"message": message, "type": type_, "code": code}
    return TransportResponse(status=status, body=json.dumps({"error": error}))


# Populated fixtures for the mandated populated-window case (both streams
# requested by one contract run, in streams() order: insights, then media).
INSIGHTS_PAGE = _insights(
    _metric("viewers", [_value(80, "2026-01-01T10:30:00+0000")]),
    _metric("reach", [_value(120, "2026-01-01T10:30:00+0000")]),
    _metric(
        "active_follower_count",
        [_value(340, "2026-01-01T11:30:00+0000")],
    ),
)
MEDIA_PAGE = _media(
    [
        _post("17841400000000002", "2026-01-01T11:15:00Z"),
        _post("17841400000000001", "2026-01-01T10:15:00Z"),
    ]
)


class _FakeTransport:
    """Records every call; replays canned responses (or an empty page by default)."""

    def __init__(
        self,
        responses: list[TransportResponse] | None = None,
        *,
        error: Exception | None = None,
    ) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self._responses = list(responses) if responses is not None else None
        self._error = error

    def __call__(self, url: str, headers: Mapping[str, str]) -> TransportResponse:
        self.calls.append((url, dict(headers)))
        if self._error is not None:
            raise self._error
        if self._responses is None:
            return _media([]) if "/media" in url else _insights()
        if self._responses:
            return self._responses.pop(0)
        raise AssertionError(f"unexpected transport call: {url}")


def _connector(transport: _FakeTransport | None = None) -> InstagramConnector:
    return InstagramConnector(
        TOKEN,
        ACCOUNT_ID,
        transport=transport if transport is not None else _FakeTransport(),
    )


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


def _query(transport: _FakeTransport, index: int = 0) -> tuple[str, dict[str, list[str]], dict[str, str]]:
    parsed = urlparse(transport.calls[index][0])
    return parsed.path, parse_qs(parsed.query), dict(transport.calls[index][1])


@pytest.fixture(autouse=True)
def _no_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("BALT_INSTAGRAM_ACCESS_TOKEN", "BALT_INSTAGRAM_ACCOUNT_ID"):
        monkeypatch.delenv(name, raising=False)


# --- package and specs (1.1) --------------------------------------------------


def test_stream_spec_rejects_non_utc_timestamps() -> None:
    schema = pa.schema([pa.field("ts", pa.timestamp("us", tz="US/Eastern"))])
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(name="bad", schema=schema)


def test_streams_declares_both_specs() -> None:
    connector = _connector()
    assert connector.streams() == (ACCOUNT_INSIGHTS_SPEC, MEDIA_SPEC)
    for spec in connector.streams():
        assert spec.partition_by == ("event_date",)
        assert spec.write_mode == "overwrite_partition"
        assert spec.schema.field("event_date").type == pa.date32()


# --- settings class and configuration (1.2) ----------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_INSTAGRAM_ACCESS_TOKEN", "env-access-token")
    monkeypatch.setenv("BALT_INSTAGRAM_ACCOUNT_ID", "env-account-id")
    settings = InstagramSettings()  # no connector arguments involved
    assert settings.access_token == "env-access-token"
    assert settings.account_id == "env-account-id"
    for field_name, variable in (
        ("access_token", "BALT_INSTAGRAM_ACCESS_TOKEN"),
        ("account_id", "BALT_INSTAGRAM_ACCOUNT_ID"),
    ):
        description = InstagramSettings.model_fields[field_name].description or ""
        assert variable in description


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_INSTAGRAM_ACCESS_TOKEN", "env-access-token")
    monkeypatch.setenv("BALT_INSTAGRAM_ACCOUNT_ID", "env-account-id")
    transport = _FakeTransport()
    list(InstagramConnector(transport=transport).extract("account_insights", WINDOW))
    path, _, headers = _query(transport)
    assert path == "/v27.0/env-account-id/insights"
    assert headers["Authorization"] == "Bearer env-access-token"


def test_constructor_config_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_INSTAGRAM_ACCESS_TOKEN", "env-access-token")
    monkeypatch.setenv("BALT_INSTAGRAM_ACCOUNT_ID", "env-account-id")
    transport = _FakeTransport()
    list(_connector(transport).extract("account_insights", WINDOW))
    path, _, headers = _query(transport)
    assert path == f"/v27.0/{ACCOUNT_ID}/insights"
    assert headers["Authorization"] == f"Bearer {TOKEN}"


@pytest.mark.parametrize(
    ("config", "missing"),
    [
        ({"account_id": ACCOUNT_ID}, "BALT_INSTAGRAM_ACCESS_TOKEN"),
        ({"access_token": TOKEN}, "BALT_INSTAGRAM_ACCOUNT_ID"),
        ({}, "BALT_INSTAGRAM_ACCESS_TOKEN"),
    ],
)
def test_missing_config_names_environment_variable(config: dict[str, str], missing: str) -> None:
    connector = InstagramConnector(**config, transport=_FakeTransport())
    with pytest.raises(ValueError, match=missing):
        connector.extract("account_insights", WINDOW)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'account_insights'" in str(excinfo.value)
    assert "'media'" in str(excinfo.value)


# --- request construction (2.1) ----------------------------------------------


def test_insights_request_carries_edge_params_and_window_bounds() -> None:
    transport = _FakeTransport()
    list(_connector(transport).extract("account_insights", WINDOW))
    path, query, headers = _query(transport)
    assert path == f"/v27.0/{ACCOUNT_ID}/insights"
    assert query["metric"] == ["reach,viewers,active_follower_count"]
    assert query["period"] == ["day"]
    assert query["metric_type"] == ["time_series"]
    assert query["since"] == [str(int(WINDOW.start.timestamp()))]
    assert query["until"] == [str(int(WINDOW.end.timestamp()))]
    assert headers["Authorization"] == f"Bearer {TOKEN}"


def test_media_request_carries_fields_and_window_bounds() -> None:
    transport = _FakeTransport()
    list(_connector(transport).extract("media", WINDOW))
    path, query, headers = _query(transport)
    assert path == f"/v27.0/{ACCOUNT_ID}/media"
    assert query["fields"] == ["id,caption,media_type,permalink,timestamp"]
    assert query["since"] == [str(int(WINDOW.start.timestamp()))]
    assert query["until"] == [str(int(WINDOW.end.timestamp()))]
    assert query["limit"] == ["100"]
    assert headers["Authorization"] == f"Bearer {TOKEN}"


def test_historical_window_is_independent_of_wall_clock() -> None:
    window = ExtractWindow(
        start=datetime(2023, 6, 15, tzinfo=UTC),
        end=datetime(2023, 6, 16, tzinfo=UTC),
    )
    insights = _insights(
        _metric(
            "reach",
            [
                _value(10, "2023-06-15T08:00:00+0000"),  # inside
                _value(20, "2023-06-16T08:00:00+0000"),  # outside the window
            ],
        )
    )
    transport = _FakeTransport([insights])
    rows = _rows_of(_connector(transport).extract("account_insights", window))
    assert [row["value"] for row in rows] == [10]
    _, query, _ = _query(transport)
    assert query["since"] == [str(int(window.start.timestamp()))]
    assert query["until"] == [str(int(window.end.timestamp()))]


# --- window semantics (2.2, 2.3) ----------------------------------------------


def test_boundary_insights_kept_at_start_dropped_at_end() -> None:
    insights = _insights(
        _metric(
            "reach",
            [
                _value(1, "2026-01-01T09:59:00+0000"),  # before the window
                _value(2, "2026-01-01T10:00:00+0000"),  # == start: kept
                _value(3, "2026-01-01T11:59:00+0000"),
                _value(4, "2026-01-01T12:00:00+0000"),  # == end: next window
            ],
        )
    )
    rows = _rows_of(_connector(_FakeTransport([insights])).extract("account_insights", WINDOW))
    assert [row["value"] for row in rows] == [2, 3]
    assert [row["metric"] for row in rows] == ["reach", "reach"]


def test_boundary_media_kept_at_start_dropped_at_end() -> None:
    posts = [
        _post("17841400000000010", "2026-01-01T09:59:00Z"),
        _post("17841400000000011", "2026-01-01T10:00:00Z"),
        _post("17841400000000012", "2026-01-01T11:59:00Z"),
        _post("17841400000000013", "2026-01-01T12:00:00Z"),
    ]
    rows = _rows_of(
        _connector(_FakeTransport([_media(posts)])).extract("media", WINDOW)
    )
    assert [row["id"] for row in rows] == [
        "17841400000000011",
        "17841400000000012",
    ]


# --- long-format reshaping and empty-data semantics (2.2) ---------------------


def test_insights_rows_are_long_format_across_metrics_and_days() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 3, tzinfo=UTC),
    )
    insights = _insights(
        _metric(
            "viewers",
            [
                _value(80, "2026-01-02T00:00:00+0000"),
                _value(70, "2026-01-01T00:00:00+0000"),
            ],
        ),
        _metric(
            "reach",
            [
                _value(120, "2026-01-02T00:00:00+0000"),
                _value(100, "2026-01-01T00:00:00+0000"),
            ],
        ),
    )
    rows = _rows_of(
        _connector(_FakeTransport([insights])).extract("account_insights", window)
    )
    assert [(row["period_end"], row["metric"], row["value"]) for row in rows] == [
        (datetime(2026, 1, 1, tzinfo=UTC), "reach", 100),
        (datetime(2026, 1, 1, tzinfo=UTC), "viewers", 70),
        (datetime(2026, 1, 2, tzinfo=UTC), "reach", 120),
        (datetime(2026, 1, 2, tzinfo=UTC), "viewers", 80),
    ]
    assert all(row["event_date"] == row["period_end"].date() for row in rows)


def test_metric_absent_or_empty_yields_zero_rows_without_raising() -> None:
    # ``active_follower_count`` omitted entirely (empty data set) and
    # ``viewers`` present but with an empty ``values`` array: neither raises.
    insights = _insights(
        _metric("reach", [_value(120, "2026-01-01T10:30:00+0000")]),
        _metric("viewers", []),
    )
    rows = _rows_of(
        _connector(_FakeTransport([insights])).extract("account_insights", WINDOW)
    )
    assert [row["metric"] for row in rows] == ["reach"]


def test_entry_without_values_only_raises_when_other_metrics_returned_values() -> None:
    # Nothing returned values at all: the documented empty data set, not drift.
    empty = _insights({"name": "reach", "period": "day"})
    rows = _rows_of(
        _connector(_FakeTransport([empty])).extract("account_insights", WINDOW)
    )
    assert rows == []


@pytest.mark.parametrize(
    ("entry", "needle"),
    [
        ({"name": "reach", "period": "day", "values": [{"end_time": "2026-01-01T10:30:00+0000"}]},
         "declared field 'value'"),
        ({"name": "reach", "period": "day", "values": [{"value": 5}]},
         "declared field 'end_time'"),
        ({"name": "reach", "period": "day"},
         "declared field 'values'"),
    ],
)
def test_malformed_insight_entry_raises_naming_stream_and_field(
    entry: dict[str, Any], needle: str
) -> None:
    insights = _insights(
        _metric("viewers", [_value(80, "2026-01-01T10:30:00+0000")]),
        entry,
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=needle) as excinfo:
        emitted.extend(_connector(_FakeTransport([insights])).extract("account_insights", WINDOW))
    assert "'account_insights'" in str(excinfo.value)
    assert emitted == []


def test_undeclared_metric_in_response_is_dropped_never_emitted() -> None:
    insights = _insights(
        _metric("impressions", [_value(999, "2026-01-01T10:30:00+0000")]),
        _metric("reach", [_value(120, "2026-01-01T10:30:00+0000")]),
    )
    rows = _rows_of(
        _connector(_FakeTransport([insights])).extract("account_insights", WINDOW)
    )
    assert [row["metric"] for row in rows] == ["reach"]


# --- pagination and projection (2.3) ------------------------------------------


def test_multi_page_media_scan_emits_every_matching_post_once() -> None:
    page1 = [_post("17841400000000001", "2026-01-01T10:05:00Z")]
    page2 = [_post("17841400000000002", "2026-01-01T10:15:00Z")]
    page3 = [
        _post("17841400000000003", "2026-01-01T11:45:00Z"),
        _post("17841400000000004", "2026-01-01T13:45:00Z"),  # outside the window
    ]
    next1 = f"{GRAPH}/v27.0/{ACCOUNT_ID}/media?after=cursor-1"
    next2 = f"{GRAPH}/v27.0/{ACCOUNT_ID}/media?after=cursor-2"
    transport = _FakeTransport(
        [_media(page1, next_url=next1), _media(page2, next_url=next2), _media(page3)]
    )
    rows = _rows_of(_connector(transport).extract("media", WINDOW))
    assert [row["id"] for row in rows] == [
        "17841400000000001",
        "17841400000000002",
        "17841400000000003",
    ]
    assert len(transport.calls) == 3
    for index in (1, 2):
        _, _, headers = _query(transport, index)
        assert headers["Authorization"] == f"Bearer {TOKEN}"


def test_failed_page_aborts_with_zero_batches() -> None:
    next1 = f"{GRAPH}/v27.0/{ACCOUNT_ID}/media?after=cursor-1"
    transport = _FakeTransport(
        [
            _media([_post("17841400000000001", "2026-01-01T10:05:00Z")], next_url=next1),
            TransportResponse(status=500, body="<html>Server exploded</html>"),
        ]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError, match="500"):
        emitted.extend(_connector(transport).extract("media", WINDOW))
    assert emitted == []


def test_null_and_omitted_caption_preserved_as_null() -> None:
    posts = [
        _post("17841400000000001", "2026-01-01T10:05:00Z", caption=None),
        _post("17841400000000002", "2026-01-01T10:15:00Z"),
    ]
    del posts[1]["caption"]
    rows = _rows_of(_connector(_FakeTransport([_media(posts)])).extract("media", WINDOW))
    assert rows[0]["caption"] is None
    assert rows[1]["caption"] is None
    assert rows[1]["permalink"] == "https://www.instagram.com/p/17841400000000002/"


def test_media_declared_field_missing_from_row_raises_with_zero_batches() -> None:
    post = _post("17841400000000001", "2026-01-01T10:05:00Z")
    del post["timestamp"]
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="declared field 'timestamp'") as excinfo:
        emitted.extend(
            _connector(_FakeTransport([_media([post])])).extract("media", WINDOW)
        )
    assert "'media'" in str(excinfo.value)
    assert emitted == []


# --- deterministic ordering and batching (2.4) --------------------------------


def test_shuffled_response_order_emits_identical_batches() -> None:
    reach_early = _value(10, "2026-01-01T10:30:00+0000")
    viewers_early = _value(20, "2026-01-01T10:30:00+0000")  # period tie, other metric
    reach_late = _value(30, "2026-01-01T11:30:00+0000")
    forward = _FakeTransport(
        [
            _insights(
                _metric("reach", [reach_early, reach_late]),
                _metric("viewers", [viewers_early]),
            )
        ]
    )
    shuffled = _FakeTransport(
        [
            _insights(
                _metric("viewers", [viewers_early]),
                _metric("reach", [reach_late, reach_early]),
            )
        ]
    )
    # Entry order and value order are not contractual: (period_end, metric)
    # ascending is, so reshuffled responses must yield identical batches.
    rows_forward = _rows_of(_connector(forward).extract("account_insights", WINDOW))
    rows_shuffled = _rows_of(_connector(shuffled).extract("account_insights", WINDOW))
    assert rows_forward == rows_shuffled
    assert [row["value"] for row in rows_forward] == [10, 20, 30]

    post_a = _post("17841400000000001", "2026-01-01T10:30:00Z")
    post_b = _post("17841400000000002", "2026-01-01T10:30:00Z")  # timestamp tie
    media_forward = _FakeTransport([_media([post_a, post_b])])
    media_shuffled = _FakeTransport([_media([post_b, post_a])])
    rows_a = _rows_of(_connector(media_forward).extract("media", WINDOW))
    rows_b = _rows_of(_connector(media_shuffled).extract("media", WINDOW))
    assert rows_a == rows_b
    assert [row["id"] for row in rows_a] == [
        "17841400000000001",
        "17841400000000002",
    ]


def test_insights_accumulate_into_batches_of_batch_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("balt.connectors.instagram.connector._BATCH_ROWS", 2)
    insights = _insights(
        _metric(
            "reach",
            [_value(i, f"2026-01-01T10:0{i}:00+0000") for i in range(5)],
        )
    )
    batches = list(
        _connector(_FakeTransport([insights])).extract("account_insights", WINDOW)
    )
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(ACCOUNT_INSIGHTS_SPEC.schema, check_metadata=False)


def test_media_accumulate_into_batches_of_batch_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("balt.connectors.instagram.connector._BATCH_ROWS", 2)
    posts = [
        _post(f"1784140000000000{i}", f"2026-01-01T10:0{i}:00Z") for i in range(5)
    ]
    batches = list(_connector(_FakeTransport([_media(posts)])).extract("media", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(MEDIA_SPEC.schema, check_metadata=False)


# --- failure translation (3.1) ------------------------------------------------


@pytest.mark.parametrize(
    ("code", "type_", "message", "error_type"),
    [
        (190, "OAuthException", "Error validating access token: Session has expired", PermissionError),
        (10, "OAuthException", "Permissions error", PermissionError),
        (100, "GraphMethodException", "(#100) reach is not supported for this login type", RuntimeError),
    ],
)
def test_graph_error_raises_with_type_code_and_message(
    code: int, type_: str, message: str, error_type: type[Exception]
) -> None:
    transport = _FakeTransport([_graph_error(code, message, type_=type_)])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(error_type) as excinfo:
        emitted.extend(_connector(transport).extract("account_insights", WINDOW))
    text = str(excinfo.value)
    assert str(code) in text
    assert type_ in text
    assert message in text
    assert emitted == []


def test_http_failure_raises_with_status_endpoint_and_body_snippet() -> None:
    transport = _FakeTransport(
        [TransportResponse(status=503, body="<html>Service Unavailable</html>")]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        emitted.extend(_connector(transport).extract("media", WINDOW))
    text = str(excinfo.value)
    assert "503" in text
    assert f"/v27.0/{ACCOUNT_ID}/media" in text
    assert "Service Unavailable" in text
    assert emitted == []


def test_transport_failure_raises_connection_error() -> None:
    transport = _FakeTransport(error=urllib.error.URLError("timed out"))
    with pytest.raises(ConnectionError, match="timed out") as excinfo:
        list(_connector(transport).extract("media", WINDOW))
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)


@pytest.mark.parametrize(
    ("body", "needle"),
    [
        ("<html>not json</html>", "malformed JSON"),
        (json.dumps(["not", "an", "object"]), "'data' array"),
        (json.dumps({"paging": {"next": "x"}}), "'data' array"),
    ],
)
def test_malformed_payload_raises_value_error_without_batches(body: str, needle: str) -> None:
    transport = _FakeTransport([TransportResponse(status=200, body=body)])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=needle):
        emitted.extend(_connector(transport).extract("account_insights", WINDOW))
    assert emitted == []


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") ------


def test_1_populated_window_matches_spec() -> None:
    """Case 1 — populated window matching spec.schema."""
    transport = _FakeTransport([INSIGHTS_PAGE, MEDIA_PAGE, INSIGHTS_PAGE, MEDIA_PAGE])
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"account_insights": 3, "media": 2}
    connector = _connector(_FakeTransport([INSIGHTS_PAGE, MEDIA_PAGE]))
    insight_rows = _rows_of(connector.extract("account_insights", WINDOW))
    assert [(row["metric"], row["value"]) for row in insight_rows] == [
        ("reach", 120),
        ("viewers", 80),
        ("active_follower_count", 340),
    ]
    assert insight_rows[0]["period_end"] == datetime(2026, 1, 1, 10, 30, tzinfo=UTC)
    media_rows = _rows_of(connector.extract("media", WINDOW))
    assert media_rows[0]["id"] == "17841400000000001"
    assert media_rows[0]["event_date"] == date(2026, 1, 1)


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    connector = _connector()  # default fake answers an empty data set per edge
    assert list(connector.extract("account_insights", WINDOW)) == []
    assert list(connector.extract("media", WINDOW)) == []
    for spec in connector.streams():
        table = to_table(spec, connector.extract(spec.name, WINDOW))
        assert table.num_rows == 0
        assert table.schema.equals(spec.schema, check_metadata=False)
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"account_insights": 0, "media": 0}


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    connector = _connector(
        _FakeTransport([INSIGHTS_PAGE, INSIGHTS_PAGE, MEDIA_PAGE, MEDIA_PAGE])
    )
    first_insights = list(connector.extract("account_insights", WINDOW))
    second_insights = list(connector.extract("account_insights", WINDOW))
    assert [batch.to_pylist() for batch in first_insights] == [
        batch.to_pylist() for batch in second_insights
    ]
    first_media = list(connector.extract("media", WINDOW))
    second_media = list(connector.extract("media", WINDOW))
    assert [batch.to_pylist() for batch in first_media] == [
        batch.to_pylist() for batch in second_media
    ]


def test_4_error_handling_raises_with_zero_batches() -> None:
    """Case 4 — a rejected token and a malformed payload each emit zero batches."""
    rejected = _FakeTransport([_graph_error(190, "Session has expired")])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError, match="190"):
        emitted.extend(_connector(rejected).extract("account_insights", WINDOW))
    assert emitted == []

    malformed = _FakeTransport([TransportResponse(status=200, body="<html>not json</html>")])
    with pytest.raises(ValueError, match="malformed JSON"):
        emitted.extend(_connector(malformed).extract("media", WINDOW))
    assert emitted == []


def test_5_undeclared_field_added_leaves_stream_unchanged() -> None:
    """Case 5a — response fields beyond the declared schema never reach the output."""
    post = _post(
        "17841400000000001",
        "2026-01-01T10:05:00Z",
        like_count=17,
        media_url="https://scontent.cdn.example/filename.jpg",
        comments_count=3,
    )
    batches = list(
        _connector(_FakeTransport([_media([post])])).extract("media", WINDOW)
    )
    assert len(batches) == 1
    assert batches[0].schema.equals(MEDIA_SPEC.schema, check_metadata=False)
    for name in ("like_count", "media_url", "comments_count"):
        assert name not in batches[0].schema.names


def test_5_declared_field_missing_from_response_raises_with_zero_batches() -> None:
    """Case 5b — a declared column missing from the source raises, never NULL-fills."""
    post = _post("17841400000000001", "2026-01-01T10:05:00Z")
    del post["id"]
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="declared field 'id'") as excinfo:
        emitted.extend(
            _connector(_FakeTransport([_media([post])])).extract("media", WINDOW)
        )
    assert "'media'" in str(excinfo.value)
    assert emitted == []
