"""Unit tests for the SendGrid connector: checklist cases + slicing scenarios.

The SendGrid API is reached only through the injectable transport seam, so
every response is a sanitized inline fixture and no network is involved. The
five-case checklist (populated / empty / idempotent / error / schema drift)
from AGENTS.md is joined by the window, time-slicing, pagination, metric
projection, and ordering cases from this change's tasks.
"""

import json
import re
import urllib.error
from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, date, datetime
from typing import Any
from urllib.parse import parse_qs, urlparse

import pyarrow as pa
import pytest

from balt.connectors.sendgrid import (
    BOUNCES_SPEC,
    MESSAGES_SPEC,
    STATS_SPEC,
    SendGridAPIError,
    SendGridConnector,
    SendGridSettings,
    TransportResponse,
)
from balt.connectors.sendgrid.schemas import STATS_METRIC_COLUMNS
from balt.contracts import ExtractWindow, to_table
from balt.testing import assert_connector_contract

BASE_URL = "https://sendgrid.example.test"
API_KEY = "sanitized-sendgrid-api-key"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)

DAY_WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 2, tzinfo=UTC),
)

#: Distinct default values per declared metric so flattening is observable.
DEFAULT_METRICS: dict[str, int] = {
    metric: index + 1 for index, metric in enumerate(STATS_METRIC_COLUMNS)
}

_PATHS = {
    "messages": "/v3/messages",
    "stats": "/v3/stats",
    "bounces": "/v3/suppression/bounces",
}


def _message(msg_id: str, last_event_time: str, **fields: Any) -> dict[str, Any]:
    """One sanitized /v3/messages record; ``fields`` override declared defaults."""
    declared: dict[str, Any] = {
        "from_email": "sender@example.com",
        "to_email": "recipient@example.com",
        "subject": f"Hello {msg_id}",
        "status": "processed",
        "opens_count": 0,
        "clicks_count": 0,
        "last_event_time": last_event_time,
    }
    declared.update(fields)
    return {"msg_id": msg_id, **declared}


def _day(day: str, **metrics: int) -> dict[str, Any]:
    """One sanitized /v3/stats day row; ``metrics`` override the declared defaults."""
    return {"date": day, "stats": [{"metrics": {**DEFAULT_METRICS, **metrics}}]}


def _bounce(email: str, created: int, **fields: Any) -> dict[str, Any]:
    """One sanitized /v3/suppression/bounces record."""
    declared: dict[str, Any] = {
        "reason": "550 5.1.1 User unknown",
        "status": "5.1.1",
        "created": created,
    }
    declared.update(fields)
    return {"email": email, **declared}


def _messages_payload(records: list[dict[str, Any]]) -> TransportResponse:
    return TransportResponse(status=200, body=json.dumps({"messages": records}))


def _list_payload(records: list[dict[str, Any]]) -> TransportResponse:
    return TransportResponse(status=200, body=json.dumps(records))


def _error(status: int, message: str) -> TransportResponse:
    return TransportResponse(
        status=status, body=json.dumps({"errors": [{"message": message}]})
    )


def _empty_payload(path: str) -> TransportResponse:
    if path == _PATHS["messages"]:
        return _messages_payload([])
    return _list_payload([])


def _parse_stamp(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def _range_sliced_messages(
    records: list[dict[str, Any]],
) -> Callable[[str], TransportResponse]:
    """Serve /v3/messages like the real endpoint: rows inside the queried
    ``BETWEEN`` sub-range only, capped at the requested ``limit``."""

    def serve(url: str) -> TransportResponse:
        query = parse_qs(urlparse(url).query)
        bounds = re.findall(r'TIMESTAMP "([^"]+)"', query["query"][0])
        low = _parse_stamp(bounds[0])
        high = _parse_stamp(bounds[1])
        limit = int(query["limit"][0])
        matching = [
            record
            for record in records
            if low <= _parse_stamp(record["last_event_time"]) <= high
        ]
        # The real endpoint's within-page order is not contractual: return
        # whatever subset fits when the sub-range overflows the page.
        return _messages_payload(matching[:limit])

    return serve


class _FakeTransport:
    """Records every call; serves per-endpoint fixtures: a static response, a
    queue of responses consumed in order (empty queue = unexpected call), or a
    callable computing the response from the request URL. Unset endpoints
    answer an empty 200, and ``error`` raises instead."""

    def __init__(
        self,
        *,
        messages: TransportResponse
        | list[TransportResponse]
        | Callable[[str], TransportResponse]
        | None = None,
        stats: TransportResponse | list[TransportResponse] | None = None,
        bounces: TransportResponse | list[TransportResponse] | None = None,
        error: Exception | None = None,
    ) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self._fixtures: dict[
            str,
            TransportResponse
            | list[TransportResponse]
            | Callable[[str], TransportResponse]
            | None,
        ] = {
            _PATHS["messages"]: messages,
            _PATHS["stats"]: stats,
            _PATHS["bounces"]: bounces,
        }
        self._error = error

    def __call__(self, url: str, headers: Mapping[str, str]) -> TransportResponse:
        self.calls.append((url, dict(headers)))
        if self._error is not None:
            raise self._error
        path = urlparse(url).path
        fixture = self._fixtures.get(path)
        if fixture is None:
            return _empty_payload(path)
        if callable(fixture):
            return fixture(url)
        if isinstance(fixture, list):
            if not fixture:
                raise AssertionError(f"unexpected transport call: {url}")
            return fixture.pop(0)
        return fixture


def _connector(transport: _FakeTransport | None = None) -> SendGridConnector:
    return SendGridConnector(
        API_KEY,
        BASE_URL,
        transport=transport if transport is not None else _FakeTransport(),
    )


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


def _transport_for(stream: str, response: TransportResponse) -> _FakeTransport:
    """One fake transport whose fixture for ``stream`` is ``response``."""
    if stream == "messages":
        return _FakeTransport(messages=response)
    if stream == "stats":
        return _FakeTransport(stats=response)
    return _FakeTransport(bounces=response)


@pytest.fixture(autouse=True)
def _no_sendgrid_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("BALT_SENDGRID_API_KEY", "BALT_SENDGRID_BASE_URL"):
        monkeypatch.delenv(name, raising=False)


# --- configuration and streams (1.1, 1.2) ------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SENDGRID_API_KEY", "env-api-key")
    monkeypatch.setenv("BALT_SENDGRID_BASE_URL", "https://api.eu.sendgrid.com")
    settings = SendGridSettings()  # no connector arguments involved
    assert settings.api_key == "env-api-key"
    assert settings.base_url == "https://api.eu.sendgrid.com"
    for field_name, variable in (
        ("api_key", "BALT_SENDGRID_API_KEY"),
        ("base_url", "BALT_SENDGRID_BASE_URL"),
    ):
        description = SendGridSettings.model_fields[field_name].description or ""
        assert variable in description


def test_default_base_url_is_the_us_endpoint() -> None:
    transport = _FakeTransport()
    connector = SendGridConnector(api_key=API_KEY, transport=transport)
    list(connector.extract("messages", WINDOW))
    assert urlparse(transport.calls[0][0]).netloc == "api.sendgrid.com"


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SENDGRID_API_KEY", "env-api-key")
    monkeypatch.setenv("BALT_SENDGRID_BASE_URL", "https://env.example.com")
    transport = _FakeTransport()
    list(SendGridConnector(transport=transport).extract("messages", WINDOW))
    url, headers = transport.calls[0]
    assert urlparse(url).netloc == "env.example.com"
    assert headers["Authorization"] == "Bearer env-api-key"


def test_constructor_config_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SENDGRID_API_KEY", "env-api-key")
    monkeypatch.setenv("BALT_SENDGRID_BASE_URL", "https://env.example.com")
    transport = _FakeTransport()
    list(_connector(transport).extract("messages", WINDOW))
    url, headers = transport.calls[0]
    assert urlparse(url).netloc == "sendgrid.example.test"
    assert headers["Authorization"] == f"Bearer {API_KEY}"


@pytest.mark.parametrize(
    "config",
    [{}, {"base_url": BASE_URL}],
)
def test_missing_config_names_environment_variable(config: dict[str, str]) -> None:
    connector = SendGridConnector(**config, transport=_FakeTransport())
    with pytest.raises(ValueError, match="BALT_SENDGRID_API_KEY"):
        connector.extract("messages", WINDOW)


def test_streams_declares_the_three_declared_specs() -> None:
    assert _connector().streams() == (MESSAGES_SPEC, STATS_SPEC, BOUNCES_SPEC)


def test_unknown_stream_lists_declared_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'messages'" in str(excinfo.value)
    assert "'stats'" in str(excinfo.value)
    assert "'bounces'" in str(excinfo.value)


# --- request construction (2.1) ----------------------------------------------


def test_messages_request_url_and_authorization() -> None:
    transport = _FakeTransport()
    list(_connector(transport).extract("messages", WINDOW))
    url, headers = transport.calls[0]
    parsed = urlparse(url)
    assert (parsed.scheme, parsed.netloc, parsed.path) == (
        "https",
        "sendgrid.example.test",
        "/v3/messages",
    )
    query = parse_qs(parsed.query)
    assert query["query"] == [
        'last_event_time BETWEEN TIMESTAMP "2026-01-01T10:00:00.000Z" '
        'AND TIMESTAMP "2026-01-01T12:00:00.000Z"'
    ]
    assert query["limit"] == ["1000"]
    assert headers["Authorization"] == f"Bearer {API_KEY}"
    assert API_KEY not in url  # the key travels only in the header


def test_stats_request_url_and_window_derived_dates() -> None:
    transport = _FakeTransport()
    list(_connector(transport).extract("stats", WINDOW))
    url, headers = transport.calls[0]
    parsed = urlparse(url)
    assert parsed.path == "/v3/stats"
    query = parse_qs(parsed.query)
    assert query["aggregated_by"] == ["day"]
    assert query["start_date"] == ["2026-01-01"]
    assert query["end_date"] == ["2026-01-01"]
    assert headers["Authorization"] == f"Bearer {API_KEY}"
    assert API_KEY not in url


def test_bounces_request_url_and_epoch_bounds() -> None:
    transport = _FakeTransport()
    list(_connector(transport).extract("bounces", WINDOW))
    url, headers = transport.calls[0]
    parsed = urlparse(url)
    assert parsed.path == "/v3/suppression/bounces"
    query = parse_qs(parsed.query)
    assert query["start_time"] == ["1767261600"]  # floor(10:00), inclusive
    assert query["end_time"] == ["1767268800"]  # ceil(12:00), inclusive
    assert query["limit"] == ["500"]
    assert query["offset"] == ["0"]
    assert headers["Authorization"] == f"Bearer {API_KEY}"
    assert API_KEY not in url


# --- messages time-slicing (2.2) ---------------------------------------------


def test_fixture_needing_three_splits_emits_each_record_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("balt.connectors.sendgrid.connector._MESSAGES_LIMIT", 2)
    window = ExtractWindow(
        start=datetime(2026, 1, 1, 0, 0, 0, 0, tzinfo=UTC),
        end=datetime(2026, 1, 1, 0, 0, 0, 16_000, tzinfo=UTC),
    )
    records = [
        _message(f"m{i:02d}", f"2026-01-01T00:00:00.{1 + 2 * i:03d}Z") for i in range(8)
    ]
    transport = _FakeTransport(messages=_range_sliced_messages(records))
    rows = _rows_of(_connector(transport).extract("messages", window))
    assert [row["msg_id"] for row in rows] == [f"m{i:02d}" for i in range(8)]
    assert len({row["msg_id"] for row in rows}) == 8  # exactly once each
    assert len(transport.calls) > 4  # the window really was split


def test_full_page_at_single_millisecond_range_raises_with_zero_batches() -> None:
    records = [_message(f"m{i:04d}", "2026-01-01T00:00:00.000Z") for i in range(1000)]
    transport = _FakeTransport(messages=_messages_payload(records))
    window = ExtractWindow(
        start=datetime(2026, 1, 1, 0, 0, 0, 0, tzinfo=UTC),
        end=datetime(2026, 1, 1, 0, 0, 0, 1_000, tzinfo=UTC),
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        emitted.extend(_connector(transport).extract("messages", window))
    message = str(excinfo.value)
    assert "messages" in message
    assert "cannot be split further" in message
    assert "2026-01-01T00:00:00.000Z" in message
    assert emitted == []


def test_boundary_records_kept_at_start_dropped_at_end() -> None:
    transport = _FakeTransport(
        messages=_messages_payload(
            [
                _message("m-before", "2026-01-01T09:59:00.000Z"),
                _message("m-start", "2026-01-01T10:00:00.000Z"),
                _message("m-last", "2026-01-01T11:59:00.000Z"),
                _message("m-end", "2026-01-01T12:00:00.000Z"),
            ]
        )
    )
    rows = _rows_of(_connector(transport).extract("messages", WINDOW))
    # BETWEEN is inclusive at both ends; the client-side half-open filter wins.
    assert [row["msg_id"] for row in rows] == ["m-start", "m-last"]


# --- window semantics across streams (2.3) -----------------------------------


def test_populated_window_passes_contract_for_all_streams() -> None:
    transport = _FakeTransport(
        messages=_messages_payload(
            [
                _message("m-early", "2026-01-01T00:30:00.000Z"),
                _message("m-late", "2026-01-01T23:30:00.000Z"),
            ]
        ),
        stats=_list_payload([_day("2026-01-01", delivered=90), _day("2026-01-02")]),
        bounces=_list_payload(
            [
                _bounce("one@example.com", 1767227400),  # 2026-01-01T00:30:00Z
                _bounce("two@example.com", 1767263400),  # 2026-01-01T10:30:00Z
            ]
        ),
    )
    counts = assert_connector_contract(_connector(transport), DAY_WINDOW)
    # The 2026-01-02 stats row's midnight equals window.end and is excluded.
    assert counts == {"messages": 2, "stats": 1, "bounces": 2}


def test_empty_window_yields_valid_zero_row_stream() -> None:
    connector = _connector()  # default fake transport answers empty 200s
    assert list(connector.extract("messages", WINDOW)) == []
    for spec in connector.streams():
        table = to_table(spec, connector.extract(spec.name, WINDOW))
        assert table.num_rows == 0
        assert table.schema.equals(spec.schema, check_metadata=False)
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"messages": 0, "stats": 0, "bounces": 0}


def test_idempotent_rerun_emits_identical_batches() -> None:
    transport = _FakeTransport(
        messages=_messages_payload([_message("m-1", "2026-01-01T00:30:00.000Z")]),
        stats=_list_payload([_day("2026-01-01")]),
        bounces=_list_payload([_bounce("one@example.com", 1767227400)]),
    )
    connector = _connector(transport)
    for spec in connector.streams():
        first = _rows_of(connector.extract(spec.name, DAY_WINDOW))
        second = _rows_of(connector.extract(spec.name, DAY_WINDOW))
        assert first == second


def test_bounces_inclusive_bounds_keep_start_drop_end() -> None:
    transport = _FakeTransport(
        bounces=_list_payload(
            [
                _bounce("before@example.com", 1767261599),  # 09:59:59
                _bounce("start@example.com", 1767261600),  # 10:00:00, inclusive
                _bounce("last@example.com", 1767268799),  # 11:59:59
                _bounce("end@example.com", 1767268800),  # 12:00:00, must drop
            ]
        )
    )
    rows = _rows_of(_connector(transport).extract("bounces", WINDOW))
    assert [row["email"] for row in rows] == [
        "start@example.com",
        "last@example.com",
    ]


def test_bounces_offset_pagination_continues_to_a_short_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("balt.connectors.sendgrid.connector._BOUNCES_LIMIT", 2)
    transport = _FakeTransport(
        bounces=[
            _list_payload(
                [_bounce("one@example.com", 1767261900), _bounce("two@example.com", 1767262500)]
            ),
            _list_payload([_bounce("three@example.com", 1767263100)]),
        ]
    )
    rows = _rows_of(_connector(transport).extract("bounces", WINDOW))
    assert [row["email"] for row in rows] == [
        "one@example.com",
        "two@example.com",
        "three@example.com",
    ]
    first = parse_qs(urlparse(transport.calls[0][0]).query)
    second = parse_qs(urlparse(transport.calls[1][0]).query)
    assert first["offset"] == ["0"]
    assert first["limit"] == ["2"]
    assert second["offset"] == ["2"]
    assert len(transport.calls) == 2  # stops at the short page


def test_stats_row_kept_only_when_utc_midnight_is_in_window() -> None:
    transport = _FakeTransport(stats=_list_payload([_day("2026-01-01")]))
    # WINDOW starts at 10:00, so the day's 00:00 midnight lies outside it.
    assert _rows_of(_connector(transport).extract("stats", WINDOW)) == []


def test_stats_rows_ordered_by_date_with_metrics_flattened() -> None:
    transport = _FakeTransport(
        stats=_list_payload(
            [
                _day("2026-01-02", delivered=7, spam_reports=3),
                _day("2026-01-01", delivered=90),
            ]
        )
    )
    window = ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 3, tzinfo=UTC),
    )
    rows = _rows_of(_connector(transport).extract("stats", window))
    assert [row["date"] for row in rows] == [date(2026, 1, 1), date(2026, 1, 2)]
    assert rows[0]["delivered"] == 90
    assert rows[1]["delivered"] == 7
    assert rows[1]["spam_reports"] == 3
    assert rows[0]["requests"] == DEFAULT_METRICS["requests"]
    assert set(rows[0]) == {"date", *STATS_METRIC_COLUMNS}


def test_shuffled_page_order_emits_identical_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.sendgrid.connector._BOUNCES_LIMIT", 2)
    early = _bounce("early@example.com", 1767261900)  # 10:05
    late = _bounce("late@example.com", 1767262500)  # 10:15
    tie_a = _bounce("tie-a@example.com", 1767263100)  # 10:25
    tie_z = _bounce("tie-z@example.com", 1767263100)  # 10:25, same second
    forward = _FakeTransport(
        bounces=[_list_payload([tie_z, early]), _list_payload([late, tie_a]), _list_payload([])]
    )
    shuffled = _FakeTransport(
        bounces=[_list_payload([tie_a, tie_z]), _list_payload([early, late]), _list_payload([])]
    )
    rows_forward = _rows_of(_connector(forward).extract("bounces", WINDOW))
    rows_shuffled = _rows_of(_connector(shuffled).extract("bounces", WINDOW))
    assert rows_forward == rows_shuffled
    assert [row["email"] for row in rows_forward] == [
        "early@example.com",
        "late@example.com",
        "tie-a@example.com",
        "tie-z@example.com",
    ]


def test_messages_shuffled_split_tree_emits_identical_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("balt.connectors.sendgrid.connector._MESSAGES_LIMIT", 2)
    window = ExtractWindow(
        start=datetime(2026, 1, 1, 0, 0, 0, 0, tzinfo=UTC),
        end=datetime(2026, 1, 1, 0, 0, 0, 8_000, tzinfo=UTC),
    )
    records = [
        _message(f"m{i:02d}", f"2026-01-01T00:00:00.{1 + 2 * i:03d}Z") for i in range(4)
    ]
    reversed_transport = _FakeTransport(
        messages=_range_sliced_messages(list(reversed(records)))
    )
    rows = _rows_of(_connector(reversed_transport).extract("messages", window))
    assert [row["msg_id"] for row in rows] == ["m00", "m01", "m02", "m03"]


def test_rows_accumulate_into_batches_of_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.sendgrid.connector._BATCH_ROWS", 2)
    transport = _FakeTransport(
        messages=_messages_payload(
            [_message(f"m-{i}", f"2026-01-01T10:0{i}:00.000Z") for i in range(5)]
        )
    )
    batches = list(_connector(transport).extract("messages", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(MESSAGES_SPEC.schema, check_metadata=False)


# --- timestamp parsing (2.4) --------------------------------------------------


def test_created_epoch_round_trips_to_utc_timestamp() -> None:
    window = ExtractWindow(
        start=datetime(2023, 11, 14, 22, 13, tzinfo=UTC),
        end=datetime(2023, 11, 14, 22, 14, tzinfo=UTC),
    )
    transport = _FakeTransport(bounces=_list_payload([_bounce("e@example.com", 1700000000)]))
    rows = _rows_of(_connector(transport).extract("bounces", window))
    assert rows[0]["created"] == datetime(2023, 11, 14, 22, 13, 20, tzinfo=UTC)
    assert rows[0]["event_date"] == date(2023, 11, 14)


def test_stats_date_parses_to_the_expected_day() -> None:
    window = ExtractWindow(
        start=datetime(2016, 8, 19, tzinfo=UTC),
        end=datetime(2016, 8, 19, 1, tzinfo=UTC),
    )
    transport = _FakeTransport(stats=_list_payload([_day("2016-08-19")]))
    rows = _rows_of(_connector(transport).extract("stats", window))
    assert [row["date"] for row in rows] == [date(2016, 8, 19)]


# --- schema drift and projection (2.3, case 5) -------------------------------


def test_declared_missing_field_raises_with_zero_batches() -> None:
    record = _message("m-1", "2026-01-01T10:30:00.000Z")
    del record["status"]
    transport = _FakeTransport(messages=_messages_payload([record]))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="status") as excinfo:
        emitted.extend(_connector(transport).extract("messages", WINDOW))
    assert "'messages'" in str(excinfo.value)
    assert emitted == []


def test_declared_missing_metric_raises_with_zero_batches() -> None:
    day = _day("2026-01-01")
    del day["stats"][0]["metrics"]["delivered"]
    transport = _FakeTransport(stats=_list_payload([day]))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="delivered") as excinfo:
        emitted.extend(_connector(transport).extract("stats", DAY_WINDOW))
    assert "'stats'" in str(excinfo.value)
    assert emitted == []


def test_undeclared_field_added_leaves_stream_unchanged() -> None:
    record = _message(
        "m-1",
        "2026-01-01T10:30:00.000Z",
        template_id="d-abc123",
        asm_group_id=4,
        categories=["product"],
        pool_id="pool-1",
    )
    transport = _FakeTransport(messages=_messages_payload([record]))
    batches = list(_connector(transport).extract("messages", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(MESSAGES_SPEC.schema, check_metadata=False)
    for name in ("template_id", "asm_group_id", "categories", "pool_id"):
        assert name not in batches[0].schema.names


def test_record_level_sparsity_is_not_schema_drift() -> None:
    full = _message("m-1", "2026-01-01T10:30:00.000Z")
    unsent = _message("m-2", "2026-01-01T10:45:00.000Z")
    del unsent["subject"]
    untracked = _message("m-3", "2026-01-01T11:00:00.000Z", opens_count=None)
    transport = _FakeTransport(messages=_messages_payload([full, unsent, untracked]))
    rows = _rows_of(_connector(transport).extract("messages", WINDOW))
    assert rows[0]["subject"] == "Hello m-1"
    assert rows[1]["subject"] is None
    assert rows[2]["opens_count"] is None


# --- failure translation (3.1, case 4) ---------------------------------------


def test_403_on_messages_names_endpoint_and_error_body() -> None:
    transport = _FakeTransport(
        messages=_error(403, "The Email Activity feature is not enabled for this user.")
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(SendGridAPIError) as excinfo:
        emitted.extend(_connector(transport).extract("messages", WINDOW))
    message = str(excinfo.value)
    assert "403" in message
    assert "/v3/messages" in message
    assert "Email Activity feature is not enabled" in message
    assert emitted == []


@pytest.mark.parametrize("stream", sorted(_PATHS))
def test_non_2xx_raises_sendgrid_api_error_with_status_and_context(stream: str) -> None:
    transport = _transport_for(stream, _error(500, "Internal server error"))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(SendGridAPIError) as excinfo:
        emitted.extend(_connector(transport).extract(stream, WINDOW))
    message = str(excinfo.value)
    assert "500" in message
    assert _PATHS[stream] in message
    assert "Internal server error" in message
    assert emitted == []


@pytest.mark.parametrize(
    ("stream", "body", "needle"),
    [
        ("messages", "<html>not json</html>", "malformed JSON"),
        ("messages", json.dumps({"foo": []}), "messages"),
        ("stats", json.dumps({"foo": []}), "list of records"),
        ("bounces", json.dumps({"foo": []}), "list of records"),
    ],
)
def test_malformed_payload_raises_value_error_without_batches(
    stream: str, body: str, needle: str
) -> None:
    transport = _transport_for(stream, TransportResponse(status=200, body=body))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=needle):
        emitted.extend(_connector(transport).extract(stream, WINDOW))
    assert emitted == []


def test_transport_urlerror_becomes_chained_connection_error() -> None:
    transport = _FakeTransport(error=urllib.error.URLError("timed out"))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="sendgrid connection failed") as excinfo:
        emitted.extend(_connector(transport).extract("messages", WINDOW))
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)
    assert emitted == []
