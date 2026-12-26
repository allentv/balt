"""Unit tests for the Intercom connector: checklist cases + drift scenarios.

The conversation search endpoint is reached only through the injectable
transport seam, so every response is a sanitized inline fixture and no network
is involved. The four-case checklist (populated / empty / idempotent / error)
is joined by the fifth schema-drift case from AGENTS.md.
"""

import json
import urllib.error
from collections.abc import Iterator
from datetime import date, datetime, timezone
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.intercom import (
    CONVERSATIONS_SPEC,
    IntercomConnector,
    IntercomSettings,
)
from balt.contracts import ExtractWindow, StreamSpec, to_table
from balt.testing import assert_connector_contract

UTC = timezone.utc

TOKEN = "sanitized-intercom-token"
BASE_URL = "https://api.intercom.io"
SEARCH_URL = f"{BASE_URL}/conversations/search"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)


def _at(
    hour: int,
    minute: int = 0,
    second: int = 0,
    *,
    day: int = 1,
    month: int = 1,
    year: int = 2026,
) -> int:
    """Epoch seconds for one fixture moment (source input data, UTC)."""
    return int(datetime(year, month, day, hour, minute, second, tzinfo=UTC).timestamp())


START_EPOCH = str(_at(10))  # 2026-01-01T10:00:00Z
END_EPOCH = str(_at(12))  # 2026-01-01T12:00:00Z


def _conversation(identifier: str, updated_at: int, **fields: Any) -> dict[str, Any]:
    """One sanitized Intercom conversation; ``fields`` override the declared defaults."""
    declared: dict[str, Any] = {
        "type": "conversation",
        "id": identifier,
        "created_at": updated_at - 60,
        "updated_at": updated_at,
        "waiting_since": None,
        "snoozed_until": None,
        "open": False,
        "state": "closed",
        "read": True,
        "priority": "none",
        "title": f"Conversation {identifier}",
        "admin_assignee_id": 88001,
        "team_assignee_id": 5017691,
        "source": {"type": "email", "id": "403918346", "body": "<p>sanitized</p>"},
        "contacts": {
            "type": "contact.list",
            "contacts": [{"type": "contact", "id": f"usr-{identifier}"}],
        },
        "custom_attributes": {"sentiment": "happy"},
        "statistics": {"conversation_count": 1},
    }
    declared.update(fields)
    return declared


def _page(
    conversations: list[dict[str, Any]], *, next_cursor: str | None = None
) -> tuple[int, str]:
    pages: dict[str, Any] = {"type": "pages", "page": 1, "per_page": 150}
    if next_cursor is not None:
        pages["next"] = {"page": 2, "starting_after": next_cursor}
    payload = {
        "type": "conversation.list",
        "pages": pages,
        "total_count": len(conversations),
        "conversations": conversations,
    }
    return 200, json.dumps(payload)


ROWS: list[dict[str, Any]] = [
    _conversation("conv-a", _at(10, 30)),
    _conversation("conv-b", _at(11, 30)),
]


class _FakeTransport:
    """Records every call; replays canned ``(status, body)`` pairs (or empty pages)."""

    def __init__(
        self,
        responses: list[tuple[int, str]] | None = None,
        *,
        error: Exception | None = None,
    ) -> None:
        self.calls: list[tuple[str, dict[str, str], str]] = []
        self._responses = list(responses) if responses is not None else None
        self._error = error

    def __call__(self, url: str, headers: dict[str, str], body: str) -> tuple[int, str]:
        self.calls.append((url, dict(headers), body))
        if self._error is not None:
            raise self._error
        if self._responses is None:
            return _page([])
        if self._responses:
            return self._responses.pop(0)
        raise AssertionError(f"unexpected transport call: {url}")


def _connector(transport: _FakeTransport | None = None) -> IntercomConnector:
    return IntercomConnector(
        TOKEN,
        BASE_URL,
        transport=transport if transport is not None else _FakeTransport(),
    )


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_intercom_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("BALT_INTERCOM_ACCESS_TOKEN", "BALT_INTERCOM_BASE_URL"):
        monkeypatch.delenv(name, raising=False)


# --- scaffold (1.1) ----------------------------------------------------------


def test_declares_fixed_utc_conversations_spec() -> None:
    spec = CONVERSATIONS_SPEC
    assert spec.name == "conversations"
    assert spec.partition_by == ("event_date",)
    assert spec.write_mode == "overwrite_partition"
    assert spec.schema.field("event_date").type == pa.date32()
    for field in spec.schema:
        if isinstance(field.type, pa.TimestampType):
            assert field.type.tz == "UTC"


def test_stream_spec_construction_rejects_non_utc_timestamps() -> None:
    naive = pa.schema([pa.field("updated_at", pa.timestamp("us"))])
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(name="conversations", schema=naive)


def test_streams_declares_conversations_spec() -> None:
    assert _connector().streams() == (CONVERSATIONS_SPEC,)


# --- settings class (1.2) -----------------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_INTERCOM_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_INTERCOM_BASE_URL", "https://api.eu.intercom.io")
    settings = IntercomSettings()  # no connector arguments involved
    assert settings.access_token == "env-token"
    assert settings.base_url == "https://api.eu.intercom.io"
    for name, variable in (
        ("access_token", "BALT_INTERCOM_ACCESS_TOKEN"),
        ("base_url", "BALT_INTERCOM_BASE_URL"),
    ):
        description = IntercomSettings.model_fields[name].description or ""
        assert variable in description


# --- configuration (1.2) ------------------------------------------------------


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_INTERCOM_ACCESS_TOKEN", "env-token")
    transport = _FakeTransport()
    list(IntercomConnector(transport=transport).extract("conversations", WINDOW))
    url, headers, _ = transport.calls[0]
    assert url == SEARCH_URL  # default regional host
    assert headers["Authorization"] == "Bearer env-token"


def test_constructor_config_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_INTERCOM_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_INTERCOM_BASE_URL", "https://api.eu.intercom.io")
    transport = _FakeTransport()
    connector = IntercomConnector(TOKEN, "https://api.au.intercom.io", transport=transport)
    list(connector.extract("conversations", WINDOW))
    url, headers, _ = transport.calls[0]
    assert url.startswith("https://api.au.intercom.io/")  # constructor wins over env
    assert headers["Authorization"] == f"Bearer {TOKEN}"


def test_missing_config_names_environment_variable() -> None:
    connector = IntercomConnector(transport=_FakeTransport())
    with pytest.raises(ValueError, match="BALT_INTERCOM_ACCESS_TOKEN"):
        connector.extract("conversations", WINDOW)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'conversations'" in str(excinfo.value)


# --- request construction (2.1) ----------------------------------------------


def test_transport_receives_url_headers_and_body() -> None:
    transport = _FakeTransport()
    list(_connector(transport).extract("conversations", WINDOW))
    url, headers, body = transport.calls[0]
    assert url == SEARCH_URL
    assert headers["Authorization"] == f"Bearer {TOKEN}"
    assert headers["Content-Type"] == "application/json"
    assert headers["Intercom-Version"] == "2.19"
    request = json.loads(body)
    assert request["query"] == {
        "operator": "AND",
        "value": [
            {"field": "updated_at", "operator": ">=", "value": START_EPOCH},
            {"field": "updated_at", "operator": "<", "value": END_EPOCH},
        ],
    }
    assert request["sort"] == {"field": "updated_at", "order": "ascending"}
    assert request["pagination"] == {"per_page": 150}


# --- window semantics (2.2) ---------------------------------------------------


def test_boundary_conversations_kept_and_dropped() -> None:
    conversations = [
        _conversation("conv-0959", _at(9, 59)),  # below start
        _conversation("conv-1000", _at(10)),  # == start, kept
        _conversation("conv-1159", _at(11, 59)),  # in window
        _conversation("conv-1200", _at(12)),  # == end, dropped
    ]
    transport = _FakeTransport([_page(conversations)])
    rows = _rows_of(_connector(transport).extract("conversations", WINDOW))
    assert [row["id"] for row in rows] == ["conv-1000", "conv-1159"]


def test_sub_second_bounds_send_a_superset_and_stay_exact() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, 10, 0, 0, 500000, tzinfo=UTC),
        end=datetime(2026, 1, 1, 12, 0, 0, 500000, tzinfo=UTC),
    )
    conversations = [
        _conversation("conv-a", _at(10)),  # 10:00:00 — below start
        _conversation("conv-b", _at(10, 0, 1)),  # 10:00:01 — in window
        _conversation("conv-c", _at(12)),  # 12:00:00 — below end, in window
        _conversation("conv-d", _at(12, 0, 1)),  # 12:00:01 — at/after end
    ]
    transport = _FakeTransport([_page(conversations)])
    rows = _rows_of(_connector(transport).extract("conversations", window))
    assert [row["id"] for row in rows] == ["conv-b", "conv-c"]
    filters = json.loads(transport.calls[0][2])["query"]["value"]
    # floor(start) and ceil(end): server filters fetch a superset of [start, end)
    assert filters[0]["value"] == str(int(window.start.timestamp()))
    assert filters[1]["value"] == str(int(window.end.timestamp()) + 1)


def test_historical_window_is_independent_of_now() -> None:
    window = ExtractWindow(
        start=datetime(2023, 6, 15, tzinfo=UTC),
        end=datetime(2023, 6, 16, tzinfo=UTC),
    )
    conversations = [
        _conversation("conv-old", _at(8, day=15, month=6, year=2023)),
        _conversation("conv-new", _at(8, day=16, month=6, year=2023)),  # outside
    ]
    transport = _FakeTransport([_page(conversations)])
    rows = _rows_of(_connector(transport).extract("conversations", window))
    assert [row["id"] for row in rows] == ["conv-old"]
    filters = json.loads(transport.calls[0][2])["query"]["value"]
    assert filters[0]["value"] == str(_at(0, day=15, month=6, year=2023))
    assert filters[1]["value"] == str(_at(0, day=16, month=6, year=2023))


def test_multi_cursor_window_emits_all_conversations_once() -> None:
    page1 = [
        _conversation("conv-a", _at(10, 5)),
        _conversation("conv-b", _at(10, 15)),
    ]
    page2 = [
        _conversation("conv-b", _at(10, 15)),  # overlapping cursor page: same id again
        _conversation("conv-c", _at(10, 25)),
    ]
    page3 = [_conversation("conv-d", _at(11, 59))]
    transport = _FakeTransport(
        [
            _page(page1, next_cursor="cursor-1"),
            _page(page2, next_cursor="cursor-2"),
            _page(page3),
        ]
    )
    rows = _rows_of(_connector(transport).extract("conversations", WINDOW))
    assert [row["id"] for row in rows] == ["conv-a", "conv-b", "conv-c", "conv-d"]
    assert len(transport.calls) == 3
    first, second, third = (json.loads(call[2]) for call in transport.calls)
    assert "starting_after" not in first["pagination"]
    assert second["pagination"]["starting_after"] == "cursor-1"
    assert third["pagination"]["starting_after"] == "cursor-2"


def test_early_stop_requests_no_further_page() -> None:
    in_window = _conversation("conv-a", _at(10, 5))
    at_end = _conversation("conv-b", _at(12))  # == window end
    beyond = _conversation("conv-c", _at(13))
    transport = _FakeTransport(
        [
            _page([in_window, at_end], next_cursor="cursor-1"),
            _page([at_end, beyond], next_cursor="cursor-2"),
        ]
    )
    rows = _rows_of(_connector(transport).extract("conversations", WINDOW))
    assert [row["id"] for row in rows] == ["conv-a"]
    assert len(transport.calls) == 2  # the page at the window end is never followed


# --- timestamps (2.3) ---------------------------------------------------------


def test_unix_seconds_round_trip_to_utc_timestamp_and_event_date() -> None:
    conversation = _conversation("conv-a", _at(10, 30), waiting_since=_at(10))
    transport = _FakeTransport([_page([conversation])])
    rows = _rows_of(_connector(transport).extract("conversations", WINDOW))
    assert rows[0]["created_at"] == datetime(2026, 1, 1, 10, 29, tzinfo=UTC)
    assert rows[0]["updated_at"] == datetime(2026, 1, 1, 10, 30, tzinfo=UTC)
    assert rows[0]["waiting_since"] == datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
    assert rows[0]["event_date"] == date(2026, 1, 1)


# --- ordering and batching (2.4) ----------------------------------------------


def test_ties_across_page_boundaries_emitted_in_stable_id_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("balt.connectors.intercom.connector._BATCH_ROWS", 2)
    page1 = [
        _conversation("conv-c", _at(10, 30)),  # tie on updated_at, out of id order
        _conversation("conv-a", _at(10, 30)),
    ]
    page2 = [
        _conversation("conv-d", _at(10, 30)),
        _conversation("conv-b", _at(10, 30)),
        _conversation("conv-e", _at(11, 59)),  # sorts after the tie group
    ]
    transport = _FakeTransport([_page(page1, next_cursor="cursor-1"), _page(page2)])
    batches = list(_connector(transport).extract("conversations", WINDOW))
    rows = [row for batch in batches for row in batch.to_pylist()]
    assert [row["id"] for row in rows] == ["conv-a", "conv-b", "conv-c", "conv-d", "conv-e"]
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(CONVERSATIONS_SPEC.schema, check_metadata=False)


# --- schema drift (2.2, 4.4) ---------------------------------------------------


def test_extra_response_fields_absent_from_output() -> None:
    conversation = _conversation("conv-a", _at(10, 30))
    conversation["ticket"] = {"id": "tkt-1", "type": "ticket"}
    conversation["conversation_rating"] = {"rating": 5}
    conversation["topics"] = {"group_id": "grp-1"}
    transport = _FakeTransport([_page([conversation])])
    batches = list(_connector(transport).extract("conversations", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(CONVERSATIONS_SPEC.schema, check_metadata=False)
    for name in ("custom_attributes", "statistics", "ticket", "conversation_rating", "topics"):
        assert name not in batches[0].schema.names
    assert "source" not in batches[0].schema.names  # only source_type is declared
    assert batches[0].column("source_type").to_pylist() == ["email"]


def test_declared_missing_field_raises_with_zero_batches() -> None:
    conversation = _conversation("conv-a", _at(10, 30))
    del conversation["state"]  # absent from every conversation: schema drift
    transport = _FakeTransport([_page([conversation])])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="state") as excinfo:
        emitted.extend(_connector(transport).extract("conversations", WINDOW))
    assert "'conversations'" in str(excinfo.value)
    assert emitted == []


def test_missing_updated_at_on_one_conversation_raises_with_zero_batches() -> None:
    conversation = _conversation("conv-a", _at(10, 30))
    del conversation["updated_at"]
    transport = _FakeTransport([_page([conversation])])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="updated_at") as excinfo:
        emitted.extend(_connector(transport).extract("conversations", WINDOW))
    assert "'conversations'" in str(excinfo.value)
    assert emitted == []


def test_record_level_sparsity_is_not_schema_drift() -> None:
    titled = _conversation("conv-a", _at(10, 30))
    nulled = _conversation("conv-b", _at(10, 45), title=None)
    untitled = _conversation("conv-c", _at(11))
    del untitled["title"]
    transport = _FakeTransport([_page([titled, nulled, untitled])])
    rows = _rows_of(_connector(transport).extract("conversations", WINDOW))
    assert [row["title"] for row in rows] == ["Conversation conv-a", None, None]


# --- failure translation (3.1) ------------------------------------------------


@pytest.mark.parametrize(
    ("code", "message"),
    [
        ("invalid_query", "Ensure 'field', 'operator', 'value' are present"),
        ("invalid_field", "foo is not a valid search field"),
    ],
)
def test_invalid_search_raises_with_status_endpoint_and_code(code: str, message: str) -> None:
    body = json.dumps({"type": "error.list", "errors": [{"code": code, "message": message}]})
    transport = _FakeTransport([(400, body)])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        emitted.extend(_connector(transport).extract("conversations", WINDOW))
    text = str(excinfo.value)
    assert "400" in text
    assert "/conversations/search" in text
    assert code in text
    assert message in text
    assert emitted == []  # a failed page emits nothing


def test_unauthorized_raises_with_status_endpoint_and_code() -> None:
    error = {"code": "unauthorized", "message": "Access Token Invalid"}
    body = json.dumps({"type": "error.list", "errors": [error]})
    transport = _FakeTransport([(401, body)])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError) as excinfo:
        emitted.extend(_connector(transport).extract("conversations", WINDOW))
    text = str(excinfo.value)
    assert "401" in text
    assert "/conversations/search" in text
    assert "unauthorized" in text
    assert "Access Token Invalid" in text
    assert "BALT_INTERCOM_ACCESS_TOKEN" in text
    assert emitted == []


def test_api_plan_restricted_raises_with_status_endpoint_and_code() -> None:
    error = {"code": "api_plan_restricted", "message": "The response format is not available."}
    body = json.dumps({"type": "error.list", "errors": [error]})
    transport = _FakeTransport([(403, body)])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError) as excinfo:
        emitted.extend(_connector(transport).extract("conversations", WINDOW))
    text = str(excinfo.value)
    assert "403" in text
    assert "/conversations/search" in text
    assert "api_plan_restricted" in text
    assert emitted == []


def test_non_2xx_with_plain_body_raises_with_status_endpoint_and_snippet() -> None:
    transport = _FakeTransport([(503, "upstream connect error")])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        emitted.extend(_connector(transport).extract("conversations", WINDOW))
    text = str(excinfo.value)
    assert "503" in text
    assert "/conversations/search" in text
    assert "upstream connect error" in text
    assert emitted == []


def test_transport_failure_raises_connection_error() -> None:
    transport = _FakeTransport(error=urllib.error.URLError("timed out"))
    with pytest.raises(ConnectionError, match="timed out") as excinfo:
        list(_connector(transport).extract("conversations", WINDOW))
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)


@pytest.mark.parametrize("body", ["<html>not json</html>", '["not", "an", "object"]'])
def test_malformed_payload_raises_value_error_without_batches(body: str) -> None:
    transport = _FakeTransport([(200, body)])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="JSON"):
        emitted.extend(_connector(transport).extract("conversations", WINDOW))
    assert emitted == []


# --- contract acceptance (4.1-4.4) --------------------------------------------


def test_populated_window_passes_contract() -> None:
    counts = assert_connector_contract(_connector(_FakeTransport([_page(ROWS)])), WINDOW)
    assert counts == {"conversations": len(ROWS)}
    rows = _rows_of(_connector(_FakeTransport([_page(ROWS)])).extract("conversations", WINDOW))
    assert rows[0]["updated_at"] == datetime(2026, 1, 1, 10, 30, tzinfo=UTC)
    assert rows[0]["event_date"] == date(2026, 1, 1)


def test_empty_window_yields_valid_zero_row_stream() -> None:
    connector = _connector()  # replays empty pages forever
    spec = connector.streams()[0]
    assert list(connector.extract("conversations", WINDOW)) == []
    table = to_table(spec, connector.extract("conversations", WINDOW))
    assert table.num_rows == 0
    assert table.schema.equals(spec.schema, check_metadata=False)
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"conversations": 0}


def test_idempotent_rerun_emits_identical_batches() -> None:
    transport = _FakeTransport([_page(ROWS), _page(ROWS)])
    connector = _connector(transport)
    first = _rows_of(connector.extract("conversations", WINDOW))
    second = _rows_of(connector.extract("conversations", WINDOW))
    assert first == second
    assert [row["id"] for row in first] == ["conv-a", "conv-b"]
