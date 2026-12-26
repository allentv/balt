"""Unit tests for the Typeform connector: checklist cases + drift and error scenarios.

HTTP is fully mocked through the injectable ``transport=`` seam with sanitized
inline JSON fixtures — no network access, no real credentials.

Response timestamps are written as Typeform's ISO-8601 ``...Z`` strings, and
every expectation derives from tz-aware UTC wall-clock times rather than
hand-copied literals.
"""

import json
import urllib.parse
from collections.abc import Callable, Mapping
from datetime import date, datetime, timezone
from typing import Any
from urllib.error import URLError

import pyarrow as pa
import pytest

from balt import ExtractWindow
from balt.connectors.typeform import (
    TypeformApiError,
    TypeformConnector,
    TypeformSettings,
    responses_stream_spec,
)
from balt.connectors.typeform.connector import Transport
from balt.contracts import StreamSpec
from balt.testing import assert_connector_contract

UTC = timezone.utc

TOKEN = "tf-sanitized-test-token"
FEEDBACK = "form-feedback"
REVIEWS = "form-reviews"

WINDOW = ExtractWindow(
    start=datetime(2023, 11, 14, 22, 0, tzinfo=UTC),
    end=datetime(2023, 11, 14, 23, 0, tzinfo=UTC),
    partition_column="event_date",
)

_TS_BEFORE = "2023-11-14T21:59:59Z"
_TS_START = "2023-11-14T22:00:00Z"
_TS_MICRO = "2023-11-14T22:13:20.123456Z"
_TS_LATER = "2023-11-14T22:30:00Z"
_TS_END = "2023-11-14T23:00:00Z"
_TS_AFTER = "2023-11-14T23:00:01Z"


def _response(response_id: str, submitted_at: str, **fields: Any) -> dict[str, Any]:
    item: dict[str, Any] = {
        "token": f"tok-{response_id}",
        "response_id": response_id,
        "submitted_at": submitted_at,
        "landed_at": "2023-11-14T21:59:30Z",
        "answers": [
            {"field": {"id": "q1", "type": "opinion_scale"}, "type": "number", "number": 9}
        ],
    }
    item.update(fields)
    return item


# Ascending submissions for one form. Includes responses at both window
# boundaries, past them, and a microsecond-precision timestamp.
_REVIEWS_ITEMS = [
    _response("r-before", _TS_BEFORE),  # submitted_at < start → dropped
    _response("r-start", _TS_START),  # submitted_at == start → kept
    _response("r-micro", _TS_MICRO),
    _response("r-later", _TS_LATER),
    _response("r-end", _TS_END),  # submitted_at == end → dropped
    _response("r-after", _TS_AFTER),  # submitted_at > end → dropped
]
_FEEDBACK_ITEMS = [
    _response("f-first", "2023-11-14T22:01:00Z"),
    _response("f-second", "2023-11-14T22:02:00Z", landed_at="2023-11-14T22:00:30Z"),
]
_ITEMS_BY_FORM = {REVIEWS: _REVIEWS_ITEMS, FEEDBACK: _FEEDBACK_ITEMS}


@pytest.fixture(autouse=True)
def _no_token_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_TYPEFORM_TOKEN", raising=False)


def _ok(items: list[dict[str, Any]]) -> tuple[int, str]:
    payload = {"total_items": len(items), "page_count": 1, "items": items}
    return 200, json.dumps(payload)


class _FakeTransport:
    """Canned-response transport recording every (url, headers) request it receives."""

    def __init__(self, handler: Callable[[str, Mapping[str, str]], tuple[int, str]]) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self._handler = handler

    def __call__(self, url: str, headers: Mapping[str, str]) -> tuple[int, str]:
        self.calls.append((url, dict(headers)))
        return self._handler(url, headers)


def _by_form(items_by_form: dict[str, list[dict[str, Any]]]) -> _FakeTransport:
    """Route each request to canned responses for the form id in the URL path."""

    def handle(url: str, headers: Mapping[str, str]) -> tuple[int, str]:
        form_id = url.split("/forms/", 1)[1].split("/responses", 1)[0]
        return _ok(items_by_form.get(form_id, []))

    return _FakeTransport(handle)


def _connector(
    transport: Transport | None = None,
    *,
    token: str | None = TOKEN,
    forms: dict[str, str] | None = None,
) -> TypeformConnector:
    bound = forms if forms is not None else {"reviews": REVIEWS, "feedback": FEEDBACK}
    return TypeformConnector(
        forms=bound,
        token=token,
        transport=transport if transport is not None else _by_form(_ITEMS_BY_FORM),
    )


def _rows(
    connector: TypeformConnector, stream: str, window: ExtractWindow = WINDOW
) -> list[dict[str, Any]]:
    return [row for batch in connector.extract(stream, window) for row in batch.to_pylist()]


# --- configuration (1.2) ----------------------------------------------------


def test_env_token_used_when_constructor_omits_it(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_TYPEFORM_TOKEN", "tf-env-token")
    transport = _by_form(_ITEMS_BY_FORM)
    counts = assert_connector_contract(_connector(transport, token=None), WINDOW)
    assert counts == {"reviews": 3, "feedback": 2}
    assert transport.calls[0][1]["Authorization"] == "Bearer tf-env-token"


def test_constructor_token_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_TYPEFORM_TOKEN", "tf-env-token")
    transport = _by_form(_ITEMS_BY_FORM)
    list(_connector(transport).extract("reviews", WINDOW))
    assert transport.calls[0][1]["Authorization"] == f"Bearer {TOKEN}"


def test_missing_token_names_environment_variable() -> None:
    transport = _by_form({})
    connector = _connector(transport, token=None)
    with pytest.raises(ValueError, match="BALT_TYPEFORM_TOKEN"):
        connector.extract("reviews", WINDOW)
    assert transport.calls == []  # failed before any request


def test_unknown_stream_lists_configured_names() -> None:
    connector = _connector()
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        connector.extract("nope", WINDOW)
    assert "reviews" in str(excinfo.value)
    assert "feedback" in str(excinfo.value)


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_TYPEFORM_TOKEN", "tf-settings-token")
    settings = TypeformSettings()  # no connector, no other arguments
    assert settings.token == "tf-settings-token"
    description = TypeformSettings.model_fields["token"].description
    assert description is not None
    assert "BALT_TYPEFORM_TOKEN" in description


# --- request construction (2.1) ---------------------------------------------


def test_request_url_carries_auth_and_boundary_parameters() -> None:
    fractional = ExtractWindow(
        start=datetime(2023, 11, 14, 22, 0, 0, 500_000, tzinfo=UTC),
        end=datetime(2023, 11, 14, 23, 0, 0, 250_000, tzinfo=UTC),
        partition_column="event_date",
    )
    transport = _by_form(_ITEMS_BY_FORM)
    list(_connector(transport).extract("reviews", fractional))
    url, headers = transport.calls[0]
    assert url == (
        f"https://api.typeform.com/forms/{REVIEWS}/responses"
        "?since=2023-11-14T22%3A00%3A00&until=2023-11-14T23%3A00%3A01"
        "&page_size=1000&sort=submitted_at%2Casc&response_type=completed"
    )
    params = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
    assert params["since"] == ["2023-11-14T22:00:00"]  # fractional start floored
    assert params["until"] == ["2023-11-14T23:00:01"]  # fractional end ceiled
    assert params["page_size"] == ["1000"]
    assert params["sort"] == ["submitted_at,asc"]
    assert params["response_type"] == ["completed"]
    assert headers["Authorization"] == f"Bearer {TOKEN}"


# --- window semantics (2.2) -------------------------------------------------


def test_boundary_responses_kept_and_dropped() -> None:
    rows = _rows(_connector(forms={"reviews": REVIEWS}), "reviews")
    assert [row["response_id"] for row in rows] == ["r-start", "r-micro", "r-later"]
    assert rows[0]["submitted_at"] == datetime(2023, 11, 14, 22, 0, tzinfo=UTC)


def test_multi_cursor_pagination_emits_every_response() -> None:
    first_page = [_response(f"r{i:04d}", "2023-11-14T22:05:00Z") for i in range(1000)]
    second_page = [
        _response("tail-a", "2023-11-14T22:35:00Z"),
        _response("tail-b", "2023-11-14T22:36:00Z"),
    ]

    def handle(url: str, headers: Mapping[str, str]) -> tuple[int, str]:
        params = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
        if "after" not in params:
            return _ok(first_page)
        assert params["after"] == ["tok-r0999"]  # token of the last received item
        return _ok(second_page)

    transport = _FakeTransport(handle)
    rows = _rows(_connector(transport, forms={"reviews": REVIEWS}), "reviews")
    assert len(transport.calls) == 2
    assert len(rows) == 1002
    assert rows[0]["response_id"] == "r0000"  # ascending across pages
    assert {row["response_id"] for row in rows[-2:]} == {"tail-a", "tail-b"}


def test_repeated_response_across_page_boundary_is_emitted_once() -> None:
    page_one = [_response(f"r{i:04d}", "2023-11-14T22:05:00Z") for i in range(999)]
    shared = _response("r-shared", "2023-11-14T22:06:00Z")
    page_one.append(shared)

    def handle(url: str, headers: Mapping[str, str]) -> tuple[int, str]:
        params = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
        if "after" not in params:
            return _ok(page_one)
        assert params["after"] == ["tok-r-shared"]
        return _ok([shared, _response("r-tail", "2023-11-14T22:37:00Z")])

    transport = _FakeTransport(handle)
    rows = _rows(_connector(transport, forms={"reviews": REVIEWS}), "reviews")
    assert len(rows) == 1001
    assert sum(1 for row in rows if row["response_id"] == "r-shared") == 1


def test_batches_are_capped_at_ten_thousand_rows() -> None:
    items = [_response(f"r{i:05d}", _TS_START) for i in range(10_001)]

    def handle(url: str, headers: Mapping[str, str]) -> tuple[int, str]:
        params = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
        if "after" not in params:
            return _ok(items)
        return _ok([])  # a short page ends pagination

    transport = _FakeTransport(handle)
    connector = _connector(transport, forms={"reviews": REVIEWS})
    batches = list(connector.extract("reviews", WINDOW))
    assert [batch.num_rows for batch in batches] == [10_000, 1]
    spec = responses_stream_spec("reviews")
    assert all(batch.schema.equals(spec.schema, check_metadata=False) for batch in batches)


def test_missing_declared_field_raises_with_zero_batches() -> None:
    item = _response("r-missing", _TS_MICRO)
    del item["answers"]
    transport = _FakeTransport(lambda url, headers: _ok([item]))
    connector = _connector(transport, forms={"reviews": REVIEWS})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="declared field 'answers'") as excinfo:
        for batch in connector.extract("reviews", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert "reviews" in str(excinfo.value)


# --- timestamp round-trip and canonical JSON (2.3) ---------------------------


def test_submitted_at_round_trips_to_exact_utc_timestamp_and_date() -> None:
    may_window = ExtractWindow(
        start=datetime(2026, 5, 4, tzinfo=UTC),
        end=datetime(2026, 5, 5, tzinfo=UTC),
        partition_column="event_date",
    )
    item = _response("r-may", "2026-05-04T10:11:12Z")
    transport = _FakeTransport(lambda url, headers: _ok([item]))
    rows = _rows(_connector(transport, forms={"reviews": REVIEWS}), "reviews", may_window)
    assert rows[0]["submitted_at"] == datetime(2026, 5, 4, 10, 11, 12, tzinfo=UTC)
    assert rows[0]["event_date"] == date(2026, 5, 4)


def test_answers_serialize_to_identical_canonical_json_across_runs() -> None:
    item = _response(
        "r-answers",
        _TS_START,
        answers=[
            {"type": "text", "text": "great", "field": {"type": "short_text", "id": "q1"}}
        ],
    )
    transport = _FakeTransport(lambda url, headers: _ok([item]))
    connector = _connector(transport, forms={"reviews": REVIEWS})
    first = _rows(connector, "reviews")
    second = _rows(connector, "reviews")
    assert first[0]["answers_json"] == second[0]["answers_json"]
    assert first[0]["answers_json"] == (
        '[{"field":{"id":"q1","type":"short_text"},"text":"great","type":"text"}]'
    )


# --- failure translation (3.1) ----------------------------------------------


def test_rejected_token_raises_with_status_and_message() -> None:
    body = json.dumps({"code": "BAD_AUTHORIZATION", "message": "token was rejected"})
    transport = _FakeTransport(lambda url, headers: (401, body))
    connector = _connector(transport, forms={"reviews": REVIEWS})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError) as excinfo:
        for batch in connector.extract("reviews", WINDOW):
            emitted.append(batch)
    message = str(excinfo.value)
    assert "401" in message
    assert "token was rejected" in message
    assert emitted == []


def test_unknown_form_error_names_the_form_id() -> None:
    body = json.dumps({"code": "FORM_NOT_FOUND", "message": "form not found"})
    transport = _FakeTransport(lambda url, headers: (404, body))
    connector = _connector(transport, forms={"reviews": REVIEWS})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(TypeformApiError) as excinfo:
        for batch in connector.extract("reviews", WINDOW):
            emitted.append(batch)
    message = str(excinfo.value)
    assert "404" in message
    assert REVIEWS in message
    assert "form not found" in message
    assert emitted == []


def test_rate_limiting_raises_with_status_and_message() -> None:
    body = json.dumps({"code": "RATE_LIMIT", "message": "slow down"})
    transport = _FakeTransport(lambda url, headers: (429, body))
    connector = _connector(transport, forms={"reviews": REVIEWS})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(TypeformApiError) as excinfo:
        for batch in connector.extract("reviews", WINDOW):
            emitted.append(batch)
    message = str(excinfo.value)
    assert "429" in message
    assert "rate limit" in message.lower()
    assert "slow down" in message
    assert emitted == []


def test_malformed_json_body_raises_parse_error() -> None:
    transport = _FakeTransport(lambda url, headers: (200, "<html>bad gateway</html>"))
    connector = _connector(transport, forms={"reviews": REVIEWS})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="malformed payload"):
        for batch in connector.extract("reviews", WINDOW):
            emitted.append(batch)
    assert emitted == []


def test_non_object_payload_raises_parse_error() -> None:
    transport = _FakeTransport(lambda url, headers: (200, "[1, 2, 3]"))
    connector = _connector(transport, forms={"reviews": REVIEWS})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="expected a JSON object"):
        for batch in connector.extract("reviews", WINDOW):
            emitted.append(batch)
    assert emitted == []


def test_transport_failure_raises_connection_error_with_context() -> None:
    def handle(url: str, headers: Mapping[str, str]) -> tuple[int, str]:
        raise URLError("dns failure")

    transport = _FakeTransport(handle)
    connector = _connector(transport, forms={"reviews": REVIEWS})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="typeform responses request failed"):
        for batch in connector.extract("reviews", WINDOW):
            emitted.append(batch)
    assert emitted == []


# --- contract acceptance (4.1-4.3) ------------------------------------------


def test_populated_window_passes_contract() -> None:
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"reviews": 3, "feedback": 2}


def test_empty_window_yields_valid_zero_row_stream() -> None:
    connector = _connector(_by_form({}))
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"reviews": 0, "feedback": 0}
    batches = list(connector.extract("reviews", WINDOW))
    assert batches == []


def test_idempotent_rerun_emits_identical_batches() -> None:
    connector = _connector()
    first = [batch.to_pylist() for batch in connector.extract("reviews", WINDOW)]
    second = [batch.to_pylist() for batch in connector.extract("reviews", WINDOW)]
    assert first  # the rerun compared real rows, not two empty results
    assert first == second


# --- schema drift (4.4) -----------------------------------------------------


def test_undeclared_fields_leave_stream_unchanged() -> None:
    item = _response(
        "r-extra",
        _TS_MICRO,
        metadata={"score": 1},
        hidden={"visitor_id": "v-1"},
        calculated={"score": 90},
        variables={"variant": "A"},
        landing_id="land-1",
    )
    transport = _FakeTransport(lambda url, headers: _ok([item]))
    connector = _connector(transport, forms={"reviews": REVIEWS})
    batches = list(connector.extract("reviews", WINDOW))
    spec = responses_stream_spec("reviews")
    assert batches
    for batch in batches:
        assert batch.schema.equals(spec.schema, check_metadata=False)
    assert "metadata" not in batches[0].schema.names
    assert "token" not in batches[0].schema.names
    assert batches[0].to_pylist()[0]["response_id"] == "r-extra"


def test_declared_field_missing_from_payload_raises_with_zero_batches() -> None:
    item = _response("r-nosubmit", _TS_START)
    del item["submitted_at"]
    transport = _FakeTransport(lambda url, headers: _ok([item]))
    connector = _connector(transport, forms={"reviews": REVIEWS})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="declared field 'submitted_at'") as excinfo:
        for batch in connector.extract("reviews", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert "reviews" in str(excinfo.value)


def test_sparse_nullable_landed_at_emits_null() -> None:
    with_landed = _response("r-landed", _TS_START)
    without_landed = _response("r-nolanded", _TS_LATER)
    del without_landed["landed_at"]
    transport = _FakeTransport(lambda url, headers: _ok([with_landed, without_landed]))
    rows = _rows(_connector(transport, forms={"reviews": REVIEWS}), "reviews")
    by_id = {row["response_id"]: row for row in rows}
    assert by_id["r-landed"]["landed_at"] == datetime(2023, 11, 14, 21, 59, 30, tzinfo=UTC)
    assert by_id["r-nolanded"]["landed_at"] is None


# --- scaffold verification (1.1) --------------------------------------------


def test_stream_spec_rejects_non_utc_timestamps() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(name="naive", schema=pa.schema([pa.field("event_ts", pa.timestamp("us"))]))
