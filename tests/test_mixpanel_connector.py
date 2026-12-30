"""Unit tests for the Mixpanel connector: AGENTS.md's five mandated cases.

Covers the populated window, the empty (zero-row) window, idempotent rerun,
error handling (malformed payloads and HTTP failures), and schema drift —
plus the request shape (day range, `time_in_ms`, `project_id`, Basic auth,
no `limit`), the exact half-open `[start, end)` trim, JSONL decoding,
projection rules, deterministic ordering, batching, and configuration
precedence. HTTP is reached only through the injectable transport seam, so
every response is a sanitized inline fixture and no network is involved.
"""

import base64
import json
import urllib.error
from collections.abc import Iterable, Mapping
from datetime import UTC, date, datetime, timedelta
from typing import Any
from urllib.parse import parse_qs, urlparse

import pyarrow as pa
import pytest

from balt.connectors.mixpanel import (
    EVENTS_SPEC,
    MixpanelConnector,
    MixpanelSettings,
    TransportResponse,
)
from balt.contracts import ExtractWindow
from balt.testing import assert_connector_contract

USERNAME = "svc-user"
SECRET = "svc-secret"
PROJECT_ID = "12345"
DEFAULT_HOST = "https://data.mixpanel.com"
EU_HOST = "https://data-eu.mixpanel.com"
EXPORT_PATH = "/api/2.0/export"

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

#: Two morning hours: [10:00, 12:00) on 2026-01-01 (fetches that one day).
WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)

def _ms(moment: datetime) -> int:
    return int((moment - _EPOCH) / timedelta(milliseconds=1))


def _event(
    moment: datetime,
    *,
    name: str = "page_view",
    distinct_id: str = "user-1",
    insert_id: str | None = None,
    session_id: str | None = "session-1",
    extra: Mapping[str, Any] | None = None,
    omit: tuple[str, ...] = (),
) -> dict[str, Any]:
    """One sanitized raw export line: ``{"event", "properties": {...}}``."""
    properties: dict[str, Any] = {
        "time": _ms(moment),
        "distinct_id": distinct_id,
        "$insert_id": insert_id if insert_id is not None else f"ins-{_ms(moment)}",
        "mp_processing_time_ms": _ms(moment) + 25,
    }
    if session_id is not None:
        properties["$session_id"] = session_id
    if extra is not None:
        properties.update(extra)
    for key in omit:
        properties.pop(key, None)
    return {"event": name, "properties": properties}


def _body(*events: dict[str, Any]) -> str:
    return "".join(json.dumps(event) + "\n" for event in events)


def _basic(username: str = USERNAME, secret: str = SECRET) -> str:
    return "Basic " + base64.b64encode(f"{username}:{secret}".encode()).decode("ascii")


class _FakeTransport:
    """Records every call; replays canned responses (or an empty 200 by default)."""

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
            return TransportResponse(status=200, body="")
        if self._responses:
            return self._responses.pop(0)
        raise AssertionError(f"unexpected transport call: {url}")


def _connector(
    transport: _FakeTransport | None = None, host: str | None = None
) -> MixpanelConnector:
    return MixpanelConnector(
        USERNAME,
        SECRET,
        PROJECT_ID,
        host,
        transport=transport if transport is not None else _FakeTransport(),
    )


def _rows_of(batches: Iterable[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "BALT_MIXPANEL_USERNAME",
        "BALT_MIXPANEL_SECRET",
        "BALT_MIXPANEL_PROJECT_ID",
        "BALT_MIXPANEL_HOST",
    ):
        monkeypatch.delenv(name, raising=False)


# --- settings class and configuration precedence (1.2) ----------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_MIXPANEL_USERNAME", "env-user")
    monkeypatch.setenv("BALT_MIXPANEL_SECRET", "env-secret")
    monkeypatch.setenv("BALT_MIXPANEL_PROJECT_ID", "env-project")
    monkeypatch.setenv("BALT_MIXPANEL_HOST", EU_HOST)
    settings = MixpanelSettings()  # no connector arguments involved
    assert settings.username == "env-user"
    assert settings.secret == "env-secret"
    assert settings.project_id == "env-project"
    assert settings.host == EU_HOST
    for field_name, variable in (
        ("username", "BALT_MIXPANEL_USERNAME"),
        ("secret", "BALT_MIXPANEL_SECRET"),
        ("project_id", "BALT_MIXPANEL_PROJECT_ID"),
        ("host", "BALT_MIXPANEL_HOST"),
    ):
        description = MixpanelSettings.model_fields[field_name].description or ""
        assert variable in description


def test_host_defaults_to_default_host() -> None:
    assert MixpanelSettings(username="u", secret="s", project_id="p").host == DEFAULT_HOST


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_MIXPANEL_USERNAME", "env-user")
    monkeypatch.setenv("BALT_MIXPANEL_SECRET", "env-secret")
    monkeypatch.setenv("BALT_MIXPANEL_PROJECT_ID", "env-project")
    transport = _FakeTransport()
    connector = MixpanelConnector(transport=transport)
    _rows_of(connector.extract("events", WINDOW))
    url, headers = transport.calls[0]
    assert headers["Authorization"] == _basic("env-user", "env-secret")
    assert parse_qs(urlparse(url).query)["project_id"] == ["env-project"]


def test_constructor_config_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_MIXPANEL_USERNAME", "env-user")
    monkeypatch.setenv("BALT_MIXPANEL_SECRET", "env-secret")
    monkeypatch.setenv("BALT_MIXPANEL_PROJECT_ID", "env-project")
    transport = _FakeTransport()
    connector = MixpanelConnector(
        USERNAME, SECRET, PROJECT_ID, transport=transport
    )
    _rows_of(connector.extract("events", WINDOW))
    url, headers = transport.calls[0]
    assert headers["Authorization"] == _basic()
    assert parse_qs(urlparse(url).query)["project_id"] == [PROJECT_ID]


@pytest.mark.parametrize(
    ("config", "missing"),
    [
        ({"secret": SECRET, "project_id": PROJECT_ID}, "BALT_MIXPANEL_USERNAME"),
        ({"username": USERNAME, "project_id": PROJECT_ID}, "BALT_MIXPANEL_SECRET"),
        ({"username": USERNAME, "secret": SECRET}, "BALT_MIXPANEL_PROJECT_ID"),
    ],
)
def test_missing_config_names_environment_variable(
    config: dict[str, str], missing: str
) -> None:
    connector = MixpanelConnector(**config, transport=_FakeTransport())
    with pytest.raises(ValueError, match=missing):
        connector.extract("events", WINDOW)


def test_streams_declares_events_spec() -> None:
    assert _connector().streams() == (EVENTS_SPEC,)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'events'" in str(excinfo.value)


# --- request construction (2.1) ----------------------------------------------


def test_transport_receives_day_range_time_in_ms_project_id_and_basic_auth() -> None:
    transport = _FakeTransport()
    _rows_of(_connector(transport).extract("events", WINDOW))
    url, headers = transport.calls[0]
    parsed = urlparse(url)
    assert f"{parsed.scheme}://{parsed.netloc}" == DEFAULT_HOST
    assert parsed.path == EXPORT_PATH
    assert parse_qs(parsed.query) == {
        "from_date": ["2026-01-01"],
        "to_date": ["2026-01-01"],
        "time_in_ms": ["true"],
        "project_id": [PROJECT_ID],
    }
    # The 100,000-cap `limit` parameter must never be sent (design Decision 4).
    assert "limit" not in parse_qs(parsed.query)
    assert headers["Authorization"] == _basic()


def test_regional_host_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_MIXPANEL_HOST", EU_HOST)
    transport = _FakeTransport()
    connector = MixpanelConnector(USERNAME, SECRET, PROJECT_ID, transport=transport)
    _rows_of(connector.extract("events", WINDOW))
    assert transport.calls[0][0].startswith(EU_HOST + EXPORT_PATH)


# --- window semantics (2.2) ---------------------------------------------------


def test_half_open_window_filters_boundary_events() -> None:
    """Spec scenario: [10:00, 12:00) keeps 10:00 and 11:59, drops 09:59 and 12:00."""
    transport = _FakeTransport(
        [
            TransportResponse(
                status=200,
                body=_body(
                    _event(datetime(2026, 1, 1, 9, 59, tzinfo=UTC)),
                    _event(datetime(2026, 1, 1, 10, tzinfo=UTC)),
                    _event(datetime(2026, 1, 1, 11, 59, tzinfo=UTC)),
                    _event(datetime(2026, 1, 1, 12, tzinfo=UTC)),
                ),
            )
        ]
    )
    rows = _rows_of(_connector(transport).extract("events", WINDOW))
    assert [row["time"] for row in rows] == [
        datetime(2026, 1, 1, 10, tzinfo=UTC),
        datetime(2026, 1, 1, 11, 59, tzinfo=UTC),
    ]


def test_sub_day_window_over_whole_day_fetch_is_trimmed() -> None:
    """A 30-minute window fetches the whole UTC day, then trims to [10:00, 10:30)."""
    window = ExtractWindow(
        start=datetime(2026, 1, 1, 10, tzinfo=UTC),
        end=datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
    )
    transport = _FakeTransport(
        [
            TransportResponse(
                status=200,
                body=_body(
                    _event(datetime(2026, 1, 1, 0, 0, tzinfo=UTC)),
                    _event(datetime(2026, 1, 1, 10, 15, tzinfo=UTC)),
                    _event(datetime(2026, 1, 1, 23, 59, tzinfo=UTC)),
                ),
            )
        ]
    )
    rows = _rows_of(_connector(transport).extract("events", window))
    assert [row["time"] for row in rows] == [datetime(2026, 1, 1, 10, 15, tzinfo=UTC)]
    params = parse_qs(urlparse(transport.calls[0][0]).query)
    assert params["from_date"] == ["2026-01-01"]
    assert params["to_date"] == ["2026-01-01"]


def test_boundary_days_trimmed_across_two_day_fetch() -> None:
    """Inclusive Jan 1 -> Jan 2 fetch: only events inside [Jan1 10:00, Jan2 10:00)."""
    window = ExtractWindow(
        start=datetime(2026, 1, 1, 10, tzinfo=UTC),
        end=datetime(2026, 1, 2, 10, tzinfo=UTC),
    )
    transport = _FakeTransport(
        [
            TransportResponse(
                status=200,
                body=_body(
                    _event(datetime(2026, 1, 1, 9, 59, tzinfo=UTC)),
                    _event(datetime(2026, 1, 1, 10, tzinfo=UTC)),
                    _event(datetime(2026, 1, 2, 9, 59, tzinfo=UTC)),
                    _event(datetime(2026, 1, 2, 10, tzinfo=UTC)),
                ),
            )
        ]
    )
    rows = _rows_of(_connector(transport).extract("events", window))
    assert [row["time"] for row in rows] == [
        datetime(2026, 1, 1, 10, tzinfo=UTC),
        datetime(2026, 1, 2, 9, 59, tzinfo=UTC),
    ]
    params = parse_qs(urlparse(transport.calls[0][0]).query)
    assert params["from_date"] == ["2026-01-01"]
    assert params["to_date"] == ["2026-01-02"]


def test_historical_window_is_independent_of_current_time() -> None:
    window = ExtractWindow(
        start=datetime(2025, 6, 15, 12, tzinfo=UTC),
        end=datetime(2025, 6, 15, 13, tzinfo=UTC),
    )
    transport = _FakeTransport(
        [
            TransportResponse(
                status=200,
                body=_body(
                    _event(datetime(2025, 6, 15, 12, 30, tzinfo=UTC)),
                    _event(datetime(2025, 6, 15, 14, tzinfo=UTC)),
                ),
            )
        ]
    )
    rows = _rows_of(_connector(transport).extract("events", window))
    assert [row["time"] for row in rows] == [datetime(2025, 6, 15, 12, 30, tzinfo=UTC)]
    params = parse_qs(urlparse(transport.calls[0][0]).query)
    assert params["from_date"] == ["2025-06-15"]
    assert params["to_date"] == ["2025-06-15"]


# --- JSONL decoding (2.3) -----------------------------------------------------


def test_multi_line_response_contributes_every_event() -> None:
    events = tuple(
        _event(datetime(2026, 1, 1, 10, minute, tzinfo=UTC)) for minute in (0, 15, 30, 45, 59)
    )
    transport = _FakeTransport([TransportResponse(status=200, body=_body(*events))])
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"events": 5}


def test_malformed_line_raises_with_zero_batches() -> None:
    good = json.dumps(_event(datetime(2026, 1, 1, 10, 30, tzinfo=UTC)))
    transport = _FakeTransport([TransportResponse(status=200, body=good + "\nnot json\n")])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="line 2") as excinfo:
        emitted.extend(_connector(transport).extract("events", WINDOW))
    assert "not valid JSON" in str(excinfo.value)
    assert emitted == []


def test_non_object_line_raises_with_zero_batches() -> None:
    transport = _FakeTransport([TransportResponse(status=200, body='["array"]\n')])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="expected a JSON object"):
        emitted.extend(_connector(transport).extract("events", WINDOW))
    assert emitted == []


# --- projection and the half-open filter (2.4) --------------------------------


def test_undeclared_properties_leave_stream_unchanged() -> None:
    event = _event(
        datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
        extra={"plan": "pro", "$os": "iOS", "url": "/home"},
    )
    transport = _FakeTransport([TransportResponse(status=200, body=_body(event))])
    batches = list(_connector(transport).extract("events", WINDOW))
    assert batches[0].schema.equals(EVENTS_SPEC.schema, check_metadata=False)
    assert batches[0].schema.names == EVENTS_SPEC.schema.names
    row = batches[0].to_pylist()[0]
    # Undeclared properties ride inside the JSON column, never as columns.
    assert '"plan":"pro"' in row["properties"]
    assert '"$os":"iOS"' in row["properties"]


def test_missing_declared_field_raises_with_zero_batches() -> None:
    event = _event(
        datetime(2026, 1, 1, 10, 30, tzinfo=UTC), omit=("distinct_id",)
    )
    transport = _FakeTransport([TransportResponse(status=200, body=_body(event))])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="declared field 'distinct_id'") as excinfo:
        emitted.extend(_connector(transport).extract("events", WINDOW))
    assert "'events'" in str(excinfo.value)
    assert emitted == []


def test_missing_time_field_raises_with_zero_batches() -> None:
    event = _event(datetime(2026, 1, 1, 10, 30, tzinfo=UTC), omit=("time",))
    transport = _FakeTransport([TransportResponse(status=200, body=_body(event))])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="declared field 'time'"):
        emitted.extend(_connector(transport).extract("events", WINDOW))
    assert emitted == []


def test_session_id_absent_maps_to_null() -> None:
    event = _event(
        datetime(2026, 1, 1, 10, 30, tzinfo=UTC), session_id=None
    )
    transport = _FakeTransport([TransportResponse(status=200, body=_body(event))])
    rows = _rows_of(_connector(transport).extract("events", WINDOW))
    assert rows[0]["session_id"] is None


def test_properties_rendered_as_canonical_compact_json() -> None:
    event = _event(
        datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
        extra={"url": "/home", "plan": "pro"},
    )
    transport = _FakeTransport([TransportResponse(status=200, body=_body(event))])
    rows = _rows_of(_connector(transport).extract("events", WINDOW))
    rendered = rows[0]["properties"]
    assert isinstance(rendered, str)
    assert " " not in rendered  # compact: no spaces
    assert '"plan":"pro"' in rendered
    assert '"url":"/home"' in rendered
    # Sorted keys: the `$`-specials sort before the lettered properties.
    assert rendered.startswith('{"$insert_id"')
    assert rendered.index('"$insert_id"') < rendered.index('"distinct_id"')
    assert rendered.index('"distinct_id"') < rendered.index('"plan"')


# --- ordering and batching (2.5) ----------------------------------------------


def test_shuffled_input_emits_deterministic_order() -> None:
    events = [
        _event(datetime(2026, 1, 1, 10, 5, tzinfo=UTC), insert_id="ins-b"),
        _event(datetime(2026, 1, 1, 10, 4, tzinfo=UTC), insert_id="ins-z"),
        _event(datetime(2026, 1, 1, 10, 6, tzinfo=UTC), insert_id="ins-c"),
        _event(datetime(2026, 1, 1, 10, 5, tzinfo=UTC), insert_id="ins-a"),
        # Same (time, insert_id): the event name tie-breaks.
        _event(
            datetime(2026, 1, 1, 10, 5, tzinfo=UTC),
            name="a_event",
            insert_id="ins-a",
        ),
    ]
    transport = _FakeTransport([TransportResponse(status=200, body=_body(*events))])
    rows = _rows_of(_connector(transport).extract("events", WINDOW))
    assert [(row["time"], row["insert_id"], row["event"]) for row in rows] == [
        (datetime(2026, 1, 1, 10, 4, tzinfo=UTC), "ins-z", "page_view"),
        (datetime(2026, 1, 1, 10, 5, tzinfo=UTC), "ins-a", "a_event"),
        (datetime(2026, 1, 1, 10, 5, tzinfo=UTC), "ins-a", "page_view"),
        (datetime(2026, 1, 1, 10, 5, tzinfo=UTC), "ins-b", "page_view"),
        (datetime(2026, 1, 1, 10, 6, tzinfo=UTC), "ins-c", "page_view"),
    ]


def test_rows_chunk_into_batches_at_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.mixpanel.connector._BATCH_ROWS", 2)
    events = tuple(
        _event(datetime(2026, 1, 1, 10, minute, tzinfo=UTC)) for minute in (0, 15, 30, 45, 59)
    )
    transport = _FakeTransport([TransportResponse(status=200, body=_body(*events))])
    batches = list(_connector(transport).extract("events", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(EVENTS_SPEC.schema, check_metadata=False)


# --- failure translation (3.1) ------------------------------------------------


@pytest.mark.parametrize("status", [401, 403])
def test_auth_failures_raise_permission_error_with_status_and_detail(status: int) -> None:
    transport = _FakeTransport(
        [TransportResponse(status=status, body='{"error": "invalid credentials"}')]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError) as excinfo:
        emitted.extend(_connector(transport).extract("events", WINDOW))
    assert str(status) in str(excinfo.value)
    assert "invalid credentials" in str(excinfo.value)
    assert emitted == []


def test_400_raises_with_status_and_detail() -> None:
    transport = _FakeTransport(
        [TransportResponse(status=400, body='{"error": "invalid date format"}')]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        emitted.extend(_connector(transport).extract("events", WINDOW))
    assert "400" in str(excinfo.value)
    assert "invalid date format" in str(excinfo.value)
    assert emitted == []


def test_429_raises_without_retrying_in_place() -> None:
    transport = _FakeTransport([TransportResponse(status=429, body="rate limit")])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        emitted.extend(_connector(transport).extract("events", WINDOW))
    assert "429" in str(excinfo.value)
    assert "not retried" in str(excinfo.value)
    assert emitted == []


@pytest.mark.parametrize("status", [500, 504])
def test_server_errors_raise_with_status_and_detail(status: int) -> None:
    transport = _FakeTransport([TransportResponse(status=status, body="Gateway timeout")])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        emitted.extend(_connector(transport).extract("events", WINDOW))
    assert str(status) in str(excinfo.value)
    assert "Gateway timeout" in str(excinfo.value)
    assert emitted == []


def test_transport_failure_raises_connection_error() -> None:
    transport = _FakeTransport(error=urllib.error.URLError("timed out"))
    with pytest.raises(ConnectionError) as excinfo:
        _connector(transport).extract("events", WINDOW)
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") ------


def test_1_populated_window_matches_spec() -> None:
    """Case 1 — populated window matching spec.schema."""
    events = (
        _event(datetime(2026, 1, 1, 9, 59, tzinfo=UTC)),  # outside: trimmed
        _event(
            datetime(2026, 1, 1, 10, tzinfo=UTC),
            name="app_open",
            insert_id="ins-a",
        ),
        _event(
            datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
            name="purchase",
            insert_id="ins-b",
            extra={"plan": "pro"},
        ),
        _event(datetime(2026, 1, 1, 11, 59, tzinfo=UTC), insert_id="ins-c"),
        _event(datetime(2026, 1, 1, 12, tzinfo=UTC), insert_id="ins-d"),  # outside
    )
    body = _body(*events)
    # The contract harness and the row assertions below each need one response.
    transport = _FakeTransport(
        [TransportResponse(status=200, body=body), TransportResponse(status=200, body=body)]
    )
    connector = _connector(transport)
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"events": 3}
    rows = _rows_of(connector.extract("events", WINDOW))
    assert [row["time"] for row in rows] == [
        datetime(2026, 1, 1, 10, tzinfo=UTC),
        datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
        datetime(2026, 1, 1, 11, 59, tzinfo=UTC),
    ]
    assert [row["event"] for row in rows] == ["app_open", "purchase", "page_view"]
    assert [row["insert_id"] for row in rows] == ["ins-a", "ins-b", "ins-c"]
    assert rows[0]["distinct_id"] == "user-1"
    assert rows[0]["session_id"] == "session-1"
    assert rows[1]["event_date"] == date(2026, 1, 1)
    assert '"plan":"pro"' in rows[1]["properties"]


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    connector = _connector()  # default fake transport answers an empty 200
    assert list(connector.extract("events", WINDOW)) == []
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"events": 0}


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    events = tuple(
        _event(datetime(2026, 1, 1, 10, minute, tzinfo=UTC))
        for minute in (45, 0, 30, 15)  # deliberately shuffled source order
    )
    body = _body(*events)
    transport = _FakeTransport(
        [TransportResponse(status=200, body=body), TransportResponse(status=200, body=body)]
    )
    connector = _connector(transport)
    first = list(connector.extract("events", WINDOW))
    second = list(connector.extract("events", WINDOW))
    assert first == second
    assert [row["time"] for row in _rows_of(first)] == [
        datetime(2026, 1, 1, 10, minute, tzinfo=UTC) for minute in (0, 15, 30, 45)
    ]


@pytest.mark.parametrize(
    ("response", "error_type", "needle"),
    [
        (
            TransportResponse(status=200, body="<html>not json</html>"),
            ValueError,
            "not valid JSON",
        ),
        (
            TransportResponse(status=401, body='{"error": "invalid credentials"}'),
            PermissionError,
            "invalid credentials",
        ),
    ],
)
def test_4_error_handling_raises_with_zero_batches(
    response: TransportResponse, error_type: type[Exception], needle: str
) -> None:
    """Case 4 — a failed payload or HTTP status emits zero batches."""
    transport = _FakeTransport([response])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(error_type, match=needle):
        emitted.extend(_connector(transport).extract("events", WINDOW))
    assert emitted == []


def test_5_schema_drift_missing_declared_column_raises_zero_batches() -> None:
    """Case 5 — added source properties are dropped; a missing declared column raises."""
    enriched = _event(
        datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
        extra={"brand_new_property": "added-after-declaration"},
    )
    transport = _FakeTransport([TransportResponse(status=200, body=_body(enriched))])
    batches = list(_connector(transport).extract("events", WINDOW))
    assert batches[0].schema.equals(EVENTS_SPEC.schema, check_metadata=False)
    assert "brand_new_property" not in batches[0].schema.names

    incomplete = _event(
        datetime(2026, 1, 1, 10, 30, tzinfo=UTC), omit=("distinct_id",)
    )
    transport = _FakeTransport([TransportResponse(status=200, body=_body(incomplete))])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="distinct_id"):
        emitted.extend(_connector(transport).extract("events", WINDOW))
    assert emitted == []
