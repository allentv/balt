"""Unit tests for the Algolia connector: checklist cases + drift scenarios.

The official client is faked at the ``_client`` factory seam (no network is
involved): the fake stands in for an in-memory index serving cursor pages of
raw hits through ``browse``/``close`` while recording every method call and
every ``browse_params`` payload. The five-case checklist from AGENTS.md
(populated / empty / idempotent / error / schema drift) is joined by config
precedence, cursor-loop pagination, server-side window narrowing, time-encoding
conversion, objectID sort determinism, read-only call surface, and batching.
"""

import sys
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.algolia import AlgoliaConnector, AlgoliaStream
from balt.connectors.algolia import connector as algolia_connector
from balt.connectors.algolia.connector import AlgoliaSettings
from balt.contracts import ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

SCHEMA = pa.schema(
    [
        pa.field("event_ts", pa.timestamp("us", tz="UTC")),
        pa.field("title", pa.string()),
    ]
)

SPEC = StreamSpec(name="events", schema=SCHEMA)

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)

ENV_VARS = ("BALT_ALGOLIA_APP_ID", "BALT_ALGOLIA_API_KEY", "BALT_ALGOLIA_INDEX")

BASE_HITS: list[dict[str, Any]] = [
    {"objectID": "o-1", "event_ts": "2026-01-01T10:30:00+00:00", "title": "row o-1"},
    {"objectID": "o-2", "event_ts": "2026-01-01T11:30:00+00:00", "title": "row o-2"},
]

PAGES = list[tuple[list[dict[str, Any]], str | None]]


class _Unreachable(Exception):
    """Stand-in for ``algoliasearch.http.exceptions.AlgoliaUnreachableHostException``."""


class _ApiError(Exception):
    """Stand-in for ``algoliasearch.http.exceptions.RequestException``."""


_ERRORS = SimpleNamespace(
    AlgoliaUnreachableHostException=_Unreachable,
    RequestException=_ApiError,
)


class _FakeClient:
    """In-memory index standing in for ``SearchClientSync``.

    Serves cursor pages of raw hits statelessly (resolution by cursor, so
    reruns replay from the first page), records every method call and the
    ``(index, browse_params)`` of each request, and raises ``error`` on
    browse when given one.
    """

    def __init__(self, pages: PAGES, error: Exception | None = None) -> None:
        self.pages = pages
        self.error = error
        self.calls: list[str] = []
        self.browse_requests: list[tuple[str, dict[str, Any]]] = []
        self.credentials: tuple[str, str] | None = None
        self.closed = False
        self._cursor_targets = {
            next_cursor: position + 1
            for position, (_, next_cursor) in enumerate(pages[:-1])
            if next_cursor
        }

    def browse(self, index_name: str, browse_params: dict[str, Any] | None = None) -> Any:
        self.calls.append("browse")
        params = dict(browse_params or {})
        self.browse_requests.append((index_name, params))
        if self.error is not None:
            raise self.error
        cursor = params.get("cursor")
        target = 0 if cursor is None else self._cursor_targets[cursor]
        hits, next_cursor = self.pages[target]
        return SimpleNamespace(hits=hits, cursor=next_cursor)

    def close(self) -> None:
        self.calls.append("close")
        self.closed = True


def _install(
    monkeypatch: pytest.MonkeyPatch,
    hits: list[dict[str, Any]] | None = None,
    *,
    pages: PAGES | None = None,
    error: Exception | None = None,
) -> _FakeClient:
    """Patch the ``_client`` factory with a fake index; return it."""
    fake = _FakeClient(pages if pages is not None else [(list(hits or ()), None)], error)

    def client(app_id: str, api_key: str) -> tuple[_FakeClient, SimpleNamespace]:
        fake.credentials = (app_id, api_key)
        return fake, _ERRORS

    monkeypatch.setattr(algolia_connector, "_client", client)
    return fake


def _stream(
    spec: StreamSpec | None = None,
    *,
    time_encoding: str = "iso8601",
    time_field: str = "event_ts",
    index: str | None = None,
) -> AlgoliaStream:
    return AlgoliaStream(
        spec=spec if spec is not None else SPEC,
        time_field=time_field,
        time_encoding=time_encoding,
        index=index,
    )


def _connector(
    streams: tuple[AlgoliaStream, ...] | None = None,
    app_id: str | None = "ctor-app",
    api_key: str | None = "ctor-key",
    index: str | None = "ctor-index",
) -> AlgoliaConnector:
    return AlgoliaConnector(
        streams=streams if streams is not None else (_stream(),),
        app_id=app_id,
        api_key=api_key,
        index=index,
    )


def rows_of(*batches: pa.RecordBatch) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ambient BALT_ALGOLIA_* variables must not leak into configuration tests."""
    for name in ENV_VARS:
        monkeypatch.delenv(name, raising=False)


# --- configuration ----------------------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ALGOLIA_APP_ID", "env-app")
    monkeypatch.setenv("BALT_ALGOLIA_API_KEY", "env-key")
    settings = AlgoliaSettings()  # no connector arguments involved
    assert (settings.app_id, settings.api_key) == ("env-app", "env-key")
    for field in ("app_id", "api_key", "index"):
        description = AlgoliaSettings.model_fields[field].description or ""
        assert f"BALT_ALGOLIA_{field.upper()}" in description


def test_env_only_resolution_used_when_constructor_omits_everything(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BALT_ALGOLIA_APP_ID", "env-app")
    monkeypatch.setenv("BALT_ALGOLIA_API_KEY", "env-key")
    monkeypatch.setenv("BALT_ALGOLIA_INDEX", "env-index")
    fake = _install(monkeypatch, BASE_HITS)
    list(_connector(app_id=None, api_key=None, index=None).extract("events", WINDOW))
    assert fake.credentials == ("env-app", "env-key")
    assert fake.browse_requests[0][0] == "env-index"


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ALGOLIA_APP_ID", "env-app")
    monkeypatch.setenv("BALT_ALGOLIA_API_KEY", "env-key")
    monkeypatch.setenv("BALT_ALGOLIA_INDEX", "env-index")
    fake = _install(monkeypatch, BASE_HITS)
    list(_connector().extract("events", WINDOW))
    assert fake.credentials == ("ctor-app", "ctor-key")
    assert fake.browse_requests[0][0] == "ctor-index"


def test_stream_index_wins_over_constructor_and_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BALT_ALGOLIA_INDEX", "env-index")
    fake = _install(monkeypatch, BASE_HITS)
    connector = _connector(streams=(_stream(index="stream-index"),))
    list(connector.extract("events", WINDOW))
    assert fake.browse_requests[0][0] == "stream-index"


@pytest.mark.parametrize(
    ("env", "missing"),
    [
        ({"BALT_ALGOLIA_API_KEY": "env-key"}, "BALT_ALGOLIA_APP_ID"),
        ({"BALT_ALGOLIA_APP_ID": "env-app"}, "BALT_ALGOLIA_API_KEY"),
    ],
)
def test_missing_credentials_name_environment_variable(
    monkeypatch: pytest.MonkeyPatch, env: dict[str, str], missing: str
) -> None:
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    connector = _connector(app_id=None, api_key=None, index="ctor-index")
    with pytest.raises(ValueError, match=missing):
        connector.extract("events", WINDOW)


def test_missing_index_names_environment_variable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ALGOLIA_APP_ID", "env-app")
    monkeypatch.setenv("BALT_ALGOLIA_API_KEY", "env-key")
    connector = _connector(index=None)  # default stream also carries no index
    with pytest.raises(ValueError, match="BALT_ALGOLIA_INDEX"):
        connector.extract("events", WINDOW)


def test_config_error_raised_before_client_is_built(monkeypatch: pytest.MonkeyPatch) -> None:
    def client_before_config(*args: object) -> Any:
        pytest.fail(f"client built before config resolution: {args}")

    monkeypatch.setattr(algolia_connector, "_client", client_before_config)
    with pytest.raises(ValueError, match="BALT_ALGOLIA_APP_ID"):
        _connector(app_id=None, api_key=None, index="ctor-index").extract("events", WINDOW)


def test_missing_extra_names_the_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "algoliasearch",
        "algoliasearch.search",
        "algoliasearch.search.client",
        "algoliasearch.http",
        "algoliasearch.http.exceptions",
    ):
        monkeypatch.setitem(sys.modules, name, None)
    with pytest.raises(ImportError, match=r"balt-etl\[algolia\]"):
        _connector().extract("events", WINDOW)


def test_unknown_stream_rejected() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'events'" in str(excinfo.value)  # names the configured streams


def test_duplicate_stream_names_rejected_at_construction() -> None:
    with pytest.raises(ValueError, match="duplicate stream name"):
        _connector(streams=(_stream(), _stream()))


def test_bad_time_encoding_rejected_at_construction() -> None:
    with pytest.raises(ValueError, match="invalid time_encoding"):
        _stream(time_encoding="unix_ms")


# --- failure translation -----------------------------------------------------


def test_unreachable_host_is_translated_and_chained(monkeypatch: pytest.MonkeyPatch) -> None:
    failure = _Unreachable("all hosts failed")
    fake = _install(monkeypatch, error=failure)
    with pytest.raises(ConnectionError, match="algolia connection failed") as excinfo:
        list(_connector().extract("events", WINDOW))
    assert excinfo.value.__cause__ is failure
    assert fake.closed


def test_api_error_is_translated_and_chained(monkeypatch: pytest.MonkeyPatch) -> None:
    failure = _ApiError("Index not found")
    fake = _install(monkeypatch, error=failure)
    with pytest.raises(ConnectionError, match="algolia browse failed") as excinfo:
        list(_connector().extract("events", WINDOW))
    assert "Index not found" in str(excinfo.value)  # preserves the API message
    assert excinfo.value.__cause__ is failure
    assert fake.closed


def test_client_closed_after_success(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(monkeypatch, BASE_HITS)
    list(_connector().extract("events", WINDOW))
    assert fake.closed


def test_client_closed_after_validation_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    hit = {"objectID": "o-1", "event_ts": "2026-01-01T10:30:00+00:00"}  # no title
    fake = _install(monkeypatch, [hit])
    with pytest.raises(ValueError, match="title"):
        list(_connector().extract("events", WINDOW))
    assert fake.closed


# --- window semantics ---------------------------------------------------------


def test_populated_window_passes_contract(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, BASE_HITS)
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": len(BASE_HITS)}


def test_empty_window_yields_valid_zero_row_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    outside = [{"objectID": "o-1", "event_ts": "2026-01-01T09:00:00+00:00", "title": "early"}]
    _install(monkeypatch, outside)
    assert list(_connector().extract("events", WINDOW)) == []
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": 0}


def test_boundary_records_are_half_open(monkeypatch: pytest.MonkeyPatch) -> None:
    hits = [
        {"objectID": "o-0", "event_ts": "2026-01-01T09:59:00+00:00", "title": "before"},
        {"objectID": "o-1", "event_ts": "2026-01-01T10:00:00+00:00", "title": "start"},
        {"objectID": "o-2", "event_ts": "2026-01-01T11:59:00+00:00", "title": "last"},
        {"objectID": "o-3", "event_ts": "2026-01-01T12:00:00+00:00", "title": "end"},
    ]
    _install(monkeypatch, hits)
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [row["title"] for row in rows] == ["start", "last"]


def test_missing_time_field_is_excluded(monkeypatch: pytest.MonkeyPatch) -> None:
    hits: list[dict[str, Any]] = [
        {"objectID": "o-1", "title": "no time attribute"},  # absent
        {"objectID": "o-2", "event_ts": None, "title": "NULL time"},  # NULL
        {"objectID": "o-3", "event_ts": "2026-01-01T10:30:00+00:00", "title": "kept"},
    ]
    _install(monkeypatch, hits)
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [row["title"] for row in rows] == ["kept"]


def test_unparseable_time_raises_naming_stream_and_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hits = [{"objectID": "o-1", "event_ts": "yesterday", "title": "bad"}]
    fake = _install(monkeypatch, hits)
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in _connector().extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    message = str(excinfo.value)
    assert "events" in message  # names the stream
    assert "o-1" in message  # names the record
    assert fake.closed


def test_time_encodings_select_the_same_window(monkeypatch: pytest.MonkeyPatch) -> None:
    instants = [
        datetime(2026, 1, 1, 9, 59, tzinfo=UTC),
        datetime(2026, 1, 1, 10, 0, tzinfo=UTC),
        datetime(2026, 1, 1, 11, 59, tzinfo=UTC),
        datetime(2026, 1, 1, 12, 0, tzinfo=UTC),
    ]
    hits: list[dict[str, Any]] = [
        {
            "objectID": str(index),
            "id": str(index),
            "sec": int(when.timestamp()),
            "millis": int(when.timestamp() * 1000),
            "iso": when.strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        for index, when in enumerate(instants, start=1)
    ]
    _install(monkeypatch, hits)
    streams = tuple(
        _stream(
            spec=StreamSpec(
                name=f"as_{field}",
                schema=pa.schema(
                    [
                        pa.field("id", pa.string()),
                        pa.field(field, pa.timestamp("us", tz="UTC")),
                    ]
                ),
                primary_key=("id",),
            ),
            time_field=field,
            time_encoding=encoding,
        )
        for field, encoding in (
            ("sec", "epoch_seconds"),
            ("millis", "epoch_millis"),
            ("iso", "iso8601"),
        )
    )
    connector = _connector(streams=streams)
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"as_sec": 2, "as_millis": 2, "as_iso": 2}
    selected = {
        name: [row["id"] for row in rows_of(*connector.extract(name, WINDOW))]
        for name in counts
    }
    assert selected == {"as_sec": ["2", "3"], "as_millis": ["2", "3"], "as_iso": ["2", "3"]}


def test_historical_window_is_independent_of_current_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hits = [{"objectID": "o-1", "event_ts": "2020-06-01T12:00:00+00:00", "title": "old"}]
    _install(monkeypatch, hits)
    past = ExtractWindow(
        start=datetime(2020, 6, 1, tzinfo=UTC),
        end=datetime(2020, 6, 2, tzinfo=UTC),
    )
    counts = assert_connector_contract(_connector(), past)
    assert counts == {"events": 1}


# --- server-side narrowing ------------------------------------------------------


def test_epoch_seconds_stream_pushes_window_down(monkeypatch: pytest.MonkeyPatch) -> None:
    hits = [{"objectID": "o-1", "event_ts": int(WINDOW.start.timestamp()) + 60, "title": "row"}]
    fake = _install(monkeypatch, hits)
    connector = _connector(streams=(_stream(time_encoding="epoch_seconds"),))
    list(connector.extract("events", WINDOW))
    params = fake.browse_requests[0][1]
    assert params["numericFilters"] == [
        f"event_ts >= {int(WINDOW.start.timestamp())}",
        f"event_ts < {int(WINDOW.end.timestamp())}",
    ]


def test_epoch_millis_stream_pushes_window_down_in_milliseconds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hits = [{"objectID": "o-1", "event_ts": int(WINDOW.start.timestamp() * 1000) + 60_000, "title": "row"}]
    fake = _install(monkeypatch, hits)
    connector = _connector(streams=(_stream(time_encoding="epoch_millis"),))
    list(connector.extract("events", WINDOW))
    params = fake.browse_requests[0][1]
    assert params["numericFilters"] == [
        f"event_ts >= {int(WINDOW.start.timestamp() * 1000)}",
        f"event_ts < {int(WINDOW.end.timestamp() * 1000)}",
    ]


def test_iso8601_stream_browses_without_numeric_narrowing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _install(monkeypatch, BASE_HITS)
    list(_connector().extract("events", WINDOW))
    params = fake.browse_requests[0][1]
    assert "numericFilters" not in params
    assert params["query"] == ""  # an export, not a search
    assert params["attributesToRetrieve"] == list(SCHEMA.names)


# --- cursor-loop pagination ------------------------------------------------------


def test_cursor_loop_follows_cursor_across_pages(monkeypatch: pytest.MonkeyPatch) -> None:
    first = [{"objectID": "o-1", "event_ts": "2026-01-01T10:15:00+00:00", "title": "page 1"}]
    second = [{"objectID": "o-2", "event_ts": "2026-01-01T10:45:00+00:00", "title": "page 2"}]
    fake = _install(monkeypatch, pages=[(first, "cursor-1"), (second, None)])
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [row["title"] for row in rows] == ["page 1", "page 2"]
    assert len(fake.browse_requests) == 2
    assert "cursor" not in fake.browse_requests[0][1]
    assert fake.browse_requests[1][1]["cursor"] == "cursor-1"
    assert fake.calls == ["browse", "browse", "close"]


def test_only_browse_and_client_lifecycle_are_called(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(monkeypatch, BASE_HITS)
    list(_connector().extract("events", WINDOW))
    assert fake.calls == ["browse", "close"]  # no write/indexing method ever invoked


# --- determinism -----------------------------------------------------------------


def test_records_are_sorted_by_object_id(monkeypatch: pytest.MonkeyPatch) -> None:
    ranking_order = [
        {"objectID": "o-3", "event_ts": "2026-01-01T10:30:00+00:00", "title": "row o-3"},
        {"objectID": "o-1", "event_ts": "2026-01-01T11:30:00+00:00", "title": "row o-1"},
        {"objectID": "o-2", "event_ts": "2026-01-01T11:00:00+00:00", "title": "row o-2"},
    ]
    _install(monkeypatch, ranking_order)
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [row["title"] for row in rows] == ["row o-1", "row o-2", "row o-3"]


def test_idempotent_rerun_emits_identical_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, BASE_HITS)
    expected = [
        {
            "event_ts": datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
            "title": "row o-1",
        },
        {
            "event_ts": datetime(2026, 1, 1, 11, 30, tzinfo=UTC),
            "title": "row o-2",
        },
    ]
    first = rows_of(*_connector().extract("events", WINDOW))
    second = rows_of(*_connector().extract("events", WINDOW))
    assert first == second == expected


# --- batching ----------------------------------------------------------------------


def test_batching_at_two_rows_keeps_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    hits = [
        {"objectID": f"o-{i}", "event_ts": f"2026-01-01T10:0{i}:00+00:00", "title": f"row {i}"}
        for i in range(1, 6)
    ]
    _install(monkeypatch, hits)
    monkeypatch.setattr(algolia_connector, "_BATCH_ROWS", 2)
    batches = list(_connector().extract("events", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    assert all(batch.schema.equals(SCHEMA, check_metadata=False) for batch in batches)


# --- schema drift ------------------------------------------------------------------


def test_source_gained_field_leaves_stream_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    hit = {**BASE_HITS[0], "newly_added_col": "ignored"}
    _install(monkeypatch, [hit])
    batches = list(_connector().extract("events", WINDOW))
    assert batches[0].schema.equals(SCHEMA, check_metadata=False)
    assert "newly_added_col" not in batches[0].to_pylist()[0]


def test_declared_column_missing_raises_with_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hit = {"objectID": "o-1", "event_ts": "2026-01-01T10:30:00+00:00"}  # no title
    fake = _install(monkeypatch, [hit])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in _connector().extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    message = str(excinfo.value)
    assert "events" in message  # names the stream
    assert "title" in message  # names the missing column
    assert fake.closed
