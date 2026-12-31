"""Unit tests for the Elasticsearch connector: checklist cases + drift scenarios.

The official client is faked by injecting a stand-in ``elasticsearch`` module
into ``sys.modules`` (no cluster, no package): the fake factory records the URL
and auth kwargs it was constructed with and yields an in-memory client
implementing ``open_point_in_time``/``search``/``close_point_in_time``, where
``search`` honors the range query, ``source`` projection, sort, and
``search_after`` pagination like a real cluster. The five-case checklist from
AGENTS.md (populated / empty / idempotent / error / schema drift) is joined by
configuration precedence, boundary and time-encoding conversion, multi-page
determinism, PIT lifecycle, source projection, and batching cases.
"""

import sys
from datetime import UTC, datetime
from types import ModuleType
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.elasticsearch import ElasticsearchConnector, ElasticsearchStream
from balt.contracts import ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("event_date", pa.string()),
        pa.field("event_ts", pa.timestamp("us", tz="UTC")),
        pa.field("payload", pa.string()),
    ]
)

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)

_ENV_VARS = (
    "BALT_ELASTICSEARCH_URL",
    "BALT_ELASTICSEARCH_API_KEY",
    "BALT_ELASTICSEARCH_USERNAME",
    "BALT_ELASTICSEARCH_PASSWORD",
)


@pytest.fixture(autouse=True)
def _no_elasticsearch_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ambient BALT_ELASTICSEARCH_* variables must not leak into configuration tests."""
    for name in _ENV_VARS:
        monkeypatch.delenv(name, raising=False)


def _doc(ident: str, event_ts: str | None, **extra: str) -> dict[str, Any]:
    source: dict[str, Any] = {
        "id": ident,
        "event_date": "2026-01-01",
        "payload": ident,
    }
    if event_ts is not None:
        source["event_ts"] = event_ts
    source.update(extra)
    return {"_id": ident, "_source": source}


DOCS: list[dict[str, Any]] = [
    _doc("1", "2026-01-01T10:30:00Z"),
    _doc("2", "2026-01-01T11:30:00Z"),
]


def _iso_to_utc(text: str) -> datetime:
    candidate = text[:-1] + "+00:00" if text.endswith("Z") else text
    when = datetime.fromisoformat(candidate)
    return when.replace(tzinfo=UTC) if when.tzinfo is None else when.astimezone(UTC)


class _FakeConnectionError(Exception):
    """Stand-in for the client's transport-level ConnectionError."""


class _FakeApiError(Exception):
    """Stand-in for the client's ApiError (failed PIT/search requests)."""


class _FakeClient:
    """In-memory index standing in for ``Elasticsearch(...)``.

    ``search`` mimics a real cluster: it applies the range query in the bounds'
    own domain (numeric for epoch bounds, parsed instants for ISO ones,
    passing through any value it cannot compare so the connector's exact
    client-side filter stays in charge of boundaries), projects ``_source`` to
    the requested fields (unless ``ignore_source_filter`` simulates a source
    that returns everything), sorts by the requested field with ``_shard_doc``
    identity as tiebreaker, honors ``search_after`` continuation, and returns
    a fresh ``pit_id`` on every page.
    """

    def __init__(
        self,
        docs: list[dict[str, Any]] | None = None,
        *,
        pit_error: Exception | None = None,
        search_error: Exception | None = None,
        fail_on_call: int = 1,
        close_pit_error: Exception | None = None,
        ignore_source_filter: bool = False,
    ) -> None:
        self.docs = list(docs or [])
        self.pit_error = pit_error
        self.search_error = search_error
        self.fail_on_call = fail_on_call
        self.close_pit_error = close_pit_error
        self.ignore_source_filter = ignore_source_filter
        self._shard_doc = {id(doc): index for index, doc in enumerate(self.docs)}
        self.pit_counter = 1
        self.url: str | None = None
        self.init_kwargs: dict[str, Any] = {}
        self.open_calls: list[dict[str, Any]] = []
        self.search_calls: list[dict[str, Any]] = []
        self.closed_pit_ids: list[Any] = []
        self.closed = False

    # --- the client surface the connector uses -------------------------------

    def open_point_in_time(self, *, index: str, keep_alive: str) -> str:
        if self.pit_error is not None:
            raise self.pit_error
        self.open_calls.append({"index": index, "keep_alive": keep_alive})
        self.pit_counter = 1
        return f"pit-{self.pit_counter}"

    def search(
        self,
        *,
        pit: dict[str, Any],
        query: dict[str, Any],
        sort: list[Any],
        size: int,
        source: list[str],
        search_after: list[Any] | None = None,
    ) -> dict[str, Any]:
        self.search_calls.append(
            {
                "pit": dict(pit),
                "query": query,
                "sort": sort,
                "size": size,
                "source": list(source),
                "search_after": search_after,
            }
        )
        if self.search_error is not None and len(self.search_calls) >= self.fail_on_call:
            raise self.search_error
        range_clause: dict[str, Any] = query.get("range", {})
        ordered = [
            doc
            for doc in self.docs
            if all(self._server_keeps(doc, field, bounds) for field, bounds in range_clause.items())
        ]
        sort_field = next(iter(sort[0]))
        ordered.sort(key=lambda doc: self._sort_key(doc, sort_field))
        if search_after is not None:
            ordered = [
                doc for doc in ordered if self._sort_values(doc, sort_field) > search_after
            ]
        page = ordered[:size]
        hits: list[dict[str, Any]] = []
        for doc in page:
            projected = doc["_source"]
            if not self.ignore_source_filter:
                projected = {column: projected[column] for column in source if column in projected}
            hits.append(
                {
                    "_id": doc["_id"],
                    "_source": projected,
                    "sort": self._sort_values(doc, sort_field),
                }
            )
        self.pit_counter += 1
        return {"pit_id": f"pit-{self.pit_counter}", "hits": {"hits": hits}}

    def close_point_in_time(self, *, id: str) -> dict[str, Any]:
        if self.close_pit_error is not None:
            raise self.close_pit_error
        self.closed_pit_ids.append(id)
        return {"succeeded": True}

    def close(self) -> None:
        self.closed = True

    # --- cluster behavior helpers ---------------------------------------------

    @staticmethod
    def _server_keeps(doc: dict[str, Any], field: str, bounds: dict[str, Any]) -> bool:
        """Whether a real cluster's range query would return ``doc``.

        Values that cannot be compared against the bounds pass through: the
        connector's exact filter (or its unparseable-time error) decides.
        """
        value = doc["_source"].get(field)
        gte, lt = bounds.get("gte"), bounds.get("lt")
        if isinstance(gte, str) or isinstance(lt, str):
            if not isinstance(value, str):
                return True
            try:
                when = _iso_to_utc(value)
                low = _iso_to_utc(gte) if isinstance(gte, str) else None
                high = _iso_to_utc(lt) if isinstance(lt, str) else None
            except ValueError:
                return True
            if low is not None and when < low:
                return False
            if high is not None and when >= high:
                return False
            return True
        try:
            number = float(value)
        except (TypeError, ValueError):
            return True
        if gte is not None and number < float(gte):
            return False
        if lt is not None and number >= float(lt):
            return False
        return True

    @staticmethod
    def _sort_key(doc: dict[str, Any], field: str) -> tuple[int, Any]:
        value = doc["_source"].get(field)
        if isinstance(value, str):
            try:
                return (0, _iso_to_utc(value))
            except ValueError:
                return (1, 0)  # unparseable sorts last; the connector rejects it anyway
        if isinstance(value, int | float):
            return (0, float(value))
        return (1, 0)  # missing/NULL sorts last, like a real cluster's `missing: _last`

    def _sort_values(self, doc: dict[str, Any], field: str) -> list[Any]:
        return [self._sort_key(doc, field), self._shard_doc[id(doc)]]


def _install(
    monkeypatch: pytest.MonkeyPatch,
    docs: list[dict[str, Any]] | None = None,
    **client_kwargs: Any,
) -> _FakeClient:
    """Inject a stand-in ``elasticsearch`` module whose factory yields a fake over ``docs``."""
    client = _FakeClient(docs, **client_kwargs)
    module = ModuleType("elasticsearch")

    def factory(url: str, **kwargs: Any) -> _FakeClient:
        client.url = url
        client.init_kwargs = kwargs
        return client

    for attribute, value in (
        ("Elasticsearch", factory),
        ("ConnectionError", _FakeConnectionError),
        ("ApiError", _FakeApiError),
    ):
        setattr(module, attribute, value)
    monkeypatch.setitem(sys.modules, "elasticsearch", module)
    return client


def _spec(name: str = "events", schema: pa.Schema = SCHEMA) -> StreamSpec:
    return StreamSpec(
        name=name,
        schema=schema,
        primary_key=("id",),
        partition_by=("event_date",),
    )


def _stream(
    spec: StreamSpec | None = None,
    *,
    index: str = "logs-*",
    time_encoding: str = "iso8601",
    time_field: str = "event_ts",
) -> ElasticsearchStream:
    return ElasticsearchStream(
        spec=spec if spec is not None else _spec(),
        index=index,
        time_field=time_field,
        time_encoding=time_encoding,
    )


def _connector(
    url: str | None = None,
    *,
    streams: tuple[ElasticsearchStream, ...] | None = None,
) -> ElasticsearchConnector:
    return ElasticsearchConnector(streams=streams if streams is not None else (_stream(),), url=url)


def rows_of(*batches: pa.RecordBatch) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


# --- configuration -----------------------------------------------------------


def test_env_url_used_when_constructor_omits_it(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ELASTICSEARCH_URL", "https://env-host:9200")
    fake = _install(monkeypatch, DOCS)
    list(_connector(url=None).extract("events", WINDOW))
    assert fake.url == "https://env-host:9200"


def test_constructor_url_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ELASTICSEARCH_URL", "https://env-host:9200")
    fake = _install(monkeypatch, DOCS)
    list(_connector(url="https://ctor-host:9200").extract("events", WINDOW))
    assert fake.url == "https://ctor-host:9200"


def test_default_url_when_neither_constructor_nor_env_sets_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _install(monkeypatch, DOCS)
    list(_connector(url=None).extract("events", WINDOW))
    assert fake.url == "http://localhost:9200"


def test_invalid_url_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_ELASTICSEARCH_URL"):
        _connector(url="bogus://host:9200").extract("events", WINDOW)


def test_missing_extra_names_the_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "elasticsearch", None)
    with pytest.raises(ImportError, match=r"balt-etl\[elasticsearch\]"):
        _connector().extract("events", WINDOW)


def test_api_key_authentication_is_passed_through(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ELASTICSEARCH_API_KEY", "key-123")
    fake = _install(monkeypatch, DOCS)
    list(_connector().extract("events", WINDOW))
    assert fake.init_kwargs == {"api_key": "key-123"}


def test_basic_auth_is_passed_through(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ELASTICSEARCH_USERNAME", "elastic")
    monkeypatch.setenv("BALT_ELASTICSEARCH_PASSWORD", "s3cret")
    fake = _install(monkeypatch, DOCS)
    list(_connector().extract("events", WINDOW))
    assert fake.init_kwargs == {"basic_auth": ("elastic", "s3cret")}


def test_api_key_wins_over_basic_auth(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ELASTICSEARCH_API_KEY", "key-123")
    monkeypatch.setenv("BALT_ELASTICSEARCH_USERNAME", "elastic")
    monkeypatch.setenv("BALT_ELASTICSEARCH_PASSWORD", "s3cret")
    fake = _install(monkeypatch, DOCS)
    list(_connector().extract("events", WINDOW))
    assert fake.init_kwargs == {"api_key": "key-123"}  # design: truthy API key, otherwise basic


# --- stream bindings ----------------------------------------------------------


def test_unknown_stream_rejected() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "events" in str(excinfo.value)  # names the declared streams


def test_duplicate_stream_names_rejected_at_construction() -> None:
    with pytest.raises(ValueError, match="duplicate stream name"):
        _connector(streams=(_stream(), _stream()))


def test_bad_time_encoding_rejected_at_construction() -> None:
    with pytest.raises(ValueError, match="invalid time_encoding"):
        _stream(time_encoding="unix_ms")


def test_missing_index_rejected_at_construction() -> None:
    with pytest.raises(ValueError, match="non-empty name or pattern"):
        _stream(index="   ")


def test_time_field_outside_schema_rejected_at_construction() -> None:
    with pytest.raises(ValueError, match="not a declared column"):
        _stream(time_field="not_in_schema")


# --- failure translation -------------------------------------------------------


def test_connection_failure_is_chained(monkeypatch: pytest.MonkeyPatch) -> None:
    failure = _FakeConnectionError("connection refused by server")
    fake = _install(monkeypatch, DOCS, pit_error=failure)
    with pytest.raises(ConnectionError, match="elasticsearch connection failed") as excinfo:
        list(_connector().extract("events", WINDOW))
    assert excinfo.value.__cause__ is failure
    assert fake.closed


def test_search_failure_is_chained_with_zero_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    failure = _FakeApiError("query failed: [parsing_exception]")
    fake = _install(monkeypatch, DOCS, search_error=failure)
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="elasticsearch search failed") as excinfo:
        for batch in _connector().extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    assert excinfo.value.__cause__ is failure
    assert fake.closed


def test_search_failure_on_later_page_emits_zero_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.elasticsearch.connector._PAGE_HITS", 2)
    failure = _FakeApiError("search phase failed")
    docs = [_doc(str(i), f"2026-01-01T10:0{i}:00Z") for i in range(1, 6)]
    fake = _install(monkeypatch, docs, search_error=failure, fail_on_call=2)
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="elasticsearch search failed") as excinfo:
        for batch in _connector().extract("events", WINDOW):
            batches.append(batch)
    assert batches == []  # validation precedes emission: a failed page never leaks a batch
    assert excinfo.value.__cause__ is failure
    assert fake.closed


def test_client_closed_after_success(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(monkeypatch, DOCS)
    list(_connector().extract("events", WINDOW))
    assert fake.closed


def test_client_closed_after_validation_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    doc = _doc("1", "2026-01-01T10:30:00Z")
    del doc["_source"]["payload"]  # in-window document, but missing a declared column
    fake = _install(monkeypatch, [doc])
    with pytest.raises(ValueError, match="payload"):
        list(_connector().extract("events", WINDOW))
    assert fake.closed


def test_pit_close_failure_does_not_fail_the_extract(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(monkeypatch, DOCS, close_pit_error=_FakeApiError("pit already gone"))
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["1", "2"]  # best-effort close never fails the extract
    assert fake.closed_pit_ids == []


# --- window semantics ----------------------------------------------------------


def test_populated_window_passes_contract(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, DOCS)
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": len(DOCS)}


def test_empty_window_yields_valid_zero_row_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, [_doc("1", "2026-01-01T09:00:00Z")])
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": 0}


def test_boundary_records_are_half_open(monkeypatch: pytest.MonkeyPatch) -> None:
    docs = [
        _doc(ident, f"2026-01-01T{ident[:2]}:{ident[2:]}:00Z")
        for ident in ("0959", "1000", "1159", "1200")
    ]
    _install(monkeypatch, docs)
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["1000", "1159"]


def test_exact_client_side_filter_decides_sub_second_boundaries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The server range is floored/ceiled outward; the client-side filter trims its superset."""
    start = datetime(2026, 1, 1, 10, 0, 0, 500_000, tzinfo=UTC)
    end = datetime(2026, 1, 1, 12, 0, 0, 500_000, tzinfo=UTC)
    window = ExtractWindow(start=start, end=end)

    def epoch_doc(ident: str, when: datetime) -> dict[str, Any]:
        return {"_id": ident, "_source": {"id": ident, "event_ts": when.timestamp()}}

    docs = [
        epoch_doc("before", datetime(2026, 1, 1, 9, 59, tzinfo=UTC)),
        epoch_doc("early", datetime(2026, 1, 1, 10, tzinfo=UTC)),
        epoch_doc("atstart", start),
        epoch_doc("in", datetime(2026, 1, 1, 10, 0, 1, tzinfo=UTC)),
        epoch_doc("atend", end),
        epoch_doc("late", datetime(2026, 1, 1, 12, 0, 1, tzinfo=UTC)),
    ]
    _install(monkeypatch, docs)
    spec = StreamSpec(
        name="events",
        schema=pa.schema(
            [
                pa.field("id", pa.string()),
                pa.field("event_ts", pa.timestamp("us", tz="UTC")),
            ]
        ),
        primary_key=("id",),
    )
    stream = _stream(spec=spec, time_encoding="epoch_seconds")
    rows = rows_of(*_connector(streams=(stream,)).extract("events", window))
    # "early" and "atend" are inside the server's floored/ceiled superset but
    # outside [start, end): only the exact client-side filter drops them.
    assert [row["id"] for row in rows] == ["atstart", "in"]


def test_missing_time_field_is_excluded(monkeypatch: pytest.MonkeyPatch) -> None:
    null_doc = _doc("3", None)
    null_doc["_source"]["event_ts"] = None  # NULL rather than absent
    docs = [
        _doc("1", None),  # field absent
        _doc("2", "2026-01-01T10:30:00Z"),  # in window
        null_doc,
    ]
    _install(monkeypatch, docs)
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["2"]


def test_unparseable_time_raises_naming_document_with_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install(monkeypatch, [_doc("7", "yesterday")])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in _connector().extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    message = str(excinfo.value)
    assert "'7'" in message  # names the document _id
    assert "event_ts" in message  # names the field
    assert "events" in message  # names the stream


def test_time_encodings_select_the_same_window(monkeypatch: pytest.MonkeyPatch) -> None:
    instants = [
        datetime(2026, 1, 1, 9, 59, tzinfo=UTC),
        datetime(2026, 1, 1, 10, 0, tzinfo=UTC),
        datetime(2026, 1, 1, 11, 59, tzinfo=UTC),
        datetime(2026, 1, 1, 12, 0, tzinfo=UTC),
    ]
    docs = [
        {
            "_id": str(index),
            "_source": {
                "id": str(index),
                "sec": int(when.timestamp()),
                "millis": int(when.timestamp() * 1000),
                "iso": when.strftime("%Y-%m-%dT%H:%M:%SZ"),
            },
        }
        for index, when in enumerate(instants, start=1)
    ]
    _install(monkeypatch, docs)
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
            index="m-*",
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
    _install(monkeypatch, [_doc("1", "2020-06-01T12:00:00Z")])
    past = ExtractWindow(
        start=datetime(2020, 6, 1, tzinfo=UTC),
        end=datetime(2020, 6, 2, tzinfo=UTC),
    )
    counts = assert_connector_contract(_connector(streams=(_stream(index="old-*"),)), past)
    assert counts == {"events": 1}


# --- point-in-time pagination ---------------------------------------------------


def test_pit_lifecycle_and_search_shape(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(monkeypatch, DOCS)
    list(_connector().extract("events", WINDOW))
    assert fake.open_calls == [{"index": "logs-*", "keep_alive": "1m"}]
    call = fake.search_calls[0]
    assert call["pit"] == {"id": "pit-1", "keep_alive": "1m"}  # a PIT search passes no index
    assert call["sort"] == [
        {"event_ts": {"order": "asc", "unmapped_type": "date"}},
        {"_shard_doc": "asc"},
    ]
    assert call["source"] == list(SCHEMA.names)  # server-side projection to the declared columns
    assert call["search_after"] is None  # first page starts at the top
    assert call["size"] == 1_000
    assert fake.closed_pit_ids == ["pit-2"]  # the refreshed pit_id from the last response


def test_multi_page_window_emits_each_document_once_in_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("balt.connectors.elasticsearch.connector._PAGE_HITS", 2)
    docs = [_doc(str(i), f"2026-01-01T10:0{i}:00Z") for i in range(1, 6)]
    _install(monkeypatch, docs)
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["1", "2", "3", "4", "5"]  # once each, in order


def test_pagination_continues_with_search_after_and_refreshed_pit_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("balt.connectors.elasticsearch.connector._PAGE_HITS", 2)
    docs = [_doc(str(i), f"2026-01-01T10:0{i}:00Z") for i in range(1, 6)]
    fake = _install(monkeypatch, docs)
    list(_connector().extract("events", WINDOW))
    assert len(fake.search_calls) == 3  # pages of 2, 2, then 1
    assert fake.search_calls[0]["search_after"] is None
    assert fake.search_calls[1]["search_after"] is not None
    assert fake.search_calls[2]["search_after"] is not None
    assert [call["pit"]["id"] for call in fake.search_calls] == ["pit-1", "pit-2", "pit-3"]


def test_idempotent_rerun_emits_identical_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, DOCS)
    expected = [
        {
            "id": "1",
            "event_date": "2026-01-01",
            "event_ts": datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
            "payload": "1",
        },
        {
            "id": "2",
            "event_date": "2026-01-01",
            "event_ts": datetime(2026, 1, 1, 11, 30, tzinfo=UTC),
            "payload": "2",
        },
    ]
    first = rows_of(*_connector().extract("events", WINDOW))
    second = rows_of(*_connector().extract("events", WINDOW))
    assert first == second == expected


# --- batching --------------------------------------------------------------------


def test_batching_at_two_rows_keeps_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.elasticsearch.connector._BATCH_ROWS", 2)
    docs = [_doc(str(i), f"2026-01-01T10:0{i}:00Z") for i in range(1, 6)]
    _install(monkeypatch, docs)
    batches = list(_connector().extract("events", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    assert all(batch.schema.equals(SCHEMA, check_metadata=False) for batch in batches)


# --- schema drift ------------------------------------------------------------------


def test_source_gained_field_leaves_stream_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    doc = _doc("1", "2026-01-01T10:30:00Z", newly_added_col="ignored")
    _install(monkeypatch, [doc], ignore_source_filter=True)  # even a source that returns everything
    batches = list(_connector().extract("events", WINDOW))
    assert batches[0].schema.equals(SCHEMA, check_metadata=False)
    assert "newly_added_col" not in batches[0].schema.names
    assert "newly_added_col" not in batches[0].to_pylist()[0]


def test_declared_column_missing_raises_with_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    doc = _doc("1", "2026-01-01T10:30:00Z")
    del doc["_source"]["payload"]
    fake = _install(monkeypatch, [doc])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in _connector().extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    message = str(excinfo.value)
    assert "events" in message  # names the stream
    assert "payload" in message  # names the missing column
    assert fake.closed
