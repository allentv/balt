"""Unit tests for the Qdrant connector: checklist cases + scroll scenarios.

The official client is faked by patching ``qdrant_client.QdrantClient`` (no
server is involved): the fake stands in for an in-memory collection whose
``scroll`` pages over points with the real API's ``next_page_offset``
continuation. The five-case checklist from AGENTS.md (populated / empty /
idempotent / error / schema drift) is joined by config precedence, scroll
pagination determinism, window boundary and time-encoding conversion,
payload-only projection, and batching cases.
"""

import sys
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
import pytest
import qdrant_client
from qdrant_client.http.exceptions import ApiException, ResponseHandlingException

from balt.connectors.qdrant import QdrantConnector, QdrantStream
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

_ENV_VARS = ("BALT_QDRANT_URL", "BALT_QDRANT_API_KEY")


@pytest.fixture(autouse=True)
def _no_qdrant_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ambient BALT_QDRANT_* variables must not leak into configuration tests."""
    for name in _ENV_VARS:
        monkeypatch.delenv(name, raising=False)


class _FakePoint:
    """A scroll result: integer id ordering token, payload body, stored vector."""

    def __init__(
        self,
        ident: int,
        payload: dict[str, Any] | None = None,
        vector: list[float] | None = None,
    ) -> None:
        self.id = ident
        self.payload = payload
        self.vector = vector


def _point_id(point: _FakePoint) -> int:
    return point.id


class _FakeClient:
    """In-memory collection standing in for ``QdrantClient(url=..., ...)``.

    ``scroll`` pages over the points in ascending id order, returning the id of
    the first unreturned point as ``next_page_offset`` (``None`` when
    exhausted), and records every call so tests can assert payload-only,
    read-only access. Only ``scroll``/``close`` exist: any other operation the
    connector attempted would fail loudly.
    """

    def __init__(
        self,
        points: list[_FakePoint] | None = None,
        *,
        scroll_error: Exception | None = None,
    ) -> None:
        self.points = sorted(points or [], key=_point_id)
        self.scroll_error = scroll_error
        self.scroll_calls: list[dict[str, Any]] = []
        self.url: str | None = None
        self.api_key: str | None = None
        self.closed = False

    def scroll(
        self,
        *,
        collection_name: str,
        limit: int,
        offset: int | None,
        with_payload: bool,
        with_vectors: bool,
    ) -> tuple[list[_FakePoint], int | None]:
        self.scroll_calls.append(
            {
                "collection_name": collection_name,
                "limit": limit,
                "offset": offset,
                "with_payload": with_payload,
                "with_vectors": with_vectors,
            }
        )
        if self.scroll_error is not None:
            raise self.scroll_error
        start = 0 if offset is None else self._index_of(offset)
        page = self.points[start : start + limit]
        if start + limit >= len(self.points):
            return page, None
        return page, self.points[start + limit].id

    def _index_of(self, offset: int) -> int:
        for index, point in enumerate(self.points):
            if point.id == offset:
                return index
        raise AssertionError(f"unknown scroll offset {offset!r}")

    def close(self) -> None:
        self.closed = True


def _install(
    monkeypatch: pytest.MonkeyPatch,
    points: list[_FakePoint] | None = None,
    **fake_kwargs: Any,
) -> _FakeClient:
    """Patch ``qdrant_client.QdrantClient`` with a fake over ``points``; return it."""
    fake = _FakeClient(points, **fake_kwargs)

    def build(*, url: str, api_key: str | None = None, **kwargs: Any) -> _FakeClient:
        del kwargs
        fake.url = url
        fake.api_key = api_key
        return fake

    monkeypatch.setattr(qdrant_client, "QdrantClient", build)
    return fake


def _iso_payload(ident: str, event_ts: str | None, **extra: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "id": ident,
        "event_date": "2026-01-01",
        "payload": ident,
    }
    if event_ts is not None:
        payload["event_ts"] = event_ts
    payload.update(extra)
    return payload


POINTS: list[_FakePoint] = [
    _FakePoint(1001, _iso_payload("1", "2026-01-01T10:30:00+00:00")),
    _FakePoint(1002, _iso_payload("2", "2026-01-01T11:30:00+00:00")),
]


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
    collection: str = "events",
    time_encoding: str = "iso8601",
    time_field: str = "event_ts",
) -> QdrantStream:
    return QdrantStream(
        spec=spec if spec is not None else _spec(),
        collection=collection,
        time_field=time_field,
        time_encoding=time_encoding,
    )


def _connector(
    url: str | None = None,
    *,
    api_key: str | None = None,
    streams: tuple[QdrantStream, ...] | None = None,
) -> QdrantConnector:
    return QdrantConnector(
        url,
        api_key=api_key,
        streams=streams if streams is not None else (_stream(),),
    )


def rows_of(*batches: pa.RecordBatch) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


# --- configuration ----------------------------------------------------------


def test_env_url_used_when_constructor_omits_it(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_QDRANT_URL", "https://env-host:6333")
    fake = _install(monkeypatch, POINTS)
    list(_connector(url=None).extract("events", WINDOW))
    assert fake.url == "https://env-host:6333"


def test_env_api_key_used_when_constructor_omits_it(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_QDRANT_API_KEY", "env-key")
    fake = _install(monkeypatch, POINTS)
    list(_connector().extract("events", WINDOW))
    assert fake.api_key == "env-key"


def test_constructor_url_and_api_key_override_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_QDRANT_URL", "https://env-host:6333")
    monkeypatch.setenv("BALT_QDRANT_API_KEY", "env-key")
    fake = _install(monkeypatch, POINTS)
    list(
        _connector(url="https://ctor-host:6333", api_key="ctor-key").extract("events", WINDOW)
    )
    assert fake.url == "https://ctor-host:6333"
    assert fake.api_key == "ctor-key"


def test_default_url_when_neither_constructor_nor_env_sets_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _install(monkeypatch, POINTS)
    list(_connector(url=None).extract("events", WINDOW))
    assert fake.url == "http://localhost:6333"
    assert fake.api_key is None


def test_invalid_url_names_environment_variable() -> None:
    # No fake: the real client rejects the URL at construction, and the
    # connector translates it as a configuration error.
    with pytest.raises(ValueError, match="BALT_QDRANT_URL"):
        _connector(url="bogus://host:6333").extract("events", WINDOW)


def test_missing_extra_names_the_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "qdrant_client", None)
    with pytest.raises(ImportError, match=r"balt-etl\[qdrant\]"):
        _connector().extract("events", WINDOW)


def test_unknown_stream_rejected() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "events" in str(excinfo.value)  # names the configured streams


def test_duplicate_stream_names_rejected_at_construction() -> None:
    with pytest.raises(ValueError, match="duplicate stream name"):
        _connector(streams=(_stream(), _stream()))


def test_bad_time_encoding_rejected_at_construction() -> None:
    with pytest.raises(ValueError, match="invalid time_encoding"):
        _stream(time_encoding="unix_ms")


# --- failure translation -----------------------------------------------------


def test_connection_failure_is_chained_with_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    failure = ResponseHandlingException(ConnectionRefusedError("refused by server"))
    fake = _install(monkeypatch, scroll_error=failure)
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="qdrant connection failed") as excinfo:
        for batch in _connector().extract("events", WINDOW):
            batches.append(batch)
    assert batches == []  # reads that fail emit zero batches
    assert "refused by server" in str(excinfo.value)
    assert "BALT_QDRANT_URL" in str(excinfo.value)
    assert excinfo.value.__cause__ is failure
    assert fake.closed


def test_command_failure_is_chained_with_zero_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    failure = ApiException("collection 'events' not found")
    fake = _install(monkeypatch, scroll_error=failure)
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="qdrant command failed") as excinfo:
        for batch in _connector().extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    assert excinfo.value.__cause__ is failure
    assert fake.closed


def test_client_closed_after_success(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(monkeypatch, POINTS)
    list(_connector().extract("events", WINDOW))
    assert fake.closed


def test_client_closed_after_validation_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    payload = _iso_payload("1", "2026-01-01T10:30:00+00:00")
    del payload["payload"]  # in-window record, but missing a declared column
    fake = _install(monkeypatch, [_FakePoint(1001, payload)])
    with pytest.raises(ValueError, match="payload"):
        list(_connector().extract("events", WINDOW))
    assert fake.closed


# --- window semantics ---------------------------------------------------------


def test_populated_window_passes_contract(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, POINTS)
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": len(POINTS)}


def test_empty_window_yields_valid_zero_row_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    before = [_FakePoint(1001, _iso_payload("1", "2026-01-01T09:00:00+00:00"))]
    _install(monkeypatch, before)
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": 0}


def test_boundary_records_are_half_open(monkeypatch: pytest.MonkeyPatch) -> None:
    points = [
        _FakePoint(1001 + index, _iso_payload(ident, f"2026-01-01T{ident[:2]}:{ident[2:]}:00+00:00"))
        for index, ident in enumerate(("0959", "1000", "1159", "1200"))
    ]
    _install(monkeypatch, points)
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["1000", "1159"]


def test_missing_time_field_is_excluded(monkeypatch: pytest.MonkeyPatch) -> None:
    null_ts = _iso_payload("3", None)
    null_ts["event_ts"] = None  # NULL value for the declared time field
    points = [
        _FakePoint(1001, _iso_payload("1", None)),  # field absent
        _FakePoint(1002, _iso_payload("2", "2026-01-01T10:30:00+00:00")),  # in window
        _FakePoint(1003, null_ts),
    ]
    _install(monkeypatch, points)
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["2"]


def test_unparseable_time_raises_naming_stream_with_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install(monkeypatch, [_FakePoint(1001, _iso_payload("1", "yesterday"))])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in _connector().extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    message = str(excinfo.value)
    assert "events" in message  # names the stream
    assert "1001" in message  # names the point


def test_time_encodings_select_the_same_window(monkeypatch: pytest.MonkeyPatch) -> None:
    instants = [
        datetime(2026, 1, 1, 9, 59, tzinfo=UTC),
        datetime(2026, 1, 1, 10, 0, tzinfo=UTC),
        datetime(2026, 1, 1, 11, 59, tzinfo=UTC),
        datetime(2026, 1, 1, 12, 0, tzinfo=UTC),
    ]
    points = [
        _FakePoint(
            1000 + index,
            {
                "id": str(index),
                "sec": int(when.timestamp()),
                "millis": int(when.timestamp() * 1000),
                "iso": when.strftime("%Y-%m-%dT%H:%M:%SZ"),
            },
        )
        for index, when in enumerate(instants, start=1)
    ]
    _install(monkeypatch, points)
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
    points = [_FakePoint(1001, _iso_payload("1", "2020-06-01T12:00:00+00:00"))]
    _install(monkeypatch, points)
    past = ExtractWindow(
        start=datetime(2020, 6, 1, tzinfo=UTC),
        end=datetime(2020, 6, 2, tzinfo=UTC),
    )
    counts = assert_connector_contract(_connector(), past)
    assert counts == {"events": 1}


# --- payload-only projection ----------------------------------------------------


def test_vectors_never_requested_or_emitted(monkeypatch: pytest.MonkeyPatch) -> None:
    point = _FakePoint(9001, _iso_payload("1", "2026-01-01T10:30:00+00:00"), vector=[0.1, 0.2])
    fake = _install(monkeypatch, [point])
    batches = list(_connector().extract("events", WINDOW))
    assert fake.scroll_calls[0]["with_vectors"] is False  # never requested
    assert fake.scroll_calls[0]["with_payload"] is True
    assert batches[0].schema.equals(SCHEMA, check_metadata=False)  # no vector column
    rows = rows_of(*batches)
    assert [row["id"] for row in rows] == ["1"]  # payload id, not the point id 9001
    assert rows[0] == {
        "id": "1",
        "event_date": "2026-01-01",
        "event_ts": datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
        "payload": "1",
    }


def test_declared_collection_is_scrolled(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(monkeypatch, POINTS)
    list(_connector(streams=(_stream(collection="sessions"),)).extract("events", WINDOW))
    assert [call["collection_name"] for call in fake.scroll_calls] == ["sessions"]


# --- determinism ---------------------------------------------------------------


def test_multi_page_scroll_emits_each_point_once_in_id_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("balt.connectors.qdrant.connector._SCROLL_LIMIT", 2)
    points = [
        _FakePoint(1000 + index, _iso_payload(str(index), f"2026-01-01T10:0{index}:00+00:00"))
        for index in range(1, 6)
    ]
    fake = _install(monkeypatch, points)
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["1", "2", "3", "4", "5"]
    # continuation chain: first call unoffset, then each page's first unreturned point
    assert [call["offset"] for call in fake.scroll_calls] == [None, 1003, 1005]


def test_idempotent_rerun_emits_identical_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, POINTS)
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
    monkeypatch.setattr("balt.connectors.qdrant.connector._BATCH_ROWS", 2)
    points = [
        _FakePoint(1000 + index, _iso_payload(str(index), f"2026-01-01T10:0{index}:00+00:00"))
        for index in range(1, 6)
    ]
    _install(monkeypatch, points)
    batches = list(_connector().extract("events", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    assert all(batch.schema.equals(SCHEMA, check_metadata=False) for batch in batches)


# --- schema drift ------------------------------------------------------------------


def test_source_gained_field_leaves_stream_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    payload = _iso_payload("1", "2026-01-01T10:30:00+00:00", newly_added_col="ignored")
    _install(monkeypatch, [_FakePoint(1001, payload)])
    batches = list(_connector().extract("events", WINDOW))
    assert batches[0].schema.equals(SCHEMA, check_metadata=False)
    assert "newly_added_col" not in batches[0].schema.names
    assert "newly_added_col" not in batches[0].to_pylist()[0]


def test_declared_column_missing_raises_with_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    payload = _iso_payload("1", "2026-01-01T10:30:00+00:00")
    del payload["payload"]
    fake = _install(monkeypatch, [_FakePoint(1001, payload)])
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in _connector().extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    message = str(excinfo.value)
    assert "events" in message  # names the stream
    assert "'payload'" in message  # names the missing column
    assert fake.closed
