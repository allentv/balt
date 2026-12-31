"""Unit tests for the Chromadb connector: checklist cases + drift scenarios.

The official client is faked at the client-construction seam (no server is
involved): the fake stands in for an in-memory Chroma server implementing
``list_collections/get_collection/collection.get``. The five-case checklist
from AGENTS.md (populated / empty / idempotent / error / schema drift) is
joined by configuration precedence, collection-pattern selection, reserved
column projection, window boundary and time-encoding conversion, paging
determinism, read-only auditing, and batching cases.
"""

import sys
from datetime import UTC, datetime
from types import ModuleType, SimpleNamespace
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.chromadb import ChromadbConnector, ChromadbSettings, ChromadbStream
from balt.connectors.chromadb.connector import _client
from balt.contracts import ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

SCHEMA = pa.schema(
    [
        pa.field("collection", pa.string()),
        pa.field("id", pa.string()),
        pa.field("document", pa.string()),
        pa.field("event_date", pa.string()),
        pa.field("event_ts", pa.timestamp("us", tz="UTC")),
        pa.field("payload", pa.string()),
    ]
)

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)


def _record(ident: str, event_ts: str | None, **extra: str) -> dict[str, Any]:
    metadata: dict[str, Any] = {"event_date": "2026-01-01", "payload": ident}
    if event_ts is not None:
        metadata["event_ts"] = event_ts
    metadata.update(extra)
    return {"id": ident, "document": f"doc {ident}", "metadata": metadata}


COLLECTIONS: dict[str, list[dict[str, Any]]] = {
    # stored in reverse id order so any observed order proves the connector sorted
    "docs_a": [
        _record("2", "2026-01-01T11:30:00+00:00"),
        _record("1", "2026-01-01T10:30:00+00:00"),
    ],
    "docs_b": [_record("3", "2026-01-01T11:45:00+00:00")],
    "users": [_record("9", "2026-01-01T10:15:00+00:00")],
}

_ENV_VARS = (
    "BALT_CHROMADB_HOST",
    "BALT_CHROMADB_PORT",
    "BALT_CHROMADB_SSL",
    "BALT_CHROMADB_TOKEN",
    "BALT_CHROMADB_TENANT",
    "BALT_CHROMADB_DATABASE",
)


@pytest.fixture(autouse=True)
def _no_chromadb_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ambient BALT_CHROMADB_* variables must not leak into configuration tests."""
    for name in _ENV_VARS:
        monkeypatch.delenv(name, raising=False)


class _FakeCollection:
    """One collection's records, served by limit/offset pages."""

    def __init__(self, client: "_FakeClient", name: str, records: list[dict[str, Any]]) -> None:
        self._client = client
        self._name = name
        self._records = records

    def get(
        self,
        ids: list[str] | None = None,
        where: dict[str, Any] | None = None,
        limit: int | None = None,
        offset: int | None = None,
        where_document: dict[str, Any] | None = None,
        include: list[str] | None = None,
    ) -> dict[str, list[Any]]:
        del ids, where, where_document
        self._client.calls.append(f"get:{self._name}")
        self._client.includes.append(include)
        if self._client.read_error is not None:
            raise self._client.read_error
        start = offset or 0
        page = self._records[start : start + limit] if limit else self._records[start:]
        return {
            "ids": [record["id"] for record in page],
            "documents": [record["document"] for record in page],
            "metadatas": [record["metadata"] for record in page],
        }


class _FakeClient:
    """In-memory Chroma server standing in for ``chromadb.HttpClient``.

    Collections list in reverse lexicographic order (and optionally as
    ``.name`` handles) so any observed output order proves the connector
    sorted and normalized.
    """

    def __init__(
        self,
        collections: dict[str, list[dict[str, Any]]] | None = None,
        *,
        as_handles: bool = False,
        list_error: Exception | None = None,
        read_error: Exception | None = None,
    ) -> None:
        self.collections = dict(collections or {})
        self.as_handles = as_handles
        self.list_error = list_error
        self.read_error = read_error
        self.settings: ChromadbSettings | None = None
        self.calls: list[str] = []
        self.includes: list[list[str] | None] = []
        self.collection_reads: list[str] = []
        self.list_pages: list[int | None] = []

    def list_collections(self, limit: int | None = None, offset: int | None = None) -> list[Any]:
        self.calls.append("list_collections")
        self.list_pages.append(limit)
        if self.list_error is not None:
            raise self.list_error
        names = sorted(self.collections, reverse=True)
        page = names[offset or 0 : (offset or 0) + limit] if limit else names[offset or 0 :]
        if self.as_handles:
            return [SimpleNamespace(name=name) for name in page]
        return page

    def get_collection(self, name: str) -> _FakeCollection:
        self.calls.append(f"get_collection:{name}")
        self.collection_reads.append(name)
        if name not in self.collections:
            raise KeyError(name)
        return _FakeCollection(self, name, self.collections[name])


def _install(
    monkeypatch: pytest.MonkeyPatch,
    collections: dict[str, list[dict[str, Any]]] | None = None,
    **fake_kwargs: Any,
) -> _FakeClient:
    """Patch the client-construction seam with a fake over ``collections``."""
    fake = _FakeClient(collections if collections is not None else COLLECTIONS, **fake_kwargs)

    def _build(settings: ChromadbSettings) -> _FakeClient:
        fake.settings = settings
        return fake

    monkeypatch.setattr("balt.connectors.chromadb.connector._client", _build)
    return fake


def _spec(name: str = "events", schema: pa.Schema = SCHEMA) -> StreamSpec:
    return StreamSpec(
        name=name,
        schema=schema,
        primary_key=("collection", "id"),
        partition_by=("event_date",),
    )


def _stream(
    spec: StreamSpec | None = None,
    *,
    pattern: str | None = "docs_*",
    time_encoding: str = "iso8601",
    time_field: str = "event_ts",
) -> ChromadbStream:
    return ChromadbStream(
        spec=spec if spec is not None else _spec(),
        time_field=time_field,
        time_encoding=time_encoding,
        collection_pattern=pattern,
    )


def _connector(
    streams: tuple[ChromadbStream, ...] | None = None,
    **overrides: Any,
) -> ChromadbConnector:
    return ChromadbConnector(
        streams=streams if streams is not None else (_stream(),),
        **overrides,
    )


def rows_of(*batches: pa.RecordBatch) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


# --- configuration ----------------------------------------------------------


def test_env_connection_settings_used_when_constructor_omits_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BALT_CHROMADB_HOST", "chroma.internal")
    monkeypatch.setenv("BALT_CHROMADB_PORT", "8443")
    monkeypatch.setenv("BALT_CHROMADB_SSL", "true")
    monkeypatch.setenv("BALT_CHROMADB_TOKEN", "sekrit")
    monkeypatch.setenv("BALT_CHROMADB_TENANT", "acme")
    monkeypatch.setenv("BALT_CHROMADB_DATABASE", "prod")
    fake = _install(monkeypatch)
    list(_connector().extract("events", WINDOW))
    assert fake.settings is not None
    assert fake.settings.host == "chroma.internal"
    assert fake.settings.port == 8443
    assert fake.settings.ssl is True
    assert fake.settings.token == "sekrit"
    assert fake.settings.tenant == "acme"
    assert fake.settings.database == "prod"


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_CHROMADB_HOST", "env-host")
    monkeypatch.setenv("BALT_CHROMADB_PORT", "8000")
    fake = _install(monkeypatch)
    list(_connector(host="ctor-host", port=9000).extract("events", WINDOW))
    assert fake.settings is not None
    assert fake.settings.host == "ctor-host"
    assert fake.settings.port == 9000


def test_defaults_used_when_neither_constructor_nor_env_sets_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _install(monkeypatch)
    list(_connector().extract("events", WINDOW))
    assert fake.settings is not None
    assert fake.settings.host == "localhost"
    assert fake.settings.port == 8000
    assert fake.settings.ssl is False
    assert fake.settings.token is None
    assert fake.settings.tenant is None
    assert fake.settings.database is None


def test_invalid_port_names_environment_variable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_CHROMADB_PORT", "not-a-number")
    _install(monkeypatch)
    with pytest.raises(ValueError, match="BALT_CHROMADB_PORT"):
        list(_connector().extract("events", WINDOW))


def test_client_builds_http_client_from_resolved_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, Any] = {}

    class _Settings:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs

    def _http_client(**kwargs: Any) -> Any:
        captured.update(kwargs)
        return object()

    chromadb_module = ModuleType("chromadb")
    config_module = ModuleType("chromadb.config")
    chromadb_module.HttpClient = _http_client  # type: ignore[attr-defined]
    config_module.Settings = _Settings  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "chromadb", chromadb_module)
    monkeypatch.setitem(sys.modules, "chromadb.config", config_module)

    _client(
        ChromadbSettings(
            host="chroma.internal",
            port=8443,
            ssl=True,
            token="sekrit",
            tenant="acme",
            database="prod",
        )
    )
    assert captured["host"] == "chroma.internal"
    assert captured["port"] == 8443
    assert captured["ssl"] is True
    assert captured["tenant"] == "acme"
    assert captured["database"] == "prod"
    auth = captured["settings"]
    assert auth.kwargs["chroma_client_auth_credentials"] == "sekrit"
    assert auth.kwargs["chroma_auth_token_transport_header"] == "X-Chroma-Token"
    assert (
        auth.kwargs["chroma_client_auth_provider"]
        == "chromadb.auth.token_authn.TokenAuthClientProvider"
    )

    captured.clear()
    _client(ChromadbSettings())
    assert set(captured) == {"host", "port", "ssl"}  # no token, tenant, or database passed


def test_missing_extra_names_the_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "chromadb", None)
    with pytest.raises(ImportError, match=r"balt-etl\[chromadb\]"):
        _connector().extract("events", WINDOW)


def test_config_errors_are_eager(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_CHROMADB_SSL", "not-a-bool")
    _install(monkeypatch)
    with pytest.raises(ValueError, match="BALT_CHROMADB_SSL"):
        _connector().extract("events", WINDOW)  # raised on the call, before iteration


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
    failure = ConnectionError("connection refused by server")
    _install(monkeypatch, list_error=failure)
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="chromadb connection failed") as excinfo:
        for batch in _connector().extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    assert excinfo.value.__cause__ is failure


def test_read_failure_is_chained_with_zero_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    failure = RuntimeError("server closed the stream")
    _install(monkeypatch, read_error=failure)
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="chromadb read failed") as excinfo:
        for batch in _connector().extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    assert excinfo.value.__cause__ is failure


# --- window semantics ---------------------------------------------------------


def test_populated_window_passes_contract(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch)
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": 3}


def test_empty_window_yields_valid_zero_row_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch)
    empty = ExtractWindow(
        start=datetime(2026, 1, 1, 13, tzinfo=UTC),
        end=datetime(2026, 1, 1, 14, tzinfo=UTC),
    )
    counts = assert_connector_contract(_connector(), empty)
    assert counts == {"events": 0}


def test_boundary_records_are_half_open(monkeypatch: pytest.MonkeyPatch) -> None:
    collections = {
        "docs_a": [
            _record("0959", "2026-01-01T09:59:00+00:00"),
            _record("1000", "2026-01-01T10:00:00+00:00"),
            _record("1159", "2026-01-01T11:59:00+00:00"),
            _record("1200", "2026-01-01T12:00:00+00:00"),
        ]
    }
    _install(monkeypatch, collections)
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["1000", "1159"]


def test_missing_time_field_is_excluded(monkeypatch: pytest.MonkeyPatch) -> None:
    absent = _record("1", None)  # no time_field key at all
    null_value = _record("3", "2026-01-01T10:00:00+00:00")
    null_value["metadata"]["event_ts"] = None
    collections = {
        "docs_a": [
            absent,
            _record("2", "2026-01-01T10:30:00+00:00"),
            null_value,
        ]
    }
    _install(monkeypatch, collections)
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["2"]


def test_unparseable_time_raises_naming_record_with_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install(monkeypatch, {"docs_a": [_record("1", "yesterday")]})
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in _connector().extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    message = str(excinfo.value)
    assert "events" in message  # names the stream
    assert "docs_a" in message  # names the collection
    assert "'1'" in message  # names the record id


def test_time_encodings_select_the_same_window(monkeypatch: pytest.MonkeyPatch) -> None:
    instants = [
        datetime(2026, 1, 1, 9, 59, tzinfo=UTC),
        datetime(2026, 1, 1, 10, 0, tzinfo=UTC),
        datetime(2026, 1, 1, 11, 59, tzinfo=UTC),
        datetime(2026, 1, 1, 12, 0, tzinfo=UTC),
    ]
    collections = {
        "metrics": [
            {
                "id": str(index),
                "document": f"doc {index}",
                "metadata": {
                    "sec": str(int(when.timestamp())),
                    "millis": str(int(when.timestamp() * 1000)),
                    "iso": when.strftime("%Y-%m-%dT%H:%M:%SZ"),
                },
            }
            for index, when in enumerate(instants, start=1)
        ]
    }
    _install(monkeypatch, collections)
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
            pattern="metrics",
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
    _install(monkeypatch, {"old": [_record("1", "2020-06-01T12:00:00+00:00")]})
    past = ExtractWindow(
        start=datetime(2020, 6, 1, tzinfo=UTC),
        end=datetime(2020, 6, 2, tzinfo=UTC),
    )
    counts = assert_connector_contract(_connector(streams=(_stream(pattern="old"),)), past)
    assert counts == {"events": 1}


# --- collection selection and projection --------------------------------------


def test_pattern_selects_only_matching_collections(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(monkeypatch)
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert sorted(set(row["collection"] for row in rows)) == ["docs_a", "docs_b"]
    assert fake.collection_reads == ["docs_a", "docs_b"]  # sorted, users never read


def test_omitted_pattern_reads_every_collection(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(monkeypatch)
    connector = _connector(streams=(_stream(pattern=None),))
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"events": 4}  # users included when no pattern is declared
    assert len(fake.collection_reads) == 3


def test_unmatched_pattern_yields_zero_rows_without_reading(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _install(monkeypatch)
    connector = _connector(streams=(_stream(pattern="nope_*"),))
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"events": 0}
    assert fake.collection_reads == []


def test_reserved_columns_resolve_from_record_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install(monkeypatch)
    row = rows_of(*_connector().extract("events", WINDOW))[0]
    assert row["collection"] == "docs_a"
    assert row["id"] == "1"
    assert row["document"] == "doc 1"


def test_collection_handles_are_normalized(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, as_handles=True)
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [row["collection"] for row in rows] == ["docs_a", "docs_a", "docs_b"]


def test_unknown_stream_lists_declared_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("missing", WINDOW)
    assert "'events'" in str(excinfo.value)


# --- failure-free reads and read-only access ----------------------------------


def test_include_requests_only_documents_and_metadatas(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _install(monkeypatch)
    list(_connector().extract("events", WINDOW))
    assert fake.includes  # records were read
    assert all(include == ["documents", "metadatas"] for include in fake.includes)


def test_only_read_methods_are_called(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(monkeypatch)
    list(_connector().extract("events", WINDOW))
    allowed = {"list_collections", "get_collection", "get"}
    assert {call.split(":")[0] for call in fake.calls} <= allowed


# --- determinism ---------------------------------------------------------------


def test_idempotent_rerun_emits_identical_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch)
    expected = [
        {
            "collection": "docs_a",
            "id": "1",
            "document": "doc 1",
            "event_date": "2026-01-01",
            "event_ts": datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
            "payload": "1",
        },
        {
            "collection": "docs_a",
            "id": "2",
            "document": "doc 2",
            "event_date": "2026-01-01",
            "event_ts": datetime(2026, 1, 1, 11, 30, tzinfo=UTC),
            "payload": "2",
        },
        {
            "collection": "docs_b",
            "id": "3",
            "document": "doc 3",
            "event_date": "2026-01-01",
            "event_ts": datetime(2026, 1, 1, 11, 45, tzinfo=UTC),
            "payload": "3",
        },
    ]
    first = rows_of(*_connector().extract("events", WINDOW))
    second = rows_of(*_connector().extract("events", WINDOW))
    assert first == second == expected


def test_paged_reads_are_reordered_by_collection_and_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("balt.connectors.chromadb.connector._LIST_PAGE", 1)
    monkeypatch.setattr("balt.connectors.chromadb.connector._PAGE_ROWS", 1)
    _install(monkeypatch)
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [(row["collection"], row["id"]) for row in rows] == [
        ("docs_a", "1"),
        ("docs_a", "2"),
        ("docs_b", "3"),
    ]


# --- batching -------------------------------------------------------------------


def test_batching_at_two_rows_keeps_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.chromadb.connector._BATCH_ROWS", 2)
    collections = {
        "batch": [
            _record(str(i), f"2026-01-01T10:0{i}:00+00:00") for i in range(1, 6)
        ]
    }
    _install(monkeypatch, collections)
    batches = list(_connector(streams=(_stream(pattern="batch"),)).extract("events", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    assert all(batch.schema.equals(SCHEMA, check_metadata=False) for batch in batches)


# --- schema drift ------------------------------------------------------------------


def test_source_gained_field_leaves_stream_unchanged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    collections = {
        "docs_a": [_record("1", "2026-01-01T10:30:00+00:00", newly_added_col="ignored")]
    }
    _install(monkeypatch, collections)
    batches = list(_connector().extract("events", WINDOW))
    assert batches[0].schema.equals(SCHEMA, check_metadata=False)
    assert "newly_added_col" not in batches[0].schema.names
    assert "newly_added_col" not in batches[0].to_pylist()[0]


def test_declared_column_missing_raises_with_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = _record("1", "2026-01-01T10:30:00+00:00")
    del record["metadata"]["payload"]  # in-window record, but no payload
    _install(monkeypatch, {"docs_a": [record]})
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in _connector().extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    message = str(excinfo.value)
    assert "events" in message  # names the stream
    assert "payload" in message  # names the missing column
