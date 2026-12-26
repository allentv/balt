"""Unit tests for the Valkey connector: checklist cases + drift scenarios.

The official client is faked at ``Valkey.from_url`` (no server is involved):
the fake stands in for an in-memory keyspace implementing
``scan_iter/type/hmget/get/close``. The five-case checklist from AGENTS.md
(populated / empty / idempotent / error / schema drift) is joined by config
precedence, key-type dispatch, SCAN dedupe and sort determinism, window
boundary and time-encoding conversion, and batching cases.
"""

import fnmatch
import json
import sys
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
import pytest
import valkey

from balt.connectors.valkey import ValkeyConnector, ValkeyStream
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


def _iso_record(ident: str, event_ts: str | None, **extra: str) -> dict[str, Any]:
    record: dict[str, Any] = {
        "id": ident,
        "event_date": "2026-01-01",
        "payload": ident,
    }
    if event_ts is not None:
        record["event_ts"] = event_ts
    record.update(extra)
    return record


KEYSPACE: dict[str, tuple[str, Any]] = {
    "session:0001": ("hash", _iso_record("1", "2026-01-01T10:30:00+00:00")),
    "session:0002": ("hash", _iso_record("2", "2026-01-01T11:30:00+00:00")),
}

_ENV_VARS = ("BALT_VALKEY_URL",)


@pytest.fixture(autouse=True)
def _no_valkey_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ambient BALT_VALKEY_* variables must not leak into configuration tests."""
    for name in _ENV_VARS:
        monkeypatch.delenv(name, raising=False)


class _FakeClient:
    """In-memory keyspace standing in for ``Valkey.from_url(...)``.

    SCAN yields keys in reverse lexicographic order (and optionally twice)
    so any observed output order proves the connector sorted and deduped.
    """

    def __init__(
        self,
        keyspace: dict[str, tuple[str, Any]] | None = None,
        *,
        repeat: bool = False,
        scan_error: Exception | None = None,
        command_error: Exception | None = None,
    ) -> None:
        self.keyspace = dict(keyspace or {})
        self.repeat = repeat
        self.scan_error = scan_error
        self.command_error = command_error
        self.url: str | None = None
        self.from_url_kwargs: dict[str, Any] = {}
        self.scan_matches: list[str | None] = []
        self.read_values: list[str] = []
        self.hmget_fields: dict[str, list[str]] = {}
        self.closed = False

    def scan_iter(self, match: str | None = None, count: int | None = None) -> Any:
        del count
        self.scan_matches.append(match)
        if self.scan_error is not None:
            raise self.scan_error
        for key in sorted(self.keyspace, reverse=True):
            if match is None or fnmatch.fnmatchcase(key, match):
                yield key
                if self.repeat:
                    yield key

    def _command(self) -> None:
        if self.command_error is not None:
            raise self.command_error

    def type(self, key: str) -> str:
        self._command()
        return self.keyspace[key][0]

    def hmget(self, key: str, fields: list[str]) -> list[Any]:
        self._command()
        self.read_values.append(key)
        self.hmget_fields[key] = list(fields)
        value = self.keyspace[key][1]
        return [value.get(field) for field in fields]

    def get(self, key: str) -> Any:
        self._command()
        self.read_values.append(key)
        return self.keyspace[key][1]

    def close(self) -> None:
        self.closed = True


def _install(
    monkeypatch: pytest.MonkeyPatch,
    keyspace: dict[str, tuple[str, Any]] | None = None,
    **fake_kwargs: Any,
) -> _FakeClient:
    """Patch ``Valkey.from_url`` with a fake over ``keyspace``; return it."""
    fake = _FakeClient(keyspace, **fake_kwargs)

    def from_url(url: str, **kwargs: Any) -> _FakeClient:
        fake.url = url
        fake.from_url_kwargs = kwargs
        return fake

    monkeypatch.setattr(valkey.Valkey, "from_url", from_url)
    return fake


def _stream(
    spec: StreamSpec | None = None,
    *,
    pattern: str = "session:*",
    time_encoding: str = "iso8601",
    time_field: str = "event_ts",
) -> ValkeyStream:
    return ValkeyStream(
        spec=spec if spec is not None else _spec(),
        pattern=pattern,
        time_field=time_field,
        time_encoding=time_encoding,
    )


def _spec(name: str = "events", schema: pa.Schema = SCHEMA) -> StreamSpec:
    return StreamSpec(
        name=name,
        schema=schema,
        primary_key=("id",),
        partition_by=("event_date",),
    )


def _connector(
    url: str | None = None,
    *,
    streams: tuple[ValkeyStream, ...] | None = None,
) -> ValkeyConnector:
    return ValkeyConnector(url, streams=streams if streams is not None else (_stream(),))


def rows_of(*batches: pa.RecordBatch) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


# --- configuration ----------------------------------------------------------


def test_env_url_used_when_constructor_omits_it(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_VALKEY_URL", "valkey://env-host:6379/0")
    fake = _install(monkeypatch, KEYSPACE)
    list(_connector(url=None).extract("events", WINDOW))
    assert fake.url == "valkey://env-host:6379/0"
    assert fake.from_url_kwargs["decode_responses"] is True


def test_constructor_url_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_VALKEY_URL", "valkey://env-host:6379/0")
    fake = _install(monkeypatch, KEYSPACE)
    list(_connector(url="valkey://ctor-host:6379/0").extract("events", WINDOW))
    assert fake.url == "valkey://ctor-host:6379/0"


def test_default_url_when_neither_constructor_nor_env_sets_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _install(monkeypatch, KEYSPACE)
    list(_connector(url=None).extract("events", WINDOW))
    assert fake.url == "valkey://localhost:6379/0"


def test_invalid_url_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_VALKEY_URL"):
        _connector(url="bogus://host:6379/0").extract("events", WINDOW)


def test_missing_extra_names_the_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "valkey", None)
    with pytest.raises(ImportError, match=r"balt-etl\[valkey\]"):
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


def test_connection_failure_is_chained_and_names_env_var(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    failure = valkey.ConnectionError("connection refused by server")
    fake = _install(monkeypatch, scan_error=failure)
    with pytest.raises(ConnectionError, match="valkey connection failed") as excinfo:
        list(_connector().extract("events", WINDOW))
    assert "BALT_VALKEY_URL" in str(excinfo.value)
    assert excinfo.value.__cause__ is failure
    assert fake.closed


def test_command_failure_is_chained(monkeypatch: pytest.MonkeyPatch) -> None:
    failure = valkey.ResponseError("WRONGTYPE operation against a key")
    fake = _install(monkeypatch, KEYSPACE, command_error=failure)
    with pytest.raises(ConnectionError, match="valkey command failed") as excinfo:
        list(_connector().extract("events", WINDOW))
    assert excinfo.value.__cause__ is failure
    assert fake.closed


def test_client_closed_after_success(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(monkeypatch, KEYSPACE)
    list(_connector().extract("events", WINDOW))
    assert fake.closed


def test_client_closed_after_validation_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    record = _iso_record("1", "2026-01-01T10:30:00+00:00")
    del record["payload"]  # in-window record, but missing a declared column
    fake = _install(monkeypatch, {"session:0001": ("hash", record)})
    with pytest.raises(ValueError, match="payload"):
        list(_connector().extract("events", WINDOW))
    assert fake.closed


# --- window semantics ---------------------------------------------------------


def test_populated_window_passes_contract(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, KEYSPACE)
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": len(KEYSPACE)}


def test_empty_window_yields_valid_zero_row_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    before = {"session:0001": ("hash", _iso_record("1", "2026-01-01T09:00:00+00:00"))}
    _install(monkeypatch, before)
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": 0}


def test_boundary_records_are_half_open(monkeypatch: pytest.MonkeyPatch) -> None:
    keyspace = {
        f"session:{ident}": (
            "hash",
            _iso_record(ident, f"2026-01-01T{ident[:2]}:{ident[2:]}:00+00:00"),
        )
        for ident in ("0959", "1000", "1159", "1200")
    }
    _install(monkeypatch, keyspace)
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["1000", "1159"]


def test_missing_time_field_is_excluded(monkeypatch: pytest.MonkeyPatch) -> None:
    keyspace = {
        "session:0001": ("hash", _iso_record("1", None)),  # field absent
        "session:0002": ("hash", {**_iso_record("2", "2026-01-01T10:30:00+00:00")}),  # in window
        "session:0003": ("hash", {**_iso_record("3", "x"), "event_ts": None}),  # NULL
    }
    _install(monkeypatch, keyspace)
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["2"]


def test_unparseable_time_raises_naming_key_with_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    keyspace = {"session:0001": ("hash", _iso_record("1", "yesterday"))}
    _install(monkeypatch, keyspace)
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in _connector().extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    message = str(excinfo.value)
    assert "session:0001" in message  # names the key
    assert "events" in message  # names the stream


def test_time_encodings_select_the_same_window(monkeypatch: pytest.MonkeyPatch) -> None:
    instants = [
        datetime(2026, 1, 1, 9, 59, tzinfo=UTC),
        datetime(2026, 1, 1, 10, 0, tzinfo=UTC),
        datetime(2026, 1, 1, 11, 59, tzinfo=UTC),
        datetime(2026, 1, 1, 12, 0, tzinfo=UTC),
    ]
    keyspace: dict[str, tuple[str, Any]] = {
        f"m:{index}": (
            "hash",
            {
                "id": str(index),
                "sec": str(int(when.timestamp())),
                "millis": str(int(when.timestamp() * 1000)),
                "iso": when.strftime("%Y-%m-%dT%H:%M:%SZ"),
            },
        )
        for index, when in enumerate(instants, start=1)
    }
    _install(monkeypatch, keyspace)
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
            pattern="m:*",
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
    keyspace = {"old:1": ("hash", _iso_record("1", "2020-06-01T12:00:00+00:00"))}
    _install(monkeypatch, keyspace)
    past = ExtractWindow(
        start=datetime(2020, 6, 1, tzinfo=UTC),
        end=datetime(2020, 6, 2, tzinfo=UTC),
    )
    counts = assert_connector_contract(_connector(streams=(_stream(pattern="old:*"),)), past)
    assert counts == {"events": 1}


# --- key-type dispatch ---------------------------------------------------------


def test_hash_reads_only_declared_columns(monkeypatch: pytest.MonkeyPatch) -> None:
    record = _iso_record("1", "2026-01-01T10:30:00+00:00")
    fake = _install(monkeypatch, {"session:0001": ("hash", {**record, "undeclared": "ignored"})})
    batches = list(_connector().extract("events", WINDOW))
    assert fake.hmget_fields["session:0001"] == list(SCHEMA.names)
    assert "undeclared" not in batches[0].schema.names
    assert "undeclared" not in batches[0].to_pylist()[0]


def test_string_key_yields_json_fields(monkeypatch: pytest.MonkeyPatch) -> None:
    record = _iso_record("1", "2026-01-01T10:30:00+00:00")
    fake = _install(
        monkeypatch,
        {"session:0001": ("string", json.dumps({**record, "undeclared": "ignored"}))},
    )
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert rows == [{**record, "event_ts": datetime(2026, 1, 1, 10, 30, tzinfo=UTC)}]
    assert fake.read_values == ["session:0001"]


def test_non_record_key_types_are_excluded_and_never_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = _iso_record("1", "2026-01-01T10:30:00+00:00")
    keyspace = {
        "session:0001": ("hash", record),
        "session:0002": ("list", ["a"]),
        "session:0003": ("set", {"a"}),
        "session:0004": ("zset", {"a": 1.0}),
        "session:0005": ("stream", ["a"]),
    }
    fake = _install(monkeypatch, keyspace)
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["1"]
    assert fake.read_values == ["session:0001"]  # value reads only; others never read


def test_malformed_json_string_raises_naming_key_with_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install(monkeypatch, {"session:0001": ("string", "not-json{")})
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in _connector().extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    assert "session:0001" in str(excinfo.value)


def test_non_object_json_string_raises_naming_key_with_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install(monkeypatch, {"session:0001": ("string", "[1, 2]")})
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in _connector().extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    assert "session:0001" in str(excinfo.value)


# --- determinism ---------------------------------------------------------------


def test_scan_repetition_deduplicates_records(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, KEYSPACE, repeat=True)
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["1", "2"]  # emitted once each


def test_keys_are_sorted_lexicographically(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(monkeypatch, KEYSPACE)  # fake SCAN yields reverse order
    rows = rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["1", "2"]
    assert fake.scan_matches == ["session:*"]


def test_idempotent_rerun_emits_identical_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, KEYSPACE)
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
    monkeypatch.setattr("balt.connectors.valkey.connector._BATCH_ROWS", 2)
    keyspace = {
        f"session:000{i}": ("hash", _iso_record(str(i), f"2026-01-01T10:0{i}:00+00:00"))
        for i in range(1, 6)
    }
    _install(monkeypatch, keyspace)
    batches = list(_connector().extract("events", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    assert all(batch.schema.equals(SCHEMA, check_metadata=False) for batch in batches)


# --- schema drift ------------------------------------------------------------------


def test_source_gained_field_leaves_stream_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    record = _iso_record("1", "2026-01-01T10:30:00+00:00")
    _install(monkeypatch, {"session:0001": ("hash", {**record, "newly_added_col": "ignored"})})
    batches = list(_connector().extract("events", WINDOW))
    assert batches[0].schema.equals(SCHEMA, check_metadata=False)
    assert "newly_added_col" not in batches[0].schema.names


def test_declared_column_missing_raises_with_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = _iso_record("1", "2026-01-01T10:30:00+00:00")
    del record["payload"]
    fake = _install(monkeypatch, {"session:0001": ("hash", record)})
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in _connector().extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    message = str(excinfo.value)
    assert "events" in message  # names the stream
    assert "payload" in message  # names the missing column
    assert fake.closed
