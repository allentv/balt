"""Unit tests for the Sftp connector: checklist cases + drift scenarios.

The SSH/SFTP stack is faked at the connector's module-level ``_open_session``
seam (no server, no network): an in-memory directory served over an
``_FakeSftp`` that implements only ``listdir_attr``/``open``/``close`` and
raises immediately on any other attribute, so the read-only surface is
enforced by construction. Connection wiring (host-key policy, known-hosts
loading, failure translation) is exercised through a fake ``paramiko``
module in ``sys.modules``. The five-case checklist from AGENTS.md
(populated / empty / idempotent / error / schema drift) is joined by mtime
window boundaries, listing-order independence, format dispatch
(parquet/jsonl/csv), configuration precedence, and batching.
"""

import io
import json
import posixpath
import stat
import sys
import types
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from balt.connectors.sftp import SftpConnector, SftpStream
from balt.connectors.sftp.connector import SftpSettings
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
    "BALT_SFTP_HOST",
    "BALT_SFTP_PORT",
    "BALT_SFTP_USERNAME",
    "BALT_SFTP_PASSWORD",
    "BALT_SFTP_PRIVATE_KEY",
    "BALT_SFTP_PRIVATE_KEY_PASSPHRASE",
    "BALT_SFTP_KNOWN_HOSTS",
)

_REGULAR = stat.S_IFREG | 0o644
_DIRECTORY = stat.S_IFDIR | 0o755


@pytest.fixture(autouse=True)
def _no_sftp_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ambient BALT_SFTP_* variables must not leak into configuration tests."""
    for name in _ENV_VARS:
        monkeypatch.delenv(name, raising=False)


# --- fixtures and helpers ---------------------------------------------------


class _Entry:
    """One ``listdir_attr`` record (``SFTPAttributes``-shaped)."""

    def __init__(self, filename: str, st_mtime: float | None, st_mode: int) -> None:
        self.filename = filename
        self.st_mtime = st_mtime
        self.st_mode = st_mode


class _FailingFile:
    """A file handle whose ``read`` fails mid-transfer."""

    def __init__(self, failure: OSError) -> None:
        self.failure = failure

    def read(self) -> bytes:
        raise self.failure

    def close(self) -> None:
        pass


class _FakeSftp:
    """In-memory read-only SFTP session.

    Only ``listdir_attr``/``open``/``close`` exist: any other attribute the
    connector touches raises immediately. Listings come back in reverse
    path order (or an explicit ``listing``), so stable output proves the
    connector sorted.
    """

    def __init__(
        self,
        files: Mapping[str, tuple[float | None, bytes]] | None = None,
        *,
        listing: list[_Entry] | None = None,
        list_error: Exception | None = None,
        read_error: OSError | None = None,
    ) -> None:
        self.files = dict(files or {})
        self.listing = listing
        self.list_error = list_error
        self.read_error = read_error
        self.calls: list[tuple[Any, ...]] = []
        self.closed = False

    def listdir_attr(self, directory: str) -> list[_Entry]:
        self.calls.append(("listdir_attr", directory))
        if self.list_error is not None:
            raise self.list_error
        if self.listing is not None:
            return list(self.listing)
        entries = [
            _Entry(posixpath.basename(path), mtime, _REGULAR)
            for path, (mtime, _data) in self.files.items()
        ]
        return list(reversed(sorted(entries, key=lambda entry: entry.filename)))

    def open(self, path: str, mode: str = "r") -> Any:
        self.calls.append(("open", path, mode))
        if self.read_error is not None:
            return _FailingFile(self.read_error)
        _mtime, data = self.files[path]
        return io.BytesIO(data)

    def close(self) -> None:
        self.closed = True

    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f"unexpected SFTP call: {name}")


class _FakeClient:
    """SSH client double: when faked, the connector may only close it."""

    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True

    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f"unexpected SSH client call: {name}")


def _install(
    monkeypatch: pytest.MonkeyPatch,
    files: Mapping[str, tuple[float | None, bytes]] | None = None,
    **fake_kwargs: Any,
) -> tuple[_FakeClient, _FakeSftp, list[SftpSettings]]:
    """Patch ``_open_session`` with a fake stack; also collect seen settings."""
    client = _FakeClient()
    sftp = _FakeSftp(files, **fake_kwargs)
    seen: list[SftpSettings] = []

    def open_session(settings: SftpSettings) -> tuple[_FakeClient, _FakeSftp]:
        seen.append(settings)
        return client, sftp

    monkeypatch.setattr("balt.connectors.sftp.connector._open_session", open_session)
    return client, sftp, seen


def _ts(hour: int, minute: int) -> float:
    return datetime(2026, 1, 1, hour, minute, tzinfo=UTC).timestamp()


def _row(ident: str, **extra: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "id": ident,
        "event_date": "2026-01-01",
        "event_ts": "2026-01-01T10:30:00+00:00",
        "payload": ident,
    }
    record.update(extra)
    return record


def _jsonl_bytes(rows: list[dict[str, Any]]) -> bytes:
    if not rows:
        return b""
    return ("\n".join(json.dumps(row) for row in rows) + "\n").encode()


def _csv_bytes(rows: list[dict[str, Any]]) -> bytes:
    names = tuple(rows[0])
    lines = [",".join(names)]
    for row in rows:
        lines.append(",".join("" if row[name] is None else str(row[name]) for name in names))
    return ("\n".join(lines) + "\n").encode()


def _parquet_bytes(rows: list[dict[str, Any]]) -> bytes:
    typed: list[dict[str, Any]] = []
    for row in rows:
        record = dict(row)
        value = record.get("event_ts")
        if isinstance(value, str):
            record["event_ts"] = datetime.fromisoformat(value)
        typed.append(record)
    sink = pa.BufferOutputStream()
    pq.write_table(pa.Table.from_pylist(typed), sink)
    return sink.getvalue().to_pybytes()


def _file_bytes(format: str, rows: list[dict[str, Any]]) -> bytes:
    if format == "parquet":
        return _parquet_bytes(rows)
    if format == "csv":
        return _csv_bytes(rows)
    return _jsonl_bytes(rows)


def _jsonl_files() -> dict[str, tuple[float | None, bytes]]:
    return {
        "/drop/a.jsonl": (_ts(10, 30), _jsonl_bytes([_row("1")])),
        "/drop/b.jsonl": (_ts(11, 30), _jsonl_bytes([_row("2")])),
    }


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
    directory: str = "/drop",
    pattern: str = "*.jsonl",
    format: str = "jsonl",
) -> SftpStream:
    return SftpStream(
        spec=spec if spec is not None else _spec(),
        directory=directory,
        pattern=pattern,
        format=format,
    )


def _connector(streams: tuple[SftpStream, ...] | None = None, **overrides: Any) -> SftpConnector:
    """Build a connector with test credentials unless the caller overrides them."""
    overrides.setdefault("host", "sftp.test")
    overrides.setdefault("username", "tester")
    return SftpConnector(streams=streams if streams is not None else (_stream(),), **overrides)


def _rows_of(*batches: pa.RecordBatch) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


# --- configuration (task 2.1) -----------------------------------------------


def test_env_settings_reach_the_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SFTP_HOST", "env-host.example")
    monkeypatch.setenv("BALT_SFTP_USERNAME", "env-user")
    monkeypatch.setenv("BALT_SFTP_PORT", "2222")
    monkeypatch.setenv("BALT_SFTP_PASSWORD", "env-pass")
    _client, _sftp, seen = _install(monkeypatch, _jsonl_files())
    list(_connector(host=None, username=None).extract("events", WINDOW))
    settings = seen[0]
    assert (settings.host, settings.port, settings.username, settings.password) == (
        "env-host.example",
        2222,
        "env-user",
        "env-pass",
    )


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SFTP_HOST", "env-host.example")
    monkeypatch.setenv("BALT_SFTP_USERNAME", "env-user")
    _client, _sftp, seen = _install(monkeypatch, _jsonl_files())
    list(_connector(host="ctor-host.example", username=None).extract("events", WINDOW))
    assert seen[0].host == "ctor-host.example"
    assert seen[0].username == "env-user"


def test_port_defaults_to_22(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SFTP_HOST", "h")
    monkeypatch.setenv("BALT_SFTP_USERNAME", "u")
    _client, _sftp, seen = _install(monkeypatch, _jsonl_files())
    list(_connector(host=None, username=None).extract("events", WINDOW))
    assert seen[0].port == 22


def test_missing_host_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_SFTP_HOST") as excinfo:
        _connector(host=None, username="u").extract("events", WINDOW)
    assert "BALT_SFTP_USERNAME" not in str(excinfo.value)  # names only what is missing


def test_missing_username_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_SFTP_USERNAME") as excinfo:
        _connector(host="h", username=None).extract("events", WINDOW)
    assert "BALT_SFTP_HOST" not in str(excinfo.value)


def test_unreadable_private_key_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_SFTP_PRIVATE_KEY"):
        _connector(private_key="/nonexistent/id_ed25519").extract("events", WINDOW)


def test_missing_known_hosts_file_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_SFTP_KNOWN_HOSTS"):
        _connector(known_hosts="/nonexistent/known_hosts").extract("events", WINDOW)


# --- streams and constructor validation (task 1.2) ---------------------------


def test_unknown_stream_lists_declared_streams() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'events'" in str(excinfo.value)  # names the configured streams


def test_duplicate_stream_names_rejected_at_construction() -> None:
    with pytest.raises(ValueError, match="duplicate stream name"):
        _connector(streams=(_stream(), _stream()))


def test_bad_format_rejected_at_construction_naming_the_stream() -> None:
    with pytest.raises(ValueError, match="invalid format") as excinfo:
        _stream(format="xml")
    message = str(excinfo.value)
    assert "events" in message  # names the stream
    assert "xml" in message  # names the invalid format


# --- connection seam (tasks 2.2 and 2.3) -------------------------------------


def test_missing_extra_names_the_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SFTP_HOST", "h")
    monkeypatch.setenv("BALT_SFTP_USERNAME", "u")
    monkeypatch.setitem(sys.modules, "paramiko", None)
    with pytest.raises(ImportError, match=r"balt-etl\[sftp\]"):
        list(_connector(host=None, username=None).extract("events", WINDOW))


class _FakeSSHException(Exception):
    """Stands in for paramiko's ssh_exception.SSHException on host-key refusal."""


def _fake_paramiko(
    monkeypatch: pytest.MonkeyPatch,
    *,
    connect_error: Exception | None = None,
) -> dict[str, Any]:
    """Install a fake ``paramiko`` module; record the connection wiring."""
    state: dict[str, Any] = {
        "system_keys": 0,
        "host_keys": [],
        "policies": [],
        "connect_kwargs": None,
    }

    class RejectPolicy:
        """Real paramiko's reject-on-unknown-host policy, present by name."""

    class SSHClient:
        def __init__(self) -> None:
            self.closed = False

        def load_system_host_keys(self) -> None:
            state["system_keys"] += 1

        def load_host_keys(self, filename: str) -> None:
            state["host_keys"].append(filename)

        def set_missing_host_key_policy(self, policy: object) -> None:
            state["policies"].append(policy)

        def connect(self, **kwargs: Any) -> None:
            state["connect_kwargs"] = kwargs
            if connect_error is not None:
                raise connect_error

        def open_sftp(self) -> Any:
            raise AssertionError("the failure tests never reach open_sftp()")

        def close(self) -> None:
            self.closed = True

    module: Any = types.ModuleType("paramiko")
    module.SSHClient = SSHClient
    module.RejectPolicy = RejectPolicy
    monkeypatch.setitem(sys.modules, "paramiko", module)
    return state


def test_connection_failure_is_chained_and_preserves_original(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BALT_SFTP_HOST", "unreachable.example")
    monkeypatch.setenv("BALT_SFTP_USERNAME", "u")
    failure = OSError("Connection refused by server")
    state = _fake_paramiko(monkeypatch, connect_error=failure)
    with pytest.raises(ConnectionError, match="sftp connection failed") as excinfo:
        list(_connector(host=None, username=None).extract("events", WINDOW))
    assert excinfo.value.__cause__ is failure
    assert "Connection refused by server" in str(excinfo.value)
    assert state["connect_kwargs"]["hostname"] == "unreachable.example"
    assert state["connect_kwargs"]["port"] == 22
    assert state["connect_kwargs"]["username"] == "u"


def test_unknown_host_key_refuses_and_names_known_hosts(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("BALT_SFTP_HOST", "drop.example")
    monkeypatch.setenv("BALT_SFTP_USERNAME", "u")
    known = tmp_path / "known_hosts"
    known.write_text("# test known-hosts file\n")
    monkeypatch.setenv("BALT_SFTP_KNOWN_HOSTS", str(known))
    failure = _FakeSSHException("Server 'drop.example' not found in known_hosts")
    state = _fake_paramiko(monkeypatch, connect_error=failure)
    with pytest.raises(ConnectionError, match="sftp connection failed") as excinfo:
        list(_connector(host=None, username=None).extract("events", WINDOW))
    message = str(excinfo.value)
    assert "BALT_SFTP_KNOWN_HOSTS" in message
    assert excinfo.value.__cause__ is failure
    assert state["system_keys"] == 1  # load_system_host_keys() ran
    assert state["host_keys"] == [str(known)]  # load_host_keys(...) got the file
    assert type(state["policies"][0]).__name__ == "RejectPolicy"  # never AutoAddPolicy


def test_session_surface_is_strictly_read_only(monkeypatch: pytest.MonkeyPatch) -> None:
    client, sftp, _seen = _install(monkeypatch, _jsonl_files())
    list(_connector().extract("events", WINDOW))
    # _FakeSftp has no write/rename/delete/exec methods at all: touching one
    # raises, so reaching this point proves the connector stayed read-only.
    names = [call[0] for call in sftp.calls]
    assert set(names) <= {"listdir_attr", "open"}
    assert [call[2] for call in sftp.calls if call[0] == "open"] == ["rb", "rb"]
    assert sftp.closed
    assert client.closed


def test_session_closes_after_validation_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    client, sftp, _seen = _install(monkeypatch, {"/drop/bad.jsonl": (_ts(10, 30), b"[1, 2]")})
    with pytest.raises(ValueError):
        list(_connector().extract("events", WINDOW))
    assert sftp.closed
    assert client.closed


# --- window semantics (task 3.1) ---------------------------------------------


def test_populated_window_passes_contract(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, _jsonl_files())
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": 2}


def test_empty_window_yields_valid_zero_row_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    outside = {"/drop/outside.jsonl": (_ts(9, 0), _jsonl_bytes([_row("1")]))}
    _install(monkeypatch, outside)
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": 0}


def test_half_open_window_keeps_start_and_drops_end(monkeypatch: pytest.MonkeyPatch) -> None:
    files = {
        "/drop/f_0959.jsonl": (_ts(9, 59), _jsonl_bytes([_row("0959")])),
        "/drop/f_1000.jsonl": (_ts(10, 0), _jsonl_bytes([_row("1000")])),
        "/drop/f_1159.jsonl": (_ts(11, 59), _jsonl_bytes([_row("1159")])),
        "/drop/f_1200.jsonl": (_ts(12, 0), _jsonl_bytes([_row("1200")])),
    }
    _install(monkeypatch, files)
    rows = _rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["1000", "1159"]


def test_historical_window_is_independent_of_current_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    old = datetime(2020, 6, 1, 12, tzinfo=UTC).timestamp()
    _install(monkeypatch, {"/drop/old.jsonl": (old, _jsonl_bytes([_row("1")]))})
    past = ExtractWindow(
        start=datetime(2020, 6, 1, tzinfo=UTC),
        end=datetime(2020, 6, 2, tzinfo=UTC),
    )
    counts = assert_connector_contract(_connector(), past)
    assert counts == {"events": 1}


def test_listing_order_never_changes_output(monkeypatch: pytest.MonkeyPatch) -> None:
    files = _jsonl_files()
    _install(monkeypatch, files)  # fake lists in reverse lexicographic order
    scrambled = _rows_of(*_connector().extract("events", WINDOW))
    listing = [
        _Entry("b.jsonl", _ts(11, 30), _REGULAR),
        _Entry("a.jsonl", _ts(10, 30), _REGULAR),
    ]
    _install(monkeypatch, files, listing=listing)  # explicitly reversed again
    ordered = _rows_of(*_connector().extract("events", WINDOW))
    assert scrambled == ordered
    assert [row["id"] for row in ordered] == ["1", "2"]


def test_non_matching_files_and_directories_are_skipped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    files = {
        "/drop/keep.jsonl": (_ts(10, 30), _jsonl_bytes([_row("1")])),
        "/drop/notes.txt": (_ts(10, 30), b"not a matching file"),
        "/drop/subdir.jsonl": (_ts(10, 30), _jsonl_bytes([_row("dir")])),
    }
    listing = [
        _Entry("keep.jsonl", _ts(10, 30), _REGULAR),
        _Entry("notes.txt", _ts(10, 30), _REGULAR),
        _Entry("subdir.jsonl", _ts(10, 30), _DIRECTORY),
    ]
    _client, sftp, _seen = _install(monkeypatch, files, listing=listing)
    rows = _rows_of(*_connector().extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["1"]
    opened = [call[1] for call in sftp.calls if call[0] == "open"]
    assert opened == ["/drop/keep.jsonl"]


def test_entry_without_mtime_raises_naming_the_path(monkeypatch: pytest.MonkeyPatch) -> None:
    files = {"/drop/nomtime.jsonl": (None, _jsonl_bytes([_row("1")]))}
    _install(monkeypatch, files)
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in _connector().extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    assert "/drop/nomtime.jsonl" in str(excinfo.value)


# --- format dispatch (task 3.2) ----------------------------------------------


@pytest.mark.parametrize(
    ("format", "pattern"),
    [("parquet", "*.parquet"), ("jsonl", "*.jsonl"), ("csv", "*.csv")],
)
def test_format_dispatch_yields_spec_batches(
    monkeypatch: pytest.MonkeyPatch, format: str, pattern: str
) -> None:
    rows = [_row("1"), _row("2")]
    files = {f"/drop/data.{format}": (_ts(10, 30), _file_bytes(format, rows))}
    _install(monkeypatch, files)
    connector = _connector(streams=(_stream(pattern=pattern, format=format),))
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"events": 2}
    batches = list(connector.extract("events", WINDOW))
    assert all(batch.schema.equals(SCHEMA, check_metadata=False) for batch in batches)


# --- projection, drift, and malformed content (task 3.3) ---------------------


@pytest.mark.parametrize(
    ("format", "pattern"),
    [("parquet", "*.parquet"), ("jsonl", "*.jsonl"), ("csv", "*.csv")],
)
def test_source_gained_column_leaves_stream_unchanged(
    monkeypatch: pytest.MonkeyPatch, format: str, pattern: str
) -> None:
    rows = [_row("1", newly_added_col="ignored")]
    files = {f"/drop/data.{format}": (_ts(10, 30), _file_bytes(format, rows))}
    _install(monkeypatch, files)
    connector = _connector(streams=(_stream(pattern=pattern, format=format),))
    batches = list(connector.extract("events", WINDOW))
    assert batches[0].schema.equals(SCHEMA, check_metadata=False)
    assert "newly_added_col" not in batches[0].schema.names
    assert "newly_added_col" not in batches[0].to_pylist()[0]


@pytest.mark.parametrize(
    ("format", "pattern"),
    [("parquet", "*.parquet"), ("jsonl", "*.jsonl"), ("csv", "*.csv")],
)
def test_declared_column_missing_raises_naming_stream_and_column(
    monkeypatch: pytest.MonkeyPatch, format: str, pattern: str
) -> None:
    row = _row("1")
    del row["payload"]  # absent from the parquet schema / CSV header / JSONL record
    files = {f"/drop/data.{format}": (_ts(10, 30), _file_bytes(format, [row]))}
    _install(monkeypatch, files)
    connector = _connector(streams=(_stream(pattern=pattern, format=format),))
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in connector.extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    message = str(excinfo.value)
    assert "events" in message  # names the stream
    assert "payload" in message  # names the missing column


def test_explicit_nulls_are_preserved(monkeypatch: pytest.MonkeyPatch) -> None:
    files = {"/drop/a.jsonl": (_ts(10, 30), _jsonl_bytes([_row("1", payload=None)]))}
    _install(monkeypatch, files)
    rows = _rows_of(*_connector().extract("events", WINDOW))
    assert rows == [
        {
            "id": "1",
            "event_date": "2026-01-01",
            "event_ts": datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
            "payload": None,
        }
    ]


def test_malformed_json_line_raises_naming_path_with_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    files = {"/drop/broken.jsonl": (_ts(10, 30), b'{"id": "1"')}
    _install(monkeypatch, files)
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in _connector().extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    assert "/drop/broken.jsonl" in str(excinfo.value)


def test_non_object_jsonl_line_raises_naming_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    files = {"/drop/array.jsonl": (_ts(10, 30), b"[1, 2]\n")}
    _install(monkeypatch, files)
    with pytest.raises(ValueError) as excinfo:
        list(_connector().extract("events", WINDOW))
    assert "/drop/array.jsonl" in str(excinfo.value)


def test_malformed_parquet_raises_naming_path_with_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    files = {"/drop/data.parquet": (_ts(10, 30), b"not parquet at all")}
    _install(monkeypatch, files)
    connector = _connector(streams=(_stream(pattern="*.parquet", format="parquet"),))
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in connector.extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    assert "/drop/data.parquet" in str(excinfo.value)


def test_cast_failure_names_stream_and_column(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = StreamSpec(
        name="events",
        schema=pa.schema([pa.field("id", pa.string()), pa.field("count", pa.int64())]),
        primary_key=("id",),
    )
    data = b"id,count\n1,not-a-number\n"
    _install(monkeypatch, {"/drop/data.csv": (_ts(10, 30), data)})
    connector = _connector(streams=(_stream(spec, pattern="*.csv", format="csv"),))
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in connector.extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    message = str(excinfo.value)
    assert "events" in message
    assert "count" in message


def test_transfer_failure_mid_extract_is_chained_with_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    failure = OSError("socket closed mid-transfer")
    client, sftp, _seen = _install(monkeypatch, _jsonl_files(), read_error=failure)
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="sftp read failed") as excinfo:
        for batch in _connector().extract("events", WINDOW):
            batches.append(batch)
    assert batches == []
    assert excinfo.value.__cause__ is failure
    assert "socket closed mid-transfer" in str(excinfo.value)
    assert sftp.closed
    assert client.closed


# --- determinism and batching ------------------------------------------------


def test_idempotent_rerun_emits_identical_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, _jsonl_files())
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
            "event_ts": datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
            "payload": "2",
        },
    ]
    first = _rows_of(*_connector().extract("events", WINDOW))
    second = _rows_of(*_connector().extract("events", WINDOW))
    assert first == second == expected


def test_batching_at_two_rows_keeps_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.sftp.connector._BATCH_ROWS", 2)
    rows = [_row(str(index)) for index in range(1, 6)]
    files = {"/drop/a.jsonl": (_ts(10, 30), _jsonl_bytes(rows))}
    _install(monkeypatch, files)
    batches = list(_connector().extract("events", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    assert all(batch.schema.equals(SCHEMA, check_metadata=False) for batch in batches)
