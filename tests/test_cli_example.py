"""Example CLI-backed connector, tested with mocked subprocess.run.

Covers the four BALT contract cases required of every connector:
1. populated window matching spec.schema,
2. zero-row window yielding a valid zero-row stream with spec.schema,
3. idempotent rerun of the exact same ExtractWindow,
4. error handling (missing binary, non-zero exit, malformed payload).
Plus harness rejection cases (duplicate/empty/mismatched streams).
"""

import json
import logging
import subprocess
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
from pyarrow import json as pa_json

from balt import ExtractResult, ExtractWindow, StreamSpec, as_batch_reader
from balt._cli import CliExecutionError, run_cli
from balt.testing import assert_connector_contract

POPULATED_WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
    partition_column="event_date",
)
EMPTY_WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 13, tzinfo=UTC),
    end=datetime(2026, 1, 1, 14, tzinfo=UTC),
    partition_column="event_date",
)

FIXTURE_ROWS: list[dict[str, Any]] = [
    {"id": 1, "event_date": "2026-01-01", "event_ts": "2026-01-01T10:15:00Z", "payload": "alpha"},
    {
        "id": 2,
        "event_date": "2026-01-01",
        "event_ts": "2026-01-01T10:45:00Z",
        "payload": "beta'quote",
    },
    {"id": 3, "event_date": "2026-01-01", "event_ts": "2026-01-01T11:30:00Z", "payload": "gamma"},
]


def _fake_which(binary: str) -> str:
    """shutil.which replacement: every binary "exists" inside the fake CLI."""
    return f"/fake/bin/{binary}"


class VendorCliConnector:
    """Minimal connector wrapping a third-party vendor CLI (example)."""

    name = "vendor-cli"
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("event_date", pa.date32(), nullable=False),
            pa.field("event_ts", pa.timestamp("us", tz="UTC"), nullable=False),
            pa.field("payload", pa.string()),
        ]
    )

    def streams(self) -> tuple[StreamSpec, ...]:
        return (
            StreamSpec(
                name="events",
                schema=self.schema,
                write_mode="overwrite_partition",
                partition_by=("event_date",),
            ),
        )

    def extract(self, stream: str, window: ExtractWindow) -> ExtractResult:
        if stream != "events":
            raise KeyError(f"unknown stream {stream!r}")
        raw = run_cli(
            "vendorctl",
            [
                "export",
                "--start", window.start.isoformat(),
                "--end", window.end.isoformat(),
                "--out", "dump.jsonl",
            ],
            timeout=60,
            output_file="dump.jsonl",
        )
        if not raw.strip():  # zero-row window -> valid empty stream
            return iter(())
        table = pa_json.read_json(pa.py_buffer(raw)).cast(self.schema)
        batches: list[pa.RecordBatch] = table.to_batches()
        return iter(batches)


@pytest.fixture
def fake_cli(monkeypatch: pytest.MonkeyPatch) -> list[tuple[list[str], dict[str, object]]]:
    """Mock subprocess.run with a vendor CLI honoring --start/--end bounds."""
    calls: list[tuple[list[str], dict[str, object]]] = []

    def _run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[bytes]:
        args = cmd[1:]
        start = datetime.fromisoformat(args[args.index("--start") + 1])
        end = datetime.fromisoformat(args[args.index("--end") + 1])
        rows = [
            row
            for row in FIXTURE_ROWS
            if start <= datetime.fromisoformat(row["event_ts"].replace("Z", "+00:00")) < end
        ]
        payload = b"".join((json.dumps(row) + "\n").encode("utf-8") for row in rows)
        Path(str(kwargs["cwd"])).joinpath("dump.jsonl").write_bytes(payload)
        calls.append((cmd, kwargs))
        return subprocess.CompletedProcess(cmd, 0, stdout=b"", stderr=b"")

    monkeypatch.setattr("balt._cli.subprocess.run", _run)
    monkeypatch.setattr("balt._cli.shutil.which", _fake_which)
    return calls


# --- 1. populated window ----------------------------------------------------


def test_populated_window_matches_spec_schema(
    fake_cli: list[tuple[list[str], dict[str, object]]],
) -> None:
    connector = VendorCliConnector()
    counts = assert_connector_contract(connector, POPULATED_WINDOW)
    assert counts == {"events": 3}

    spec = connector.streams()[0]
    table = as_batch_reader(spec, connector.extract("events", POPULATED_WINDOW)).read_all()
    assert table["id"].to_pylist() == [1, 2, 3]
    assert table["event_date"].to_pylist()[0].isoformat() == "2026-01-01"
    assert table.schema.equals(VendorCliConnector.schema, check_metadata=False)

    # timeout is forwarded explicitly, and the scratch dir is cleaned up afterwards
    cmd, kwargs = fake_cli[0]
    assert cmd[1] == "export"
    assert kwargs["timeout"] == 60
    assert not Path(str(kwargs["cwd"])).exists()


# --- 2. zero-row window -----------------------------------------------------


def test_zero_row_window_yields_valid_empty_stream(
    fake_cli: list[tuple[list[str], dict[str, object]]],
) -> None:
    connector = VendorCliConnector()
    counts = assert_connector_contract(connector, EMPTY_WINDOW)
    assert counts == {"events": 0}

    spec = connector.streams()[0]
    reader = __import__("balt", fromlist=["as_batch_reader"]).as_batch_reader(
        spec, connector.extract("events", EMPTY_WINDOW)
    )
    assert reader.schema.equals(spec.schema, check_metadata=False)
    assert list(reader) == []


# --- 3. idempotent rerun ----------------------------------------------------


def test_idempotent_rerun_of_same_window(
    fake_cli: list[tuple[list[str], dict[str, object]]],
) -> None:
    connector = VendorCliConnector()
    spec = connector.streams()[0]
    first_counts = assert_connector_contract(connector, POPULATED_WINDOW)
    first = as_batch_reader(spec, connector.extract("events", POPULATED_WINDOW)).read_all()

    second_counts = assert_connector_contract(connector, POPULATED_WINDOW)
    second = as_batch_reader(spec, connector.extract("events", POPULATED_WINDOW)).read_all()

    assert first_counts == second_counts == {"events": 3}
    assert first.equals(second)


# --- 4. error handling ------------------------------------------------------


def test_spec_6_1_missing_binary_raises_at_call_time() -> None:
    # no shutil.which patch: "vendorctl" genuinely does not exist anywhere
    connector = VendorCliConnector()
    with pytest.raises(FileNotFoundError, match="vendorctl"):
        connector.extract("events", POPULATED_WINDOW)


def test_spec_6_2_cli_dumps_live_in_a_temporary_directory(
    fake_cli: list[tuple[list[str], dict[str, object]]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connector = VendorCliConnector()

    # success: the vendor CLI's cwd is a balt-cli-* scratch dir in the system
    # tempdir, and it is gone once the load returns
    spec = connector.streams()[0]
    as_batch_reader(spec, connector.extract("events", POPULATED_WINDOW)).read_all()
    _, kwargs = fake_cli[0]
    scratch = Path(str(kwargs["cwd"]))
    assert scratch.parent == Path(tempfile.gettempdir())
    assert scratch.name.startswith("balt-cli-")
    assert not scratch.exists()

    # failure: a non-zero exit removes the scratch dir as well
    failed_cwd: list[str] = []

    def _run(cmd: list[str], **kw: object) -> subprocess.CompletedProcess[bytes]:
        failed_cwd.append(str(kw.get("cwd", "")))
        return subprocess.CompletedProcess(cmd, 2, stderr=b"boom", stdout=b"")

    monkeypatch.setattr("balt._cli.subprocess.run", _run)
    monkeypatch.setattr("balt._cli.shutil.which", _fake_which)
    with pytest.raises(CliExecutionError, match="exited with status 2"):
        connector.extract("events", POPULATED_WINDOW)
    scratch_on_failure = Path(failed_cwd[0])
    assert scratch_on_failure.name.startswith("balt-cli-")
    assert not scratch_on_failure.exists()


def test_spec_6_3_nonzero_exit_includes_stderr(monkeypatch: pytest.MonkeyPatch) -> None:
    def _run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[bytes]:
        return subprocess.CompletedProcess(
            cmd, 2, stdout=b"", stderr=b"vendorctl: invalid token (HTTP 401)"
        )

    monkeypatch.setattr("balt._cli.subprocess.run", _run)
    monkeypatch.setattr("balt._cli.shutil.which", _fake_which)

    connector = VendorCliConnector()
    with pytest.raises(CliExecutionError, match="invalid token") as excinfo:
        connector.extract("events", POPULATED_WINDOW)
    assert excinfo.value.returncode == 2
    assert "invalid token" in excinfo.value.stderr


def test_malformed_payload_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    def _run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[bytes]:
        Path(str(kwargs["cwd"])).joinpath("dump.jsonl").write_bytes(b"{not-json\n")
        return subprocess.CompletedProcess(cmd, 0, stdout=b"", stderr=b"")

    monkeypatch.setattr("balt._cli.subprocess.run", _run)
    monkeypatch.setattr("balt._cli.shutil.which", _fake_which)

    connector = VendorCliConnector()
    with pytest.raises(pa.ArrowInvalid):
        connector.extract("events", POPULATED_WINDOW)


# --- logging: the vendor-CLI seam (add-stdlib-logging) ----------------------


def test_cli_success_emits_debug_record_naming_binary_and_duration(
    fake_cli: list[tuple[list[str], dict[str, object]]],
    caplog: pytest.LogCaptureFixture,
) -> None:
    connector = VendorCliConnector()
    with caplog.at_level(logging.DEBUG, logger="balt._cli"):
        connector.extract("events", POPULATED_WINDOW)

    records = [record for record in caplog.records if record.name == "balt._cli"]
    assert len(records) == 1
    message = records[0].getMessage()
    assert records[0].levelno == logging.DEBUG
    assert "vendorctl" in message
    assert "seconds=" in message
    assert float(message.partition("seconds=")[2]) >= 0


def test_cli_failure_raises_exactly_as_before_and_logs_nothing(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    def _run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[bytes]:
        return subprocess.CompletedProcess(cmd, 2, stdout=b"", stderr=b"boom")

    monkeypatch.setattr("balt._cli.subprocess.run", _run)
    monkeypatch.setattr("balt._cli.shutil.which", _fake_which)

    connector = VendorCliConnector()
    with caplog.at_level(logging.DEBUG, logger="balt._cli"):
        with pytest.raises(CliExecutionError, match="exited with status 2") as excinfo:
            connector.extract("events", POPULATED_WINDOW)
    assert excinfo.value.stderr == "boom"
    assert [record for record in caplog.records if record.name == "balt._cli"] == []


# --- harness rejection cases ------------------------------------------------


class _SchemaLieExporter:
    """PyCapsule exportable whose stream schema lies about the declared spec."""

    def __init__(self, schema: pa.Schema, batches: list[pa.RecordBatch]) -> None:
        self._reader = pa.RecordBatchReader.from_batches(schema, iter(batches))

    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object:
        return self._reader.__arrow_c_stream__(requested_schema)


def test_harness_rejects_stream_with_wrong_schema() -> None:
    declared = pa.schema([pa.field("id", pa.int64()), pa.field("payload", pa.string())])
    actual = pa.schema([pa.field("id", pa.int64()), pa.field("payload", pa.int64())])
    wrong_batch = pa.record_batch(
        [pa.array([1], type=pa.int64()), pa.array([2], type=pa.int64())], schema=actual
    )

    class _LyingConnector:
        name = "liar"

        def streams(self) -> tuple[StreamSpec, ...]:
            return (StreamSpec(name="events", schema=declared),)

        def extract(self, stream: str, window: ExtractWindow) -> ExtractResult:
            return _SchemaLieExporter(actual, [wrong_batch])

    with pytest.raises(AssertionError, match="reader schema does not match"):
        assert_connector_contract(_LyingConnector(), POPULATED_WINDOW)


def test_spec_2_2_harness_rejects_duplicate_stream_names() -> None:
    class _DuplicateConnector:
        name = "dup"

        def streams(self) -> tuple[StreamSpec, ...]:
            spec = StreamSpec(name="events", schema=VendorCliConnector.schema)
            return (spec, spec)

        def extract(self, stream: str, window: ExtractWindow) -> ExtractResult:
            return iter(())

    with pytest.raises(AssertionError, match="duplicate stream name"):
        assert_connector_contract(_DuplicateConnector(), POPULATED_WINDOW)


def test_harness_rejects_connector_without_streams() -> None:
    class _EmptyConnector:
        name = "empty"

        def streams(self) -> tuple[StreamSpec, ...]:
            return ()

        def extract(self, stream: str, window: ExtractWindow) -> ExtractResult:
            return iter(())

    with pytest.raises(AssertionError, match="declares no streams"):
        assert_connector_contract(_EmptyConnector(), POPULATED_WINDOW)
