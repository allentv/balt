"""Contract case for SftpConnector."""

import io
import json
import stat
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.sftp import SftpConnector, SftpStream
from balt.contracts import Connector, StreamSpec

CONNECTOR_NAME = "SftpConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured SftpConnector over a fake read-only SFTP session.

    One JSONL file sits in the canonical window 2026-01-01T00:00Z →
    2026-01-01T01:00Z with an in-window mtime (00:30Z) and one spec-exact
    row; the connection seam never touches the network.
    """
    spec = StreamSpec(
        name="events",
        schema=pa.schema(
            [
                pa.field("id", pa.string()),
                pa.field("event_ts", pa.timestamp("us", tz="UTC")),
            ]
        ),
    )
    path = "/drop/events.jsonl"
    data = (json.dumps({"id": "1", "event_ts": "2026-01-01T00:30:00+00:00"}) + "\n").encode()
    mtime = datetime(2026, 1, 1, 0, 30, tzinfo=UTC).timestamp()

    class _Client:
        def close(self) -> None:
            pass

    class _Entry:
        filename = "events.jsonl"
        st_mtime = mtime
        st_mode = stat.S_IFREG | 0o644

    class _Sftp:
        def listdir_attr(self, directory: str) -> list[Any]:
            del directory
            return [_Entry()]

        def open(self, file: str, mode: str = "r") -> Any:
            assert (file, mode) == (path, "rb")  # read-only surface
            return io.BytesIO(data)

        def close(self) -> None:
            pass

    def open_session(settings: object) -> tuple[_Client, _Sftp]:
        del settings
        return _Client(), _Sftp()

    monkeypatch.setattr("balt.connectors.sftp.connector._open_session", open_session)
    monkeypatch.setenv("BALT_SFTP_HOST", "sftp.example.invalid")
    monkeypatch.setenv("BALT_SFTP_USERNAME", "gate-user")

    return SftpConnector(
        streams=(
            SftpStream(spec=spec, directory="/drop", pattern="*.jsonl", format="jsonl"),
        ),
    )
