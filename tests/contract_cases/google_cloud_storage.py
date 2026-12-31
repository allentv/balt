"""Contract case for GoogleCloudStorageConnector."""

import io
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.google_cloud_storage import (
    GoogleCloudStorageConnector,
    GoogleCloudStorageStream,
)
from balt.contracts import Connector, StreamSpec

CONNECTOR_NAME = "GoogleCloudStorageConnector"


class _Blob:
    """One spec-exact row inside the canonical window 00:00Z -> 01:00Z."""

    def __init__(self, name: str, updated: datetime, payload: bytes) -> None:
        self.name = name
        self.updated = updated
        self.payload = payload

    def open(self, mode: str = "rb", **kwargs: Any) -> Any:
        assert mode == "rb"  # read-only surface
        del kwargs
        return io.BytesIO(self.payload)


class _Bucket:
    def __init__(self, blobs: list[_Blob]) -> None:
        self._blobs = blobs

    def list_blobs(self, prefix: str = "") -> list[_Blob]:
        return [blob for blob in self._blobs if blob.name.startswith(prefix)]


class _Client:
    def __init__(self, bucket: _Bucket) -> None:
        self._bucket = bucket

    def bucket(self, name: str) -> _Bucket:
        assert name  # the gate must have configured a bucket
        return self._bucket


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured GoogleCloudStorageConnector over a fake client.

    One JSONL blob sits in the canonical window 2026-01-01T00:00Z →
    2026-01-01T01:00Z (updated at 00:30Z) carrying one spec-exact row; the
    ``_client`` seam never touches a bucket or credentials.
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
    payload = b'{"id": "1", "event_ts": "2026-01-01T00:30:00+00:00"}\n'
    blob = _Blob(
        "events/2026-01-01T0030.jsonl",
        datetime(2026, 1, 1, 0, 30, tzinfo=UTC),
        payload,
    )
    client = _Client(_Bucket([blob]))

    def fake_client(settings: Any) -> _Client:
        del settings
        return client

    # Ambient BALT_GCS_* variables must not change the gate's listing.
    for name in (
        "BALT_GCS_BUCKET",
        "BALT_GCS_PREFIX",
        "BALT_GCS_PROJECT",
        "BALT_GCS_CREDENTIALS",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr("balt.connectors.google_cloud_storage.connector._client", fake_client)

    return GoogleCloudStorageConnector(
        streams=(GoogleCloudStorageStream(spec=spec, format="jsonl"),),
        bucket="gate-bucket",
    )
