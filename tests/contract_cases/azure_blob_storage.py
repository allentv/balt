"""Contract case for AzureBlobConnector."""

from collections.abc import Iterator
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.azure_blob_storage import AzureBlobConnector, AzureBlobStream
from balt.contracts import Connector, StreamSpec

CONNECTOR_NAME = "AzureBlobConnector"

_BLOB_NAME = "events/2026-01-01.jsonl"
_BLOB_BYTES = b'{"id": 1, "event_ts": "2026-01-01T00:30:00+00:00"}\n'
_BLOB_MODIFIED = datetime(2026, 1, 1, 0, 30, tzinfo=UTC)


class _ServiceRequestError(Exception):
    """Stand-in for azure.core.exceptions.ServiceRequestError."""


class _HttpResponseError(Exception):
    """Stand-in for azure.core.exceptions.HttpResponseError."""


class _ResourceNotFoundError(Exception):
    """Stand-in for azure.core.exceptions.ResourceNotFoundError."""


#: The ``azure.core.exceptions`` module as the fake seam returns it.
_ERRORS = SimpleNamespace(
    ServiceRequestError=_ServiceRequestError,
    HttpResponseError=_HttpResponseError,
    ResourceNotFoundError=_ResourceNotFoundError,
)


class _FakeDownloader:
    """Writes the fixture bytes into the staging file, like readinto() does."""

    def __init__(self, payload: bytes) -> None:
        self._payload = payload

    def readinto(self, file: Any) -> int:
        file.write(self._payload)
        return len(self._payload)


class _FakeContainerClient:
    """In-memory container standing in for ``azure.storage.blob.ContainerClient``."""

    def list_blobs(
        self,
        name_starts_with: str | None = None,
        include: Any = None,
        **kwargs: Any,
    ) -> Iterator[Any]:
        del include, kwargs
        if name_starts_with is None or _BLOB_NAME.startswith(name_starts_with):
            yield SimpleNamespace(
                name=_BLOB_NAME,
                last_modified=_BLOB_MODIFIED,
                size=len(_BLOB_BYTES),
            )

    def download_blob(self, name: str, **kwargs: Any) -> _FakeDownloader:
        del kwargs
        if name != _BLOB_NAME:
            raise _ResourceNotFoundError(f"The specified blob does not exist: {name}")
        return _FakeDownloader(_BLOB_BYTES)


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured AzureBlobConnector over a fake container client.

    Yields one spec-exact JSONL row for the canonical window
    2026-01-01T00:00Z -> 2026-01-01T01:00Z (blob modified at 00:30Z).
    """
    spec = StreamSpec(
        name="events",
        schema=pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("event_ts", pa.timestamp("us", tz="UTC")),
            ]
        ),
    )

    def seam(account_url: str, container: str, account_key: str | None) -> tuple[Any, Any]:
        del account_url, container, account_key
        return _FakeContainerClient(), _ERRORS

    monkeypatch.setattr("balt.connectors.azure_blob_storage.connector._container_client", seam)
    return AzureBlobConnector(
        streams=(
            AzureBlobStream(spec=spec, prefix="events/", format="jsonl"),
        ),
        account_url="https://gate.blob.core.windows.net",
        container="gate",
    )
