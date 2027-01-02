"""Qdrant source connector: fixed-schema, window-bounded collection payloads.

Qdrant collections are schemaless (each point carries an arbitrary JSON
payload), so nothing can be introspected: the caller declares each stream as a
``QdrantStream`` binding (a ``StreamSpec`` plus a ``collection``, a
``time_field``, and its ``time_encoding``). Each extract scrolls the
collection's points — payload only, vectors are never requested — places each
record in the half-open window ``[start, end)`` on the stream's ``time_field``,
and emits deterministic batches in the scroll API's point-id order.

Because the whole window is materialized before emission, schema drift raises
before any batch: a declared column missing (or NULL) on an in-window record
raises naming the stream and the columns, while undeclared payload fields are
never read. A point lacking ``time_field`` is excluded, like a SQL NULL time
column outside a range predicate. Only reads are performed — no collection or
point is ever written. The client is loaded lazily on first extract via the
``qdrant`` extra (``pip install "balt-etl[qdrant]"``); the rest of balt never
needs it.

Projection and window rules follow SPEC.md section 2 and the
``stream-schema-projection`` capability.
"""

import logging
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["QdrantConnector", "QdrantStream", "QdrantSettings"]

_ENV_PREFIX = "BALT_QDRANT_"
_URL_ENV = _ENV_PREFIX + "URL"
_API_KEY_ENV = _ENV_PREFIX + "API_KEY"
_DEFAULT_URL = "http://localhost:6333"
_BATCH_ROWS = 10_000
_SCROLL_LIMIT = 1_000
_TIME_ENCODINGS = ("epoch_seconds", "epoch_millis", "iso8601")


class QdrantSettings(BaseSettings):
    """Environment-backed configuration for the qdrant connector.

    Loads directly from the ``BALT_QDRANT_*`` environment variables with no
    arguments; the constructor's explicit ``url``/``api_key`` arguments win
    over these environment values. Both fields carry safe defaults, so
    configuration can never fail here — unusable values surface through the
    client, translated by ``_client``.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    url: str = _DEFAULT_URL
    api_key: str | None = None


@dataclass(frozen=True, slots=True)
class QdrantStream:
    """Binds a declared stream schema to a collection and window field."""

    spec: StreamSpec
    collection: str
    time_field: str
    time_encoding: str

    def __post_init__(self) -> None:
        if self.time_encoding not in _TIME_ENCODINGS:
            raise ValueError(
                f"stream {self.spec.name!r}: invalid time_encoding {self.time_encoding!r}; "
                f"expected one of {list(_TIME_ENCODINGS)}"
            )


class QdrantConnector:
    """Extract window-bounded streams from a Qdrant collection's payloads.

    Each stream is one collection plus one time-typed payload field; the caller
    declares the ``StreamSpec`` explicitly (schemas are never introspected from
    the schemaless payloads). The URL comes from the constructor, falling back
    to the ``BALT_QDRANT_URL`` environment variable.
    """

    name = "qdrant"

    def __init__(
        self,
        url: str | None = None,
        *,
        api_key: str | None = None,
        streams: tuple[QdrantStream, ...],
    ) -> None:
        self._url = url
        self._api_key = api_key
        self._streams = streams
        self._by_name: dict[str, QdrantStream] = {}
        for stream in streams:
            if stream.spec.name in self._by_name:
                raise ValueError(f"duplicate stream name {stream.spec.name!r}")
            self._by_name[stream.spec.name] = stream

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(stream.spec for stream in self._streams)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        settings = QdrantSettings()
        url = self._url if self._url is not None else settings.url
        api_key = self._api_key if self._api_key is not None else settings.api_key
        client, exceptions = _client(url, api_key)
        return _extract(client, exceptions, definition, window, url)

    def _resolve(self, stream: str) -> QdrantStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None


def _client(url: str, api_key: str | None) -> tuple[Any, Any]:
    """Import the qdrant client and build one client for this extract.

    Import and URL errors are eager (raised when ``extract()`` is called); the
    client connects on the first scroll. An unusable URL is a configuration
    error, so its message names ``BALT_QDRANT_URL``. The client is closed by
    ``_extract`` on every consumption path.
    """
    try:
        from qdrant_client import QdrantClient
        from qdrant_client.http import exceptions as qdrant_exceptions
    except ImportError as exc:
        raise ImportError(
            "the qdrant connector requires the qdrant client; install it with "
            'pip install "balt-etl[qdrant]"'
        ) from exc
    try:
        client = QdrantClient(url=url, api_key=api_key)
    except ValueError as exc:
        raise ValueError(
            f"invalid qdrant URL {url!r}: {exc}; the URL comes from the constructor "
            f"or the {_URL_ENV} environment variable"
        ) from exc
    return client, qdrant_exceptions


def _extract(
    client: Any,
    exceptions: Any,
    definition: QdrantStream,
    window: ExtractWindow,
    url: str,
) -> Iterator[pa.RecordBatch]:
    """Scroll, window-filter, and validate the collection, then emit batches.

    The whole window materializes before the first yield, so every error
    (unparseable time, missing declared column, failed scroll) raises with zero
    batches emitted; the client is closed by ``finally`` on every path —
    success, failure, or abandonment of the returned iterator.
    """
    spec = definition.spec
    try:
        records = _windowed_records(client, definition, window)
        missing = sorted(
            {
                column
                for record in records
                for column in spec.schema.names
                if record.get(column) is None
            }
        )
        if missing:
            raise ValueError(
                f"stream {spec.name!r}: in-window record(s) missing declared column(s) "
                f"{missing!r} (dropped or renamed?)"
            )
        for start in range(0, len(records), _BATCH_ROWS):
            rows = records[start : start + _BATCH_ROWS]
            yield pa.RecordBatch.from_pylist(rows, schema=spec.schema)
    except exceptions.ResponseHandlingException as exc:
        raise ConnectionError(
            f"qdrant connection failed for {url!r} ({_URL_ENV}): {exc}"
        ) from exc
    except exceptions.ApiException as exc:
        raise ConnectionError(f"qdrant command failed: {exc}") from exc
    finally:
        client.close()


def _windowed_records(
    client: Any,
    definition: QdrantStream,
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    """Scroll every point and keep the declared columns inside ``[start, end)``.

    The scroll API returns points in ascending id order and continues from the
    returned ``next_page_offset``, so an unchanged collection yields identical
    records in identical order on rerun. Only the declared payload fields are
    projected (``with_vectors=False`` — vectors and the point id are never
    record columns); a point whose ``time_field`` is missing or NULL is
    excluded before the window test.
    """
    spec = definition.spec
    fetch = list(dict.fromkeys((*spec.schema.names, definition.time_field)))
    records: list[dict[str, Any]] = []
    offset: Any = None
    while True:
        points, next_offset = client.scroll(
            collection_name=definition.collection,
            limit=_SCROLL_LIMIT,
            offset=offset,
            with_payload=True,
            with_vectors=False,
        )
        for point in points:
            payload = point.payload or {}
            record = {column: payload.get(column) for column in fetch}
            when = _record_time(record, definition, point.id)
            if when is None or not (window.start <= when < window.end):
                continue
            record[definition.time_field] = when
            records.append(record)
        if next_offset is None:
            return records
        offset = next_offset


def _record_time(record: dict[str, Any], definition: QdrantStream, point_id: Any) -> datetime | None:
    """Convert the record's ``time_field`` per its encoding; ``None`` excludes.

    Missing/NULL means SQL NULL semantics (excluded from every window);
    present but unparseable raises naming the stream and the point id. All
    values normalize to tz-aware UTC for the half-open ``[start, end)`` test.
    """
    value = record.get(definition.time_field)
    if value is None:
        return None
    encoding = definition.time_encoding
    try:
        if encoding == "epoch_seconds":
            return datetime.fromtimestamp(float(value), tz=UTC)
        if encoding == "epoch_millis":
            return datetime.fromtimestamp(float(value) / 1000, tz=UTC)
        text = value[:-1] + "+00:00" if isinstance(value, str) and value.endswith("Z") else value
        when = datetime.fromisoformat(text)
        if when.tzinfo is None:
            return when.replace(tzinfo=UTC)
        return when.astimezone(UTC)
    except (TypeError, ValueError, OSError) as exc:
        raise ValueError(
            f"stream {definition.spec.name!r}: point {point_id!r}: time_field "
            f"{definition.time_field!r} value {value!r} is not a valid {encoding} timestamp"
        ) from exc
