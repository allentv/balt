"""Valkey source connector: fixed-schema, window-bounded keyspace streams.

Valkey is a string-keyed, schemaless store, so nothing can be introspected:
the caller declares each stream as a ``ValkeyStream`` binding (a ``StreamSpec``
plus a key ``pattern``, a ``time_field``, and its ``time_encoding``). Each
extract SCANs the keyspace for the pattern, deduplicates and lexicographically
sorts the collected keys, dispatches every key by type (hash -> declared
fields, string -> JSON object, anything else excluded), places each record in
the half-open window ``[start, end)`` on the stream's ``time_field``, and
emits deterministic batches in key order.

Because the whole window is materialized before emission, schema drift raises
before any batch: a declared column missing (or NULL) on an in-window record
raises naming the stream and the columns, while undeclared source fields are
never read. The client is loaded lazily on first extract via the ``valkey``
extra (``pip install "balt-etl[valkey]"``); the rest of balt never needs it.

Projection and window rules follow SPEC.md section 2 and the
``stream-schema-projection`` capability.
"""

import json
import logging
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["ValkeyConnector", "ValkeyStream", "ValkeySettings"]

_ENV_PREFIX = "BALT_VALKEY_"
_URL_ENV = _ENV_PREFIX + "URL"
_DEFAULT_URL = "valkey://localhost:6379/0"
_BATCH_ROWS = 10_000
_SCAN_COUNT = 1_000
_TIME_ENCODINGS = ("epoch_seconds", "epoch_millis", "iso8601")


class ValkeySettings(BaseSettings):
    """Environment-backed configuration for the valkey connector.

    Loads directly from the ``BALT_VALKEY_*`` environment variables with no
    arguments; the constructor's explicit ``url`` argument wins over these
    environment values.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    url: str = _DEFAULT_URL


@dataclass(frozen=True, slots=True)
class ValkeyStream:
    """Binds a declared stream schema to a key pattern and window field."""

    spec: StreamSpec
    pattern: str
    time_field: str
    time_encoding: str

    def __post_init__(self) -> None:
        if self.time_encoding not in _TIME_ENCODINGS:
            raise ValueError(
                f"stream {self.spec.name!r}: invalid time_encoding {self.time_encoding!r}; "
                f"expected one of {list(_TIME_ENCODINGS)}"
            )


class ValkeyConnector:
    """Extract window-bounded streams from a Valkey keyspace.

    Each stream is one key pattern plus one time-typed field; the caller
    declares the ``StreamSpec`` explicitly (fixed schemas are never
    introspected from the keyspace). The URL comes from the constructor,
    falling back to the ``BALT_VALKEY_URL`` environment variable.
    """

    name = "valkey"

    def __init__(
        self,
        url: str | None = None,
        *,
        streams: tuple[ValkeyStream, ...],
    ) -> None:
        self._url = url
        self._streams = streams
        self._by_name: dict[str, ValkeyStream] = {}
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
        url = self._url if self._url is not None else ValkeySettings().url
        client, valkey = _client(url)
        return _extract(client, valkey, definition, window, url)

    def _resolve(self, stream: str) -> ValkeyStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None


def _client(url: str) -> tuple[Any, Any]:
    """Import the valkey client and build one client for this extract.

    Import and URL errors are eager (raised when ``extract()`` is called);
    the client itself connects lazily on the first command. The client is
    closed by ``_extract`` on every consumption path.
    """
    try:
        import valkey
    except ImportError as exc:
        raise ImportError(
            "the valkey connector requires the valkey client; install it with "
            'pip install "balt-etl[valkey]"'
        ) from exc
    try:
        client = valkey.Valkey.from_url(url, decode_responses=True)
    except ValueError as exc:
        raise ValueError(
            f"invalid valkey URL {url!r}: {exc}; the URL comes from the constructor "
            f"or the {_URL_ENV} environment variable"
        ) from exc
    return client, valkey


def _extract(
    client: Any,
    valkey: Any,
    definition: ValkeyStream,
    window: ExtractWindow,
    url: str,
) -> Iterator[pa.RecordBatch]:
    """Collect, window-filter, and validate the keyspace, then emit batches.

    The whole window materializes before the first yield, so every error
    (malformed value, unparseable time, missing declared column) raises with
    zero batches emitted; the client is closed by ``finally`` on every path —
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
    except (valkey.ConnectionError, valkey.TimeoutError) as exc:
        raise ConnectionError(
            f"valkey connection failed for {url!r} ({_URL_ENV}): {exc}"
        ) from exc
    except valkey.ValkeyError as exc:
        raise ConnectionError(f"valkey command failed: {exc}") from exc
    finally:
        client.close()


def _windowed_records(
    client: Any,
    definition: ValkeyStream,
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    """Read every matching key and keep the records inside ``[start, end)``.

    Keys arrive SCAN-deduplicated and lexicographically sorted, so an
    unchanged keyspace yields byte-identical records on rerun. A key whose
    type cannot carry the record shape, or whose ``time_field`` is missing or
    NULL, is excluded before the window test.
    """
    spec = definition.spec
    fetch = list(dict.fromkeys((*spec.schema.names, definition.time_field)))
    records: list[dict[str, Any]] = []
    for key in _sorted_keys(client, definition.pattern):
        record = _read(client, key, fetch, definition)
        if record is None:
            continue
        when = _record_time(record, definition, key)
        if when is None or not (window.start <= when < window.end):
            continue
        record[definition.time_field] = when
        records.append(record)
    return records


def _sorted_keys(client: Any, pattern: str) -> list[str]:
    """SCAN the pattern, deduplicate repeated hits, sort lexicographically."""
    keys: set[str] = set()
    for key in client.scan_iter(match=pattern, count=_SCAN_COUNT):
        keys.add(key)
    return sorted(keys)


def _read(
    client: Any,
    key: str,
    fetch: list[str],
    definition: ValkeyStream,
) -> dict[str, Any] | None:
    """Dispatch on the key's type and read only the declared columns.

    Hash keys expose their declared fields; string keys must hold a JSON
    object; any other type (list, set, zset, stream, ...) is excluded without
    reading its value. Returns ``None`` for an excluded key.
    """
    kind = client.type(key)
    if kind == "hash":
        return dict(zip(fetch, client.hmget(key, fetch), strict=True))
    if kind == "string":
        raw = client.get(key)
        try:
            parsed = json.loads(raw)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"stream {definition.spec.name!r}: key {key!r} holds malformed JSON: {exc}"
            ) from exc
        if not isinstance(parsed, dict):
            raise ValueError(
                f"stream {definition.spec.name!r}: key {key!r} does not hold a JSON object"
            )
        return {column: parsed.get(column) for column in fetch}
    return None


def _record_time(record: dict[str, Any], definition: ValkeyStream, key: str) -> datetime | None:
    """Convert the record's ``time_field`` per its encoding; ``None`` excludes.

    Missing/NULL means SQL NULL semantics (excluded from every window);
    present but unparseable raises naming the stream and the key. All values
    normalize to tz-aware UTC for the half-open ``[start, end)`` test.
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
            f"stream {definition.spec.name!r}: key {key!r}: time_field "
            f"{definition.time_field!r} value {value!r} is not a valid {encoding} timestamp"
        ) from exc
