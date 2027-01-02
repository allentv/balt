"""Algolia source connector: fixed-schema, window-bounded index streams.

Algolia records are schemaless JSON objects, so nothing can be introspected:
the caller declares each stream as an ``AlgoliaStream`` binding (a
``StreamSpec`` plus the index, a ``time_field``, and its ``time_encoding``).
Each extract follows the cursor-based ``browse`` loop for the stream's index,
pushes the window down server-side as ``numericFilters`` when the time
attribute is numeric, places each record in the half-open window
``[start, end)`` on the stream's ``time_field``, sorts the materialized window
by ``objectID`` for deterministic output, and emits fixed-size batches.

Because the whole window is materialized before emission, schema drift raises
before any batch: a declared column missing (or NULL) on an in-window record
raises naming the stream and the columns, while undeclared source fields are
never requested and never read. The official ``algoliasearch`` client is
imported lazily on first extract via the ``algolia`` extra
(``pip install "balt-etl[algolia]"``); the rest of balt never needs it.

Projection and window rules follow SPEC.md section 2 and the
``stream-schema-projection`` capability. The connector is strictly
read-only: it only ever calls ``browse``.
"""

import importlib
import logging
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["AlgoliaConnector", "AlgoliaSettings", "AlgoliaStream"]

_ENV_PREFIX = "BALT_ALGOLIA_"
_APP_ID_ENV = _ENV_PREFIX + "APP_ID"
_API_KEY_ENV = _ENV_PREFIX + "API_KEY"
_INDEX_ENV = _ENV_PREFIX + "INDEX"
_BATCH_ROWS = 10_000
_TIME_ENCODINGS = ("epoch_seconds", "epoch_millis", "iso8601")


class AlgoliaSettings(BaseSettings):
    """Environment configuration for the Algolia connector.

    Loads directly from the ``BALT_ALGOLIA_*`` environment variables; explicit
    ``AlgoliaConnector`` constructor arguments take precedence over these
    environment values. ``index`` is optional here because a stream may also
    carry its own index — the resolution chain is stream → constructor →
    ``BALT_ALGOLIA_INDEX``.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    app_id: str = Field(
        description=(
            "Algolia application ID used to connect "
            f"(environment variable: {_APP_ID_ENV})."
        )
    )
    api_key: str = Field(
        description=(
            "Algolia API key with the browse ACL "
            f"(environment variable: {_API_KEY_ENV})."
        )
    )
    index: str | None = Field(
        default=None,
        description=(
            "Default Algolia index to browse when a stream and the constructor "
            f"omit one (environment variable: {_INDEX_ENV})."
        ),
    )


_ENV_VARS = {
    "app_id": _APP_ID_ENV,
    "api_key": _API_KEY_ENV,
    "index": _INDEX_ENV,
}


@dataclass(frozen=True, slots=True)
class AlgoliaStream:
    """Binds a declared stream schema to an index and window field."""

    spec: StreamSpec
    time_field: str
    time_encoding: str
    index: str | None = None

    def __post_init__(self) -> None:
        if self.time_encoding not in _TIME_ENCODINGS:
            raise ValueError(
                f"stream {self.spec.name!r}: invalid time_encoding {self.time_encoding!r}; "
                f"expected one of {list(_TIME_ENCODINGS)}"
            )


class AlgoliaConnector:
    """Extract window-bounded streams from an Algolia index.

    Each stream is one index plus one time-typed attribute; the caller
    declares the ``StreamSpec`` explicitly (schemas are never introspected
    from the index). Credentials come from the constructor, falling back to
    the ``BALT_ALGOLIA_*`` environment variables.
    """

    name = "algolia"

    def __init__(
        self,
        *,
        streams: tuple[AlgoliaStream, ...],
        app_id: str | None = None,
        api_key: str | None = None,
        index: str | None = None,
    ) -> None:
        self._app_id = app_id
        self._api_key = api_key
        self._index = index
        self._streams = streams
        self._by_name: dict[str, AlgoliaStream] = {}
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
        app_id, api_key, index = self._config(definition)
        client, errors = _client(app_id, api_key)
        return _extract(client, errors, definition, window, index)

    def _resolve(self, stream: str) -> AlgoliaStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _config(self, definition: AlgoliaStream) -> tuple[str, str, str]:
        """Resolve credentials and the stream's index; raise before any client is built."""
        # Explicit constructor arguments win over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        overrides = {
            name: value
            for name, value in (
                ("app_id", self._app_id),
                ("api_key", self._api_key),
                ("index", self._index),
            )
            if value is not None
        }
        try:
            settings = AlgoliaSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        index = definition.index if definition.index is not None else settings.index
        if index is None:
            raise ValueError(
                "no Algolia configuration: pass index=... to the stream or the "
                f"constructor or set {_INDEX_ENV}"
            )
        return settings.app_id, settings.api_key, index


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_ALGOLIA_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field] for field in missing if field in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid Algolia configuration: {exc}")
    override = f"pass {missing[0]}=... to the constructor or "
    return ValueError(f"no Algolia configuration: {override}set {', '.join(variables)}")


def _client(app_id: str, api_key: str) -> tuple[Any, Any]:
    """Import the Algolia client and build one client for this extract.

    The import and configuration errors are eager (raised when ``extract()``
    is called), before any network I/O; the client is closed by ``_extract``
    on every consumption path. Returns the client and the SDK's exception
    module so failures can be translated without importing the SDK anywhere
    else.
    """
    try:
        search = importlib.import_module("algoliasearch.search.client")
        errors = importlib.import_module("algoliasearch.http.exceptions")
    except ImportError as exc:
        raise ImportError(
            "the algolia connector requires the algoliasearch client; install it with "
            'pip install "balt-etl[algolia]"'
        ) from exc
    return search.SearchClientSync(app_id, api_key), errors


def _extract(
    client: Any,
    errors: Any,
    definition: AlgoliaStream,
    window: ExtractWindow,
    index: str,
) -> Iterator[pa.RecordBatch]:
    """Collect, window-filter, and validate the index, then emit batches.

    The whole window materializes before the first yield, so every error
    (unparseable time, missing declared column) raises with zero batches
    emitted; the client is closed by ``finally`` on every path — success,
    failure, or abandonment of the returned iterator.
    """
    spec = definition.spec
    try:
        collected = _windowed_records(client, definition, window, index)
        missing = sorted(
            {
                column
                for _, record in collected
                for column in spec.schema.names
                if record.get(column) is None
            }
        )
        if missing:
            raise ValueError(
                f"stream {spec.name!r}: in-window record(s) missing declared column(s) "
                f"{missing!r} (dropped or renamed?)"
            )
        collected.sort(key=lambda item: item[0])
        records = [record for _, record in collected]
        for start in range(0, len(records), _BATCH_ROWS):
            rows = records[start : start + _BATCH_ROWS]
            yield pa.RecordBatch.from_pylist(rows, schema=spec.schema)
    except errors.AlgoliaUnreachableHostException as exc:
        raise ConnectionError(f"algolia connection failed: {exc}") from exc
    except errors.RequestException as exc:
        raise ConnectionError(f"algolia browse failed: {exc}") from exc
    finally:
        client.close()


def _windowed_records(
    client: Any,
    definition: AlgoliaStream,
    window: ExtractWindow,
    index: str,
) -> list[tuple[str, dict[str, Any]]]:
    """Browse the index and keep the records inside ``[start, end)``.

    Returns ``(objectID, record)`` pairs so the caller can sort the window
    by ``objectID`` (browse's own order follows the index's ranking settings
    and is not stable). Only declared columns (plus the time field) are read
    from each hit; a record whose ``time_field`` is missing or NULL is
    excluded before the window test.
    """
    fetch = list(dict.fromkeys((*definition.spec.schema.names, definition.time_field)))
    collected: list[tuple[str, dict[str, Any]]] = []
    for hit in _browse(client, definition, window, index, fetch):
        # Every Algolia record carries a unique string objectID (required by the
        # client's Hit model), used here only for ordering and error messages.
        object_id: Any = hit["objectID"]
        record: dict[str, Any] = {column: hit.get(column) for column in fetch}
        when = _record_time(record, definition, object_id)
        if when is None or not (window.start <= when < window.end):
            continue
        record[definition.time_field] = when
        collected.append((object_id, record))
    return collected


def _browse(
    client: Any,
    definition: AlgoliaStream,
    window: ExtractWindow,
    index: str,
    fetch: list[str],
) -> Iterator[dict[str, Any]]:
    """Follow the cursor-based browse loop, yielding raw hits as dicts.

    The request asks only for the declared columns; numeric time attributes
    additionally push the half-open window down as ``numericFilters`` (ANDed
    ``>= start`` / ``< end`` comparisons) so pages outside the window are
    never transferred. ``iso8601`` streams cannot narrow server-side and are
    filtered client-side by ``_windowed_records``.
    """
    params: dict[str, Any] = {"query": "", "attributesToRetrieve": fetch}
    filters = _numeric_filters(definition, window)
    if filters is not None:
        params["numericFilters"] = filters
    cursor: str | None = None
    while True:
        page = dict(params)
        if cursor is not None:
            page["cursor"] = cursor
        response = client.browse(index, browse_params=page)
        for hit in response.hits:
            yield _hit_record(hit)
        cursor = getattr(response, "cursor", None)
        if not cursor:
            return


def _numeric_filters(definition: AlgoliaStream, window: ExtractWindow) -> list[str] | None:
    """Window narrowing for numeric time attributes; ``None`` for ``iso8601``."""
    if definition.time_encoding == "iso8601":
        return None
    scale = 1 if definition.time_encoding == "epoch_seconds" else 1000
    start = window.start.timestamp() * scale
    end = window.end.timestamp() * scale
    return [
        f"{definition.time_field} >= {_number(start)}",
        f"{definition.time_field} < {_number(end)}",
    ]


def _number(value: float) -> str:
    """Render a numeric filter operand without float noise (``1.0`` -> ``1``)."""
    return str(int(value)) if value == int(value) else repr(value)


def _hit_record(hit: Any) -> dict[str, Any]:
    """Adapt one browse hit to a plain dict.

    The official client deserializes hits into its ``Hit`` model (extra
    record attributes kept verbatim, ``objectID`` aliased); test fakes and
    raw payloads are already dicts.
    """
    if isinstance(hit, dict):
        return hit
    return hit.model_dump(by_alias=True, exclude_none=True)


def _record_time(
    record: dict[str, Any], definition: AlgoliaStream, object_id: Any
) -> datetime | None:
    """Convert the record's ``time_field`` per its encoding; ``None`` excludes.

    Missing/NULL means SQL NULL semantics (excluded from every window);
    present but unparseable raises naming the stream and the record. All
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
            f"stream {definition.spec.name!r}: record {object_id!r}: time_field "
            f"{definition.time_field!r} value {value!r} is not a valid {encoding} timestamp"
        ) from exc
