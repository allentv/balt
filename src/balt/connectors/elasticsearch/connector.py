"""Elasticsearch source connector: fixed-schema, window-bounded index streams.

Elasticsearch documents are schemaless at the API surface (mappings evolve per
index), so nothing can be introspected as a fixed house schema: the caller
declares each stream as an ``ElasticsearchStream`` binding — a ``StreamSpec``
plus an index name or pattern, a ``time_field``, and its ``time_encoding``.
Each extract opens a point in time over the stream's index pattern, pages with
``search_after`` ordered by the declared ``time_field`` ascending with the
implicit ``_shard_doc`` tiebreaker, narrows recall with a server-side half-open
range query, re-applies the exact ``[start, end)`` predicate client-side after
converting every hit per its encoding, and emits deterministic batches sorted by
(converted time, document ``_id``).

Because the whole window is materialized before emission, schema drift raises
before any batch: a declared column missing (or NULL) on an in-window document
raises naming the stream and the columns, while undeclared source fields are
never read. The client is loaded lazily on first extract via the
``elasticsearch`` extra (``pip install "balt-etl[elasticsearch]"``); the rest of
balt never needs it.

Projection and window rules follow SPEC.md section 2 and the
``stream-schema-projection`` capability.
"""

import importlib
import logging
import math
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
from pydantic import ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["ElasticsearchConnector", "ElasticsearchStream", "ElasticsearchSettings"]

_ENV_PREFIX = "BALT_ELASTICSEARCH_"
_URL_ENV = _ENV_PREFIX + "URL"
_API_KEY_ENV = _ENV_PREFIX + "API_KEY"
_USERNAME_ENV = _ENV_PREFIX + "USERNAME"
_PASSWORD_ENV = _ENV_PREFIX + "PASSWORD"
_DEFAULT_URL = "http://localhost:9200"
_BATCH_ROWS = 10_000
_PAGE_HITS = 1_000
_PIT_KEEP_ALIVE = "1m"
_TIME_ENCODINGS = ("epoch_seconds", "epoch_millis", "iso8601")

_ENV_VARS = {
    "url": _URL_ENV,
    "api_key": _API_KEY_ENV,
    "username": _USERNAME_ENV,
    "password": _PASSWORD_ENV,
}


class ElasticsearchSettings(BaseSettings):
    """Environment-backed configuration for the Elasticsearch connector.

    Loads directly from the ``BALT_ELASTICSEARCH_*`` environment variables with
    no arguments; the connector's constructor ``url`` argument wins over these
    environment values. Optional authentication is either an API key or basic
    credentials, never both.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    url: str = _DEFAULT_URL
    api_key: str = ""
    username: str = ""
    password: str = ""


@dataclass(frozen=True, slots=True)
class ElasticsearchStream:
    """Binds a declared stream schema to one index pattern and window field."""

    spec: StreamSpec
    index: str
    time_field: str
    time_encoding: str

    def __post_init__(self) -> None:
        if self.time_encoding not in _TIME_ENCODINGS:
            raise ValueError(
                f"stream {self.spec.name!r}: invalid time_encoding {self.time_encoding!r}; "
                f"expected one of {list(_TIME_ENCODINGS)}"
            )
        if not self.index.strip():
            raise ValueError(f"stream {self.spec.name!r}: index must be a non-empty name or pattern")
        if self.spec.schema.get_field_index(self.time_field) < 0:
            raise ValueError(
                f"stream {self.spec.name!r}: time_field {self.time_field!r} is not a declared column"
            )


class ElasticsearchConnector:
    """Extract window-bounded streams from Elasticsearch index patterns.

    Each stream is one index pattern plus one time-typed field; the caller
    declares the ``StreamSpec`` explicitly (mappings are never introspected).
    The URL comes from the constructor, falling back to the
    ``BALT_ELASTICSEARCH_URL`` environment variable, then the default.
    """

    name = "elasticsearch"

    def __init__(self, *, streams: tuple[ElasticsearchStream, ...], url: str | None = None) -> None:
        self._url = url
        self._streams = streams
        self._by_name: dict[str, ElasticsearchStream] = {}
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
        client, es = _client(_settings(self._url))
        return _extract(client, es, definition, window)

    def _resolve(self, stream: str) -> ElasticsearchStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None


def _settings(url: str | None) -> ElasticsearchSettings:
    """Resolve configuration; the constructor ``url`` wins over the environment."""
    overrides = {"url": url} if url is not None else {}
    try:
        return ElasticsearchSettings(**overrides)
    except ValidationError as exc:
        raise _settings_error(exc) from exc


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_ELASTICSEARCH_*`` variables."""
    named = [
        (_ENV_VARS[str(error["loc"][0])], str(error["loc"][0]))
        for error in exc.errors()
        if error["loc"] and str(error["loc"][0]) in _ENV_VARS
    ]
    if not named:
        return ValueError(f"invalid Elasticsearch configuration: {exc}")
    if len(named) == 1:
        variable, field = named[0]
        return ValueError(
            f"invalid Elasticsearch configuration: {exc}; pass {field}=... to the constructor "
            f"or set {variable}"
        )
    return ValueError(
        f"invalid Elasticsearch configuration: {exc}; set {', '.join(variable for variable, _ in named)}"
    )


def _auth_kwargs(settings: ElasticsearchSettings) -> dict[str, Any]:
    """Optional authentication: a truthy API key, otherwise basic credentials."""
    if settings.api_key:
        return {"api_key": settings.api_key}
    if settings.username or settings.password:
        return {"basic_auth": (settings.username, settings.password)}
    return {}


def _client(settings: ElasticsearchSettings) -> tuple[Any, Any]:
    """Validate the URL, import the official client, and build one client for this extract.

    URL and import errors are eager (raised when ``extract()`` is called); the
    client connects lazily on the first request and is closed by ``_extract``
    on every consumption path. The returned module carries the client's own
    exception classes, so ``_extract`` never confuses them with the builtins.
    """
    url = settings.url
    if not url.lower().startswith(("http://", "https://")):
        raise ValueError(
            f"invalid Elasticsearch URL {url!r}: expected an http(s):// address; the URL comes "
            f"from the constructor or the {_URL_ENV} environment variable"
        )
    try:
        es: Any = importlib.import_module("elasticsearch")
    except ImportError as exc:
        raise ImportError(
            "the elasticsearch connector requires the elasticsearch client; install it with "
            'pip install "balt-etl[elasticsearch]"'
        ) from exc
    client = es.Elasticsearch(url, **_auth_kwargs(settings))
    return client, es


def _extract(
    client: Any,
    es: Any,
    definition: ElasticsearchStream,
    window: ExtractWindow,
) -> Iterator[pa.RecordBatch]:
    """Collect, window-filter, and validate the index, then emit batches.

    The whole window materializes before the first yield, so every error
    (unparseable time, missing declared column, failed page) raises with zero
    batches emitted; the client is closed by ``finally`` on every path —
    success, failure, or abandonment of the returned iterator.
    """
    spec = definition.spec
    try:
        collected = _collect(client, definition, window)
        missing = sorted(
            {
                column
                for _, _, row in collected
                for column in spec.schema.names
                if row.get(column) is None
            }
        )
        if missing:
            raise ValueError(
                f"stream {spec.name!r}: in-window record(s) missing declared column(s) "
                f"{missing!r} (dropped or renamed?)"
            )
        collected.sort(key=lambda item: (item[0], item[1]))
        rows = [row for _, _, row in collected]
        for start in range(0, len(rows), _BATCH_ROWS):
            yield pa.RecordBatch.from_pylist(rows[start : start + _BATCH_ROWS], schema=spec.schema)
    except es.ConnectionError as exc:
        raise ConnectionError(f"elasticsearch connection failed: {exc}") from exc
    except es.ApiError as exc:
        raise ConnectionError(f"elasticsearch search failed: {exc}") from exc
    finally:
        client.close()


def _collect(
    client: Any,
    definition: ElasticsearchStream,
    window: ExtractWindow,
) -> list[tuple[datetime, str, dict[str, Any]]]:
    """Page the PIT snapshot and keep the documents inside ``[start, end)``.

    Returns ``(converted time, document _id, row)`` triples — the time and
    ``_id`` drive the deterministic emission order and are never emitted
    themselves (the time replaces the raw field value in the row). The PIT is
    closed best-effort in ``finally``: a close failure after extraction never
    fails the extract.
    """
    spec = definition.spec
    columns = list(spec.schema.names)
    query = _range_query(definition, window)
    time_sort: dict[str, Any] = {
        definition.time_field: {"order": "asc", "unmapped_type": "date"}
    }
    pit_id: Any = client.open_point_in_time(index=definition.index, keep_alive=_PIT_KEEP_ALIVE)
    collected: list[tuple[datetime, str, dict[str, Any]]] = []
    try:
        search_after: list[Any] | None = None
        while True:
            request: dict[str, Any] = {
                "pit": {"id": pit_id, "keep_alive": _PIT_KEEP_ALIVE},
                "query": query,
                "sort": [time_sort, {"_shard_doc": "asc"}],
                "size": _PAGE_HITS,
                "source": columns,
            }
            if search_after is not None:
                request["search_after"] = search_after
            response = client.search(**request)
            refreshed = response.get("pit_id")
            if refreshed:
                pit_id = refreshed  # the API contract: each response may carry a newer id
            hits = response["hits"]["hits"]
            for hit in hits:
                source = hit["_source"]
                when = _record_time(source, definition, hit["_id"])
                if when is None or not (window.start <= when < window.end):
                    continue
                row = {column: source.get(column) for column in columns}
                row[definition.time_field] = when
                collected.append((when, str(hit["_id"]), row))
            if len(hits) < _PAGE_HITS:
                break
            search_after = hits[-1]["sort"]
        return collected
    finally:
        try:
            client.close_point_in_time(id=pit_id)
        except Exception:
            pass  # best-effort: a PIT close failure must not fail the extract


def _range_query(definition: ElasticsearchStream, window: ExtractWindow) -> dict[str, Any]:
    """The server-side half-open range over ``time_field``: a superset of the window.

    Bounds are expressed in the stream's declared encoding — exact ISO 8601 UTC
    strings, or integers floored/ceiled outward for the epoch encodings — so
    the mapping-aware server narrows recall without ever excluding an
    in-window document; the exact client-side predicate re-decides every
    boundary.
    """
    encoding = definition.time_encoding
    if encoding == "epoch_seconds":
        lower: Any = math.floor(window.start.timestamp())
        upper: Any = math.ceil(window.end.timestamp())
    elif encoding == "epoch_millis":
        lower = math.floor(window.start.timestamp() * 1000)
        upper = math.ceil(window.end.timestamp() * 1000)
    else:
        lower = window.start.astimezone(UTC).isoformat().replace("+00:00", "Z")
        upper = window.end.astimezone(UTC).isoformat().replace("+00:00", "Z")
    return {"range": {definition.time_field: {"gte": lower, "lt": upper}}}


def _record_time(source: dict[str, Any], definition: ElasticsearchStream, doc_id: Any) -> datetime | None:
    """Convert the document's ``time_field`` per its encoding; ``None`` excludes.

    Missing/NULL means SQL NULL semantics (excluded from every window);
    present but unparseable raises naming the stream, the field, and the
    document ``_id``. All values normalize to tz-aware UTC for the half-open
    ``[start, end)`` test.
    """
    value = source.get(definition.time_field)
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
            f"stream {definition.spec.name!r}: document {doc_id!r}: time_field "
            f"{definition.time_field!r} value {value!r} is not a valid {encoding} timestamp"
        ) from exc
