"""Chromadb source connector: window-bounded, fixed-schema collection records.

Chroma collections are schemaless — every collection defines its own metadata
keys — so nothing can be introspected: the caller declares each stream as a
``ChromadbStream`` binding (a ``StreamSpec`` plus an optional
``collection_pattern``, a ``time_field``, and its ``time_encoding``). Each
extract pages ``list_collections``, keeps only the collections matching the
pattern (case-sensitive fnmatch; ``None`` = all), reads their records with
``collection.get(include=["documents", "metadatas"])`` paged by limit/offset
(embeddings are never requested), places each record in the half-open window
``[start, end)`` on the stream's ``time_field`` per its encoding, and emits
deterministic batches sorted by ``(collection, id)``.

Because the whole window materializes before emission, schema drift raises
before any batch: a declared column missing (or NULL) on an in-window record
raises naming the stream and the column, while undeclared source fields are
never read. A record lacking the time field is excluded, exactly as a NULL
time column would be excluded by a SQL range predicate. The client is loaded
lazily on first extract via the ``chromadb`` extra
(``pip install "balt-etl[chromadb]"``); the rest of balt never needs it.

Projection and window rules follow SPEC.md section 2 and the
``stream-schema-projection`` capability. The connector only lists and reads
collections and records — never creates, modifies, or deletes any.
"""

import fnmatch
import importlib
import logging
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["ChromadbConnector", "ChromadbSettings", "ChromadbStream", "Connect"]

_BATCH_ROWS = 10_000
_PAGE_ROWS = 1_000
_LIST_PAGE = 100
_TIME_ENCODINGS = ("epoch_seconds", "epoch_millis", "iso8601")
#: Exactly what a read may request: ids always come back; embeddings never do.
_INCLUDE = ("documents", "metadatas")
_ENV_PREFIX = "BALT_CHROMADB_"
_ENV_VARS = {
    "host": _ENV_PREFIX + "HOST",
    "port": _ENV_PREFIX + "PORT",
    "ssl": _ENV_PREFIX + "SSL",
    "token": _ENV_PREFIX + "TOKEN",
    "tenant": _ENV_PREFIX + "TENANT",
    "database": _ENV_PREFIX + "DATABASE",
}


class ChromadbSettings(BaseSettings):
    """Environment configuration for the chromadb connector, from ``BALT_CHROMADB_*``.

    ``ChromadbSettings()`` reads the environment directly with no other
    arguments; each field's description names its exact variable so IDEs
    surface the setting where operators configure integrations. Defaults
    mirror ``chromadb.HttpClient``'s own: ``localhost:8000``, no SSL, no
    auth token, and the server's default tenant/database when unset.
    Explicit ``ChromadbConnector`` constructor arguments win over these
    environment values; an invalid value raises an error naming the variable.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    host: str = Field(
        default="localhost",
        description=(
            "Chroma server host (environment variable: BALT_CHROMADB_HOST)."
        ),
    )
    port: int = Field(
        default=8000,
        description=(
            "Chroma server port (environment variable: BALT_CHROMADB_PORT)."
        ),
    )
    ssl: bool = Field(
        default=False,
        description=(
            "Whether to use https:// for the server connection "
            "(environment variable: BALT_CHROMADB_SSL)."
        ),
    )
    token: str | None = Field(
        default=None,
        description=(
            "Auth token sent via the X-Chroma-Token header when set "
            "(environment variable: BALT_CHROMADB_TOKEN)."
        ),
    )
    tenant: str | None = Field(
        default=None,
        description=(
            "Tenant to read from; the server default is used when unset "
            "(environment variable: BALT_CHROMADB_TENANT)."
        ),
    )
    database: str | None = Field(
        default=None,
        description=(
            "Database to read from; the server default is used when unset "
            "(environment variable: BALT_CHROMADB_DATABASE)."
        ),
    )


@dataclass(frozen=True, slots=True)
class ChromadbStream:
    """Binds a declared stream schema to collections and a window field.

    ``collection_pattern`` is a case-sensitive glob matched with
    ``fnmatch.fnmatchcase`` against collection names; ``None`` matches every
    collection on the configured tenant/database.

    ``time_encoding`` is one of ``epoch_seconds``, ``epoch_millis``, or
    ``iso8601`` — every value is normalized to tz-aware UTC for the
    half-open ``[start, end)`` test.
    """

    spec: StreamSpec
    time_field: str
    time_encoding: str
    collection_pattern: str | None = None

    def __post_init__(self) -> None:
        if self.time_encoding not in _TIME_ENCODINGS:
            raise ValueError(
                f"stream {self.spec.name!r}: invalid time_encoding {self.time_encoding!r}; "
                f"expected one of {list(_TIME_ENCODINGS)}"
            )


#: Builds the ``chromadb.HttpClient`` from resolved settings; tests inject a fake.
Connect = Callable[[ChromadbSettings], Any]


class ChromadbConnector:
    """Extract window-bounded record streams from a Chroma server's collections.

    Each stream is one optional collection pattern plus one metadata-typed
    window field; the caller declares the ``StreamSpec`` explicitly (fixed
    schemas are never introspected from the collections). Connection settings
    come from constructor arguments, falling back to the ``BALT_CHROMADB_*``
    environment variables. The client is read-only: the connector only lists
    collections and reads records.
    """

    name = "chromadb"

    def __init__(
        self,
        host: str | None = None,
        port: int | None = None,
        ssl: bool | None = None,
        token: str | None = None,
        tenant: str | None = None,
        database: str | None = None,
        *,
        streams: tuple[ChromadbStream, ...],
        connect: Connect | None = None,
    ) -> None:
        self._overrides: dict[str, Any] = {
            key: value
            for key, value in (
                ("host", host),
                ("port", port),
                ("ssl", ssl),
                ("token", token),
                ("tenant", tenant),
                ("database", database),
            )
            if value is not None
        }
        self._streams = streams
        self._connect = connect
        self._by_name: dict[str, ChromadbStream] = {}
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
        settings = self._config()
        client = self._connect(settings) if self._connect is not None else _client(settings)
        return _extract(client, definition, window)

    def _config(self) -> ChromadbSettings:
        # Explicit constructor arguments win over the environment: pydantic
        # gives init values precedence, and omitted fields fall back to it.
        try:
            return ChromadbSettings(**self._overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc

    def _resolve(self, stream: str) -> ChromadbStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_CHROMADB_*`` variables."""
    fields = [str(error["loc"][0]) for error in exc.errors() if error["loc"]]
    variables = list(dict.fromkeys(_ENV_VARS[field] for field in fields if field in _ENV_VARS))
    if not variables:
        return ValueError(f"invalid chromadb configuration: {exc}")
    detail = exc.errors()[0]["msg"] if exc.errors() else str(exc)
    return ValueError(f"invalid chromadb configuration from {', '.join(variables)}: {detail}")


def _client(settings: ChromadbSettings) -> Any:
    """Import the chromadb client and build one ``HttpClient`` for this extract.

    The missing extra raises ``ImportError`` naming ``balt-etl[chromadb]``
    (ADR 0003); construction failures against the server become chained
    ``ConnectionError``s. Tenant/database are only passed when configured so
    the server's own defaults apply.
    """
    try:
        chromadb = importlib.import_module("chromadb")
        chromadb_config = importlib.import_module("chromadb.config")
    except ImportError as exc:
        raise ImportError(
            "the chromadb connector requires the chromadb client; install it with "
            'pip install "balt-etl[chromadb]"'
        ) from exc
    kwargs: dict[str, Any] = {
        "host": settings.host,
        "port": settings.port,
        "ssl": settings.ssl,
    }
    if settings.tenant is not None:
        kwargs["tenant"] = settings.tenant
    if settings.database is not None:
        kwargs["database"] = settings.database
    if settings.token is not None:
        kwargs["settings"] = chromadb_config.Settings(
            chroma_client_auth_provider="chromadb.auth.token_authn.TokenAuthClientProvider",
            chroma_client_auth_credentials=settings.token,
            chroma_auth_token_transport_header="X-Chroma-Token",
        )
    try:
        return chromadb.HttpClient(**kwargs)
    except Exception as exc:
        raise ConnectionError(f"chromadb connection failed: {exc}") from exc


def _extract(
    client: Any,
    definition: ChromadbStream,
    window: ExtractWindow,
) -> Iterator[pa.RecordBatch]:
    """Collect, window-filter, and validate the matched collections, then emit batches.

    The whole window materializes before the first yield, so every error
    (unparseable time, missing declared column, client failure) raises with
    zero batches emitted; rows arrive sorted by ``(collection, id)`` so an
    unchanged source yields byte-identical batches on rerun.
    """
    spec = definition.spec
    rows = _windowed_rows(client, definition, window)
    missing = sorted(
        {
            column
            for _, _, row in rows
            for column in spec.schema.names
            if row.get(column) is None
        }
    )
    if missing:
        raise ValueError(
            f"stream {spec.name!r}: in-window record(s) missing declared column(s) "
            f"{missing!r} (dropped or renamed?)"
        )
    rows.sort(key=lambda item: (item[0], item[1]))
    for start in range(0, len(rows), _BATCH_ROWS):
        window_rows = [row for _, _, row in rows[start : start + _BATCH_ROWS]]
        yield pa.RecordBatch.from_pylist(window_rows, schema=spec.schema)


def _windowed_rows(
    client: Any,
    definition: ChromadbStream,
    window: ExtractWindow,
) -> list[tuple[str, str, dict[str, Any]]]:
    """Read every matching collection and keep the records inside ``[start, end)``.

    Collections are read in sorted name order and records are re-sorted by
    ``(collection, id)`` by the caller, so an unchanged server yields
    byte-identical batches on rerun. A record whose ``time_field`` is missing
    or NULL is excluded before the window test; an unparseable time value
    raises naming the stream, collection, and record id.
    """
    spec = definition.spec
    rows: list[tuple[str, str, dict[str, Any]]] = []
    for name in _matched_collections(client, definition):
        for ident, document, metadata in _read_collection(client, name):
            when = _record_time(name, ident, document, metadata, definition)
            if when is None or not (window.start <= when < window.end):
                continue
            row = {
                column: _value(name, ident, document, metadata, column)
                for column in spec.schema.names
            }
            if definition.time_field in row:
                row[definition.time_field] = when
            rows.append((name, ident, row))
    return rows


def _matched_collections(client: Any, definition: ChromadbStream) -> list[str]:
    """Page ``list_collections`` and keep only the pattern's names, sorted.

    Collections that match no stream's pattern are never read for this
    stream; listing them is a read-only name scan, not a record read.
    """
    names: list[str] = []
    offset = 0
    while True:
        try:
            page = client.list_collections(limit=_LIST_PAGE, offset=offset)
        except Exception as exc:
            raise ConnectionError(f"chromadb connection failed: {exc}") from exc
        names.extend(_collection_name(item) for item in page)
        if len(page) < _LIST_PAGE:
            break
        offset += _LIST_PAGE
    if definition.collection_pattern is None:
        return sorted(names)
    return sorted(
        name for name in names if fnmatch.fnmatchcase(name, definition.collection_pattern)
    )


def _collection_name(item: Any) -> str:
    """Collection names arrive as strings or handles depending on client version."""
    return item if isinstance(item, str) else item.name


def _read_collection(
    client: Any, name: str
) -> Iterator[tuple[str, str | None, dict[str, Any] | None]]:
    """Read one collection's records by limit/offset; embeddings are never requested."""
    try:
        collection = client.get_collection(name)
    except Exception as exc:
        raise ConnectionError(f"chromadb read failed: {exc}") from exc
    offset = 0
    while True:
        try:
            page = collection.get(
                limit=_PAGE_ROWS, offset=offset, include=list(_INCLUDE)
            )
        except Exception as exc:
            raise ConnectionError(f"chromadb read failed: {exc}") from exc
        ids = page.get("ids") or []
        documents = page.get("documents") or []
        metadatas = page.get("metadatas") or []
        yield from zip(ids, documents, metadatas, strict=True)
        if len(ids) < _PAGE_ROWS:
            return
        offset += len(ids)


def _value(
    collection: str,
    ident: str,
    document: str | None,
    metadata: dict[str, Any] | None,
    column: str,
) -> Any:
    """Resolve a declared column from record context; reserved names shadow metadata."""
    if column == "collection":
        return collection
    if column == "id":
        return ident
    if column == "document":
        return document
    return (metadata or {}).get(column)


def _record_time(
    collection: str,
    ident: str,
    document: str | None,
    metadata: dict[str, Any] | None,
    definition: ChromadbStream,
) -> datetime | None:
    """Convert the ``time_field`` per its encoding; ``None`` excludes the record.

    Missing/NULL means SQL NULL semantics (excluded from every window);
    present but unparseable raises naming the stream, collection, and id.
    All values normalize to tz-aware UTC for the half-open ``[start, end)``.
    """
    value = _value(collection, ident, document, metadata, definition.time_field)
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
            f"stream {definition.spec.name!r}: collection {collection!r} record {ident!r}: "
            f"time_field {definition.time_field!r} value {value!r} is not a valid "
            f"{encoding} timestamp"
        ) from exc
