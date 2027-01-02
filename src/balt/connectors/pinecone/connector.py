"""Pinecone source connector: window-bounded record-metadata streams.

Pinecone is a managed vector database whose records carry arbitrary,
schemaless metadata — any field can be added per record — so nothing can be
introspected: the caller declares each stream as a ``PineconeStream`` binding
(a ``StreamSpec`` plus a metadata ``time_field``, a ``time_encoding``, and an
optional record-id ``prefix``). Each extract enumerates the configured
index/namespace with the official client's server-side metadata filter for
the half-open window ``[start, end)``, re-verifies the window client-side,
keeps only the record id and the declared metadata columns (vector values are
excluded), sorts by record id, and emits deterministic batches.

Because the whole window is materialized before emission, schema drift raises
before any batch: a declared column missing (or NULL) on an in-window record
raises naming the stream and the columns, while undeclared source fields are
never read. The SDK is loaded lazily on extract via the ``pinecone`` extra
(``pip install "balt-etl[pinecone]"``); the rest of balt never needs it.
Extraction issues read-only calls only.

Window and projection rules follow SPEC.md and the
``stream-schema-projection`` capability.
"""

import logging
import math
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["PineconeConnector", "PineconeSettings", "PineconeStream"]

_ENV_PREFIX = "BALT_PINECONE_"
_API_KEY_ENV = _ENV_PREFIX + "API_KEY"
_INDEX_ENV = _ENV_PREFIX + "INDEX"
_ENVIRONMENT_ENV = _ENV_PREFIX + "ENVIRONMENT"
_NAMESPACE_ENV = _ENV_PREFIX + "NAMESPACE"
_BATCH_ROWS = 10_000  # the documented fetch_by_metadata page maximum
_TIME_ENCODINGS = ("epoch_seconds", "epoch_millis", "iso8601")


class PineconeSettings(BaseSettings):
    """Environment configuration for the Pinecone connector, via ``BALT_PINECONE_*``.

    Every field description names its environment variable so the class
    surfaces the exact variable in IDEs; explicit ``PineconeConnector``
    constructor arguments take precedence over these environment values.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    api_key: str = Field(
        description=(
            "Pinecone API key used for every control-plane and data-plane call "
            f"(environment variable: {_API_KEY_ENV})."
        )
    )
    index: str = Field(
        description=(
            "Name of the single vector index this connector reads "
            f"(environment variable: {_INDEX_ENV})."
        )
    )
    environment: str | None = Field(
        default=None,
        description=(
            "Optional control-plane endpoint passed as Pinecone(host=...); "
            f"unset talks to the public API (environment variable: {_ENVIRONMENT_ENV})."
        ),
    )
    namespace: str = Field(
        default="",
        description=(
            "Index namespace to enumerate; empty selects the default namespace "
            f"(environment variable: {_NAMESPACE_ENV})."
        ),
    )


_ENV_VARS = {
    "api_key": _API_KEY_ENV,
    "index": _INDEX_ENV,
    "environment": _ENVIRONMENT_ENV,
    "namespace": _NAMESPACE_ENV,
}


@dataclass(frozen=True, slots=True)
class PineconeStream:
    """Binds a declared stream schema to a metadata window field and id prefix."""

    spec: StreamSpec
    time_field: str
    time_encoding: str
    prefix: str | None = None

    def __post_init__(self) -> None:
        if self.time_encoding not in _TIME_ENCODINGS:
            raise ValueError(
                f"stream {self.spec.name!r}: invalid time_encoding {self.time_encoding!r}; "
                f"expected one of {list(_TIME_ENCODINGS)}"
            )
        schema = self.spec.schema
        if "id" not in schema.names or schema.field("id").type != pa.string():
            raise ValueError(
                f"stream {self.spec.name!r}: schema must declare a string 'id' column"
            )
        if self.time_field not in schema.names:
            raise ValueError(
                f"stream {self.spec.name!r}: schema must declare the time_field column "
                f"{self.time_field!r}"
            )
        time_type = schema.field(self.time_field).type
        if not isinstance(time_type, pa.TimestampType) or time_type.tz is None:
            raise ValueError(
                f"stream {self.spec.name!r}: time_field column {self.time_field!r} must be "
                f"a timezone-aware timestamp"
            )


class PineconeConnector:
    """Extract window-bounded streams from one Pinecone index and namespace.

    Each stream is one metadata time field plus an optional id prefix; the
    caller declares the ``StreamSpec`` explicitly (record metadata is
    schemaless, so nothing can be introspected). Configuration comes from the
    constructor, falling back to the ``BALT_PINECONE_*`` environment variables.
    """

    name = "pinecone"

    def __init__(
        self,
        index: str | None = None,
        *,
        api_key: str | None = None,
        environment: str | None = None,
        namespace: str | None = None,
        streams: tuple[PineconeStream, ...],
    ) -> None:
        self._index = index
        self._api_key = api_key
        self._environment = environment
        self._namespace = namespace
        self._streams = streams
        self._by_name: dict[str, PineconeStream] = {}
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
        pinecone = _sdk()
        index = _open_index(pinecone, settings)
        return _extract(pinecone, index, definition, window, settings.namespace)

    def _config(self) -> PineconeSettings:
        # Explicit constructor arguments win over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        overrides = {
            name: value
            for name, value in (
                ("index", self._index),
                ("api_key", self._api_key),
                ("environment", self._environment),
                ("namespace", self._namespace),
            )
            if value is not None
        }
        try:
            return PineconeSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc

    def _resolve(self, stream: str) -> PineconeStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_PINECONE_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field] for field in missing if field in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid Pinecone configuration: {exc}")
    if len(variables) == 1:
        missing_field = next(name for name in missing if name in _ENV_VARS)
        override = f"pass {missing_field}=... to the constructor or "
    else:
        override = "pass index=/api_key= to the constructor or "
    return ValueError(f"no Pinecone configuration: {override}set {', '.join(variables)}")


def _sdk() -> Any:
    """Import the Pinecone SDK lazily; a missing extra names ``balt-etl[pinecone]``."""
    try:
        import pinecone
    except ImportError as exc:
        raise ImportError(
            "the pinecone connector requires the Pinecone SDK; install it with "
            'pip install "balt-etl[pinecone]"'
        ) from exc
    return pinecone


def _open_index(pinecone: Any, settings: PineconeSettings) -> Any:
    """Build the control-plane client and resolve the index host eagerly.

    Resolution happens when ``extract()`` is called, so a bad index name or an
    unreachable service fails before any record is read; every SDK failure is
    translated with its original cause preserved.
    """
    kwargs: dict[str, Any] = {"api_key": settings.api_key}
    if settings.environment is not None:
        kwargs["host"] = settings.environment
    try:
        client = pinecone.Pinecone(**kwargs)
        return client.index(name=settings.index)
    except pinecone.NotFoundError as exc:
        raise ConnectionError(
            f"pinecone index {settings.index!r} does not exist; set {_INDEX_ENV} to an "
            f"index in this API key's project: {exc}"
        ) from exc
    except (pinecone.PineconeConnectionError, pinecone.PineconeTimeoutError) as exc:
        raise ConnectionError(f"pinecone connection failed: {exc}") from exc
    except pinecone.PineconeError as exc:
        raise ConnectionError(f"pinecone read failed: {exc}") from exc


def _extract(
    pinecone: Any,
    index: Any,
    definition: PineconeStream,
    window: ExtractWindow,
    namespace: str,
) -> Iterator[pa.RecordBatch]:
    """Collect, window-filter, and validate the namespace, then emit batches.

    The whole window materializes before the first yield, so every error
    (unparseable time, missing declared column, refused page) raises with zero
    batches emitted; the index is closed by ``finally`` on every path —
    success, failure, or abandonment of the returned iterator.
    """
    spec = definition.spec
    try:
        records = _windowed_records(index, definition, window, namespace)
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
    except (pinecone.PineconeConnectionError, pinecone.PineconeTimeoutError) as exc:
        raise ConnectionError(f"pinecone connection failed: {exc}") from exc
    except pinecone.PineconeError as exc:
        raise ConnectionError(f"pinecone read failed: {exc}") from exc
    finally:
        index.close()


def _windowed_records(
    index: Any,
    definition: PineconeStream,
    window: ExtractWindow,
    namespace: str,
) -> list[dict[str, Any]]:
    """Fetch every matching record and keep the ones inside ``[start, end)``.

    Pages arrive in server order (unspecified for ``fetch_by_metadata``), so
    records are collected keyed by record id — deduplicating any page overlap —
    and sorted lexicographically before emission, giving an unchanged index
    byte-identical batches on rerun. Records outside the id prefix, outside
    the window, or lacking ``time_field`` are excluded here.
    """
    spec = definition.spec
    server_filter = _server_filter(definition, window)
    records: dict[str, dict[str, Any]] = {}
    token: str | None = None
    while True:
        page = index.fetch_by_metadata(
            filter=server_filter,
            namespace=namespace,
            limit=_BATCH_ROWS,
            pagination_token=token,
        )
        for ident, vector in (page.vectors or {}).items():
            if definition.prefix is not None and not ident.startswith(definition.prefix):
                continue
            metadata: dict[str, Any] = vector.metadata or {}
            when = _record_time(metadata, definition, ident)
            if when is None or not (window.start <= when < window.end):
                continue
            row: dict[str, Any] = {"id": ident, definition.time_field: when}
            for column in spec.schema.names:
                if column != "id" and column != definition.time_field:
                    row[column] = metadata.get(column)
            records[ident] = row
        pagination = page.pagination
        token = pagination.next if pagination is not None else None
        if token is None:
            break
    return [records[ident] for ident in sorted(records)]


def _server_filter(definition: PineconeStream, window: ExtractWindow) -> dict[str, Any]:
    """Server-side narrowing filter for ``fetch_by_metadata``, widened to a superset.

    Range operators are number-only, so the epoch encodings use
    ``floor(start)``/``ceil(end)`` in their unit: the rendered bounds can only
    admit extra records, never drop an in-window one. ``iso8601`` values are
    strings and the filter language offers no string ranges, so the server
    narrows to records carrying the time field at all. The client-side window
    check is authoritative either way.
    """
    field = definition.time_field
    if definition.time_encoding == "iso8601":
        return {field: {"$exists": True}}
    scale = 1000 if definition.time_encoding == "epoch_millis" else 1
    low = math.floor(window.start.timestamp() * scale)
    high = math.ceil(window.end.timestamp() * scale)
    return {"$and": [{field: {"$gte": low}}, {field: {"$lt": high}}]}


def _record_time(
    metadata: dict[str, Any],
    definition: PineconeStream,
    ident: str,
) -> datetime | None:
    """Convert the record's ``time_field`` per its encoding; ``None`` excludes.

    Missing/NULL means SQL NULL semantics (excluded from every window);
    present but unparseable raises naming the stream and the record id. All
    values normalize to tz-aware UTC for the half-open ``[start, end)`` test.
    """
    value = metadata.get(definition.time_field)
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
            f"stream {definition.spec.name!r}: record {ident!r}: time_field "
            f"{definition.time_field!r} value {value!r} is not a valid {encoding} timestamp"
        ) from exc
