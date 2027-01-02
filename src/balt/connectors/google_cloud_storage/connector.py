"""Google Cloud Storage source connector: window-bounded blob datasets.

Extracts fixed-schema, window-bounded record streams from datasets (Parquet,
JSONL, CSV) living in a GCS bucket. A bucket holds arbitrary datasets, so
nothing can be introspected: the caller declares each stream as a
``GoogleCloudStorageStream`` binding — a ``StreamSpec`` plus the blob
``format``, an optional blob ``prefix`` composed under the configured base
prefix, and an optional ``suffix`` defaulting to the format's conventional
extension (which keeps marker blobs like ``_SUCCESS`` out of the parse path).

Each extract lists the configured bucket with
``bucket.list_blobs(prefix=base+stream.prefix)``, keeps blobs whose name
matches the suffix and whose ``updated`` timestamp falls in the half-open
window ``[start, end)`` (tz-aware UTC, bounds from ``ExtractWindow`` only —
never the wall clock), parses each selected blob in native pyarrow
(``pyarrow.parquet``/``pyarrow.csv``/``pyarrow.json``), projects and casts
onto the declared ``StreamSpec.schema``, and emits streaming
``pa.RecordBatch``es in deterministic lexicographic blob-name order.

Window membership is decided by the blob's ``updated`` metadata alone:
out-of-window blobs cost only the listing, records of a selected blob are
emitted whole, and reruns over an unchanged bucket select the identical blob
set. Because the whole window is validated before the first batch, schema
drift raises with zero batches emitted — a declared column missing from a
blob raises naming stream, column, and blob; undeclared source columns are
dropped by the projection; naive source timestamps are interpreted as UTC.

Configuration is constructor argument → environment → default:
``BALT_GCS_BUCKET`` (required), ``BALT_GCS_PREFIX``, ``BALT_GCS_PROJECT``,
``BALT_GCS_CREDENTIALS`` (service-account JSON key file; Application Default
Credentials when unset). The official ``google-cloud-storage`` client is
imported lazily inside the client factory only — never in
``src/balt/__init__.py``, ``contracts.py``, or ``testing.py`` — and a missing
extra names ``balt-etl[google-cloud-storage]`` (ADR 0003). Listing, download,
and credential failures raise chained ``ConnectionError``s that preserve the
SDK error; config errors are ``ValueError``s naming the ``BALT_GCS_*``
variable. Projection and window rules follow SPEC.md section 2 and the
``stream-schema-projection`` capability.
"""

import importlib
import io
import logging
import os
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from operator import attrgetter
from pathlib import Path
from typing import Any, cast

import pyarrow as pa
import pyarrow.csv as pa_csv
import pyarrow.json as pa_json
import pyarrow.parquet as pq
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "GoogleCloudStorageConnector",
    "GoogleCloudStorageSettings",
    "GoogleCloudStorageStream",
]

_ENV_PREFIX = "BALT_GCS_"
_BUCKET_ENV = _ENV_PREFIX + "BUCKET"
_PREFIX_ENV = _ENV_PREFIX + "PREFIX"
_PROJECT_ENV = _ENV_PREFIX + "PROJECT"
_CREDENTIALS_ENV = _ENV_PREFIX + "CREDENTIALS"
_BATCH_ROWS = 10_000  # mirrors the house constant
_FORMATS = ("csv", "jsonl", "parquet")
_FORMAT_SUFFIXES = {"csv": ".csv", "jsonl": ".jsonl", "parquet": ".parquet"}

_ENV_VARS = {
    "bucket": _BUCKET_ENV,
    "prefix": _PREFIX_ENV,
    "project": _PROJECT_ENV,
    "credentials": _CREDENTIALS_ENV,
}


class GoogleCloudStorageSettings(BaseSettings):
    """Environment-backed configuration for the Google Cloud Storage connector.

    Loads directly from the ``BALT_GCS_*`` environment variables with no
    arguments; explicit ``GoogleCloudStorageConnector`` constructor keyword
    arguments win over these environment values. Every description names its
    exact variable so IDEs surface the setting where operators configure
    integrations.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    bucket: str = Field(
        min_length=1,
        description=(
            "GCS bucket holding the datasets to extract "
            f"(environment variable: {_BUCKET_ENV})."
        ),
    )
    prefix: str = Field(
        default="",
        description=(
            "Base prefix every stream's blob prefix is composed under "
            f"(environment variable: {_PREFIX_ENV}; defaults to '')."
        ),
    )
    project: str | None = Field(
        default=None,
        description=(
            "Quota/billing project for the storage client "
            f"(environment variable: {_PROJECT_ENV}; defaults to the client's own "
            "project)."
        ),
    )
    credentials: str | None = Field(
        default=None,
        description=(
            "Path to a service-account JSON key file; falls back to Application "
            f"Default Credentials when unset (environment variable: {_CREDENTIALS_ENV})."
        ),
    )


@dataclass(frozen=True, slots=True)
class GoogleCloudStorageStream:
    """Binds a declared stream schema to a blob format, prefix, and suffix.

    Streams are caller-declared bindings — the connector never introspects
    the bucket for streams or columns. ``format`` must be one of ``parquet``,
    ``jsonl``, or ``csv`` (declared, never sniffed from bytes). ``prefix``
    composes under the configured base prefix; ``suffix`` defaults to the
    format's conventional extension so marker blobs never reach the parser.
    """

    spec: StreamSpec
    format: str
    prefix: str = ""
    suffix: str | None = None

    def __post_init__(self) -> None:
        if self.format not in _FORMATS:
            raise ValueError(
                f"stream {self.spec.name!r}: invalid format {self.format!r}; "
                f"expected one of {sorted(_FORMATS)}"
            )
        if self.suffix is None:
            object.__setattr__(self, "suffix", _FORMAT_SUFFIXES[self.format])


class GoogleCloudStorageConnector:
    """Extract window-bounded streams from datasets in a GCS bucket.

    Each stream is one blob-format binding; the caller declares the
    ``StreamSpec`` explicitly (schemas are never introspected from the
    bucket). Bucket, prefix, project, and credentials come from constructor
    keyword arguments falling back to the ``BALT_GCS_*`` environment
    variables, and the storage client is built through the module-level
    ``_client`` factory, which tests replace with a fake at a single seam.
    """

    name = "google_cloud_storage"

    def __init__(
        self,
        *,
        streams: tuple[GoogleCloudStorageStream, ...],
        bucket: str | None = None,
        prefix: str = "",
        project: str | None = None,
        credentials_path: str | None = None,
    ) -> None:
        # Explicit constructor values win over the environment; an empty or
        # None value means "not provided" (BALT_GCS_PREFIX's default is "").
        self._overrides: dict[str, str] = {
            key: value
            for key, value in (
                ("bucket", bucket),
                ("prefix", prefix),
                ("project", project),
                ("credentials", credentials_path),
            )
            if value
        }
        self._streams = streams
        self._by_name: dict[str, GoogleCloudStorageStream] = {}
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
        client = _client(settings)
        return _extract(client, definition, window, settings)

    def _resolve(self, stream: str) -> GoogleCloudStorageStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _config(self) -> GoogleCloudStorageSettings:
        try:
            settings = GoogleCloudStorageSettings(**self._overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        if settings.credentials is not None:
            key_file = Path(settings.credentials).expanduser()
            if not (key_file.is_file() and os.access(key_file, os.R_OK)):
                raise ValueError(
                    f"{_CREDENTIALS_ENV}: credentials file {settings.credentials!r} "
                    "does not exist or is not readable"
                )
        return settings


def _settings_error(exc: ValidationError) -> ValueError:
    """Rename pydantic's field-level errors after the ``BALT_GCS_*`` variables."""
    problems = [
        f"{_ENV_VARS.get(str(error['loc'][0]), str(error['loc'][0]).upper())}: {error['msg']}"
        for error in exc.errors()
        if error["loc"]
    ]
    return ValueError(
        "no GoogleCloudStorage configuration (set the environment variable or "
        f"pass the constructor argument): {'; '.join(problems)}"
    )


def _client(settings: GoogleCloudStorageSettings) -> Any:
    """Import the SDK and build one storage client for this extract.

    This module-level factory is the seam tests patch. Import errors are
    eager (raised when ``extract()`` is called) and name the missing extra;
    ADC or key-file failures chain the SDK error as a ``ConnectionError``.
    """
    try:
        storage = importlib.import_module("google.cloud.storage")
        service_account = importlib.import_module("google.oauth2.service_account")
    except ImportError as exc:
        raise ImportError(
            "the google cloud storage connector requires google-cloud-storage; install it with "
            'pip install "balt-etl[google-cloud-storage]"'
        ) from exc
    try:
        if settings.credentials is None:
            return storage.Client(project=settings.project)  # Application Default Credentials
        credentials = service_account.Credentials.from_service_account_file(
            str(Path(settings.credentials).expanduser())
        )
        return storage.Client(project=settings.project, credentials=credentials)
    except Exception as exc:
        raise ConnectionError(f"google cloud storage credentials failed: {exc}") from exc


def _extract(
    client: Any,
    definition: GoogleCloudStorageStream,
    window: ExtractWindow,
    settings: GoogleCloudStorageSettings,
) -> Iterator[pa.RecordBatch]:
    """Select, download, parse, and validate the window, then emit batches.

    Phase 1 runs entirely before the first yield — listing, download,
    malformed content, and missing declared columns therefore all raise with
    zero batches emitted — and phase 2 slices the concatenated table in
    lexicographic blob-name order.
    """
    spec = definition.spec
    prefix = settings.prefix + definition.prefix
    try:
        listed = list(client.bucket(settings.bucket).list_blobs(prefix=prefix))
    except Exception as exc:
        raise ConnectionError(f"google cloud storage listing failed: {exc}") from exc
    tables = [
        _project(spec, blob.name, _load(definition, blob.name, _download(blob)))
        for blob in _select(prefix, definition, window, listed)
    ]
    table = pa.concat_tables(tables) if tables else spec.schema.empty_table()
    yield from table.to_batches(max_chunksize=_BATCH_ROWS)


def _select(
    prefix: str,
    definition: GoogleCloudStorageStream,
    window: ExtractWindow,
    blobs: list[Any],
) -> list[Any]:
    """Keep blobs under ``prefix`` whose suffix and ``updated`` match the window.

    Blobs arrive from the service in lexicographic name order; survivors are
    deduplicated by name (pagination overlap) and re-sorted by name so an
    unchanged bucket yields byte-identical output. Only ``ExtractWindow``
    bounds are used — never the wall clock — and a blob without a
    determinable ``updated`` timestamp cannot be windowed, so it is excluded
    (NULL-time semantics). The prefix filter runs client-side as well as
    through ``list_blobs`` so the spec's scoping guarantee holds regardless
    of the listing backend.
    """
    start = window.start.astimezone(UTC)
    end = window.end.astimezone(UTC)
    suffix = cast(str, definition.suffix)  # non-None after __post_init__
    seen: set[str] = set()
    selected: list[Any] = []
    for blob in blobs:
        name = blob.name
        if name in seen:
            continue  # pagination overlap: emit each blob exactly once
        seen.add(name)
        if not name.startswith(prefix) or not name.endswith(suffix):
            continue
        when = _blob_time(blob)
        if when is None or not (start <= when < end):
            continue
        selected.append(blob)
    selected.sort(key=attrgetter("name"))
    return selected


def _blob_time(blob: Any) -> datetime | None:
    """The blob's ``updated`` instant in tz-aware UTC; ``None`` excludes it.

    GCS serves RFC 3339 timestamps (tz-aware UTC); a blob without one cannot
    be placed in any window, so — like a NULL time column — it is skipped.
    Naive values are read as UTC (the house rule for source timestamps).
    """
    when = getattr(blob, "updated", None)
    if not isinstance(when, datetime):
        return None
    if when.tzinfo is None:
        return when.replace(tzinfo=UTC)
    return when.astimezone(UTC)


def _download(blob: Any) -> bytes:
    """Read one selected blob over the read-only ``open``/``read`` surface."""
    try:
        with blob.open("rb") as handle:
            return handle.read()
    except Exception as exc:
        raise ConnectionError(
            f"google cloud storage download failed: {blob.name!r}: {exc}"
        ) from exc


def _load(definition: GoogleCloudStorageStream, name: str, data: bytes) -> pa.Table:
    """Parse one blob per its declared format; malformed content names the blob."""
    try:
        if definition.format == "parquet":
            return pq.ParquetFile(io.BytesIO(data)).read()
        if definition.format == "csv":
            return pa_csv.read_csv(io.BytesIO(data))  # headered, comma, UTF-8
        return pa_json.read_json(io.BytesIO(data))  # newline-delimited JSON
    except Exception as exc:
        raise ValueError(f"google cloud storage blob {name!r}: {exc}") from exc


def _project(spec: StreamSpec, name: str, source: pa.Table) -> pa.Table:
    """Keep only declared columns and cast them to ``spec``.

    A declared column absent from the blob's schema/header raises naming the
    stream, the column, and the blob; source columns that are not declared
    are dropped; a value that cannot cast to the declared type raises naming
    the column. Naive source timestamps cast as UTC.
    """
    for column in spec.schema.names:
        if column not in source.column_names:
            raise ValueError(
                f"stream {spec.name!r}: blob {name!r} is missing declared column {column!r}"
            )
    columns: list[pa.ChunkedArray] = []
    for field in spec.schema:
        column = source.column(field.name)
        try:
            columns.append(column.cast(field.type))
        except Exception as exc:
            raise ValueError(
                f"stream {spec.name!r}: blob {name!r}: column {field.name!r} cannot be "
                f"cast to declared type {field.type}"
            ) from exc
    return pa.Table.from_arrays(columns, schema=spec.schema)
