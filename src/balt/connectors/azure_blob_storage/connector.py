"""Azure Blob source connector: fixed-schema, window-bounded blob streams.

Azure Blob containers hold arbitrary datasets — Parquet, JSONL, or CSV dumps
written as immutable units — so nothing fixed can be introspected: the caller
declares each stream as an ``AzureBlobStream`` binding (a ``StreamSpec`` plus
a blob ``prefix`` and a file ``format``). Each extract lists the container
under the prefix, keeps the blobs whose service-reported ``last_modified``
falls in the half-open UTC window ``[start, end)``, downloads each selected
blob once into a temporary directory in lexicographic name order, validates
every declared column across all selected blobs before the first byte is
emitted, and parses the staged files with pyarrow's batch-wise readers,
projecting onto the declared schema and emitting deterministic 10,000-row
batches in blob and in-file source order.

Because the whole window is staged and validated before emission, schema
drift raises with zero batches: a declared column missing from any selected
blob raises naming the stream, the column, and the blob, while undeclared
source fields are never read. The optional ``azure-storage-blob`` SDK is
imported lazily inside ``_container_client()`` via the ``azure-blob-storage``
extra (``pip install "balt-etl[azure-blob-storage]"``); the rest of balt
never needs it.

Projection and window rules follow SPEC.md section 2 and the
``stream-schema-projection`` capability.
"""

import logging
import os
import tempfile
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlsplit

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.json as pajson
import pyarrow.parquet as pq
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["AzureBlobConnector", "AzureBlobStream", "AzureBlobSettings"]

_ENV_PREFIX = "BALT_AZURE_BLOB_"
_ACCOUNT_URL_ENV = _ENV_PREFIX + "ACCOUNT_URL"
_CONTAINER_ENV = _ENV_PREFIX + "CONTAINER"
_ACCOUNT_KEY_ENV = _ENV_PREFIX + "ACCOUNT_KEY"
_FORMATS = ("parquet", "jsonl", "csv")
_RESERVED = "blob_last_modified"
_BATCH_ROWS = 10_000


class AzureBlobSettings(BaseSettings):
    """Environment configuration for the Azure Blob connector, loadable via ``AzureBlobSettings()``.

    Every field description names its ``BALT_AZURE_BLOB_*`` environment variable so
    the class surfaces the exact variable in IDEs; explicit ``AzureBlobConnector``
    constructor arguments take precedence over these environment values. The
    account URL may embed a SAS query string, in which case ``account_key``
    stays unset and the client authenticates with the URL alone.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    account_url: str = Field(
        description=(
            "Storage account URL, e.g. https://myaccount.blob.core.windows.net "
            "(environment variable: BALT_AZURE_BLOB_ACCOUNT_URL)."
        )
    )
    container: str = Field(
        description=(
            "Blob container holding the datasets (environment variable: BALT_AZURE_BLOB_CONTAINER)."
        )
    )
    account_key: str | None = Field(
        default=None,
        description=(
            "Optional account key; omit it when the account URL embeds a SAS token "
            "(environment variable: BALT_AZURE_BLOB_ACCOUNT_KEY)."
        )
    )


_ENV_VARS = {
    "account_url": _ACCOUNT_URL_ENV,
    "container": _CONTAINER_ENV,
    "account_key": _ACCOUNT_KEY_ENV,
}


@dataclass(frozen=True, slots=True)
class AzureBlobStream:
    """Binds a declared stream schema to one blob prefix and file format."""

    spec: StreamSpec
    prefix: str
    format: str

    def __post_init__(self) -> None:
        if self.format not in _FORMATS:
            raise ValueError(
                f"stream {self.spec.name!r}: invalid format {self.format!r}; "
                f"expected one of {list(_FORMATS)}"
            )
        if _RESERVED in self.spec.schema.names:
            field = self.spec.schema.field(_RESERVED)
            if not isinstance(field.type, pa.TimestampType) or field.type.tz != "UTC":
                raise ValueError(
                    f"stream {self.spec.name!r}: reserved column {_RESERVED!r} must be a "
                    f"tz-aware UTC timestamp, got {field.type}"
                )


class AzureBlobConnector:
    """Extract window-bounded streams from an Azure Blob container.

    Each stream is one blob prefix plus one file format; the caller declares
    the ``StreamSpec`` explicitly (fixed schemas are never introspected from
    the container). The account URL and container come from the constructor,
    falling back to the ``BALT_AZURE_BLOB_*`` environment variables.
    """

    name = "azure_blob_storage"

    def __init__(
        self,
        *,
        streams: tuple[AzureBlobStream, ...],
        account_url: str | None = None,
        container: str | None = None,
        account_key: str | None = None,
    ) -> None:
        self._account_url = account_url
        self._container = container
        self._account_key = account_key
        self._streams = streams
        self._by_name: dict[str, AzureBlobStream] = {}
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
        account_url, container, account_key = self._config()
        client, errors = _container_client(account_url, container, account_key)
        return _extract(client, errors, definition, window, container)

    def _resolve(self, stream: str) -> AzureBlobStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _config(self) -> tuple[str, str, str | None]:
        # Explicit constructor arguments win over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        overrides: dict[str, str] = {
            name: value
            for name, value in (
                ("account_url", self._account_url),
                ("container", self._container),
                ("account_key", self._account_key),
            )
            if value is not None
        }
        try:
            settings = AzureBlobSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.account_url, settings.container, settings.account_key


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_AZURE_BLOB_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field] for field in missing if field in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid Azure Blob configuration: {exc}")
    if len(variables) == 1:
        missing_field = next(name for name in missing if name in _ENV_VARS)
        override = f"pass {missing_field}=... to the constructor or "
    else:
        override = "pass account_url=/container= to the constructor or "
    return ValueError(f"no Azure Blob configuration: {override}set {', '.join(variables)}")


def _account_name(account_url: str) -> str:
    """Derive the storage account name from the account URL's first DNS label."""
    host = urlsplit(account_url).hostname
    label = host.split(".", 1)[0] if host else ""
    if not label:
        raise ValueError(
            f"cannot derive the storage account name from account URL {account_url!r}; "
            f"pass account_url=... to the constructor or set {_ACCOUNT_URL_ENV}"
        )
    return label


def _container_client(account_url: str, container: str, account_key: str | None) -> tuple[Any, Any]:
    """Import the Azure SDK and build this extract's container client.

    The SDK loads lazily on first extract so core stays pyarrow-only, and a
    missing extra names the install target (ADR 0003). Returns the client
    plus the ``azure.core.exceptions`` module whose classes the extract
    translates — the valkey ``_client`` precedent. A key builds an
    ``AzureNamedKeyCredential`` named after the account URL's first DNS
    label; without a key the credential stays ``None`` so an embedded SAS
    query string (or a public container) authenticates.
    """
    try:
        from azure.core import exceptions as azure_exceptions
        from azure.core.credentials import AzureNamedKeyCredential
        from azure.storage.blob import ContainerClient
    except ImportError as exc:
        raise ImportError(
            "the azure blob connector requires the Azure Blob SDK; install it with "
            'pip install "balt-etl[azure-blob-storage]"'
        ) from exc
    credential = None
    if account_key is not None:
        credential = AzureNamedKeyCredential(_account_name(account_url), account_key)
    client = ContainerClient(
        account_url=account_url,
        container_name=container,
        credential=credential,
    )
    return client, azure_exceptions


def _extract(
    client: Any,
    errors: Any,
    definition: AzureBlobStream,
    window: ExtractWindow,
    container: str,
) -> Iterator[pa.RecordBatch]:
    """Stage the window's blobs, validate declared columns, then emit batches.

    The whole window lands on disk and is schema-validated before the first
    yield, so every error (unreachable account, missing container or blob,
    malformed payload, missing declared column) raises with zero batches
    emitted; the temporary directory is cleaned up on every path — success,
    failure, or abandonment of the returned iterator.
    """
    spec = definition.spec
    with tempfile.TemporaryDirectory(prefix="balt-azure-blob-") as tmpdir:
        staged: list[tuple[str, str, datetime]] = []
        selected = _select(client, errors, definition, window, container)
        for index, (name, modified) in enumerate(selected):
            path = _stage_path(tmpdir, index, definition.format)
            _download(client, errors, name, path, container)
            staged.append((name, path, modified))
        _validate(spec, definition.format, staged)
        yield from _batches(spec, definition.format, staged)


def _stage_path(tmpdir: str, index: int, fmt: str) -> str:
    """A flat, collision-free staging path carrying the format's extension."""
    return os.path.join(tmpdir, f"{index:05d}.{fmt}")


def _select(
    client: Any,
    errors: Any,
    definition: AzureBlobStream,
    window: ExtractWindow,
    container: str,
) -> list[tuple[str, datetime]]:
    """List the prefix, keep blobs in the half-open UTC window, sort by name.

    Bounds come only from ``window`` (never the wall clock); the service
    lists lexicographically, but the ordering is our contract, so the
    selection is sorted explicitly by blob name. Listing failures become
    chained ``ConnectionError``s; a missing container becomes a
    ``FileNotFoundError`` naming ``BALT_AZURE_BLOB_CONTAINER``.
    """
    try:
        listed = list(client.list_blobs(name_starts_with=definition.prefix))
    except errors.ResourceNotFoundError as exc:
        raise FileNotFoundError(
            f"azure blob container {container!r} not found "
            f"(set BALT_AZURE_BLOB_CONTAINER): {exc}"
        ) from exc
    except (errors.HttpResponseError, errors.ServiceRequestError) as exc:
        raise ConnectionError(
            f"azure blob listing failed for container {container!r}: {exc}"
        ) from exc
    selected: list[tuple[str, datetime]] = []
    for properties in listed:
        modified = properties.last_modified.astimezone(UTC)
        if window.start <= modified < window.end:
            selected.append((properties.name, modified))
    selected.sort(key=lambda item: item[0])
    return selected


def _download(client: Any, errors: Any, name: str, path: str, container: str) -> None:
    """Download one selected blob into ``path`` exactly once.

    Download failures become chained ``ConnectionError``s; a blob that
    disappears between listing and download becomes a ``FileNotFoundError``
    naming the blob.
    """
    try:
        downloader = client.download_blob(name)
        with open(path, "wb") as file:
            downloader.readinto(file)
    except errors.ResourceNotFoundError as exc:
        raise FileNotFoundError(
            f"azure blob {name!r} not found in container {container!r}: {exc}"
        ) from exc
    except (errors.HttpResponseError, errors.ServiceRequestError) as exc:
        raise ConnectionError(f"azure blob download of {name!r} failed: {exc}") from exc


def _validate(
    spec: StreamSpec,
    fmt: str,
    staged: list[tuple[str, str, datetime]],
) -> None:
    """Verify every declared source column is present in every staged blob.

    Runs over all selected blobs before any batch is emitted, so schema
    drift raises with zero batches. Files declare columns structurally
    (Parquet footer, CSV header, JSONL parse), so absence is detected at
    the schema level; a null cell inside a present column is data and is
    emitted. Unparseable bytes raise naming the stream and the blob.
    """
    required = [name for name in spec.schema.names if name != _RESERVED]
    for name, path, _modified in staged:
        try:
            names = _source_names(fmt, path)
        except (pa.ArrowException, OSError) as exc:
            raise ValueError(
                f"stream {spec.name!r}: blob {name!r} is not valid {fmt}: {exc}"
            ) from exc
        missing = [column for column in required if column not in names]
        if missing:
            raise ValueError(
                f"stream {spec.name!r}: blob {name!r} is missing declared column(s) "
                f"{missing!r} (dropped or renamed?)"
            )


def _source_names(fmt: str, path: str) -> list[str]:
    """Read one staged file's column names the way its reader declares them."""
    if fmt == "parquet":
        return pq.ParquetFile(path).schema_arrow.names
    if fmt == "csv":
        with pacsv.open_csv(path) as reader:
            return reader.schema.names
    return pajson.read_json(path).schema.names


def _batches(
    spec: StreamSpec,
    fmt: str,
    staged: list[tuple[str, str, datetime]],
) -> Iterator[pa.RecordBatch]:
    """Parse, project, cast, and emit fixed-size batches in blob/source order.

    Each staged blob is read with its format's native batch-wise reader
    (never a whole-file Python list), projected onto the declared columns in
    declared order, cast to the data schema (naive source timestamps are
    interpreted as UTC), and — when declared — given the reserved
    ``blob_last_modified`` value of its blob. Rows buffer across blobs so
    batches are exactly ``_BATCH_ROWS`` wide except for the final partial
    batch; parse and cast failures raise naming the stream and the blob.
    """
    names = [name for name in spec.schema.names if name != _RESERVED]
    target = pa.schema([spec.schema.field(name) for name in names])
    reserved = spec.schema.field(_RESERVED) if _RESERVED in spec.schema.names else None
    pending: list[pa.Table] = []
    rows = 0
    for blob, path, modified in staged:
        try:
            for source in _source_tables(fmt, path, names):
                table = _project(source, names, target)
                if reserved is not None:
                    table = table.append_column(
                        reserved,
                        pa.array([modified] * table.num_rows, type=reserved.type),
                    )
                    table = table.select(spec.schema.names)
                if not table.num_rows:
                    continue
                pending.append(table)
                rows += table.num_rows
                while rows >= _BATCH_ROWS:
                    merged = pa.concat_tables(pending)
                    yield merged.slice(0, _BATCH_ROWS).combine_chunks().to_batches()[0]
                    rows -= _BATCH_ROWS
                    remainder = merged.slice(_BATCH_ROWS)
                    pending = [remainder] if remainder.num_rows else []
        except (pa.ArrowException, OSError) as exc:
            raise ValueError(
                f"stream {spec.name!r}: blob {blob!r} could not be read as {fmt}: {exc}"
            ) from exc
    if pending:
        yield from pa.concat_tables(pending).combine_chunks().to_batches()


def _source_tables(fmt: str, path: str, names: list[str]) -> Iterator[pa.Table]:
    """Read one staged file with its format's batch-wise pyarrow reader.

    Parquet streams row groups with declared-column projection, CSV streams
    record batches, and JSONL parses once into an Arrow table; projection
    onto the declared columns happens in ``_project``.
    """
    if fmt == "parquet":
        parquet_file = pq.ParquetFile(path)
        for batch in parquet_file.iter_batches(batch_size=_BATCH_ROWS, columns=names):
            yield pa.Table.from_batches([batch])
        return
    if fmt == "csv":
        with pacsv.open_csv(path) as reader:
            for batch in reader:
                yield pa.Table.from_batches([batch])
        return
    yield pajson.read_json(path)


def _project(source: pa.Table, names: list[str], target: pa.Schema) -> pa.Table:
    """Select the declared columns in declared order and cast to the target.

    Direct casts cover inferred source types (string, int, date, timestamp);
    a naive string column declared as a UTC timestamp parses as naive time
    and is interpreted as UTC, the house rule for naive source timestamps.
    """
    table = source.select(names)
    try:
        return table.cast(target)
    except pa.ArrowException:
        columns: list[Any] = []
        for field in target:
            column = table.column(field.name)
            source_type = table.schema.field(field.name).type
            if (
                pa.types.is_string(source_type)
                and isinstance(field.type, pa.TimestampType)
                and field.type.tz is not None
            ):
                # Parse as a naive timestamp; the final cast below applies
                # the UTC timezone (naive timestamps are read as UTC).
                column = pc.cast(column, pa.timestamp(field.type.unit))
            columns.append(column)
        return pa.table(dict(zip(names, columns, strict=True))).cast(target)
