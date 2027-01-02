"""Sftp source connector: fixed-schema, window-bounded file drops.

SFTP servers hold arbitrary datasets, so nothing can be introspected: the
caller declares each stream as an ``SftpStream`` binding (a ``StreamSpec``
plus a remote ``directory``, a filename ``pattern``, and a ``format`` of
``parquet``, ``jsonl``, or ``csv``). Each extract lists the bound directory,
keeps regular files whose basename matches the pattern and whose ``st_mtime``
falls in the half-open window ``[start, end)``, sorts the survivors
lexicographically by full path, parses every file per its format, validates
and projects onto ``StreamSpec.schema``, and emits deterministic batches in
file order.

Because the whole window is materialized before emission, schema drift raises
before any batch: a declared column missing from any in-window file raises
naming the stream and the column with zero batches emitted, while source
columns that are not declared are never emitted. The connector is strictly
read-only over the SFTP surface: ``listdir_attr`` + ``open(path, "rb")`` +
``close`` only — no writes, renames, deletes, or exec channels.

The SSH/SFTP client (``paramiko``) is loaded lazily on first extract via the
``sftp`` extra (``pip install "balt-etl[sftp]"``); host keys are verified
against known-hosts data with a reject policy (never auto-added), and the
rest of balt never needs the library. Projection and window rules follow
SPEC.md section 2 and the ``stream-schema-projection`` capability.
"""

import fnmatch
import importlib
import io
import json
import logging
import os
import posixpath
import stat
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.csv as pa_csv
import pyarrow.parquet as pq
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["SftpConnector", "SftpSettings", "SftpStream"]

_ENV_PREFIX = "BALT_SFTP_"
_HOST_ENV = _ENV_PREFIX + "HOST"
_USERNAME_ENV = _ENV_PREFIX + "USERNAME"
_PRIVATE_KEY_ENV = _ENV_PREFIX + "PRIVATE_KEY"
_KNOWN_HOSTS_ENV = _ENV_PREFIX + "KNOWN_HOSTS"
_DEFAULT_PORT = 22
_BATCH_ROWS = 10_000
_FORMATS = ("csv", "jsonl", "parquet")


class SftpSettings(BaseSettings):
    """Environment-backed configuration for the SFTP connector.

    Loads directly from the ``BALT_SFTP_*`` environment variables; explicit
    ``SftpConnector`` constructor keyword arguments win over these
    environment values. Every description names its variable so a missing or
    invalid value can be traced back to the exact setting.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    host: str = Field(description=f"SSH server hostname (environment variable: {_HOST_ENV}).")
    port: int = Field(
        default=_DEFAULT_PORT,
        description=f"SSH port (environment variable: {_ENV_PREFIX}PORT; defaults to {_DEFAULT_PORT}).",
    )
    username: str = Field(
        description=f"SSH username (environment variable: {_USERNAME_ENV})."
    )
    password: str | None = Field(
        default=None,
        description=f"Password for password authentication (environment variable: {_ENV_PREFIX}PASSWORD).",
    )
    private_key: str | None = Field(
        default=None,
        description=(
            f"Local path to a private key file (environment variable: {_PRIVATE_KEY_ENV})."
        ),
    )
    private_key_passphrase: str | None = Field(
        default=None,
        description=(
            f"Passphrase for the private key (environment variable: {_ENV_PREFIX}PRIVATE_KEY_PASSPHRASE)."
        ),
    )
    known_hosts: str | None = Field(
        default=None,
        description=(
            f"Known-hosts file for host-key verification (environment variable: {_KNOWN_HOSTS_ENV}; "
            f"defaults to ~/.ssh/known_hosts when present)."
        ),
    )


_ENV_VARS = {
    "host": _HOST_ENV,
    "port": _ENV_PREFIX + "PORT",
    "username": _USERNAME_ENV,
    "password": _ENV_PREFIX + "PASSWORD",
    "private_key": _PRIVATE_KEY_ENV,
    "private_key_passphrase": _ENV_PREFIX + "PRIVATE_KEY_PASSPHRASE",
    "known_hosts": _KNOWN_HOSTS_ENV,
}


@dataclass(frozen=True, slots=True)
class SftpStream:
    """Binds a declared stream schema to a remote directory and file pattern.

    Streams are caller-declared bindings — the connector never introspects
    the server for streams or columns. ``format`` must be one of ``parquet``,
    ``jsonl``, or ``csv`` (headered, comma-delimited UTF-8 for CSV).
    """

    spec: StreamSpec
    directory: str
    pattern: str
    format: str

    def __post_init__(self) -> None:
        if self.format not in _FORMATS:
            raise ValueError(
                f"stream {self.spec.name!r}: invalid format {self.format!r}; "
                f"expected one of {sorted(_FORMATS)}"
            )


class SftpConnector:
    """Extract window-bounded streams from datasets on an SFTP server.

    Each stream is one directory binding; the caller declares the
    ``StreamSpec`` explicitly (fixed schemas are never introspected from the
    server). Configuration comes from constructor keyword arguments falling
    back to the ``BALT_SFTP_*`` environment variables, and the SSH session
    is opened through the module-level ``_open_session`` factory, which
    tests replace with a fake at a single seam.
    """

    name = "sftp"

    def __init__(
        self,
        *,
        streams: tuple[SftpStream, ...],
        host: str | None = None,
        port: int | None = None,
        username: str | None = None,
        password: str | None = None,
        private_key: str | None = None,
        private_key_passphrase: str | None = None,
        known_hosts: str | None = None,
    ) -> None:
        # Explicit constructor keywords win over the environment: None means
        # "not provided", and SftpSettings resolves the rest from BALT_SFTP_*.
        self._overrides: dict[str, Any] = {
            key: value
            for key, value in (
                ("host", host),
                ("port", port),
                ("username", username),
                ("password", password),
                ("private_key", private_key),
                ("private_key_passphrase", private_key_passphrase),
                ("known_hosts", known_hosts),
            )
            if value is not None
        }
        self._streams = streams
        self._by_name: dict[str, SftpStream] = {}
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
        return _extract(definition, window, settings)

    def _resolve(self, stream: str) -> SftpStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _config(self) -> SftpSettings:
        try:
            settings = SftpSettings(**self._overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        if settings.private_key is not None:
            key = Path(settings.private_key).expanduser()
            if not (key.is_file() and os.access(key, os.R_OK)):
                raise ValueError(
                    f"{_PRIVATE_KEY_ENV}: private key file {settings.private_key!r} "
                    f"does not exist or is not readable"
                )
        _known_hosts_path(settings)  # validate a configured path eagerly
        return settings


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_SFTP_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field] for field in missing if field in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid SFTP configuration: {exc}")
    override = f"pass {missing[0]}=... to the constructor or "
    return ValueError(f"no SFTP configuration: {override}set {', '.join(variables)}")


def _paramiko() -> Any:
    """Import paramiko lazily; a missing extra names ``balt-etl[sftp]``."""
    try:
        return importlib.import_module("paramiko")
    except ImportError as exc:
        raise ImportError(
            "the sftp connector requires paramiko; install it with "
            'pip install "balt-etl[sftp]"'
        ) from exc


def _known_hosts_path(settings: SftpSettings) -> Path | None:
    """Resolve the known-hosts file for host-key verification.

    A configured path must exist and be readable (naming the variable
    otherwise); the ``~/.ssh/known_hosts`` default only counts when present,
    so a machine without one still connects with system host keys.
    """
    if settings.known_hosts is not None:
        path = Path(settings.known_hosts).expanduser()
        if not (path.is_file() and os.access(path, os.R_OK)):
            raise ValueError(
                f"{_KNOWN_HOSTS_ENV}: known-hosts file {settings.known_hosts!r} "
                f"does not exist or is not readable"
            )
        return path
    default = Path("~/.ssh/known_hosts").expanduser()
    return default if default.is_file() else None


def _is_host_key_rejection(exc: Exception) -> bool:
    """Recognize paramiko's unknown/changed-host-key failures by shape or text."""
    if type(exc).__name__ in {"BadHostKeyException", "UnknownHostKeyError"}:
        return True
    return "known_hosts" in str(exc).lower()


def _open_session(settings: SftpSettings) -> tuple[Any, Any]:
    """Connect, verify the host key, and return ``(ssh_client, sftp_session)``.

    One ``SSHClient`` per extract: system host keys plus the resolved
    known-hosts file are loaded and a ``RejectPolicy`` installed — an unknown
    or changed server key refuses the connection and the error names
    ``BALT_SFTP_KNOWN_HOSTS``. Authentication uses the password, the private
    key file (optionally passphrase-protected), and/or the SSH agent. Any
    connect or host-key failure is translated to a chained ``ConnectionError``;
    the caller closes both handles in ``finally`` on every path.
    """
    paramiko = _paramiko()
    known_hosts = _known_hosts_path(settings)
    client = paramiko.SSHClient()
    try:
        client.load_system_host_keys()
        if known_hosts is not None:
            client.load_host_keys(str(known_hosts))
        client.set_missing_host_key_policy(paramiko.RejectPolicy())
        client.connect(
            hostname=settings.host,
            port=settings.port,
            username=settings.username,
            password=settings.password,
            key_filename=(
                str(Path(settings.private_key).expanduser())
                if settings.private_key is not None
                else None
            ),
            passphrase=settings.private_key_passphrase,
        )
        return client, client.open_sftp()
    except Exception as exc:
        client.close()
        message = f"sftp connection failed: {exc}"
        if _is_host_key_rejection(exc):
            message += (
                f"; add the server's key to the known-hosts file or set {_KNOWN_HOSTS_ENV}"
            )
        raise ConnectionError(message) from exc


def _extract(
    definition: SftpStream,
    window: ExtractWindow,
    settings: SftpSettings,
) -> Iterator[pa.RecordBatch]:
    """Select, download, parse, and validate the window, then emit batches.

    Phase 1 runs entirely before the first yield — listing, transfer,
    malformed content, and missing declared columns therefore all raise with
    zero batches emitted — and phase 2 slices the projected table in file
    order. The SFTP session and its SSH client are closed by ``finally`` on
    every path: success, failure, or abandonment of the returned iterator.
    """
    spec = definition.spec
    client, sftp = _open_session(settings)
    try:
        tables = [
            _project(spec, path, _load(definition, path, _download(sftp, path)))
            for path in _select_files(sftp, definition, window)
        ]
        table = pa.concat_tables(tables) if tables else spec.schema.empty_table()
        yield from table.to_batches(max_chunksize=_BATCH_ROWS)
    finally:
        sftp.close()
        client.close()


def _select_files(sftp: Any, definition: SftpStream, window: ExtractWindow) -> list[str]:
    """List the bound directory; keep matching regular files in ``[start, end)``.

    Entries arrive in arbitrary server order; survivors are sorted
    lexicographically by full path so an unchanged server yields identical
    output. Only ``ExtractWindow`` bounds are used — never the wall clock —
    and an entry that should be read but carries no modification time cannot
    be windowed, so it raises naming its path.
    """
    try:
        entries = sftp.listdir_attr(definition.directory)
    except Exception as exc:
        raise ConnectionError(f"sftp list failed: {definition.directory}: {exc}") from exc
    selected: list[str] = []
    for entry in entries:
        mode = getattr(entry, "st_mode", None)
        if mode is not None and stat.S_ISDIR(mode):
            continue
        filename = entry.filename
        if not fnmatch.fnmatchcase(filename, definition.pattern):
            continue
        path = posixpath.join(definition.directory, filename)
        mtime = getattr(entry, "st_mtime", None)
        if mtime is None:
            raise ValueError(f"sftp file {path}: listing entry has no modification time")
        when = datetime.fromtimestamp(mtime, tz=UTC)
        if window.start <= when < window.end:
            selected.append(path)
    return sorted(selected)


def _download(sftp: Any, path: str) -> bytes:
    """Read one remote file over the read-only session surface."""
    handle = None
    try:
        handle = sftp.open(path, "rb")
        return handle.read()
    except Exception as exc:
        raise ConnectionError(f"sftp read failed: {path}: {exc}") from exc
    finally:
        if handle is not None:
            handle.close()


def _load(definition: SftpStream, path: str, data: bytes) -> pa.Table:
    """Parse one file per its declared format; malformed content names the path."""
    if definition.format == "parquet":
        try:
            return pq.ParquetFile(io.BytesIO(data)).read()
        except Exception as exc:
            raise ValueError(f"sftp file {path}: {exc}") from exc
    if definition.format == "csv":
        try:
            return pa_csv.read_csv(io.BytesIO(data))  # headered, comma, UTF-8
        except Exception as exc:
            raise ValueError(f"sftp file {path}: {exc}") from exc
    return _load_jsonl(definition.spec, path, data)


def _load_jsonl(spec: StreamSpec, path: str, data: bytes) -> pa.Table:
    """Decode JSONL (one JSON object per line) onto ``spec``.

    Timestamp columns accept ISO-8601 strings (naive values read as UTC),
    which is JSON's only encoding for instants. Every record must carry
    every declared column before any table is built — ``from_pylist`` would
    silently NULL-fill otherwise — while explicit nulls in a present column
    stay valid nulls.
    """
    try:
        lines = data.decode("utf-8").splitlines()
    except UnicodeDecodeError as exc:
        raise ValueError(f"sftp file {path}: {exc}") from exc
    records: list[dict[str, Any]] = []
    for line in lines:
        try:
            record = json.loads(line)
        except ValueError as exc:
            raise ValueError(f"sftp file {path}: line is not valid JSON: {exc}") from exc
        if not isinstance(record, dict):
            raise ValueError(f"sftp file {path}: line is not a JSON object")
        records.append(record)
    for record in records:
        for column in spec.schema.names:
            if column not in record:
                raise ValueError(
                    f"stream {spec.name!r}: file {path} is missing declared column {column!r}"
                )
    converted = [_json_timestamps(spec, path, record) for record in records]
    try:
        return pa.Table.from_pylist(converted, schema=spec.schema)
    except Exception as exc:
        raise ValueError(f"sftp file {path}: {exc}") from exc


def _json_timestamps(spec: StreamSpec, path: str, record: dict[str, Any]) -> dict[str, Any]:
    """Parse ISO-8601 strings in declared timestamp columns of one record."""
    converted = dict(record)
    for field in spec.schema:
        if not isinstance(field.type, pa.TimestampType):
            continue
        value = converted.get(field.name)
        if not isinstance(value, str):
            continue  # explicit nulls stay nulls; non-strings fail in from_pylist
        try:
            converted[field.name] = _iso_utc(value)
        except ValueError as exc:
            raise ValueError(
                f"sftp file {path}: column {field.name!r} value {value!r} "
                f"is not a valid timestamp"
            ) from exc
    return converted


def _iso_utc(value: str) -> datetime:
    """Parse an ISO-8601 instant to tz-aware UTC (naive values read as UTC)."""
    text = value[:-1] + "+00:00" if value.endswith("Z") else value
    when = datetime.fromisoformat(text)
    if when.tzinfo is None:
        return when.replace(tzinfo=UTC)
    return when.astimezone(UTC)


def _project(spec: StreamSpec, path: str, source: pa.Table) -> pa.Table:
    """Keep only declared columns and cast them to ``spec``.

    A declared column absent from the file's schema/header raises naming the
    stream and the column; source columns that are not declared are dropped;
    a value that cannot cast to the declared type raises naming the column.
    """
    for column in spec.schema.names:
        if column not in source.column_names:
            raise ValueError(
                f"stream {spec.name!r}: file {path} is missing declared column {column!r}"
            )
    columns: list[pa.ChunkedArray] = []
    for field in spec.schema:
        column = source.column(field.name)
        try:
            columns.append(column.cast(field.type))
        except Exception as exc:
            raise ValueError(
                f"stream {spec.name!r}: file {path}: column {field.name!r} cannot be "
                f"cast to declared type {field.type}"
            ) from exc
    return pa.Table.from_arrays(columns, schema=spec.schema)
