"""AWS Glue source connector: window-bounded Data Catalog metadata streams.

Requires the optional ``aws-glue`` extra (``pip install "balt-etl[aws-glue]"``);
``boto3`` is imported lazily inside ``_sdk()`` so the rest of balt never loads
it — permitted locus and rules in ``docs/adr/0003-cloud-sdks-in-connectors.md``.

Extraction is strictly read-only and metadata-only: the client code references
exactly ``get_databases``, ``get_tables``, and ``get_partitions``, follows every
``NextToken`` page, and never touches the S3 table data behind the catalog.
Every ``ExtractWindow`` maps to a client-side half-open ``[start, end)`` filter
on the stream's own catalog timestamp — bounds come from the window only, never
from the wall clock. Projection is spec-driven: undeclared response fields are
dropped, and a declared field absent from every row of a non-empty extraction
raises before any batch is emitted (record-level sparsity emits NULL instead).
Rows are sorted per stream so re-extracting an unchanged window is
deterministic, then batched at ``_BATCH_ROWS``.
"""

import importlib
import json
import logging
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.aws_glue.schemas import (
    COLUMNS_SPEC,
    DATABASES_SPEC,
    PARTITIONS_SPEC,
    TABLES_SPEC,
)
from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["AWSGlueConnector", "AWSGlueSettings", "ClientFactory"]

_BATCH_ROWS = 10_000
_REGION_ENV = "BALT_AWS_GLUE_REGION"
_CATALOG_ID_ENV = "BALT_AWS_GLUE_CATALOG_ID"
_DATABASES_ENV = "BALT_AWS_GLUE_DATABASES"
_EXTRA = "balt-etl[aws-glue]"

#: Response value kinds that need conversion onto the declared schema.
_TS = "timestamp"
_JSON = "json"

_MISSING = object()

#: One projected column: ``(declared column, source key path, value kind)``.
_Field = tuple[str, tuple[str, ...], str | None]


class AWSGlueSettings(BaseSettings):
    """Environment configuration for the AWS Glue connector.

    Loadable via ``AWSGlueSettings()`` directly from the environment; every
    field description names its ``BALT_AWS_GLUE_*`` variable so the class
    surfaces the exact setting in IDEs. Explicit ``AWSGlueConnector``
    constructor arguments take precedence over these environment values.
    Credentials are never a setting: they resolve through the AWS SDK's
    standard credential chain.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_AWS_GLUE_")

    catalog_id: str | None = Field(
        default=None,
        description=(
            "Data Catalog id whose metadata is extracted; when omitted, the "
            "account's own catalog (environment variable: BALT_AWS_GLUE_CATALOG_ID)."
        ),
    )
    region: str | None = Field(
        default=None,
        description=(
            "AWS region hosting the Glue endpoint; when omitted, the AWS SDK's "
            "standard region chain resolves it (environment variable: "
            "BALT_AWS_GLUE_REGION)."
        ),
    )
    databases: str | None = Field(
        default=None,
        description=(
            "Comma-separated database names limiting the tables, columns, and "
            "partitions streams; when omitted, every catalog database is in "
            f"scope (environment variable: {_DATABASES_ENV})."
        ),
    )


#: Builds the boto3 Glue client from the resolved region; tests monkeypatch
#: this module-level factory so no AWS account is ever contacted.
ClientFactory = Callable[[str], Any]

_BY_NAME: dict[str, StreamSpec] = {
    spec.name: spec for spec in (DATABASES_SPEC, TABLES_SPEC, COLUMNS_SPEC, PARTITIONS_SPEC)
}

#: Deterministic total order per stream (design.md Decision 7): the window
#: column first, then stable identity tie-breakers.
_ORDER: dict[str, tuple[str, ...]] = {
    "databases": ("create_time", "name"),
    "tables": ("update_time", "database_name", "name"),
    "columns": ("update_time", "database_name", "table_name", "ordinal"),
    "partitions": ("creation_time", "database_name", "table_name", "partition_values"),
}

#: Columns computed by the connector rather than read from the API; they are
#: always present on a built row, so the drift check skips them.
_COMPUTED_COLUMNS: dict[str, tuple[str, ...]] = {"columns": ("ordinal", "is_partition_key")}

_DATABASE_FIELDS: tuple[_Field, ...] = (
    ("name", ("Name",), None),
    ("description", ("Description",), None),
    ("location_uri", ("LocationUri",), None),
    ("parameters", ("Parameters",), _JSON),
    ("catalog_id", ("CatalogId",), None),
    ("create_time", ("CreateTime",), _TS),
)

#: ``database_name`` is supplied from the scope walk, not the Table object.
_TABLE_FIELDS: tuple[_Field, ...] = (
    ("name", ("Name",), None),
    ("description", ("Description",), None),
    ("owner", ("Owner",), None),
    ("parameters", ("Parameters",), _JSON),
    ("table_type", ("TableType",), None),
    ("location", ("StorageDescriptor", "Location"), None),
    ("create_time", ("CreateTime",), _TS),
    ("update_time", ("UpdateTime",), _TS),
    ("last_access_time", ("LastAccessTime",), _TS),
    ("last_analyzed_time", ("LastAnalyzedTime",), _TS),
)

_COLUMN_BASE_FIELDS: tuple[_Field, ...] = (
    ("table_name", ("Name",), None),
    ("update_time", ("UpdateTime",), _TS),
)

_COLUMN_FIELDS: tuple[_Field, ...] = (
    ("column_name", ("Name",), None),
    ("data_type", ("Type",), None),
    ("comment", ("Comment",), None),
)

_PARTITION_FIELDS: tuple[_Field, ...] = (
    ("partition_values", ("Values",), _JSON),
    ("location", ("StorageDescriptor", "Location"), None),
    ("parameters", ("Parameters",), _JSON),
    ("creation_time", ("CreationTime",), _TS),
    ("last_access_time", ("LastAccessTime",), _TS),
    ("last_analyzed_time", ("LastAnalyzedTime",), _TS),
)


class AWSGlueConnector:
    """Extract window-bounded Glue Data Catalog metadata as Arrow batches.

    Four fixed streams are declared up front from ``schemas.py``:
    ``databases`` (windowed on ``create_time``), ``tables`` and ``columns``
    (both on the owning table's ``update_time``), and ``partitions`` (on
    ``creation_time``). Configuration comes from ``catalog_id``/``region``/
    ``databases`` falling back to the ``BALT_AWS_GLUE_*`` environment
    variables, with the region then deferring to the AWS SDK's standard
    chain; credentials always come from the SDK's standard credential chain.
    """

    name = "aws_glue"

    def __init__(
        self,
        *,
        catalog_id: str | None = None,
        region: str | None = None,
        databases: tuple[str, ...] | None = None,
    ) -> None:
        self._catalog_id = catalog_id
        self._region = region
        self._databases = databases

    def streams(self) -> tuple[StreamSpec, ...]:
        return (DATABASES_SPEC, TABLES_SPEC, COLUMNS_SPEC, PARTITIONS_SPEC)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        """Collect, validate, filter, sort, then batch — a plain function, not a
        generator: config, API, and drift failures raise before any batch exists."""
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        settings = self._config()
        client = _client(_resolve_region(settings))
        rows = _collect(spec.name, client, settings)
        _validate(spec, rows)
        # Half-open [start, end) on the stream's window column; bounds come
        # from `window` only — wall-clock time never enters.
        window_column = spec.partition_by[0]
        emitted: list[dict[str, Any]] = []
        for row in rows:
            timestamp = row.get(window_column)
            if timestamp is None or not window.start <= timestamp < window.end:
                continue
            emitted.append({column: row.get(column) for column in spec.schema.names})
        emitted.sort(key=lambda row: _order_key(spec.name, row))
        return _batches(emitted, spec)

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return _BY_NAME[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(_BY_NAME)}"
            ) from None

    def _config(self) -> AWSGlueSettings:
        # Explicit constructor arguments win over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        overrides: dict[str, str] = {}
        if self._catalog_id is not None:
            overrides["catalog_id"] = self._catalog_id
        if self._region is not None:
            overrides["region"] = self._region
        if self._databases is not None:
            overrides["databases"] = ",".join(self._databases)
        return AWSGlueSettings(**overrides)


def _sdk() -> Any:
    """Import boto3 lazily; a missing extra names the install target."""
    try:
        return importlib.import_module("boto3")
    except ImportError as exc:
        raise ImportError(
            f'the aws-glue connector requires boto3; install it with pip install "{_EXTRA}"'
        ) from exc


def _sdk_chain_region() -> str | None:
    """Resolve a region through the AWS SDK's standard chain (env, shared config, ...)."""
    session = _sdk().session.Session()
    region: str | None = session.region_name
    return region


def _client(region: str) -> Any:
    """Create the real boto3 Glue client — the module seam tests monkeypatch."""
    return _sdk().client("glue", region_name=region)


def _resolve_region(settings: AWSGlueSettings) -> str:
    """Constructor → environment → SDK chain; unresolvable anywhere names the env var."""
    if settings.region:
        return settings.region
    region = _sdk_chain_region()
    if not region:
        raise ValueError(
            f"no aws-glue region: pass region=... to the constructor or set {_REGION_ENV} "
            "(the AWS SDK's standard region chain found none either)"
        )
    return region


def _scope(settings: AWSGlueSettings) -> tuple[str, ...] | None:
    """Parse the comma-separated database scope; empty means every database."""
    if not settings.databases:
        return None
    names = tuple(part.strip() for part in settings.databases.split(",") if part.strip())
    return names or None


def _collect(
    stream: str, client: Any, settings: AWSGlueSettings
) -> list[dict[str, Any]]:
    """Run the stream's read-only flow and collect every projected row (unfiltered)."""
    base: dict[str, Any] = {"CatalogId": settings.catalog_id} if settings.catalog_id else {}
    scope = _scope(settings)
    if stream == DATABASES_SPEC.name:
        databases = _in_scope(_list_databases(client, base), scope)
        return [_project(stream, _DATABASE_FIELDS, database) for database in databases]
    tables = _list_tables(client, base, scope)
    if stream == PARTITIONS_SPEC.name:
        return _partitions(client, base, tables)
    if stream == COLUMNS_SPEC.name:
        return _flatten_columns(tables)
    return [
        {"database_name": database_name, **_project(stream, _TABLE_FIELDS, table)}
        for database_name, table in tables
    ]


def _paginate(client: Any, operation: str, result_key: str, **params: Any) -> Iterator[Any]:
    """Yield every object under ``result_key``, following ``NextToken`` to exhaustion."""
    token: str | None = None
    while True:
        kwargs = dict(params)
        if token is not None:
            kwargs["NextToken"] = token
        response = _call(client, operation, **kwargs)
        if not isinstance(response, dict) or not isinstance(response.get(result_key), list):
            raise ValueError(
                f"aws-glue {operation} returned a malformed payload: "
                f"expected a {result_key!r} list"
            )
        page = response[result_key]
        for item in page:
            if not isinstance(item, dict):
                raise ValueError(
                    f"aws-glue {operation} returned a malformed payload: {result_key} "
                    f"entries must be objects, got {type(item).__name__}"
                )
        yield from page
        token = response.get("NextToken")
        if not token:
            return


def _call(client: Any, operation: str, **kwargs: Any) -> Any:
    """Issue one read API call; SDK failures become chained ConnectionErrors."""
    try:
        return getattr(client, operation)(**kwargs)
    except Exception as exc:
        raise ConnectionError(f"aws-glue {operation} failed: {exc}") from exc


def _list_databases(client: Any, base: dict[str, Any]) -> list[Any]:
    return list(_paginate(client, "get_databases", "DatabaseList", **base))


def _in_scope(databases: list[Any], scope: tuple[str, ...] | None) -> list[Any]:
    """Filter listed databases to the scope, naming any scoped database that
    does not exist in the catalog."""
    if scope is None:
        return databases
    known = {database.get("Name") for database in databases}
    missing = [name for name in scope if name not in known]
    if missing:
        raise ValueError(
            "aws-glue: scoped database not found in the catalog: "
            + ", ".join(repr(name) for name in missing)
        )
    wanted = set(scope)
    return [database for database in databases if database.get("Name") in wanted]


def _list_tables(
    client: Any, base: dict[str, Any], scope: tuple[str, ...] | None
) -> list[tuple[str, Any]]:
    """``(database_name, table)`` for every table in every in-scope database."""
    tables: list[tuple[str, Any]] = []
    for database in _in_scope(_list_databases(client, base), scope):
        database_name = database.get("Name")
        tables.extend(
            (database_name, table)
            for table in _paginate(
                client, "get_tables", "TableList", DatabaseName=database_name, **base
            )
        )
    return tables


def _partitions(
    client: Any, base: dict[str, Any], tables: list[tuple[str, Any]]
) -> list[dict[str, Any]]:
    """``GetPartitions`` per table — the only way to enumerate partitions."""
    rows: list[dict[str, Any]] = []
    for database_name, table in tables:
        table_name = table.get("Name")
        partitions = _paginate(
            client,
            "get_partitions",
            "Partitions",
            DatabaseName=database_name,
            TableName=table_name,
            **base,
        )
        for partition in partitions:
            rows.append(
                {
                    "database_name": database_name,
                    "table_name": table_name,
                    **_project(PARTITIONS_SPEC.name, _PARTITION_FIELDS, partition),
                }
            )
    return rows


def _flatten_columns(tables: list[tuple[str, Any]]) -> list[dict[str, Any]]:
    """Flatten each table's schema: storage-descriptor columns by ordinal, then
    partition keys with their positions continuing after the data columns."""
    rows: list[dict[str, Any]] = []
    for database_name, table in tables:
        base = {
            "database_name": database_name,
            **_project(COLUMNS_SPEC.name, _COLUMN_BASE_FIELDS, table),
        }
        for ordinal, (column, is_partition_key) in enumerate(_table_columns(table)):
            rows.append(
                {
                    **base,
                    **_project(COLUMNS_SPEC.name, _COLUMN_FIELDS, column),
                    "ordinal": ordinal,
                    "is_partition_key": is_partition_key,
                }
            )
    return rows


def _table_columns(table: Any) -> list[tuple[Any, bool]]:
    """The table's column objects with their partition-key flag; a table
    without a storage descriptor or partition keys simply has no columns."""
    columns: list[tuple[Any, bool]] = []
    descriptor = table.get("StorageDescriptor")
    if isinstance(descriptor, dict):
        columns.extend(
            (column, False) for column in _object_list(descriptor.get("Columns"), "Columns")
        )
    columns.extend((key, True) for key in _object_list(table.get("PartitionKeys"), "PartitionKeys"))
    return columns


def _object_list(value: Any, label: str) -> list[Any]:
    """An optional nested list of objects: ``None`` means absent, anything
    else that is not a list of objects is a malformed payload."""
    if value is None:
        return []
    if not isinstance(value, list) or not all(isinstance(item, dict) for item in value):
        raise ValueError(
            f"stream 'columns': malformed {label}: expected a list of objects, "
            f"got {type(value).__name__}"
        )
    return value


def _project(stream: str, fields: tuple[_Field, ...], source: Any) -> dict[str, Any]:
    """Project one source object onto declared columns; keys the API omits stay
    absent (record-level sparsity), undeclared keys are never read."""
    row: dict[str, Any] = {}
    for column, path, kind in fields:
        node = source
        for key in path:
            if not isinstance(node, dict) or key not in node:
                node = _MISSING
                break
            node = node[key]
        if node is _MISSING:
            continue
        if node is None:
            row[column] = None
        elif kind == _TS:
            row[column] = _parse_timestamp(node, stream, column)
        elif kind == _JSON:
            row[column] = _as_json(node, stream, column)
        else:
            row[column] = node
    return row


def _validate(spec: StreamSpec, rows: list[dict[str, Any]]) -> None:
    """Response-wide drift check, before any window filtering: a declared field
    absent from every row of a non-empty extraction raises naming the stream
    and the field; a field absent from only some rows emits NULL."""
    if not rows:
        return
    computed = _COMPUTED_COLUMNS.get(spec.name, ())
    for column in spec.schema.names:
        if column in computed:
            continue
        if all(column not in row for row in rows):
            raise ValueError(
                f"stream {spec.name!r}: declared field {column!r} is missing from every "
                "row of the aws-glue response (dropped or renamed?)"
            )


def _order_key(stream: str, row: dict[str, Any]) -> tuple[Any, ...]:
    """Sort key per design.md Decision 7, null-safe so partial rows never
    compare None against a string or timestamp."""
    return tuple(
        (1, row[column]) if row.get(column) is not None else (0,)
        for column in _ORDER[stream]
    )


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> Iterator[pa.RecordBatch]:
    for offset in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=spec.schema)


def _parse_timestamp(value: Any, stream: str, column: str) -> datetime:
    """Normalize a catalog timestamp to tz-aware UTC (naive values are UTC)."""
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.strip())
        except ValueError as exc:
            raise ValueError(
                f"stream {stream!r}: field {column!r} has an unparseable timestamp {value!r}"
            ) from exc
    else:
        raise ValueError(
            f"stream {stream!r}: field {column!r} expected a timestamp, "
            f"got {type(value).__name__}"
        )
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _as_json(value: Any, stream: str, column: str) -> str:
    """Compact, key-sorted JSON for map/list catalog fields (deterministic on rerun)."""
    if not isinstance(value, (dict, list)):
        raise ValueError(
            f"stream {stream!r}: field {column!r} expected a map or list, "
            f"got {type(value).__name__}"
        )
    return json.dumps(value, sort_keys=True, separators=(",", ":"))
