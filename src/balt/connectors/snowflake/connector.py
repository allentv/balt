"""Snowflake source connector: fixed-schema, window-bounded streams over the SQL surface.

Requires the optional ``snowflake`` extra (``pip install "balt-etl[snowflake]"``);
the connector SDK is imported lazily so the rest of balt never loads it —
permitted locus and rules in ``docs/adr/0003-cloud-sdks-in-connectors.md``.

Projection and schema-drift rules follow SPEC.md section 2 and the
``stream-schema-projection`` capability: the query selects exactly the
columns declared by ``StreamSpec.schema`` (never ``SELECT *``), source
columns that are not declared are never read, and a declared column missing
from the source raises instead of being NULL-substituted.
"""

import logging
import re
import warnings
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any

import pyarrow as pa
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["SnowflakeConnector", "SnowflakeSettings", "SnowflakeStream"]

_BATCH_ROWS = 10_000
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


def _sdk() -> Any:
    """Import ``snowflake.connector``; a missing extra names the install target."""
    try:
        import snowflake.connector as snowflake_sdk
    except ImportError as exc:
        raise ImportError(
            "the snowflake connector requires snowflake-connector-python; install it with "
            'pip install "balt-etl[snowflake]"'
        ) from exc
    return snowflake_sdk


# The ``schema`` field is the documented BALT_SNOWFLAKE_SCHEMA setting; it shadows
# pydantic's deprecated BaseSettings.schema() helper, which balt never calls. Only
# that specific shadowing warning is silenced while the class is created, and the
# resulting override is ignored inline for pyrefly.
with warnings.catch_warnings():
    warnings.filterwarnings("ignore", message=r'Field name "schema"', category=UserWarning)

    class SnowflakeSettings(BaseSettings):
        """Environment configuration for the Snowflake connector, loaded from ``BALT_SNOWFLAKE_*``.

        ``SnowflakeSettings()`` reads the environment directly with no other
        arguments; each field's description names its exact variable so IDEs
        surface the setting where operators configure integrations.
        """

        model_config = SettingsConfigDict(env_prefix="BALT_SNOWFLAKE_")

        account: str | None = Field(
            default=None,
            description=(
                "Snowflake account identifier, for example 'xy12345.us-east-1' "
                "(environment variable: BALT_SNOWFLAKE_ACCOUNT)."
            ),
        )
        user: str | None = Field(
            default=None,
            description="Login name (environment variable: BALT_SNOWFLAKE_USER).",
        )
        password: str | None = Field(
            default=None,
            description="Password for the login (environment variable: BALT_SNOWFLAKE_PASSWORD).",
        )
        database: str | None = Field(
            default=None,
            description="Default database (environment variable: BALT_SNOWFLAKE_DATABASE).",
        )
        schema: str | None = Field(  # pyrefly: ignore[bad-override]
            default=None,
            description="Default schema (environment variable: BALT_SNOWFLAKE_SCHEMA).",
        )
        warehouse: str | None = Field(
            default=None,
            description="Warehouse for queries (environment variable: BALT_SNOWFLAKE_WAREHOUSE).",
        )
        role: str | None = Field(
            default=None,
            description="Role for the session (environment variable: BALT_SNOWFLAKE_ROLE).",
        )


@dataclass(frozen=True, slots=True)
class SnowflakeStream:
    """Binds a declared stream schema to a source table and window column.

    ``table`` is ``schema.table`` (resolved against the configured database)
    or ``database.schema.table`` to override the database per stream; each
    part must match ``[A-Za-z_][A-Za-z0-9_]*``.
    """

    spec: StreamSpec
    table: str
    time_column: str


class SnowflakeConnector:
    """Extract window-bounded streams from Snowflake tables.

    Each stream is one table plus one timestamp column; the caller declares
    the ``StreamSpec`` explicitly (fixed schemas are never introspected from
    the source). Connection settings come from constructor arguments,
    falling back to ``BALT_SNOWFLAKE_*``; ``connect`` injects a fake
    connection in tests (default: ``snowflake.connector.connect``).
    """

    name = "snowflake"

    def __init__(
        self,
        *,
        streams: tuple[SnowflakeStream, ...],
        account: str | None = None,
        user: str | None = None,
        password: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        connect: Callable[..., Any] | None = None,
    ) -> None:
        self._overrides = {
            key: value
            for key, value in (
                ("account", account),
                ("user", user),
                ("password", password),
                ("database", database),
                ("schema", schema),
                ("warehouse", warehouse),
                ("role", role),
            )
            if value is not None
        }
        self._streams = streams
        self._by_name = {stream.spec.name: stream for stream in streams}
        self._connect = connect

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(stream.spec for stream in self._streams)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        spec = definition.spec
        query = _query(definition, spec)  # validates identifiers before any connection
        settings = SnowflakeSettings(**self._overrides)
        connect = self._connect if self._connect is not None else _sdk().connect
        try:
            connection = connect(**settings.model_dump(exclude_none=True))
        except Exception as exc:
            raise ConnectionError(f"snowflake connection failed: {exc}") from exc
        cursor: Any = None
        try:
            cursor = connection.cursor()
            cursor.execute(query, (window.start, window.end))
        except Exception as exc:
            if cursor is not None:
                cursor.close()
            connection.close()
            raise _query_failure(definition, exc) from exc
        return _batches(connection, cursor, definition, spec)

    def _resolve(self, stream: str) -> SnowflakeStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None


def _table_id(table: str) -> str:
    """Double-quote each part of ``[database.]schema.table``, validating identifiers."""
    parts = table.split(".")
    if not 1 <= len(parts) <= 3 or not all(_IDENTIFIER.match(part) for part in parts):
        raise ValueError(
            f"invalid Snowflake table id {table!r}: expected [database.]schema.table "
            "with names matching [A-Za-z_][A-Za-z0-9_]*"
        )
    return ".".join(f'"{part}"' for part in parts)


def _query(definition: SnowflakeStream, spec: StreamSpec) -> str:
    """Compose the extraction query: spec-driven projection, parameterized window."""
    projection = ", ".join(f'"{column}"' for column in spec.schema.names)
    time_column = f'"{definition.time_column}"'
    tie_breaker = spec.schema.names[0] if spec.schema.names else definition.time_column
    order_columns = spec.primary_key or (definition.time_column, tie_breaker)
    order_by = ", ".join(f'"{column}"' for column in dict.fromkeys(order_columns))
    return (
        f"SELECT {projection} FROM {_table_id(definition.table)} "
        f"WHERE {time_column} >= %s AND {time_column} < %s "
        f"ORDER BY {order_by}"
    )


def _query_failure(
    definition: SnowflakeStream, exc: Exception
) -> Exception:
    """Translate an SDK failure, preserving it as the cause (spec: SDK failures actionable)."""
    text = str(exc).lower()
    if "does not exist" in text:  # SQL compilation error: object missing
        return ValueError(
            f"stream {definition.spec.name!r}: table {definition.table!r} not found: {exc}"
        )
    if "invalid identifier" in text:  # SQL compilation error: column missing
        return _missing_column(definition, exc)
    return ConnectionError(f"snowflake query failed: {exc}")


def _missing_column(definition: SnowflakeStream, exc: Exception) -> ValueError:
    return ValueError(
        f"stream {definition.spec.name!r}: table {definition.table!r} is missing a "
        f"declared column (dropped or renamed?): {exc}"
    )


def _batches(
    connection: Any, cursor: Any, definition: SnowflakeStream, spec: StreamSpec
) -> Iterator[pa.RecordBatch]:
    try:
        while True:
            try:
                rows = cursor.fetchmany(_BATCH_ROWS)
            except Exception as exc:  # a later fetch round failed
                raise _query_failure(definition, exc) from exc
            if not rows:
                return
            # positional tuples: only the projected column positions are ever read
            yield pa.RecordBatch.from_pylist(
                [dict(zip(spec.schema.names, row, strict=False)) for row in rows],
                schema=spec.schema,
            )
    finally:
        cursor.close()
        connection.close()
