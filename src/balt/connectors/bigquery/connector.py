"""BigQuery source connector: fixed-schema, window-bounded streams over the SQL API.

Requires the optional ``bigquery`` extra (``pip install "balt-etl[bigquery]"``);
the client SDK is imported lazily so the rest of balt never loads it —
permitted locus and rules in ``docs/adr/0003-cloud-sdks-in-connectors.md``.

Projection and schema-drift rules follow SPEC.md section 2 and the
``stream-schema-projection`` capability: the query selects exactly the
columns declared by ``StreamSpec.schema`` (never ``SELECT *``), source
columns that are not declared are never read, and a declared column missing
from the source raises instead of being NULL-substituted.
"""

import logging
import re
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any

import pyarrow as pa
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["BigQueryConnector", "BigQuerySettings", "BigQueryStream"]

_BATCH_ROWS = 10_000
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


def _sdk() -> tuple[Any, Any]:
    """Import the BigQuery client and API exceptions; a missing extra names the target."""
    try:
        import google.cloud.bigquery as bigquery
        from google.api_core import exceptions as api_exceptions
    except ImportError as exc:
        raise ImportError(
            "the bigquery connector requires google-cloud-bigquery; install it with "
            'pip install "balt-etl[bigquery]"'
        ) from exc
    return bigquery, api_exceptions


class BigQuerySettings(BaseSettings):
    """Environment configuration for the BigQuery connector, loaded from ``BALT_BIGQUERY_*``.

    ``BigQuerySettings()`` reads the environment directly with no other
    arguments; each field's description names its exact variable so IDEs
    surface the setting where operators configure integrations. Credentials
    are never a setting: they come from Application Default Credentials
    (``GOOGLE_APPLICATION_CREDENTIALS`` or the attached service account).
    """

    model_config = SettingsConfigDict(env_prefix="BALT_BIGQUERY_")

    project: str | None = Field(
        default=None,
        description=(
            "Default project id used for queries when a stream's table has no "
            "explicit project (environment variable: BALT_BIGQUERY_PROJECT)."
        ),
    )
    location: str | None = Field(
        default=None,
        description=(
            "BigQuery job location/region (for example 'US' or "
            "'europe-west1') (environment variable: BALT_BIGQUERY_LOCATION)."
        ),
    )


@dataclass(frozen=True, slots=True)
class BigQueryStream:
    """Binds a declared stream schema to a source table and window column.

    ``table`` is ``dataset.table`` (resolved against the configured project)
    or ``project.dataset.table`` to override the project per stream.
    """

    spec: StreamSpec
    table: str
    time_column: str


class BigQueryConnector:
    """Extract window-bounded streams from BigQuery tables.

    Each stream is one table plus one timestamp column; the caller declares
    the ``StreamSpec`` explicitly (fixed schemas are never introspected from
    the source). Project and location come from constructor arguments,
    falling back to ``BALT_BIGQUERY_*``; credentials come from Application
    Default Credentials.
    """

    name = "bigquery"

    def __init__(
        self,
        project: str | None = None,
        location: str | None = None,
        *,
        streams: tuple[BigQueryStream, ...],
        client_factory: Callable[[str | None, str | None], Any] | None = None,
    ) -> None:
        self._project = project
        self._location = location
        self._streams = streams
        self._by_name = {stream.spec.name: stream for stream in streams}
        self._client_factory = client_factory

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(stream.spec for stream in self._streams)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        spec = definition.spec
        project, location = self._config()
        bigquery, api_exceptions = _sdk()
        client = (
            self._client_factory(project, location)
            if self._client_factory is not None
            else bigquery.Client(project=project, location=location)
        )
        query, job_config = _query(bigquery, definition, spec, window)
        try:
            rows = client.query(query, job_config=job_config).result()
        except api_exceptions.GoogleAPICallError as exc:
            raise _query_failure(definition, exc, api_exceptions) from exc
        return _batches(definition, rows, spec, api_exceptions)

    def _config(self) -> tuple[str | None, str | None]:
        overrides = {
            key: value
            for key, value in (("project", self._project), ("location", self._location))
            if value is not None
        }
        settings = BigQuerySettings(**overrides)
        return settings.project, settings.location

    def _resolve(self, stream: str) -> BigQueryStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None


def _table_id(table: str) -> str:
    """Backtick-quote each part of ``[project.]dataset.table``, validating identifiers."""
    parts = table.split(".")
    if not 1 <= len(parts) <= 3 or not all(_IDENTIFIER.match(part) for part in parts):
        raise ValueError(
            f"invalid BigQuery table id {table!r}: expected [project.]dataset.table "
            "with names matching [A-Za-z_][A-Za-z0-9_]*"
        )
    return ".".join(f"`{part}`" for part in parts)


def _query(
    bigquery: Any, definition: BigQueryStream, spec: StreamSpec, window: ExtractWindow
) -> tuple[str, Any]:
    """Compose the extraction query: spec-driven projection, parameterized window."""
    projection = ", ".join(f"`{column}`" for column in spec.schema.names)
    time_column = f"`{definition.time_column}`"
    tie_breaker = spec.schema.names[0] if spec.schema.names else definition.time_column
    order_columns = spec.primary_key or (definition.time_column, tie_breaker)
    order_by = ", ".join(f"`{column}`" for column in dict.fromkeys(order_columns))
    sql = (
        f"SELECT {projection} FROM {_table_id(definition.table)} "
        f"WHERE {time_column} >= @balt_start AND {time_column} < @balt_end "
        f"ORDER BY {order_by}"
    )
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("balt_start", "TIMESTAMP", window.start),
            bigquery.ScalarQueryParameter("balt_end", "TIMESTAMP", window.end),
        ],
        use_query_cache=False,  # reruns must read the source, not a cached result
    )
    return sql, job_config


def _query_failure(
    definition: BigQueryStream, exc: Exception, api_exceptions: Any
) -> Exception:
    """Translate an SDK failure, preserving it as the cause (spec: SDK failures actionable)."""
    if isinstance(exc, api_exceptions.NotFound):
        return ValueError(
            f"stream {definition.spec.name!r}: table {definition.table!r} not found: {exc}"
        )
    if isinstance(exc, api_exceptions.BadRequest) and "Unrecognized name" in str(exc):
        return _missing_column(definition, exc)
    return ConnectionError(f"bigquery query failed: {exc}")


def _missing_column(definition: BigQueryStream, exc: Exception) -> ValueError:
    return ValueError(
        f"stream {definition.spec.name!r}: table {definition.table!r} is missing a "
        f"declared column (dropped or renamed?): {exc}"
    )


def _batches(
    definition: BigQueryStream, rows: Any, spec: StreamSpec, api_exceptions: Any
) -> Iterator[pa.RecordBatch]:
    pending: list[dict[str, Any]] = []
    try:
        for row in rows:
            pending.append({column: row[column] for column in spec.schema.names})
            if len(pending) >= _BATCH_ROWS:
                yield pa.RecordBatch.from_pylist(pending, schema=spec.schema)
                pending = []
        if pending:
            yield pa.RecordBatch.from_pylist(pending, schema=spec.schema)
    except KeyError as exc:  # declared column absent from a returned row
        raise _missing_column(definition, exc) from exc
    except api_exceptions.GoogleAPICallError as exc:  # a later page failed
        raise _query_failure(definition, exc, api_exceptions) from exc
