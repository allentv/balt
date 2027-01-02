"""Neo4j source connector: fixed-schema, window-bounded node streams.

Neo4j is queried with Cypher, which has no SQL-style projection list, and
node properties are schemaless — a declared column may simply not exist on a
node. Extraction therefore runs two queries per extract in one session: a
validation query that reports declared columns missing from any node in the
window (raising before any batch is emitted), then the main query projecting
exactly the declared columns. The driver is loaded lazily on first extract
via the ``neo4j`` extra (``pip install "balt-etl[neo4j]"``); the rest of balt
never needs it.

Projection and schema-drift rules follow SPEC.md section 2 and the
``stream-schema-projection`` capability: undeclared source properties are
never read, and a declared column missing from the source raises instead of
being NULL-substituted.
"""

import logging
import os
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

import pyarrow as pa

from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["Neo4jConnector", "Neo4jStream"]

_URI_ENV = "BALT_NEO4J_URI"
_USER_ENV = "BALT_NEO4J_USER"
_PASSWORD_ENV = "BALT_NEO4J_PASSWORD"
_DEFAULT_URI = "bolt://localhost:7687"
_BATCH_ROWS = 10_000


def _driver() -> Any:
    """Import the neo4j driver on first use; a missing extra names the install target."""
    try:
        from neo4j import GraphDatabase
        from neo4j.exceptions import DriverError, Neo4jError
    except ImportError as exc:
        raise ImportError(
            "the neo4j connector requires the neo4j driver; install it with "
            'pip install "balt-etl[neo4j]"'
        ) from exc
    return GraphDatabase, (Neo4jError, DriverError)


def _quote(identifier: str) -> str:
    """Backtick-quote a Cypher identifier, doubling embedded backticks.

    This is the standard Cypher escaping: it is injection-safe without
    restricting which label, property, or alias names are legal.
    """
    return f"`{identifier.replace('`', '``')}`"


@dataclass(frozen=True, slots=True)
class Neo4jStream:
    """Binds a declared stream schema to one node label and window property."""

    spec: StreamSpec
    label: str
    time_property: str


class Neo4jConnector:
    """Extract window-bounded streams from Neo4j node labels.

    Each stream is one node label plus one datetime-typed property; the
    caller declares the ``StreamSpec`` explicitly (fixed schemas are never
    introspected from the source). The URI and credentials come from the
    constructor, falling back to the ``BALT_NEO4J_*`` environment variables.
    """

    name = "neo4j"

    def __init__(
        self,
        uri: str | None = None,
        auth: tuple[str, str] | None = None,
        *,
        streams: tuple[Neo4jStream, ...],
    ) -> None:
        self._uri = uri
        self._auth = auth
        self._streams = streams
        self._by_name = {stream.spec.name: stream for stream in streams}

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(stream.spec for stream in self._streams)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        uri, user, password = self._credentials()
        GraphDatabase, errors = _driver()
        return _extract(GraphDatabase, errors, definition, uri, user, password, window)

    def _resolve(self, stream: str) -> Neo4jStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _credentials(self) -> tuple[str, str, str]:
        uri = self._uri if self._uri is not None else os.environ.get(_URI_ENV)
        if not uri:
            uri = _DEFAULT_URI
        if self._auth is not None:
            user, password = self._auth
        else:
            user = os.environ.get(_USER_ENV)
            password = os.environ.get(_PASSWORD_ENV)
        if not user or not password:
            missing = [
                name
                for name, value in ((_USER_ENV, user), (_PASSWORD_ENV, password))
                if not value
            ]
            raise ValueError(
                "missing neo4j credentials: pass auth=(user, password) to the "
                f"constructor or set {', '.join(missing)}"
            )
        return uri, user, password


def _extract(
    GraphDatabase: Any,
    errors: tuple[type[Exception], ...],
    definition: Neo4jStream,
    uri: str,
    user: str,
    password: str,
    window: ExtractWindow,
) -> Iterator[pa.RecordBatch]:
    """Run the two-query extract: validate declared columns, then stream projections.

    The driver and one session are opened per extract and closed by the
    context managers on every path — success, validation failure, query
    failure, or abandonment of the returned iterator.
    """
    spec = definition.spec
    parameters: dict[str, Any] = {
        "balt_start": window.start,
        "balt_end": window.end,
        "balt_columns": list(spec.schema.names),
    }
    try:
        driver = GraphDatabase.driver(uri, auth=(user, password))
    except errors as exc:
        raise ConnectionError(f"neo4j connection failed: {exc}") from exc
    try:
        with driver, driver.session() as session:
            validation = session.run(_validation_query(definition), parameters).single()
            if validation is not None:
                report = validation.data()
                if report["bad"]:
                    raise ValueError(
                        f"stream {spec.name!r}: label {definition.label!r} is missing "
                        f"declared column(s) {report['missing']!r} (dropped or renamed?)"
                    )
            result = session.run(_main_query(definition, spec), parameters)
            columns = spec.schema.names
            rows: list[dict[str, Any]] = []
            for record in result:
                data = record.data()
                rows.append({column: _native(data[column]) for column in columns})
                if len(rows) == _BATCH_ROWS:
                    yield pa.RecordBatch.from_pylist(rows, schema=spec.schema)
                    rows = []
            if rows:
                yield pa.RecordBatch.from_pylist(rows, schema=spec.schema)
    except errors as exc:
        raise ConnectionError(f"neo4j query failed: {exc}") from exc


def _window_clause(definition: Neo4jStream) -> str:
    """The shared MATCH + half-open window predicate, identifiers quoted."""
    time_property = _quote(definition.time_property)
    return (
        f"MATCH (n:{_quote(definition.label)}) "
        f"WHERE n.{time_property} >= $balt_start AND n.{time_property} < $balt_end"
    )


def _validation_query(definition: Neo4jStream) -> str:
    """Report declared columns absent from any node in the window.

    An aggregate over zero rows still returns one row (``bad = 0``), and a
    non-existent label matches zero nodes, so an empty window passes
    validation without special-casing.
    """
    return (
        _window_clause(definition)
        + " UNWIND $balt_columns AS c"
        + " WITH n, c WHERE NOT c IN keys(n)"
        + " RETURN count(*) AS `bad`, collect(DISTINCT c) AS `missing`"
    )


def _main_query(definition: Neo4jStream, spec: StreamSpec) -> str:
    """Compose the extraction query: spec-driven projection, parameterized window."""
    projection = ", ".join(
        f"n.{_quote(column)} AS {_quote(column)}" for column in spec.schema.names
    )
    tie_breaker = spec.schema.names[0] if spec.schema.names else definition.time_property
    order_columns = spec.primary_key or (definition.time_property, tie_breaker)
    order_by = ", ".join(_quote(column) for column in dict.fromkeys(order_columns))
    return f"{_window_clause(definition)} RETURN {projection} ORDER BY {order_by}"


def _native(value: Any) -> Any:
    """Convert driver-specific values to plain Python before Arrow sees them.

    ``neo4j.time.DateTime`` is not a ``datetime`` subclass; it (and the other
    temporal types) expose ``to_native()``. Anything without a callable
    ``to_native`` passes through unchanged.
    """
    to_native = getattr(value, "to_native", None)
    if callable(to_native):
        return to_native()
    return value
