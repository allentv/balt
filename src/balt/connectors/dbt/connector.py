"""Dbt source connector: window-bounded streams over local dbt artifacts.

dbt writes fixed-schema JSON artifacts into a project's ``target/`` directory
on every invocation, so this connector reads them as files — stdlib ``json``/
``pathlib`` plus pyarrow, with no dbt package import, no HTTP, no transport
seam, and no optional extra:

- ``runs`` — one row per ``results[]`` entry of every ``run_results.json``
  beneath the target path, windowed half-open on the execution's
  ``completed_at`` (the ``completed_at`` of the last timing step).
- ``models`` — one row per ``resource_type == "model"`` node of every
  ``manifest.json`` beneath the target path, windowed on the artifact's
  ``metadata.generated_at``.

Configuration resolves constructor-first (``target_path``), then the
``BALT_DBT_TARGET_PATH`` environment variable, then the documented default
directory ``target``. Discovery is ``rglob`` for the exact standard artifact
filenames, ordered by relative POSIX path; rows are ordered by primary key
within each artifact (array index as the stable tie-breaker), so re-extraction
of unchanged artifacts is byte-identical. Every artifact is discovered,
parsed, windowed, and drift-validated before the first batch is returned, so
a failure anywhere can never emit a partial stream. No wall-clock time is
read: window bounds come solely from ``ExtractWindow``.
"""

import json
import logging
from collections.abc import Iterator, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import pyarrow as pa
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.dbt.schemas import MODELS_SPEC, RUNS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["DbtConnector", "DbtSettings"]

_ENV_PREFIX = "BALT_DBT_"
_TARGET_PATH_ENV = _ENV_PREFIX + "TARGET_PATH"
_DEFAULT_TARGET = "target"
_BATCH_ROWS = 10_000

_RUNS_ARTIFACT = "run_results.json"
_MODELS_ARTIFACT = "manifest.json"


class DbtSettings(BaseSettings):
    """Environment-backed configuration for the dbt connector.

    Loads directly from the ``BALT_DBT_*`` environment variables with no
    arguments; the field description names its exact variable so IDEs surface
    the settings. The connector lets an explicit constructor ``target_path``
    win over this value.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    target_path: str = Field(
        default=_DEFAULT_TARGET,
        description=(
            "Directory containing dbt artifacts (run_results.json, manifest.json), "
            f"searched recursively; loaded from the {_TARGET_PATH_ENV} environment "
            f"variable (default {_DEFAULT_TARGET!r})."
        ),
    )


class DbtConnector:
    """Extract the fixed-schema ``runs`` and ``models`` streams from dbt artifacts.

    Configuration resolves constructor-first (``target_path``) with a
    fallback to ``BALT_DBT_TARGET_PATH`` and then the ``target`` default; a
    target path that does not exist raises naming the environment variable.
    All file I/O happens in ``extract()`` eagerly, so errors surface before
    any batch is emitted.
    """

    name = "dbt"

    def __init__(self, *, target_path: str | None = None) -> None:
        self._target_path = target_path
        self._by_name = {spec.name: spec for spec in (RUNS_SPEC, MODELS_SPEC)}

    def streams(self) -> tuple[StreamSpec, ...]:
        return (RUNS_SPEC, MODELS_SPEC)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        target = self._resolve_target()
        start = window.start.astimezone(UTC)
        end = window.end.astimezone(UTC)
        if spec.name == RUNS_SPEC.name:
            rows = _runs_rows(target, start, end)
        else:
            rows = _models_rows(target, start, end)
        # rows is complete before the first batch exists: a failure anywhere
        # above raises here and zero batches are ever emitted.
        return _batches(rows, spec)

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; declared streams: {sorted(self._by_name)}"
            ) from None

    def _resolve_target(self) -> Path:
        configured = (
            self._target_path if self._target_path is not None else DbtSettings().target_path
        )
        target = Path(configured)
        if not target.exists():
            raise ValueError(
                f"dbt target path {configured!r} does not exist; pass target_path=... to the "
                f"constructor or set {_TARGET_PATH_ENV} to the directory holding dbt's "
                "target/ artifacts"
            )
        return target


def _discover(target: Path, artifact: str, stream: str) -> list[Path]:
    """Every standard artifact file beneath the target path, ordered by relative path."""
    files = sorted(
        (path for path in target.rglob(artifact) if path.is_file()),
        key=lambda path: path.relative_to(target).as_posix(),
    )
    if not files:
        raise FileNotFoundError(
            f"stream {stream!r}: no {artifact} beneath dbt target path {str(target)!r}; "
            f"set {_TARGET_PATH_ENV} to a directory holding dbt's target/ artifacts"
        )
    return files


def _read_artifact(path: Path) -> Any:
    """Decode one artifact JSON file; decode failures name the offending file."""
    try:
        with path.open(encoding="utf-8") as handle:
            return json.load(handle)
    except json.JSONDecodeError as exc:
        raise ValueError(f"dbt artifact {path} is not valid JSON: {exc}") from exc


def _structure(data: Any, key: str, kind: str, *, stream: str, path: Path) -> Any:
    """Fetch a required top-level artifact member (``metadata``, ``results``, ``nodes``)."""
    if not isinstance(data, Mapping) or key not in data:
        raise ValueError(
            f"stream {stream!r}: dbt artifact {path} has no {key!r} {kind}; cannot project rows"
        )
    return data[key]


def _column(
    container: Mapping[str, Any], key: str, *, stream: str, column: str, nullable: bool
) -> Any:
    """Fetch one declared column; absent or (when not nullable) NULL names stream/column."""
    if key not in container:
        raise ValueError(
            f"stream {stream!r}: declared column {column!r} is missing from the dbt artifact entry"
        )
    value = container[key]
    if value is None and not nullable:
        raise ValueError(
            f"stream {stream!r}: declared column {column!r} is NULL but the declared "
            "schema field is not nullable"
        )
    return value


def _parse_time(value: Any, *, stream: str, column: str) -> datetime | None:
    """ISO-8601 artifact timestamp -> tz-aware UTC; ``None`` (NULL time) maps to ``None``.

    Naive strings are interpreted as UTC (dbt writes UTC); a non-string or
    unparsable value is malformed data and raises naming stream and column.
    """
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(
            f"stream {stream!r}: field {column!r} must be an ISO-8601 string, "
            f"got {type(value).__name__}"
        )
    try:
        parsed = datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)
    except ValueError as exc:
        raise ValueError(
            f"stream {stream!r}: field {column!r} is not a valid ISO-8601 timestamp: {value!r}"
        ) from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _timing_steps(entry: Mapping[str, Any]) -> list[Any]:
    """The result's ``timing[]`` steps; a missing/NULL/non-list value means no timing."""
    steps = entry.get("timing")
    return steps if isinstance(steps, list) else []


def _completed_at(entry: Mapping[str, Any]) -> datetime | None:
    """The window field: the ``completed_at`` of the last timing step (``None`` -> excluded)."""
    steps = _timing_steps(entry)
    if not steps:
        return None
    last = steps[-1]
    if not isinstance(last, Mapping):
        return None
    return _parse_time(last.get("completed_at"), stream=RUNS_SPEC.name, column="completed_at")


def _started_at(entry: Mapping[str, Any]) -> datetime | None:
    """The ``started_at`` of the first timing step (nullable; ``None`` when absent)."""
    steps = _timing_steps(entry)
    if not steps:
        return None
    first = steps[0]
    if not isinstance(first, Mapping):
        return None
    return _parse_time(first.get("started_at"), stream=RUNS_SPEC.name, column="started_at")


def _project_runs(
    entry: Mapping[str, Any], metadata: Mapping[str, Any], completed: datetime
) -> dict[str, Any]:
    """One ``run_results.json`` result onto exactly the declared ``runs`` columns."""
    generated_raw = _column(
        metadata, "generated_at", stream=RUNS_SPEC.name, column="generated_at", nullable=False
    )
    generated = _parse_time(generated_raw, stream=RUNS_SPEC.name, column="generated_at")
    assert generated is not None  # non-nullable was enforced by _column
    return {
        "invocation_id": _column(
            metadata, "invocation_id", stream=RUNS_SPEC.name, column="invocation_id",
            nullable=False,
        ),
        "unique_id": _column(
            entry, "unique_id", stream=RUNS_SPEC.name, column="unique_id", nullable=False
        ),
        "status": _column(
            entry, "status", stream=RUNS_SPEC.name, column="status", nullable=False
        ),
        "thread_id": _column(
            entry, "thread_id", stream=RUNS_SPEC.name, column="thread_id", nullable=False
        ),
        "execution_time": _column(
            entry, "execution_time", stream=RUNS_SPEC.name, column="execution_time",
            nullable=False,
        ),
        "started_at": _started_at(entry),
        "completed_at": completed,
        "message": _column(
            entry, "message", stream=RUNS_SPEC.name, column="message", nullable=True
        ),
        "failures": _column(
            entry, "failures", stream=RUNS_SPEC.name, column="failures", nullable=True
        ),
        "compiled": _column(
            entry, "compiled", stream=RUNS_SPEC.name, column="compiled", nullable=True
        ),
        "relation_name": _column(
            entry, "relation_name", stream=RUNS_SPEC.name, column="relation_name", nullable=True
        ),
        "dbt_version": _column(
            metadata, "dbt_version", stream=RUNS_SPEC.name, column="dbt_version", nullable=False
        ),
        "generated_at": generated,
        "event_date": completed.date(),
    }


def _runs_rows(target: Path, start: datetime, end: datetime) -> list[dict[str, Any]]:
    """All in-window ``runs`` rows: artifact path order, then primary key, then index."""
    rows: list[dict[str, Any]] = []
    for path in _discover(target, _RUNS_ARTIFACT, RUNS_SPEC.name):
        data = _read_artifact(path)
        metadata = _structure(data, "metadata", "object", stream=RUNS_SPEC.name, path=path)
        results = _structure(data, "results", "array", stream=RUNS_SPEC.name, path=path)
        if not isinstance(metadata, Mapping) or not isinstance(results, list):
            raise ValueError(
                f"stream {RUNS_SPEC.name!r}: dbt artifact {path} has a non-conforming "
                "'metadata' object or 'results' array; cannot project rows"
            )
        file_rows: list[tuple[int, dict[str, Any]]] = []
        for index, entry in enumerate(results):
            if not isinstance(entry, Mapping):
                raise ValueError(
                    f"stream {RUNS_SPEC.name!r}: dbt artifact {path} has a non-object "
                    "entry in 'results[]'"
                )
            completed = _completed_at(entry)
            # A record whose time value is missing/NULL is excluded from every
            # window, exactly as a NULL time column is excluded by a SQL range
            # predicate; out-of-window records are dropped by the half-open test.
            if completed is None or not (start <= completed < end):
                continue
            row = _project_runs(entry, cast(Mapping[str, Any], metadata), completed)
            file_rows.append((index, row))
        rows.extend(_ordered(file_rows, RUNS_SPEC))
    return rows


def _models_rows(target: Path, start: datetime, end: datetime) -> list[dict[str, Any]]:
    """All in-window ``models`` rows: artifact path order, then primary key, then index."""
    rows: list[dict[str, Any]] = []
    for path in _discover(target, _MODELS_ARTIFACT, MODELS_SPEC.name):
        data = _read_artifact(path)
        metadata: Any = None
        if isinstance(data, Mapping):
            metadata = data.get("metadata")
        generated_raw = (
            metadata.get("generated_at") if isinstance(metadata, Mapping) else None
        )
        # The whole manifest shares one generation timestamp: missing/NULL time
        # excludes every row of the artifact, otherwise the window selects the
        # generation wholesale (all-in or all-out per file).
        generated = _parse_time(
            generated_raw, stream=MODELS_SPEC.name, column="generated_at"
        )
        if generated is None or not (start <= generated < end):
            continue
        nodes = _structure(data, "nodes", "object", stream=MODELS_SPEC.name, path=path)
        if not isinstance(nodes, Mapping):
            raise ValueError(
                f"stream {MODELS_SPEC.name!r}: dbt artifact {path} has a non-object "
                "'nodes' member; cannot project rows"
            )
        file_rows: list[tuple[int, dict[str, Any]]] = []
        for index, (node_id, node) in enumerate(nodes.items()):
            if not isinstance(node, Mapping):
                raise ValueError(
                    f"stream {MODELS_SPEC.name!r}: dbt artifact {path} has a non-object "
                    f"node {node_id!r}"
                )
            if node.get("resource_type") != "model":
                continue  # tests, seeds, snapshots, macros: never part of models
            row = _project_models(cast(Mapping[str, Any], node), generated)
            file_rows.append((index, row))
        rows.extend(_ordered(file_rows, MODELS_SPEC))
    return rows


def _project_models(node: Mapping[str, Any], generated: datetime) -> dict[str, Any]:
    """One manifest model node onto exactly the declared ``models`` columns."""
    created_raw = _column(
        node, "created_at", stream=MODELS_SPEC.name, column="created_at", nullable=False
    )
    try:
        created = datetime.fromtimestamp(created_raw, UTC)
    except (TypeError, ValueError, OverflowError, OSError) as exc:
        raise ValueError(
            f"stream {MODELS_SPEC.name!r}: declared column 'created_at' must be epoch "
            f"seconds, got {created_raw!r}"
        ) from exc
    config = node.get("config")
    config_map = config if isinstance(config, Mapping) else {}
    return {
        "unique_id": _column(
            node, "unique_id", stream=MODELS_SPEC.name, column="unique_id", nullable=False
        ),
        "name": _column(
            node, "name", stream=MODELS_SPEC.name, column="name", nullable=False
        ),
        "package_name": _column(
            node, "package_name", stream=MODELS_SPEC.name, column="package_name",
            nullable=False,
        ),
        "database": _column(
            node, "database", stream=MODELS_SPEC.name, column="database", nullable=True
        ),
        "schema": _column(
            node, "schema", stream=MODELS_SPEC.name, column="schema", nullable=False
        ),
        "alias": _column(
            node, "alias", stream=MODELS_SPEC.name, column="alias", nullable=False
        ),
        "path": _column(
            node, "path", stream=MODELS_SPEC.name, column="path", nullable=False
        ),
        "original_file_path": _column(
            node, "original_file_path", stream=MODELS_SPEC.name, column="original_file_path",
            nullable=False,
        ),
        "materialized": _column(
            config_map, "materialized", stream=MODELS_SPEC.name, column="materialized",
            nullable=False,
        ),
        "created_at": created,
        "generated_at": generated,
        "event_date": generated.date(),
    }


def _ordered(rows: list[tuple[int, dict[str, Any]]], spec: StreamSpec) -> list[dict[str, Any]]:
    """Order one artifact's rows by primary key, original index as the stable tie-break."""
    ordered = sorted(
        rows, key=lambda item: (tuple(item[1][column] for column in spec.primary_key), item[0])
    )
    return [row for _index, row in ordered]


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> Iterator[pa.RecordBatch]:
    for offset in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=spec.schema)
