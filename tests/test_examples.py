"""Guardrails for the examples suite.

Deliberately dependency-free beyond the balt core (pyarrow + pytest): every
example is AST-parsed and compiled against the Python 3.10 grammar, orchestrator
imports are confined to their own folder, windows are never taken from the wall
clock, and the plain-Python example is executed end to end against a mock
connector — no orchestrator installed, no network.
"""

import ast
import runpy
from collections.abc import Iterator
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from balt import ExtractWindow, StreamSpec

ROOT = Path(__file__).resolve().parent.parent
EXAMPLES_DIR = ROOT / "examples"

# Orchestrator packages each example subfolder is allowed to import: folder
# name -> importable package roots (the Temporal example lives in
# examples/temporal but imports temporalio).
ORCHESTRATORS: dict[str, frozenset[str]] = {
    "airflow": frozenset({"airflow"}),
    "dagster": frozenset({"dagster"}),
    "luigi": frozenset({"luigi"}),
    "prefect": frozenset({"prefect"}),
    "temporal": frozenset({"temporalio"}),
}
ORCHESTRATOR_ROOTS: frozenset[str] = frozenset(
    root for roots in ORCHESTRATORS.values() for root in roots
)

# datetime accessors that would make an example's window depend on "now".
WALL_CLOCK_ACCESSORS = frozenset({"now", "utcnow", "today"})


def _example_files() -> list[Path]:
    return sorted(EXAMPLES_DIR.rglob("*.py"))


def _parse(path: Path) -> ast.Module:
    source = path.read_text(encoding="utf-8")
    return ast.parse(source, filename=str(path), feature_version=(3, 10))


def _imported_roots(tree: ast.Module) -> set[str]:
    roots: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            roots.update(alias.name.partition(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            roots.add(node.module.partition(".")[0])
    return roots


def _attribute_names(tree: ast.Module) -> set[str]:
    return {node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)}


def _allowed_orchestrators(path: Path) -> frozenset[str]:
    relative = path.relative_to(EXAMPLES_DIR)
    top_folder = relative.parts[0] if len(relative.parts) > 1 else ""
    return ORCHESTRATORS.get(top_folder, frozenset())


# --- 1. every example parses and compiles under the py310 grammar -----------


@pytest.mark.parametrize(
    "path", _example_files(), ids=lambda p: p.relative_to(ROOT).as_posix()
)
def test_example_parses_and_compiles(path: Path) -> None:
    tree = _parse(path)
    compile(tree, str(path), "exec")


# --- 2. orchestrator imports stay in their own folder -----------------------


@pytest.mark.parametrize(
    "path", _example_files(), ids=lambda p: p.relative_to(ROOT).as_posix()
)
def test_orchestrator_imports_are_confined(path: Path) -> None:
    found = _imported_roots(_parse(path)) & ORCHESTRATOR_ROOTS
    assert found <= _allowed_orchestrators(path), (
        f"{path.relative_to(ROOT)} imports {sorted(found)}, which belongs to a "
        f"different example folder (allowed: {sorted(_allowed_orchestrators(path))})"
    )


# --- 3. Airflow windows come from the data interval, not the clock ----------


def test_airflow_window_comes_from_data_interval() -> None:
    dag_file = EXAMPLES_DIR / "airflow" / "dags" / "balt_example.py"
    attributes = _attribute_names(_parse(dag_file))
    assert {"data_interval_start", "data_interval_end"} <= attributes


def test_no_example_reads_the_wall_clock() -> None:
    for path in _example_files():
        attributes = _attribute_names(_parse(path))
        offending = attributes & WALL_CLOCK_ACCESSORS
        assert not offending, f"{path.relative_to(ROOT)} uses wall-clock {sorted(offending)}"


# --- 4. the plain example runs end to end against a mock connector ----------

UTC = timezone.utc

_SEED_ROWS: list[dict[str, Any]] = [
    {
        "id": 1,
        "event_date": date(2026, 1, 1),
        "event_ts": datetime(2026, 1, 1, 10, 15, tzinfo=UTC),
        "payload": "alpha",
    },
    {
        "id": 2,
        "event_date": date(2026, 1, 1),
        "event_ts": datetime(2026, 1, 1, 10, 45, tzinfo=UTC),
        "payload": "beta",
    },
    {
        "id": 3,
        "event_date": date(2026, 1, 1),
        "event_ts": datetime(2026, 1, 1, 11, 30, tzinfo=UTC),
        "payload": "gamma",
    },
    {
        "id": 4,
        "event_date": date(2026, 1, 1),
        "event_ts": datetime(2026, 1, 1, 13, 0, tzinfo=UTC),
        "payload": "outside-window",
    },
]


class _MockConnector:
    """Offline stand-in for PostgresConnector: honours the window bounds."""

    name = "mock"

    def __init__(self, schema: pa.Schema) -> None:
        self._schema = schema

    def streams(self) -> tuple[StreamSpec, ...]:
        return (
            StreamSpec(name="events", schema=self._schema, partition_by=("event_date",)),
        )

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        assert stream == "events"
        rows = [row for row in _SEED_ROWS if window.start <= row["event_ts"] < window.end]
        yield pa.RecordBatch.from_pylist(rows, schema=self._schema)


def test_plain_example_runs_against_mock_connector(tmp_path: Path) -> None:
    example = runpy.run_path(str(EXAMPLES_DIR / "plain_python.py"))
    schema: pa.Schema = example["SCHEMA"]
    window: ExtractWindow = example["WINDOW"]
    output = tmp_path / "events.parquet"

    rows: int = example["run"](_MockConnector(schema), window, output)

    assert rows == 3  # the 13:00 seed row falls outside [10:00, 12:00)
    written = pq.read_table(output)
    assert written.num_rows == 3
    assert written.schema.equals(schema, check_metadata=False)
