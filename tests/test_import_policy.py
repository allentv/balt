"""AST import scans behind SPEC 5.5 and 7.2 (dependency policy).

Both clauses are policy over code structure that behavior tests cannot
express, so they are enforced statically — `ast`, not source grep, so
`import a.b as c`, `from x import y`, and `importlib.import_module("x")`
resolve uniformly and comments cannot fool the scan:

- **7.2** — `balt/__init__.py`, `balt.contracts`, `balt.testing` import only
  the standard library plus `pyarrow` / `pydantic_settings` (and balt's own
  modules).
- **5.5** — outside `src/balt/writers/`, no module imports a destination-SDK
  root (`pyiceberg`, `deltalake`, `airflow`), with one keyed source-SDK
  exception table (ADR 0003: a connector may use its own source SDK lazily
  behind an optional extra).
"""

from __future__ import annotations

import ast
import sys
from pathlib import Path

SRC = Path(__file__).resolve().parent.parent / "src" / "balt"

#: The three core modules SPEC 7.2 pins to pyarrow-only imports.
CORE_MODULES = ("__init__.py", "contracts.py", "testing.py")

#: Roots a core module may name: stdlib + the two core dependencies + balt.
CORE_ALLOWED = frozenset(sys.stdlib_module_names) | {"pyarrow", "pydantic_settings", "balt"}

#: Destination-SDK roots: writer-side only, banned everywhere outside
#: ``src/balt/writers/`` per SPEC 5.5.
DESTINATION_SDK_ROOTS = frozenset({"pyiceberg", "deltalake", "airflow"})

#: Per-package exceptions: root -> reason. Reserved for connectors whose own
#: *source* SDK happens to be a destination SDK elsewhere (ADR 0003: lazy
#: import, optional extra, missing-extra error naming ``balt-etl[<extra>]``).
DESTINATION_SDK_EXEMPT: dict[str, dict[str, str]] = {
    "iceberg": {
        "pyiceberg": (
            "source: the Iceberg connector reads Iceberg tables; pyiceberg is "
            "its own source SDK, imported lazily behind the `iceberg` extra"
        ),
    },
}


def _import_roots(path: Path) -> list[tuple[str, ast.stmt | ast.expr]]:
    """`(root module name, importing node)` for every import in `path`.

    Covers `import a.b`, `from a.b import c`, relative imports (resolved to
    the owning package), and dynamic `importlib.import_module("a.b")` /
    `__import__("a.b")` string literals.
    """
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    roots: list[tuple[str, ast.stmt | ast.expr]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            roots.extend((alias.name.split(".")[0], node) for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level:  # relative: resolves inside balt itself
                roots.append(("balt", node))
            elif node.module:
                roots.append((node.module.split(".")[0], node))
        elif (
            isinstance(node, ast.Call)
            and isinstance(node.args, list)
            and node.args
            and isinstance(node.args[0], ast.Constant)
            and isinstance(node.args[0].value, str)
            and (
                (isinstance(node.func, ast.Name) and node.func.id == "__import__")
                or (
                    isinstance(node.func, ast.Attribute)
                    and node.func.attr == "import_module"
                )
            )
        ):
            roots.append((node.args[0].value.split(".")[0], node))
    return roots


def _source_files() -> list[Path]:
    """Every Python file under ``src/balt`` except the writers' directory."""
    writers = SRC / "writers"
    return [
        path
        for path in sorted(SRC.rglob("*.py"))
        if writers not in path.parents
    ]


def _connector_package(path: Path) -> str | None:
    """The connector package name for `src/balt/connectors/<name>/...`."""
    try:
        parts = path.relative_to(SRC).parts
    except ValueError:
        return None
    return parts[1] if len(parts) >= 3 and parts[0] == "connectors" else None


def test_spec_7_2_core_imports_are_pyarrow_only() -> None:
    # SPEC 7.2: the package core depends only on pyarrow — balt, balt.contracts,
    # and balt.testing import nothing beyond the stdlib, pyarrow, and
    # pydantic_settings (plus balt's own modules).
    violations: list[str] = []
    for name in CORE_MODULES:
        path = SRC / name
        for root, node in _import_roots(path):
            if root not in CORE_ALLOWED:
                violations.append(f"{path.name}:{node.lineno}: imports {root!r}")
    assert not violations, (
        "SPEC 7.2: core modules may import only stdlib | "
        "{pyarrow, pydantic_settings, balt}; offenders:\n  "
        + "\n  ".join(violations)
    )


def test_spec_5_5_no_destination_sdks_outside_writers() -> None:
    # SPEC 5.5: destination SDKs live strictly inside src/balt/writers/ —
    # connector (and every other non-writer) modules never import them,
    # except a keyed source-SDK exception with an ADR 0003 reason.
    violations: list[str] = []
    for path in _source_files():
        package = _connector_package(path)
        exempt = (
            DESTINATION_SDK_EXEMPT.get(package, {}) if package is not None else {}
        )
        for root, node in _import_roots(path):
            if root in DESTINATION_SDK_ROOTS and root not in exempt:
                rel = path.relative_to(SRC.parent)
                violations.append(f"{rel}:{node.lineno}: imports {root!r}")
    assert not violations, (
        "SPEC 5.5: destination SDKs belong in src/balt/writers/ only "
        "(SOURCE_SDK_EXEMPT carries the ADR 0003 exceptions); offenders:\n  "
        + "\n  ".join(violations)
    )
