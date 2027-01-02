#!/usr/bin/env python3
"""Regenerate ``docs/connectors/catalog.md`` from the shipped connectors.

Run from the repository root:

    .venv/bin/python website/scripts/generate_connectors.py

Data sources:

1. Streams and connector names: the contract gate's own ``_discover_connectors``
   and ``_instantiate`` helpers (tests/test_connector_contract_gate.py), which
   handle config-driven stream specs through their contract cases.
2. Extras: an AST scan of each connector package (imports plus string arguments
   to ``importlib.import_module``) mapped through import markers, overridden by
   ``pyproject.toml [project.optional-dependencies]`` when the directory name
   with ``_`` replaced by ``-`` names an extra.
3. Display titles: the connector README's ``# <Title> connector`` heading.
4. Categories: the root README's ``## Supported sources`` table.

Output is deterministic: consecutive runs produce byte-identical files.
"""

from __future__ import annotations

import ast
import importlib.util
import re
import sys
import tomllib
from dataclasses import dataclass
from html import escape
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
GATE_PATH = REPO_ROOT / "tests" / "test_connector_contract_gate.py"
CONNECTORS_DIR = REPO_ROOT / "src" / "balt" / "connectors"
README_PATH = REPO_ROOT / "README.md"
SUPPORT_PATH = REPO_ROOT / "docs" / "support.md"
OUTPUT_PATH = REPO_ROOT / "docs" / "connectors" / "catalog.md"

# Drift guards. EXPECTED_STREAMS is the sum of connector.streams() over every
# instantiated connector: 133 schemas declared in connector source, plus one
# contract-case-supplied stream for each of the 22 config-driven connectors,
# plus linkedin_ads' second spec sharing a schema (133 + 22 + 1 = 156).
EXPECTED_CONNECTORS = 89
EXPECTED_STREAMS = 156
EXPECTED_WITH_EXTRA = 25
EXPECTED_STDLIB_ONLY = 64
# Verified-tier sources parsed from docs/support.md — bump on every promotion
# (support.md and this guard change in the same edit).
EXPECTED_VERIFIED_SOURCES = 5

# Top-module import markers -> install extra. Only consulted when the connector
# directory itself does not name an extra (e.g. redshift imports psycopg but
# resolves to the `redshift` extra, not `postgres`).
IMPORT_MARKER_EXTRAS = {
    "psycopg": "postgres",
    "pymysql": "mysql",
    "pytds": "sqlserver",
    "google.cloud.bigquery": "bigquery",
    "neo4j": "neo4j",
    "valkey": "valkey",
    "paramiko": "sftp",
    "algoliasearch": "algolia",
    "boto3": "aws",
    "redis": "redis",
    "pika": "rabbitmq",
    "qdrant_client": "qdrant",
    "pinecone": "pinecone",
    "confluent_kafka": "kafka",
    "google.cloud.pubsub": "google-pubsub",
    "snowflake.connector": "snowflake",
    "jwt": "app-store-connect",
    "clickhouse_connect": "clickhouse",
    "elasticsearch": "elasticsearch",
    "chromadb": "chromadb",
    "azure.storage": "azure-blob-storage",
    "google.cloud.storage": "google-cloud-storage",
    "pyiceberg": "iceberg",
}

TITLE_RE = re.compile(r"^#\s+(.+?)\s+connector\s*$", re.IGNORECASE)
README_BASE = "https://github.com/allentv/balt/tree/main/src/balt/connectors"


@dataclass(frozen=True)
class ConnectorRow:
    title: str
    directory: str
    streams: tuple[str, ...]
    extra: str | None


def _load_gate() -> object:
    """Load the contract gate module with its helpers intact."""
    spec = importlib.util.spec_from_file_location("_balt_contract_gate", GATE_PATH)
    assert spec is not None and spec.loader is not None, f"no import loader for {GATE_PATH}"
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _runtime_streams(gate: object) -> list[tuple[str, tuple[str, ...], str]]:
    """Per-connector (directory, stream names, connector name) via the gate."""
    rows: list[tuple[str, tuple[str, ...], str]] = []
    for cls in gate._discover_connectors():
        parts = cls.__module__.split(".")
        assert (
            len(parts) >= 3 and parts[:2] == ["balt", "connectors"]
        ), f"{cls.__module__}.{cls.__name__} is not a balt.connectors submodule"
        monkeypatch = pytest.MonkeyPatch()
        try:
            connector = gate._instantiate(cls, monkeypatch)
            name = getattr(connector, "name", None)
            assert isinstance(name, str) and name, f"{cls.__name__} has no non-empty name"
            streams = tuple(spec.name for spec in connector.streams())
        finally:
            monkeypatch.undo()
        rows.append((parts[2], streams, name))
    assert len({row[0] for row in rows}) == len(rows), "two connector classes share one directory"
    assert len({row[2] for row in rows}) == len(rows), "duplicate connector.name"
    return rows


def _imported_modules(directory: Path) -> set[str]:
    """Imported module names from every ``.py`` file in a connector package."""
    names: set[str] = set()
    for path in sorted(directory.glob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                names.update(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                names.add(node.module)
            elif (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "import_module"
            ):
                for arg in node.args:
                    if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                        names.add(arg.value)
    return names


def _extra_for(directory: str, optional_dependencies: set[str]) -> str | None:
    """Resolve the install extra for one connector directory."""
    override = directory.replace("_", "-")
    if override in optional_dependencies:
        return override
    matched = {
        extra
        for module in _imported_modules(CONNECTORS_DIR / directory)
        for marker, extra in IMPORT_MARKER_EXTRAS.items()
        if module == marker or module.startswith(marker + ".")
    }
    assert len(matched) <= 1, f"{directory}: ambiguous marker extras {sorted(matched)}"
    extra = matched.pop() if matched else None
    assert extra is None or extra in optional_dependencies, (
        f"{directory}: marker resolved to {extra!r}, which is not a "
        "[project.optional-dependencies] key"
    )
    return extra


def _display_title(directory: str) -> str:
    """First ``# <Title> connector`` heading in the connector README."""
    readme = CONNECTORS_DIR / directory / "README.md"
    for line in readme.read_text(encoding="utf-8").splitlines():
        match = TITLE_RE.match(line)
        if match:
            return match.group(1).strip()
    raise AssertionError(f"{readme}: no '# <Title> connector' heading")


def _category_table() -> tuple[list[str], dict[str, str]]:
    """(category order, case-folded display title -> category) from README."""
    text = README_PATH.read_text(encoding="utf-8")
    heading = re.search(r"^## Supported sources\s*$", text, re.MULTILINE)
    assert heading is not None, "README.md has no '## Supported sources' section"
    order: list[str] = []
    mapping: dict[str, str] = {}
    for line in text[heading.end() :].splitlines():
        if line.startswith("### "):
            break  # next section reached
        if not line.startswith("|"):
            continue
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if len(cells) != 2 or set(cells[0]) <= set("-: "):
            continue
        if cells[0] == "Category":
            continue  # table header
        category, names = cells[0], [name.strip() for name in cells[1].split(",")]
        order.append(category)
        for name in names:
            key = name.casefold()
            assert key not in mapping, f"README table entry {name!r} listed twice"
            mapping[key] = category
    assert len(mapping) == EXPECTED_CONNECTORS, (
        f"README table has {len(mapping)} connectors, expected {EXPECTED_CONNECTORS}"
    )
    return order, mapping


def _verified_source_dirs() -> set[str]:
    """Connector directories listed under the Verified tier in docs/support.md.

    The support policy is the single source of truth for the badge: a
    promotion edits support.md, and regenerating the catalog picks it up.
    """
    lines = SUPPORT_PATH.read_text(encoding="utf-8").splitlines()
    start = next(
        (i for i, line in enumerate(lines) if line.startswith("- sources:")),
        None,
    )
    assert start is not None, "docs/support.md has no '- sources:' line under Verified"
    blob = lines[start].removeprefix("- sources:")
    for line in lines[start + 1 :]:  # tolerate wrapped list items
        if not line.strip() or line.lstrip().startswith("- "):
            break
        blob += " " + line.strip()
    directories = {
        name.strip().casefold().replace("-", "_").replace(" ", "_")
        for name in blob.split(",")
        if name.strip()
    }
    assert len(directories) == EXPECTED_VERIFIED_SOURCES, (
        f"support.md lists {len(directories)} Verified sources, "
        f"expected {EXPECTED_VERIFIED_SOURCES}: {sorted(directories)}"
    )
    for directory in directories:
        assert (CONNECTORS_DIR / directory).is_dir(), (
            f"Verified source {directory!r} has no connector directory"
        )
    return directories


def _category_for(title: str, mapping: dict[str, str]) -> str:
    """Map a display title to its README category, or fail loudly."""
    key = title.casefold()
    if key in mapping:
        return mapping[key]
    # Tolerate a shortened title (e.g. "Azure Blob" vs "Azure Blob Storage"):
    # exactly one table entry may extend the title by whole words.
    tokens = key.split()
    candidates = [
        name
        for name in mapping
        if len(name.split()) > len(tokens) and name.split()[: len(tokens)] == tokens
    ]
    assert len(candidates) == 1, (
        f"display title {title!r} matches {len(candidates)} README categories "
        f"({[mapping[c] for c in candidates] or 'none'}); expected exactly one"
    )
    return mapping[candidates[0]]


def main() -> None:
    optional_dependencies = set(
        tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"][
            "optional-dependencies"
        ]
    )
    gate = _load_gate()
    runtime_rows = _runtime_streams(gate)
    category_order, category_mapping = _category_table()
    verified_dirs = _verified_source_dirs()

    rows: list[ConnectorRow] = []
    for directory, streams, _name in runtime_rows:
        rows.append(
            ConnectorRow(
                title=_display_title(directory),
                directory=directory,
                streams=streams,
                extra=_extra_for(directory, optional_dependencies),
            )
        )

    by_category: dict[str, list[ConnectorRow]] = {name: [] for name in category_order}
    for row in rows:
        by_category[_category_for(row.title, category_mapping)].append(row)
    for name, entries in by_category.items():
        assert entries, f"category {name!r} has no connectors"
    for name in category_order:
        by_category[name].sort(key=lambda row: (row.title.casefold(), row.title))

    connector_total = len(rows)
    stream_total = sum(len(row.streams) for row in rows)
    with_extra = sum(row.extra is not None for row in rows)
    stdlib_only = connector_total - with_extra
    totals = (connector_total, stream_total, with_extra, stdlib_only)
    print(
        f"connectors={connector_total} streams={stream_total} "
        f"with_extra={with_extra} stdlib_only={stdlib_only}"
    )
    assert totals == (
        EXPECTED_CONNECTORS,
        EXPECTED_STREAMS,
        EXPECTED_WITH_EXTRA,
        EXPECTED_STDLIB_ONLY,
    ), f"catalog totals drifted: {totals}"

    lines = [
        "---",
        "title: Connector catalog",
        "sidebar_label: Catalog",
        "description: Every shipped balt connector with its streams, install extra, tier, and README.",
        "---",
        "",
        "# Connector catalog",
        "",
        "<!-- GENERATED by website/scripts/generate_connectors.py — do not edit by hand -->",
        "",
        f"{connector_total} connectors expose {stream_total} streams; {with_extra} require an "
        f"install extra and {stdlib_only} run on the standard-library HTTP transport alone.",
        "",
        "**Tier** — Verified: the load path runs end to end in CI's integration job; "
        "Standard: contract gate plus unit suite. See the "
        "[support & stability policy](/docs/support).",
        "",
    ]
    for category in category_order:
        lines += [
            f"## {category}",
            "",
            '<table class="catalog">',
            "<thead><tr><th>Connector</th><th>Streams</th><th>Extra</th>"
            "<th>Tier</th><th>README</th></tr></thead>",
            "<tbody>",
        ]
        for row in by_category[category]:
            streams = escape(", ".join(row.streams))
            extra = (
                f'<code class="pkg">balt-etl[{row.extra}]</code>'
                if row.extra
                else "—"
            )
            tier = "Verified" if row.directory in verified_dirs else "Standard"
            readme = (
                f'<a href="{README_BASE}/{row.directory}/README.md">'
                f"{row.directory} README</a>"
            )
            lines.append(
                f'<tr><td data-label="Connector">{escape(row.title)}</td>'
                f'<td data-label="Streams">{streams}</td>'
                f'<td data-label="Extra">{extra}</td>'
                f'<td data-label="Tier">{tier}</td>'
                f'<td data-label="README">{readme}</td></tr>'
            )
        lines += ["</tbody>", "</table>", ""]

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT_PATH.write_text("\n".join(lines).rstrip("\n") + "\n", encoding="utf-8")
    print(f"wrote {OUTPUT_PATH.relative_to(REPO_ROOT)}")


if __name__ == "__main__":
    sys.exit(main())
