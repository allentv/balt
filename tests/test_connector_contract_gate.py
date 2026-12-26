"""Contract gate: every connector shipped under ``src/balt`` passes the harness.

Discovery is structural per SPEC 2.1 — any class *defined* under ``balt``
(excluding ``balt.writers``, which is never a connector) that declares callable
``streams()`` and ``extract()`` is treated as a connector implementation.
Imports are kept out of it: a re-exported class is attributed to its defining
module, so each connector is collected exactly once regardless of where it
lives in the package.

Each discovered connector is constructed with no arguments (credentials and
overrides come from the environment, per AGENTS.md) and validated with
``assert_connector_contract`` against a canonical UTC window. This gate proves
no shipped connector can dodge the harness; the per-connector four-case suite
(mocked subprocess/HTTP, idempotent rerun, error paths) remains the
behavior-level check in each connector's own test module.
"""

import importlib
import inspect
from datetime import datetime, timezone
from pathlib import Path
from typing import cast

import pytest

import balt
from balt.contracts import Connector, ExtractWindow
from balt.testing import assert_connector_contract

CANONICAL_WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 0, tzinfo=timezone.utc),
    end=datetime(2026, 1, 1, 1, tzinfo=timezone.utc),
)


def _shipped_module_names() -> list[str]:
    """Module dotted-names for every ``.py`` file shipped inside ``balt``."""
    assert balt.__file__ is not None  # package always has a file
    root = Path(balt.__file__).parent
    names: list[str] = []
    for path in sorted(root.rglob("*.py")):
        parts = path.relative_to(root).with_suffix("").parts
        if parts and parts[-1] == "__init__":
            parts = parts[:-1]
        names.append("balt." + ".".join(parts) if parts else "balt")
    return names


def _discover_connectors() -> list[type]:
    """Connector classes defined anywhere under ``balt`` (structural SPEC 2.1)."""
    connectors: list[type] = []
    for module_name in _shipped_module_names():
        if module_name.startswith("balt.writers"):
            continue  # destination SDKs live there; writers are not connectors
        module = importlib.import_module(module_name)
        for _attr, candidate in inspect.getmembers(module, inspect.isclass):
            if not isinstance(candidate, type):
                continue
            if candidate.__module__ != module_name or getattr(candidate, "_is_protocol", False):
                continue  # re-exports and protocols are not implementations
            if callable(getattr(candidate, "streams", None)) and callable(
                getattr(candidate, "extract", None)
            ):
                connectors.append(candidate)
    return connectors


_CONNECTORS = _discover_connectors()
_PARAMS = (
    [pytest.param(cls, id=cls.__name__) for cls in _CONNECTORS]
    if _CONNECTORS
    else [
        pytest.param(None, marks=pytest.mark.skip(reason="no connector classes under src/balt yet"))
    ]
)


def _instantiate(cls: type) -> Connector:
    try:
        return cast(Connector, cls())
    except TypeError as exc:
        pytest.fail(
            f"{cls.__module__}.{cls.__name__} must be constructible with no arguments "
            f"for the contract gate (pass credentials via the environment): {exc}"
        )


@pytest.mark.parametrize("connector_cls", _PARAMS)
def test_connector_passes_contract_gate(connector_cls: type | None) -> None:
    if connector_cls is None:
        pytest.skip("no connector classes under src/balt yet")  # carries the skip mark
    connector = _instantiate(connector_cls)
    name = getattr(connector, "name", None)
    assert isinstance(name, str) and name, (
        f"{connector_cls.__name__} must declare a non-empty str name"
    )
    assert_connector_contract(connector, CANONICAL_WINDOW)
