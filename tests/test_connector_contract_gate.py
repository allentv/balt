"""Contract gate: every connector shipped under ``src/balt`` passes the harness.

Discovery is structural per SPEC 2.1 — any class *defined* under ``balt``
(excluding ``balt.writers``, which is never a connector) that declares callable
``streams()`` and ``extract()`` is treated as a connector implementation.
Imports are kept out of it: a re-exported class is attributed to its defining
module, so each connector is collected exactly once regardless of where it
lives in the package.

Each discovered connector is built with no arguments — or, when it takes
constructor configuration, through its contract-case module under
``tests/contract_cases/`` (one module per connector source package, declaring
``CONNECTOR_NAME`` and ``factory``; the gate discovers them automatically), and
validated with ``assert_connector_contract`` against a canonical UTC window.
This gate proves no shipped connector can dodge the harness; the per-connector
five-case suite (mocked drivers/CLI, idempotent rerun, error paths, schema
drift) remains the behavior-level check in each connector's own test module.
"""

import importlib
import importlib.util
import inspect
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import pytest

import balt
from balt.contracts import Connector, ExtractWindow
from balt.testing import assert_connector_contract

CANONICAL_WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 0, tzinfo=UTC),
    end=datetime(2026, 1, 1, 1, tzinfo=UTC),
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


def _load_contract_cases() -> dict[str, tuple[Callable[[pytest.MonkeyPatch], Connector], Path]]:
    """Contract-case factories by connector class name, from ``tests/contract_cases/*.py``.

    A module counts as a contract case only when it declares both
    ``CONNECTOR_NAME`` (the connector's exact class name) and ``factory``.
    Two modules claiming the same connector is a registration bug and fails
    here, at collection time, naming both files.
    """
    cases: dict[str, tuple[Callable[[pytest.MonkeyPatch], Connector], Path]] = {}
    for path in sorted((Path(__file__).parent / "contract_cases").glob("*.py")):
        spec = importlib.util.spec_from_file_location(f"_contract_case.{path.stem}", path)
        assert spec is not None and spec.loader is not None, f"no import loader for {path}"
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        name: object = getattr(module, "CONNECTOR_NAME", None)
        factory: object = getattr(module, "factory", None)
        if not isinstance(name, str) or not callable(factory):
            continue  # not a contract-case module (helper or partial file)
        if name in cases:
            pytest.fail(
                f"duplicate contract case for {name}: {cases[name][1]} and {path} both "
                f"declare it; keep exactly one tests/contract_cases module per connector"
            )
        cases[name] = (cast(Callable[[pytest.MonkeyPatch], Connector], factory), path)
    return cases


_CONTRACT_CASES = _load_contract_cases()


def _instantiate(cls: type, monkeypatch: pytest.MonkeyPatch) -> Connector:
    case = _CONTRACT_CASES.get(cls.__name__)
    if case is not None:
        return case[0](monkeypatch)
    try:
        return cast(Connector, cls())
    except TypeError as exc:
        parts = cls.__module__.split(".")
        package = parts[2] if len(parts) > 2 else parts[-1]
        pytest.fail(
            f"{cls.__module__}.{cls.__name__} must be constructible with no arguments "
            f"or add a contract case at tests/contract_cases/{package}.py declaring "
            f"CONNECTOR_NAME = {cls.__name__!r} and factory(monkeypatch) (pass "
            f"credentials via the environment): {exc}"
        )


@pytest.mark.parametrize("connector_cls", _PARAMS)
def test_connector_passes_contract_gate(
    connector_cls: type | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    if connector_cls is None:
        pytest.skip("no connector classes under src/balt yet")  # carries the skip mark
    connector = _instantiate(connector_cls, monkeypatch)
    name = getattr(connector, "name", None)
    assert isinstance(name, str) and name, (
        f"{connector_cls.__name__} must declare a non-empty str name"
    )
    assert_connector_contract(connector, CANONICAL_WINDOW)
