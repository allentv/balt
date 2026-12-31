"""Contract case for DbtConnector."""

import json
import tempfile
from pathlib import Path

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "DbtConnector"

#: One module-level temp dir keeps the artifact fixtures alive for the whole
#: pytest session (the gate extracts right after the factory returns) and
#: cleans up at interpreter exit.
_ARTIFACT_DIR: tempfile.TemporaryDirectory[str] | None = None


def _artifact_dir() -> str:
    global _ARTIFACT_DIR
    holder = _ARTIFACT_DIR
    if holder is None:
        holder = tempfile.TemporaryDirectory(prefix="balt-dbt-contract-")
        _ARTIFACT_DIR = holder
    return holder.name


def _run_results() -> dict[str, object]:
    """One run_results.json result completed inside the canonical window."""
    return {
        "metadata": {
            "dbt_version": "1.9.0",
            "schema_version": "https://schemas.getdbt.com/dbt/run-results/v6.json",
            "generated_at": "2026-01-01T00:31:00Z",
            "invocation_id": "gate-invocation",
            "env": {},
        },
        "args": {"which": "run"},
        "elapsed_time": 1.0,
        "results": [
            {
                "unique_id": "model.gateway.orders",
                "status": "success",
                "thread_id": "Thread-1",
                "execution_time": 0.5,
                "timing": [
                    {
                        "name": "compile",
                        "started_at": "2026-01-01T00:29:00Z",
                        "completed_at": "2026-01-01T00:29:30Z",
                    },
                    {
                        "name": "execute",
                        "started_at": "2026-01-01T00:29:30Z",
                        "completed_at": "2026-01-01T00:30:00Z",
                    },
                ],
                "message": None,
                "failures": None,
                "compiled": True,
                "relation_name": '"warehouse"."analytics"."orders"',
            }
        ],
    }


def _manifest() -> dict[str, object]:
    """One manifest model node whose artifact generation sits in the canonical window."""
    return {
        "metadata": {
            "dbt_version": "1.9.0",
            "schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json",
            "generated_at": "2026-01-01T00:31:00Z",
            "invocation_id": "gate-invocation",
            "env": {},
        },
        "nodes": {
            "model.gateway.orders": {
                "unique_id": "model.gateway.orders",
                "name": "orders",
                "resource_type": "model",
                "package_name": "gateway",
                "database": "warehouse",
                "schema": "analytics",
                "alias": "orders",
                "path": "orders.sql",
                "original_file_path": "models/orders.sql",
                "config": {"materialized": "table"},
                "created_at": 1767227400.0,  # 2026-01-01T00:30:00Z
            }
        },
        "sources": {},
        "macros": {},
    }


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured DbtConnector: one spec-exact row per stream in a temp target dir."""
    from balt.connectors.dbt import DbtConnector

    target = Path(_artifact_dir())
    (target / "run_results.json").write_text(json.dumps(_run_results()), encoding="utf-8")
    (target / "manifest.json").write_text(json.dumps(_manifest()), encoding="utf-8")
    monkeypatch.delenv("BALT_DBT_TARGET_PATH", raising=False)
    return DbtConnector(target_path=str(target))
