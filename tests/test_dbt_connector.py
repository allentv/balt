"""Unit tests for the dbt connector: AGENTS.md's five mandated cases + artifact coverage.

Fixtures are sanitized dbt artifacts written to ``tmp_path`` — no dbt
installation, no network, no credentials. Every case exercises real files
through the same path the connector ships: ``json``/``pathlib`` discovery,
half-open UTC windowing, declared-schema projection, and batching.
"""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.dbt import (
    MODELS_SCHEMA,
    MODELS_SPEC,
    RUNS_SCHEMA,
    RUNS_SPEC,
    DbtConnector,
    DbtSettings,
)
from balt.contracts import ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 0, tzinfo=UTC),
    end=datetime(2026, 1, 1, 1, tzinfo=UTC),
)

#: 2026-01-01T00:30:00Z in epoch seconds — the fixtures' ``created_at``.
EPOCH_0030 = 1767227400.0


def _iso(moment: datetime) -> str:
    """Format an aware datetime the way dbt writes artifact timestamps (UTC, ``Z``)."""
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def make_result(
    unique_id: str,
    completed_at: datetime = datetime(2026, 1, 1, 0, 30, tzinfo=UTC),
    **overrides: Any,
) -> dict[str, Any]:
    """One sanitized ``run_results.json`` entry; overrides inject extras, nulls, or timing."""
    started = completed_at - timedelta(minutes=1)
    result: dict[str, Any] = {
        "unique_id": unique_id,
        "status": "success",
        "thread_id": "Thread-1",
        "execution_time": 1.25,
        "timing": [
            {
                "name": "compile",
                "started_at": _iso(started - timedelta(seconds=30)),
                "completed_at": _iso(started),
            },
            {
                "name": "execute",
                "started_at": _iso(started),
                "completed_at": _iso(completed_at),
            },
        ],
        "message": None,
        "failures": None,
        "compiled": True,
        "relation_name": '"warehouse"."analytics"."orders"',
        "adapter_response": {"code": "CREATE VIEW"},
    }
    result.update(overrides)
    return result


def make_run_results(
    results: list[dict[str, Any]], **metadata_overrides: Any
) -> dict[str, Any]:
    """A sanitized ``run_results.json`` artifact; metadata overrides inject drift or nulls."""
    metadata: dict[str, Any] = {
        "dbt_version": "1.9.0",
        "schema_version": "https://schemas.getdbt.com/dbt/run-results/v6.json",
        "generated_at": "2026-01-01T00:31:00Z",
        "invocation_id": "invocation-0001",
        "env": {},
    }
    metadata.update(metadata_overrides)
    return {
        "metadata": metadata,
        "args": {"which": "run"},
        "elapsed_time": 4.2,
        "results": results,
    }


def make_model(unique_id: str, name: str, **overrides: Any) -> dict[str, Any]:
    """One sanitized manifest node; overrides inject resource types, extras, or nulls."""
    node: dict[str, Any] = {
        "unique_id": unique_id,
        "name": name,
        "resource_type": "model",
        "package_name": "analytics",
        "database": "warehouse",
        "schema": "analytics",
        "alias": name,
        "path": f"{name}.sql",
        "original_file_path": f"models/{name}.sql",
        "config": {"materialized": "view", "tags": ["daily"]},
        "created_at": EPOCH_0030,
        "fqn": ["analytics", name],
        "checksum": {"name": "sha256", "content": "0" * 64},
        "description": "sanitized model description",
    }
    node.update(overrides)
    return node


def make_manifest(
    nodes: dict[str, dict[str, Any]], **metadata_overrides: Any
) -> dict[str, Any]:
    """A sanitized ``manifest.json`` artifact; metadata overrides shift the window field."""
    metadata: dict[str, Any] = {
        "dbt_version": "1.9.0",
        "schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json",
        "generated_at": "2026-01-01T00:31:00Z",
        "invocation_id": "invocation-0001",
        "env": {},
    }
    metadata.update(metadata_overrides)
    return {"metadata": metadata, "nodes": nodes, "sources": {}, "macros": {}}


def write_artifact(root: Path, relative: str, payload: Any) -> Path:
    """Write one JSON artifact beneath ``root``, creating parent directories."""
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def _connector(target: Path) -> DbtConnector:
    return DbtConnector(target_path=str(target))


def _rows(
    connector: DbtConnector, stream: str, window: ExtractWindow = WINDOW
) -> list[dict[str, Any]]:
    return [row for batch in connector.extract(stream, window) for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_DBT_TARGET_PATH", raising=False)


# --- declarations and configuration (1.1-1.3) --------------------------------


def test_streams_declares_runs_and_models_specs() -> None:
    connector = _connector(Path("."))
    assert connector.streams() == (RUNS_SPEC, MODELS_SPEC)
    for spec in (RUNS_SPEC, MODELS_SPEC):
        assert spec.write_mode == "overwrite_partition"
        assert spec.partition_by == ("event_date",)
        assert spec.primary_key
        assert spec.schema.get_field_index("event_date") >= 0
    assert RUNS_SPEC.primary_key == ("invocation_id", "unique_id")
    assert MODELS_SPEC.primary_key == ("unique_id", "generated_at")


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_DBT_TARGET_PATH", "/srv/dbt/target")
    settings = DbtSettings()
    assert settings.target_path == "/srv/dbt/target"
    description = DbtSettings.model_fields["target_path"].description or ""
    assert "BALT_DBT_TARGET_PATH" in description


def test_settings_default_is_target_directory() -> None:
    assert DbtSettings().target_path == "target"


def test_env_target_used_when_constructor_omits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_artifact(tmp_path, "run_results.json", make_run_results([make_result("model_a")]))
    monkeypatch.setenv("BALT_DBT_TARGET_PATH", str(tmp_path))
    rows = _rows(DbtConnector(), "runs")  # no argument: the environment applies
    assert [row["unique_id"] for row in rows] == ["model_a"]


def test_constructor_overrides_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with_artifacts = tmp_path / "with"
    without_artifacts = tmp_path / "without"
    without_artifacts.mkdir()
    write_artifact(
        with_artifacts, "run_results.json", make_run_results([make_result("model_a")])
    )
    monkeypatch.setenv("BALT_DBT_TARGET_PATH", str(without_artifacts))
    # the env directory has no artifacts and would raise; the constructor wins
    rows = _rows(_connector(with_artifacts), "runs")
    assert [row["unique_id"] for row in rows] == ["model_a"]


def test_default_target_directory_used_when_unset(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_artifact(
        tmp_path / "target", "run_results.json", make_run_results([make_result("model_a")])
    )
    monkeypatch.chdir(tmp_path)  # the "target" default resolves against the cwd
    rows = _rows(DbtConnector(), "runs")
    assert [row["unique_id"] for row in rows] == ["model_a"]


def test_missing_target_path_names_environment_variable(tmp_path: Path) -> None:
    connector = DbtConnector(target_path=str(tmp_path / "does-not-exist"))
    with pytest.raises(ValueError, match="BALT_DBT_TARGET_PATH"):
        connector.extract("runs", WINDOW)


def test_missing_run_results_names_artifact_stream_and_env(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError) as excinfo:
        _connector(tmp_path).extract("runs", WINDOW)
    message = str(excinfo.value)
    assert "run_results.json" in message
    assert "runs" in message
    assert "BALT_DBT_TARGET_PATH" in message


def test_missing_manifest_names_artifact_stream_and_env(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError) as excinfo:
        _connector(tmp_path).extract("models", WINDOW)
    message = str(excinfo.value)
    assert "manifest.json" in message
    assert "models" in message
    assert "BALT_DBT_TARGET_PATH" in message


def test_unknown_stream_lists_declared_names(tmp_path: Path) -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector(tmp_path).extract("catalog", WINDOW)
    message = str(excinfo.value)
    assert "'runs'" in message
    assert "'models'" in message


# --- discovery and ordering (2.1) --------------------------------------------


def test_multiple_artifacts_read_in_relative_path_order(tmp_path: Path) -> None:
    write_artifact(
        tmp_path,
        "archive/b/run_results.json",
        make_run_results(
            [make_result("model_b", datetime(2026, 1, 1, 0, 45, tzinfo=UTC))],
            invocation_id="invocation-b",
        ),
    )
    write_artifact(
        tmp_path,
        "archive/a/run_results.json",
        make_run_results(
            [make_result("model_a", datetime(2026, 1, 1, 0, 15, tzinfo=UTC))],
            invocation_id="invocation-a",
        ),
    )
    write_artifact(
        tmp_path,
        "run_results.json",
        make_run_results([make_result("model_root", datetime(2026, 1, 1, 0, 30, tzinfo=UTC))]),
    )
    rows = _rows(_connector(tmp_path), "runs")
    assert [row["invocation_id"] for row in rows] == [
        "invocation-a",
        "invocation-b",
        "invocation-0001",
    ]


def test_rows_within_artifact_ordered_by_primary_key(tmp_path: Path) -> None:
    write_artifact(
        tmp_path,
        "run_results.json",
        make_run_results(
            [
                make_result("model_c", datetime(2026, 1, 1, 0, 33, tzinfo=UTC)),
                make_result("model_a", datetime(2026, 1, 1, 0, 31, tzinfo=UTC)),
                make_result("model_b", datetime(2026, 1, 1, 0, 32, tzinfo=UTC)),
            ]
        ),
    )
    rows = _rows(_connector(tmp_path), "runs")
    assert [row["unique_id"] for row in rows] == ["model_a", "model_b", "model_c"]


def test_non_standard_files_are_never_read(tmp_path: Path) -> None:
    write_artifact(tmp_path, "run_results.json", make_run_results([make_result("model_a")]))
    write_artifact(
        tmp_path, "manifest.json", make_manifest({"m": make_model("model.analytics.a", "a")})
    )
    # a catalog and compiled SQL share the tree: neither is a stream artifact, and
    # the catalog's payload would break both projections if it were ever read
    write_artifact(
        tmp_path,
        "catalog.json",
        {"nodes": {"model.a": "not-a-manifest-node"}, "results": "not-a-list"},
    )
    (tmp_path / "compiled").mkdir()
    (tmp_path / "compiled" / "model_a.sql").write_text("select 1", encoding="utf-8")
    assert [row["unique_id"] for row in _rows(_connector(tmp_path), "runs")] == ["model_a"]
    assert [row["unique_id"] for row in _rows(_connector(tmp_path), "models")] == [
        "model.analytics.a"
    ]


# --- window semantics (2.3) --------------------------------------------------


def test_half_open_window_filters_both_boundaries(tmp_path: Path) -> None:
    boundary = ExtractWindow(
        start=datetime(2026, 1, 1, 10, tzinfo=UTC),
        end=datetime(2026, 1, 1, 12, tzinfo=UTC),
    )
    write_artifact(
        tmp_path,
        "run_results.json",
        make_run_results(
            [
                make_result("model_0959", datetime(2026, 1, 1, 9, 59, tzinfo=UTC)),
                make_result("model_1000", datetime(2026, 1, 1, 10, 0, tzinfo=UTC)),
                make_result("model_1159", datetime(2026, 1, 1, 11, 59, tzinfo=UTC)),
                make_result("model_1200", datetime(2026, 1, 1, 12, 0, tzinfo=UTC)),
            ]
        ),
    )
    rows = _rows(_connector(tmp_path), "runs", boundary)
    assert [row["unique_id"] for row in rows] == ["model_1000", "model_1159"]


def test_result_without_completion_timing_is_excluded(tmp_path: Path) -> None:
    write_artifact(
        tmp_path,
        "run_results.json",
        make_run_results(
            [
                make_result("model_ok"),
                make_result("model_no_timing", timing=[]),
                make_result("model_null_completed", timing=[{"name": "execute", "completed_at": None}]),
                make_result("model_missing_completed", timing=[{"name": "compile"}]),
            ]
        ),
    )
    rows = _rows(_connector(tmp_path), "runs")
    assert [row["unique_id"] for row in rows] == ["model_ok"]


def test_historical_window_is_independent_of_now(tmp_path: Path) -> None:
    past = datetime(2025, 5, 10, 10, 30, tzinfo=UTC)
    write_artifact(tmp_path, "run_results.json", make_run_results([make_result("model_old", past)]))
    inside = ExtractWindow(start=past - timedelta(minutes=30), end=past + timedelta(minutes=30))
    outside = ExtractWindow(start=past + timedelta(hours=1), end=past + timedelta(hours=2))
    assert [row["unique_id"] for row in _rows(_connector(tmp_path), "runs", inside)] == [
        "model_old"
    ]
    assert _rows(_connector(tmp_path), "runs", outside) == []


def test_models_window_selects_whole_manifest_generation(tmp_path: Path) -> None:
    nodes = {
        "model.analytics.orders": make_model("model.analytics.orders", "orders"),
        "model.analytics.customers": make_model("model.analytics.customers", "customers"),
    }
    write_artifact(tmp_path, "manifest.json", make_manifest(nodes))
    later = ExtractWindow(
        start=datetime(2026, 1, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 1, 2, tzinfo=UTC),
    )
    assert len(_rows(_connector(tmp_path), "models")) == 2
    assert _rows(_connector(tmp_path), "models", later) == []


def test_models_manifest_without_generation_time_is_excluded(tmp_path: Path) -> None:
    nodes = {"model.analytics.orders": make_model("model.analytics.orders", "orders")}
    write_artifact(tmp_path, "manifest.json", make_manifest(nodes, generated_at=None))
    assert _rows(_connector(tmp_path), "models") == []


# --- parsing and projection (2.2) --------------------------------------------


def test_non_model_manifest_nodes_are_excluded(tmp_path: Path) -> None:
    nodes = {
        "model.analytics.orders": make_model("model.analytics.orders", "orders"),
        "test.analytics.orders_not_null": make_model(
            "test.analytics.orders_not_null", "orders_not_null", resource_type="test"
        ),
        "seed.analytics.countries": make_model(
            "seed.analytics.countries", "countries", resource_type="seed"
        ),
        "snapshot.analytics.users": make_model(
            "snapshot.analytics.users", "users", resource_type="snapshot"
        ),
    }
    write_artifact(tmp_path, "manifest.json", make_manifest(nodes))
    rows = _rows(_connector(tmp_path), "models")
    assert [row["unique_id"] for row in rows] == ["model.analytics.orders"]


def test_timestamps_parse_to_aware_utc(tmp_path: Path) -> None:
    write_artifact(tmp_path, "run_results.json", make_run_results([make_result("model_a")]))
    write_artifact(
        tmp_path, "manifest.json", make_manifest({"m": make_model("model.analytics.a", "a")})
    )
    run_row = _rows(_connector(tmp_path), "runs")[0]
    assert run_row["started_at"] == datetime(2026, 1, 1, 0, 28, 30, tzinfo=UTC)
    assert run_row["completed_at"] == datetime(2026, 1, 1, 0, 30, tzinfo=UTC)
    assert run_row["generated_at"] == datetime(2026, 1, 1, 0, 31, tzinfo=UTC)
    assert run_row["event_date"] == run_row["completed_at"].date()
    model_row = _rows(_connector(tmp_path), "models")[0]
    assert model_row["generated_at"] == datetime(2026, 1, 1, 0, 31, tzinfo=UTC)
    assert model_row["event_date"] == model_row["generated_at"].date()


def test_naive_artifact_timestamp_is_interpreted_as_utc(tmp_path: Path) -> None:
    naive = [
        {
            **make_result("model_naive"),
            "timing": [{"name": "execute", "completed_at": "2026-01-01T00:45:00"}],
        }
    ]
    write_artifact(tmp_path, "run_results.json", make_run_results(naive))
    row = _rows(_connector(tmp_path), "runs")[0]
    assert row["completed_at"] == datetime(2026, 1, 1, 0, 45, tzinfo=UTC)
    assert row["started_at"] is None  # no first timing step carries one


def test_created_at_epoch_seconds_convert_to_utc(tmp_path: Path) -> None:
    write_artifact(
        tmp_path, "manifest.json", make_manifest({"m": make_model("model.analytics.a", "a")})
    )
    row = _rows(_connector(tmp_path), "models")[0]
    assert row["created_at"] == datetime(2026, 1, 1, 0, 30, tzinfo=UTC)


def test_null_nullable_columns_are_accepted(tmp_path: Path) -> None:
    write_artifact(
        tmp_path,
        "run_results.json",
        make_run_results(
            [
                make_result(
                    "model_a",
                    message=None,
                    failures=3,
                    compiled=None,
                    relation_name=None,
                )
            ]
        ),
    )
    write_artifact(
        tmp_path,
        "manifest.json",
        make_manifest({"m": make_model("model.analytics.a", "a", database=None)}),
    )
    run_row = _rows(_connector(tmp_path), "runs")[0]
    assert run_row["message"] is None
    assert run_row["failures"] == 3
    assert run_row["compiled"] is None
    assert run_row["relation_name"] is None
    assert _rows(_connector(tmp_path), "models")[0]["database"] is None


def test_null_non_nullable_column_raises(tmp_path: Path) -> None:
    write_artifact(
        tmp_path, "run_results.json", make_run_results([make_result("model_a", status=None)])
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="stream 'runs'.*status"):
        for batch in _connector(tmp_path).extract("runs", WINDOW):
            emitted.append(batch)
    assert emitted == []


# --- drift validation and failure translation (2.3, 2.4) ---------------------


def test_malformed_artifact_names_file_and_chains_decode_error(tmp_path: Path) -> None:
    (tmp_path / "run_results.json").write_text('{"metadata": ', encoding="utf-8")
    with pytest.raises(ValueError) as excinfo:
        _connector(tmp_path).extract("runs", WINDOW)
    assert "run_results.json" in str(excinfo.value)
    assert isinstance(excinfo.value.__cause__, json.JSONDecodeError)


def test_missing_declared_run_column_raises_with_zero_batches(tmp_path: Path) -> None:
    result = make_result("model_a")
    del result["thread_id"]
    write_artifact(tmp_path, "run_results.json", make_run_results([result]))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="stream 'runs'.*'thread_id'"):
        for batch in _connector(tmp_path).extract("runs", WINDOW):
            emitted.append(batch)
    assert emitted == []


def test_missing_declared_model_column_raises_with_zero_batches(tmp_path: Path) -> None:
    node = make_model("model.analytics.a", "a")
    del node["alias"]
    write_artifact(tmp_path, "manifest.json", make_manifest({"m": node}))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="stream 'models'.*'alias'"):
        for batch in _connector(tmp_path).extract("models", WINDOW):
            emitted.append(batch)
    assert emitted == []


def test_batching_slices_at_batch_rows(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    results = [make_result(f"model_{index:02d}") for index in range(5)]
    write_artifact(tmp_path, "run_results.json", make_run_results(results))
    monkeypatch.setattr("balt.connectors.dbt.connector._BATCH_ROWS", 2)
    batches = list(_connector(tmp_path).extract("runs", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    assert all(batch.schema.equals(RUNS_SCHEMA, check_metadata=False) for batch in batches)


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") -----


def _populate(tmp_path: Path) -> None:
    """Artifacts with two in-window rows per stream (plus out-of-window records)."""
    write_artifact(
        tmp_path,
        "run_results.json",
        make_run_results(
            [
                make_result("model_a", datetime(2026, 1, 1, 0, 15, tzinfo=UTC)),
                make_result("model_b", datetime(2026, 1, 1, 0, 45, tzinfo=UTC)),
                make_result("model_late", datetime(2026, 1, 1, 2, 0, tzinfo=UTC)),
            ]
        ),
    )
    write_artifact(
        tmp_path,
        "manifest.json",
        make_manifest(
            {
                "model.analytics.orders": make_model("model.analytics.orders", "orders"),
                "model.analytics.customers": make_model(
                    "model.analytics.customers", "customers"
                ),
            },
            generated_at="2026-01-01T02:01:00Z",  # outside WINDOW: whole generation excluded
        ),
    )
    # A second manifest generation inside the window carries both model rows.
    write_artifact(
        tmp_path,
        "archive/2026-01-01T0031/manifest.json",
        make_manifest(
            {
                "model.analytics.orders": make_model("model.analytics.orders", "orders"),
                "model.analytics.customers": make_model(
                    "model.analytics.customers", "customers"
                ),
            }
        ),
    )


def test_1_populated_window_matches_spec(tmp_path: Path) -> None:
    _populate(tmp_path)
    counts = assert_connector_contract(_connector(tmp_path), WINDOW)
    assert counts == {"runs": 2, "models": 2}


def test_2_empty_window_yields_valid_zero_row_stream(tmp_path: Path) -> None:
    write_artifact(
        tmp_path,
        "run_results.json",
        make_run_results([make_result("model_a", datetime(2026, 1, 1, 2, 0, tzinfo=UTC))]),
    )
    write_artifact(
        tmp_path,
        "manifest.json",
        make_manifest(
            {"m": make_model("model.analytics.a", "a")},
            generated_at="2026-01-01T02:01:00Z",
        ),
    )
    counts = assert_connector_contract(_connector(tmp_path), WINDOW)
    assert counts == {"runs": 0, "models": 0}


def test_3_idempotent_rerun_emits_identical_batches(tmp_path: Path) -> None:
    _populate(tmp_path)
    connector = _connector(tmp_path)
    for stream in ("runs", "models"):
        first = list(connector.extract(stream, WINDOW))
        second = list(connector.extract(stream, WINDOW))
        assert pa.Table.from_batches(first).equals(pa.Table.from_batches(second))


def test_4_error_handling_emits_zero_batches(tmp_path: Path) -> None:
    empty = tmp_path / "empty"
    broken = tmp_path / "broken"
    empty.mkdir()
    broken.mkdir()
    (broken / "run_results.json").write_text('{"metadata": ', encoding="utf-8")
    cases: list[tuple[DbtConnector, str, type[Exception], str]] = [
        (
            DbtConnector(target_path=str(tmp_path / "absent")),
            "runs",
            ValueError,
            "BALT_DBT_TARGET_PATH",
        ),
        (DbtConnector(target_path=str(empty)), "runs", FileNotFoundError, "run_results.json"),
        (DbtConnector(target_path=str(empty)), "models", FileNotFoundError, "manifest.json"),
        (DbtConnector(target_path=str(broken)), "runs", ValueError, "run_results.json"),
    ]
    for connector, stream, error, needle in cases:
        emitted: list[pa.RecordBatch] = []
        with pytest.raises(error) as excinfo:
            for batch in connector.extract(stream, WINDOW):
                emitted.append(batch)
        assert emitted == []
        assert needle in str(excinfo.value)


def test_5_schema_drift_added_fields_leave_stream_unchanged(tmp_path: Path) -> None:
    result = make_result("model_a", adapter_response={"code": "CREATE VIEW", "rows_affected": 0})
    node = make_model(
        "model.analytics.a",
        "a",
        tags=["hourly"],
        group="analytics",
        meta={"owner": "data@example.com"},
    )
    write_artifact(tmp_path, "run_results.json", make_run_results([result]))
    write_artifact(tmp_path, "manifest.json", make_manifest({"m": node}))
    counts = assert_connector_contract(_connector(tmp_path), WINDOW)
    assert counts == {"runs": 1, "models": 1}
    run_row = _rows(_connector(tmp_path), "runs")[0]
    model_row = _rows(_connector(tmp_path), "models")[0]
    assert set(run_row) == set(RUNS_SCHEMA.names)
    assert set(model_row) == set(MODELS_SCHEMA.names)


def test_5_schema_drift_missing_declared_column_raises_zero_batches(tmp_path: Path) -> None:
    result = make_result("model_a")
    del result["execution_time"]
    write_artifact(tmp_path, "run_results.json", make_run_results([result]))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="stream 'runs'.*'execution_time'"):
        for batch in _connector(tmp_path).extract("runs", WINDOW):
            emitted.append(batch)
    assert emitted == []


# --- spec-level guarantees ----------------------------------------------------


def test_undeclared_stream_and_spec_types_are_stable() -> None:
    assert isinstance(RUNS_SPEC, StreamSpec)
    assert isinstance(MODELS_SPEC, StreamSpec)
    assert RUNS_SCHEMA.names == [
        "invocation_id",
        "unique_id",
        "status",
        "thread_id",
        "execution_time",
        "started_at",
        "completed_at",
        "message",
        "failures",
        "compiled",
        "relation_name",
        "dbt_version",
        "generated_at",
        "event_date",
    ]
    assert MODELS_SCHEMA.names == [
        "unique_id",
        "name",
        "package_name",
        "database",
        "schema",
        "alias",
        "path",
        "original_file_path",
        "materialized",
        "created_at",
        "generated_at",
        "event_date",
    ]
