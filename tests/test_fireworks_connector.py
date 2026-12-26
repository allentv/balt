"""Unit tests for the Fireworks connector: checklist cases + drift scenarios.

HTTP is fully mocked: the fake transport records every request and replays
sanitized inline JSON payloads (optionally clipped to the requested sub-window
like the real API), so no network or real credentials are involved.
"""

import json
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import parse_qs, urlparse

import pyarrow as pa
import pytest
from pydantic import ValidationError

from balt.connectors.fireworks import (
    DEDICATED_USAGE_SPEC,
    SERVERLESS_USAGE_SPEC,
    TRAINING_USAGE_SPEC,
    FireworksConnector,
    FireworksSettings,
)
from balt.contracts import ExtractWindow, as_batch_reader
from balt.testing import assert_connector_contract

UTC = timezone.utc

API_KEY_ENV = "BALT_FIREWORKS_API_KEY"
ACCOUNT_ID_ENV = "BALT_FIREWORKS_ACCOUNT_ID"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 3, tzinfo=UTC),
)

WINDOW_45_DAYS = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 2, 15, tzinfo=UTC),
)

_SERVERLESS_DAY1 = {
    "startTime": "2026-01-01T00:00:00Z",
    "endTime": "2026-01-02T00:00:00Z",
    "group": {
        "model_name": "llama-v3-70b",
        "api_key_id": "key-alpha",
        "user_id": "u-ignored",
    },
    "promptTokens": "1200",
    "completionTokens": "340",
    "cachedPromptTokens": "200",
    "uncachedPromptTokens": "1000",
    "costNanoUsd": 1234.5,
    "usageType": "SERVERLESS",
    "apiKeyId": "deprecated-ignored",
    "annotations": {"team": "ml"},
}

_SERVERLESS_DAY2 = {
    "startTime": "2026-01-02T00:00:00Z",
    "endTime": "2026-01-03T00:00:00Z",
    "group": {"model_name": "qwen-2.5-72b", "api_key_id": "key-beta"},
    "promptTokens": "5000",
    "completionTokens": "1500",
    "cachedPromptTokens": "0",
    "uncachedPromptTokens": "5000",
    "costNanoUsd": 99.25,
    "usageType": "SERVERLESS",
}

_DEDICATED_DAY1 = {
    "startTime": "2026-01-01T00:00:00Z",
    "endTime": "2026-01-02T00:00:00Z",
    "group": {
        "deployment_name": "embed-prod",
        "accelerator_type": "NVIDIA_A100_80GB",
    },
    "baseModel": "bge-large-en",
    "acceleratorSeconds": "86400",
    "deploymentId": "dep-ignored",
    "placement": "US",
    "usageType": "DEDICATED_DEPLOYMENT",
}

_TRAINING_DAY2: dict[str, Any] = {
    "startTime": "2026-01-02T00:00:00Z",
    "endTime": "2026-01-03T00:00:00Z",
    "group": {
        "job_id": "ft-job-7",
        "training_session_id": "sess-7",
        "job_type": "sft",
        "base_model": "llama-v3-8b",
    },
    "usageType": "SUPERVISED_FINE_TUNING_USAGE",
    "tokens": "1500000",
    "acceleratorSeconds": "0",
    "jobId": "ft-job-7",
    "annotations": {},
}


def contract_payloads() -> dict[str, dict[str, Any]]:
    """Sanitized billing-usage responses for all three streams."""
    return {
        "SERVERLESS": {"serverlessCosts": [_SERVERLESS_DAY1, _SERVERLESS_DAY2]},
        "DEDICATED_DEPLOYMENT": {"dedicatedCosts": [_DEDICATED_DAY1]},
        "TRAINING": {"trainingCosts": [_TRAINING_DAY2]},
    }


class _FakeTransport:
    """Canned transport recorded per request, routed by the ``usageType`` param.

    With ``filter_buckets`` (the default) buckets outside ``[startTime,
    endTime)`` are dropped like the real API; disable it to simulate boundary
    leaks the connector's client-side filter must catch.
    """

    def __init__(
        self,
        payloads: dict[str, dict[str, Any]] | None = None,
        *,
        status: int = 200,
        raw_body: bytes | None = None,
        error: Exception | None = None,
        filter_buckets: bool = True,
    ) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self._payloads = payloads if payloads is not None else {}
        self._status = status
        self._raw_body = raw_body
        self._error = error
        self._filter_buckets = filter_buckets

    def __call__(self, url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        self.calls.append((url, dict(headers)))
        if self._error is not None:
            raise self._error
        if self._raw_body is not None:
            return self._status, self._raw_body
        query = parse_qs(urlparse(url).query)
        payload = self._payloads.get(query.get("usageType", [""])[0], {})
        if self._filter_buckets and "startTime" in query:
            # Fixture timestamps share one zero-padded UTC format, so plain
            # string comparison against the request bounds is exact.
            start, end = query["startTime"][0], query["endTime"][0]
            payload = {
                key: [b for b in buckets if start <= b["startTime"] < end]
                if isinstance(buckets, list)
                else buckets
                for key, buckets in payload.items()
            }
        return self._status, json.dumps(payload).encode()


@pytest.fixture(autouse=True)
def _no_fireworks_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(API_KEY_ENV, raising=False)
    monkeypatch.delenv(ACCOUNT_ID_ENV, raising=False)


def _connector(
    payloads: dict[str, dict[str, Any]] | None = None,
    **transport_kwargs: Any,
) -> FireworksConnector:
    return FireworksConnector(
        api_key="test-api-key",
        account_id="test-account",
        transport=_FakeTransport(
            contract_payloads() if payloads is None else payloads, **transport_kwargs
        ),
    )


def _rows_of(batches: list[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


# --- configuration (task 1.2) ----------------------------------------------


def test_env_credentials_used_when_constructor_omits_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(API_KEY_ENV, "env-key")
    monkeypatch.setenv(ACCOUNT_ID_ENV, "env-account")
    transport = _FakeTransport(contract_payloads())
    connector = FireworksConnector(transport=transport)
    list(connector.extract("serverless_usage", WINDOW))
    url, headers = transport.calls[0]
    assert headers["Authorization"] == "Bearer env-key"
    assert "/v1/accounts/env-account/billingUsage" in url


def test_constructor_credentials_override_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(API_KEY_ENV, "env-key")
    monkeypatch.setenv(ACCOUNT_ID_ENV, "env-account")
    transport = _FakeTransport(contract_payloads())
    connector = FireworksConnector(
        api_key="ctor-key", account_id="ctor-account", transport=transport
    )
    list(connector.extract("serverless_usage", WINDOW))
    url, headers = transport.calls[0]
    assert headers["Authorization"] == "Bearer ctor-key"
    assert "/v1/accounts/ctor-account/billingUsage" in url


def test_missing_api_key_names_environment_variable() -> None:
    connector = FireworksConnector(account_id="acct", transport=_FakeTransport({}))
    with pytest.raises(ValueError, match="BALT_FIREWORKS_API_KEY"):
        connector.extract("serverless_usage", WINDOW)


def test_missing_account_id_names_environment_variable() -> None:
    connector = FireworksConnector(api_key="key", transport=_FakeTransport({}))
    with pytest.raises(ValueError, match="BALT_FIREWORKS_ACCOUNT_ID"):
        connector.extract("serverless_usage", WINDOW)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError) as excinfo:
        _connector().extract("usage", WINDOW)
    message = str(excinfo.value)
    assert "unknown stream" in message
    for name in ("serverless_usage", "dedicated_usage", "training_usage"):
        assert name in message


# --- settings class (task 6.1) ----------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(API_KEY_ENV, "env-key")
    monkeypatch.setenv(ACCOUNT_ID_ENV, "env-account")
    settings = FireworksSettings()
    assert settings.api_key == "env-key"
    assert settings.account_id == "env-account"


def test_settings_missing_environment_raises_validation_error() -> None:
    with pytest.raises(ValidationError) as excinfo:
        FireworksSettings()
    message = str(excinfo.value)
    assert "api_key" in message
    assert "account_id" in message


def test_settings_field_descriptions_name_their_environment_variables() -> None:
    assert API_KEY_ENV in (FireworksSettings.model_fields["api_key"].description or "")
    assert ACCOUNT_ID_ENV in (FireworksSettings.model_fields["account_id"].description or "")


# --- request construction (task 2.1) ----------------------------------------


@pytest.mark.parametrize(
    ("stream", "usage_type", "group_by"),
    [
        ("serverless_usage", "SERVERLESS", ["model_name", "api_key_id"]),
        (
            "dedicated_usage",
            "DEDICATED_DEPLOYMENT",
            ["deployment_name", "accelerator_type"],
        ),
        (
            "training_usage",
            "TRAINING",
            ["job_id", "training_session_id", "job_type", "base_model"],
        ),
    ],
)
def test_request_url_auth_usage_type_and_group_by(
    stream: str, usage_type: str, group_by: list[str]
) -> None:
    transport = _FakeTransport(contract_payloads())
    connector = FireworksConnector(
        api_key="test-api-key", account_id="test-account", transport=transport
    )
    list(connector.extract(stream, WINDOW))
    assert len(transport.calls) == 1
    url, headers = transport.calls[0]
    parsed = urlparse(url)
    assert parsed.scheme == "https"
    assert parsed.netloc == "api.fireworks.ai"
    assert parsed.path == "/v1/accounts/test-account/billingUsage"
    query = parse_qs(parsed.query)
    assert query["startTime"] == ["2026-01-01T00:00:00Z"]
    assert query["endTime"] == ["2026-01-03T00:00:00Z"]
    assert query["usageType"] == [usage_type]
    assert query["groupBy"] == group_by
    assert headers["Authorization"] == "Bearer test-api-key"


# --- window semantics and tiling (task 2.2) ---------------------------------


def test_forty_five_day_window_tiles_sub_windows_exactly() -> None:
    february_bucket = {
        **_SERVERLESS_DAY1,
        "startTime": "2026-02-10T00:00:00Z",
        "endTime": "2026-02-11T00:00:00Z",
        "group": {"model_name": "february-model", "api_key_id": "key-gamma"},
    }
    payloads = {"SERVERLESS": {"serverlessCosts": [_SERVERLESS_DAY1, february_bucket]}}
    transport = _FakeTransport(payloads)
    connector = FireworksConnector(
        api_key="test-api-key", account_id="test-account", transport=transport
    )
    rows = _rows_of(list(connector.extract("serverless_usage", WINDOW_45_DAYS)))

    bounds: list[tuple[datetime, datetime]] = []
    for url, _headers in transport.calls:
        query = parse_qs(urlparse(url).query)
        bounds.append(
            (
                datetime.fromisoformat(query["startTime"][0].replace("Z", "+00:00")),
                datetime.fromisoformat(query["endTime"][0].replace("Z", "+00:00")),
            )
        )
    assert len(bounds) >= 2
    # each sub-window respects the 31-day cap and they tile [start, end) exactly
    for start, end in bounds:
        assert end - start <= timedelta(days=31)
    assert bounds[0][0] == WINDOW_45_DAYS.start
    assert bounds[-1][1] == WINDOW_45_DAYS.end
    assert all(bounds[i][1] == bounds[i + 1][0] for i in range(len(bounds) - 1))
    # every bucket is emitted exactly once, in bucket-start order
    assert [row["bucket_start"] for row in rows] == [
        datetime(2026, 1, 1, tzinfo=UTC),
        datetime(2026, 2, 10, tzinfo=UTC),
    ]


def test_non_numeric_counter_raises() -> None:
    payloads = {
        "SERVERLESS": {"serverlessCosts": [{**_SERVERLESS_DAY1, "promptTokens": "many"}]}
    }
    connector = _connector(payloads)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in connector.extract("serverless_usage", WINDOW):
            emitted.append(batch)
    message = str(excinfo.value)
    assert "serverless_usage" in message
    assert "prompt_tokens" in message
    assert emitted == []


def test_boundary_buckets_at_start_and_end_are_kept_and_dropped() -> None:
    # A boundary-inclusive API response: buckets before the window, exactly at
    # start, inside, and exactly at end. Only [start, end) may be emitted.
    payloads = {
        "SERVERLESS": {
            "serverlessCosts": [
                {"startTime": "2025-12-31T00:00:00Z"},
                _SERVERLESS_DAY1,  # bucket_start == window.start -> kept
                _SERVERLESS_DAY2,  # inside -> kept
                {"startTime": "2026-01-03T00:00:00Z"},  # == window.end -> dropped
            ]
        }
    }
    connector = _connector(payloads, filter_buckets=False)
    rows = _rows_of(list(connector.extract("serverless_usage", WINDOW)))
    assert [row["bucket_start"] for row in rows] == [
        datetime(2026, 1, 1, tzinfo=UTC),
        datetime(2026, 1, 2, tzinfo=UTC),
    ]


# --- ordering and batching (task 2.3) ---------------------------------------


def test_rows_ordered_by_bucket_start_then_group_across_sub_windows() -> None:
    day1_zeta = {
        **_SERVERLESS_DAY1,
        "group": {"model_name": "zeta-10b", "api_key_id": "key-alpha"},
    }
    day1_alpha = {
        **_SERVERLESS_DAY1,
        "group": {"model_name": "alpha-3b", "api_key_id": "key-alpha"},
    }
    day40 = {
        **_SERVERLESS_DAY1,
        "startTime": "2026-02-10T00:00:00Z",
        "endTime": "2026-02-11T00:00:00Z",
        "group": {"model_name": "mid-model", "api_key_id": "key-alpha"},
    }
    payloads = {
        "SERVERLESS": {
            "serverlessCosts": [day40, day1_zeta, day1_alpha],  # deliberately shuffled
        }
    }
    connector = _connector(payloads)
    batches = list(connector.extract("serverless_usage", WINDOW_45_DAYS))
    for batch in batches:
        assert batch.schema.equals(SERVERLESS_USAGE_SPEC.schema, check_metadata=False)
    rows = _rows_of(batches)
    assert [row["model_name"] for row in rows] == ["alpha-3b", "zeta-10b", "mid-model"]
    assert [row["bucket_start"] for row in rows] == [
        datetime(2026, 1, 1, tzinfo=UTC),
        datetime(2026, 1, 1, tzinfo=UTC),
        datetime(2026, 2, 10, tzinfo=UTC),
    ]


def test_batches_split_at_ten_thousand_rows_with_declared_schema() -> None:
    buckets = [
        {
            **_SERVERLESS_DAY1,
            "group": {"model_name": f"model-{index:05d}", "api_key_id": "key-alpha"},
            "promptTokens": str(index),
        }
        for index in range(10_001)
    ]
    connector = _connector({"SERVERLESS": {"serverlessCosts": buckets}})
    batches = list(connector.extract("serverless_usage", WINDOW))
    assert [batch.num_rows for batch in batches] == [10_000, 1]
    for batch in batches:
        assert batch.schema.equals(SERVERLESS_USAGE_SPEC.schema, check_metadata=False)
    rows = _rows_of(batches)
    assert rows[0]["model_name"] == "model-00000"
    assert rows[-1]["model_name"] == "model-10000"


# --- failure translation (task 3.1) -----------------------------------------


@pytest.mark.parametrize(
    ("status", "raw_body", "error", "expected", "patterns"),
    [
        (
            401,
            b'{"code":7,"message":"Unauthenticated"}',
            None,
            PermissionError,
            ("401", "billingUsage"),
        ),
        (
            403,
            b'{"code":16,"message":"Permission denied"}',
            None,
            PermissionError,
            ("403", "billingUsage"),
        ),
        (
            400,
            b'{"error":"end_time must not be more than 31 days after start_time"}',
            None,
            ConnectionError,
            ("400", "31 days", "billingUsage"),
        ),
        (503, b"service unavailable", None, ConnectionError, ("503", "fireworks")),
        (200, b"<html>not json</html>", None, ValueError, ("JSON", "billingUsage")),
        (200, b'["unexpected", "shape"]', None, ValueError, ("JSON object",)),
        (
            200,
            None,
            OSError("connection reset by peer"),
            ConnectionError,
            ("connection reset", "billingUsage"),
        ),
    ],
)
def test_failure_modes_raise_actionable_errors_with_zero_batches(
    status: int,
    raw_body: bytes | None,
    error: Exception | None,
    expected: type[Exception],
    patterns: tuple[str, ...],
) -> None:
    transport = _FakeTransport(status=status, raw_body=raw_body, error=error)
    connector = FireworksConnector(
        api_key="test-api-key", account_id="test-account", transport=transport
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(expected) as excinfo:
        for batch in connector.extract("serverless_usage", WINDOW):
            emitted.append(batch)
    message = str(excinfo.value)
    for pattern in patterns:
        assert pattern in message
    if error is not None:
        assert isinstance(excinfo.value.__cause__, OSError)
    assert emitted == []


# --- contract acceptance (tasks 4.1-4.4) ------------------------------------


def test_populated_window_passes_contract() -> None:
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"serverless_usage": 2, "dedicated_usage": 1, "training_usage": 1}


def test_empty_window_yields_valid_zero_row_stream() -> None:
    counts = assert_connector_contract(_connector({}), WINDOW)
    assert counts == {
        "serverless_usage": 0,
        "dedicated_usage": 0,
        "training_usage": 0,
    }
    reader = as_batch_reader(
        SERVERLESS_USAGE_SPEC, _connector({}).extract("serverless_usage", WINDOW)
    )
    try:
        assert reader.schema.equals(SERVERLESS_USAGE_SPEC.schema, check_metadata=False)
        assert list(reader) == []
    finally:
        reader.close()


def test_idempotent_rerun_emits_identical_batches() -> None:
    connector = _connector()

    def batches_by_stream(
        connector: FireworksConnector,
    ) -> dict[str, list[list[dict[str, Any]]]]:
        return {
            spec.name: [
                batch.to_pylist() for batch in connector.extract(spec.name, WINDOW)
            ]
            for spec in connector.streams()
        }

    assert batches_by_stream(connector) == batches_by_stream(connector)


def test_undeclared_response_fields_leave_stream_unchanged() -> None:
    drifted = {
        **_SERVERLESS_DAY1,
        "brand_new_field": "ignored",
        "group": {**_SERVERLESS_DAY1["group"], "session_id": "s-1"},
    }
    connector = _connector({"SERVERLESS": {"serverlessCosts": [drifted]}})
    batches = list(connector.extract("serverless_usage", WINDOW))
    assert len(batches) == 1
    schema = batches[0].schema
    assert schema.equals(SERVERLESS_USAGE_SPEC.schema, check_metadata=False)
    assert "brand_new_field" not in schema.names
    assert "session_id" not in schema.names
    assert schema.names == SERVERLESS_USAGE_SPEC.schema.names
    row = batches[0].to_pylist()[0]
    assert row["model_name"] == "llama-v3-70b"


def test_declared_field_missing_raises_with_zero_batches() -> None:
    incomplete = {k: v for k, v in _SERVERLESS_DAY1.items() if k != "promptTokens"}
    connector = _connector({"SERVERLESS": {"serverlessCosts": [incomplete]}})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in connector.extract("serverless_usage", WINDOW):
            emitted.append(batch)
    message = str(excinfo.value)
    assert "serverless_usage" in message
    assert "prompt_tokens" in message
    assert emitted == []


def test_stream_specs_declare_utc_timestamps_and_event_date_partition() -> None:
    for spec in (SERVERLESS_USAGE_SPEC, DEDICATED_USAGE_SPEC, TRAINING_USAGE_SPEC):
        assert spec.partition_by == ("event_date",)
        assert spec.write_mode == "overwrite_partition"
        for field in spec.schema:
            if pa.types.is_timestamp(field.type):
                assert field.type.tz == "UTC"
