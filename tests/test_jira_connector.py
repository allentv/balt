"""Unit tests for the Jira connector: checklist cases + drift scenarios.

The enhanced JQL search endpoint is reached only through the injectable
transport seam, so every response is a sanitized inline fixture and no network
is involved. The four-case checklist (populated / empty / idempotent / error)
is joined by the fifth schema-drift case from AGENTS.md.
"""

import base64
import json
import urllib.error
from collections.abc import Iterator
from datetime import date, datetime, timezone
from typing import Any
from urllib.parse import parse_qs, urlparse

import pyarrow as pa
import pytest

from balt.connectors.jira import ISSUES_SPEC, JiraConnector, JiraSettings
from balt.contracts import ExtractWindow, to_table
from balt.testing import assert_connector_contract

UTC = timezone.utc

BASE_URL = "https://example.atlassian.net"
EMAIL = "bot@example.com"
API_TOKEN = "sanitized-jira-api-token"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)

EXPECTED_FIELDS = (
    "summary,issuetype,status,priority,assignee,reporter,resolution,created,updated"
)


def _basic(email: str, token: str) -> str:
    return "Basic " + base64.b64encode(f"{email}:{token}".encode()).decode("ascii")


def _issue(key: str, updated: str, **fields: Any) -> dict[str, Any]:
    """One sanitized Jira issue payload; ``fields`` override the declared defaults."""
    declared: dict[str, Any] = {
        "summary": f"Summary for {key}",
        "issuetype": {"name": "Task"},
        "status": {"name": "In Progress"},
        "priority": {"name": "Medium"},
        "assignee": {"displayName": "Pat Example"},
        "reporter": {"displayName": "Sam Example"},
        "resolution": None,
        "created": updated,
        "updated": updated,
    }
    declared.update(fields)
    return {"id": "10001", "key": key, "fields": declared}


def _page(issues: list[dict[str, Any]], *, next_page_token: str | None = None) -> tuple[int, str]:
    payload: dict[str, Any] = {"issues": issues, "isLast": next_page_token is None}
    if next_page_token is not None:
        payload["nextPageToken"] = next_page_token
    return 200, json.dumps(payload)


ROWS: list[dict[str, Any]] = [
    _issue("PLAT-1", "2026-01-01T10:30:00.000+0000"),
    _issue("PLAT-2", "2026-01-01T11:30:00.000+0000"),
]


class _FakeTransport:
    """Records every call; replays canned ``(status, body)`` pairs (or empty pages)."""

    def __init__(
        self,
        responses: list[tuple[int, str]] | None = None,
        *,
        error: Exception | None = None,
    ) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self._responses = list(responses) if responses is not None else None
        self._error = error

    def __call__(self, url: str, headers: dict[str, str]) -> tuple[int, str]:
        self.calls.append((url, dict(headers)))
        if self._error is not None:
            raise self._error
        if self._responses is None:
            return _page([])
        if self._responses:
            return self._responses.pop(0)
        raise AssertionError(f"unexpected transport call: {url}")


def _connector(transport: _FakeTransport | None = None) -> JiraConnector:
    return JiraConnector(
        BASE_URL,
        EMAIL,
        API_TOKEN,
        transport=transport if transport is not None else _FakeTransport(),
    )


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_jira_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("BALT_JIRA_BASE_URL", "BALT_JIRA_EMAIL", "BALT_JIRA_API_TOKEN"):
        monkeypatch.delenv(name, raising=False)


# --- settings class (6.1) ----------------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_JIRA_BASE_URL", "https://env.atlassian.net")
    monkeypatch.setenv("BALT_JIRA_EMAIL", "env@example.com")
    monkeypatch.setenv("BALT_JIRA_API_TOKEN", "env-token")
    settings = JiraSettings()  # no connector arguments involved
    assert settings.base_url == "https://env.atlassian.net"
    assert settings.email == "env@example.com"
    assert settings.api_token == "env-token"
    for name, variable in (
        ("base_url", "BALT_JIRA_BASE_URL"),
        ("email", "BALT_JIRA_EMAIL"),
        ("api_token", "BALT_JIRA_API_TOKEN"),
    ):
        description = JiraSettings.model_fields[name].description or ""
        assert variable in description


# --- configuration (1.2) -----------------------------------------------------


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_JIRA_BASE_URL", "https://env.atlassian.net")
    monkeypatch.setenv("BALT_JIRA_EMAIL", "env@example.com")
    monkeypatch.setenv("BALT_JIRA_API_TOKEN", "env-token")
    transport = _FakeTransport()
    list(JiraConnector(transport=transport).extract("issues", WINDOW))
    url, headers = transport.calls[0]
    assert urlparse(url).netloc == "env.atlassian.net"
    assert headers["Authorization"] == _basic("env@example.com", "env-token")


def test_constructor_config_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_JIRA_BASE_URL", "https://env.atlassian.net")
    monkeypatch.setenv("BALT_JIRA_EMAIL", "env@example.com")
    monkeypatch.setenv("BALT_JIRA_API_TOKEN", "env-token")
    transport = _FakeTransport()
    list(JiraConnector(BASE_URL, EMAIL, API_TOKEN, transport=transport).extract("issues", WINDOW))
    url, headers = transport.calls[0]
    assert urlparse(url).netloc == "example.atlassian.net"
    assert headers["Authorization"] == _basic(EMAIL, API_TOKEN)


@pytest.mark.parametrize(
    ("config", "missing"),
    [
        ({"email": EMAIL, "api_token": API_TOKEN}, "BALT_JIRA_BASE_URL"),
        ({"base_url": BASE_URL, "api_token": API_TOKEN}, "BALT_JIRA_EMAIL"),
        ({"base_url": BASE_URL, "email": EMAIL}, "BALT_JIRA_API_TOKEN"),
    ],
)
def test_missing_config_names_environment_variable(config: dict[str, str], missing: str) -> None:
    connector = JiraConnector(**config, transport=_FakeTransport())
    with pytest.raises(ValueError, match=missing):
        connector.extract("issues", WINDOW)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'issues'" in str(excinfo.value)


def test_streams_declares_issues_spec() -> None:
    assert _connector().streams() == (ISSUES_SPEC,)


# --- request construction (2.1) ----------------------------------------------


def test_transport_receives_url_authorization_and_fields() -> None:
    transport = _FakeTransport()
    list(_connector(transport).extract("issues", WINDOW))
    url, headers = transport.calls[0]
    parsed = urlparse(url)
    assert parsed.scheme == "https"
    assert parsed.netloc == "example.atlassian.net"
    assert parsed.path == "/rest/api/3/search/jql"
    query = parse_qs(parsed.query)
    assert query["maxResults"] == ["5000"]  # documented page cap
    assert query["fields"] == [EXPECTED_FIELDS]
    assert query["jql"] == [
        'updated >= "2026-01-01T10:00:00.000+0000" AND '
        'updated < "2026-01-01T12:00:00.000+0000" ORDER BY updated ASC, key ASC'
    ]
    assert headers["Authorization"] == _basic(EMAIL, API_TOKEN)


# --- window semantics (2.2) ---------------------------------------------------


def test_half_open_filtering_at_both_boundaries() -> None:
    issues = [
        _issue("PLAT-0959", "2026-01-01T09:59:00.000+0000"),
        _issue("PLAT-1000", "2026-01-01T10:00:00.000+0000"),
        _issue("PLAT-1159", "2026-01-01T11:59:00.000+0000"),
        _issue("PLAT-1200", "2026-01-01T12:00:00.000+0000"),
    ]
    transport = _FakeTransport([_page(issues)])
    rows = _rows_of(_connector(transport).extract("issues", WINDOW))
    assert [row["issue_key"] for row in rows] == ["PLAT-1000", "PLAT-1159"]


def test_sub_second_bounds_are_exact_despite_jql_precision() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, 10, 0, 0, 500000, tzinfo=UTC),
        end=datetime(2026, 1, 1, 12, 0, 0, 500000, tzinfo=UTC),
    )
    issues = [
        _issue("PLAT-A", "2026-01-01T10:00:00.250+0000"),  # below start; JQL truncates
        _issue("PLAT-B", "2026-01-01T10:00:00.750+0000"),
        _issue("PLAT-C", "2026-01-01T12:00:00.499+0000"),
        _issue("PLAT-D", "2026-01-01T12:00:00.500+0000"),  # end is exclusive
    ]
    transport = _FakeTransport([_page(issues)])
    rows = _rows_of(_connector(transport).extract("issues", window))
    assert [row["issue_key"] for row in rows] == ["PLAT-B", "PLAT-C"]


def test_historical_window_is_independent_of_now() -> None:
    window = ExtractWindow(
        start=datetime(2023, 6, 15, tzinfo=UTC),
        end=datetime(2023, 6, 16, tzinfo=UTC),
    )
    issues = [
        _issue("OLD-1", "2023-06-15T08:00:00.000+0000"),
        _issue("OLD-2", "2023-06-16T08:00:00.000+0000"),  # outside the window
    ]
    transport = _FakeTransport([_page(issues)])
    rows = _rows_of(_connector(transport).extract("issues", window))
    assert [row["issue_key"] for row in rows] == ["OLD-1"]
    query = parse_qs(urlparse(transport.calls[0][0]).query)
    assert query["jql"] == [
        'updated >= "2023-06-15T00:00:00.000+0000" AND '
        'updated < "2023-06-16T00:00:00.000+0000" ORDER BY updated ASC, key ASC'
    ]


def test_declared_missing_field_raises_with_zero_batches() -> None:
    issue = _issue("PLAT-1", "2026-01-01T10:30:00.000+0000")
    del issue["fields"]["summary"]
    transport = _FakeTransport([_page([issue])])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="summary") as excinfo:
        emitted.extend(_connector(transport).extract("issues", WINDOW))
    assert "'issues'" in str(excinfo.value)
    assert emitted == []


def test_undeclared_field_added_leaves_stream_unchanged() -> None:
    issue = _issue("PLAT-1", "2026-01-01T10:30:00.000+0000")
    issue["fields"]["labels"] = ["beta"]
    issue["fields"]["customfield_10052"] = 42
    issue["expand"] = "renderedFields"
    transport = _FakeTransport([_page([issue])])
    batches = list(_connector(transport).extract("issues", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(ISSUES_SPEC.schema, check_metadata=False)
    for name in ("labels", "customfield_10052", "expand"):
        assert name not in batches[0].schema.names


def test_record_level_sparsity_is_not_schema_drift() -> None:
    resolved = _issue("PLAT-1", "2026-01-01T10:30:00.000+0000", resolution={"name": "Done"})
    unresolved = _issue("PLAT-2", "2026-01-01T10:45:00.000+0000")
    del unresolved["fields"]["resolution"]
    unassigned = _issue("PLAT-3", "2026-01-01T11:00:00.000+0000", assignee=None)
    transport = _FakeTransport([_page([resolved, unresolved, unassigned])])
    rows = _rows_of(_connector(transport).extract("issues", WINDOW))
    assert [row["resolution"] for row in rows] == ["Done", None, None]
    assert rows[2]["assignee"] is None


# --- pagination and batching (2.3) --------------------------------------------


def test_multi_page_pagination_emits_all_issues_once_in_declared_order() -> None:
    page1 = [_issue("PLAT-1", "2026-01-01T10:05:00.000+0000")]
    page2 = [
        _issue("PLAT-2", "2026-01-01T10:15:00.000+0000"),  # tie on updated: key tie-break
        _issue("PLAT-3", "2026-01-01T10:15:00.000+0000"),
    ]
    page3 = [_issue("PLAT-4", "2026-01-01T11:45:00.000+0000")]
    transport = _FakeTransport(
        [
            _page(page1, next_page_token="cursor-1"),
            _page(page2, next_page_token="cursor-2"),
            _page(page3),
        ]
    )
    batches = list(_connector(transport).extract("issues", WINDOW))
    rows = [row for batch in batches for row in batch.to_pylist()]
    assert [row["issue_key"] for row in rows] == ["PLAT-1", "PLAT-2", "PLAT-3", "PLAT-4"]
    for batch in batches:
        assert batch.schema.equals(ISSUES_SPEC.schema, check_metadata=False)
    first, second, third = (parse_qs(urlparse(call[0]).query) for call in transport.calls)
    assert len(transport.calls) == 3
    assert "nextPageToken" not in first
    assert second["nextPageToken"] == ["cursor-1"]
    assert third["nextPageToken"] == ["cursor-2"]


def test_rows_accumulate_into_batches_of_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.jira.connector._BATCH_ROWS", 2)
    issues = [
        _issue(f"PLAT-{offset}", f"2026-01-01T10:0{offset}:00.000+0000") for offset in range(5)
    ]
    transport = _FakeTransport([_page(issues)])
    batches = list(_connector(transport).extract("issues", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(ISSUES_SPEC.schema, check_metadata=False)


# --- failure translation (3.1) ------------------------------------------------


@pytest.mark.parametrize("status", [401, 403])
def test_auth_failure_raises_with_status_and_endpoint(status: int) -> None:
    transport = _FakeTransport([(status, '{"errorMessages":["Unauthorized"]}')])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError) as excinfo:
        emitted.extend(_connector(transport).extract("issues", WINDOW))
    message = str(excinfo.value)
    assert str(status) in message
    assert "/rest/api/3/search/jql" in message
    assert "BALT_JIRA_API_TOKEN" in message
    assert emitted == []  # a failed page emits nothing


def test_non_2xx_raises_with_status_endpoint_and_body_snippet() -> None:
    transport = _FakeTransport([(503, "upstream connect error")])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        emitted.extend(_connector(transport).extract("issues", WINDOW))
    message = str(excinfo.value)
    assert "503" in message
    assert "/rest/api/3/search/jql" in message
    assert "upstream connect error" in message
    assert emitted == []


def test_transport_failure_raises_connection_error() -> None:
    transport = _FakeTransport(error=urllib.error.URLError("timed out"))
    with pytest.raises(ConnectionError, match="timed out") as excinfo:
        list(_connector(transport).extract("issues", WINDOW))
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)


@pytest.mark.parametrize("body", ["<html>not json</html>", '["not", "an", "object"]'])
def test_malformed_payload_raises_value_error_without_batches(body: str) -> None:
    transport = _FakeTransport([(200, body)])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="JSON"):
        emitted.extend(_connector(transport).extract("issues", WINDOW))
    assert emitted == []


# --- contract acceptance (4.1-4.4) --------------------------------------------


def test_populated_window_passes_contract() -> None:
    transport = _FakeTransport([_page(ROWS), _page(ROWS)])
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"issues": len(ROWS)}
    rows = _rows_of(_connector(transport).extract("issues", WINDOW))
    assert rows[0]["updated"] == datetime(2026, 1, 1, 10, 30, tzinfo=UTC)
    assert rows[0]["event_date"] == date(2026, 1, 1)


def test_empty_window_yields_valid_zero_row_stream() -> None:
    connector = _connector(_FakeTransport([_page([]), _page([]), _page([])]))
    spec = connector.streams()[0]
    assert list(connector.extract("issues", WINDOW)) == []
    table = to_table(spec, connector.extract("issues", WINDOW))
    assert table.num_rows == 0
    assert table.schema.equals(spec.schema, check_metadata=False)
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"issues": 0}


def test_idempotent_rerun_emits_identical_batches() -> None:
    transport = _FakeTransport([_page(ROWS), _page(ROWS)])
    connector = _connector(transport)
    first = _rows_of(connector.extract("issues", WINDOW))
    second = _rows_of(connector.extract("issues", WINDOW))
    assert first == second
    assert [row["issue_key"] for row in first] == ["PLAT-1", "PLAT-2"]
