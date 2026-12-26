"""Unit tests for the GitHub connector: checklist cases + window/pagination rules.

All HTTP goes through ``FakeTransport``, a canned implementation of
``GET /repos/{owner}/{repo}/issues`` with the real API's semantics
(``since``-filtered issues ascending by ``updated_at``, ``per_page`` page
slices, ``Link`` headers). Fixtures are sanitized inline payloads; no
network is ever touched.
"""

import io
import json
import urllib.error
import urllib.parse
from collections.abc import Mapping
from datetime import date, datetime, timedelta, timezone
from email.message import Message
from typing import Any

import pyarrow as pa
import pytest

from balt import ExtractWindow, StreamSpec, as_batch_reader
from balt.connectors.github import ISSUES_SPEC, GitHubConnector, GitHubSettings
from balt.connectors.github.connector import GitHubAPIError, TransportResponse
from balt.testing import assert_connector_contract

UTC = timezone.utc

TOKEN = "sanitized-github-token"
REPOSITORY = "example-org/example-repo"

WINDOW = ExtractWindow(
    start=datetime(2026, 6, 1, 10, tzinfo=UTC),
    end=datetime(2026, 6, 1, 12, tzinfo=UTC),
    partition_column="event_date",
)


def _z(moment: datetime) -> str:
    """GitHub's ISO 8601 timestamp format (UTC, no fractional seconds)."""
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def make_issue(issue_id: int, updated_at: str, **overrides: Any) -> dict[str, Any]:
    """One sanitized GitHub issue payload; ``overrides`` inject extras or nulls."""
    created_at = overrides.pop("created_at", updated_at)
    number = issue_id + 1000
    issue: dict[str, Any] = {
        "id": issue_id,
        "number": number,
        "title": "Sanitized issue title",
        "state": "open",
        "state_reason": None,
        "body": "Sanitized issue body",
        "user": {"login": "ada", "id": 1, "type": "User"},
        "labels": [{"id": 7, "name": "bug", "color": "d73a4a"}],
        "assignees": [{"login": "ada", "id": 1}],
        "comments": 2,
        "created_at": created_at,
        "updated_at": updated_at,
        "closed_at": None,
        "html_url": f"https://github.com/example-org/example-repo/issues/{number}",
        # undeclared source fields: must never reach the emitted stream
        "milestone": None,
        "body_html": "<p>Sanitized issue body</p>",
        "performed_via_github_app": None,
        "reactions": {"url": "https://api.github.com/reactions/1", "total_count": 0},
        "node_id": "I_example",
        "url": f"https://api.github.com/repos/example-org/example-repo/issues/{number}",
    }
    issue.update(overrides)
    return issue


BOUNDARY_ISSUES = [
    make_issue(1, "2026-06-01T09:59:00Z"),
    make_issue(2, "2026-06-01T10:00:00Z"),
    make_issue(3, "2026-06-01T10:30:00Z"),
    make_issue(4, "2026-06-01T11:59:00Z"),
    make_issue(5, "2026-06-01T12:00:00Z"),
]
POPULATED_ISSUES = BOUNDARY_ISSUES  # 3 of the 5 fall inside WINDOW


def _http_error(url: str, code: int, body: bytes) -> urllib.error.HTTPError:
    return urllib.error.HTTPError(url, code, "Error", Message(), io.BytesIO(body))


class FakeTransport:
    """Canned list-repository-issues endpoint honoring the real API's rules.

    Serves ``since``-filtered issues ascending by ``updated_at`` (insertion
    order breaks ties, like GitHub's unspecified tie order), slices pages of
    ``per_page``, and emits ``Link: rel="next"`` while pages remain.
    """

    def __init__(
        self,
        issues: list[dict[str, Any]],
        *,
        page_error: urllib.error.HTTPError | None = None,
        url_error: urllib.error.URLError | None = None,
        raw_body: bytes | None = None,
    ) -> None:
        self.issues = issues
        self.page_error = page_error
        self.url_error = url_error
        self.raw_body = raw_body
        self.calls: list[tuple[str, dict[str, str]]] = []

    def __call__(self, url: str, headers: Mapping[str, str]) -> TransportResponse:
        self.calls.append((url, dict(headers)))
        if self.url_error is not None:
            raise self.url_error
        if self.page_error is not None:
            raise self.page_error
        if self.raw_body is not None:
            return TransportResponse(body=self.raw_body)
        query = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
        since = datetime.fromisoformat(query["since"][0].replace("Z", "+00:00"))
        page = int(query["page"][0])
        per_page = int(query["per_page"][0])
        matching = [
            issue
            for issue in self.issues
            if datetime.fromisoformat(issue["updated_at"].replace("Z", "+00:00")) >= since
        ]
        matching.sort(key=lambda issue: datetime.fromisoformat(issue["updated_at"]))
        chunk = matching[(page - 1) * per_page : page * per_page]
        link = None
        if page * per_page < len(matching):
            parsed = urllib.parse.urlparse(url)
            next_query = dict(urllib.parse.parse_qsl(parsed.query))
            next_query["page"] = str(page + 1)
            next_url = urllib.parse.urlunparse(
                parsed._replace(query=urllib.parse.urlencode(next_query))
            )
            link = f'<{next_url}>; rel="next"'
        return TransportResponse(body=json.dumps(chunk).encode(), link=link)


def _connector(issues: list[dict[str, Any]]) -> GitHubConnector:
    return GitHubConnector(token=TOKEN, repository=REPOSITORY, transport=FakeTransport(issues))


def _rows(
    connector: GitHubConnector, window: ExtractWindow = WINDOW
) -> list[dict[str, Any]]:
    return [
        row for batch in connector.extract("issues", window) for row in batch.to_pylist()
    ]


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_GITHUB_TOKEN", raising=False)
    monkeypatch.delenv("BALT_GITHUB_REPOSITORY", raising=False)


# --- declarations and configuration (1.1, 1.2) ------------------------------


def test_streams_declares_partitioned_issues_stream() -> None:
    connector = _connector([])
    assert [spec.name for spec in connector.streams()] == ["issues"]
    assert ISSUES_SPEC.partition_by == ("event_date",)
    assert ISSUES_SPEC.write_mode == "overwrite_partition"
    assert ISSUES_SPEC.schema.get_field_index("event_date") >= 0


def test_stream_spec_rejects_non_utc_timestamps() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(
            name="naive-ts",
            schema=pa.schema([pa.field("ts", pa.timestamp("us", tz="US/Eastern"))]),
        )


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_GITHUB_TOKEN", "settings-token")
    monkeypatch.setenv("BALT_GITHUB_REPOSITORY", "settings-org/settings-repo")
    settings = GitHubSettings()  # no connector involved: pure env load
    assert settings.token == "settings-token"
    assert settings.repository == "settings-org/settings-repo"
    token_doc = GitHubSettings.model_fields["token"].description or ""
    repo_doc = GitHubSettings.model_fields["repository"].description or ""
    assert "BALT_GITHUB_TOKEN" in token_doc
    assert "BALT_GITHUB_REPOSITORY" in repo_doc


def test_env_used_when_constructor_omits_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_GITHUB_TOKEN", "env-token")
    monkeypatch.setenv("BALT_GITHUB_REPOSITORY", "env-org/env-repo")
    transport = FakeTransport(POPULATED_ISSUES)
    connector = GitHubConnector(transport=transport)
    list(connector.extract("issues", WINDOW))
    url, headers = transport.calls[0]
    assert headers["Authorization"] == "Bearer env-token"
    assert "/repos/env-org/env-repo/issues" in url


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_GITHUB_TOKEN", "env-token")
    monkeypatch.setenv("BALT_GITHUB_REPOSITORY", "env-org/env-repo")
    transport = FakeTransport(POPULATED_ISSUES)
    connector = GitHubConnector(
        token="ctor-token", repository="ctor-org/ctor-repo", transport=transport
    )
    list(connector.extract("issues", WINDOW))
    url, headers = transport.calls[0]
    assert headers["Authorization"] == "Bearer ctor-token"
    assert "/repos/ctor-org/ctor-repo/issues" in url


def test_missing_token_names_environment_variable() -> None:
    connector = GitHubConnector(repository=REPOSITORY, transport=FakeTransport([]))
    with pytest.raises(ValueError, match="BALT_GITHUB_TOKEN"):
        connector.extract("issues", WINDOW)


def test_missing_repository_names_environment_variable() -> None:
    connector = GitHubConnector(token=TOKEN, transport=FakeTransport([]))
    with pytest.raises(ValueError, match="BALT_GITHUB_REPOSITORY"):
        connector.extract("issues", WINDOW)


def test_malformed_repository_names_expected_format() -> None:
    connector = GitHubConnector(token=TOKEN, repository="no-slash", transport=FakeTransport([]))
    with pytest.raises(ValueError, match="owner/repo"):
        connector.extract("issues", WINDOW)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector([]).extract("pull_requests", WINDOW)
    assert "issues" in str(excinfo.value)


# --- request construction (2.1) --------------------------------------------


def test_request_carries_auth_endpoint_and_window_bounds() -> None:
    transport = FakeTransport(POPULATED_ISSUES)
    connector = GitHubConnector(token=TOKEN, repository=REPOSITORY, transport=transport)
    list(connector.extract("issues", WINDOW))
    url, headers = transport.calls[0]
    parsed = urllib.parse.urlparse(url)
    assert f"{parsed.scheme}://{parsed.netloc}{parsed.path}" == (
        "https://api.github.com/repos/example-org/example-repo/issues"
    )
    query = urllib.parse.parse_qs(parsed.query)
    assert query["state"] == ["all"]
    assert query["sort"] == ["updated"]
    assert query["direction"] == ["asc"]
    assert query["since"] == ["2026-06-01T10:00:00Z"]
    assert query["per_page"] == ["100"]
    assert query["page"] == ["1"]
    assert headers["Authorization"] == f"Bearer {TOKEN}"
    assert headers["Accept"] == "application/vnd.github+json"
    assert headers["X-GitHub-Api-Version"] == "2022-11-28"


# --- window semantics and pagination (2.2) ---------------------------------


def test_half_open_window_filters_both_boundaries() -> None:
    rows = _rows(_connector(BOUNDARY_ISSUES))
    assert [row["id"] for row in rows] == [2, 3, 4]


def test_historical_window_is_independent_of_now() -> None:
    historical = ExtractWindow(
        start=datetime(2024, 3, 5, tzinfo=UTC), end=datetime(2024, 3, 6, tzinfo=UTC)
    )
    issues = [
        make_issue(1, "2024-03-05T12:00:00Z"),
        make_issue(2, "2024-03-06T12:00:00Z"),
        make_issue(3, "2026-06-01T10:30:00Z"),
    ]
    rows = _rows(_connector(issues), historical)
    assert [row["id"] for row in rows] == [1]


def test_pull_request_dropped_while_issue_is_kept() -> None:
    issues = [
        make_issue(1, "2026-06-01T10:30:00Z"),
        make_issue(
            2,
            "2026-06-01T10:31:00Z",
            pull_request={
                "url": "https://api.github.com/repos/example-org/example-repo/pulls/2",
                "html_url": "https://github.com/example-org/example-repo/pull/2",
                "diff_url": "https://github.com/example-org/example-repo/pull/2.diff",
                "patch_url": "https://github.com/example-org/example-repo/pull/2.patch",
            },
        ),
        make_issue(3, "2026-06-01T10:31:00Z"),  # plain issue updated together
    ]
    rows = _rows(_connector(issues))
    assert [row["id"] for row in rows] == [1, 3]


def test_multi_link_window_emits_all_issues() -> None:
    issues = [make_issue(i, _z(WINDOW.start + timedelta(seconds=i))) for i in range(1, 251)]
    transport = FakeTransport(issues)
    connector = GitHubConnector(token=TOKEN, repository=REPOSITORY, transport=transport)
    rows = _rows(connector)
    assert len(transport.calls) == 3  # Link rel="next" followed across pages
    assert [row["id"] for row in rows] == list(range(1, 251))


def test_early_stop_requests_no_further_page() -> None:
    # page 1 starts past the window end while a next link exists
    past_end = datetime(2026, 6, 1, 12, tzinfo=UTC)
    issues = [make_issue(i, _z(past_end + timedelta(seconds=i))) for i in range(1, 151)]
    transport = FakeTransport(issues)
    connector = GitHubConnector(token=TOKEN, repository=REPOSITORY, transport=transport)
    rows = _rows(connector)
    assert len(transport.calls) == 1  # no page 2 despite the Link header
    assert rows == []


def test_early_stop_when_page_reaches_window_end() -> None:
    # first issue is in-window, but a later one on the same page reaches the
    # end: ordering guarantees everything after it is out of window
    past_end = datetime(2026, 6, 1, 12, tzinfo=UTC)
    issues = [make_issue(1, "2026-06-01T10:30:00Z")] + [
        make_issue(i, _z(past_end + timedelta(seconds=i))) for i in range(2, 152)
    ]
    transport = FakeTransport(issues)
    connector = GitHubConnector(token=TOKEN, repository=REPOSITORY, transport=transport)
    rows = _rows(connector)
    assert len(transport.calls) == 1
    assert [row["id"] for row in rows] == [1]


def test_missing_declared_field_raises_with_zero_batches() -> None:
    issue = make_issue(1, "2026-06-01T10:30:00Z")
    del issue["html_url"]
    connector = _connector([issue])
    with pytest.raises(ValueError, match="stream 'issues': declared field 'html_url'"):
        connector.extract("issues", WINDOW)  # raises eagerly: zero batches emitted


def test_issue_without_updated_at_raises_with_zero_batches() -> None:
    broken = make_issue(1, "2026-06-01T10:30:00Z")
    del broken["updated_at"]  # absent on one issue, present on another
    healthy = make_issue(2, "2026-06-01T10:31:00Z")
    # raw_body serves the payload verbatim: the fake never emulates an
    # updated_at-less issue, the API never returns one
    transport = FakeTransport([], raw_body=json.dumps([broken, healthy]).encode())
    connector = GitHubConnector(token=TOKEN, repository=REPOSITORY, transport=transport)
    with pytest.raises(ValueError, match="stream 'issues': declared field 'updated_at'"):
        connector.extract("issues", WINDOW)


def test_extra_response_fields_are_dropped() -> None:
    issue = make_issue(1, "2026-06-01T10:30:00Z")
    batches = list(_connector([issue]).extract("issues", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(ISSUES_SPEC.schema, check_metadata=False)
    row = batches[0].to_pylist()[0]
    for undeclared in ("milestone", "body_html", "reactions", "node_id", "url"):
        assert undeclared not in batches[0].schema.names
        assert undeclared not in row
    assert row["author_login"] == "ada"
    assert row["labels"] == ["bug"]
    assert row["assignees"] == ["ada"]
    assert row["repository"] == REPOSITORY


def test_record_level_sparsity_is_not_schema_drift() -> None:
    open_issue = make_issue(1, "2026-06-01T10:30:00Z")  # closed_at present but null
    sparse = make_issue(2, "2026-06-01T10:31:00Z", closed_at="2026-06-01T11:00:00Z")
    del sparse["state_reason"]  # key absent on one issue, present on the other
    rows = {row["id"]: row for row in _rows(_connector([open_issue, sparse]))}
    assert rows[1]["closed_at"] is None
    assert rows[1]["state_reason"] is None
    assert rows[2]["closed_at"] == datetime(2026, 6, 1, 11, 0, tzinfo=UTC)
    assert rows[2]["state_reason"] is None


# --- timestamps and ordering (2.3, 2.4) ------------------------------------


def test_timestamps_round_trip_and_event_date_derives_from_updated_at() -> None:
    issue = make_issue(1, "2026-06-01T11:23:45Z", created_at="2026-06-01T09:05:06Z")
    rows = _rows(_connector([issue]))
    assert len(rows) == 1
    row = rows[0]
    assert row["created_at"] == datetime(2026, 6, 1, 9, 5, 6, tzinfo=UTC)
    assert row["updated_at"] == datetime(2026, 6, 1, 11, 23, 45, tzinfo=UTC)
    assert row["event_date"] == date(2026, 6, 1)
    assert ISSUES_SPEC.schema.field("created_at").type == pa.timestamp("us", tz="UTC")
    assert ISSUES_SPEC.schema.field("updated_at").type == pa.timestamp("us", tz="UTC")


def test_updated_at_ties_break_on_id_across_pages() -> None:
    tie = "2026-06-01T10:30:00Z"
    issues = [make_issue(i, tie) for i in range(150, 0, -1)]  # descending insertion order
    transport = FakeTransport(issues)
    connector = GitHubConnector(token=TOKEN, repository=REPOSITORY, transport=transport)
    batches = list(connector.extract("issues", WINDOW))
    rows = [row for batch in batches for row in batch.to_pylist()]
    assert len(transport.calls) == 2  # 150 tied issues split across pages
    assert [row["id"] for row in rows] == list(range(1, 151))
    assert all(batch.schema.equals(ISSUES_SPEC.schema, check_metadata=False) for batch in batches)


# --- failure translation (3.1) ----------------------------------------------


@pytest.mark.parametrize(
    ("code", "api_message"),
    [
        (401, "Bad credentials"),
        (403, "API rate limit exceeded for 192.0.2.10"),
        (404, "Not Found"),
        (422, "Validation Failed"),
    ],
)
def test_non_2xx_raises_with_status_endpoint_and_message(code: int, api_message: str) -> None:
    body = json.dumps(
        {"message": api_message, "documentation_url": "https://docs.github.com/rest"}
    ).encode()
    transport = FakeTransport(
        POPULATED_ISSUES, page_error=_http_error("https://api.github.com/x", code, body)
    )
    connector = GitHubConnector(token=TOKEN, repository=REPOSITORY, transport=transport)
    with pytest.raises(GitHubAPIError) as excinfo:
        connector.extract("issues", WINDOW)
    message = str(excinfo.value)
    assert str(code) in message
    assert transport.calls[0][0] in message  # endpoint
    assert api_message in message


def test_server_error_includes_status_and_raw_body_snippet() -> None:
    transport = FakeTransport(
        POPULATED_ISSUES,
        page_error=_http_error("https://api.github.com/x", 500, b"upstream exploded"),
    )
    connector = GitHubConnector(token=TOKEN, repository=REPOSITORY, transport=transport)
    with pytest.raises(GitHubAPIError) as excinfo:
        connector.extract("issues", WINDOW)
    message = str(excinfo.value)
    assert "500" in message
    assert "upstream exploded" in message


def test_transport_failure_raises_connection_error() -> None:
    transport = FakeTransport([], url_error=urllib.error.URLError("name resolution failed"))
    connector = GitHubConnector(token=TOKEN, repository=REPOSITORY, transport=transport)
    with pytest.raises(ConnectionError, match="name resolution failed"):
        connector.extract("issues", WINDOW)


def test_malformed_json_raises_value_error() -> None:
    transport = FakeTransport([], raw_body=b"<html>not json</html>")
    connector = GitHubConnector(token=TOKEN, repository=REPOSITORY, transport=transport)
    with pytest.raises(ValueError, match="not valid JSON"):
        connector.extract("issues", WINDOW)


def test_non_array_payload_raises_value_error() -> None:
    transport = FakeTransport([], raw_body=b'{"message": "ok"}')
    connector = GitHubConnector(token=TOKEN, repository=REPOSITORY, transport=transport)
    with pytest.raises(ValueError, match="not a JSON array"):
        connector.extract("issues", WINDOW)


def test_failed_page_emits_zero_batches() -> None:
    transport = FakeTransport(
        POPULATED_ISSUES,
        page_error=_http_error("https://api.github.com/x", 401, b"bad token"),
    )
    connector = GitHubConnector(token=TOKEN, repository=REPOSITORY, transport=transport)
    with pytest.raises(GitHubAPIError):
        connector.extract("issues", WINDOW)  # fails before returning an iterator


# --- contract acceptance (4.1-4.4) ------------------------------------------


def test_populated_window_passes_contract() -> None:
    counts = assert_connector_contract(_connector(POPULATED_ISSUES), WINDOW)
    assert counts == {"issues": 3}


def test_empty_window_yields_valid_zero_row_stream() -> None:
    counts = assert_connector_contract(_connector([]), WINDOW)
    assert counts == {"issues": 0}
    reader = as_batch_reader(ISSUES_SPEC, _connector([]).extract("issues", WINDOW))
    assert reader.schema.equals(ISSUES_SPEC.schema, check_metadata=False)
    assert reader.read_all().num_rows == 0
    reader.close()


def test_idempotent_rerun_emits_identical_batches() -> None:
    first = list(_connector(POPULATED_ISSUES).extract("issues", WINDOW))
    second = list(_connector(POPULATED_ISSUES).extract("issues", WINDOW))
    assert first and second
    assert pa.Table.from_batches(first).equals(pa.Table.from_batches(second))


def test_undeclared_field_added_leaves_stream_unchanged() -> None:
    issue = make_issue(1, "2026-06-01T10:30:00Z")
    issue["freshly_added_field"] = "ignored"
    batches = list(_connector([issue]).extract("issues", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(ISSUES_SPEC.schema, check_metadata=False)
    assert "freshly_added_field" not in batches[0].schema.names
    assert "freshly_added_field" not in batches[0].to_pylist()[0]
    assert batches[0].to_pylist()[0]["state"] == "open"
