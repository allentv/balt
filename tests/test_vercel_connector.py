"""Unit tests for the Vercel connector: AGENTS.md's five mandated cases.

All HTTP goes through the injectable transport seam: ``FakeVercel`` is a
canned implementation of both documented endpoints (window pre-filter,
cursor pagination), and ``ScriptedTransport`` replays exact response
sequences for cursor-termination, dedupe, and failure paths. Fixtures are
sanitized inline payloads in JavaScript epoch milliseconds; no network is
ever touched.
"""

import io
import json
import urllib.error
import urllib.parse
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, datetime
from email.message import Message
from typing import Any

import pyarrow as pa
import pytest

from balt import ExtractWindow, StreamSpec, as_batch_reader
from balt.connectors.vercel import (
    DEPLOYMENTS_SPEC,
    PROJECTS_SPEC,
    Transport,
    TransportResponse,
    VercelConnector,
    VercelSettings,
)
from balt.connectors.vercel.connector import VercelAPIError
from balt.testing import assert_connector_contract

TOKEN = "sanitized-vercel-token"
TEAM_ID = "team-example"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
    partition_column="event_date",
)
START_MS = 1767261600000  # 2026-01-01T10:00:00Z — the `since` bound sent to /v7/deployments
END_MS = 1767268800000  # 2026-01-01T12:00:00Z — the `until` bound sent to /v7/deployments


def _ms(moment: datetime) -> int:
    """Fixture helper: one UTC instant as JavaScript epoch milliseconds."""
    return int(moment.timestamp() * 1000)


def make_deployment(dep_id: str, created_ms: int, **overrides: Any) -> dict[str, Any]:
    """One sanitized Vercel deployment payload; ``overrides`` inject extras or nulls."""
    record: dict[str, Any] = {
        "uid": f"uid-{dep_id}",
        "id": dep_id,
        "projectId": "prj_example",
        "name": "example-app",
        "url": f"https://example-app-{dep_id}.vercel.app",
        "readyState": "READY",
        "state": "NORMAL",
        "target": "production",
        "created": created_ms,
        "ready": created_ms + 60_000,
        # undeclared nested objects: must never reach the emitted stream
        "creator": {"uid": "user-1", "email": "ada@example.com"},
        "team": {"id": "team-1", "slug": "example-team"},
        "meta": {"bypass": []},
    }
    record.update(overrides)
    return record


def make_project(prj_id: str, created_ms: int, **overrides: Any) -> dict[str, Any]:
    """One sanitized Vercel project payload; ``overrides`` inject extras or nulls."""
    record: dict[str, Any] = {
        "accountId": "acct_example",
        "id": prj_id,
        "name": f"project-{prj_id}",
        "framework": "nextjs",
        "createdAt": created_ms,
        "updatedAt": created_ms + 60_000,
        # undeclared nested objects: must never reach the emitted stream
        "link": {"type": "git", "repo": "example/repo"},
        "latestDeployments": [{"uid": "dpl-1", "state": "READY"}],
    }
    record.update(overrides)
    return record


BOUNDARY_DEPLOYMENTS = [
    make_deployment("dep-0959", 1767261540000),  # before the window
    make_deployment("dep-1000", START_MS),  # exactly at the window start
    make_deployment("dep-1030", 1767263400000),
    make_deployment("dep-1159", 1767268740000),
    make_deployment("dep-1200", END_MS),  # exactly at the window end
]
BOUNDARY_PROJECTS = [
    make_project("prj-0959", 1767261540000),
    make_project("prj-1000", START_MS),
    make_project("prj-1030", 1767263400000),
    make_project("prj-1159", 1767268740000),
    make_project("prj-1200", END_MS),
]
IN_WINDOW_IDS = ["dep-1000", "dep-1030", "dep-1159"]


def _page(records: list[dict[str, Any]], array_key: str, **pagination: Any) -> TransportResponse:
    payload = {array_key: records, "pagination": {"count": len(records), **pagination}}
    return TransportResponse(body=json.dumps(payload).encode())


class ScriptedTransport:
    """Replays canned responses in order and records every call.

    With no ``responses``, answers empty pages for the requested endpoint —
    or raises ``error``/returns ``raw_body`` when given.
    """

    def __init__(
        self,
        responses: list[TransportResponse | Exception] | None = None,
        *,
        error: Exception | None = None,
        raw_body: bytes | None = None,
    ) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self._responses = list(responses) if responses is not None else None
        self._error = error
        self._raw_body = raw_body

    def __call__(self, url: str, headers: Mapping[str, str]) -> TransportResponse:
        self.calls.append((url, dict(headers)))
        if self._responses is not None:
            if not self._responses:
                raise AssertionError(f"unexpected transport call: {url}")
            item = self._responses.pop(0)
            if isinstance(item, Exception):
                raise item
            return item
        if self._error is not None:
            raise self._error
        if self._raw_body is not None:
            return TransportResponse(body=self._raw_body)
        return TransportResponse(body=_empty_page(url))


def _empty_page(url: str) -> bytes:
    key = "deployments" if "/v7/deployments" in url else "projects"
    return json.dumps({key: [], "pagination": {"count": 0}}).encode()


class FakeVercel:
    """Canned implementation of both endpoints with the real API's semantics.

    ``GET /v7/deployments`` filters on the query's ``since``/``until``
    *inclusive* of both bounds (the worst case for the client-side re-check),
    newest-first, and returns ``pagination.next`` = the oldest timestamp on
    the page — fed back as ``until`` by the connector, so pages overlap on
    the boundary record and dedupe must collapse it. ``GET /v10/projects``
    sends no time filter back (the real API has none on creation time) and
    pages with ``from`` = an exclusive continuation timestamp.
    """

    def __init__(
        self,
        deployments: Sequence[dict[str, Any]] = (),
        projects: Sequence[dict[str, Any]] = (),
        *,
        limit: int = 100,
    ) -> None:
        self.deployments = list(deployments)
        self.projects = list(projects)
        self.limit = limit
        self.calls: list[tuple[str, dict[str, str]]] = []

    def __call__(self, url: str, headers: Mapping[str, str]) -> TransportResponse:
        self.calls.append((url, dict(headers)))
        query = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
        limit = int(query.get("limit", [str(self.limit)])[0])
        if "/v7/deployments" in url:
            since = int(query["since"][0])
            until = int(query["until"][0])
            pool = [d for d in self.deployments if since <= d["created"] <= until]
            pool.sort(key=lambda d: d["created"], reverse=True)
            page = pool[:limit]
            pagination: dict[str, Any] = {"count": len(page)}
            if len(pool) > limit:
                pagination["next"] = page[-1]["created"]
            return _page(page, "deployments", **pagination)
        cursor = int(query["from"][0]) if "from" in query else None
        pool = sorted(self.projects, key=lambda p: p.get("createdAt") or 0, reverse=True)
        if cursor is not None:
            pool = [p for p in pool if (p.get("createdAt") or 0) < cursor]
        page = pool[:limit]
        pagination = {"count": len(page)}
        if len(pool) > limit:
            pagination["next"] = page[-1].get("createdAt")
        return _page(page, "projects", **pagination)


def _connector(
    transport: Transport | None = None, *, token: str | None = TOKEN, team_id: str | None = None
) -> VercelConnector:
    if transport is None:
        transport = ScriptedTransport()
    return VercelConnector(token, team_id, transport=transport)


def _rows_of(batches: Iterable[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


def _http_error(
    url: str, code: int, body: bytes, headers: dict[str, str] | None = None
) -> urllib.error.HTTPError:
    msg = Message()
    for key, value in (headers or {}).items():
        msg[key] = value
    return urllib.error.HTTPError(url, code, "Error", msg, io.BytesIO(body))


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_VERCEL_TOKEN", raising=False)
    monkeypatch.delenv("BALT_VERCEL_TEAM_ID", raising=False)


# --- declarations and configuration (1.1, 1.2, 2.1) -------------------------


def test_streams_returns_exactly_the_two_declared_specs() -> None:
    connector = VercelConnector()
    assert connector.streams() == (DEPLOYMENTS_SPEC, PROJECTS_SPEC)
    for spec in (DEPLOYMENTS_SPEC, PROJECTS_SPEC):
        assert spec.write_mode == "overwrite_partition"
        assert spec.partition_by == ("event_date",)
        assert spec.schema.get_field_index("event_date") >= 0


def test_stream_spec_rejects_non_utc_timestamps() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(
            name="naive-ts",
            schema=pa.schema([pa.field("ts", pa.timestamp("us", tz="US/Eastern"))]),
        )


def test_stream_spec_rejects_partition_column_outside_schema() -> None:
    with pytest.raises(ValueError, match="not in schema"):
        StreamSpec(
            name="bad-partition",
            schema=pa.schema([pa.field("id", pa.string())]),
            partition_by=("event_date",),
        )


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_VERCEL_TOKEN", "env-token")
    monkeypatch.setenv("BALT_VERCEL_TEAM_ID", "env-team")
    settings = VercelSettings()  # no connector involved: pure env load
    assert settings.token == "env-token"
    assert settings.team_id == "env-team"
    token_doc = VercelSettings.model_fields["token"].description or ""
    team_doc = VercelSettings.model_fields["team_id"].description or ""
    assert "BALT_VERCEL_TOKEN" in token_doc
    assert "BALT_VERCEL_TEAM_ID" in team_doc


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_VERCEL_TOKEN", "env-token")
    monkeypatch.setenv("BALT_VERCEL_TEAM_ID", "env-team")
    transport = FakeVercel(deployments=BOUNDARY_DEPLOYMENTS)
    connector = _connector(transport, token=None, team_id=None)
    list(connector.extract("deployments", WINDOW))
    url, headers = transport.calls[0]
    query = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
    assert headers["Authorization"] == "Bearer env-token"
    assert query["teamId"] == ["env-team"]


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_VERCEL_TOKEN", "env-token")
    monkeypatch.setenv("BALT_VERCEL_TEAM_ID", "env-team")
    transport = FakeVercel(deployments=BOUNDARY_DEPLOYMENTS)
    connector = _connector(transport, token="ctor-token", team_id="ctor-team")
    list(connector.extract("deployments", WINDOW))
    url, headers = transport.calls[0]
    query = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
    assert headers["Authorization"] == "Bearer ctor-token"
    assert query["teamId"] == ["ctor-team"]


def test_missing_token_names_environment_variable() -> None:
    transport = ScriptedTransport()
    connector = _connector(transport, token=None)
    with pytest.raises(ValueError, match="BALT_VERCEL_TOKEN"):
        connector.extract("deployments", WINDOW)
    assert transport.calls == []  # config fails before any request


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("events", WINDOW)
    assert "'deployments'" in str(excinfo.value)
    assert "'projects'" in str(excinfo.value)


# --- request construction (2.2) ---------------------------------------------


def test_deployments_query_carries_bounds_limit_team_and_auth() -> None:
    transport = FakeVercel(deployments=BOUNDARY_DEPLOYMENTS)
    connector = _connector(transport, team_id=TEAM_ID)
    list(connector.extract("deployments", WINDOW))
    url, headers = transport.calls[0]
    parsed = urllib.parse.urlparse(url)
    assert f"{parsed.scheme}://{parsed.netloc}{parsed.path}" == (
        "https://api.vercel.com/v7/deployments"
    )
    query = urllib.parse.parse_qs(parsed.query)
    assert query["since"] == ["1767261600000"]
    assert query["until"] == ["1767268800000"]
    assert query["limit"] == ["100"]
    assert query["teamId"] == [TEAM_ID]
    assert headers["Authorization"] == f"Bearer {TOKEN}"
    assert headers["Accept"] == "application/json"


def test_projects_query_has_limit_team_and_no_time_filter() -> None:
    transport = FakeVercel(projects=BOUNDARY_PROJECTS)
    connector = _connector(transport, team_id=TEAM_ID)
    list(connector.extract("projects", WINDOW))
    url, headers = transport.calls[0]
    parsed = urllib.parse.urlparse(url)
    assert f"{parsed.scheme}://{parsed.netloc}{parsed.path}" == "https://api.vercel.com/v10/projects"
    query = urllib.parse.parse_qs(parsed.query)
    assert query["limit"] == ["100"]
    assert query["teamId"] == [TEAM_ID]
    # the API's time filters key on updated time, so none is sent
    assert "since" not in query
    assert "until" not in query
    assert "from" not in query
    assert headers["Authorization"] == f"Bearer {TOKEN}"


def test_no_team_omits_team_id_parameter() -> None:
    transport = FakeVercel(deployments=BOUNDARY_DEPLOYMENTS)
    list(_connector(transport).extract("deployments", WINDOW))
    query = urllib.parse.parse_qs(urllib.parse.urlparse(transport.calls[0][0]).query)
    assert "teamId" not in query


# --- window semantics (2.2) -------------------------------------------------


def test_half_open_window_filters_both_boundaries() -> None:
    transport = FakeVercel(deployments=BOUNDARY_DEPLOYMENTS, projects=BOUNDARY_PROJECTS)
    connector = _connector(transport)
    deployments = _rows_of(connector.extract("deployments", WINDOW))
    projects = _rows_of(connector.extract("projects", WINDOW))
    assert [row["id"] for row in deployments] == IN_WINDOW_IDS
    assert [row["id"] for row in projects] == [
        "prj-1000",
        "prj-1030",
        "prj-1159",
    ]


def test_client_side_recheck_drops_records_the_server_sent() -> None:
    # a pre-filter is not contractual: out-of-window records must be re-checked away
    transport = ScriptedTransport(
        [
            _page(
                [
                    make_deployment("dep-0959", 1767261540000),
                    make_deployment("dep-1030", 1767263400000),
                    make_deployment("dep-1200", END_MS),
                ],
                "deployments",
            )
        ]
    )
    rows = _rows_of(_connector(transport).extract("deployments", WINDOW))
    assert [row["id"] for row in rows] == ["dep-1030"]


def test_historical_window_is_independent_of_now() -> None:
    historical = ExtractWindow(
        start=datetime(2024, 3, 5, tzinfo=UTC), end=datetime(2024, 3, 6, tzinfo=UTC)
    )
    old_ms = _ms(datetime(2024, 3, 5, 12, tzinfo=UTC))
    transport = FakeVercel(
        deployments=[
            make_deployment("old-1", old_ms),
            make_deployment("new-1", 1767263400000),
        ]
    )
    rows = _rows_of(_connector(transport).extract("deployments", historical))
    assert [row["id"] for row in rows] == ["old-1"]


def test_missing_or_null_window_time_excludes_record_without_raising() -> None:
    without_created = make_deployment("dep-no-created", START_MS)
    del without_created["created"]
    null_created = make_deployment("dep-null-created", START_MS, created=None)
    null_project = make_project("prj-null", START_MS, createdAt=None)
    transport = ScriptedTransport(
        [
            _page(
                [without_created, null_created, make_deployment("dep-ok", 1767263400000)],
                "deployments",
            ),
            _page([null_project, make_project("prj-ok", 1767263400000)], "projects"),
        ]
    )
    connector = _connector(transport)
    assert [row["id"] for row in _rows_of(connector.extract("deployments", WINDOW))] == ["dep-ok"]
    assert [row["id"] for row in _rows_of(connector.extract("projects", WINDOW))] == ["prj-ok"]


def test_non_integer_window_time_raises_naming_stream_and_column() -> None:
    transport = ScriptedTransport(
        [_page([make_deployment("dep-bad", START_MS, created="2026-01-01T10:30:00Z")], "deployments")]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="stream 'deployments': field 'created_at'"):
        emitted.extend(_connector(transport).extract("deployments", WINDOW))
    assert emitted == []


def test_event_date_derived_from_created_at() -> None:
    transport = FakeVercel(deployments=BOUNDARY_DEPLOYMENTS, projects=BOUNDARY_PROJECTS)
    connector = _connector(transport)
    for stream in ("deployments", "projects"):
        rows = _rows_of(connector.extract(stream, WINDOW))
        assert rows
        for row in rows:
            assert row["event_date"] == row["created_at"].date()


def test_created_at_ties_break_on_id() -> None:
    transport = FakeVercel(
        deployments=[
            make_deployment("dep-b", 1767263400000),
            make_deployment("dep-a", 1767263400000),
        ]
    )
    rows = _rows_of(_connector(transport).extract("deployments", WINDOW))
    assert [row["id"] for row in rows] == ["dep-a", "dep-b"]


# --- pagination (2.2) -------------------------------------------------------


def test_deployments_cursor_absent_ends_paging() -> None:
    transport = ScriptedTransport([_page([make_deployment("dep-1030", 1767263400000)], "deployments")])
    rows = _rows_of(_connector(transport).extract("deployments", WINDOW))
    assert len(transport.calls) == 1
    assert len(rows) == 1


@pytest.mark.parametrize("cursor", [START_MS, START_MS - 1])
def test_deployments_cursor_at_or_before_window_start_ends_paging(cursor: int) -> None:
    transport = ScriptedTransport([_page([], "deployments", next=cursor)])
    list(_connector(transport).extract("deployments", WINDOW))
    assert len(transport.calls) == 1  # no further page is requested


def test_deployments_repeated_cursor_cannot_loop() -> None:
    cursor = START_MS + 10_000
    transport = ScriptedTransport(
        [_page([], "deployments", next=cursor), _page([], "deployments", next=cursor)]
    )
    list(_connector(transport).extract("deployments", WINDOW))
    assert len(transport.calls) == 2  # the repeated cursor stops the walk


def test_deployments_multi_page_walks_all_pages_once() -> None:
    deployments = [
        make_deployment(f"b-{i:04d}", START_MS + 1_000 * (i + 1)) for i in range(250)
    ]
    transport = FakeVercel(deployments=deployments)
    rows = _rows_of(_connector(transport).extract("deployments", WINDOW))
    assert len(transport.calls) == 3  # 100-row pages until the cursor runs out
    assert [row["id"] for row in rows] == [f"b-{i:04d}" for i in range(250)]


def test_page_overlap_is_deduplicated_by_id() -> None:
    dep = make_deployment("dep-1030", 1767263400000)
    transport = ScriptedTransport(
        [
            _page([dep], "deployments", next=START_MS + 10_000),
            _page([dep], "deployments"),
        ]
    )
    rows = _rows_of(_connector(transport).extract("deployments", WINDOW))
    assert len(transport.calls) == 2
    assert [row["id"] for row in rows] == ["dep-1030"]


def test_projects_continuation_cursor_walks_all_pages() -> None:
    transport = ScriptedTransport(
        [
            _page([make_project("prj-1", 1767261660000)], "projects", next="cursor-2"),
            _page([make_project("prj-2", 1767261720000)], "projects", next="cursor-3"),
            _page([make_project("prj-3", 1767261780000)], "projects"),
        ]
    )
    rows = _rows_of(_connector(transport).extract("projects", WINDOW))
    assert len(transport.calls) == 3
    assert urllib.parse.parse_qs(urllib.parse.urlparse(transport.calls[1][0]).query)["from"] == [
        "cursor-2"
    ]
    assert urllib.parse.parse_qs(urllib.parse.urlparse(transport.calls[2][0]).query)["from"] == [
        "cursor-3"
    ]
    assert [row["id"] for row in rows] == ["prj-1", "prj-2", "prj-3"]


def test_projects_repeated_cursor_stops() -> None:
    transport = ScriptedTransport(
        [
            _page([make_project("prj-1", 1767261660000)], "projects", next="cursor-2"),
            _page([make_project("prj-2", 1767261720000)], "projects", next="cursor-2"),
        ]
    )
    list(_connector(transport).extract("projects", WINDOW))
    assert len(transport.calls) == 2


def test_later_page_failure_emits_zero_batches() -> None:
    page_one = _page([make_deployment("dep-1030", 1767263400000)], "deployments", next=START_MS + 10_000)
    failure = _http_error("https://api.vercel.com/v7/deployments", 500, b"upstream exploded")
    transport = ScriptedTransport([page_one, failure])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(VercelAPIError, match="500"):
        emitted.extend(_connector(transport).extract("deployments", WINDOW))
    assert emitted == []


# --- deterministic batching (2.2) -------------------------------------------


def test_batches_slice_at_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.vercel.connector._BATCH_ROWS", 2)
    transport = FakeVercel(deployments=BOUNDARY_DEPLOYMENTS)
    batches = list(_connector(transport).extract("deployments", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 1]


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") -----


def test_1_populated_window_matches_spec() -> None:
    """Case 1 — populated windows for both streams matching spec.schema."""
    transport = FakeVercel(deployments=BOUNDARY_DEPLOYMENTS, projects=BOUNDARY_PROJECTS)
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"deployments": 3, "projects": 3}


def test_1_populated_window_projects_exact_row() -> None:
    transport = FakeVercel(deployments=BOUNDARY_DEPLOYMENTS, projects=BOUNDARY_PROJECTS)
    rows = _rows_of(_connector(transport).extract("projects", WINDOW))
    assert rows[1] == {
        "id": "prj-1030",
        "name": "project-prj-1030",
        "account_id": "acct_example",
        "framework": "nextjs",
        "created_at": datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
        "event_date": datetime(2026, 1, 1).date(),
    }


def test_1_populated_window_deployments_exact_row() -> None:
    transport = FakeVercel(deployments=BOUNDARY_DEPLOYMENTS)
    rows = _rows_of(_connector(transport).extract("deployments", WINDOW))
    assert rows[1] == {
        "id": "dep-1030",
        "project_id": "prj_example",
        "name": "example-app",
        "url": "https://example-app-dep-1030.vercel.app",
        "ready_state": "READY",
        "state": "NORMAL",
        "target": "production",
        "created_at": datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
        "ready_at": datetime(2026, 1, 1, 10, 31, tzinfo=UTC),
        "event_date": datetime(2026, 1, 1).date(),
    }


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    connector = _connector()  # default scripted transport answers empty pages
    assert list(connector.extract("deployments", WINDOW)) == []
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"deployments": 0, "projects": 0}
    reader = as_batch_reader(DEPLOYMENTS_SPEC, connector.extract("deployments", WINDOW))
    assert reader.schema.equals(DEPLOYMENTS_SPEC.schema, check_metadata=False)
    assert reader.read_all().num_rows == 0
    reader.close()


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    transport = FakeVercel(deployments=BOUNDARY_DEPLOYMENTS, projects=BOUNDARY_PROJECTS)
    connector = _connector(transport)
    first = list(connector.extract("deployments", WINDOW))
    second = list(connector.extract("deployments", WINDOW))
    assert first and second
    assert pa.Table.from_batches(first).equals(pa.Table.from_batches(second))


def test_4_error_handling_missing_config() -> None:
    """Case 4a — missing configuration raises naming the env var, zero batches."""
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="BALT_VERCEL_TOKEN"):
        emitted.extend(_connector(token=None).extract("deployments", WINDOW))
    assert emitted == []


@pytest.mark.parametrize("code", [401, 403])
def test_4_error_handling_auth_failure(code: int) -> None:
    """Case 4b — 401/403 identify endpoint, status, and the config to check."""
    url = "https://api.vercel.com/v7/deployments?since=1"
    transport = ScriptedTransport(error=_http_error(url, code, b'{"error": "forbidden"}'))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(VercelAPIError) as excinfo:
        emitted.extend(_connector(transport).extract("deployments", WINDOW))
    message = str(excinfo.value)
    assert str(code) in message
    assert url in message
    assert "BALT_VERCEL_TOKEN" in message
    assert "BALT_VERCEL_TEAM_ID" in message
    assert emitted == []


def test_4_error_handling_rate_limit_surfaces_headers_without_retry() -> None:
    """Case 4c — HTTP 429 surfaces Retry-After + X-RateLimit-* verbatim, no retry."""
    url = "https://api.vercel.com/v7/deployments?since=1"
    transport = ScriptedTransport(
        error=_http_error(
            url,
            429,
            b'{"error": {"code": "rate_limit_exceeded"}}',
            {
                "Retry-After": "30",
                "X-RateLimit-Limit": "1000",
                "X-RateLimit-Remaining": "0",
                "X-RateLimit-Reset": "1767228800",
            },
        )
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(VercelAPIError) as excinfo:
        emitted.extend(_connector(transport).extract("deployments", WINDOW))
    message = str(excinfo.value)
    assert "429" in message
    assert "Retry-After=30" in message
    assert "X-RateLimit-Limit=1000" in message
    assert "X-RateLimit-Remaining=0" in message
    assert "X-RateLimit-Reset=1767228800" in message
    assert len(transport.calls) == 1  # no in-process retry
    assert emitted == []


def test_4_error_handling_malformed_json_body() -> None:
    """Case 4d — a body that is not valid JSON raises naming the endpoint."""
    transport = ScriptedTransport(raw_body=b"<html>not json</html>")
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="not valid JSON") as excinfo:
        emitted.extend(_connector(transport).extract("deployments", WINDOW))
    assert transport.calls[0][0] in str(excinfo.value)
    assert emitted == []


def test_4_error_handling_missing_documented_array() -> None:
    """Case 4e — valid JSON without the documented array raises naming the endpoint."""
    transport = ScriptedTransport(raw_body=b'{"message": "ok"}')
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="missing the documented 'deployments' array") as excinfo:
        emitted.extend(_connector(transport).extract("deployments", WINDOW))
    assert transport.calls[0][0] in str(excinfo.value)
    assert emitted == []


def test_5_extra_source_fields_leave_stream_unchanged() -> None:
    """Case 5a — source fields added after the spec was declared are dropped."""
    transport = FakeVercel(deployments=BOUNDARY_DEPLOYMENTS)
    batches = list(_connector(transport).extract("deployments", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(DEPLOYMENTS_SPEC.schema, check_metadata=False)
    row = batches[0].to_pylist()[0]
    for dropped in ("uid", "creator", "team", "meta"):
        assert dropped not in batches[0].schema.names
        assert dropped not in row


def test_5_declared_column_missing_from_page_raises_zero_batches() -> None:
    """Case 5b — a declared column absent from every record raises, never NULL-fills."""
    incomplete = []
    for record in BOUNDARY_DEPLOYMENTS:
        del record["readyState"]
        incomplete.append(record)
    transport = ScriptedTransport([_page(incomplete, "deployments")])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="stream 'deployments': declared field 'ready_state'"):
        emitted.extend(_connector(transport).extract("deployments", WINDOW))
    assert emitted == []


def test_declared_column_missing_from_one_record_is_null_filled() -> None:
    # presence is per page: a column absent from some records is record-level sparsity
    without_state = make_deployment("dep-no-state", 1767263400000)
    del without_state["state"]
    transport = FakeVercel(
        deployments=[make_deployment("dep-1000", START_MS), without_state]
    )
    by_id = {row["id"]: row for row in _rows_of(_connector(transport).extract("deployments", WINDOW))}
    assert by_id["dep-1000"]["state"] == "NORMAL"
    assert by_id["dep-no-state"]["state"] is None


# --- failure translation (task 2.1) -----------------------------------------


def test_non_2xx_includes_status_endpoint_and_body_snippet() -> None:
    url = "https://api.vercel.com/v10/projects?limit=100"
    transport = ScriptedTransport(error=_http_error(url, 500, b"upstream exploded"))
    connector = _connector(transport)
    with pytest.raises(VercelAPIError) as excinfo:
        connector.extract("projects", WINDOW)
    message = str(excinfo.value)
    assert "500" in message
    assert url in message
    assert "upstream exploded" in message


def test_transport_failure_raises_chained_connection_error() -> None:
    transport = ScriptedTransport(error=urllib.error.URLError("name resolution failed"))
    with pytest.raises(ConnectionError, match="name resolution failed") as excinfo:
        _connector(transport).extract("deployments", WINDOW)
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)
