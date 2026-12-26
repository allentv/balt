"""Unit tests for the Buildkite connector: checklist cases + drift + deep-page split.

All HTTP goes through ``FakeTransport``, a canned implementation of
``GET /api/v2/organizations/{org}/builds`` with the real API's semantics
(newest-first pages, ``Link`` headers, ISO-8601 window bounds, and the
``page × per_page > 1000`` deep-page rejection). Fixtures are sanitized
inline payloads; no network is ever touched.
"""

import io
import json
import urllib.error
import urllib.parse
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from email.message import Message
from typing import Any

import pyarrow as pa
import pytest

from balt import ExtractWindow, StreamSpec, as_batch_reader
from balt.connectors.buildkite import BUILDS_SPEC, BuildkiteConnector, BuildkiteSettings
from balt.connectors.buildkite.connector import BuildkiteAPIError, TransportResponse
from balt.testing import assert_connector_contract

UTC = timezone.utc

API_TOKEN = "sanitized-buildkite-token"
ORG_SLUG = "example-org"

WINDOW = ExtractWindow(
    start=datetime(2026, 6, 1, 10, tzinfo=UTC),
    end=datetime(2026, 6, 1, 12, tzinfo=UTC),
    partition_column="event_date",
)


def make_build(build_id: str, created_at: str, **overrides: Any) -> dict[str, Any]:
    """One sanitized Buildkite build payload; ``overrides`` inject extras or nulls."""
    build: dict[str, Any] = {
        "id": build_id,
        "number": "17",
        "state": "passed",
        "message": "Sanitized commit message",
        "web_url": f"https://buildkite.example.com/example-org/builds/{build_id}",
        "branch": "main",
        "sha": "0123456789abcdef0123456789abcdef01234567",
        "created_at": created_at,
        "started_at": created_at,
        "finished_at": created_at,
        # undeclared source fields: must never reach the emitted stream
        "uuid": "00000000-0000-0000-0000-00000000beef",
        "meta_data": {"pipeline_uploads": "1"},
        "tags": ["ci"],
        "pipeline": {"id": "pipe-1", "slug": "example-pipeline", "name": "Example Pipeline"},
        "creator": {"id": "user-1", "name": "Ada Example", "email": "ada@example.com"},
    }
    build.update(overrides)
    return build


BOUNDARY_BUILDS = [
    make_build("b-0959", "2026-06-01T09:59:00.000Z"),
    make_build("b-1000", "2026-06-01T10:00:00.000Z"),
    make_build("b-1030", "2026-06-01T10:30:00.000Z"),
    make_build("b-1159", "2026-06-01T11:59:00.000Z"),
    make_build("b-1200", "2026-06-01T12:00:00.000Z"),
]
POPULATED_BUILDS = BOUNDARY_BUILDS  # 3 of the 5 fall inside WINDOW


def _http_error(url: str, code: int, body: bytes) -> urllib.error.HTTPError:
    return urllib.error.HTTPError(url, code, "Error", Message(), io.BytesIO(body))


class FakeTransport:
    """Canned list-builds endpoint honoring the real API's pagination rules.

    Serves window-filtered builds newest-first, emits ``Link: rel="next"``
    while pages remain (``link_headers=False`` exercises the short-page
    fallback), and rejects ``page * per_page > deep_page_threshold`` with the
    API's documented deep-page message.
    """

    def __init__(
        self,
        builds: list[dict[str, Any]],
        *,
        link_headers: bool = True,
        deep_page_threshold: int = 1_000,
        page_error: urllib.error.HTTPError | None = None,
        url_error: urllib.error.URLError | None = None,
        raw_body: bytes | None = None,
    ) -> None:
        self.builds = builds
        self.link_headers = link_headers
        self.deep_page_threshold = deep_page_threshold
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
        start = datetime.fromisoformat(query["created_from"][0])
        end = datetime.fromisoformat(query["created_to"][0])
        page = int(query["page"][0])
        per_page = int(query["per_page"][0])
        if page * per_page > self.deep_page_threshold:
            raise _http_error(
                url, 400, b'{"message": "Listing builds this deep is not supported"}'
            )
        in_window = [
            build
            for build in self.builds
            if start <= datetime.fromisoformat(build["created_at"].replace("Z", "+00:00")) < end
        ]
        in_window.sort(key=lambda build: build["created_at"], reverse=True)
        chunk = in_window[(page - 1) * per_page : page * per_page]
        link = None
        if self.link_headers and page * per_page < len(in_window):
            parsed = urllib.parse.urlparse(url)
            next_query = dict(urllib.parse.parse_qsl(parsed.query))
            next_query["page"] = str(page + 1)
            next_url = urllib.parse.urlunparse(
                parsed._replace(query=urllib.parse.urlencode(next_query))
            )
            link = f'<{next_url}>; rel="next"'
        return TransportResponse(body=json.dumps(chunk).encode(), link=link)


def _connector(builds: list[dict[str, Any]]) -> BuildkiteConnector:
    return BuildkiteConnector(
        api_token=API_TOKEN, org_slug=ORG_SLUG, transport=FakeTransport(builds)
    )


def _rows(
    connector: BuildkiteConnector, window: ExtractWindow = WINDOW
) -> list[dict[str, Any]]:
    return [
        row for batch in connector.extract("builds", window) for row in batch.to_pylist()
    ]


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_BUILDKITE_API_TOKEN", raising=False)
    monkeypatch.delenv("BALT_BUILDKITE_ORG_SLUG", raising=False)


# --- declarations and configuration (1.1, 1.2) ------------------------------


def test_streams_declares_partitioned_builds_stream() -> None:
    connector = _connector([])
    assert [spec.name for spec in connector.streams()] == ["builds"]
    assert BUILDS_SPEC.partition_by == ("event_date",)
    assert BUILDS_SPEC.write_mode == "overwrite_partition"
    assert BUILDS_SPEC.schema.get_field_index("event_date") >= 0


def test_stream_spec_rejects_non_utc_timestamps() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(
            name="naive-ts",
            schema=pa.schema([pa.field("ts", pa.timestamp("us", tz="US/Eastern"))]),
        )


def test_env_used_when_constructor_omits_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_BUILDKITE_API_TOKEN", "env-token")
    monkeypatch.setenv("BALT_BUILDKITE_ORG_SLUG", "env-org")
    transport = FakeTransport(POPULATED_BUILDS)
    connector = BuildkiteConnector(transport=transport)
    list(connector.extract("builds", WINDOW))
    url, headers = transport.calls[0]
    assert headers["Authorization"] == "Bearer env-token"
    assert "/organizations/env-org/builds" in url


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_BUILDKITE_API_TOKEN", "env-token")
    monkeypatch.setenv("BALT_BUILDKITE_ORG_SLUG", "env-org")
    transport = FakeTransport(POPULATED_BUILDS)
    connector = BuildkiteConnector(
        api_token="ctor-token", org_slug="ctor-org", transport=transport
    )
    list(connector.extract("builds", WINDOW))
    url, headers = transport.calls[0]
    assert headers["Authorization"] == "Bearer ctor-token"
    assert "/organizations/ctor-org/builds" in url


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_BUILDKITE_API_TOKEN", "settings-token")
    monkeypatch.setenv("BALT_BUILDKITE_ORG_SLUG", "settings-org")
    settings = BuildkiteSettings()  # no connector involved: pure env load
    assert settings.api_token == "settings-token"
    assert settings.org_slug == "settings-org"
    token_doc = BuildkiteSettings.model_fields["api_token"].description or ""
    org_doc = BuildkiteSettings.model_fields["org_slug"].description or ""
    assert "BALT_BUILDKITE_API_TOKEN" in token_doc
    assert "BALT_BUILDKITE_ORG_SLUG" in org_doc


def test_missing_token_names_environment_variable() -> None:
    connector = BuildkiteConnector(org_slug=ORG_SLUG, transport=FakeTransport([]))
    with pytest.raises(ValueError, match="BALT_BUILDKITE_API_TOKEN"):
        connector.extract("builds", WINDOW)


def test_missing_org_slug_names_environment_variable() -> None:
    connector = BuildkiteConnector(api_token=API_TOKEN, transport=FakeTransport([]))
    with pytest.raises(ValueError, match="BALT_BUILDKITE_ORG_SLUG"):
        connector.extract("builds", WINDOW)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector([]).extract("pipelines", WINDOW)
    assert "builds" in str(excinfo.value)


# --- request construction (2.1) --------------------------------------------


def test_request_carries_auth_endpoint_and_window_bounds() -> None:
    transport = FakeTransport(POPULATED_BUILDS)
    connector = BuildkiteConnector(api_token=API_TOKEN, org_slug=ORG_SLUG, transport=transport)
    list(connector.extract("builds", WINDOW))
    url, headers = transport.calls[0]
    parsed = urllib.parse.urlparse(url)
    assert f"{parsed.scheme}://{parsed.netloc}{parsed.path}" == (
        "https://api.buildkite.com/api/v2/organizations/example-org/builds"
    )
    query = urllib.parse.parse_qs(parsed.query)
    assert query["created_from"] == [WINDOW.start.isoformat()]
    assert query["created_to"] == [WINDOW.end.isoformat()]
    assert query["per_page"] == ["100"]
    assert query["page"] == ["1"]
    assert headers["Authorization"] == f"Bearer {API_TOKEN}"


# --- window semantics and pagination (2.2) ---------------------------------


def test_half_open_window_filters_both_boundaries() -> None:
    rows = _rows(_connector(BOUNDARY_BUILDS))
    assert [row["id"] for row in rows] == ["b-1000", "b-1030", "b-1159"]


def test_historical_window_is_independent_of_now() -> None:
    historical = ExtractWindow(
        start=datetime(2024, 3, 5, tzinfo=UTC), end=datetime(2024, 3, 6, tzinfo=UTC)
    )
    builds = [
        make_build("old-1", "2024-03-05T12:00:00.000Z"),
        make_build("old-2", "2024-03-06T12:00:00.000Z"),
        make_build("new-1", "2026-06-01T10:30:00.000Z"),
    ]
    rows = _rows(_connector(builds), historical)
    assert [row["id"] for row in rows] == ["old-1"]


def test_multi_page_fetch_emits_all_builds_once_in_order() -> None:
    builds = [
        make_build(f"b-{i:04d}", (WINDOW.start + timedelta(seconds=20 * i)).isoformat())
        for i in range(250)
    ]
    transport = FakeTransport(builds)
    connector = BuildkiteConnector(api_token=API_TOKEN, org_slug=ORG_SLUG, transport=transport)
    rows = _rows(connector)
    assert len(transport.calls) == 3  # Link rel="next" followed across pages
    assert [row["id"] for row in rows] == [f"b-{i:04d}" for i in range(250)]


def test_short_page_without_link_header_ends_iteration() -> None:
    builds = [
        make_build(f"b-{i:04d}", (WINDOW.start + timedelta(seconds=40 * i)).isoformat())
        for i in range(150)
    ]
    transport = FakeTransport(builds, link_headers=False)
    connector = BuildkiteConnector(api_token=API_TOKEN, org_slug=ORG_SLUG, transport=transport)
    rows = _rows(connector)
    assert len(transport.calls) == 2  # page 2 is short -> fallback stop
    assert [row["id"] for row in rows] == [f"b-{i:04d}" for i in range(150)]


def test_created_at_ties_break_on_build_id() -> None:
    builds = [
        make_build("b-2", "2026-06-01T10:30:00.000Z"),
        make_build("b-1", "2026-06-01T10:30:00.000Z"),
    ]
    rows = _rows(_connector(builds))
    assert [row["id"] for row in rows] == ["b-1", "b-2"]


def test_event_date_derived_from_created_at() -> None:
    rows = _rows(_connector(POPULATED_BUILDS))
    assert rows
    for row in rows:
        assert row["event_date"] == row["created_at"].date()


def test_missing_declared_field_raises_with_zero_batches() -> None:
    build = make_build("b-1", "2026-06-01T10:30:00.000Z")
    del build["finished_at"]
    connector = _connector([build])
    with pytest.raises(ValueError, match="stream 'builds': declared field 'finished_at'"):
        connector.extract("builds", WINDOW)  # raises eagerly: zero batches emitted


def test_extra_response_fields_are_dropped() -> None:
    build = make_build(
        "b-1", "2026-06-01T10:30:00.000Z", linked_agents=False, repository={"provider": "git"}
    )
    connector = _connector([build])
    batches = list(connector.extract("builds", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(BUILDS_SPEC.schema, check_metadata=False)
    assert "linked_agents" not in batches[0].schema.names
    row = batches[0].to_pylist()[0]
    assert "linked_agents" not in row
    assert "repository" not in row
    assert row["pipeline.slug"] == "example-pipeline"
    assert row["creator.email"] == "ada@example.com"


def test_null_finished_at_is_record_level_sparsity() -> None:
    builds = [
        make_build("b-1", "2026-06-01T10:30:00.000Z", finished_at=None),
        make_build("b-2", "2026-06-01T10:45:00.000Z"),
    ]
    by_id = {row["id"]: row for row in _rows(_connector(builds))}
    assert by_id["b-1"]["finished_at"] is None
    assert by_id["b-2"]["finished_at"] is not None


# --- deep-page recovery by time splitting (2.3) -----------------------------


def test_deep_page_budget_splits_window_without_duplicates() -> None:
    # one build per minute over 1200 minutes: beyond the 1000-row linear budget
    start = datetime(2026, 6, 1, 0, tzinfo=UTC)
    window = ExtractWindow(start=start, end=start + timedelta(minutes=1200))
    builds = [
        make_build(f"b-{i:04d}", (start + timedelta(minutes=i)).isoformat())
        for i in range(1200)
    ]
    transport = FakeTransport(builds)  # default threshold: page * per_page > 1000
    connector = BuildkiteConnector(api_token=API_TOKEN, org_slug=ORG_SLUG, transport=transport)
    rows = _rows(connector, window)
    assert [row["id"] for row in rows] == [f"b-{i:04d}" for i in range(1200)]
    queried_starts = {
        urllib.parse.parse_qs(urllib.parse.urlparse(url).query)["created_from"][0]
        for url, _ in transport.calls
    }
    assert len(queried_starts) > 1  # the window was split into sub-windows
    assert start.isoformat() in queried_starts  # the original window was queried first


def test_deep_page_rejection_from_server_splits_window() -> None:
    # the server rejects earlier than the client budget (threshold 200), so
    # recovery must react to the API's deep-page rejection mid-pagination
    start = datetime(2026, 6, 2, 0, tzinfo=UTC)
    window = ExtractWindow(start=start, end=start + timedelta(minutes=500))
    builds = [
        make_build(f"b-{i:04d}", (start + timedelta(minutes=i)).isoformat())
        for i in range(500)
    ]
    transport = FakeTransport(builds, deep_page_threshold=200)
    connector = BuildkiteConnector(api_token=API_TOKEN, org_slug=ORG_SLUG, transport=transport)
    rows = _rows(connector, window)
    assert [row["id"] for row in rows] == [f"b-{i:04d}" for i in range(500)]


# --- failure translation (3.1) ----------------------------------------------


@pytest.mark.parametrize("code", [401, 403])
def test_auth_failure_raises_with_status_and_endpoint(code: int) -> None:
    transport = FakeTransport(
        POPULATED_BUILDS, page_error=_http_error("https://api.buildkite.com/x", code, b"denied")
    )
    connector = BuildkiteConnector(api_token=API_TOKEN, org_slug=ORG_SLUG, transport=transport)
    with pytest.raises(BuildkiteAPIError) as excinfo:
        connector.extract("builds", WINDOW)
    message = str(excinfo.value)
    assert str(code) in message
    assert transport.calls[0][0] in message  # endpoint


def test_non_2xx_includes_status_endpoint_and_body_snippet() -> None:
    transport = FakeTransport(
        POPULATED_BUILDS,
        page_error=_http_error("https://api.buildkite.com/x", 500, b"upstream exploded"),
    )
    connector = BuildkiteConnector(api_token=API_TOKEN, org_slug=ORG_SLUG, transport=transport)
    with pytest.raises(BuildkiteAPIError) as excinfo:
        connector.extract("builds", WINDOW)
    message = str(excinfo.value)
    assert "500" in message
    assert transport.calls[0][0] in message
    assert "upstream exploded" in message


def test_transport_failure_raises_connection_error() -> None:
    transport = FakeTransport([], url_error=urllib.error.URLError("name resolution failed"))
    connector = BuildkiteConnector(api_token=API_TOKEN, org_slug=ORG_SLUG, transport=transport)
    with pytest.raises(ConnectionError, match="name resolution failed"):
        connector.extract("builds", WINDOW)


def test_malformed_json_raises_value_error() -> None:
    transport = FakeTransport(POPULATED_BUILDS, raw_body=b"<html>not json</html>")
    connector = BuildkiteConnector(api_token=API_TOKEN, org_slug=ORG_SLUG, transport=transport)
    with pytest.raises(ValueError, match="not valid JSON"):
        connector.extract("builds", WINDOW)


def test_non_array_payload_raises_value_error() -> None:
    transport = FakeTransport(POPULATED_BUILDS, raw_body=b'{"message": "ok"}')
    connector = BuildkiteConnector(api_token=API_TOKEN, org_slug=ORG_SLUG, transport=transport)
    with pytest.raises(ValueError, match="not a JSON array"):
        connector.extract("builds", WINDOW)


def test_failed_page_emits_zero_batches() -> None:
    transport = FakeTransport(
        POPULATED_BUILDS,
        page_error=_http_error("https://api.buildkite.com/x", 401, b"bad token"),
    )
    connector = BuildkiteConnector(api_token=API_TOKEN, org_slug=ORG_SLUG, transport=transport)
    with pytest.raises(BuildkiteAPIError):
        connector.extract("builds", WINDOW)  # fails before returning an iterator


# --- contract acceptance (4.1-4.4) ------------------------------------------


def test_populated_window_passes_contract() -> None:
    counts = assert_connector_contract(_connector(POPULATED_BUILDS), WINDOW)
    assert counts == {"builds": 3}


def test_empty_window_yields_valid_zero_row_stream() -> None:
    counts = assert_connector_contract(_connector([]), WINDOW)
    assert counts == {"builds": 0}
    reader = as_batch_reader(BUILDS_SPEC, _connector([]).extract("builds", WINDOW))
    assert reader.schema.equals(BUILDS_SPEC.schema, check_metadata=False)
    assert reader.read_all().num_rows == 0
    reader.close()


def test_idempotent_rerun_emits_identical_batches() -> None:
    first = list(_connector(POPULATED_BUILDS).extract("builds", WINDOW))
    second = list(_connector(POPULATED_BUILDS).extract("builds", WINDOW))
    assert first and second
    assert pa.Table.from_batches(first).equals(pa.Table.from_batches(second))


def test_undeclared_field_added_leaves_stream_unchanged() -> None:
    build = make_build("b-1", "2026-06-01T10:30:00.000Z")
    build["freshly_added_field"] = "ignored"
    batches = list(_connector([build]).extract("builds", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(BUILDS_SPEC.schema, check_metadata=False)
    assert "freshly_added_field" not in batches[0].schema.names
    assert "freshly_added_field" not in batches[0].to_pylist()[0]
    assert batches[0].to_pylist()[0]["state"] == "passed"
