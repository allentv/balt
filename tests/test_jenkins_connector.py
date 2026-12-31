"""Unit tests for the Jenkins connector: AGENTS.md's five mandated cases.

Covers configuration resolution, request construction (URLs, Basic auth, GET
only, no crumb), half-open window semantics and newest-first range paging,
spec-driven projection, failure translation, and the contract acceptance
cases via ``assert_connector_contract``. HTTP is reached only through the
injectable transport seam, so every response is a sanitized inline fixture
and no network is involved.
"""

import base64
import json
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Mapping
from datetime import UTC, date, datetime, timedelta
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.jenkins import (
    BUILDS_SPEC,
    JenkinsConnector,
    JenkinsSettings,
)
from balt.connectors.jenkins.connector import JenkinsAPIError, TransportResponse
from balt.contracts import ExtractWindow, StreamSpec, as_batch_reader
from balt.testing import assert_connector_contract

BASE_URL = "https://jenkins.example.com"
USER = "svc-balt"
TOKEN = "sanitized-api-token"

TREE_FIELDS = "number,id,displayName,result,building,timestamp,duration,url,description"
JOBS_URL = f"{BASE_URL}/api/json?tree=jobs[name]"
BUILDS_URL = (
    f"{BASE_URL}/job/alpha/api/json?tree=allBuilds[{TREE_FIELDS}]{{0,99}}"
)

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)

#: Canned response for one transport call: ``(status, body)``.
Response = tuple[int, str]


def at(hour: int, minute: int) -> datetime:
    """A naive-free timestamp inside the 2026-01-01 test day."""
    return datetime(2026, 1, 1, hour, minute, tzinfo=UTC)


def epoch_ms(value: datetime) -> int:
    """Exact epoch milliseconds (integer math only, no float rounding)."""
    delta = value - datetime(1970, 1, 1, tzinfo=UTC)
    return (delta.days * 86_400 + delta.seconds) * 1000 + delta.microseconds // 1000


def make_build(number: int, timestamp: datetime, **overrides: Any) -> dict[str, Any]:
    """One sanitized Jenkins build payload as ``allBuilds`` returns it."""
    build: dict[str, Any] = {
        "_class": "hudson.model.FreeStyleBuild",
        "number": number,
        "id": f"#{number}",
        "displayName": f"#{number}",
        "result": "SUCCESS",
        "building": False,
        "timestamp": epoch_ms(timestamp),
        "duration": 1_234,
        "url": f"{BASE_URL}/job/alpha/{number}/",
        "description": None,
        "actions": [{"_class": "hudson.model.CauseAction"}],
    }
    build.update(overrides)
    return build


def jobs_url(base: str) -> str:
    return f"{base}/api/json?tree=jobs[name]"


def builds_url(job: str, offset: int = 0, base: str = BASE_URL) -> str:
    quoted = urllib.parse.quote(job, safe="")
    return f"{base}/job/{quoted}/api/json?tree=allBuilds[{TREE_FIELDS}]{{{offset},{offset + 99}}}"


def jobs_route(names: list[str], base: str = BASE_URL) -> dict[str, Response]:
    payload = {"jobs": [{"name": name} for name in names], "_class": "hudson.model.Hudson"}
    return {jobs_url(base): (200, json.dumps(payload))}


def build_routes(job: str, newest_first: list[dict[str, Any]], base: str = BASE_URL) -> dict[str, Response]:
    """Route every 100-build page of a job's newest-first ``allBuilds`` list."""
    routes: dict[str, Response] = {}
    for offset in range(0, len(newest_first), 100):
        chunk = newest_first[offset : offset + 100]
        payload = {"allBuilds": chunk, "_class": "hudson.model.FreeStyleBuild"}
        routes[builds_url(job, offset, base)] = (200, json.dumps(payload))
    return routes


class FakeTransport:
    """Routes canned responses by exact URL; records every ``(url, headers)`` call."""

    def __init__(
        self,
        routes: dict[str, Response] | None = None,
        *,
        error: Exception | None = None,
    ) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self._routes = routes if routes is not None else {}
        self._error = error

    def __call__(self, url: str, headers: Mapping[str, str]) -> TransportResponse:
        self.calls.append((url, dict(headers)))
        if self._error is not None:
            raise self._error
        if url not in self._routes:
            raise AssertionError(f"unexpected transport call: {url}")
        status, body = self._routes[url]
        return TransportResponse(status=status, body=body)


def _connector(
    routes: dict[str, Response] | None = None, **kwargs: Any
) -> JenkinsConnector:
    return JenkinsConnector(
        BASE_URL, USER, TOKEN, transport=FakeTransport(routes), **kwargs
    )


def _rows(
    connector: JenkinsConnector, window: ExtractWindow = WINDOW
) -> list[dict[str, Any]]:
    return [
        row for batch in connector.extract("builds", window) for row in batch.to_pylist()
    ]


def _basic_auth(user: str = USER, token: str = TOKEN) -> str:
    return "Basic " + base64.b64encode(f"{user}:{token}".encode()).decode("ascii")


# Newest-first build list around WINDOW [10:00, 12:00): 12:00 is at the end
# boundary (skipped), 11:59/10:00 in-window, 09:59 crosses the start boundary.
BOUNDARY_BUILDS = [
    make_build(100, at(12, 0)),
    make_build(99, at(11, 59)),
    make_build(98, at(10, 0)),
    make_build(97, at(9, 59)),
]

#: Populated fixture for the contract cases: alpha (2 in-window) + beta (1).
POPULATED_ROUTES: dict[str, Response] = (
    jobs_route(["alpha", "beta"])
    | build_routes("alpha", BOUNDARY_BUILDS)
    | build_routes(
        "beta",
        [make_build(5, at(11, 0)), make_build(4, at(9, 0))],
    )
)


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("BALT_JENKINS_URL", "BALT_JENKINS_USER", "BALT_JENKINS_TOKEN"):
        monkeypatch.delenv(name, raising=False)


# --- declarations and configuration (1.1, 1.2) ------------------------------


def test_streams_declares_partitioned_builds_stream() -> None:
    connector = _connector()
    spec = connector.streams()[0]
    assert connector.streams() == (BUILDS_SPEC,)
    assert spec.name == "builds"
    assert spec.partition_by == ("event_date",)
    assert spec.write_mode == "overwrite_partition"
    assert spec.schema.get_field_index("event_date") >= 0
    timestamp = spec.schema.field("timestamp").type
    assert isinstance(timestamp, pa.TimestampType)
    assert timestamp.tz == "UTC"


def test_stream_spec_rejects_non_utc_timestamps() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(
            name="builds",
            schema=pa.schema([pa.field("scheduled_at", pa.timestamp("us"))]),
        )


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_JENKINS_URL", "https://env.example.com")
    monkeypatch.setenv("BALT_JENKINS_USER", "env-user")
    monkeypatch.setenv("BALT_JENKINS_TOKEN", "env-token")
    settings = JenkinsSettings()  # no connector arguments involved
    assert settings.url == "https://env.example.com"
    assert settings.user == "env-user"
    assert settings.token == "env-token"
    for field_name, variable in (
        ("url", "BALT_JENKINS_URL"),
        ("user", "BALT_JENKINS_USER"),
        ("token", "BALT_JENKINS_TOKEN"),
    ):
        description = JenkinsSettings.model_fields[field_name].description or ""
        assert variable in description


def test_env_used_when_constructor_omits_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_JENKINS_URL", "https://env.example.com")
    monkeypatch.setenv("BALT_JENKINS_USER", "env-user")
    monkeypatch.setenv("BALT_JENKINS_TOKEN", "env-token")
    transport = FakeTransport({jobs_url("https://env.example.com"): (200, '{"jobs": []}')})
    connector = JenkinsConnector(transport=transport)
    assert list(connector.extract("builds", WINDOW)) == []
    url, headers = transport.calls[0]
    assert url == "https://env.example.com/api/json?tree=jobs[name]"
    assert headers["Authorization"] == _basic_auth("env-user", "env-token")


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_JENKINS_URL", "https://env.example.com")
    monkeypatch.setenv("BALT_JENKINS_USER", "env-user")
    monkeypatch.setenv("BALT_JENKINS_TOKEN", "env-token")
    transport = FakeTransport({JOBS_URL: (200, '{"jobs": []}')})
    connector = JenkinsConnector(BASE_URL, "ctor-user", "ctor-token", transport=transport)
    assert list(connector.extract("builds", WINDOW)) == []
    url, headers = transport.calls[0]
    assert url == JOBS_URL  # constructor URL, not the env one
    assert headers["Authorization"] == _basic_auth("ctor-user", "ctor-token")


@pytest.mark.parametrize(
    ("provided", "expected"),
    [
        ({"user": USER, "token": TOKEN}, ("BALT_JENKINS_URL",)),
        ({"url": BASE_URL, "token": TOKEN}, ("BALT_JENKINS_USER",)),
        ({"url": BASE_URL, "user": USER}, ("BALT_JENKINS_TOKEN",)),
        ({}, ("BALT_JENKINS_URL", "BALT_JENKINS_USER", "BALT_JENKINS_TOKEN")),
    ],
)
def test_missing_config_names_environment_variable(
    provided: dict[str, str], expected: tuple[str, ...]
) -> None:
    connector = JenkinsConnector(**provided, transport=FakeTransport())
    with pytest.raises(ValueError) as excinfo:
        connector.extract("builds", WINDOW)
    for variable in expected:
        assert variable in str(excinfo.value)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("pipelines", WINDOW)
    assert "builds" in str(excinfo.value)


# --- request construction (2.1) ---------------------------------------------


def test_request_carries_auth_endpoint_tree_range_and_no_crumb() -> None:
    routes = jobs_route(["alpha"]) | build_routes("alpha", [make_build(1, at(10, 30))])
    transport = FakeTransport(routes)
    connector = JenkinsConnector(BASE_URL, USER, TOKEN, transport=transport)
    assert len(_rows(connector)) == 1
    assert transport.calls[0][0] == JOBS_URL
    assert transport.calls[1][0] == BUILDS_URL  # pins the exact tree range {0,99}
    for url, headers in transport.calls:
        assert headers["Authorization"] == _basic_auth()
        assert "crumbIssuer" not in url


def test_default_transport_issues_only_get_requests(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: list[tuple[str, str, str | None]] = []

    class _FakeHTTPResponse:
        status = 200
        headers: dict[str, str] = {}

        def read(self) -> bytes:
            return json.dumps({"jobs": []}).encode()

        def __enter__(self) -> "_FakeHTTPResponse":
            return self

        def __exit__(self, *args: Any) -> None:
            return None

    def _fake_urlopen(
        request: urllib.request.Request, timeout: float | None = 30
    ) -> _FakeHTTPResponse:
        captured.append(
            (request.get_method(), request.full_url, request.get_header("Authorization"))
        )
        return _FakeHTTPResponse()

    monkeypatch.setattr(urllib.request, "urlopen", _fake_urlopen)
    connector = JenkinsConnector(BASE_URL, USER, TOKEN)  # default stdlib transport
    assert list(connector.extract("builds", WINDOW)) == []
    assert captured
    assert {method for method, _, _ in captured} == {"GET"}
    assert not any("crumbIssuer" in url for _, url, _ in captured)
    assert {auth for _, _, auth in captured} == {_basic_auth()}


# --- window semantics and pagination (2.2) ----------------------------------


def test_half_open_window_filters_both_boundaries() -> None:
    rows = _rows(_connector(jobs_route(["alpha"]) | build_routes("alpha", BOUNDARY_BUILDS)))
    assert [row["number"] for row in rows] == [98, 99]
    assert [row["timestamp"] for row in rows] == [at(10, 0), at(11, 59)]


def test_historical_window_is_independent_of_now() -> None:
    # The window sits months in the past; only the window decides the rows.
    window = ExtractWindow(
        start=datetime(2026, 6, 1, 10, tzinfo=UTC),
        end=datetime(2026, 6, 1, 12, tzinfo=UTC),
    )
    builds = [
        make_build(3, datetime(2026, 6, 1, 13, tzinfo=UTC)),  # after the window
        make_build(2, datetime(2026, 6, 1, 11, tzinfo=UTC)),  # inside
        make_build(1, datetime(2026, 6, 1, 9, tzinfo=UTC)),  # before: stop
    ]
    rows = _rows(
        _connector(jobs_route(["alpha"]) | build_routes("alpha", builds)), window
    )
    assert [row["number"] for row in rows] == [2]


def test_pattern_selects_subset_in_ascending_name_order() -> None:
    routes = (
        jobs_route(["zeta", "deploy-prod", "alpha", "deploy-ci"])
        | build_routes("deploy-prod", [make_build(7, at(10, 45))])
        | build_routes("deploy-ci", [make_build(3, at(11, 15))])
    )
    transport = FakeTransport(routes)
    connector = JenkinsConnector(
        BASE_URL, USER, TOKEN, job_pattern="deploy-*", transport=transport
    )
    rows = _rows(connector)
    assert [row["job"] for row in rows] == ["deploy-ci", "deploy-prod"]
    requested = [url for url, _ in transport.calls[1:]]
    assert requested == [builds_url("deploy-ci"), builds_url("deploy-prod")]


def test_pattern_matching_nothing_yields_empty_extraction() -> None:
    transport = FakeTransport(jobs_route(["alpha", "beta"]))
    connector = JenkinsConnector(
        BASE_URL, USER, TOKEN, job_pattern="nope-*", transport=transport
    )
    assert list(connector.extract("builds", WINDOW)) == []
    assert len(transport.calls) == 1  # enumeration only; no job page requested


def test_newer_builds_skipped_and_scan_stops_at_window_start() -> None:
    builds = [
        make_build(4, at(12, 0)),  # >= end: skipped, scanning continues
        make_build(3, at(11, 30)),  # in window
        make_build(2, at(10, 0)),  # in window
        make_build(1, at(9, 59)),  # < start: stop; page 2 is never requested
    ]
    transport = FakeTransport(jobs_route(["alpha"]) | build_routes("alpha", builds))
    rows = _rows(JenkinsConnector(BASE_URL, USER, TOKEN, transport=transport))
    assert [row["number"] for row in rows] == [2, 3]
    assert len(transport.calls) == 2  # jobs listing + one build page


def test_deep_history_window_stops_without_requesting_older_pages() -> None:
    base = datetime(2026, 1, 1, tzinfo=UTC)
    # 350 builds, one per minute: the window [100m, 150m) sits deep below them.
    newest_first = [
        make_build(n, base + timedelta(minutes=n)) for n in range(350, 0, -1)
    ]
    window = ExtractWindow(start=base + timedelta(minutes=100), end=base + timedelta(minutes=150))
    transport = FakeTransport(
        jobs_route(["alpha"]) | build_routes("alpha", newest_first)
    )
    rows = _rows(JenkinsConnector(BASE_URL, USER, TOKEN, transport=transport), window)
    assert [row["number"] for row in rows] == list(range(100, 150))
    assert len(transport.calls) == 4  # jobs + pages {0,99}, {100,199}, {200,299}
    assert not any("{300,399}" in url for url, _ in transport.calls)


def test_multi_page_window_emits_every_build_exactly_once() -> None:
    newest_first = [
        make_build(n, at(10, 0) + timedelta(seconds=n)) for n in range(250, 0, -1)
    ]
    transport = FakeTransport(jobs_route(["alpha"]) | build_routes("alpha", newest_first))
    rows = _rows(JenkinsConnector(BASE_URL, USER, TOKEN, transport=transport))
    assert [row["number"] for row in rows] == list(range(1, 251))
    assert len(transport.calls) == 4  # jobs + pages {0,99}, {100,199}, {200,299}


# --- projection and ordering (2.3) ------------------------------------------


def test_extra_response_fields_are_dropped() -> None:
    build = make_build(1, at(10, 30), estimatedDuration=9_999)
    rows = _rows(_connector(jobs_route(["alpha"]) | build_routes("alpha", [build])))
    assert list(rows[0]) == list(BUILDS_SPEC.schema.names)  # exactly the declared columns
    assert rows[0]["duration_ms"] == 1_234  # source field mapped, extras ignored
    assert rows[0]["display_name"] == "#1"
    assert rows[0]["job"] == "alpha"


def test_row_order_is_job_then_number() -> None:
    routes = (
        jobs_route(["beta", "alpha"])
        | build_routes("beta", [make_build(2, at(11, 0)), make_build(1, at(10, 30))])
        | build_routes("alpha", [make_build(5, at(11, 30)), make_build(3, at(10, 15))])
    )
    rows = _rows(_connector(routes))
    assert [(row["job"], row["number"]) for row in rows] == [
        ("alpha", 3),
        ("alpha", 5),
        ("beta", 1),
        ("beta", 2),
    ]


def test_event_date_is_utc_date_of_timestamp() -> None:
    rows = _rows(_connector(jobs_route(["alpha"]) | build_routes("alpha", BOUNDARY_BUILDS)))
    assert [row["event_date"] for row in rows] == [date(2026, 1, 1), date(2026, 1, 1)]
    for row in rows:
        assert row["event_date"] == row["timestamp"].date()


def test_null_result_and_description_are_record_level_sparsity() -> None:
    running = make_build(2, at(11, 0), result=None, building=True)
    del running["description"]  # absent for this build, present on the page
    done = make_build(1, at(10, 30), result="FAILURE", description="flaky test")
    routes = jobs_route(["alpha"]) | build_routes("alpha", [running, done])
    by_number = {row["number"]: row for row in _rows(_connector(routes))}
    assert by_number[2]["result"] is None
    assert by_number[2]["description"] is None
    assert by_number[2]["building"] is True
    assert by_number[1]["result"] == "FAILURE"
    assert by_number[1]["description"] == "flaky test"


# --- failure translation (3.1) ----------------------------------------------


@pytest.mark.parametrize(
    ("status", "wording"),
    [(401, "authentication"), (403, "authorization")],
)
def test_auth_failure_raises_with_status_and_endpoint(status: int, wording: str) -> None:
    transport = FakeTransport({JOBS_URL: (status, "denied")})
    connector = JenkinsConnector(BASE_URL, USER, TOKEN, transport=transport)
    with pytest.raises(JenkinsAPIError) as excinfo:
        connector.extract("builds", WINDOW)  # raises eagerly: zero batches emitted
    message = str(excinfo.value)
    assert str(status) in message
    assert JOBS_URL in message
    assert wording in message


def test_non_2xx_includes_status_endpoint_and_body_snippet() -> None:
    transport = FakeTransport({JOBS_URL: (500, "  jenkins\nexploded  ")})
    connector = JenkinsConnector(BASE_URL, USER, TOKEN, transport=transport)
    with pytest.raises(JenkinsAPIError) as excinfo:
        connector.extract("builds", WINDOW)
    message = str(excinfo.value)
    assert "500" in message
    assert JOBS_URL in message
    assert "jenkins exploded" in message


def test_transport_failure_raises_connection_error_chained() -> None:
    transport = FakeTransport(error=urllib.error.URLError("name resolution failed"))
    connector = JenkinsConnector(BASE_URL, USER, TOKEN, transport=transport)
    with pytest.raises(ConnectionError) as excinfo:
        connector.extract("builds", WINDOW)
    assert JOBS_URL in str(excinfo.value)
    cause = excinfo.value.__cause__
    assert isinstance(cause, urllib.error.URLError)
    assert "name resolution failed" in str(cause)


def test_malformed_json_raises_value_error() -> None:
    transport = FakeTransport({JOBS_URL: (200, "<html>not json</html>")})
    connector = JenkinsConnector(BASE_URL, USER, TOKEN, transport=transport)
    with pytest.raises(ValueError, match="not valid JSON"):
        connector.extract("builds", WINDOW)


def test_non_object_payload_raises_value_error() -> None:
    transport = FakeTransport({JOBS_URL: (200, "[]")})
    connector = JenkinsConnector(BASE_URL, USER, TOKEN, transport=transport)
    with pytest.raises(ValueError, match="not a JSON object"):
        connector.extract("builds", WINDOW)


def test_missing_jobs_list_raises_value_error() -> None:
    transport = FakeTransport({JOBS_URL: (200, '{"_class": "hudson.model.Hudson"}')})
    connector = JenkinsConnector(BASE_URL, USER, TOKEN, transport=transport)
    with pytest.raises(ValueError, match="'jobs' list"):
        connector.extract("builds", WINDOW)


def test_missing_all_builds_list_raises_value_error() -> None:
    routes = {JOBS_URL: (200, '{"jobs": [{"name": "alpha"}]}'), builds_url("alpha"): (200, "{}")}
    connector = JenkinsConnector(BASE_URL, USER, TOKEN, transport=FakeTransport(routes))
    with pytest.raises(ValueError, match="'allBuilds' list"):
        connector.extract("builds", WINDOW)


# --- contract acceptance: the five mandated cases (4.1-4.4) -----------------


def test_1_populated_window_passes_contract() -> None:
    counts = assert_connector_contract(_connector(POPULATED_ROUTES), WINDOW)
    assert counts == {"builds": 3}


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    routes = jobs_route(["alpha"]) | build_routes("alpha", [make_build(1, at(9, 0))])
    connector = JenkinsConnector(BASE_URL, USER, TOKEN, transport=FakeTransport(routes))
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"builds": 0}
    reader = as_batch_reader(BUILDS_SPEC, connector.extract("builds", WINDOW))
    try:
        assert reader.schema.equals(BUILDS_SPEC.schema, check_metadata=False)
        assert list(reader) == []
    finally:
        reader.close()


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    first = list(_connector(POPULATED_ROUTES).extract("builds", WINDOW))
    second = list(_connector(POPULATED_ROUTES).extract("builds", WINDOW))
    assert pa.Table.from_batches(first).equals(pa.Table.from_batches(second))
    assert [(row["job"], row["number"]) for row in first[0].to_pylist()] == [
        ("alpha", 98),
        ("alpha", 99),
        ("beta", 5),
    ]


def test_4_error_handling_failed_fetch_emits_zero_batches() -> None:
    transport = FakeTransport({JOBS_URL: (401, "denied")})
    connector = JenkinsConnector(BASE_URL, USER, TOKEN, transport=transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(JenkinsAPIError):
        for batch in connector.extract("builds", WINDOW):
            emitted.append(batch)
    assert emitted == []


def test_5a_undeclared_field_added_leaves_stream_unchanged() -> None:
    build = make_build(1, at(10, 30), estimatedDuration=9_999)  # + _class/actions present
    routes = jobs_route(["alpha"]) | build_routes("alpha", [build])
    batches = list(_connector(routes).extract("builds", WINDOW))
    assert batches[0].schema.equals(BUILDS_SPEC.schema, check_metadata=False)
    row = batches[0].to_pylist()[0]
    assert list(row) == list(BUILDS_SPEC.schema.names)
    assert row["number"] == 1


def test_5b_declared_field_missing_raises_with_zero_batches() -> None:
    build = make_build(1, at(10, 30))
    del build["duration"]
    routes = jobs_route(["alpha"]) | build_routes("alpha", [build])
    connector = JenkinsConnector(BASE_URL, USER, TOKEN, transport=FakeTransport(routes))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in connector.extract("builds", WINDOW):
            emitted.append(batch)
    message = str(excinfo.value)
    assert "'builds'" in message  # names the stream
    assert "'duration_ms'" in message  # names the field
    assert emitted == []
