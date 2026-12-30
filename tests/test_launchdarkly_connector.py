"""Unit tests for the LaunchDarkly connector: checklist cases + drift + pagination.

All HTTP goes through ``FakeTransport``, a canned implementation of the three
LaunchDarkly REST endpoints (flag list with ``limit``/``offset`` paging, audit
log and environments collections with ``_links.next`` paging). The fake never
applies window bounds, so every window test exercises the connector's exact
client-side half-open check. Fixtures are sanitized inline payloads; no
network is ever touched.
"""

import json
import urllib.error
import urllib.parse
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow as pa
import pytest

from balt import ExtractWindow, StreamSpec, as_batch_reader
from balt.connectors.launchdarkly import (
    AUDIT_LOGS_SPEC,
    ENVIRONMENTS_SPEC,
    FLAGS_SPEC,
    LaunchDarklyAPIError,
    LaunchDarklyConnector,
    LaunchDarklySettings,
    TransportResponse,
)
from balt.testing import assert_connector_contract

API_TOKEN = "sanitized-launchdarkly-token"
PROJECT_KEY = "example-project"
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

WINDOW = ExtractWindow(
    start=datetime(2026, 6, 1, 10, tzinfo=UTC),
    end=datetime(2026, 6, 1, 12, tzinfo=UTC),
    partition_column="event_date",
)


def _at(hour: int, minute: int, second: int = 0, micros: int = 0) -> datetime:
    return datetime(2026, 6, 1, hour, minute, second, micros, tzinfo=UTC)


def _ms(value: datetime) -> int:
    return int((value - _EPOCH) / timedelta(milliseconds=1))


def make_flag(key: str, creation: datetime, **overrides: Any) -> dict[str, Any]:
    """One sanitized flag payload; ``overrides`` inject extras or remove fields."""
    flag: dict[str, Any] = {
        "key": key,
        "name": key.replace("f-", "").upper(),
        "description": "Sanitized flag description",
        "kind": "standard",
        "creationDate": _ms(creation),
        "tags": ["sanitized"],
        "variations": [{"key": "on", "value": True}],
        "defaults": {"on": 0},
        "environments": {"production": {"on": True, "targets": []}},
        # undeclared source fields: must never reach the emitted stream
        "_version": 7,
        "clientSideAvailability": {"mobile": {"enabled": True}},
    }
    flag.update(overrides)
    return flag


def make_audit(entry_id: str, when: datetime, **overrides: Any) -> dict[str, Any]:
    """One sanitized audit-log entry; ``overrides`` inject extras or remove fields."""
    entry: dict[str, Any] = {
        "_id": entry_id,
        "_accountId": "sanitized-account",
        "date": _ms(when),
        "kind": "flag",
        "name": "Updated flag",
        "description": "Updated flag: example",
        "shortDescription": "Updated flag",
        "accesses": [{"action": "updateFlag", "resource": "proj/example-project:flag/foo"}],
        "target": {"name": "foo", "resources": ["proj/example-project:flag/foo"]},
        "member": {"_id": "member-1", "email": "ada@example.com"},
        "token": None,  # present-but-null: member-created entries carry no token
        "comment": None,
        # undeclared source fields
        "relatedFlag": "foo",
        "title": "Updated flag",
        "titleVerb": "Updated",
    }
    entry.update(overrides)
    return entry


def make_env(key: str, **overrides: Any) -> dict[str, Any]:
    """One sanitized environment payload, including SDK keys that must never emit."""
    env: dict[str, Any] = {
        "_links": {"self": {"href": f"/api/v2/projects/{PROJECT_KEY}/environments/{key}"}},
        "_id": f"sanitized-{key}",
        "key": key,
        "name": key.title(),
        "apiKey": f"sanitized-sdk-key-{key}",
        "mobileKey": f"sanitized-mobile-key-{key}",
        "color": "ff0000",
        "defaultTtl": 0,
        "secureMode": False,
        "defaultTrackEvents": False,
        "requireComments": False,
        "confirmChanges": True,
        "tags": ["sanitized"],
        "critical": False,
    }
    env.update(overrides)
    return env


# Boundary fixtures: 3 of the 5 records fall inside WINDOW on each stream.
BOUNDARY_FLAGS = [
    make_flag("f-0959", _at(9, 59)),
    make_flag("f-1000", _at(10, 0)),
    make_flag("f-1030", _at(10, 30)),
    make_flag("f-1159", _at(11, 59, 59, 999000)),
    make_flag("f-1200", _at(12, 0)),
]
BOUNDARY_AUDIT = [
    make_audit("a-0959", _at(9, 59)),
    make_audit("a-1000", _at(10, 0)),
    make_audit(
        "a-1030",
        _at(10, 30),
        target={"name": "prod", "resources": ["proj/example-project:env/prod"]},
    ),
    make_audit("a-1159", _at(11, 59, 59, 999000)),
    make_audit("a-1200", _at(12, 0)),
]
POPULATED_ENVS = [make_env("prod"), make_env("staging")]


class FakeTransport:
    """Canned LaunchDarkly REST endpoints honoring the real APIs' paging rules.

    Window bounds (``after``/``before``) and the ``spec`` filter are ignored on
    purpose: the client-side half-open check is authoritative and the marking
    rule decides which environments are emitted, so tests observe exactly the
    connector's own semantics.
    """

    def __init__(
        self,
        flags: list[dict[str, Any]] | None = None,
        audit: list[dict[str, Any]] | None = None,
        envs: list[dict[str, Any]] | None = None,
        *,
        report_total: bool = True,
        env_page_size: int = 0,
        status: int = 200,
        error_body: bytes | None = None,
        url_error: urllib.error.URLError | None = None,
        raw_body: bytes | None = None,
    ) -> None:
        self.flags = flags or []
        self.audit = audit or []
        self.envs = envs or []
        self.report_total = report_total
        self.env_page_size = env_page_size
        self.status = status
        self.error_body = error_body
        self.url_error = url_error
        self.raw_body = raw_body
        self.calls: list[tuple[str, dict[str, str]]] = []

    def __call__(self, url: str, headers: Mapping[str, str]) -> TransportResponse:
        self.calls.append((url, dict(headers)))
        if self.url_error is not None:
            raise self.url_error
        if self.raw_body is not None:
            return TransportResponse(status=200, body=self.raw_body.decode("utf-8"))
        if self.status != 200:
            return TransportResponse(
                status=self.status,
                body=(self.error_body or b"").decode("utf-8"),
            )
        parsed = urllib.parse.urlparse(url)
        query = urllib.parse.parse_qs(parsed.query)
        if "/api/v2/flags/" in parsed.path:
            return self._flags_page(query)
        if parsed.path.endswith("/auditlog"):
            return self._audit_page(query)
        if parsed.path.endswith("/environments"):
            return self._env_page(query)
        raise AssertionError(f"unexpected transport call: {url}")

    def _flags_page(self, query: dict[str, list[str]]) -> TransportResponse:
        offset = int(query.get("offset", ["0"])[0])
        limit = int(query.get("limit", ["100"])[0])
        payload: dict[str, Any] = {"items": self.flags[offset : offset + limit]}
        if self.report_total:
            payload["totalCount"] = len(self.flags)
        return TransportResponse(status=200, body=json.dumps(payload))

    def _audit_page(self, query: dict[str, list[str]]) -> TransportResponse:
        offset = int(query.get("offset", ["0"])[0])
        limit = int(query.get("limit", ["20"])[0])
        items = self.audit[offset : offset + limit]
        links: dict[str, Any] = {}
        if offset + limit < len(self.audit):
            next_query = dict(query)
            next_query["offset"] = [str(offset + limit)]
            flat = {key: values[0] for key, values in next_query.items()}
            links["next"] = {
                "href": "/api/v2/auditlog?" + urllib.parse.urlencode(flat),
                "rel": "next",
            }
        return TransportResponse(
            status=200, body=json.dumps({"items": items, "_links": links})
        )

    def _env_page(self, query: dict[str, list[str]]) -> TransportResponse:
        offset = int(query.get("offset", ["0"])[0])
        if self.env_page_size <= 0:
            return TransportResponse(
                status=200,
                body=json.dumps({"items": self.envs, "_links": {}}),
            )
        items = self.envs[offset : offset + self.env_page_size]
        links: dict[str, Any] = {}
        if offset + self.env_page_size < len(self.envs):
            links["next"] = {
                "href": (
                    f"/api/v2/projects/{PROJECT_KEY}/environments"
                    f"?offset={offset + self.env_page_size}"
                ),
                "rel": "next",
            }
        return TransportResponse(status=200, body=json.dumps({"items": items, "_links": links}))


def _connector(transport: FakeTransport) -> LaunchDarklyConnector:
    return LaunchDarklyConnector(
        api_token=API_TOKEN, project_key=PROJECT_KEY, transport=transport
    )


def _rows_of(batches: Iterable[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


def _audit_urls(transport: FakeTransport) -> list[str]:
    return [url for url, _ in transport.calls if "/auditlog" in url]


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_LAUNCHDARKLY_API_TOKEN", raising=False)
    monkeypatch.delenv("BALT_LAUNCHDARKLY_PROJECT_KEY", raising=False)


# --- declarations and configuration (1.1, 1.2, 2.1) --------------------------


def test_streams_declares_three_fixed_streams() -> None:
    connector = _connector(FakeTransport())
    assert connector.streams() == (FLAGS_SPEC, ENVIRONMENTS_SPEC, AUDIT_LOGS_SPEC)
    for spec in (FLAGS_SPEC, ENVIRONMENTS_SPEC, AUDIT_LOGS_SPEC):
        assert spec.partition_by == ("event_date",)
        assert spec.write_mode == "overwrite_partition"
        assert spec.primary_key
        assert spec.schema.get_field_index("event_date") >= 0


def test_stream_spec_rejects_non_utc_timestamps() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(
            name="naive-ts",
            schema=pa.schema([pa.field("ts", pa.timestamp("us", tz="US/Eastern"))]),
        )


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_LAUNCHDARKLY_API_TOKEN", "settings-token")
    monkeypatch.setenv("BALT_LAUNCHDARKLY_PROJECT_KEY", "settings-project")
    settings = LaunchDarklySettings()  # no connector involved: pure env load
    assert settings.api_token == "settings-token"
    assert settings.project_key == "settings-project"
    token_doc = LaunchDarklySettings.model_fields["api_token"].description or ""
    project_doc = LaunchDarklySettings.model_fields["project_key"].description or ""
    assert "BALT_LAUNCHDARKLY_API_TOKEN" in token_doc
    assert "BALT_LAUNCHDARKLY_PROJECT_KEY" in project_doc


def test_env_used_when_constructor_omits_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_LAUNCHDARKLY_API_TOKEN", "env-token")
    monkeypatch.setenv("BALT_LAUNCHDARKLY_PROJECT_KEY", "env-project")
    transport = FakeTransport(BOUNDARY_FLAGS)
    connector = LaunchDarklyConnector(transport=transport)
    _rows_of(connector.extract("flags", WINDOW))
    url, headers = transport.calls[0]
    assert headers["Authorization"] == "env-token"
    assert "/api/v2/flags/env-project" in url


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_LAUNCHDARKLY_API_TOKEN", "env-token")
    monkeypatch.setenv("BALT_LAUNCHDARKLY_PROJECT_KEY", "env-project")
    transport = FakeTransport(BOUNDARY_FLAGS)
    connector = LaunchDarklyConnector(
        api_token="ctor-token", project_key="ctor-project", transport=transport
    )
    _rows_of(connector.extract("flags", WINDOW))
    url, headers = transport.calls[0]
    assert headers["Authorization"] == "ctor-token"
    assert "/api/v2/flags/ctor-project" in url


def test_missing_token_names_environment_variable() -> None:
    connector = LaunchDarklyConnector(project_key=PROJECT_KEY, transport=FakeTransport())
    with pytest.raises(ValueError, match="BALT_LAUNCHDARKLY_API_TOKEN"):
        connector.extract("flags", WINDOW)


def test_missing_project_key_names_environment_variable() -> None:
    connector = LaunchDarklyConnector(api_token=API_TOKEN, transport=FakeTransport())
    with pytest.raises(ValueError, match="BALT_LAUNCHDARKLY_PROJECT_KEY"):
        connector.extract("flags", WINDOW)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector(FakeTransport()).extract("segments", WINDOW)
    assert "flags" in str(excinfo.value)
    assert "audit_events" in str(excinfo.value)


def test_request_headers_carry_raw_token_and_api_version() -> None:
    transport = FakeTransport(BOUNDARY_FLAGS)
    _rows_of(_connector(transport).extract("flags", WINDOW))
    _, headers = transport.calls[0]
    assert headers["Authorization"] == API_TOKEN  # no Bearer prefix
    assert not headers["Authorization"].startswith("Bearer ")
    assert headers["LD-API-Version"] == "20240415"


# --- request construction (2.1, 2.3) -----------------------------------------


def test_audit_request_bounds_are_window_derived() -> None:
    transport = FakeTransport(audit=BOUNDARY_AUDIT)
    _rows_of(_connector(transport).extract("audit_events", WINDOW))
    query = urllib.parse.parse_qs(urllib.parse.urlparse(_audit_urls(transport)[0]).query)
    assert query["after"] == [str(_ms(WINDOW.start) - 1)]  # start - 1 ms
    assert query["before"] == [str(_ms(WINDOW.end))]
    assert query["limit"] == ["20"]
    assert "spec" not in query  # spec narrows only the environment join


def test_env_scoped_audit_request_carries_resource_specifier() -> None:
    transport = FakeTransport(audit=BOUNDARY_AUDIT, envs=POPULATED_ENVS)
    _rows_of(_connector(transport).extract("environments", WINDOW))
    query = urllib.parse.parse_qs(urllib.parse.urlparse(_audit_urls(transport)[0]).query)
    assert query["spec"] == [f"proj/{PROJECT_KEY}:env/*"]
    assert query["after"] == [str(_ms(WINDOW.start) - 1)]
    assert query["before"] == [str(_ms(WINDOW.end))]


# --- flags: window semantics and pagination (2.2) ----------------------------


def test_flags_half_open_window_filters_both_boundaries() -> None:
    rows = _rows_of(_connector(FakeTransport(BOUNDARY_FLAGS)).extract("flags", WINDOW))
    assert [row["key"] for row in rows] == ["f-1000", "f-1030", "f-1159"]


def test_flags_historical_window_is_independent_of_now() -> None:
    historical = ExtractWindow(
        start=datetime(2024, 3, 5, tzinfo=UTC), end=datetime(2024, 3, 6, tzinfo=UTC)
    )
    flags = [
        make_flag("old-1", datetime(2024, 3, 5, 12, tzinfo=UTC)),
        make_flag("old-2", datetime(2024, 3, 6, 12, tzinfo=UTC)),
        make_flag("new-1", _at(10, 30)),
    ]
    rows = _rows_of(_connector(FakeTransport(flags)).extract("flags", historical))
    assert [row["key"] for row in rows] == ["old-1"]


def test_flags_multi_page_stops_at_total_count() -> None:
    flags = [
        make_flag(f"f-{i:04d}", WINDOW.start + timedelta(seconds=20 * i)) for i in range(150)
    ]
    transport = FakeTransport(flags)
    rows = _rows_of(_connector(transport).extract("flags", WINDOW))
    assert len([u for u, _ in transport.calls if "/api/v2/flags/" in u]) == 2
    assert [row["key"] for row in rows] == [f"f-{i:04d}" for i in range(150)]


def test_flags_empty_page_terminates_iteration() -> None:
    flags = [
        make_flag(f"f-{i:04d}", WINDOW.start + timedelta(seconds=20 * i)) for i in range(150)
    ]
    transport = FakeTransport(flags, report_total=False)  # stop only on empty items
    rows = _rows_of(_connector(transport).extract("flags", WINDOW))
    flag_calls = [u for u, _ in transport.calls if "/api/v2/flags/" in u]
    assert len(flag_calls) == 3  # pages 100 + 50 + one empty terminator
    assert len([row for row in rows]) == 150


def test_flags_extra_fields_dropped() -> None:
    flag = make_flag("f-1", _at(10, 30), relatedFlag="bar")
    batches = list(_connector(FakeTransport([flag])).extract("flags", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(FLAGS_SPEC.schema, check_metadata=False)
    row = batches[0].to_pylist()[0]
    assert set(row) == set(FLAGS_SPEC.schema.names)
    assert "_version" not in row
    assert "clientSideAvailability" not in row


def test_flags_sorted_by_key_with_derived_event_date() -> None:
    flags = [
        make_flag("z-flag", _at(10, 5)),
        make_flag("a-flag", _at(10, 50)),
        make_flag("m-flag", _at(10, 30)),
    ]
    rows = _rows_of(_connector(FakeTransport(flags)).extract("flags", WINDOW))
    assert [row["key"] for row in rows] == ["a-flag", "m-flag", "z-flag"]
    for row in rows:
        assert row["event_date"] == row["creation_date"].date() == WINDOW.start.date()


def test_batch_flush_at_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.launchdarkly.connector._BATCH_ROWS", 2)
    flags = [
        make_flag(f"f-{i}", WINDOW.start + timedelta(minutes=i)) for i in range(5)
    ]
    batches = list(_connector(FakeTransport(flags)).extract("flags", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]


# --- audit events: bounds, pagination, projection (2.3) ----------------------


def test_audit_half_open_window_filters_both_boundaries() -> None:
    rows = _rows_of(
        _connector(FakeTransport(audit=BOUNDARY_AUDIT)).extract("audit_events", WINDOW)
    )
    assert [row["id"] for row in rows] == ["a-1000", "a-1030", "a-1159"]


def test_audit_pagination_follows_links_next() -> None:
    entries = [
        make_audit(f"a-{i:04d}", WINDOW.start + timedelta(minutes=i)) for i in range(25)
    ]
    transport = FakeTransport(audit=entries)
    rows = _rows_of(_connector(transport).extract("audit_events", WINDOW))
    assert len(_audit_urls(transport)) == 2  # 20 + 5 entries, next link followed once
    assert [row["id"] for row in rows] == [f"a-{i:04d}" for i in range(25)]


def test_audit_absent_member_and_target_emit_null() -> None:
    # Page-level presence runs over the whole page: one entry carries the
    # member/target objects, so the entry without them emits NULL per row.
    complete = make_audit("a-0", _at(10, 15))
    sparse = make_audit("a-1", _at(10, 30))
    del sparse["member"]
    del sparse["target"]
    rows = _rows_of(
        _connector(FakeTransport(audit=[complete, sparse])).extract("audit_events", WINDOW)
    )
    by_id = {row["id"]: row for row in rows}
    assert by_id["a-1"]["member_id"] is None
    assert by_id["a-1"]["member_email"] is None
    assert by_id["a-1"]["target_name"] is None
    assert by_id["a-1"]["target_resources"] is None
    assert by_id["a-0"]["member_id"] == "member-1"


def test_audit_sorted_by_date_then_id() -> None:
    entries = [
        make_audit("b-2", _at(10, 30)),
        make_audit("a-1", _at(10, 30)),
        make_audit("c-0", _at(10, 10)),
    ]
    rows = _rows_of(_connector(FakeTransport(audit=entries)).extract("audit_events", WINDOW))
    assert [row["id"] for row in rows] == ["c-0", "a-1", "b-2"]


def test_audit_canonical_json_serialization() -> None:
    entry = make_audit(
        "a-1",
        _at(10, 30),
        accesses=[{"resource": "proj/example-project:flag/foo", "action": "updateFlag"}],
    )
    rows = _rows_of(_connector(FakeTransport(audit=[entry])).extract("audit_events", WINDOW))
    assert rows[0]["accesses"] == (
        '[{"action":"updateFlag","resource":"proj/example-project:flag/foo"}]'
    )


def test_audit_string_epoch_date_tolerated_and_unparsable_excluded() -> None:
    entries = [
        make_audit("a-str", _at(10, 30), date=str(_ms(_at(10, 30)))),
        make_audit("a-null", _at(10, 40), date=None),
        make_audit("a-garbage", _at(10, 50), date="not-a-timestamp"),
        make_audit("a-absent", _at(10, 55)),
    ]
    del entries[3]["date"]
    rows = _rows_of(_connector(FakeTransport(audit=entries)).extract("audit_events", WINDOW))
    assert [row["id"] for row in rows] == ["a-str"]  # missing/unparsable: excluded


# --- environments: audit-correlated join (2.4) --------------------------------


def test_marked_environment_emitted_with_latest_changed_at() -> None:
    audit = [
        make_audit(
            "a-1",
            _at(10, 10),
            target={"name": "prod", "resources": ["proj/example-project:env/prod"]},
        ),
        make_audit(
            "a-2",
            _at(10, 40),
            target={"name": "prod", "resources": ["proj/example-project:env/prod"]},
        ),
        make_audit(
            "a-3",
            _at(10, 50),
            target={"name": "staging", "resources": ["proj/example-project:env/staging"]},
        ),
    ]
    rows = _rows_of(
        _connector(FakeTransport(audit=audit, envs=POPULATED_ENVS)).extract(
            "environments", WINDOW
        )
    )
    assert [row["key"] for row in rows] == ["prod", "staging"]
    by_key = {row["key"]: row for row in rows}
    assert by_key["prod"]["changed_at"] == _at(10, 40)  # multiple changes -> latest
    assert by_key["staging"]["changed_at"] == _at(10, 50)


def test_flag_under_env_specifier_does_not_mark_environment() -> None:
    audit = [
        make_audit(
            "a-1",
            _at(10, 30),
            target={
                "name": "foo",
                "resources": ["proj/example-project:env/prod:flag/foo"],
            },
        ),
    ]
    transport = FakeTransport(audit=audit, envs=POPULATED_ENVS)
    batches = list(_connector(transport).extract("environments", WINDOW))
    assert batches == []  # no environment marked: zero batches, no env fetch
    assert not any("/environments" in url for url, _ in transport.calls)


def test_environment_without_inwindow_event_absent() -> None:
    audit = [
        make_audit(
            "a-1",
            _at(10, 30),
            target={"name": "prod", "resources": ["proj/example-project:env/prod"]},
        ),
    ]
    rows = _rows_of(
        _connector(FakeTransport(audit=audit, envs=POPULATED_ENVS)).extract(
            "environments", WINDOW
        )
    )
    assert [row["key"] for row in rows] == ["prod"]  # staging has no in-window event


def test_environment_sdk_keys_never_emitted() -> None:
    audit = [
        make_audit(
            "a-1",
            _at(10, 30),
            target={"name": "prod", "resources": ["proj/example-project:env/prod"]},
        ),
    ]
    rows = _rows_of(
        _connector(FakeTransport(audit=audit, envs=POPULATED_ENVS)).extract(
            "environments", WINDOW
        )
    )
    assert set(rows[0]) == set(ENVIRONMENTS_SPEC.schema.names)
    assert "apiKey" not in rows[0]
    assert "mobileKey" not in rows[0]


def test_environments_pagination_follows_links_next() -> None:
    audit = [
        make_audit(
            f"a-{key}",
            _at(10, 30),
            target={"name": key, "resources": [f"proj/example-project:env/{key}"]},
        )
        for key in ("prod", "staging")
    ]
    transport = FakeTransport(audit=audit, envs=POPULATED_ENVS, env_page_size=1)
    rows = _rows_of(_connector(transport).extract("environments", WINDOW))
    env_urls = [url for url, _ in transport.calls if "/environments" in url]
    assert len(env_urls) == 2  # one page per environment, next link followed
    assert [row["key"] for row in rows] == ["prod", "staging"]


def test_zero_marked_environments_yields_zero_batches_with_schema() -> None:
    audit = [make_audit("a-1", _at(10, 30))]  # flag-targeted only: marks nothing
    transport = FakeTransport(audit=audit, envs=POPULATED_ENVS)
    connector = _connector(transport)
    assert list(connector.extract("environments", WINDOW)) == []
    reader = as_batch_reader(ENVIRONMENTS_SPEC, connector.extract("environments", WINDOW))
    assert reader.schema.equals(ENVIRONMENTS_SPEC.schema, check_metadata=False)
    assert reader.read_all().num_rows == 0
    reader.close()


def test_entry_without_parseable_specifier_still_appears_in_audit_events() -> None:
    entry = make_audit(
        "a-1",
        _at(10, 30),
        target={"name": "odd", "resources": [None, 42, "garbage", "proj/P:flag/f"]},
    )
    batches = list(
        _connector(FakeTransport(audit=[entry], envs=POPULATED_ENVS)).extract(
            "environments", WINDOW
        )
    )
    assert batches == []  # marks nothing, no error
    rows = _rows_of(_connector(FakeTransport(audit=[entry])).extract("audit_events", WINDOW))
    assert [row["id"] for row in rows] == ["a-1"]  # still in the event stream


# --- failure translation (2.1) ------------------------------------------------


@pytest.mark.parametrize("code", [401, 403])
def test_auth_failure_raises_actionable_error_with_zero_batches(code: int) -> None:
    transport = FakeTransport(
        status=code,
        error_body=json.dumps({"code": "unauthorized", "message": "Unauthorized"}).encode(),
    )
    connector = _connector(transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(LaunchDarklyAPIError) as excinfo:
        emitted.extend(connector.extract("audit_events", WINDOW))  # raises eagerly
    message = str(excinfo.value)
    assert "unauthorized" in message
    assert "token" in message
    assert transport.calls[0][0] in message  # endpoint
    assert emitted == []


def test_rate_limited_response_is_actionable_and_not_retried() -> None:
    transport = FakeTransport(
        status=429,
        error_body=json.dumps(
            {"code": "rate_limited", "message": "Rate limit exceeded"}
        ).encode(),
    )
    with pytest.raises(LaunchDarklyAPIError) as excinfo:
        list(_connector(transport).extract("audit_events", WINDOW))
    message = str(excinfo.value)
    assert "rate_limited" in message
    assert "Rate limit exceeded" in message
    assert len(transport.calls) == 1  # no in-process retry


def test_connection_failure_raises_chained_connection_error() -> None:
    original = urllib.error.URLError("connection refused")
    transport = FakeTransport(url_error=original)
    with pytest.raises(ConnectionError, match="could not be reached") as excinfo:
        list(_connector(transport).extract("flags", WINDOW))
    assert excinfo.value.__cause__ is original  # original preserved


def test_malformed_json_raises_value_error_naming_endpoint() -> None:
    transport = FakeTransport(raw_body=b"<html>not json</html>")
    with pytest.raises(ValueError, match="not valid JSON") as excinfo:
        list(_connector(transport).extract("flags", WINDOW))
    assert "app.launchdarkly.com" in str(excinfo.value)


def test_wrong_shape_payloads_raise_naming_endpoint() -> None:
    for body, needle in (
        (b"[1, 2, 3]", "not a JSON object"),
        (b'{"foo": 1}', "no 'items' collection"),
        (b'{"items": [1]}', "non-object entry"),
    ):
        transport = FakeTransport(raw_body=body)
        with pytest.raises(ValueError, match=needle) as excinfo:
            list(_connector(transport).extract("flags", WINDOW))
        assert "app.launchdarkly.com" in str(excinfo.value)


def test_non_2xx_includes_status_endpoint_and_body_snippet() -> None:
    transport = FakeTransport(status=500, error_body=b"upstream exploded")
    with pytest.raises(LaunchDarklyAPIError) as excinfo:
        list(_connector(transport).extract("flags", WINDOW))
    message = str(excinfo.value)
    assert "500" in message
    assert transport.calls[0][0] in message
    assert "upstream exploded" in message


# --- schema drift (2.5, case 5) ------------------------------------------------


def test_missing_declared_field_raises_with_zero_batches() -> None:
    flag = make_flag("f-1", _at(10, 30))
    del flag["name"]
    connector = _connector(FakeTransport([flag]))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="stream 'flags': declared field 'name'"):
        emitted.extend(connector.extract("flags", WINDOW))  # raises eagerly: zero batches
    assert emitted == []


def test_extra_source_field_leaves_stream_unchanged() -> None:
    flag = make_flag("f-1", _at(10, 30), freshlyAddedField="ignored")
    batches = list(_connector(FakeTransport([flag])).extract("flags", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(FLAGS_SPEC.schema, check_metadata=False)
    assert "freshlyAddedField" not in batches[0].schema.names
    assert "freshlyAddedField" not in batches[0].to_pylist()[0]
    assert batches[0].to_pylist()[0]["kind"] == "standard"


# --- contract acceptance (five mandated cases) --------------------------------


def test_1_populated_window_passes_contract() -> None:
    transport = FakeTransport(BOUNDARY_FLAGS, BOUNDARY_AUDIT, POPULATED_ENVS)
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"flags": 3, "environments": 1, "audit_events": 3}


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    counts = assert_connector_contract(_connector(FakeTransport()), WINDOW)
    assert counts == {"flags": 0, "environments": 0, "audit_events": 0}
    reader = as_batch_reader(
        FLAGS_SPEC, _connector(FakeTransport()).extract("flags", WINDOW)
    )
    assert reader.schema.equals(FLAGS_SPEC.schema, check_metadata=False)
    assert reader.read_all().num_rows == 0
    reader.close()


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    first = list(
        _connector(FakeTransport(BOUNDARY_FLAGS, BOUNDARY_AUDIT, POPULATED_ENVS)).extract(
            "audit_events", WINDOW
        )
    )
    second = list(
        _connector(FakeTransport(BOUNDARY_FLAGS, BOUNDARY_AUDIT, POPULATED_ENVS)).extract(
            "audit_events", WINDOW
        )
    )
    assert first and second
    assert pa.Table.from_batches(first).equals(pa.Table.from_batches(second))


def test_4_error_handling_missing_config_raises_actionably() -> None:
    connector = LaunchDarklyConnector(transport=FakeTransport())
    with pytest.raises(ValueError, match="BALT_LAUNCHDARKLY_API_TOKEN"):
        connector.extract("flags", WINDOW)  # no token from args or environment
