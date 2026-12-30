"""Unit tests for the Kisi connector: checklist cases + paging, splitting, polling.

All HTTP goes through ``FakeTransport``, a canned implementation of the Kisi
REST endpoints with the real API's semantics: offset-paginated collections
with no server-side time filter, event sets whose creation-date interval is
inclusive at both ends (to prove the exact client-side half-open check
decides membership), the 90-day interval cap, status polling, and cursor
pages with ``limit=50``. Fixtures are sanitized inline payloads; no network
is ever touched.
"""

import io
import json
import urllib.error
import urllib.parse
from collections.abc import Iterator, Mapping
from datetime import UTC, datetime, timedelta
from email.message import Message
from typing import Any

import pyarrow as pa
import pytest

from balt import ExtractWindow, StreamSpec, as_batch_reader
from balt.connectors.kisi import (
    GROUPS_SPEC,
    LOCKS_SPEC,
    USERS_SPEC,
    KisiConnector,
    KisiSettings,
    TransportResponse,
)
from balt.connectors.kisi import connector as kisi_module
from balt.connectors.kisi.connector import KisiAPIError
from balt.testing import assert_connector_contract

API_KEY = "sanitized-kisi-api-key"
BASE_URL = "https://api.kisi.io"

WINDOW = ExtractWindow(
    start=datetime(2026, 6, 1, 10, tzinfo=UTC),
    end=datetime(2026, 6, 1, 12, tzinfo=UTC),
    partition_column="event_date",
)

_IN_WINDOW = ["10:00:00.000Z", "10:30:00.000Z", "11:59:00.000Z"]
_OUT_OF_WINDOW = ["09:59:00.000Z", "12:00:00.000Z"]


def _ts(hhmmss: str) -> str:
    return f"2026-06-01T{hhmmss}"


def make_group(group_id: int, created_at: str, **overrides: Any) -> dict[str, Any]:
    """One sanitized Kisi group payload; ``overrides`` inject extras or nulls."""
    group: dict[str, Any] = {
        "id": group_id,
        "resource_type": "Group",
        "name": f"Group {group_id}",
        "description": f"Sanitized group {group_id}",
        "created_at": created_at,
        "updated_at": created_at,
        "users_count": 3,
        "locks_count": 2,
        "elevator_stops_count": 0,
        "place_id": 7,
        "place": {"id": 7, "name": "HQ"},
        "geofence_restriction_enabled": False,
        "geofence_restriction_radius": 100.0,
        "primary_device_restriction_enabled": False,
        "managed_device_restriction_enabled": False,
        "proximity_restriction_enabled": True,
        "time_restriction_enabled": False,
        "time_restriction_time_zone": None,
        "tap_to_access_restriction_enabled": False,
        "login_enabled": True,
        "reader_restriction_enabled": False,
        "members_count": 3,  # deprecated in the API: never declared
    }
    group.update(overrides)
    return group


def make_user(user_id: int, created_at: str, **overrides: Any) -> dict[str, Any]:
    """One sanitized Kisi user (member) payload."""
    user: dict[str, Any] = {
        "id": user_id,
        "resource_type": "User",
        "name": f"User {user_id}",
        "email": f"user{user_id}@example.com",
        "created_at": created_at,
        "updated_at": created_at,
        "metadata": {"team": "platform"},
        "access_enabled": True,
        "last_accessed_at": created_at,
        "scim_access_enabled": False,
        "notes": None,
        "organization_id": 42,
        "confirmed": True,
        "groups_count": 1,
    }
    user.update(overrides)
    return user


def make_lock(lock_id: int, created_at: str, **overrides: Any) -> dict[str, Any]:
    """One sanitized Kisi lock (door) payload."""
    lock: dict[str, Any] = {
        "id": lock_id,
        "resource_type": "Lock",
        "name": f"Door {lock_id}",
        "description": f"Sanitized door {lock_id}",
        "created_at": created_at,
        "updated_at": created_at,
        "place_id": 7,
        "place": {"id": 7, "name": "HQ"},
        "floor_id": 2,
        "configured": True,
        "online": True,
        "open": False,
        "unlocked": False,
        "locked_down": False,
        "geofence_restriction_enabled": False,
        "geofence_restriction_radius": 100.0,
        "proximity_restriction_enabled": False,
        "time_restriction_enabled": False,
        "time_restriction_time_zone": None,
    }
    lock.update(overrides)
    return lock


def make_event(uuid: str, created_at: str, **overrides: Any) -> dict[str, Any]:
    """One sanitized Kisi event payload (declared columns plus extras)."""
    event: dict[str, Any] = {
        "uuid": uuid,
        "id": 9001,  # retired event id: never declared
        "type": "unlock",
        "action": "Door opened",
        "created_at": created_at,
        "success": True,
        "actor_type": "User",
        "actor_id": 1,
        "actor_name": "Ada Example",
        "actor_email": "ada@example.com",
        "authenticated_by_type": "Card",
        "authenticated_by_id": 55,
        "object_type": "Lock",
        "object_id": 1,
        "object_name": "Door 1",
        "organization_id": 42,
        "place_id": 7,
        "message": "Sanitized audit message",
        "sequence": "1234567890",
        "error_code": None,
        "error_message": None,
        "authorized_by_type": None,
        "authorized_by_id": None,
        "authorized_by_role_id": None,
        "code": None,
        "details": {},
        "via": {"controller": "sanitized"},
    }
    event.update(overrides)
    return event


BOUNDARY_GROUPS = [
    make_group(i + 1, _ts(hhmmss))
    for i, hhmmss in enumerate([*_OUT_OF_WINDOW[:1], *_IN_WINDOW, _OUT_OF_WINDOW[1]])
]
BOUNDARY_USERS = [
    make_user(i + 1, _ts(hhmmss))
    for i, hhmmss in enumerate([*_OUT_OF_WINDOW[:1], *_IN_WINDOW, _OUT_OF_WINDOW[1]])
]
BOUNDARY_LOCKS = [
    make_lock(i + 1, _ts(hhmmss))
    for i, hhmmss in enumerate([*_OUT_OF_WINDOW[:1], *_IN_WINDOW, _OUT_OF_WINDOW[1]])
]
BOUNDARY_EVENTS = [
    make_event(f"evt-{i + 1}", _ts(hhmmss))
    for i, hhmmss in enumerate([*_OUT_OF_WINDOW[:1], *_IN_WINDOW, _OUT_OF_WINDOW[1]])
]  # 3 of the 5 fall inside WINDOW (12:00 is excluded by the client-side check)


def _http_error(url: str, code: int, body: bytes) -> urllib.error.HTTPError:
    return urllib.error.HTTPError(url, code, "Error", Message(), io.BytesIO(body))


class FakeTransport:
    """Canned Kisi API implementing the endpoints' documented semantics.

    Collections page raw records by ``limit``/``offset`` with no time filter.
    Event sets filter their interval inclusively at both ends (stricter than
    the API needs, so the client-side half-open check is what decides), 422
    intervals wider than 90 days (or wider than ``reject_wider_than``), and
    serve cursor pages with ``limit=50`` once finished. ``status_sequence``
    plays the set's lifecycle: the creation response reports its first entry,
    each status poll advances to the next (the last one repeats).
    """

    def __init__(
        self,
        *,
        groups: list[dict[str, Any]] | None = None,
        users: list[dict[str, Any]] | None = None,
        locks: list[dict[str, Any]] | None = None,
        events: list[dict[str, Any]] | None = None,
        status_sequence: list[str] | None = None,
        reject_wider_than: timedelta | None = None,
        synthetic_groups: int = 0,
        page_error: urllib.error.HTTPError | None = None,
        url_error: urllib.error.URLError | None = None,
        raw_body: bytes | None = None,
    ) -> None:
        self.groups = groups if groups is not None else []
        self.users = users if users is not None else []
        self.locks = locks if locks is not None else []
        self.events = events if events is not None else []
        self.status_sequence = status_sequence if status_sequence is not None else ["finished"]
        self.reject_wider_than = reject_wider_than
        self.synthetic_groups = synthetic_groups
        self.page_error = page_error
        self.url_error = url_error
        self.raw_body = raw_body
        self.calls: list[tuple[str, dict[str, str], str, bytes | None]] = []
        self._sets: list[dict[str, Any]] = []

    def __call__(
        self, url: str, headers: Mapping[str, str], method: str, body: bytes | None
    ) -> TransportResponse:
        self.calls.append((url, dict(headers), method, body))
        if self.url_error is not None:
            raise self.url_error
        if self.page_error is not None:
            raise self.page_error
        if self.raw_body is not None:
            return TransportResponse(body=self.raw_body)
        parsed = urllib.parse.urlparse(url)
        query = urllib.parse.parse_qs(parsed.query)
        if method == "POST":
            if parsed.path != "/event_sets":
                raise AssertionError(f"unexpected POST to {parsed.path}")
            if body is None:
                raise AssertionError("event-set POST without a body")
            return TransportResponse(body=self._create_set(url, body))
        if method != "GET":
            raise AssertionError(f"unexpected method {method} for {url}")
        if parsed.path.startswith("/event_sets/"):
            set_id = int(parsed.path.rsplit("/", 1)[1])
            if "limit" in query:
                return TransportResponse(body=self._page(set_id, query))
            return TransportResponse(body=self._status_view(set_id))
        return TransportResponse(
            body=json.dumps(self._collection_page(parsed.path, query)).encode()
        )

    def _collection_page(self, path: str, query: dict[str, list[str]]) -> list[dict[str, Any]]:
        limit = int(query["limit"][0])
        offset = int(query["offset"][0])
        if path == "/groups" and self.synthetic_groups:
            return [
                make_group(i, _ts("03:00:00.000Z"))
                for i in range(offset, min(offset + limit, self.synthetic_groups))
            ]
        records = {
            "/groups": self.groups,
            "/users": self.users,
            "/locks": self.locks,
        }.get(path)
        if records is None:
            raise AssertionError(f"unexpected GET {path}")
        return records[offset : offset + limit]

    def _create_set(self, url: str, body: bytes) -> bytes:
        payload = json.loads(body)
        interval: str = payload["event_set"]["interval"]
        start_s, end_s = interval.split("/")
        start = datetime.fromisoformat(start_s)
        end = datetime.fromisoformat(end_s)
        if end - start > timedelta(days=90) or (
            self.reject_wider_than is not None and end - start > self.reject_wider_than
        ):
            raise _http_error(
                url, 422, b'{"errors": {"interval": "cannot be wider than 90 days"}}'
            )
        in_interval = [
            event
            for event in self.events
            if start <= datetime.fromisoformat(event["created_at"].replace("Z", "+00:00")) <= end
        ]
        statuses = list(self.status_sequence)
        set_id = len(self._sets)
        self._sets.append({"id": set_id, "statuses": statuses, "events": in_interval})
        return json.dumps({"id": set_id, "status": statuses[0], "interval": interval}).encode()

    def _status_view(self, set_id: int) -> bytes:
        event_set = self._sets[set_id]
        if len(event_set["statuses"]) > 1:
            event_set["statuses"].pop(0)
        status = event_set["statuses"][0]
        return json.dumps({"id": set_id, "status": status}).encode()

    def _page(self, set_id: int, query: dict[str, list[str]]) -> bytes:
        event_set = self._sets[set_id]
        limit = int(query["limit"][0])
        start = int(query.get("cursor", ["0"])[0])
        chunk = event_set["events"][start : start + limit]
        next_index = start + len(chunk)
        cursor = str(next_index) if next_index < len(event_set["events"]) else None
        return json.dumps(
            {"id": set_id, "status": "finished", "events": chunk, "cursor": cursor}
        ).encode()


def _connector(transport: FakeTransport, **kwargs: Any) -> KisiConnector:
    return KisiConnector(api_key=API_KEY, transport=transport, **kwargs)


def _populated_transport() -> FakeTransport:
    return FakeTransport(
        groups=BOUNDARY_GROUPS,
        users=BOUNDARY_USERS,
        locks=BOUNDARY_LOCKS,
        events=BOUNDARY_EVENTS,
    )


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_KISI_API_KEY", raising=False)


# --- declarations and configuration (1.1, 1.2) ------------------------------


def test_streams_declares_four_partitioned_specs() -> None:
    connector = _connector(FakeTransport())
    specs = connector.streams()
    assert [spec.name for spec in specs] == ["groups", "users", "locks", "events"]
    for spec in specs:
        assert spec.partition_by == ("event_date",)
        assert spec.write_mode == "overwrite_partition"
        assert "event_date" in spec.schema.names
        for field in spec.schema:
            if isinstance(field.type, pa.TimestampType):
                assert field.type.tz == "UTC"


def test_stream_spec_rejects_non_utc_timestamps() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(
            name="naive-ts",
            schema=pa.schema([pa.field("ts", pa.timestamp("us", tz="US/Eastern"))]),
        )


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_KISI_API_KEY", "settings-key")
    settings = KisiSettings()  # no connector involved: pure env load
    assert settings.api_key == "settings-key"
    description = KisiSettings.model_fields["api_key"].description or ""
    assert "BALT_KISI_API_KEY" in description


def test_env_key_used_when_constructor_omits_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_KISI_API_KEY", "env-key")
    transport = FakeTransport(groups=BOUNDARY_GROUPS)
    connector = KisiConnector(transport=transport)
    list(connector.extract("groups", WINDOW))
    _, headers, _, _ = transport.calls[0]
    assert headers["Authorization"] == "KISI-LOGIN env-key"


def test_constructor_key_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_KISI_API_KEY", "env-key")
    transport = FakeTransport(groups=BOUNDARY_GROUPS)
    connector = KisiConnector(api_key="ctor-key", transport=transport)
    list(connector.extract("groups", WINDOW))
    _, headers, _, _ = transport.calls[0]
    assert headers["Authorization"] == "KISI-LOGIN ctor-key"


def test_missing_key_names_environment_variable() -> None:
    connector = KisiConnector(transport=FakeTransport(groups=BOUNDARY_GROUPS))
    with pytest.raises(ValueError, match="BALT_KISI_API_KEY"):
        connector.extract("groups", WINDOW)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector(FakeTransport()).extract("presences", WINDOW)
    message = str(excinfo.value)
    assert "groups" in message
    assert "events" in message


# --- request construction (2.1) ---------------------------------------------


def test_entity_request_carries_auth_headers_and_query() -> None:
    transport = FakeTransport(groups=BOUNDARY_GROUPS)
    list(_connector(transport).extract("groups", WINDOW))
    url, headers, method, body = transport.calls[0]
    assert url == f"{BASE_URL}/groups?limit=250&offset=0"
    assert method == "GET"
    assert body is None
    assert headers["Authorization"] == f"KISI-LOGIN {API_KEY}"
    assert headers["Accept"] == "application/json"
    assert headers["Content-Type"] == "application/json"


def test_every_request_carries_auth_and_json_headers() -> None:
    transport = _populated_transport()
    connector = _connector(transport)
    for stream in ("groups", "users", "locks", "events"):
        list(connector.extract(stream, WINDOW))
    assert transport.calls  # every request: entity GETs, event-set POST, cursor GETs
    for _, headers, _, _ in transport.calls:
        assert headers["Authorization"] == f"KISI-LOGIN {API_KEY}"
        assert headers["Accept"] == "application/json"
        assert headers["Content-Type"] == "application/json"


# --- window semantics and pagination (2.2) ----------------------------------


def test_half_open_window_filters_both_boundaries() -> None:
    rows = _rows_of(_connector(FakeTransport(groups=BOUNDARY_GROUPS)).extract("groups", WINDOW))
    assert [row["id"] for row in rows] == [2, 3, 4]


def test_historical_window_is_independent_of_now() -> None:
    historical = ExtractWindow(
        start=datetime(2024, 3, 5, tzinfo=UTC), end=datetime(2024, 3, 6, tzinfo=UTC)
    )
    groups = [
        make_group(1, "2024-03-05T12:00:00.000Z"),
        make_group(2, "2024-03-06T12:00:00.000Z"),
        make_group(3, "2026-06-01T10:30:00.000Z"),
    ]
    rows = _rows_of(_connector(FakeTransport(groups=groups)).extract("groups", historical))
    assert [row["id"] for row in rows] == [1]


def test_collection_pages_on_limit_offset_until_short_page() -> None:
    users = [
        make_user(i + 1, (WINDOW.start + timedelta(seconds=20 * i)).isoformat())
        for i in range(150)
    ]
    transport = FakeTransport(users=users)
    rows = _rows_of(_connector(transport).extract("users", WINDOW))
    queries = [
        urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
        for url, _, _, _ in transport.calls
    ]
    assert [q["offset"] for q in queries] == [["0"], ["100"]]  # limit=100, ascending
    assert all(q["limit"] == ["100"] for q in queries)
    assert [row["id"] for row in rows] == list(range(1, 151))


def test_full_page_at_offset_ceiling_raises_instead_of_truncating() -> None:
    transport = FakeTransport(synthetic_groups=20_250)  # 81 pages of 250
    with pytest.raises(KisiAPIError) as excinfo:
        _connector(transport).extract("groups", WINDOW)
    message = str(excinfo.value)
    assert "offset ceiling" in message
    assert "stream 'groups'" in message
    assert "20000" in message
    assert excinfo.value.status is None  # a local limit, not an HTTP failure


def test_created_at_ties_break_on_id() -> None:
    groups = [
        make_group(2, "2026-06-01T10:30:00.000Z"),
        make_group(1, "2026-06-01T10:30:00.000Z"),
    ]
    rows = _rows_of(_connector(FakeTransport(groups=groups)).extract("groups", WINDOW))
    assert [row["id"] for row in rows] == [1, 2]


def test_event_date_derived_from_created_at() -> None:
    rows = _rows_of(_connector(_populated_transport()).extract("users", WINDOW))
    assert rows
    for row in rows:
        assert row["event_date"] == row["created_at"].date()


def test_null_window_time_excludes_record() -> None:
    null_window = make_group(2, "2026-06-01T10:45:00.000Z")
    null_window["created_at"] = None
    groups = [make_group(1, "2026-06-01T10:30:00.000Z"), null_window]
    rows = _rows_of(_connector(FakeTransport(groups=groups)).extract("groups", WINDOW))
    assert [row["id"] for row in rows] == [1]


def test_null_other_timestamp_is_record_level_sparsity() -> None:
    users = [
        make_user(1, "2026-06-01T10:30:00.000Z", last_accessed_at=None),
        make_user(2, "2026-06-01T10:45:00.000Z"),
    ]
    by_id = {row["id"]: row for row in _rows_of(_connector(FakeTransport(users=users)).extract("users", WINDOW))}
    assert by_id[1]["last_accessed_at"] is None
    assert by_id[2]["last_accessed_at"] is not None


def test_batching_uses_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(kisi_module, "_BATCH_ROWS", 2)
    groups = [
        make_group(i + 1, (WINDOW.start + timedelta(minutes=i)).isoformat()) for i in range(3)
    ]
    batches = list(_connector(FakeTransport(groups=groups)).extract("groups", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 1]
    for batch in batches:
        assert batch.schema.equals(GROUPS_SPEC.schema, check_metadata=False)


def test_non_string_timestamp_raises_naming_stream_and_column() -> None:
    groups = [make_group(1, "2026-06-01T10:30:00.000Z", updated_at=1748792000)]
    with pytest.raises(ValueError, match=r"stream 'groups'.*updated_at.*ISO-8601 string"):
        _connector(FakeTransport(groups=groups)).extract("groups", WINDOW)


def test_unparsable_timestamp_raises_naming_stream_and_column() -> None:
    users = [make_user(1, "2026-06-01T10:30:00.000Z", last_accessed_at="yesterday-ish")]
    with pytest.raises(ValueError, match=r"stream 'users'.*last_accessed_at.*ISO-8601"):
        _connector(FakeTransport(users=users)).extract("users", WINDOW)


def test_missing_declared_column_raises_with_zero_batches() -> None:
    group = make_group(1, "2026-06-01T10:30:00.000Z")
    del group["users_count"]
    connector = _connector(FakeTransport(groups=[group]))
    with pytest.raises(ValueError, match="stream 'groups': declared column 'users_count'"):
        connector.extract("groups", WINDOW)  # raises eagerly: zero batches emitted


def test_extra_source_fields_leave_the_stream_unchanged() -> None:
    group = make_group(1, "2026-06-01T10:30:00.000Z", freshly_added_field="ignored")
    batches = list(_connector(FakeTransport(groups=[group])).extract("groups", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(GROUPS_SPEC.schema, check_metadata=False)
    row = batches[0].to_pylist()[0]
    assert "freshly_added_field" not in row
    assert "members_count" not in row  # deprecated source field is dropped
    assert "place" not in row  # nested object: top-level place_id is declared instead
    assert row["place_id"] == 7


# --- events: event sets, splitting, polling, cursors (2.3) ------------------


def test_interval_is_built_only_from_window_bounds() -> None:
    transport = FakeTransport(events=BOUNDARY_EVENTS)
    list(_connector(transport).extract("events", WINDOW))
    post = next(call for call in transport.calls if call[2] == "POST")
    url, _, _, body = post
    assert url == f"{BASE_URL}/event_sets"
    assert body is not None
    payload = json.loads(body)
    assert payload == {
        "event_set": {"interval": "2026-06-01T10:00:00+00:00/2026-06-01T12:00:00+00:00"}
    }


def test_inclusive_server_interval_still_yields_half_open_output() -> None:
    # The fake returns the 12:00 record (inclusive end); the client-side
    # check must exclude it and keep the 10:00 record.
    rows = _rows_of(_connector(FakeTransport(events=BOUNDARY_EVENTS)).extract("events", WINDOW))
    assert [row["uuid"] for row in rows] == ["evt-2", "evt-3", "evt-4"]


def test_window_wider_than_90_days_splits_and_emits_each_event_once() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    window = ExtractWindow(start=start, end=start + timedelta(days=200))
    events = [
        make_event(f"evt-{i:04d}", (start + timedelta(days=4 * i)).isoformat())
        for i in range(48)
    ]
    transport = FakeTransport(events=events)  # rejects intervals wider than 90 days
    rows = _rows_of(_connector(transport).extract("events", window))
    assert [row["uuid"] for row in rows] == [f"evt-{i:04d}" for i in range(48)]
    posts = [call for call in transport.calls if call[2] == "POST"]
    assert len(posts) > 1  # the window was split, never truncated


def test_api_interval_rejection_splits_reactively() -> None:
    start = datetime(2026, 6, 1, tzinfo=UTC)
    window = ExtractWindow(start=start, end=start + timedelta(hours=4))
    events = [
        make_event(f"evt-{i:02d}", (start + timedelta(minutes=45 * i)).isoformat())
        for i in range(6)
    ]
    transport = FakeTransport(events=events, reject_wider_than=timedelta(hours=1))
    rows = _rows_of(_connector(transport).extract("events", window))
    assert [row["uuid"] for row in rows] == [f"evt-{i:02d}" for i in range(6)]
    posts = [call for call in transport.calls if call[2] == "POST"]
    assert len(posts) > 1  # the 422 rejection triggered midpoint splitting


def test_failed_event_set_raises_with_zero_batches() -> None:
    transport = FakeTransport(events=BOUNDARY_EVENTS, status_sequence=["failed"])
    connector = _connector(transport)
    with pytest.raises(KisiAPIError, match=r"event set \d+.*failed"):
        connector.extract("events", WINDOW)  # raises eagerly: zero batches emitted


def test_polls_until_event_set_finishes() -> None:
    transport = FakeTransport(events=BOUNDARY_EVENTS, status_sequence=["in_progress", "finished"])
    rows = _rows_of(_connector(transport).extract("events", WINDOW))
    assert [row["uuid"] for row in rows] == ["evt-2", "evt-3", "evt-4"]
    status_polls = [
        call
        for call in transport.calls
        if call[2] == "GET" and call[0].startswith(f"{BASE_URL}/event_sets/")
        and "limit" not in call[0]
    ]
    assert len(status_polls) == 1


def test_polling_is_bounded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(kisi_module, "_MAX_POLLS", 2)
    monkeypatch.setattr(kisi_module, "_POLL_DELAY", 0.0)
    transport = FakeTransport(events=BOUNDARY_EVENTS, status_sequence=["in_progress"])
    with pytest.raises(KisiAPIError, match="did not finish after 2 status polls"):
        _connector(transport).extract("events", WINDOW)


def test_cursor_exhaustion_ends_pagination() -> None:
    start = WINDOW.start
    events = [
        make_event(f"evt-{i:03d}", (start + timedelta(seconds=i)).isoformat())
        for i in range(120)
    ]
    transport = FakeTransport(events=events)
    rows = _rows_of(_connector(transport).extract("events", WINDOW))
    page_calls = [
        call
        for call in transport.calls
        if call[2] == "GET" and call[0].startswith(f"{BASE_URL}/event_sets/") and "limit" in call[0]
    ]
    assert len(page_calls) == 3  # 50 + 50 + 20, then a null cursor stops pagination
    assert [row["uuid"] for row in rows] == [f"evt-{i:03d}" for i in range(120)]


def test_only_read_methods_are_issued() -> None:
    transport = _populated_transport()
    connector = _connector(transport)
    for stream in ("groups", "users", "locks", "events"):
        list(connector.extract(stream, WINDOW))
    methods = {method for _, _, method, _ in transport.calls}
    assert methods == {"GET", "POST"}
    post_paths = {
        urllib.parse.urlparse(url).path for url, _, method, _ in transport.calls if method == "POST"
    }
    assert post_paths == {"/event_sets"}  # the one allowed non-GET is the event-set query


# --- failure translation (3.1) ----------------------------------------------


@pytest.mark.parametrize("code", [401, 403])
def test_auth_failure_raises_with_status_and_endpoint(code: int) -> None:
    transport = FakeTransport(
        groups=BOUNDARY_GROUPS,
        page_error=_http_error(f"{BASE_URL}/groups", code, b"invalid api key"),
    )
    with pytest.raises(KisiAPIError) as excinfo:
        _connector(transport).extract("groups", WINDOW)
    message = str(excinfo.value)
    assert str(code) in message
    assert f"{BASE_URL}/groups" in message  # endpoint
    assert "BALT_KISI_API_KEY" in message  # actionable configuration hint
    assert excinfo.value.status == code


def test_rate_limit_error_names_documented_limits() -> None:
    transport = FakeTransport(
        groups=BOUNDARY_GROUPS,
        page_error=_http_error(f"{BASE_URL}/groups", 429, b'{"error": "rate limited"}'),
    )
    with pytest.raises(KisiAPIError) as excinfo:
        _connector(transport).extract("groups", WINDOW)
    message = str(excinfo.value)
    assert "429" in message
    assert "5 requests per second" in message
    assert "1 per second" in message  # the event-set creation limit
    assert "rate limited" in message  # body snippet
    assert f"{BASE_URL}/groups" in message
    assert "retry-after" not in message.lower()  # the API documents no rate-limit headers


def test_non_2xx_includes_status_endpoint_and_body_snippet() -> None:
    transport = FakeTransport(
        groups=BOUNDARY_GROUPS,
        page_error=_http_error(f"{BASE_URL}/groups", 500, b"upstream exploded"),
    )
    with pytest.raises(KisiAPIError) as excinfo:
        _connector(transport).extract("groups", WINDOW)
    message = str(excinfo.value)
    assert "500" in message
    assert f"{BASE_URL}/groups" in message
    assert "upstream exploded" in message


def test_transport_failure_raises_connection_error() -> None:
    transport = FakeTransport(groups=BOUNDARY_GROUPS, url_error=urllib.error.URLError("connection refused"))
    with pytest.raises(ConnectionError, match="connection refused"):
        _connector(transport).extract("groups", WINDOW)


def test_malformed_json_raises_value_error() -> None:
    transport = FakeTransport(groups=BOUNDARY_GROUPS, raw_body=b"<html>not json</html>")
    with pytest.raises(ValueError, match="not valid JSON"):
        _connector(transport).extract("groups", WINDOW)


def test_non_array_payload_raises_value_error() -> None:
    transport = FakeTransport(groups=BOUNDARY_GROUPS, raw_body=b'{"message": "ok"}')
    with pytest.raises(ValueError, match="not a JSON array"):
        _connector(transport).extract("groups", WINDOW)


# --- contract acceptance (2.4) ----------------------------------------------


def test_populated_window_passes_contract() -> None:
    counts = assert_connector_contract(_connector(_populated_transport()), WINDOW)
    assert counts == {"groups": 3, "users": 3, "locks": 3, "events": 3}


def test_empty_window_yields_valid_zero_row_stream() -> None:
    counts = assert_connector_contract(_connector(FakeTransport()), WINDOW)
    assert counts == {"groups": 0, "users": 0, "locks": 0, "events": 0}
    reader = as_batch_reader(GROUPS_SPEC, _connector(FakeTransport()).extract("groups", WINDOW))
    assert reader.schema.equals(GROUPS_SPEC.schema, check_metadata=False)
    assert reader.read_all().num_rows == 0
    reader.close()


def test_idempotent_rerun_emits_identical_batches() -> None:
    for stream in ("groups", "users", "locks", "events"):
        first = list(_connector(_populated_transport()).extract(stream, WINDOW))
        second = list(_connector(_populated_transport()).extract(stream, WINDOW))
        assert first and second
        assert pa.Table.from_batches(first).equals(pa.Table.from_batches(second))


def test_error_handling_emits_zero_batches() -> None:
    # missing config, auth failure, rate limit, malformed payload: all raise
    # before an iterator exists, so no batch can be emitted.
    with pytest.raises(ValueError, match="BALT_KISI_API_KEY"):
        KisiConnector(transport=FakeTransport()).extract("groups", WINDOW)
    for error in (
        _http_error(f"{BASE_URL}/groups", 401, b"denied"),
        _http_error(f"{BASE_URL}/groups", 429, b"slow down"),
    ):
        transport = FakeTransport(groups=BOUNDARY_GROUPS, page_error=error)
        with pytest.raises(KisiAPIError):
            _connector(transport).extract("groups", WINDOW)
    malformed = FakeTransport(groups=BOUNDARY_GROUPS, raw_body=b"not json at all")
    with pytest.raises(ValueError):
        _connector(malformed).extract("groups", WINDOW)


def test_schema_drift_extra_field_leaves_stream_unchanged() -> None:
    user = make_user(1, "2026-06-01T10:30:00.000Z", freshly_added_field="ignored")
    batches = list(_connector(FakeTransport(users=[user])).extract("users", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(USERS_SPEC.schema, check_metadata=False)
    assert "freshly_added_field" not in batches[0].schema.names
    row = batches[0].to_pylist()[0]
    assert "freshly_added_field" not in row
    assert row["email"] == "user1@example.com"


def test_schema_drift_missing_declared_column_raises_with_zero_batches() -> None:
    event = make_event("evt-1", "2026-06-01T10:30:00.000Z")
    del event["sequence"]
    connector = _connector(FakeTransport(events=[event]))
    with pytest.raises(ValueError, match="stream 'events': declared column 'sequence'"):
        connector.extract("events", WINDOW)  # raises eagerly: zero batches emitted


def test_locks_stream_matches_spec() -> None:
    rows = _rows_of(_connector(_populated_transport()).extract("locks", WINDOW))
    assert [row["id"] for row in rows] == [2, 3, 4]
    assert LOCKS_SPEC.partition_by == ("event_date",)
