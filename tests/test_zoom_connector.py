"""Unit tests for the Zoom connector: AGENTS.md's five mandated cases.

``/users``, ``/users/{userId}/meetings``, and ``/users/{userId}/recordings``
are reached only through the injectable transport seam, so every response is
a sanitized inline fixture and no network is involved. The five-case checklist
(populated / empty / idempotent / error / schema drift) from AGENTS.md is
joined by the pagination, enumeration, date-chunking, boundary, ordering, and
config cases from this change's tasks.
"""

import json
import urllib.error
from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime
from typing import Any
from urllib.parse import urlparse

import pyarrow as pa
import pytest

from balt.connectors.zoom import (
    ZOOM_MEETINGS_SPEC,
    ZOOM_RECORDINGS_SPEC,
    ZOOM_USERS_SPEC,
    TransportResponse,
    ZoomConnector,
    ZoomSettings,
)
from balt.contracts import ExtractWindow, to_table
from balt.testing import assert_connector_contract

BASE_URL = "https://api.zoom.us/v2"
ACCESS_TOKEN = "sanitized-zoom-access-token"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)


# --- URL and payload builders (mirror the connector's exact query order) ------


def _users_url(*, page_token: str | None = None) -> str:
    url = f"{BASE_URL}/users?page_size=300&status=active"
    return f"{url}&next_page_token={page_token}" if page_token else url


def _meetings_url(user_id: str, *, page_token: str | None = None) -> str:
    url = f"{BASE_URL}/users/{user_id}/meetings?page_size=300&type=scheduled"
    return f"{url}&next_page_token={page_token}" if page_token else url


def _recordings_url(
    user_id: str, first_day: str, last_day: str, *, page_token: str | None = None
) -> str:
    url = (
        f"{BASE_URL}/users/{user_id}/recordings"
        f"?page_size=300&from={first_day}&to={last_day}"
    )
    return f"{url}&next_page_token={page_token}" if page_token else url


def _users_page(
    users: list[dict[str, Any]], *, page_token: str | None = None
) -> TransportResponse:
    payload: dict[str, Any] = {"page_size": len(users), "users": users}
    if page_token is not None:
        payload["next_page_token"] = page_token
    return TransportResponse(status=200, body=json.dumps(payload))


def _meetings_page(
    meetings: list[dict[str, Any]], *, page_token: str | None = None
) -> TransportResponse:
    payload: dict[str, Any] = {"meetings": meetings}
    if page_token is not None:
        payload["next_page_token"] = page_token
    return TransportResponse(status=200, body=json.dumps(payload))


def _recordings_page(
    meetings: list[dict[str, Any]], *, page_token: str | None = None
) -> TransportResponse:
    payload: dict[str, Any] = {"meetings": meetings}
    if page_token is not None:
        payload["next_page_token"] = page_token
    return TransportResponse(status=200, body=json.dumps(payload))


# --- sanitized source fixtures (every declared field present by default) ------


def _user(user_id: str, created_at: str, **fields: Any) -> dict[str, Any]:
    declared: dict[str, Any] = {
        "email": f"{user_id}@example.com",
        "first_name": "Ada",
        "last_name": "Lovelace",
        "type": 2,
        "status": "active",
        "created_at": created_at,
        "last_login_time": "2026-01-01T00:10:00Z",
        "timezone": "America/New_York",
        "dept": "Engineering",
    }
    declared.update(fields)
    return {"id": user_id, **declared}


def _meeting(meeting_id: int, created_at: str, **fields: Any) -> dict[str, Any]:
    declared: dict[str, Any] = {
        "topic": f"Meeting {meeting_id}",
        "agenda": "Weekly sync",
        "duration": 60,
        "start_time": "2026-01-01T11:00:00Z",
        "type": 2,
        "join_url": f"https://zoom.us/j/{meeting_id}",
        "host_id": "user-1",
        "timezone": "UTC",
    }
    declared.update(fields)
    return {"id": meeting_id, "created_at": created_at, **declared}


def _recording_file(recording_start: str, **fields: Any) -> dict[str, Any]:
    declared: dict[str, Any] = {
        "id": "file-0001",
        "meeting_id": "92674392836",
        "recording_start": recording_start,
        "recording_end": "2026-01-01T10:55:00Z",
        "recording_type": "shared_screen_with_speaker_view",
        "file_type": "MP4",
        "file_size": 1048576,
        "status": "completed",
        "play_url": "https://zoom.us/rec/play/abc",
        "download_url": "https://zoom.us/rec/download/abc",
    }
    declared.update(fields)
    return declared


def _recording_meeting(
    uuid: str, files: list[dict[str, Any]], **fields: Any
) -> dict[str, Any]:
    declared: dict[str, Any] = {
        "id": 92674392836,
        "host_id": "user-1",
        "topic": "Weekly sync",
        "start_time": "2026-01-01T10:00:00Z",
        "duration": 60,
    }
    declared.update(fields)
    return {"uuid": uuid, "recording_files": files, **declared}


def _populated_responses() -> dict[str, TransportResponse]:
    """Two users, three meetings, three recording files inside WINDOW."""
    users = [
        _user("user-1", "2026-01-01T10:15:00Z"),
        _user("user-2", "2026-01-01T10:45:00Z"),
    ]
    recordings = [
        _recording_meeting(
            "uuid-1",
            [
                _recording_file("2026-01-01T10:30:00Z"),
                _recording_file(
                    "2026-01-01T10:45:00Z",
                    file_type="M4A",
                    recording_type="audio_only",
                ),
            ],
            host_id="user-1",
        ),
        _recording_meeting(
            "uuid-2",
            [_recording_file("2026-01-01T11:00:00Z", meeting_id="3333")],
            id=3333,
            host_id="user-2",
            topic="Other sync",
        ),
    ]
    return {
        _users_url(): _users_page(users),
        _meetings_url("user-1"): _meetings_page(
            [
                _meeting(111, "2026-01-01T10:30:00Z"),
                _meeting(222, "2026-01-01T11:30:00Z"),
            ]
        ),
        _meetings_url("user-2"): _meetings_page(
            [_meeting(333, "2026-01-01T11:00:00Z", host_id="user-2")]
        ),
        _recordings_url("user-1", "2026-01-01", "2026-01-01"): _recordings_page(
            [recordings[0]]
        ),
        _recordings_url("user-2", "2026-01-01", "2026-01-01"): _recordings_page(
            [recordings[1]]
        ),
    }


class _FakeTransport:
    """Replays canned responses keyed by full URL; records every request.

    URLs without a canned response fall back to an empty page for the three
    known endpoints, so a test can exercise one stream in isolation.
    """

    def __init__(
        self,
        responses: dict[str, TransportResponse] | None = None,
        *,
        error: Exception | None = None,
    ) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self._responses = responses if responses is not None else {}
        self._error = error

    def __call__(self, url: str, headers: Mapping[str, str]) -> TransportResponse:
        self.calls.append((url, dict(headers)))
        if self._error is not None:
            raise self._error
        if url in self._responses:
            return self._responses[url]
        path = urlparse(url).path
        if path == "/v2/users":
            return _users_page([])
        if path.endswith("/meetings"):
            return _meetings_page([])
        if path.endswith("/recordings"):
            return _recordings_page([])
        raise AssertionError(f"unexpected transport call: {url}")


def _connector(
    transport: _FakeTransport | None = None, *, access_token: str | None = ACCESS_TOKEN
) -> ZoomConnector:
    return ZoomConnector(
        access_token=access_token,
        transport=transport if transport is not None else _FakeTransport(),
    )


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_ZOOM_ACCESS_TOKEN", raising=False)


# --- configuration (2.1) ------------------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ZOOM_ACCESS_TOKEN", "env-token")
    settings = ZoomSettings()  # no connector arguments involved
    assert settings.access_token == "env-token"
    description = ZoomSettings.model_fields["access_token"].description or ""
    assert "BALT_ZOOM_ACCESS_TOKEN" in description


def test_env_token_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ZOOM_ACCESS_TOKEN", "env-token")
    transport = _FakeTransport({_users_url(): _users_page([])})
    list(_connector(transport, access_token=None).extract("users", WINDOW))
    _, headers = transport.calls[0]
    assert headers["Authorization"] == "Bearer env-token"


def test_constructor_token_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ZOOM_ACCESS_TOKEN", "env-token")
    transport = _FakeTransport({_users_url(): _users_page([])})
    list(_connector(transport).extract("users", WINDOW))
    _, headers = transport.calls[0]
    assert headers["Authorization"] == f"Bearer {ACCESS_TOKEN}"


def test_missing_config_names_environment_variable() -> None:
    transport = _FakeTransport()  # autouse fixture removed the env variable
    connector = ZoomConnector(transport=transport)
    with pytest.raises(ValueError, match="BALT_ZOOM_ACCESS_TOKEN"):
        connector.extract("users", WINDOW)
    assert transport.calls == []  # raised before any request was sent


# --- streams (1.2) ------------------------------------------------------------


def test_streams_declares_three_specs() -> None:
    assert _connector().streams() == (
        ZOOM_USERS_SPEC,
        ZOOM_MEETINGS_SPEC,
        ZOOM_RECORDINGS_SPEC,
    )


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    for name in ("'users'", "'meetings'", "'recordings'"):
        assert name in str(excinfo.value)


# --- request construction (2.1) ------------------------------------------------


def test_request_carries_bearer_header_and_documented_page_size() -> None:
    transport = _FakeTransport(
        {_users_url(): _users_page([_user("user-1", "2026-01-01T10:15:00Z")])}
    )
    _rows_of(_connector(transport).extract("users", WINDOW))
    url, headers = transport.calls[0]
    assert url == _users_url()  # page_size=300 and status=active, no token yet
    assert headers["Authorization"] == f"Bearer {ACCESS_TOKEN}"
    assert headers["Accept"] == "application/json"
    for _, recorded_headers in transport.calls:
        assert recorded_headers["Authorization"] == f"Bearer {ACCESS_TOKEN}"


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") ------


def test_1_populated_window_matches_spec() -> None:
    """Case 1 — populated window matching spec.schema for all three streams."""
    transport = _FakeTransport(_populated_responses())
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"users": 2, "meetings": 3, "recordings": 3}


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    connector = _connector()  # fake transport defaults to empty pages
    assert list(connector.extract("users", WINDOW)) == []
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"users": 0, "meetings": 0, "recordings": 0}
    for spec in connector.streams():
        table = to_table(spec, connector.extract(spec.name, WINDOW))
        assert table.num_rows == 0
        assert table.schema.equals(spec.schema, check_metadata=False)


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    connector = _connector(_FakeTransport(_populated_responses()))
    for stream in ("users", "meetings", "recordings"):
        first = _rows_of(connector.extract(stream, WINDOW))
        second = _rows_of(connector.extract(stream, WINDOW))
        assert first
        assert first == second


@pytest.mark.parametrize(
    ("body", "needle"),
    [
        ("<html>not json</html>", "malformed JSON"),
        ('["not", "an", "object"]', "not the expected JSON object"),
        (json.dumps({"error": "bad request"}), "with a 'users' list"),
    ],
)
def test_4_error_handling_raises_with_zero_batches(body: str, needle: str) -> None:
    """Case 4 — a failed 200 payload raises and emits zero batches."""
    transport = _FakeTransport({_users_url(): TransportResponse(status=200, body=body)})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=needle):
        emitted.extend(_connector(transport).extract("users", WINDOW))
    assert emitted == []


def test_5_schema_drift_missing_declared_column_raises_zero_batches() -> None:
    """Case 5 — a declared column absent from every record raises, never NULL-fills."""
    users = [
        _user("user-1", "2026-01-01T10:15:00Z"),
        _user("user-2", "2026-01-01T10:45:00Z"),
    ]
    for user in users:
        del user["email"]
    transport = _FakeTransport({_users_url(): _users_page(users)})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="email") as excinfo:
        emitted.extend(_connector(transport).extract("users", WINDOW))
    assert "'users'" in str(excinfo.value)
    assert emitted == []


def test_5_schema_drift_extra_source_fields_never_widen() -> None:
    """Case 5 — a source column added after the spec leaves the stream unchanged."""
    user = _user("user-1", "2026-01-01T10:15:00Z")
    user["pmi"] = 1234567890
    user["verified"] = True
    user["pic_url"] = "https://example.com/pic.png"
    user["custom_attributes"] = {"team": "data"}
    transport = _FakeTransport({_users_url(): _users_page([user])})
    batches = list(_connector(transport).extract("users", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(ZOOM_USERS_SPEC.schema, check_metadata=False)
    for name in ("pmi", "verified", "pic_url", "custom_attributes"):
        assert name not in batches[0].schema.names


# --- window semantics (2.2, 2.3, 2.4) ------------------------------------------


def test_boundary_users_kept_at_start_dropped_at_end() -> None:
    users = [
        _user("u-0959", "2026-01-01T09:59:00Z"),
        _user("u-1000", "2026-01-01T10:00:00Z"),
        _user("u-1159", "2026-01-01T11:59:00Z"),
        _user("u-1200", "2026-01-01T12:00:00Z"),
    ]
    transport = _FakeTransport({_users_url(): _users_page(users)})
    rows = _rows_of(_connector(transport).extract("users", WINDOW))
    assert [row["id"] for row in rows] == ["u-1000", "u-1159"]


def test_boundary_meetings_kept_at_start_dropped_at_end() -> None:
    meetings = [
        _meeting(959, "2026-01-01T09:59:00Z"),
        _meeting(1000, "2026-01-01T10:00:00Z"),
        _meeting(1159, "2026-01-01T11:59:00Z"),
        _meeting(1200, "2026-01-01T12:00:00Z"),
    ]
    transport = _FakeTransport(
        {
            _users_url(): _users_page([_user("user-1", "2026-01-01T00:00:00Z")]),
            _meetings_url("user-1"): _meetings_page(meetings),
        }
    )
    rows = _rows_of(_connector(transport).extract("meetings", WINDOW))
    assert [row["id"] for row in rows] == [1000, 1159]


def test_boundary_recordings_kept_at_start_dropped_at_end() -> None:
    meeting = _recording_meeting(
        "uuid-1",
        [
            _recording_file("2026-01-01T09:59:00Z"),
            _recording_file("2026-01-01T10:00:00Z"),
            _recording_file("2026-01-01T11:59:00Z"),
            _recording_file("2026-01-01T12:00:00Z"),
        ],
    )
    transport = _FakeTransport(
        {
            _users_url(): _users_page([_user("user-1", "2026-01-01T00:00:00Z")]),
            _recordings_url("user-1", "2026-01-01", "2026-01-01"): _recordings_page(
                [meeting]
            ),
        }
    )
    rows = _rows_of(_connector(transport).extract("recordings", WINDOW))
    assert [row["recording_start"].hour for row in rows] == [10, 11]


def test_historical_window_is_independent_of_current_time() -> None:
    window = ExtractWindow(
        start=datetime(2023, 6, 15, tzinfo=UTC),
        end=datetime(2023, 6, 16, tzinfo=UTC),
    )
    transport = _FakeTransport(
        {
            _users_url(): _users_page(
                [
                    _user("u-old", "2023-06-15T08:00:00Z"),
                    _user("u-new", "2023-06-16T08:00:00Z"),
                ]
            ),
        }
    )
    rows = _rows_of(_connector(transport).extract("users", window))
    assert [row["id"] for row in rows] == ["u-old"]

    # Recordings date ranges derive from the historical window, not today.
    transport = _FakeTransport(
        {
            _users_url(): _users_page([_user("user-1", "2023-06-01T00:00:00Z")]),
            _recordings_url("user-1", "2023-06-15", "2023-06-15"): _recordings_page(
                [_recording_meeting("uuid-old", [_recording_file("2023-06-15T10:00:00Z")])]
            ),
        }
    )
    rows = _rows_of(_connector(transport).extract("recordings", window))
    assert [row["uuid"] for row in rows] == ["uuid-old"]
    assert transport.calls[-1][0] == _recordings_url("user-1", "2023-06-15", "2023-06-15")


# --- pagination and enumeration (2.2, 2.3) -------------------------------------


def test_users_pagination_follows_next_page_token_to_exhaustion() -> None:
    transport = _FakeTransport(
        {
            _users_url(): _users_page(
                [_user("u-a", "2026-01-01T10:05:00Z")], page_token="tok-1"
            ),
            _users_url(page_token="tok-1"): _users_page(
                [_user("u-b", "2026-01-01T10:15:00Z")], page_token="tok-2"
            ),
            _users_url(page_token="tok-2"): _users_page(
                [_user("u-c", "2026-01-01T11:45:00Z")]
            ),
        }
    )
    rows = _rows_of(_connector(transport).extract("users", WINDOW))
    assert [row["id"] for row in rows] == ["u-a", "u-b", "u-c"]
    assert [call[0] for call in transport.calls] == [
        _users_url(),
        _users_url(page_token="tok-1"),
        _users_url(page_token="tok-2"),
    ]


def test_meetings_enumerate_every_user_and_page_per_user() -> None:
    users = [
        _user("user-1", "2026-01-01T10:05:00Z"),
        _user("user-2", "2026-01-01T10:10:00Z"),
        _user("user-3", "2026-01-01T10:12:00Z"),
    ]
    transport = _FakeTransport(
        {
            _users_url(): _users_page(users),
            _meetings_url("user-1"): _meetings_page(
                [_meeting(111, "2026-01-01T10:30:00Z")], page_token="tok-1"
            ),
            _meetings_url("user-1", page_token="tok-1"): _meetings_page(
                [_meeting(444, "2026-01-01T13:00:00Z")]  # outside the window
            ),
            _meetings_url("user-2"): _meetings_page(
                [_meeting(333, "2026-01-01T11:00:00Z", host_id="user-2")]
            ),
            # user-3 has no meetings at all: contributes nothing.
        }
    )
    rows = _rows_of(_connector(transport).extract("meetings", WINDOW))
    assert [(row["id"], row["user_id"]) for row in rows] == [
        (111, "user-1"),
        (333, "user-2"),
    ]
    urls = [call[0] for call in transport.calls]
    assert urls[0] == _users_url()  # account walk precedes every per-user query
    assert _meetings_url("user-1", page_token="tok-1") in urls
    assert _meetings_url("user-3") in urls


def test_recordings_pagination_per_date_range() -> None:
    transport = _FakeTransport(
        {
            _users_url(): _users_page([_user("user-1", "2026-01-01T00:00:00Z")]),
            _recordings_url("user-1", "2026-01-01", "2026-01-01"): _recordings_page(
                [_recording_meeting("uuid-1", [_recording_file("2026-01-01T10:30:00Z")])],
                page_token="tok-1",
            ),
            _recordings_url(
                "user-1", "2026-01-01", "2026-01-01", page_token="tok-1"
            ): _recordings_page(
                [_recording_meeting("uuid-2", [_recording_file("2026-01-01T11:30:00Z")])]
            ),
        }
    )
    rows = _rows_of(_connector(transport).extract("recordings", WINDOW))
    assert [row["uuid"] for row in rows] == ["uuid-1", "uuid-2"]
    assert transport.calls[-1][0] == _recordings_url(
        "user-1", "2026-01-01", "2026-01-01", page_token="tok-1"
    )


# --- recordings date chunking (2.4) ---------------------------------------------


def test_recordings_window_wider_than_a_month_issues_covering_day_ranges() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 15, tzinfo=UTC),
        end=datetime(2026, 3, 20, 12, tzinfo=UTC),
    )
    chunks = [
        ("2026-01-15", "2026-01-31"),
        ("2026-02-01", "2026-02-28"),
        ("2026-03-01", "2026-03-20"),
    ]
    responses = {_users_url(): _users_page([_user("user-1", "2026-01-01T00:00:00Z")])}
    meetings = [
        _recording_meeting("uuid-early", [_recording_file("2026-01-20T10:00:00Z")]),
        _recording_meeting("uuid-mid", [_recording_file("2026-02-10T10:00:00Z")]),
        _recording_meeting("uuid-late", [_recording_file("2026-03-19T23:00:00Z")]),
    ]
    for (first_day, last_day), meeting in zip(chunks, meetings, strict=True):
        responses[_recordings_url("user-1", first_day, last_day)] = _recordings_page(
            [meeting]
        )
    transport = _FakeTransport(responses)
    rows = _rows_of(_connector(transport).extract("recordings", window))
    assert [row["uuid"] for row in rows] == ["uuid-early", "uuid-mid", "uuid-late"]
    # Non-overlapping ranges derived from the window alone: next range starts
    # the day after the previous one ended, each within a single calendar month.
    recording_calls = [call[0] for call in transport.calls if "/recordings" in call[0]]
    assert recording_calls == [
        _recordings_url("user-1", first_day, last_day) for first_day, last_day in chunks
    ]


def test_over_covered_recording_is_emitted_once() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 2, 15, tzinfo=UTC),
    )
    shared = _recording_meeting("uuid-shared", [_recording_file("2026-01-05T10:00:00Z")])
    responses = {_users_url(): _users_page([_user("user-1", "2026-01-01T00:00:00Z")])}
    for first_day, last_day in (("2026-01-01", "2026-01-31"), ("2026-02-01", "2026-02-14")):
        responses[_recordings_url("user-1", first_day, last_day)] = _recordings_page(
            [shared]
        )
    transport = _FakeTransport(responses)
    rows = _rows_of(_connector(transport).extract("recordings", window))
    assert len(rows) == 1
    assert rows[0]["uuid"] == "uuid-shared"


def test_flattened_recording_rows_carry_meeting_context() -> None:
    meeting = _recording_meeting(
        "uuid-1",
        [_recording_file("2026-01-01T10:30:00Z", file_size=2097152)],
        id=3333,
        host_id="user-1",
        topic="Quarterly review",
        start_time="2026-01-01T10:25:00Z",
        duration=45,
    )
    transport = _FakeTransport(
        {
            _users_url(): _users_page([_user("user-1", "2026-01-01T00:00:00Z")]),
            _recordings_url("user-1", "2026-01-01", "2026-01-01"): _recordings_page(
                [meeting]
            ),
        }
    )
    rows = _rows_of(_connector(transport).extract("recordings", WINDOW))
    assert rows == [
        {
            "uuid": "uuid-1",
            "meeting_id": "92674392836",
            "host_id": "user-1",
            "topic": "Quarterly review",
            "start_time": datetime(2026, 1, 1, 10, 25, tzinfo=UTC),
            "duration": 45,
            "recording_start": datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
            "recording_end": datetime(2026, 1, 1, 10, 55, tzinfo=UTC),
            "recording_type": "shared_screen_with_speaker_view",
            "file_type": "MP4",
            "file_size": 2097152,
            "status": "completed",
            "play_url": "https://zoom.us/rec/play/abc",
            "download_url": "https://zoom.us/rec/download/abc",
            "event_date": date(2026, 1, 1),
        }
    ]


# --- ordering and batching (2.5) ------------------------------------------------


def test_shuffled_page_order_emits_identical_sorted_batches() -> None:
    forward = _FakeTransport(
        {
            _users_url(): _users_page(
                [_user("u-1", "2026-01-01T10:15:00Z")], page_token="tok-1"
            ),
            _users_url(page_token="tok-1"): _users_page(
                [
                    _user("u-2", "2026-01-01T10:15:00Z"),
                    _user("u-3", "2026-01-01T10:45:00Z"),
                ]
            ),
        }
    )
    shuffled = _FakeTransport(
        {
            _users_url(): _users_page(
                [_user("u-3", "2026-01-01T10:45:00Z")], page_token="tok-1"
            ),
            _users_url(page_token="tok-1"): _users_page(
                [
                    _user("u-2", "2026-01-01T10:15:00Z"),
                    _user("u-1", "2026-01-01T10:15:00Z"),
                ]
            ),
        }
    )
    rows_forward = _rows_of(_connector(forward).extract("users", WINDOW))
    rows_shuffled = _rows_of(_connector(shuffled).extract("users", WINDOW))
    assert rows_forward == rows_shuffled
    # (created_at, id): ties on created_at break on id.
    assert [row["id"] for row in rows_forward] == ["u-1", "u-2", "u-3"]


def test_sort_tie_breakers_match_the_declared_identity() -> None:
    # meetings: (created_at, user_id, id)
    transport = _FakeTransport(
        {
            _users_url(): _users_page(
                [_user("user-1", "2026-01-01T00:00:00Z"), _user("user-2", "2026-01-01T00:01:00Z")]
            ),
            _meetings_url("user-1"): _meetings_page(
                [_meeting(999, "2026-01-01T10:15:00Z")]
            ),
            _meetings_url("user-2"): _meetings_page(
                [_meeting(111, "2026-01-01T10:15:00Z", host_id="user-2")]
            ),
        }
    )
    rows = _rows_of(_connector(transport).extract("meetings", WINDOW))
    assert [(row["user_id"], row["id"]) for row in rows] == [
        ("user-1", 999),
        ("user-2", 111),
    ]

    # recordings: (recording_start, uuid, recording_type, file_type)
    meeting = _recording_meeting(
        "uuid-1",
        [
            _recording_file("2026-01-01T10:30:00Z"),  # shared_screen...
            _recording_file(
                "2026-01-01T10:30:00Z", file_type="M4A", recording_type="audio_only"
            ),
        ],
    )
    transport = _FakeTransport(
        {
            _users_url(): _users_page([_user("user-1", "2026-01-01T00:00:00Z")]),
            _recordings_url("user-1", "2026-01-01", "2026-01-01"): _recordings_page(
                [meeting]
            ),
        }
    )
    rows = _rows_of(_connector(transport).extract("recordings", WINDOW))
    # Same start and uuid: recording_type breaks the tie ("audio_only" first).
    assert [row["recording_type"] for row in rows] == [
        "audio_only",
        "shared_screen_with_speaker_view",
    ]


def test_rows_accumulate_into_batches_of_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.zoom.connector._BATCH_ROWS", 2)
    users = [
        _user(f"u-{index}", f"2026-01-01T10:0{index}:00Z") for index in range(5)
    ]
    transport = _FakeTransport({_users_url(): _users_page(users)})
    batches = list(_connector(transport).extract("users", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(ZOOM_USERS_SPEC.schema, check_metadata=False)


# --- required timestamps (2.2, 2.4) ----------------------------------------------


@pytest.mark.parametrize("failure", ["missing", "unparseable"])
def test_required_timestamp_failure_names_stream_and_record(failure: str) -> None:
    users = [
        _user("u-ok", "2026-01-01T10:15:00Z"),
        _user("u-bad", "2026-01-01T10:30:00Z"),
    ]
    if failure == "missing":
        del users[1]["created_at"]
    else:
        users[1]["created_at"] = "not-a-timestamp"
    transport = _FakeTransport({_users_url(): _users_page(users)})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        emitted.extend(_connector(transport).extract("users", WINDOW))
    message = str(excinfo.value)
    assert "'users'" in message
    assert "created_at" in message
    assert "u-bad" in message
    assert emitted == []


# --- schema drift and record-level sparsity (2.5) --------------------------------


def test_record_level_sparsity_emits_null() -> None:
    full = _meeting(111, "2026-01-01T10:30:00Z")
    no_agenda = _meeting(222, "2026-01-01T11:00:00Z")
    del no_agenda["agenda"]
    null_agenda = _meeting(333, "2026-01-01T11:30:00Z", agenda=None)
    transport = _FakeTransport(
        {
            _users_url(): _users_page([_user("user-1", "2026-01-01T00:00:00Z")]),
            _meetings_url("user-1"): _meetings_page([full, no_agenda, null_agenda]),
        }
    )
    rows = _rows_of(_connector(transport).extract("meetings", WINDOW))
    assert [row["agenda"] for row in rows] == ["Weekly sync", None, None]


def test_recording_end_sparsity_emits_null() -> None:
    processing = _recording_file("2026-01-01T10:45:00Z", file_type="M4A")
    del processing["recording_end"]
    meeting = _recording_meeting(
        "uuid-1", [_recording_file("2026-01-01T10:30:00Z"), processing]
    )
    transport = _FakeTransport(
        {
            _users_url(): _users_page([_user("user-1", "2026-01-01T00:00:00Z")]),
            _recordings_url("user-1", "2026-01-01", "2026-01-01"): _recordings_page(
                [meeting]
            ),
        }
    )
    rows = _rows_of(_connector(transport).extract("recordings", WINDOW))
    assert [row["recording_end"] for row in rows] == [
        datetime(2026, 1, 1, 10, 55, tzinfo=UTC),
        None,
    ]


# --- failure translation (2.1) ----------------------------------------------------


@pytest.mark.parametrize("status", [401, 403])
def test_auth_failure_raises_permission_error_with_status_and_endpoint(
    status: int,
) -> None:
    body = json.dumps(
        {"message": "Invalid access token.", "reason": "invalid_access_token"}
    )
    transport = _FakeTransport(
        {_users_url(): TransportResponse(status=status, body=body)}
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError) as excinfo:
        emitted.extend(_connector(transport).extract("users", WINDOW))
    message = str(excinfo.value)
    assert str(status) in message
    assert "/users" in message
    assert "BALT_ZOOM_ACCESS_TOKEN" in message
    assert "Invalid access token." in message
    assert emitted == []


def test_401_on_a_later_page_still_emits_zero_batches() -> None:
    """A token that expires mid-extract fails the run with zero batches."""
    transport = _FakeTransport(
        {
            _users_url(): _users_page(
                [_user("u-a", "2026-01-01T10:05:00Z")], page_token="tok-1"
            ),
            _users_url(page_token="tok-1"): TransportResponse(
                status=401,
                body=json.dumps({"message": "Access token is expired."}),
            ),
        }
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError, match="401"):
        emitted.extend(_connector(transport).extract("users", WINDOW))
    assert emitted == []


def test_non_2xx_raises_with_status_endpoint_and_zoom_message() -> None:
    body = json.dumps({"message": "Unexpected error. Try again.", "errorCode": 124})
    transport = _FakeTransport(
        {_users_url(): TransportResponse(status=500, body=body)}
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        emitted.extend(_connector(transport).extract("users", WINDOW))
    message = str(excinfo.value)
    assert "500" in message
    assert "/users" in message
    assert "Unexpected error. Try again." in message
    assert "errorCode: 124" in message
    assert emitted == []


def test_transport_failure_raises_connection_error() -> None:
    transport = _FakeTransport(error=urllib.error.URLError("timed out"))
    with pytest.raises(ConnectionError, match="timed out") as excinfo:
        list(_connector(transport).extract("users", WINDOW))
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)
