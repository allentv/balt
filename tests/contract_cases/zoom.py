"""Contract case for ZoomConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "ZoomConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured ZoomConnector: env token and canned responses for the canonical window.

    Every stream returns one in-window record for 2026-01-01T00:00Z ->
    2026-01-01T01:00Z, routed by request path so the same fake serves the
    account walk shared by all three streams.
    """
    import json
    from collections.abc import Mapping
    from urllib.parse import urlparse

    from balt.connectors.zoom import TransportResponse, ZoomConnector

    monkeypatch.setenv("BALT_ZOOM_ACCESS_TOKEN", "gate-access-token")

    user = {
        "id": "gate-user",
        "email": "gate-user@example.com",
        "first_name": "Gate",
        "last_name": "User",
        "type": 2,
        "status": "active",
        "created_at": "2026-01-01T00:30:00Z",
        "last_login_time": "2026-01-01T00:10:00Z",
        "timezone": "UTC",
        "dept": "Data",
    }
    meeting = {
        "id": 92674392836,
        "created_at": "2026-01-01T00:30:00Z",
        "topic": "Gate sync",
        "agenda": "Canonical window",
        "duration": 45,
        "start_time": "2026-01-01T00:45:00Z",
        "type": 2,
        "join_url": "https://zoom.us/j/92674392836",
        "host_id": "gate-user",
        "timezone": "UTC",
    }
    recording = {
        "uuid": "gate-uuid",
        "host_id": "gate-user",
        "topic": "Gate sync",
        "start_time": "2026-01-01T00:00:00Z",
        "duration": 45,
        "recording_files": [
            {
                "id": "file-gate",
                "meeting_id": "92674392836",
                "recording_start": "2026-01-01T00:30:00Z",
                "recording_end": "2026-01-01T00:45:00Z",
                "recording_type": "shared_screen_with_speaker_view",
                "file_type": "MP4",
                "file_size": 2097152,
                "status": "completed",
                "play_url": "https://zoom.us/rec/play/gate",
                "download_url": "https://zoom.us/rec/download/gate",
            }
        ],
    }

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        path = urlparse(url).path
        if path.endswith("/meetings"):
            body = json.dumps({"meetings": [meeting]})
        elif path.endswith("/recordings"):
            body = json.dumps({"meetings": [recording]})
        elif path == "/v2/users":
            body = json.dumps({"users": [user]})
        else:
            raise AssertionError(f"unexpected transport call: {url}")
        return TransportResponse(status=200, body=body)

    return ZoomConnector(transport=transport)
