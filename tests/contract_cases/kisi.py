"""Contract case for KisiConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "KisiConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured KisiConnector: env key and a fake transport (one row per stream).

    The fake serves the canonical window 2026-01-01T00:00Z -> 2026-01-01T01:00Z:
    each collection GET returns one in-window record, the event-set POST
    returns an immediately-finished set, and its page GET returns one event
    with a null cursor.
    """
    import json
    from collections.abc import Mapping
    from typing import Any

    from balt.connectors.kisi import KisiConnector, TransportResponse

    monkeypatch.setenv("BALT_KISI_API_KEY", "gate-api-key")

    created = "2026-01-01T00:30:00.000Z"
    group: dict[str, Any] = {
        "id": 1,
        "resource_type": "Group",
        "name": "Gate Group",
        "description": "Gate access group",
        "created_at": created,
        "updated_at": created,
        "users_count": 1,
        "locks_count": 1,
        "elevator_stops_count": 0,
        "place_id": 7,
        "place": {"id": 7, "name": "Gate Place"},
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
        "members_count": 1,
    }
    user: dict[str, Any] = {
        "id": 1,
        "resource_type": "User",
        "name": "Gate User",
        "email": "gate@example.com",
        "created_at": created,
        "updated_at": created,
        "metadata": {},
        "access_enabled": True,
        "last_accessed_at": created,
        "scim_access_enabled": False,
        "notes": None,
        "organization_id": 42,
        "confirmed": True,
        "groups_count": 1,
    }
    lock: dict[str, Any] = {
        "id": 1,
        "resource_type": "Lock",
        "name": "Gate Door",
        "description": "Gate door",
        "created_at": created,
        "updated_at": created,
        "place_id": 7,
        "place": {"id": 7, "name": "Gate Place"},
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
    event: dict[str, Any] = {
        "uuid": "00000000-0000-0000-0000-000000000001",
        "id": 1,
        "type": "unlock",
        "action": "Door opened",
        "created_at": created,
        "success": True,
        "actor_type": "User",
        "actor_id": 1,
        "actor_name": "Gate User",
        "actor_email": "gate@example.com",
        "authenticated_by_type": "Card",
        "authenticated_by_id": 55,
        "object_type": "Lock",
        "object_id": 1,
        "object_name": "Gate Door",
        "organization_id": 42,
        "place_id": 7,
        "message": "Gate audit message",
        "sequence": "1",
        "error_code": None,
        "error_message": None,
        "details": {},
        "via": {},
    }
    records: dict[str, list[dict[str, Any]]] = {
        "/groups": [group],
        "/users": [user],
        "/locks": [lock],
    }

    def transport(
        url: str, headers: Mapping[str, str], method: str, body: bytes | None
    ) -> TransportResponse:
        from urllib.parse import urlparse

        parsed = urlparse(url)
        if method == "POST":
            created_set = json.dumps({"id": 1, "status": "finished", "interval": ""})
            return TransportResponse(body=created_set.encode())
        if parsed.path.startswith("/event_sets/"):
            page = json.dumps({"id": 1, "status": "finished", "events": [event], "cursor": None})
            return TransportResponse(body=page.encode())
        if parsed.path not in records:
            raise AssertionError(f"unexpected GET {parsed.path}")
        return TransportResponse(body=json.dumps(records[parsed.path]).encode())

    return KisiConnector(transport=transport)
