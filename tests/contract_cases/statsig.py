"""Contract case for StatsigConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "StatsigConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured StatsigConnector: env key and canned pages for the canonical window.

    Every stream returns one in-window record for 2026-01-01T00:00Z ->
    2026-01-01T01:00Z (effective change time / reconstructed audit timestamp
    at 00:30Z), routed by request path so the same fake serves all three
    streams.
    """
    import json
    from collections.abc import Mapping
    from datetime import UTC, datetime
    from typing import Any
    from urllib.parse import urlparse

    from balt.connectors.statsig import StatsigConnector, TransportResponse

    monkeypatch.setenv("BALT_STATSIG_API_KEY", "gate-console-api-key")

    in_window = int(datetime(2026, 1, 1, 0, 30, tzinfo=UTC).timestamp() * 1000)

    gate: dict[str, Any] = {
        "id": "gate-canonical",
        "name": "Canonical Gate",
        "idType": "userID",
        "tags": ["gate"],
        "rules": [{"name": "everyone", "passPercentage": 100}],
        "creatorID": "creator-1",
        "creatorName": "Gate Creator",
        "lastModifierID": None,
        "lastModifierName": None,
        "version": 1,
        "createdTime": in_window,
        "lastModifiedTime": None,
        "permalink": "https://console.statsig.com/company/gates/gate-canonical",
        "targetApps": [],
        "holdoutIDs": [],
        "checksPerHour": 0,
    }
    config: dict[str, Any] = {
        "id": "config-canonical",
        "name": "Canonical Config",
        "idType": "userID",
        "defaultValue": {"fallback": True},
        "tags": ["config"],
        "rules": [],
        "creatorID": "creator-1",
        "creatorName": "Gate Creator",
        "lastModifierID": None,
        "lastModifierName": None,
        "version": 1,
        "createdTime": in_window,
        "lastModifiedTime": None,
        "permalink": "https://console.statsig.com/company/dynamic_configs/config-canonical",
        "targetApps": [],
        "holdoutIDs": [],
    }
    entry: dict[str, Any] = {
        "id": "audit-canonical",
        "name": "Canonical Gate",
        "changeLog": "Created Gate",
        "actionType": "gate_create",
        "date": "2026-01-01",
        "time": "00:30:00",
        "updatedBy": "Gate Creator",
        "updatedByUserID": "user-1",
        "modifierEmail": "creator@example.com",
        "changes": {"rules": {"new": [], "old": []}},
        "tags": ["gate"],
        "targetAppIDs": ["app-1"],
    }

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        path = urlparse(url).path
        if path.endswith("/gates"):
            data = [gate]
        elif path.endswith("/dynamic_configs"):
            data = [config]
        elif path.endswith("/audit_logs"):
            data = [entry]
        else:
            raise AssertionError(f"unexpected transport call: {url}")
        payload = {
            "message": "Listed successfully.",
            "data": data,
            "pagination": {
                "itemsPerPage": 10,
                "pageNumber": 1,
                "nextPage": None,
                "previousPage": None,
                "totalItems": 1,
            },
        }
        return TransportResponse(status=200, body=json.dumps(payload))

    return StatsigConnector(transport=transport)
