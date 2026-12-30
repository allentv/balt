"""Contract case for LaunchDarklyConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "LaunchDarklyConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured LaunchDarklyConnector: env credentials and a fake transport.

    The canned transport serves populated fakes for all three streams inside
    the canonical window 2026-01-01T00:00Z -> 2026-01-01T01:00Z: a flag created
    mid-window, one audit entry marking the ``prod`` environment, and the
    current ``prod`` environment configuration (with SDK keys that must never
    be projected).
    """
    import json
    from collections.abc import Mapping

    from balt.connectors.launchdarkly import LaunchDarklyConnector, TransportResponse

    monkeypatch.setenv("BALT_LAUNCHDARKLY_API_TOKEN", "gate-api-token")
    monkeypatch.setenv("BALT_LAUNCHDARKLY_PROJECT_KEY", "example-project")

    flag: dict[str, object] = {
        "key": "gate-flag",
        "name": "Gate flag",
        "description": "Gate flag description",
        "kind": "standard",
        "creationDate": 1767227400000,  # 2026-01-01T00:30:00Z in epoch ms
        "tags": ["gate"],
        "variations": [{"key": "on", "value": True}],
        "defaults": {"on": 0},
        "environments": {"production": {"on": True, "targets": []}},
        "_version": 3,  # undeclared: dropped by projection
    }
    entry: dict[str, object] = {
        "_id": "audit-gate-1",
        "_accountId": "gate-account",
        "date": 1767227400000,
        "kind": "environment",
        "name": "Updated environment",
        "description": "Updated environment: production",
        "shortDescription": "Updated environment",
        "comment": None,
        "title": None,
        "titleVerb": None,
        "member": {"_id": "member-1", "email": "gate@example.com"},
        "token": None,
        "target": {
            "name": "production",
            "resources": ["proj/example-project:env/prod"],
        },
        "accesses": [
            {"action": "updateEnvironment", "resource": "proj/example-project:env/prod"}
        ],
        "relatedFlag": None,  # undeclared: dropped by projection
    }
    env: dict[str, object] = {
        "_links": {},
        "_id": "gate-env",
        "key": "prod",
        "name": "Production",
        "apiKey": "gate-sdk-key-must-not-emit",
        "mobileKey": "gate-mobile-key-must-not-emit",
        "color": "00A1C7",
        "defaultTtl": 0,
        "secureMode": True,
        "defaultTrackEvents": False,
        "requireComments": False,
        "confirmChanges": True,
        "tags": ["gate"],
        "critical": True,
    }
    flags_body = json.dumps({"items": [flag], "totalCount": 1, "_links": {}})
    audit_body = json.dumps({"items": [entry], "_links": {}})
    env_body = json.dumps({"items": [env], "_links": {}})

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        if "/api/v2/flags/" in url:
            return TransportResponse(status=200, body=flags_body)
        if "/auditlog" in url:
            return TransportResponse(status=200, body=audit_body)
        if "/environments" in url:
            return TransportResponse(status=200, body=env_body)
        raise AssertionError(f"unexpected transport call: {url}")

    return LaunchDarklyConnector(transport=transport)
