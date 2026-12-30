"""Contract case for Auth0Connector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "Auth0Connector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured Auth0Connector: env credentials and a fake transport (one row per stream)."""
    import json
    from collections.abc import Mapping

    from balt.connectors.auth0 import Auth0Connector

    monkeypatch.setenv("BALT_AUTH0_DOMAIN", "gate.auth0.com")
    monkeypatch.setenv("BALT_AUTH0_CLIENT_ID", "gate-client-id")
    monkeypatch.setenv("BALT_AUTH0_CLIENT_SECRET", "gate-client-secret")

    token = b'{"access_token": "gate-token"}'
    user: dict[str, object] = {
        "user_id": "auth0|gate-user",
        "email": "gate@example.com",
        "email_verified": True,
        "name": "Gate User",
        "nickname": "gate",
        "picture": "https://example.com/gate.png",
        "created_at": "2026-01-01T00:30:00.000Z",
        "updated_at": "2026-01-01T00:30:00.000Z",
        "logins_count": 3,
        "identities": [],  # undeclared: dropped by projection
    }
    log = {
        "log_id": "9002026010100300000000000000000000000000000000000001",
        "date": "2026-01-01T00:30:00.000Z",
        "type": "s",
        "description": "Successful login",
        "connection": "Username-Password-Authentication",
        "client_name": "Gate App",
        "user_id": "auth0|gate-user",
        "ip": "203.0.113.7",
        "user_agent": "gate-agent",  # undeclared: dropped by projection
    }

    def transport(
        method: str, url: str, headers: Mapping[str, str], body: bytes | None
    ) -> bytes:
        if url.endswith("/oauth/token"):
            return token
        return json.dumps([user] if "/users" in url else [log]).encode()

    return Auth0Connector(transport=transport)
