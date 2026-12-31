"""Contract case for CommercetoolsConnector."""

import json

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "CommercetoolsConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured CommercetoolsConnector: env credentials and a fake transport (one row).

    The fake implements the token POST and one full page per stream for the
    canonical window 2026-01-01T00:00Z -> 2026-01-01T01:00Z.
    """
    from collections.abc import Mapping

    from balt.connectors.commercetools import CommercetoolsConnector

    monkeypatch.setenv("BALT_COMMERCETOOLS_PROJECT_KEY", "gate-project")
    monkeypatch.setenv("BALT_COMMERCETOOLS_REGION", "us-central1.gcp")
    monkeypatch.setenv("BALT_COMMERCETOOLS_CLIENT_ID", "gate-client-id")
    monkeypatch.setenv("BALT_COMMERCETOOLS_CLIENT_SECRET", "gate-client-secret")

    token = b'{"access_token": "gate-token", "token_type": "Bearer", "expires_in": 172800}'
    pages = {
        "products": [
            {
                "id": "prod-gate",
                "version": 1,
                "createdAt": "2026-01-01T00:30:00.000Z",
                "lastModifiedAt": "2026-01-01T00:30:00.000Z",
                "productType": {"id": "pt-gate"},
                "masterData": {
                    "published": True,
                    "hasStagedChanges": False,
                    "current": {
                        "name": {"en": "Gate Product"},
                        "slug": {"en": "gate-product"},
                    },
                },
                "categoryRef": {"id": "cat-gate"},  # undeclared: must be dropped
            }
        ],
        "orders": [
            {
                "id": "order-gate",
                "version": 3,
                "createdAt": "2026-01-01T00:30:00.000Z",
                "lastModifiedAt": "2026-01-01T00:30:00.000Z",
                "orderState": "Open",
                "totalPrice": {"centAmount": 1999, "currencyCode": "USD"},
                "lineItems": [{"id": "li-gate"}],
                "orderNumber": "ON-GATE",  # undeclared: must be dropped
            }
        ],
        "customers": [
            {
                "id": "cust-gate",
                "version": 2,
                "createdAt": "2026-01-01T00:30:00.000Z",
                "lastModifiedAt": "2026-01-01T00:30:00.000Z",
                "email": "gate@example.com",
                "isEmailVerified": True,
                "addresses": [{"id": "addr-gate"}],
                "authenticationMode": "Password",
                "lastName": "Example",  # undeclared: must be dropped
            }
        ],
    }

    def transport(
        method: str, url: str, headers: Mapping[str, str], body: bytes | None
    ) -> bytes:
        if url.endswith("/oauth/token"):
            return token
        resource = url.split("?")[0].rsplit("/", 1)[-1]
        return json.dumps({"results": pages[resource]}).encode()

    return CommercetoolsConnector(transport=transport)
