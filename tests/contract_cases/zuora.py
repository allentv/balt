"""Contract case for ZuoraConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "ZuoraConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured ZuoraConnector: env credentials and a fake transport (one row)."""
    import json
    from collections.abc import Mapping

    from balt.connectors.zuora import ZuoraConnector

    monkeypatch.setenv("BALT_ZUORA_CLIENT_ID", "gate-client-id")
    monkeypatch.setenv("BALT_ZUORA_CLIENT_SECRET", "gate-client-secret")
    monkeypatch.setenv("BALT_ZUORA_HOST", "https://gate.zuora.test")

    token = b'{"access_token": "gate-token"}'
    pages = [
        json.dumps(
            {
                "success": True,
                "data": [
                    {
                        "id": "inv-gate",
                        "invoiceNumber": "INV-GATE",
                        "accountId": "acct-gate",
                        "status": "Posted",
                        "invoiceDate": "2026-01-01",
                        "dueDate": "2026-01-15",
                        "amount": 10.0,
                        "updatedDate": "2026-01-01T00:30:00+00:00",
                    }
                ],
            }
        ).encode()
    ]

    def transport(
        method: str, url: str, headers: Mapping[str, str], body: bytes | None
    ) -> bytes:
        if url.endswith("/oauth/token"):
            return token
        return pages.pop(0)

    return ZuoraConnector(transport=transport)
