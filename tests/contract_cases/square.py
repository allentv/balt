"""Contract case for SquareConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "SquareConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured SquareConnector: env credentials and a fake transport (one row per stream)."""
    import json
    from collections.abc import Mapping
    from typing import Any
    from urllib.parse import urlparse

    from balt.connectors.square import SquareConnector, TransportResponse

    monkeypatch.setenv("BALT_SQUARE_ACCESS_TOKEN", "gate-access-token")
    monkeypatch.setenv("BALT_SQUARE_LOCATION_IDS", "LOC-gate")

    # Records inside the canonical window 2026-01-01T00:00Z -> 2026-01-01T01:00Z.
    created_at = "2026-01-01T00:30:00Z"
    pages: dict[str, dict[str, Any]] = {
        "/v2/payments": {
            "payments": [
                {
                    "id": "pay-gate-0001",
                    "created_at": created_at,
                    "updated_at": created_at,
                    "app_id": "sq00app-gate-0000000000000001",
                    "location_id": "LOC-gate",
                    "status": "COMPLETED",
                    "amount_money": {"amount": 1500, "currency": "USD"},
                }
            ]
        },
        "/v2/orders/search": {
            "orders": [
                {
                    "id": "ord-gate-0001",
                    "created_at": created_at,
                    "updated_at": created_at,
                    "location_id": "LOC-gate",
                    "state": "OPEN",
                }
            ]
        },
        "/v2/customers/search": {
            "customers": [
                {"id": "cus-gate-0001", "created_at": created_at, "updated_at": created_at}
            ]
        },
        "/v2/catalog/search": {
            "objects": [
                {
                    "id": "obj-gate-0001",
                    "type": "ITEM",
                    "created_at": created_at,
                    "updated_at": created_at,
                }
            ]
        },
    }

    def transport(url: str, headers: Mapping[str, str], body: bytes | None) -> TransportResponse:
        payload = pages.get(urlparse(url).path)
        if payload is None:
            return TransportResponse(
                status=404,
                body=json.dumps(
                    {
                        "errors": [
                            {
                                "category": "INVALID",
                                "code": "NOT_FOUND",
                                "detail": "unknown endpoint in contract-case transport",
                            }
                        ]
                    }
                ),
            )
        return TransportResponse(status=200, body=json.dumps(payload))

    return SquareConnector(transport=transport)
