"""Contract case for RevenueCatConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "RevenueCatConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured RevenueCatConnector: env credentials and a fake transport."""
    import json
    from collections.abc import Mapping

    from balt.connectors.revenuecat import RevenueCatConnector, TransportResponse

    monkeypatch.setenv("BALT_REVENUECAT_API_KEY", "sk_gate-revenuecat-key")
    monkeypatch.setenv("BALT_REVENUECAT_PROJECT_ID", "gate-project")

    customer = {
        "id": "gate-customer",
        "first_seen_at": 1767228600000,  # 2026-01-01T00:30:00Z (in canonical window)
        "last_seen_at": 1767228900000,
        "last_seen_app_version": "1.4.2",
        "last_seen_country": "US",
        "last_seen_platform": "ios",
        "last_seen_platform_version": "17.3",
        # undeclared nested/marker fields, dropped at parse time
        "active_entitlements": {},
        "attributes": {},
        "experiment": {},
        "object": "customer",
        "project_id": "gate-project",
    }
    purchase = {
        "id": "gate-purchase",
        "customer_id": "gate-customer",
        "original_customer_id": "gate-customer",
        "product_id": "prod_monthly",
        "purchased_at": 1767228660000,  # 2026-01-01T00:31:00Z (in canonical window)
        "quantity": 1,
        "status": "owned",
        "environment": "Production",
        "store": "APP_STORE",
        "store_purchase_identifier": "GPA-1234-5678-9012",
        "ownership": "PURCHASED",
        "country": "US",
        "revenue_in_usd": {
            "currency": "USD",
            "gross": 4.99,
            "commission": 0.6,
            "tax": 0.35,
            "proceeds": 4.04,
        },
        # undeclared nested fields, dropped at parse time
        "entitlements": {},
        "redemption": None,
    }

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        if "/purchases" in url:
            payload = {"object": "list", "items": [purchase], "next_page": None}
        else:
            payload = {"object": "list", "items": [customer], "next_page": None}
        return TransportResponse(status=200, body=json.dumps(payload))

    return RevenueCatConnector(transport=transport)
