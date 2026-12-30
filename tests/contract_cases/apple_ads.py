"""Contract case for AppleAdsConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "AppleAdsConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured AppleAdsConnector: env credentials and a fake transport.

    The transport serves the canonical window 2026-01-01T00:00Z ->
    2026-01-01T01:00Z: a single-day request (no ``granularity``), one
    spec-exact ``totalMetrics`` row per stream, with the ``ad_groups``
    extraction enumerating its campaign first.
    """
    import json
    from collections.abc import Mapping
    from typing import Any

    from balt.connectors.apple_ads import AppleAdsConnector

    monkeypatch.setenv("BALT_APPLE_ADS_ACCESS_TOKEN", "gate-token")
    monkeypatch.setenv("BALT_APPLE_ADS_AD_ACCOUNT_ID", "gate-account")

    campaign_row = {
        "metadata": {"campaignId": "gate-campaign", "campaignName": "Gate Campaign"},
        "totalMetrics": {
            "impressions": 10,
            "taps": 2,
            "localSpend": {"amount": "1.50", "currency": "USD"},
        },
    }
    ad_group_row = {
        "metadata": {
            "campaignId": "gate-campaign",
            "campaignName": "Gate Campaign",
            "adGroupId": "gate-ad-group",
            "adGroupName": "Gate Ad Group",
        },
        "totalMetrics": {
            "impressions": 5,
            "taps": 1,
            "localSpend": {"amount": "0.75", "currency": "USD"},
        },
    }

    def transport(url: str, headers: Mapping[str, str], body: bytes) -> tuple[int, str]:
        del headers, body
        entity = url.split("/apps/")[1].split("/")[0]
        rows = [campaign_row] if entity == "campaigns" else [ad_group_row]
        payload: dict[str, Any] = {
            "result": {"rows": rows, "summary": {"grandTotal": {}}},
            "pagination": {"offset": 0, "pageSize": 5000, "totalResults": 1},
        }
        return 200, json.dumps(payload)

    return AppleAdsConnector(transport=transport)
