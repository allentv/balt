"""Contract case for LinkedInAdsConnector."""

from typing import Any

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "LinkedInAdsConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured LinkedInAdsConnector: env credentials and a fake transport.

    The fake answers each stream's request with one spec-exact element for the
    canonical window 2026-01-01T00:00Z -> 2026-01-01T01:00Z: the element's day
    (2026-01-01) falls inside the half-open window, so each stream emits
    exactly one row.
    """
    import json
    from collections.abc import Mapping
    from urllib.parse import parse_qs, urlsplit

    from balt.connectors.linkedin_ads import LinkedInAdsConnector

    monkeypatch.setenv("BALT_LINKEDIN_ADS_ACCESS_TOKEN", "gate-token")
    monkeypatch.setenv("BALT_LINKEDIN_ADS_ACCOUNT_URN", "urn:li:sponsoredAccount:51234")

    def element(urn: str) -> dict[str, Any]:
        record: dict[str, Any] = {
            "dateRange": {
                "start": {"year": 2026, "month": 1, "day": 1},
                "end": {"year": 2026, "month": 1, "day": 1},
            },
            "pivotValues": [urn],
            "impressions": 10,
            "clicks": 1,
            "costInLocalCurrency": 0.5,
        }
        return record

    def transport(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        query = parse_qs(urlsplit(url).query)
        pivot = query["pivot"][0]
        urn = (
            "urn:li:sponsoredCampaign:5001"
            if pivot == "CAMPAIGN"
            else "urn:li:sponsoredCreative:9001"
        )
        payload: dict[str, Any] = {"elements": [element(urn)]}
        return 200, json.dumps(payload).encode()

    return LinkedInAdsConnector(transport=transport)
