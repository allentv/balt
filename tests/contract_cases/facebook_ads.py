"""Contract case for FacebookAdsConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "FacebookAdsConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured FacebookAdsConnector: env credentials and a fake transport."""
    import json
    from collections.abc import Mapping
    from urllib.parse import parse_qs, urlsplit

    from balt.connectors.facebook_ads import FacebookAdsConnector

    monkeypatch.setenv("BALT_FACEBOOK_ACCESS_TOKEN", "gate-token")
    monkeypatch.setenv("BALT_FACEBOOK_AD_ACCOUNT_ID", "gate-account")

    rows = {
        "campaign": [
            {
                "campaign_id": "gate-campaign",
                "campaign_name": "Gate Campaign",
                "date_start": "2026-01-01",
                "impressions": "10",
                "clicks": "1",
                "spend": "1.5",
            }
        ],
        "ad": [
            {
                "ad_id": "gate-ad",
                "ad_name": "Gate Ad",
                "campaign_id": "gate-campaign",
                "date_start": "2026-01-01",
                "impressions": "5",
                "clicks": "1",
                "spend": "0.5",
            }
        ],
    }

    def transport(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        level = parse_qs(urlsplit(url).query)["level"][0]
        return 200, json.dumps({"data": rows[level]}).encode()

    return FacebookAdsConnector(transport=transport)
