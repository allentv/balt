"""Contract case for AppsflyerConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "AppsflyerConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured AppsflyerConnector: env credentials and a fake transport."""
    from collections.abc import Mapping

    from balt.connectors.appsflyer import AppsflyerConnector

    monkeypatch.setenv("BALT_APPSFYER_APP_ID", "gate.app")
    monkeypatch.setenv("BALT_APPSFYER_API_TOKEN", "gate-token")

    aggregate_csv = (
        b"Date,Media Source (pid),Campaign,Clicks,Installs,Sessions,Loyal Users,Total revenue\n"
        b"2026-01-01,gate_media,gate_campaign,10,2,5,1,3.5\n"
    )
    installs_csv = (
        b"Install Time,Attributed Touch Type,Attributed Touch Time,Media Source,Campaign,"
        b"Adset,Ad,Country Code,Region,Platform,Device Type,OS Version,App Version,"
        b"AppsFlyer ID,Advertising ID,IDFA,Customer User ID,Is Retargeting,"
        b"Is Primary Attribution\n"
        b"2026-01-01 00:30:00,Click,2026-01-01 00:29:00,gate_media,gate_campaign,gate_adset,"
        b"gate_ad,US,California,iOS,iPhone,17.2,1.0.0,1234567890,gate-advertising,,"
        b"gate-user,FALSE,TRUE\n"
    )

    def transport(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        if "/partners_by_date_report/" in url:
            return 200, aggregate_csv
        return 200, installs_csv

    return AppsflyerConnector(transport=transport)
