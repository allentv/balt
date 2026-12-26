"""Contract case for GooglePlayConsoleConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "GooglePlayConsoleConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured GooglePlayConsoleConnector: env credentials and a fake transport."""
    import json
    from collections.abc import Mapping

    from balt.connectors.google_play_console import GooglePlayConsoleConnector

    monkeypatch.setenv("BALT_GOOGLE_PLAY_PACKAGE_NAME", "com.gate.app")
    monkeypatch.setenv("BALT_GOOGLE_PLAY_ACCESS_TOKEN", "gate-token")

    dimensions = [
        {"dimension": "apiLevel", "stringValue": "35"},
        {"dimension": "versionCode", "int64Value": "100"},
        {"dimension": "deviceModel", "stringValue": "google/coral"},
        {"dimension": "deviceBrand", "stringValue": "google"},
        {"dimension": "deviceType", "stringValue": "PHONE"},
        {"dimension": "countryCode", "stringValue": "US"},
    ]
    metrics = {
        "crashRateMetricSet": [
            {"metric": "crashRate", "decimalValue": {"value": "0.0042"}},
            {"metric": "crashRate7dUserWeighted", "decimalValue": {"value": "0.0039"}},
            {"metric": "userPerceivedCrashRate", "decimalValue": {"value": "0.0031"}},
            {"metric": "distinctUsers", "decimalValue": {"value": "57000"}},
        ],
        "anrRateMetricSet": [
            {"metric": "anrRate", "decimalValue": {"value": "0.0021"}},
            {"metric": "userPerceivedAnrRate", "decimalValue": {"value": "0.0018"}},
            {"metric": "distinctUsers", "decimalValue": {"value": "57000"}},
        ],
    }

    def transport(url: str, headers: Mapping[str, str], body: bytes) -> tuple[int, str]:
        del headers, body
        metric_set = url.rsplit("/", 1)[-1].split(":", 1)[0]
        row = {
            "startTime": {
                "year": 2026,
                "month": 1,
                "day": 1,
                "hours": 0,
                "minutes": 0,
                "seconds": 0,
                "timeZone": "UTC",
            },
            "dimensions": dimensions,
            "metrics": metrics[metric_set],
        }
        return 200, json.dumps({"rows": [row]})

    return GooglePlayConsoleConnector(transport=transport)
