"""Contract case for GoogleAnalyticsConnector."""

import json
from collections.abc import Mapping
from typing import Any

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "GoogleAnalyticsConnector"


def _events_row(name: str, count: int) -> dict[str, Any]:
    return {
        "dimensionValues": [{"value": "20260101"}, {"value": name}],
        "metricValues": [{"value": str(count)}],
    }


def _daily_row(*values: str) -> dict[str, Any]:
    return {
        "dimensionValues": [{"value": "20260101"}],
        "metricValues": [{"value": value} for value in values],
    }


def _report_for(body: bytes) -> str:
    """A populated runReport body for the canonical window's day (2026-01-01)."""
    request: dict[str, Any] = json.loads(body)
    dimensions = [dimension["name"] for dimension in request["dimensions"]]
    metrics = [metric["name"] for metric in request["metrics"]]
    if "eventName" in dimensions:
        rows: list[dict[str, Any]] = [
            _events_row("page_view", 120),
            _events_row("scroll", 7),
        ]
    elif "screenPageViews" in metrics:
        rows = [_daily_row("30", "450")]
    else:
        rows = [_daily_row("12", "4")]
    return json.dumps({"rowCount": len(rows), "rows": rows})


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured GoogleAnalyticsConnector: env credentials and a fake transport."""
    from balt.connectors.google_analytics import GoogleAnalyticsConnector, TransportResponse

    monkeypatch.setenv("BALT_GOOGLE_ANALYTICS_ACCESS_TOKEN", "gate-access-token")
    monkeypatch.setenv("BALT_GOOGLE_ANALYTICS_PROPERTY_ID", "123456")

    def transport(url: str, headers: Mapping[str, str], body: bytes) -> TransportResponse:
        del url, headers
        return TransportResponse(status=200, body=_report_for(body))

    return GoogleAnalyticsConnector(transport=transport)
