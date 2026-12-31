"""Contract case for BitlyConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "BitlyConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured BitlyConnector: env credentials and a fake transport.

    The canned transport serves populated fakes for both streams inside the
    canonical window 2026-01-01T00:00Z -> 2026-01-01T01:00Z: the 2026-01-01
    daily click bucket (whose UTC midnight falls inside the window) and one
    link created mid-window (with undeclared fields that must never project).
    """
    import json
    from collections.abc import Mapping

    from balt.connectors.bitly import BitlyConnector

    monkeypatch.setenv("BALT_BITLY_ACCESS_TOKEN", "gate-access-token")
    monkeypatch.setenv("BALT_BITLY_GROUP_GUID", "gate-group-guid")

    clicks_body = json.dumps(
        {
            "unit": "day",
            "units": 2,
            "unit_reference": "2026-01-01T01:00:00+0000",
            "data": [
                {"ts": "2026-01-01", "count": 42, "gb_clicks": 42},  # undeclared: dropped
            ],
        }
    )
    links_body = json.dumps(
        {
            "links": [
                {
                    "id": "bit.ly/gate1",
                    "link": "https://bit.ly/gate1",
                    "long_url": "https://example.com/landing",
                    "title": "Gate Landing",
                    "archived": False,
                    "created_at": "2026-01-01T00:30:00+00:00",
                    "created_by": "gate-user",
                    "tags": ["gate"],
                    "client_id": "c-gate",  # undeclared: dropped
                    "deeplinks": [],  # undeclared: dropped
                }
            ],
            "pagination": {"next": None, "search_after": None, "size": 100},
        }
    )

    def transport(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        if "/clicks" in url:
            return 200, clicks_body.encode()
        if "/bitlinks" in url:
            return 200, links_body.encode()
        raise AssertionError(f"unexpected transport call: {url}")

    return BitlyConnector(transport=transport)
