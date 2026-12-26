"""Contract case for TwilioConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "TwilioConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured TwilioConnector: env credentials and a fake transport."""
    import json
    from collections.abc import Mapping

    from balt.connectors.twilio import TwilioConnector

    monkeypatch.setenv("BALT_TWILIO_ACCOUNT_SID", "ACgate00000000000000000000000000000")
    monkeypatch.setenv("BALT_TWILIO_AUTH_TOKEN", "gate-auth-token")

    usage_records = {
        "usage_records": [
            {
                "category": "sms-outbound",
                "description": "SMS Messages Outbound Bindings",
                "start_date": "2026-01-01",
                "end_date": "2026-01-01",
                "count": "10",
                "price": "-1.25",
                "price_unit": "USD",
            }
        ],
        "next_page_uri": None,
    }
    messages = {
        "messages": [
            {
                "sid": "SMgate0000000000000000000000000000",
                "date_created": "Thu, 01 Jan 2026 00:05:00 +0000",
                "date_sent": "Thu, 01 Jan 2026 00:30:00 +0000",
                "from": "+15550001001",
                "to": "+15550001002",
                "direction": "outbound-api",
                "status": "delivered",
                "body": "gate message",
                "price": "-0.0075",
                "num_segments": "1",
                "error_code": None,
                "error_message": None,
            }
        ],
        "next_page_uri": None,
    }

    def transport(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        # The canonical window is 2026-01-01T00:00Z -> 2026-01-01T01:00Z; route
        # each request to its resource envelope so both streams return rows.
        payload = usage_records if "Usage/Records/Daily.json" in url else messages
        return 200, json.dumps(payload).encode()

    return TwilioConnector(transport=transport)
