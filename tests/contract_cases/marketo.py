"""Contract case for MarketoConnector."""

import json
from collections.abc import Mapping

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "MarketoConnector"

# Populated export files for the canonical window 2026-01-01T00:00Z ->
# 2026-01-01T01:00Z (record timestamps inside the window for both streams).
_ACTIVITY_CSV = (
    b"marketoGUID,leadId,activityDate,activityTypeId,campaignId,"
    b"primaryAttributeValueId,primaryAttributeValue,attributes\n"
    b'gate-guid-1,101,2026-01-01T00:30:00Z,1,,302,Gate Activity,'
    b'"{""email"":""gate@example.com""}"\n'
)

_LEAD_CSV = (
    b"id,email,firstName,lastName,createdAt,updatedAt\n"
    b"301,gate@example.com,Gate,Lead,2025-12-31T23:00:00Z,2026-01-01T00:30:00Z\n"
)


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured MarketoConnector: env configuration and a fake Bulk Extract transport."""
    from balt.connectors.marketo import MarketoConnector

    monkeypatch.setenv("BALT_MARKETO_BASE_URL", "https://munchkin-1000.mktorest.com")
    monkeypatch.setenv("BALT_MARKETO_ACCESS_TOKEN", "gate-access-token")

    def transport(
        method: str, url: str, headers: Mapping[str, str], body: bytes | None
    ) -> tuple[int, bytes]:
        if url.endswith("create.json"):
            export_id = 9001 if "/activities/" in url else 9002
            return 200, json.dumps({"id": export_id, "status": "Created"}).encode("utf-8")
        if url.endswith("enqueue.json"):
            return 200, b'{"status": "Queued"}'
        if url.endswith("status.json"):
            return 200, b'{"status": "Completed"}'
        if url.endswith("file.json"):
            return 200, _ACTIVITY_CSV if "/activities/" in url else _LEAD_CSV
        raise AssertionError(f"unexpected transport call: {url}")

    def no_sleep(seconds: float) -> None:
        return None

    return MarketoConnector(transport=transport, sleep=no_sleep)
