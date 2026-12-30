"""Contract case for NavanConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "NavanConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured NavanConnector: env credentials and a fake transport (one row per stream)."""
    import json
    from collections.abc import Mapping

    from balt.connectors.navan import NavanConnector, TransportResponse

    monkeypatch.setenv("BALT_NAVAN_CLIENT_ID", "gate-client-id")
    monkeypatch.setenv("BALT_NAVAN_CLIENT_SECRET", "gate-client-secret")
    monkeypatch.setenv("BALT_NAVAN_REGION", "US")

    # In-window for the canonical window 2026-01-01T00:00Z -> 2026-01-01T01:00Z:
    # the transaction's day-midnight sits at the window start, the audit event
    # at 00:30. Every declared column is present so the page drift check passes.
    transaction = {
        "_type": "NavanCardTransactionDetails",
        "id": "gate-txn-1",
        "transaction_type": "CARD",
        "activity_type": "MEALS_AND_ENTERTAINMENT",
        "transaction_date": "2026-01-01",
        "posted_date": "2026-01-01",
        "amount": 12.5,
        "currency": "USD",
        "approval_status": "APPROVED",
        "vendor_name": "Gate Vendor",
        "employee_id": "emp-001",
        "department": "Engineering",
        "modified_timestamp": "2026-01-01T00:30:00Z",
    }
    audit_log = {
        "audit_log_uuid": "gate-log-1",
        "event_timestamp": "2026-01-01T00:30:00Z",
        "actor_id": "actor-1",
        "actor_name": "Gate User",
        "company_id": "company-1",
        "resource_id": "resource-1",
        "resource_category": "ACCOUNTING_SETTINGS",
        "event_name": "UPDATE",
        "resource_operation": "UPDATE",
        "event_details": {
            "subject": "accounting_settings",
            "field": "erp",
            "description": "Changed ERP integration",
            "old_value": "NETSUITE",
            "new_value": "SAGE_INTACCT",
        },
    }

    def transport(
        method: str, url: str, headers: Mapping[str, str], body: bytes | None
    ) -> TransportResponse:
        if url.endswith("/ta-auth/oauth/token"):
            token = json.dumps({"access_token": "gate-access-token", "token_type": "bearer"})
            return TransportResponse(status=200, body=token.encode())
        content = [transaction] if "/transactions" in url else [audit_log]
        envelope = {"content": content, "next_cursor": None, "has_next": False}
        return TransportResponse(status=200, body=json.dumps(envelope).encode())

    return NavanConnector(transport=transport)
