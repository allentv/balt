"""Contract case for ServiceNowConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "ServiceNowConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured ServiceNowConnector: env config and a fake transport (one row per stream).

    Rows sit inside the canonical window 2026-01-01T00:00Z -> 2026-01-01T01:00Z;
    each table's first request replays its page and every later request gets an
    empty ``result`` page, which stops offset pagination.
    """
    import json
    from collections.abc import Mapping

    from balt.connectors.servicenow import ServiceNowConnector

    monkeypatch.setenv("BALT_SERVICENOW_INSTANCE", "gate.service-now.test")
    monkeypatch.setenv("BALT_SERVICENOW_USERNAME", "gate-user")
    monkeypatch.setenv("BALT_SERVICENOW_PASSWORD", "gate-password")

    def record(**fields: object) -> dict[str, object]:
        base: dict[str, object] = {
            "sys_id": "gate-id",
            "sys_created_on": "2026-01-01 00:30:00",
            "sys_updated_on": "2026-01-01 00:30:00",
        }
        base.update(fields)
        return base

    incident = record(
        number="INC0000046",
        state="1",
        priority="3",
        impact="2",
        urgency="2",
        severity="3",
        category="inquiry",
        subcategory="",
        short_description="Gate incident",
        description="",
        active="true",
        close_code="",
        caller_id={"link": "https://gate.service-now.test/x", "value": "caller-1"},
        assignment_group={"link": "https://gate.service-now.test/g", "value": "grp-1"},
        assigned_to="",
        opened_by={"link": "https://gate.service-now.test/y", "value": "opener-1"},
        opened_at="2026-01-01 00:30:00",
        resolved_at="",
        closed_at="",
    )
    change = record(
        number="CHG0000123",
        state="3",
        type="normal",
        risk="low",
        category="software",
        approval="requested",
        short_description="Gate change",
        description="",
        justification="",
        close_code="",
        assignment_group={"link": "https://gate.service-now.test/g", "value": "grp-1"},
        assigned_to="",
        requested_by={"link": "https://gate.service-now.test/u", "value": "requester-1"},
        closed_at="",
    )
    user = record(
        user_name="gate.user",
        name="Gate User",
        email="gate@example.test",
        active="true",
        title="Gate Operator",
        department="IT",
        manager={"link": "https://gate.service-now.test/m", "value": "mgr-1"},
    )
    pages = {
        "incident": [incident],
        "change_request": [change],
        "sys_user": [user],
    }

    def transport(
        method: str, url: str, headers: Mapping[str, str], body: bytes | None
    ) -> bytes:
        table = url.split("/api/now/table/")[1].split("?")[0]
        queued = pages.get(table)
        if queued:
            return json.dumps({"result": [queued.pop(0)]}).encode()
        return b'{"result": []}'

    return ServiceNowConnector(transport=transport)
