"""Contract case for DeputyConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "DeputyConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured DeputyConnector: env configuration and a fake transport (one row each)."""
    import json
    from collections.abc import Mapping
    from typing import Any

    from balt.connectors.deputy import DeputyConnector, TransportResponse

    monkeypatch.setenv("BALT_DEPUTY_BASE_URL", "https://gate.deputy.test")
    monkeypatch.setenv("BALT_DEPUTY_TOKEN", "gate-token")

    # Canonical window: 2026-01-01T00:00Z -> 2026-01-01T01:00Z.
    employee: dict[str, Any] = {
        "Id": 1,
        "Company": 7,
        "FirstName": "Gate",
        "LastName": "Candidate",
        "DisplayName": "Gate C.",
        "Active": True,
        "StartDate": "2024-03-01T00:00:00+11:00",
        "TerminationDate": None,
        "Role": 3,
        "User": 12,
        "Creator": 1,
        "Created": "2026-01-01T00:10:00+00:00",
        "Modified": "2026-01-01T00:20:00+00:00",
    }
    timesheet: dict[str, Any] = {
        "Id": 2,
        "Employee": 1,
        "Date": "2026-01-01T00:00:00+11:00",
        "StartTime": 1767225600,  # 2026-01-01T00:00:00Z
        "EndTime": 1767229200,  # 2026-01-01T01:00:00Z
        "Mealbreak": None,
        "TotalTime": 1.0,
        "Cost": 45.0,
        "Roster": None,
        "OperationalUnit": 1,
        "IsInProgress": False,
        "IsLeave": False,
        "LeaveId": None,
        "TimeApproved": True,
        "PayRuleApproved": True,
        "Discarded": None,
        "ValidationFlag": 0,
        "Creator": 1,
        "Created": "2026-01-01T00:30:00+00:00",
        "Modified": "2026-01-01T00:40:00+00:00",
    }
    leave: dict[str, Any] = {
        "Id": 3,
        "Employee": 1,
        "EmployeeHistory": 2586,
        "Company": 7,
        "LeaveRule": 2,
        "DateStart": "2026-02-10T00:00:00+11:00",
        "DateEnd": "2026-02-12T00:00:00+11:00",
        "Days": 3.0,
        "ApproverTime": 1,
        "ApproverPay": None,
        "Comment": "gate window",
        "Status": 1,
        "ApprovalComment": None,
        "TotalHours": 24.0,
        "ExternalID": None,
        "Creator": 1,
        "Created": "2026-01-01T00:50:00+00:00",
        "Modified": "2026-01-01T00:55:00+00:00",
    }
    pages = {
        "Employee": json.dumps([employee]),
        "Timesheet": json.dumps([timesheet]),
        "Leave": json.dumps([leave]),
    }

    def transport(url: str, headers: Mapping[str, str], body: bytes) -> TransportResponse:
        resource = url.split("/resource/")[1].split("/")[0]
        return TransportResponse(status=200, body=pages[resource])

    return DeputyConnector(transport=transport)
