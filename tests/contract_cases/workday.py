"""Contract case for WorkdayConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "WorkdayConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured WorkdayConnector: env configuration and a fake transport.

    The canned ``Report_Entry`` body carries rows inside the contract gate's
    canonical window 2026-01-01T00:00Z → 2026-01-01T01:00Z.
    """
    import json
    from collections.abc import Mapping

    from balt.connectors.workday import TransportResponse, WorkdayConnector

    monkeypatch.setenv(
        "BALT_WORKDAY_REPORT_URL", "https://gate.example.com/tenant/isu/Worker_Hires"
    )
    monkeypatch.setenv("BALT_WORKDAY_USERNAME", "ISU_gate@example")
    monkeypatch.setenv("BALT_WORKDAY_PASSWORD", "gate-isu-password")

    entries = [
        {
            "Employee_ID": "E-GATE-1",
            "Legal_First_Name": "Gate",
            "Legal_Last_Name": "Example",
            "Hire_Date": "2026-01-01T00:15:00+00:00",
            "Worker_Status": "Active",
            "Business_Title": "Gate Worker",
            # undeclared field: must be dropped from the emitted stream
            "National_ID": "XXX-XX-0000",
        },
        {
            "Employee_ID": "E-GATE-2",
            "Legal_First_Name": "Ada",
            "Legal_Last_Name": "Example",
            "Hire_Date": "2026-01-01T00:45:00+00:00",
            "Worker_Status": "Active",
            "Business_Title": "Example Engineer",
        },
    ]
    payload = json.dumps({"Report_Entry": entries})

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        return TransportResponse(status=200, body=payload)

    return WorkdayConnector(transport=transport)
