"""Contract case for EmploymentHeroConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "EmploymentHeroConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured EmploymentHeroConnector: env credentials and a fake transport.

    The fake answers the refresh-token grant and serves one fully-populated
    record per stream inside the canonical window
    2026-01-01T00:00Z -> 2026-01-01T01:00Z.
    """
    import json
    from collections.abc import Mapping

    from balt.connectors.employment_hero import EmploymentHeroConnector

    monkeypatch.setenv("BALT_EMPLOYMENT_HERO_CLIENT_ID", "gate-client-id")
    monkeypatch.setenv("BALT_EMPLOYMENT_HERO_CLIENT_SECRET", "gate-client-secret")
    monkeypatch.setenv("BALT_EMPLOYMENT_HERO_REFRESH_TOKEN", "gate-refresh-token")
    monkeypatch.setenv("BALT_EMPLOYMENT_HERO_ORGANISATION_ID", "gate-org-id")

    employee = {
        "id": "0139ebb7-6f3e-4bc0-954e-9e50614fccd1",
        "account_email": "gate@example.com",
        "first_name": "Gate",
        "last_name": "Example",
        "middle_name": None,
        "known_as": None,
        "job_title": "Engineer",
        "country": "AU",
        "employing_entity": "Example Pty Ltd",
        "code": "EMP-GATE",
        "status": "active",
        "employment_type": "Full-time",
        "start_date": "2024-02-01T00:00:00+00:00",
        "termination_date": None,
        "updated_at": "2026-01-01T00:30:00+00:00",
        # undeclared fields: must be dropped by the projection
        "avatar_url": "https://cdn.example.com/avatar.png",
        "teams": [{"id": "team-1", "name": "Group 1"}],
    }
    leave_request = {
        "id": "724ec1f7-ebe9-4af6-84bf-7f071167007a",
        "employee_id": "0139ebb7-6f3e-4bc0-954e-9e50614fccd1",
        "employee_name": "Gate Example",
        "leave_category_id": "c7d8e9f0-1a2b-4c3d-8e4f-5a6b7c8d9e0f",
        "leave_category_name": "Annual Leave",
        "status": "Approved",
        "comment": None,
        "reason": "Vacation",
        "unit_type": "hours",
        "total_hours": 8,
        "total_units": 8,
        "processed": False,
        "start_date": "2026-01-01T00:00:00+00:00",
        "end_date": "2026-01-01T00:00:00+00:00",
        "created_at": "2026-01-01T00:30:00+00:00",
        "updated_at": "2026-01-01T00:30:00+00:00",
        "edited_at": None,
        "processed_at": None,
        # undeclared fields: must be dropped by the projection
        "approvers": [{"id": "mgr-1", "name": "Morgan Example"}],
    }

    def transport(method: str, url: str, headers: Mapping[str, str], body: bytes | None) -> bytes:
        del method, headers, body
        if url.startswith("https://oauth.employmenthero.com/oauth2/token"):
            return json.dumps(
                {"access_token": "gate-access-token", "token_type": "Bearer", "expires_in": 900}
            ).encode()
        record = employee if "/employees" in url else leave_request
        envelope = {
            "data": {
                "items": [record],
                "page_index": 1,
                "item_per_page": 100,
                "total_items": 1,
                "total_pages": 1,
            }
        }
        return json.dumps(envelope).encode()

    return EmploymentHeroConnector(transport=transport)
