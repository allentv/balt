"""Contract case for JenkinsConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "JenkinsConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured JenkinsConnector: env configuration and a fake transport (one build)."""
    import json
    from collections.abc import Mapping
    from typing import Any

    from balt.connectors.jenkins import JenkinsConnector
    from balt.connectors.jenkins.connector import TransportResponse

    monkeypatch.setenv("BALT_JENKINS_URL", "https://jenkins.gate.example.com")
    monkeypatch.setenv("BALT_JENKINS_USER", "gate-user")
    monkeypatch.setenv("BALT_JENKINS_TOKEN", "gate-token")

    base = "https://jenkins.gate.example.com"
    build: dict[str, Any] = {
        "_class": "hudson.model.FreeStyleBuild",
        "number": 1,
        "id": "#1",
        "displayName": "#1",
        "result": "SUCCESS",
        "building": False,
        "timestamp": 1_767_227_400_000,  # 2026-01-01T00:30:00Z in epoch ms
        "duration": 1_234,
        "url": f"{base}/job/gate-job/1/",
        "description": "gate build",
        "actions": [],
    }
    routes = {
        f"{base}/api/json?tree=jobs[name]": json.dumps(
            {"jobs": [{"name": "gate-job"}], "_class": "hudson.model.Hudson"}
        ),
        (
            f"{base}/job/gate-job/api/json?tree="
            "allBuilds[number,id,displayName,result,building,timestamp,duration,"
            "url,description]{0,99}"
        ): json.dumps({"allBuilds": [build], "_class": "hudson.model.FreeStyleBuild"}),
    }

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        if url not in routes:
            raise AssertionError(f"unexpected transport call: {url}")
        return TransportResponse(status=200, body=routes[url])

    return JenkinsConnector(transport=transport)
