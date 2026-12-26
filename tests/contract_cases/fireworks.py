"""Contract case for FireworksConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "FireworksConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured FireworksConnector: env credentials and a fake transport."""
    import json
    import urllib.parse
    from collections.abc import Mapping

    from balt.connectors.fireworks import FireworksConnector

    monkeypatch.setenv("BALT_FIREWORKS_API_KEY", "gate-api-key")
    monkeypatch.setenv("BALT_FIREWORKS_ACCOUNT_ID", "gate-account")

    payloads = {
        "SERVERLESS": {
            "serverlessCosts": [
                {
                    "startTime": "2026-01-01T00:00:00Z",
                    "group": {"model_name": "gate-model", "api_key_id": "gate-key-id"},
                    "promptTokens": "100",
                    "completionTokens": "20",
                    "cachedPromptTokens": "10",
                    "uncachedPromptTokens": "90",
                    "costNanoUsd": 1.5,
                }
            ]
        },
        "DEDICATED_DEPLOYMENT": {
            "dedicatedCosts": [
                {
                    "startTime": "2026-01-01T00:00:00Z",
                    "group": {
                        "deployment_name": "gate-deployment",
                        "accelerator_type": "NVIDIA_H100_80GB",
                    },
                    "baseModel": "gate-base-model",
                    "acceleratorSeconds": "3600",
                }
            ]
        },
        "TRAINING": {
            "trainingCosts": [
                {
                    "startTime": "2026-01-01T00:00:00Z",
                    "group": {
                        "job_id": "gate-job",
                        "training_session_id": "gate-session",
                        "job_type": "sft",
                        "base_model": "gate-base-model",
                    },
                    "usageType": "SUPERVISED_FINE_TUNING_USAGE",
                    "tokens": "5000",
                    "acceleratorSeconds": "0",
                }
            ]
        },
    }

    def transport(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        query = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
        usage_type = query.get("usageType", [""])[0]
        return 200, json.dumps(payloads.get(usage_type, {})).encode()

    return FireworksConnector(transport=transport)
