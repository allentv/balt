"""Contract case for AmplitudeConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "AmplitudeConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured AmplitudeConnector: env credentials and a fake ZIP transport.

    The fake serves one in-memory ZIP of a gzipped JSONL fixture for the
    canonical window 2026-01-01T00:00Z -> 2026-01-01T01:00Z (a single
    inclusive hour slice, one event uploaded at 00:30).
    """
    import gzip
    import io
    import json
    import zipfile
    from collections.abc import Mapping

    from balt.connectors.amplitude import AmplitudeConnector, TransportResponse

    monkeypatch.setenv("BALT_AMPLITUDE_API_KEY", "gate-api-key")
    monkeypatch.setenv("BALT_AMPLITUDE_SECRET_KEY", "gate-secret-key")

    event = {
        "event_type": "Gate Event",
        "event_time": "2026-01-01T00:30:00+00:00",
        "server_upload_time": "2026-01-01T00:30:00+00:00",
        "user_id": "gate-user",
        "device_id": "gate-device",
        "session_id": 1767227400000,
        "platform": "iOS",
        "event_properties": {"currency": "USD"},
        "user_properties": {"plan": "pro"},
        "$insert_id": "gate-insert-1",
        "uuid": "gate-uuid-1",
    }
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        payload = json.dumps(event).encode("utf-8") + b"\n"
        archive.writestr("amplitude-events-1.json.gz", gzip.compress(payload))
    body = buffer.getvalue()

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        return TransportResponse(status=200, body=body)

    return AmplitudeConnector(transport=transport)
