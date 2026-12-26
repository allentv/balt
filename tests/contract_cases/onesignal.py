"""Contract case for OnesignalConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "OnesignalConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured OnesignalConnector: env credentials and a fake transport."""
    import csv
    import gzip
    import io
    import json
    from collections.abc import Mapping

    from balt.connectors.onesignal import OnesignalConnector

    monkeypatch.setenv("BALT_ONESIGNAL_APP_ID", "gate-app-id")
    monkeypatch.setenv("BALT_ONESIGNAL_REST_API_KEY", "gate-rest-key")

    file_url = "https://downloads.example.invalid/exports/gate-device-export.csv.gz"
    header = [
        "id", "identifier", "session_count", "language", "device_type", "device_os",
        "device_model", "tags", "last_active", "created_at", "invalid_identifier",
        "playtime",
    ]
    # 1767227400 = 2026-01-01T00:30:00Z, inside the canonical window
    row = [
        "gate-device", "gate-token", "1", "en", "1", "15.1", "Pixel 8",
        '{"plan":"pro"}', "1767227460", "1767227400", "f", "120",
    ]
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    writer.writerow(header)
    writer.writerow(row)
    csv_gzip = gzip.compress(buffer.getvalue().encode("utf-8"))

    message = {
        "id": "gate-message",
        "name": "Gate campaign",
        "headings": {"en": "Gate title"},
        "contents": {"en": "Gate body"},
        "send_after": "2026-01-01T00:30:00Z",
        "queued_at": "2026-01-01T00:29:00Z",
        "successful": 1,
        "failed": 0,
        "errored": 0,
        "clicked": 0,
    }

    def transport(url: str, headers: Mapping[str, str], body: bytes) -> tuple[int, bytes]:
        del headers, body
        if "/players/csv_export" in url:
            return 200, json.dumps({"csv_file_url": file_url}).encode()
        if url == file_url:
            return 200, csv_gzip
        return 200, json.dumps({"notifications": [message]}).encode()

    return OnesignalConnector(transport=transport)
