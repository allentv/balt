"""Contract case for AppStoreConnectConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "AppStoreConnectConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured AppStoreConnectConnector: env config, a pinned .p8, fake transport."""
    import gzip
    import tempfile
    import weakref
    from collections.abc import Mapping
    from pathlib import Path
    from urllib.parse import parse_qs, urlsplit

    from balt.connectors.app_store_connect import AppStoreConnectConnector

    monkeypatch.setenv("BALT_APP_STORE_CONNECT_ISSUER_ID", "gate-issuer")
    monkeypatch.setenv("BALT_APP_STORE_CONNECT_KEY_ID", "gate-key-id")
    monkeypatch.setenv("BALT_APP_STORE_CONNECT_VENDOR_NUMBER", "12345678")

    # Test-only ES256 key: minting runs for real; the temp file dies with the connector.
    key_file = tempfile.NamedTemporaryFile("w", suffix=".p8", delete=False, encoding="utf-8")
    key_file.write(
        "-----BEGIN PRIVATE KEY-----\n"
        "MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgpN+r3472oUHG06OX\n"
        "IGvPMKxt63BmNpqt4ubm6H/TSdGhRANCAASNCOKDAGgUkew7Jo+WLnc1fCE9LeC8\n"
        "AN67ImrORSHJ2C+TgeUNFy8dGBb6l19xuY4LqY/io8jLFr3edhlRBBIQ\n"
        "-----END PRIVATE KEY-----\n"
    )
    key_file.close()
    monkeypatch.setenv("BALT_APP_STORE_CONNECT_PRIVATE_KEY_PATH", key_file.name)

    def _tsv(header: list[str], row: list[str]) -> bytes:
        return ("\n".join(["\t".join(header), "\t".join(row)]) + "\n").encode()

    sales_tsv = gzip.compress(
        _tsv(
            [
                "Provider", "SKU", "Title", "Product Type Identifier", "Units",
                "Developer Proceeds", "Begin Date", "End Date", "Customer Currency",
                "Country Code", "Currency of Proceeds", "Customer Price", "CMB",
            ],
            [
                "APPLE", "com.example.app", "Example App", "1F", "10", ".70",
                "01/01/2026", "01/01/2026", "USD", "US", "USD", ".99", "",
            ],
        )
    )
    subscriptions_tsv = gzip.compress(
        _tsv(
            [
                "Provider", "SKU", "Title", "Product Type Identifier", "Units",
                "Developer Proceeds", "Begin Date", "End Date", "Customer Currency",
                "Country Code", "Currency of Proceeds", "Customer Price",
                "Subscription", "Period", "Proceeds Reason",
            ],
            [
                "APPLE", "com.example.app.monthly", "1 Month Basic", "1AY", "5", "6.99",
                "01/01/2026", "01/01/2026", "USD", "US", "USD", "9.99",
                "Renewal", "1 month", "",
            ],
        )
    )

    def transport(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        query = parse_qs(urlsplit(url).query)
        report_type = query["filter[reportType]"][0]
        if report_type == "SALES":
            return 200, sales_tsv
        if report_type == "SUBSCRIPTION":
            return 200, subscriptions_tsv
        raise AssertionError(f"unexpected report type: {report_type}")

    connector = AppStoreConnectConnector(transport=transport)
    weakref.finalize(connector, lambda: Path(key_file.name).unlink(missing_ok=True))
    return connector
