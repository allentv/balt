"""Contract case for XeroConnector."""

import json
import tempfile
from collections.abc import Mapping
from pathlib import Path
from urllib.parse import urlsplit

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "XeroConnector"

#: One module-level temp dir keeps the refresh-token file alive for the whole
#: pytest session (rotation persists into it during the gate) and cleans up at
#: interpreter exit.
_TOKEN_DIR: tempfile.TemporaryDirectory[str] | None = None


def _token_dir() -> str:
    global _TOKEN_DIR
    holder = _TOKEN_DIR
    if holder is None:
        holder = tempfile.TemporaryDirectory(prefix="balt-xero-contract-")
        _TOKEN_DIR = holder
    return holder.name


def _envelope(resource: str, records: list[dict[str, object]]) -> bytes:
    return json.dumps(
        {
            "pagination": {
                "page": 1,
                "pageSize": 100,
                "pageCount": 1,
                "itemCount": len(records),
            },
            resource: records,
        }
    ).encode()


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured XeroConnector: env config, a token file, a fake transport."""
    from balt.connectors.xero import XeroConnector

    token_file = Path(_token_dir()) / "refresh_token"
    token_file.write_text("gate-refresh-token\n", encoding="utf-8")

    monkeypatch.setenv("BALT_XERO_CLIENT_ID", "gate-client-id")
    monkeypatch.setenv("BALT_XERO_CLIENT_SECRET", "gate-client-secret")
    monkeypatch.setenv("BALT_XERO_TENANT_ID", "gate-tenant-id")
    monkeypatch.setenv("BALT_XERO_REFRESH_TOKEN_FILE", str(token_file))

    # Canonical window 2026-01-01T00:00Z -> 2026-01-01T01:00Z; records at 00:30.
    updated = "/Date(1767227400000+0000)/"
    pages = {
        "Invoices": _envelope(
            "Invoices",
            [
                {
                    "InvoiceID": "inv-gate",
                    "InvoiceNumber": "INV-GATE",
                    "Type": "ACCREC",
                    "Status": "AUTHORISED",
                    "DateString": "2026-01-01",
                    "DueDateString": "2026-01-15",
                    "CurrencyCode": "USD",
                    "SubTotal": "100.00",
                    "Total": "110.00",
                    "TotalTax": "10.00",
                    "AmountPaid": "0.00",
                    "AmountDue": "110.00",
                    "Contact": {"ContactID": "contact-gate", "Name": "Gate Co"},
                    "UpdatedDateUTC": updated,
                    "LineItems": [],
                    "Warnings": None,
                }
            ],
        ),
        "Contacts": _envelope(
            "Contacts",
            [
                {
                    "ContactID": "contact-gate",
                    "ContactStatus": "ACTIVE",
                    "Name": "Gate Co",
                    "EmailAddress": "ap@gate.example",
                    "IsSupplier": False,
                    "IsCustomer": True,
                    "DefaultCurrency": "USD",
                    "UpdatedDateUTC": updated,
                    "Addresses": [],
                }
            ],
        ),
        "Payments": _envelope(
            "Payments",
            [
                {
                    "PaymentID": "pay-gate",
                    "Date": "2026-01-01",
                    "Amount": "110.00",
                    "Reference": "INV-GATE",
                    "Status": "AUTHORISED",
                    "PaymentType": "ACCREC",
                    "IsReconciled": False,
                    "UpdatedDateUTC": updated,
                }
            ],
        ),
    }

    def transport(method: str, url: str, headers: Mapping[str, str], body: bytes | None) -> bytes:
        if url.endswith("/connect/token"):
            return b'{"access_token": "gate-access", "refresh_token": "gate-refresh-2"}'
        resource = urlsplit(url).path.rsplit("/", 1)[-1]
        page = pages.get(resource)
        if page is None:
            raise AssertionError(f"unexpected transport call: {method} {url}")
        return page

    return XeroConnector(transport=transport)
