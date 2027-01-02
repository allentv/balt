"""Xero Accounting API source connector: fixed-schema, window-bounded streams.

Extracts the fixed ``invoices``, ``contacts``, and ``payments`` streams from
``GET https://api.xero.com/api.xro/2.0/{Invoices,Contacts,Payments}`` with a
server-side ``where=UpdatedDateUTC>=DateTime(…) and
UpdatedDateUTC<DateTime(…)`` pre-filter widened by one calendar day per side
(the ``DateTime(...)`` literal's timezone interpretation is undocumented, and
over-inclusion is harmless because every record is re-checked exactly against
the half-open ``[start, end)`` window client-side), explicit
``page``/``pageSize=100`` pagination under the API's default deterministic
order (``UpdatedDateUTC ASC, id ASC`` — no ``order`` parameter), and
deterministic ``_BATCH_ROWS``-sized batches sorted by
``(updated_date_utc, id)``. All rows are collected before the first batch is
yielded, so a failed page or a schema-drift error always emits zero batches.

Authentication follows the OAuth 2.0 authorization code grant lineage: each
``extract()`` exchanges the stored refresh token at
``POST https://identity.xero.com/connect/token`` (HTTP Basic client
credentials, ``grant_type=refresh_token``), persists the rotated refresh token
back to the configured file atomically (temp file + ``os.replace``, mode
0600), and sends ``Authorization: Bearer`` + ``Xero-Tenant-Id`` +
``Accept: application/json`` on every GET data request (the connector never
issues a state-changing method against the Accounting API). Configuration
comes from constructor arguments or the ``BALT_XERO_CLIENT_ID``,
``BALT_XERO_CLIENT_SECRET``, ``BALT_XERO_TENANT_ID``, and
``BALT_XERO_REFRESH_TOKEN_FILE`` environment variables; constructor values
win, and errors name the variable or endpoint that would resolve the problem.

HTTP uses only the standard library behind the injectable ``transport=`` seam,
so core stays pyarrow + pydantic-settings (no third-party Xero SDK, no extra
declared in ``pyproject.toml``) and tests never touch the network.
"""

import base64
import json
import logging
import os
import re
import tempfile
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.xero.schemas import CONTACTS_SPEC, INVOICES_SPEC, PAYMENTS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["Transport", "XeroConnector", "XeroSettings", "XeroStream"]

_CLIENT_ID_ENV = "BALT_XERO_CLIENT_ID"
_CLIENT_SECRET_ENV = "BALT_XERO_CLIENT_SECRET"
_TENANT_ID_ENV = "BALT_XERO_TENANT_ID"
_REFRESH_TOKEN_FILE_ENV = "BALT_XERO_REFRESH_TOKEN_FILE"

_API_BASE = "https://api.xero.com/api.xro/2.0"
_TOKEN_URL = "https://identity.xero.com/connect/token"
_BATCH_ROWS = 10_000
_PAGE_SIZE = 100

#: One synchronous HTTP call: ``(method, url, headers, body) -> raw bytes``.
#: The stdlib transport raises ``HTTPError``/``URLError``; ``_send`` translates
#: them into the connector's actionable error types.
Transport = Callable[[str, str, Mapping[str, str], bytes | None], bytes]

#: Microsoft JSON date format: ``/Date(<epoch-ms><±zzzz>)/`` (offset optional).
_MSJSON_RE = re.compile(r"^/Date\((-?\d+)(?:[+-]\d{4})?\)/$")
_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

_EVENT_DATE = "event_date"
_UPDATED_COLUMN = "updated_date_utc"


class XeroSettings(BaseSettings):
    """Xero OAuth/tenant configuration loaded from the ``BALT_XERO_*`` environment.

    ``XeroSettings()`` reads the environment with no other arguments; the
    connector composes explicit constructor arguments on top (init values win
    over the environment). Every field description names its exact environment
    variable so the settings surface in IDEs.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_XERO_")

    client_id: str = Field(
        min_length=1,
        description=(
            "OAuth 2.0 client id sent as HTTP Basic credentials to the token "
            f"endpoint; environment variable {_CLIENT_ID_ENV}."
        ),
    )
    client_secret: str = Field(
        min_length=1,
        description=(
            "OAuth 2.0 client secret sent as HTTP Basic credentials to the token "
            f"endpoint; environment variable {_CLIENT_SECRET_ENV}."
        ),
    )
    tenant_id: str = Field(
        min_length=1,
        description=(
            "Xero tenant (connection) id sent as the Xero-Tenant-Id header on every "
            f"data request; environment variable {_TENANT_ID_ENV}."
        ),
    )
    refresh_token_file: str = Field(
        min_length=1,
        description=(
            "Path to the file holding the current OAuth refresh token; the rotated "
            f"token is written back after each refresh; environment variable "
            f"{_REFRESH_TOKEN_FILE_ENV}."
        ),
    )


# Pydantic validation errors name fields; operators need the full variable.
_SETTING_HINTS = {
    "client_id": ("client id", "client_id", _CLIENT_ID_ENV),
    "client_secret": ("client secret", "client_secret", _CLIENT_SECRET_ENV),
    "tenant_id": ("tenant id", "tenant_id", _TENANT_ID_ENV),
    "refresh_token_file": (
        "refresh-token file path",
        "refresh_token_file",
        _REFRESH_TOKEN_FILE_ENV,
    ),
}


def _settings_error(exc: ValidationError) -> ValueError:
    problems = []
    for error in exc.errors():
        loc = error["loc"] or ("settings",)
        label, ctor, env_var = _SETTING_HINTS.get(
            str(loc[-1]), ("settings", "settings", str(loc[-1]))
        )
        problems.append(
            f"no Xero {label}: pass {ctor}=... to the constructor or set {env_var}"
        )
    return ValueError("; ".join(problems))


@dataclass(frozen=True, slots=True)
class XeroStream:
    """Binds a declared stream schema to one Accounting API list endpoint.

    ``resource`` is both the URL path segment (``/Invoices``) and the envelope
    key carrying the records; ``fields`` maps every declared column (all except
    the derived ``event_date``) to its dotted source path inside a record, and
    drives the per-page declared-column presence check.
    """

    spec: StreamSpec
    resource: str
    fields: dict[str, tuple[str, ...]]


_STREAMS = (
    XeroStream(
        spec=INVOICES_SPEC,
        resource="Invoices",
        fields={
            "invoice_id": ("InvoiceID",),
            "invoice_number": ("InvoiceNumber",),
            "type": ("Type",),
            "status": ("Status",),
            "invoice_date": ("DateString",),
            "due_date": ("DueDateString",),
            "currency_code": ("CurrencyCode",),
            "subtotal": ("SubTotal",),
            "total": ("Total",),
            "total_tax": ("TotalTax",),
            "amount_paid": ("AmountPaid",),
            "amount_due": ("AmountDue",),
            "contact_id": ("Contact", "ContactID"),
            "contact_name": ("Contact", "Name"),
            _UPDATED_COLUMN: ("UpdatedDateUTC",),
        },
    ),
    XeroStream(
        spec=CONTACTS_SPEC,
        resource="Contacts",
        fields={
            "contact_id": ("ContactID",),
            "contact_status": ("ContactStatus",),
            "name": ("Name",),
            "email_address": ("EmailAddress",),
            "is_supplier": ("IsSupplier",),
            "is_customer": ("IsCustomer",),
            "default_currency": ("DefaultCurrency",),
            _UPDATED_COLUMN: ("UpdatedDateUTC",),
        },
    ),
    XeroStream(
        spec=PAYMENTS_SPEC,
        resource="Payments",
        fields={
            "payment_id": ("PaymentID",),
            "payment_date": ("Date",),
            "amount": ("Amount",),
            "reference": ("Reference",),
            "status": ("Status",),
            "payment_type": ("PaymentType",),
            "is_reconciled": ("IsReconciled",),
            _UPDATED_COLUMN: ("UpdatedDateUTC",),
        },
    ),
)

_BY_NAME: dict[str, XeroStream] = {definition.spec.name: definition for definition in _STREAMS}


class XeroConnector:
    """Extract window-bounded streams from the Xero Accounting API.

    Streams are declared, never introspected: ``streams()`` returns exactly the
    fixed ``invoices``, ``contacts``, and ``payments`` specs. Credentials come
    from constructor arguments, falling back to ``BALT_XERO_*`` environment
    variables, and are resolved when ``extract()`` is called — each call
    refreshes the access token once and pages through one stream.
    """

    name = "xero"

    def __init__(
        self,
        client_id: str | None = None,
        client_secret: str | None = None,
        tenant_id: str | None = None,
        refresh_token_file: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._client_id = client_id
        self._client_secret = client_secret
        self._tenant_id = tenant_id
        self._refresh_token_file = refresh_token_file
        self._transport = transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(definition.spec for definition in _STREAMS)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        client_id, client_secret, tenant_id, token_file = self._config()
        transport = _stdlib_transport if self._transport is None else self._transport
        access_token = _fetch_token(transport, client_id, client_secret, token_file)
        return _batches(transport, definition, tenant_id, window, access_token)

    def _resolve(self, stream: str) -> XeroStream:
        try:
            return _BY_NAME[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(_BY_NAME)}"
            ) from None

    def _config(self) -> tuple[str, str, str, str]:
        # Explicit constructor arguments are init kwargs, which pydantic-settings
        # ranks above the environment; empty constructor strings keep their
        # failure semantics (min_length=1 names the variable).
        overrides: dict[str, str] = {}
        if self._client_id is not None:
            overrides["client_id"] = self._client_id
        if self._client_secret is not None:
            overrides["client_secret"] = self._client_secret
        if self._tenant_id is not None:
            overrides["tenant_id"] = self._tenant_id
        if self._refresh_token_file is not None:
            overrides["refresh_token_file"] = self._refresh_token_file
        try:
            settings = XeroSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return (
            settings.client_id,
            settings.client_secret,
            settings.tenant_id,
            settings.refresh_token_file,
        )


def _fetch_token(
    transport: Transport, client_id: str, client_secret: str, token_file: str
) -> str:
    """Refresh once per ``extract()``: exchange the stored token, persist rotation."""
    stored = _read_refresh_token(token_file)
    credentials = base64.b64encode(f"{client_id}:{client_secret}".encode()).decode("ascii")
    body = urlencode(
        {"grant_type": "refresh_token", "refresh_token": stored}
    ).encode()
    headers = {
        "Authorization": f"Basic {credentials}",
        "Content-Type": "application/x-www-form-urlencoded",
    }
    try:
        raw = _send(transport, "POST", _TOKEN_URL, headers, body, "xero token request to")
    except (RuntimeError, PermissionError) as exc:
        raise RuntimeError(
            f"Xero token refresh failed: {exc} (refresh token file {token_file})"
        ) from exc
    payload = _decode(raw, _TOKEN_URL, "xero token response")
    if not isinstance(payload, dict):
        raise ValueError(
            f"xero token response from {_TOKEN_URL} must be a JSON object, "
            f"got {type(payload).__name__}"
        )
    access_token = payload.get("access_token")
    if not isinstance(access_token, str) or not access_token:
        raise ValueError(
            f"xero token response from {_TOKEN_URL} does not carry an access_token "
            f"(got {type(access_token).__name__})"
        )
    rotated = payload.get("refresh_token")
    if isinstance(rotated, str) and rotated:
        _persist_refresh_token(token_file, rotated)
    return access_token


def _read_refresh_token(token_file: str) -> str:
    try:
        stored = Path(token_file).read_text(encoding="utf-8").strip()
    except OSError as exc:
        raise ValueError(
            f"no Xero refresh token: cannot read {token_file} "
            f"({_REFRESH_TOKEN_FILE_ENV}): {exc}"
        ) from exc
    if not stored:
        raise ValueError(
            f"no Xero refresh token: {token_file} ({_REFRESH_TOKEN_FILE_ENV}) is empty — "
            "run the one-time authorization flow and store the refresh token there"
        )
    return stored


def _persist_refresh_token(token_file: str, refresh_token: str) -> None:
    """Atomically overwrite ``token_file`` with the rotated token (mode 0600)."""
    path = Path(token_file)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            os.fchmod(handle.fileno(), 0o600)
            handle.write(f"{refresh_token}\n")
        os.replace(tmp_name, path)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def _batches(
    transport: Transport,
    definition: XeroStream,
    tenant_id: str,
    window: ExtractWindow,
    token: str,
) -> Iterator[pa.RecordBatch]:
    """Page through one stream, re-filter to ``[start, end)``, sort, batch."""
    spec = definition.spec
    headers = {
        "Accept": "application/json",
        "Authorization": f"Bearer {token}",
        "Xero-Tenant-Id": tenant_id,
    }
    where = _where_clause(window)
    rows: list[dict[str, Any]] = []
    page = 1
    while True:
        url = _page_url(definition, where, page)
        raw = _send(transport, "GET", url, headers, None, "xero data request to")
        records, reported_page, page_count = _decode_page(raw, url, definition.resource)
        rows.extend(_page_rows(records, definition, window, url))
        if len(records) < _PAGE_SIZE or reported_page >= page_count:
            break
        page += 1
    # Full materialization first: a failed page or drift error emits zero batches,
    # and the final (updated_date_utc, id) sort makes reruns byte-identical.
    rows.sort(key=lambda row: (row[_UPDATED_COLUMN], row[spec.primary_key[0]] or ""))
    for start in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(rows[start : start + _BATCH_ROWS], schema=spec.schema)


def _where_clause(window: ExtractWindow) -> str:
    """Day-precision ``where`` pre-filter, widened one calendar day per side.

    The ``DateTime(YYYY, MM, DD)`` literal's timezone interpretation is
    undocumented, so floor/ceiling plus one day guarantees over-inclusion
    (harmless — the client-side half-open re-check is authoritative) while
    making under-inclusion impossible.
    """
    start = window.start.astimezone(UTC)
    end = window.end.astimezone(UTC)
    lower = start.date() - timedelta(days=1)
    upper = end.date()
    if (end.hour, end.minute, end.second, end.microsecond) != (0, 0, 0, 0):
        upper += timedelta(days=1)
    upper += timedelta(days=1)
    return (
        f"UpdatedDateUTC>=DateTime({lower.year:04d},{lower.month:02d},{lower.day:02d}) and "
        f"UpdatedDateUTC<DateTime({upper.year:04d},{upper.month:02d},{upper.day:02d})"
    )


def _page_url(definition: XeroStream, where: str, page: int) -> str:
    """One percent-encoding pass over ``where`` + explicit ``page``/``pageSize``.

    Deliberately no ``order`` parameter: the API's default
    ``UpdatedDateUTC ASC, id ASC`` already includes the id tie-breaker that
    keeps pages consistent with one another.
    """
    params = {"where": where, "page": str(page), "pageSize": str(_PAGE_SIZE)}
    return f"{_API_BASE}/{definition.resource}?{urlencode(params)}"


def _decode_page(raw: bytes, url: str, resource: str) -> tuple[list[Any], int, int]:
    """Validate the paged envelope: valid JSON, a ``pagination`` object, a list page."""
    payload = _decode(raw, url, "xero page response")
    if not isinstance(payload, dict):
        raise ValueError(
            f"xero page response from {url} must be a JSON object, "
            f"got {type(payload).__name__}"
        )
    pagination = payload.get("pagination")
    if not isinstance(pagination, dict):
        raise ValueError(f"xero page response from {url} lacks pagination metadata")
    page = pagination.get("page")
    page_count = pagination.get("pageCount")
    if not isinstance(page, int) or not isinstance(page_count, int):
        raise ValueError(
            f"xero page response from {url} has malformed pagination metadata "
            "(page/pageCount must be integers)"
        )
    records = payload.get(resource, [])  # a valid envelope lacking the key is an empty page
    if not isinstance(records, list):
        raise ValueError(
            f"xero page response from {url}: {resource!r} is not a list, "
            f"got {type(records).__name__}"
        )
    return records, page, page_count


def _page_rows(
    records: list[Any], definition: XeroStream, window: ExtractWindow, url: str
) -> list[dict[str, Any]]:
    """Project one page onto ``spec.schema``; drift or bad window times raise here."""
    spec = definition.spec
    if not records:
        return []
    for record in records:
        if not isinstance(record, dict):
            raise ValueError(
                f"stream {spec.name!r}: expected a JSON object record from {url}, "
                f"got {type(record).__name__}"
            )
    # Declared-column presence: absent from *every* record of the page is drift;
    # absent from only some records emits NULL for those rows (JSON-absent = SQL NULL).
    for column, path in definition.fields.items():
        if not any(_has_path(record, path) for record in records):
            raise ValueError(
                f"stream {spec.name!r}: declared column {column!r} missing from every "
                f"record of {url}; the source schema has drifted (field dropped or renamed?)"
            )
    rows: list[dict[str, Any]] = []
    for record in records:
        updated_value = _lookup(record, definition.fields[_UPDATED_COLUMN])
        if updated_value is None:
            continue  # JSON null window time excludes the record (SQL NULL semantics)
        updated = _parse_msjson(updated_value, spec.name, _UPDATED_COLUMN)
        if not (window.start <= updated < window.end):
            continue  # authoritative half-open client-side re-check
        row: dict[str, Any] = {}
        for field in spec.schema:
            name = field.name
            if name == _UPDATED_COLUMN:
                row[name] = updated
            elif name == _EVENT_DATE:
                row[name] = updated.date()
            else:
                row[name] = _coerce(field, _lookup(record, definition.fields[name]), spec.name)
        rows.append(row)
    return rows


def _has_path(record: Mapping[str, Any], path: tuple[str, ...]) -> bool:
    node: Any = record
    for key in path:
        if not isinstance(node, dict) or key not in node:
            return False
        node = node[key]
    return True


def _lookup(record: Mapping[str, Any], path: tuple[str, ...]) -> Any:
    node: Any = record
    for key in path:
        if not isinstance(node, dict) or key not in node:
            return None
        node = node[key]
    return node


def _parse_msjson(value: Any, stream: str, column: str) -> datetime:
    """Parse ``/Date(<epoch-ms><±zzzz>)/`` to a tz-aware UTC instant (strict)."""
    if not isinstance(value, str):
        raise ValueError(
            f"stream {stream!r}: column {column!r} must be an MSJSON timestamp string, "
            f"got {type(value).__name__}"
        )
    match = _MSJSON_RE.match(value)
    if match is None:
        raise ValueError(
            f"stream {stream!r}: column {column!r} has an unparseable timestamp {value!r}"
        )
    seconds, millis = divmod(int(match.group(1)), 1000)
    return datetime.fromtimestamp(seconds, tz=UTC) + timedelta(milliseconds=millis)


def _parse_date(value: Any, stream: str, column: str) -> date:
    """Parse ``YYYY-MM-DD`` or the MSJSON date form into a ``date``."""
    if isinstance(value, str):
        if _ISO_DATE_RE.match(value):
            try:
                return date.fromisoformat(value)
            except ValueError:
                pass
        elif _MSJSON_RE.match(value):
            return _parse_msjson(value, stream, column).date()
        raise ValueError(
            f"stream {stream!r}: column {column!r} has an unparseable date {value!r}"
        )
    raise ValueError(
        f"stream {stream!r}: column {column!r} must be a date string, "
        f"got {type(value).__name__}"
    )


def _coerce(field: pa.Field, value: Any, stream: str) -> Any:
    """Convert one JSON value to its declared Arrow type, or fail naming the field."""
    if value is None:
        return None
    field_type = field.type
    if pa.types.is_timestamp(field_type):
        return _parse_msjson(value, stream, field.name)
    if pa.types.is_date32(field_type):
        return _parse_date(value, stream, field.name)
    if pa.types.is_boolean(field_type):
        if not isinstance(value, bool):
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} must be a boolean, "
                f"got {type(value).__name__}"
            )
        return value
    if pa.types.is_floating(field_type):
        if isinstance(value, bool):  # JSON true/false is not an amount
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} is not numeric: {value!r}"
            )
        try:
            return float(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} is not numeric: {value!r}"
            ) from exc
    return value


def _send(
    transport: Transport,
    method: str,
    url: str,
    headers: Mapping[str, str],
    body: bytes | None,
    label: str,
) -> bytes:
    """One transport call with Xero-aware error translation; never retries."""
    try:
        return transport(method, url, headers, body)
    except HTTPError as exc:
        detail = _error_detail(exc)
        message = f"{label} {url} failed with HTTP {exc.code} {exc.reason}"
        if detail:
            message = f"{message}: {detail}"
        if exc.code == 429:
            rate_limit = _rate_limit_headers(exc)
            if rate_limit:
                message = f"{message} [{rate_limit}]"
            raise RuntimeError(message) from exc
        if exc.code in (401, 403):
            raise PermissionError(message) from exc
        raise RuntimeError(message) from exc
    except URLError as exc:
        raise ConnectionError(f"{label} {url} could not be reached: {exc.reason}") from exc


def _decode(raw: bytes, url: str, what: str) -> object:
    try:
        return json.loads(raw)
    except ValueError as exc:
        raise ValueError(f"{what} from {url} is not valid JSON: {exc}") from exc


def _error_detail(exc: HTTPError) -> str:
    """Token/error response reasons from an HTTPError body, else a truncated raw body."""
    fp = getattr(exc, "fp", None)
    raw = fp.read() if fp is not None else b""
    if not raw:
        return ""
    try:
        payload = json.loads(raw)
    except ValueError:
        payload = None
    if isinstance(payload, dict):
        for key in ("error_description", "error"):
            value = payload.get(key)
            if isinstance(value, str) and value:
                return value
    return raw.decode("utf-8", errors="replace")[:300]


def _rate_limit_headers(exc: HTTPError) -> str:
    """Surface Xero's rate-limit headers verbatim; the caller never retries."""
    headers = getattr(exc, "headers", None) or getattr(exc, "hdrs", None)
    if headers is None:
        return ""
    return "; ".join(
        f"{name}: {value}"
        for name in ("X-Rate-Limit-Problem", "Retry-After", "X-MinLimit-Remaining")
        if (value := headers.get(name)) is not None
    )


def _stdlib_transport(
    method: str, url: str, headers: Mapping[str, str], body: bytes | None
) -> bytes:
    """Default transport: one HTTP round-trip via ``urllib`` (HTTPError/URLError propagate)."""
    request = Request(url, data=body, headers=dict(headers), method=method)
    with urlopen(request, timeout=30) as response:  # noqa: S310 - URL comes from connector config
        return response.read()
