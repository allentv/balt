"""RevenueCat source connector: window-bounded subscribers and transactions.

Extracts two fixed-schema streams from RevenueCat REST API v2
(``https://api.revenuecat.com/v2``, ``Authorization: Bearer sk_...``):

- ``subscribers`` — the full cursor walk of
  ``GET /v2/projects/{project_id}/customers`` (``limit=100``,
  ``next_page``-paged), windowed on ``first_seen_at``.
- ``transactions`` — the same customers walk followed by one
  ``GET /v2/projects/{project_id}/customers/{customer_id}/purchases``
  request per customer (also ``limit=100``, cursor-paged), windowed on
  ``purchased_at``; RevenueCat exposes no project-wide purchases list, so
  the fan-out is the only path.

The secret key and project come from constructor arguments
(``api_key``/``project_id``) falling back to ``BALT_REVENUECAT_API_KEY`` and
``BALT_REVENUECAT_PROJECT_ID`` through the ``RevenueCatSettings``
(``pydantic-settings``) class, whose field descriptions name each variable;
constructor arguments override the environment. HTTP comes from the standard
library behind an injectable ``transport=`` seam, so core stays pyarrow-only
and tests never touch the network.

No RevenueCat list endpoint accepts a date filter, so window bounds come
only from the ``ExtractWindow`` (never the wall clock): each row's
epoch-millisecond timestamp is converted to tz-aware UTC and kept iff
``start <= t < end``. All pages are buffered before emission, rows are
sorted by (window timestamp, id) with NULLs first, then flushed in
``_BATCH_ROWS`` slices, so reruns of an unchanged window are deterministic
and any failure — 401/403 naming the credential or the
``customer_information:*:read`` permission, 404 naming the project id, 429
naming the Customer Information domain limit of 480 requests/minute with
the original response preserved, malformed JSON — raises with zero batches.
``next_page`` cursors are followed byte-for-byte and never re-encoded (the
double-encoding loop that broke Airbyte's connector on
``$RCAnonymousID:...`` ids); a ``next_page`` identical to the request just
made raises instead of spinning.
"""

import json
import logging
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.revenuecat.schemas import SUBSCRIBERS_SPEC, TRANSACTIONS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "RevenueCatConnector",
    "RevenueCatSettings",
    "Transport",
    "TransportResponse",
]

_BASE_URL = "https://api.revenuecat.com"
_API_KEY_ENV = "BALT_REVENUECAT_API_KEY"
_PROJECT_ID_ENV = "BALT_REVENUECAT_PROJECT_ID"
# The API clamps ``limit`` to 1-100 rather than rejecting it: 100 is the
# true page size. Mirrors _BATCH_ROWS in the postgres connector.
_BATCH_ROWS = 10_000
_PAGE_LIMIT = "100"
_RATE_LIMIT_TEXT = "the Customer Information domain limit of 480 requests/minute"


class RevenueCatSettings(BaseSettings):
    """Environment configuration for the RevenueCat connector, loadable from the environment.

    Every field description names its ``BALT_REVENUECAT_*`` environment
    variable so the class surfaces the exact variable in IDEs; explicit
    ``RevenueCatConnector`` constructor arguments take precedence over these
    environment values.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_REVENUECAT_")

    api_key: str = Field(
        description=(
            "RevenueCat secret API key (sk_-prefixed, created in the dashboard) "
            f"sent as Authorization: Bearer (environment variable: {_API_KEY_ENV})."
        )
    )
    project_id: str = Field(
        description=(
            "RevenueCat project id used in the /v2/projects/{project_id} paths "
            f"(environment variable: {_PROJECT_ID_ENV})."
        )
    )


_ENV_VARS = {
    "api_key": _API_KEY_ENV,
    "project_id": _PROJECT_ID_ENV,
}


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """One HTTP response surfaced by a transport: status, body text, and headers."""

    status: int
    body: str
    headers: Mapping[str, str] = field(default_factory=dict)


#: One synchronous HTTP call: ``(url, headers) -> response``.
Transport = Callable[[str, Mapping[str, str]], TransportResponse]

_MISSING = object()

#: Declared column -> response key (``.``-dotted for the flattened
#: ``revenue_in_usd`` sub-object). Anything not listed is dropped at parse
#: time: nested ``active_entitlements``/``attributes``/``experiment`` and
#: ``entitlements``/``redemption`` objects, ``object``/``project_id`` markers.
_CUSTOMER_FIELDS: dict[str, str] = {
    "id": "id",
    "first_seen_at": "first_seen_at",
    "last_seen_at": "last_seen_at",
    "last_seen_app_version": "last_seen_app_version",
    "last_seen_country": "last_seen_country",
    "last_seen_platform": "last_seen_platform",
    "last_seen_platform_version": "last_seen_platform_version",
}

_PURCHASE_FIELDS: dict[str, str] = {
    "id": "id",
    "customer_id": "customer_id",
    "original_customer_id": "original_customer_id",
    "product_id": "product_id",
    "purchased_at": "purchased_at",
    "quantity": "quantity",
    "status": "status",
    "store": "store",
    "environment": "environment",
    "store_purchase_identifier": "store_purchase_identifier",
    "ownership": "ownership",
    "country": "country",
    "revenue_currency": "revenue_in_usd.currency",
    "revenue_gross": "revenue_in_usd.gross",
    "revenue_commission": "revenue_in_usd.commission",
    "revenue_tax": "revenue_in_usd.tax",
    "revenue_proceeds": "revenue_in_usd.proceeds",
}

_BY_NAME: dict[str, StreamSpec] = {
    SUBSCRIBERS_SPEC.name: SUBSCRIBERS_SPEC,
    TRANSACTIONS_SPEC.name: TRANSACTIONS_SPEC,
}

#: Stream name -> the column its exact half-open window filters on.
_WINDOW_COLUMN = {
    SUBSCRIBERS_SPEC.name: "first_seen_at",
    TRANSACTIONS_SPEC.name: "purchased_at",
}

#: Sort tie-breaker base: a NULL timestamp sorts before any real one.
_UTC_MIN = datetime.min.replace(tzinfo=UTC)


class RevenueCatConnector:
    """Extract window-bounded subscribers and transactions from RevenueCat's v2 API.

    Two fixed streams are declared up front from ``SUBSCRIBERS_SPEC`` and
    ``TRANSACTIONS_SPEC``. Configuration comes from ``api_key``/
    ``project_id`` falling back to the ``BALT_REVENUECAT_*`` environment
    variables; ``transport`` swaps the stdlib HTTP call for a test double.
    """

    name = "revenuecat"

    def __init__(
        self,
        api_key: str | None = None,
        project_id: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._api_key = api_key
        self._project_id = project_id
        self._transport: Transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return (SUBSCRIBERS_SPEC, TRANSACTIONS_SPEC)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        api_key, project_id = self._config()
        headers = {"Authorization": f"Bearer {api_key}", "Accept": "application/json"}
        return self._extract(spec, api_key, project_id, headers, window)

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return _BY_NAME[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(_BY_NAME)}"
            ) from None

    def _config(self) -> tuple[str, str]:
        # Explicit constructor arguments win over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        overrides = {
            name: value
            for name, value in (
                ("api_key", self._api_key),
                ("project_id", self._project_id),
            )
            if value is not None
        }
        try:
            settings = RevenueCatSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.api_key, settings.project_id

    def _extract(
        self,
        spec: StreamSpec,
        api_key: str,
        project_id: str,
        headers: dict[str, str],
        window: ExtractWindow,
    ) -> Iterator[pa.RecordBatch]:
        customers_url = (
            f"{_BASE_URL}/v2/projects/{urllib.parse.quote(project_id, safe='')}"
            f"/customers?limit={_PAGE_LIMIT}"
        )
        rows: list[dict[str, Any]] = []
        if spec.name == SUBSCRIBERS_SPEC.name:
            for customer in self._walk(
                customers_url, headers, api_key, project_id=project_id
            ):
                row = _project_customer(customer, window)
                if row is not None:
                    rows.append(row)
        else:
            # The API has no project-wide purchases list: one purchases
            # request per walked customer, both walks cursor-followed.
            for customer in self._walk(
                customers_url, headers, api_key, project_id=project_id
            ):
                customer_id = _customer_id(spec.name, customer)
                purchases_url = (
                    f"{_BASE_URL}/v2/projects/{urllib.parse.quote(project_id, safe='')}"
                    f"/customers/{urllib.parse.quote(customer_id, safe='')}"
                    f"/purchases?limit={_PAGE_LIMIT}"
                )
                for purchase in self._walk(
                    purchases_url,
                    headers,
                    api_key,
                    project_id=project_id,
                    customer_id=customer_id,
                ):
                    row = _project_purchase(purchase, window)
                    if row is not None:
                        rows.append(row)
        # API page order is never contractual: collect everything first,
        # then order and batch so reruns of an unchanged window are identical.
        rows.sort(key=lambda row: _sort_key(row, _WINDOW_COLUMN[spec.name]))
        for offset in range(0, len(rows), _BATCH_ROWS):
            yield pa.RecordBatch.from_pylist(
                rows[offset : offset + _BATCH_ROWS], schema=spec.schema
            )

    def _walk(
        self,
        url: str,
        headers: dict[str, str],
        api_key: str,
        *,
        project_id: str,
        customer_id: str | None = None,
    ) -> Iterator[dict[str, Any]]:
        """Yield every item of one list endpoint, following ``next_page`` verbatim."""
        while True:
            payload = self._fetch(
                url, headers, api_key, project_id=project_id, customer_id=customer_id
            )
            yield from payload["items"]
            next_page = payload.get("next_page")
            if next_page is None:
                return
            next_url = _BASE_URL + next_page
            if next_url == url:
                raise RuntimeError(
                    f"RevenueCat pagination repeated cursor {next_page!r} from "
                    f"{_scrub(url, api_key)}: next_page points at the request just "
                    f"made; refusing to loop"
                )
            url = next_url

    def _fetch(
        self,
        url: str,
        headers: dict[str, str],
        api_key: str,
        *,
        project_id: str,
        customer_id: str | None = None,
    ) -> dict[str, Any]:
        """Return one decoded list payload, translating failures into actionable errors."""
        endpoint = _scrub(url, api_key)
        try:
            response = self._transport(url, dict(headers))
        except urllib.error.URLError as exc:
            raise ConnectionError(f"RevenueCat request to {endpoint} failed: {exc}") from exc
        body = _scrub(response.body, api_key)
        context = _error_context(body)
        if response.status in (401, 403):
            if response.status == 401:
                detail = (
                    f"the secret API key was rejected; check {_API_KEY_ENV} "
                    f"(an sk_-prefixed RevenueCat secret key)"
                )
            else:
                permission = (
                    "customer_information:purchases:read"
                    if customer_id is not None
                    else "customer_information:customers:read"
                )
                detail = f"the key lacks the {permission} permission"
            raise PermissionError(
                f"RevenueCat authorization failed: HTTP {response.status} from "
                f"{endpoint}; {detail}; {context}"
            )
        if response.status == 404:
            if customer_id is not None:
                target = f"project {project_id!r} or customer {customer_id!r}"
            else:
                target = f"project {project_id!r}"
            raise RuntimeError(
                f"RevenueCat returned HTTP 404 from {endpoint}; {target} not found "
                f"or not readable with this key (check {_PROJECT_ID_ENV}); {context}"
            )
        if response.status == 429:
            retry_after = _header(response.headers, "Retry-After")
            preserved = f"Retry-After={retry_after if retry_after is not None else 'unset'}"
            raise RuntimeError(
                f"RevenueCat rate limited: HTTP 429 from {endpoint}; {_RATE_LIMIT_TEXT} "
                f"applies to every request from this key; original response preserved: "
                f"status=429, {preserved}; {context}"
            )
        if not 200 <= response.status < 300:
            raise RuntimeError(
                f"RevenueCat request failed: HTTP {response.status} from {endpoint}; "
                f"{context}"
            )
        try:
            payload = json.loads(response.body)
        except json.JSONDecodeError as exc:
            raise ValueError(
                f"RevenueCat returned malformed JSON from {endpoint}: {exc}"
            ) from exc
        if (
            not isinstance(payload, dict)
            or not isinstance(payload.get("items"), list)
            or not all(isinstance(item, dict) for item in payload["items"])
        ):
            raise ValueError(
                f"RevenueCat response from {endpoint} is not the expected JSON list "
                f"object with an 'items' array"
            )
        if payload.get("next_page") is not None and not isinstance(
            payload.get("next_page"), str
        ):
            raise ValueError(
                f"RevenueCat response from {endpoint} has a non-string 'next_page' "
                f"cursor"
            )
        return payload


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_REVENUECAT_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field] for field in missing if field in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid RevenueCat configuration: {exc}")
    if len(variables) == 1:
        missing_field = next(name for name in missing if name in _ENV_VARS)
        override = f"pass {missing_field}=... to the constructor or "
    else:
        override = "pass api_key=/project_id= to the constructor or "
    return ValueError(f"no RevenueCat configuration: {override}set {', '.join(variables)}")


def _stdlib_transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
    """Default transport: one stdlib GET returning status, body, and headers."""
    request = urllib.request.Request(url, headers=dict(headers))
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return TransportResponse(
                status=response.status,
                body=response.read().decode("utf-8", errors="replace"),
                headers=dict(response.headers.items()),
            )
    except urllib.error.HTTPError as exc:
        return TransportResponse(
            status=exc.code,
            body=exc.read().decode("utf-8", errors="replace"),
            headers=dict(exc.headers.items()) if exc.headers else {},
        )


def _scrub(text: str, api_key: str) -> str:
    """Strip the secret key from anything echoed back in errors or URLs."""
    return text.replace(api_key, "***") if api_key else text


def _header(headers: Mapping[str, str], name: str) -> str | None:
    """Case-insensitive response-header lookup."""
    wanted = name.lower()
    for key, value in headers.items():
        if key.lower() == wanted:
            return value
    return None


def _error_context(body: str) -> str:
    """The response's machine-readable context, falling back to a body snippet."""
    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        payload = None
    parts: list[str] = []
    if isinstance(payload, dict):
        message = payload.get("message")
        if message:
            parts.append(str(message))
        for key in ("code", "retryable", "backoff_ms"):
            if payload.get(key) is not None:
                parts.append(f"{key}: {payload[key]}")
    if not parts:
        snippet = " ".join(body.split())[:200]
        if snippet:
            parts.append(snippet)
    return "; ".join(parts)


def _customer_id(stream: str, customer: dict[str, Any]) -> str:
    """The customer id the purchases fan-out URL is built from."""
    value = customer.get("id", _MISSING)
    if value is _MISSING:
        raise ValueError(
            f"stream {stream!r}: declared field 'customer_id' is missing from the "
            f"RevenueCat response (dropped or renamed?)"
        )
    if not isinstance(value, str):
        raise ValueError(
            f"stream {stream!r}: declared field 'customer_id' must not be "
            f"null or a {type(value).__name__}"
        )
    return value


def _project_customer(
    customer: dict[str, Any], window: ExtractWindow
) -> dict[str, Any] | None:
    """Project one customer to a ``subscribers`` row, or ``None`` when out of window."""
    row = _build_row(SUBSCRIBERS_SPEC, customer, _CUSTOMER_FIELDS)
    moment = row["first_seen_at"]
    if not (window.start <= moment < window.end):
        return None
    row["event_date"] = moment.date()
    return row


def _project_purchase(
    purchase: dict[str, Any], window: ExtractWindow
) -> dict[str, Any] | None:
    """Project one purchase to a ``transactions`` row, or ``None`` when out of window."""
    row = _build_row(TRANSACTIONS_SPEC, purchase, _PURCHASE_FIELDS)
    moment = row["purchased_at"]
    if not (window.start <= moment < window.end):
        return None
    row["event_date"] = moment.date()
    return row


def _build_row(
    spec: StreamSpec, item: dict[str, Any], fields: dict[str, str]
) -> dict[str, Any]:
    """Project one response item onto the spec's declared columns.

    A declared field absent from the item raises naming the stream and the
    field (never NULL-filled); a JSON null emits NULL only where the field
    is nullable. ``event_date`` is derived after windowing, not picked here.
    """
    row: dict[str, Any] = {}
    for column, key in fields.items():
        declared = spec.schema.field(column)
        value = _lookup(item, key)
        if value is _MISSING:
            raise ValueError(
                f"stream {spec.name!r}: declared field {column!r} is missing from the "
                f"RevenueCat response (dropped or renamed?)"
            )
        if value is None:
            if not declared.nullable:
                raise ValueError(
                    f"stream {spec.name!r}: declared field {column!r} must not be null"
                )
            row[column] = None
            continue
        row[column] = _convert(spec.name, column, declared.type, value)
    return row


def _lookup(item: dict[str, Any], key: str) -> Any:
    """Resolve ``key`` (``.``-dotted for nested objects) to a value or ``_MISSING``.

    A null container propagates as JSON null for its children; an absent
    key anywhere along the path stays ``_MISSING`` so drift can raise.
    """
    if "." not in key:
        return item.get(key, _MISSING)
    container_key, _, leaf = key.partition(".")
    if container_key not in item:
        return _MISSING
    container = item[container_key]
    if container is None:
        return None
    if not isinstance(container, dict) or leaf not in container:
        return _MISSING
    return container[leaf]


def _convert(stream: str, column: str, typ: pa.DataType, value: Any) -> Any:
    """Convert one response value to its declared Arrow type, or raise naming it."""
    if isinstance(typ, pa.TimestampType):
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(
                f"stream {stream!r}: field {column!r} expected epoch milliseconds, "
                f"got {type(value).__name__}"
            )
        seconds, millis = divmod(value, 1000)
        return datetime.fromtimestamp(seconds, tz=UTC) + timedelta(milliseconds=millis)
    if typ == pa.int64():
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(
                f"stream {stream!r}: field {column!r} expected an integer, "
                f"got {type(value).__name__}"
            )
        return value
    if typ == pa.float64():
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(
                f"stream {stream!r}: field {column!r} expected a number, "
                f"got {type(value).__name__}"
            )
        return float(value)
    if not isinstance(value, str):
        raise ValueError(
            f"stream {stream!r}: field {column!r} expected a string, "
            f"got {type(value).__name__}"
        )
    return value


def _sort_key(row: dict[str, Any], window_column: str) -> tuple[Any, ...]:
    """(window timestamp, id) ascending with NULLs first; raw tuples raise on None."""
    moment = row[window_column]
    row_id = row["id"]
    return (
        moment is not None,
        _UTC_MIN if moment is None else moment,
        row_id is not None,
        "" if row_id is None else row_id,
    )
