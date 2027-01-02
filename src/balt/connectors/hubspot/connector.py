"""HubSpot CRM source connector: fixed-schema, window-bounded streams over HTTP.

Extracts contact records from the CRM Search endpoint
``POST https://api.hubspot.com/crm/objects/2026-09/contacts/search`` with a
``lastmodifieddate`` filter group bounding the window (``GTE`` start, ``LT``
end in epoch milliseconds), an ascending ``lastmodifieddate`` sort, a 200-row
page limit, and ``after`` cursor paging. The exact half-open ``[start, end)``
interval is re-enforced client-side on each parsed timestamp, and windows
whose query reports the 10,000-result search cap are bisected so no record
is truncated.

Authentication is a private app token with the ``crm.objects.contacts.read``
scope, sent as ``Authorization: Bearer <token>``; the token comes from
constructor ``token`` falling back to the ``BALT_HUBSPOT_PRIVATE_APP_TOKEN``
environment variable (no credentials are ever hardcoded). Environment
configuration loads through a ``pydantic-settings`` ``BaseSettings`` class
(``HubSpotSettings``) whose field description names the variable.

HTTP uses the standard library; tests inject a fake through the ``transport=``
constructor seam instead of touching the network.
"""

import json
import logging
import math
from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, datetime
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.hubspot.schemas import CONTACTS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["HubSpotConnector", "HubSpotSettings"]

_TOKEN_ENV = "BALT_HUBSPOT_PRIVATE_APP_TOKEN"
_SEARCH_URL = "https://api.hubspot.com/crm/objects/2026-09/contacts/search"
_BATCH_ROWS = 10_000
_PAGE_LIMIT = 200
_SEARCH_CAP = 10_000
_EVENT_DATE = "event_date"
_WINDOW_FIELD = "last_modified_date"

Transport = Callable[[str, str, Mapping[str, str], bytes | None], bytes]

# Declared schema field -> HubSpot contact property. ``id`` comes from the
# record envelope and ``event_date`` is derived locally, so neither is a
# requested property; undeclared response fields are never read.
_PROPERTIES: dict[str, str] = {
    "email": "email",
    "firstname": "firstname",
    "lastname": "lastname",
    "lifecyclestage": "lifecyclestage",
    "created_date": "createdate",
    _WINDOW_FIELD: "lastmodifieddate",
}


class HubSpotSettings(BaseSettings):
    """HubSpot private app token configuration loaded from the environment.

    ``HubSpotSettings()`` reads the environment with no other arguments; the
    connector composes explicit constructor arguments on top (init values win
    over the environment). The field description names its exact environment
    variable so the setting surfaces in IDEs.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_HUBSPOT_")

    private_app_token: str = Field(
        min_length=1,
        description=(
            "HubSpot private app token sent as Authorization: Bearer on the "
            f"CRM search endpoint; environment variable {_TOKEN_ENV}."
        ),
    )


def _settings_error(exc: ValidationError) -> ValueError:
    # Pydantic validation errors name fields; operators need the full variable.
    problems = [
        f"no HubSpot private app token: pass token=... to the constructor "
        f"or set {_TOKEN_ENV}"
        for error in exc.errors()
        if error["loc"] == ("private_app_token",)
    ]
    if not problems:
        problems = [f"HubSpot settings are invalid: {exc}"]
    return ValueError("; ".join(problems))


def _stdlib_transport(
    method: str, url: str, headers: Mapping[str, str], body: bytes | None
) -> bytes:
    """Default transport: one HTTP round-trip via ``urllib`` (HTTPError/URLError propagate)."""
    request = Request(url, data=body, headers=dict(headers), method=method)
    with urlopen(request) as response:  # noqa: S310 - URL comes from connector config
        return response.read()


class HubSpotConnector:
    """Extract window-bounded contact streams from the HubSpot CRM Search API.

    Streams are declared, never introspected: the connector exposes the fixed
    ``contacts`` ``StreamSpec`` and rejects any other stream name. The token
    comes from constructor arguments falling back to ``BALT_HUBSPOT_*``
    environment variables and is resolved when ``extract()`` is called.
    """

    name = "hubspot"

    def __init__(
        self,
        token: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._token = token
        self._transport = transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return (CONTACTS_SPEC,)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        token = self._config()
        headers = {
            "Accept": "application/json",
            "Content-Type": "application/json",
            "Authorization": f"Bearer {token}",
        }
        transport = _stdlib_transport if self._transport is None else self._transport
        return _batches(transport, headers, spec, window)

    def _resolve(self, stream: str) -> StreamSpec:
        if stream != CONTACTS_SPEC.name:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {[CONTACTS_SPEC.name]}"
            )
        return CONTACTS_SPEC

    def _config(self) -> str:
        # Explicit constructor arguments are init kwargs, which pydantic-settings
        # ranks above the environment; an empty constructor token keeps its
        # original failure semantics.
        overrides: dict[str, str] = {}
        if self._token is not None:
            overrides["private_app_token"] = self._token
        try:
            settings = HubSpotSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.private_app_token


def _batches(
    transport: Transport,
    headers: Mapping[str, str],
    spec: StreamSpec,
    window: ExtractWindow,
) -> Iterator[pa.RecordBatch]:
    """Collect the whole window (bisection, paging, dedupe), then batch rows.

    Nothing is yielded until every page succeeded, so a failed page emits
    zero batches.
    """
    start_ms = math.floor(window.start.timestamp() * 1000)
    end_ms = math.ceil(window.end.timestamp() * 1000)
    rows: dict[str, dict[str, Any]] = {}
    _collect(transport, headers, spec, window, start_ms, end_ms, rows)
    ordered = sorted(rows.values(), key=lambda row: (row[_WINDOW_FIELD], row["id"]))
    for offset in range(0, len(ordered), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(ordered[offset : offset + _BATCH_ROWS], spec.schema)


def _collect(
    transport: Transport,
    headers: Mapping[str, str],
    spec: StreamSpec,
    window: ExtractWindow,
    start_ms: int,
    end_ms: int,
    rows: dict[str, dict[str, Any]],
) -> None:
    """Fetch one half-open epoch-ms sub-window, splitting at the search cap.

    The first page's ``total`` decides: at/above the 10,000-result cap the
    window is bisected at its integer-millisecond midpoint (first occurrence
    wins in ``rows``, and sub-windows cover ``[start_ms, end_ms)`` without
    overlap), otherwise every ``paging.next.after`` cursor is followed.
    """
    payload = _search(transport, headers, spec, start_ms, end_ms, after=None)
    total = payload.get("total")
    if isinstance(total, int) and total >= _SEARCH_CAP:
        if end_ms - start_ms <= 1:
            raise ValueError(
                f"stream {spec.name!r}: window [{window.start.isoformat()}, "
                f"{window.end.isoformat()}) matches at least the HubSpot search cap "
                f"of {_SEARCH_CAP:,} results but spans only {end_ms - start_ms} ms, so "
                "it cannot be split further; extract a narrower window (shorter range "
                "or finer slicing) and retry"
            )
        mid = start_ms + (end_ms - start_ms) // 2
        _collect(transport, headers, spec, window, start_ms, mid, rows)
        _collect(transport, headers, spec, window, mid, end_ms, rows)
        return
    while True:
        _absorb(payload, spec, window, rows)
        after = _next_after(payload)
        if after is None:
            return
        payload = _search(transport, headers, spec, start_ms, end_ms, after=after)


def _next_after(payload: dict[str, Any]) -> str | None:
    """The ``paging.next.after`` cursor, or ``None`` on the last page."""
    paging = payload.get("paging")
    if not isinstance(paging, dict):
        return None
    nxt = paging.get("next")
    if not isinstance(nxt, dict):
        return None
    after = nxt.get("after")
    if after is None or after == "":
        return None
    return str(after)


def _search(
    transport: Transport,
    headers: Mapping[str, str],
    spec: StreamSpec,
    start_ms: int,
    end_ms: int,
    *,
    after: str | None,
) -> dict[str, Any]:
    """One search request: window filters, sort, projection, cursor."""
    body: dict[str, Any] = {
        "filterGroups": [
            {
                "filters": [
                    {
                        "propertyName": _PROPERTIES[_WINDOW_FIELD],
                        "operator": "GTE",
                        "value": str(start_ms),
                    },
                    {
                        "propertyName": _PROPERTIES[_WINDOW_FIELD],
                        "operator": "LT",
                        "value": str(end_ms),
                    },
                ]
            }
        ],
        "sorts": [
            {"propertyName": _PROPERTIES[_WINDOW_FIELD], "direction": "ASCENDING"}
        ],
        "limit": _PAGE_LIMIT,
        "properties": _requested_properties(spec),
    }
    if after is not None:
        body["after"] = after
    raw = _send(
        transport,
        "POST",
        _SEARCH_URL,
        headers,
        json.dumps(body).encode(),
        "hubspot contacts search to",
    )
    payload = _decode(raw, _SEARCH_URL, "hubspot contacts search response")
    if not isinstance(payload, dict):
        raise ValueError(
            f"hubspot contacts search response from {_SEARCH_URL} must be a JSON "
            f"object, got {type(payload).__name__}"
        )
    return payload


def _requested_properties(spec: StreamSpec) -> list[str]:
    return [
        _PROPERTIES[name]
        for name in spec.schema.names
        if name != "id" and name != _EVENT_DATE
    ]


def _absorb(
    payload: dict[str, Any],
    spec: StreamSpec,
    window: ExtractWindow,
    rows: dict[str, dict[str, Any]],
) -> None:
    """Project one page onto ``spec.schema``, filter ``[start, end)``, dedupe.

    A declared property missing from every record of the page raises before
    any batch (drift); undeclared response fields are never read.
    """
    results = payload.get("results")
    if not isinstance(results, list):
        raise ValueError(
            f"hubspot contacts search response has no 'results' list "
            f"(got {type(results).__name__})"
        )
    if not results:
        return
    for record in results:
        if not isinstance(record, dict):
            raise ValueError(
                f"stream {spec.name!r}: expected a JSON object record, "
                f"got {type(record).__name__}"
            )
    properties = [
        record.get("properties") if isinstance(record.get("properties"), dict) else {}
        for record in results
    ]
    for field in spec.schema:
        name = field.name
        if name == "id" or name == _EVENT_DATE:
            continue
        prop = _PROPERTIES[name]
        if all(prop not in record_properties for record_properties in properties):
            raise ValueError(
                f"stream {spec.name!r}: declared field {name!r} (source property "
                f"{prop!r}) is missing from every record in the response; the source "
                "schema has drifted (field dropped or renamed?)"
            )
    for record, record_properties in zip(results, properties, strict=True):
        record_id = record.get("id")
        if not isinstance(record_id, str) or not record_id:
            raise ValueError(
                f"stream {spec.name!r}: every record must carry a non-empty string "
                f"'id', got {record_id!r}"
            )
        row: dict[str, Any] = {"id": record_id}
        for field in spec.schema:
            name = field.name
            if name == "id" or name == _EVENT_DATE:
                continue
            row[name] = _coerce(field, record_properties.get(_PROPERTIES[name]), spec.name)
        modified = row[_WINDOW_FIELD]
        if modified is None:
            continue  # no timestamp: the record cannot be inside the window
        # Exact half-open re-check: floor/ceil filter literals may over-select
        # sub-millisecond boundary rows; ``== start`` stays, ``== end`` goes.
        if window.start <= modified < window.end:
            row[_EVENT_DATE] = modified.date()
            rows.setdefault(record_id, row)


def _coerce(field: pa.Field, value: Any, stream: str) -> Any:
    """Convert one response value to its declared Arrow type, or fail naming the field."""
    if value is None:
        return None
    if pa.types.is_timestamp(field.type):
        return _parse_timestamp(field, value, stream)
    return value


def _parse_timestamp(field: pa.Field, value: Any, stream: str) -> datetime:
    """Parse a HubSpot datetime property (epoch-millisecond string or number) to UTC."""
    epoch_ms: float
    if isinstance(value, str):
        try:
            epoch_ms = float(value.strip())
        except ValueError as exc:
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} has an unparseable "
                f"timestamp {value!r} (expected epoch milliseconds)"
            ) from exc
    elif isinstance(value, (int, float)):
        epoch_ms = float(value)
    else:
        raise ValueError(
            f"stream {stream!r}: field {field.name!r} must be a datetime, "
            f"got {type(value).__name__}"
        )
    return datetime.fromtimestamp(epoch_ms / 1000, tz=UTC)


def _send(
    transport: Transport,
    method: str,
    url: str,
    headers: Mapping[str, str],
    body: bytes | None,
    label: str,
) -> bytes:
    """One transport call with HubSpot-aware error translation."""
    try:
        return transport(method, url, headers, body)
    except HTTPError as exc:
        detail = _error_detail(exc)
        message = f"{label} {url} failed with HTTP {exc.code} {exc.reason}"
        if exc.code == 429:
            message += " (rate limited; the search endpoint allows 5 requests per second)"
        if detail:
            message = f"{message}: {detail}"
        if exc.code == 401:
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
    """HubSpot's ``status``/``message``/``correlationId`` from an HTTPError body."""
    fp = getattr(exc, "fp", None)
    raw = fp.read() if fp is not None else b""
    if not raw:
        return ""
    try:
        payload = json.loads(raw)
    except ValueError:
        payload = None
    if isinstance(payload, dict):
        parts = [
            f"{key}={payload[key]}"
            for key in ("status", "message", "correlationId")
            if payload.get(key)
        ]
        if parts:
            return ", ".join(parts)
    return raw.decode("utf-8", errors="replace")[:300]
