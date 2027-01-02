"""Zuora Billing source connector: fixed-schema, window-bounded streams over HTTP.

Extracts invoices from the Object Query endpoint
``GET <host>/object-query/invoices`` with
``filter[]=updateddate.GE:<start>&filter[]=updateddate.LT:<end>`` (a direct
half-open match for ``ExtractWindow``), ``sort[]=updateddate.ASC``, an explicit
``invoice.fields[]`` projection, and ``nextPage`` cursor pagination (``pageSize``
capped at the documented maximum of 99).

Authentication is OAuth2 client credentials: ``POST <host>/oauth/token`` yields
one bearer token per ``extract()`` call, sent as ``Authorization: Bearer`` on the
query. Configuration comes from constructor arguments falling back to the
``BALT_ZUORA_CLIENT_ID``, ``BALT_ZUORA_CLIENT_SECRET``, and ``BALT_ZUORA_HOST``
(default ``https://rest.zuora.com``) environment variables; no credentials are
ever hardcoded.

HTTP uses the standard library; environment configuration loads through a
``pydantic-settings`` ``BaseSettings`` class (``ZuoraSettings``) whose field
descriptions name each variable, so ``ZuoraSettings()`` loads directly from
the environment. Tests inject a fake through the ``transport=`` constructor
seam instead of touching the network.
"""

import json
import logging
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.zuora.schemas import INVOICES_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["ZuoraConnector", "ZuoraSettings", "ZuoraStream"]

_CLIENT_ID_ENV = "BALT_ZUORA_CLIENT_ID"
_CLIENT_SECRET_ENV = "BALT_ZUORA_CLIENT_SECRET"
_HOST_ENV = "BALT_ZUORA_HOST"
_DEFAULT_HOST = "https://rest.zuora.com"
_BATCH_ROWS = 10_000
_PAGE_SIZE = 99
_EVENT_DATE = "event_date"

Transport = Callable[[str, str, Mapping[str, str], bytes | None], bytes]


class ZuoraSettings(BaseSettings):
    """Zuora host/OAuth configuration loaded from the ``BALT_ZUORA_*`` environment.

    ``ZuoraSettings()`` reads the environment with no other arguments; the
    connector composes explicit constructor arguments on top (init values win
    over the environment). Every field description names its exact environment
    variable so the settings surface in IDEs.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_ZUORA_")

    client_id: str = Field(
        min_length=1,
        description=(
            "OAuth2 client-credentials client id sent to POST <host>/oauth/token; "
            "environment variable BALT_ZUORA_CLIENT_ID."
        ),
    )
    client_secret: str = Field(
        min_length=1,
        description=(
            "OAuth2 client-credentials client secret sent to POST <host>/oauth/token; "
            "environment variable BALT_ZUORA_CLIENT_SECRET."
        ),
    )
    host: str = Field(
        default=_DEFAULT_HOST,
        min_length=1,
        description=(
            "Zuora REST API host; environment variable BALT_ZUORA_HOST "
            f"(default {_DEFAULT_HOST})."
        ),
    )


# Pydantic validation errors name fields; operators need the full variable.
_SETTING_HINTS = {
    "client_id": ("client id", "client_id", _CLIENT_ID_ENV),
    "client_secret": ("client secret", "client_secret", _CLIENT_SECRET_ENV),
    "host": ("host", "host", _HOST_ENV),
}


def _settings_error(exc: ValidationError) -> ValueError:
    problems = []
    for error in exc.errors():
        loc = error["loc"] or ("settings",)
        label, ctor, env_var = _SETTING_HINTS.get(
            str(loc[-1]), ("settings", "settings", str(loc[-1]))
        )
        problems.append(
            f"no Zuora {label}: pass {ctor}=... to the constructor or set {env_var}"
        )
    return ValueError("; ".join(problems))


def _stdlib_transport(
    method: str, url: str, headers: Mapping[str, str], body: bytes | None
) -> bytes:
    """Default transport: one HTTP round-trip via ``urllib`` (HTTPError/URLError propagate)."""
    request = Request(url, data=body, headers=dict(headers), method=method)
    with urlopen(request) as response:  # noqa: S310 - URL comes from connector config
        return response.read()


@dataclass(frozen=True, slots=True)
class ZuoraStream:
    """Binds a declared stream schema to one Object Query binding.

    ``object_name`` is the endpoint segment (``/object-query/<object_name>``)
    and ``fields_prefix`` keys the projection (``<fields_prefix>.fields[]``).
    """

    spec: StreamSpec
    object_name: str
    fields_prefix: str


_DEFAULT_STREAMS = (
    ZuoraStream(spec=INVOICES_SPEC, object_name="invoices", fields_prefix="invoice"),
)


class ZuoraConnector:
    """Extract window-bounded streams from the Zuora Object Query API.

    Streams are declared, never introspected: the default binding carries the
    fixed ``invoices`` ``StreamSpec``. Credentials come from constructor
    arguments, falling back to ``BALT_ZUORA_*`` environment variables, and are
    resolved when ``extract()`` is called.
    """

    name = "zuora"

    def __init__(
        self,
        client_id: str | None = None,
        client_secret: str | None = None,
        host: str | None = None,
        *,
        transport: Transport | None = None,
        streams: tuple[ZuoraStream, ...] | None = None,
    ) -> None:
        self._client_id = client_id
        self._client_secret = client_secret
        self._host = host
        self._transport = transport
        self._streams = _DEFAULT_STREAMS if streams is None else streams
        self._by_name = {binding.spec.name: binding for binding in self._streams}

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(binding.spec for binding in self._streams)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        client_id, client_secret, host = self._config()
        transport = _stdlib_transport if self._transport is None else self._transport
        token = _fetch_token(transport, client_id, client_secret, host)
        return _batches(transport, definition, host, window, token)

    def _resolve(self, stream: str) -> ZuoraStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _config(self) -> tuple[str, str, str]:
        # Explicit constructor arguments are init kwargs, which pydantic-settings
        # ranks above the environment; empty constructor strings keep their
        # original fall-through (host) or failure (credentials) semantics.
        overrides: dict[str, str] = {}
        if self._client_id is not None:
            overrides["client_id"] = self._client_id
        if self._client_secret is not None:
            overrides["client_secret"] = self._client_secret
        if self._host:
            overrides["host"] = self._host
        try:
            settings = ZuoraSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.client_id, settings.client_secret, settings.host.rstrip("/")


def _fetch_token(
    transport: Transport, client_id: str, client_secret: str, host: str
) -> str:
    """POST <host>/oauth/token once per extraction; return the bearer token."""
    url = f"{host}/oauth/token"
    body = urlencode(
        {
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
        }
    ).encode()
    headers = {"Content-Type": "application/x-www-form-urlencoded"}
    raw = _send(transport, "POST", url, headers, body, "zuora token request to")
    payload = _decode(raw, url, "zuora token response")
    if isinstance(payload, dict):
        token = payload.get("access_token")
        if isinstance(token, str) and token:
            return token
    raise ValueError(
        f"zuora token response from {url} does not carry an access_token "
        f"(got {type(payload).__name__})"
    )


def _batches(
    transport: Transport,
    definition: ZuoraStream,
    host: str,
    window: ExtractWindow,
    token: str,
) -> Iterator[pa.RecordBatch]:
    """Page through the object query, re-filter to ``[start, end)``, batch rows."""
    spec = definition.spec
    headers = {"Accept": "application/json", "Authorization": f"Bearer {token}"}
    rows: list[dict[str, Any]] = []
    cursor: str | None = None
    while True:
        url = _query_url(definition, host, spec, window, cursor)
        raw = _send(transport, "GET", url, headers, None, "zuora object query")
        payload = _decode(raw, url, "zuora object query response")
        if not isinstance(payload, dict):
            raise ValueError(
                f"zuora object query response from {url} must be a JSON object, "
                f"got {type(payload).__name__}"
            )
        records = payload.get("data")
        if not isinstance(records, list):
            raise ValueError(f"zuora object query response from {url} has no 'data' list")
        for record in records:
            row = _parse_record(record, spec)
            # Exact half-open re-check: sub-second rounding on the server side
            # must not leak boundary rows past the window.
            if window.start <= row["updatedDate"] < window.end:
                rows.append(row)
        while len(rows) >= _BATCH_ROWS:
            chunk, rows = rows[:_BATCH_ROWS], rows[_BATCH_ROWS:]
            yield _batch(chunk, spec)
        next_page = payload.get("nextPage")
        if not isinstance(next_page, str) or not next_page:
            break
        cursor = next_page
    if rows:
        yield _batch(rows, spec)


def _query_url(
    definition: ZuoraStream,
    host: str,
    spec: StreamSpec,
    window: ExtractWindow,
    cursor: str | None,
) -> str:
    """Build the object-query URL: window filters, sort, projection, pagination."""
    start = window.start.astimezone(UTC).isoformat()
    end = window.end.astimezone(UTC).isoformat()
    # event_date is derived locally; the API only knows the declared source fields.
    fields = [name for name in spec.schema.names if name != _EVENT_DATE]
    params: dict[str, Any] = {
        "filter[]": [f"updateddate.GE:{start}", f"updateddate.LT:{end}"],
        "sort[]": "updateddate.ASC",
        f"{definition.fields_prefix}.fields[]": fields,
        "pageSize": str(_PAGE_SIZE),
    }
    if cursor is not None:
        params["cursor"] = cursor
    return f"{host}/object-query/{definition.object_name}?{urlencode(params, doseq=True)}"


def _parse_record(record: object, spec: StreamSpec) -> dict[str, Any]:
    """Project one response record onto exactly ``spec.schema`` (spec-driven)."""
    if not isinstance(record, dict):
        raise ValueError(
            f"stream {spec.name!r}: expected a JSON object record, got {type(record).__name__}"
        )
    row: dict[str, Any] = {}
    for field in spec.schema:
        name = field.name
        if name == _EVENT_DATE:
            continue  # derived from updatedDate, which the schema must declare
        if name not in record:
            raise ValueError(
                f"stream {spec.name!r}: declared field {name!r} missing from the response; "
                "the source schema has drifted (field dropped or renamed?)"
            )
        value = _coerce(field, record[name], spec.name)
        row[name] = value
        if name == "updatedDate":
            if not isinstance(value, datetime):
                raise ValueError(
                    f"stream {spec.name!r}: field 'updatedDate' must parse to a datetime, "
                    f"got {type(value).__name__}"
                )
            row[_EVENT_DATE] = value.date()
    return row


def _coerce(field: pa.Field, value: Any, stream: str) -> Any:
    """Convert one JSON value to its declared Arrow type, or fail naming the field."""
    if value is None:
        return None
    field_type = field.type
    if pa.types.is_timestamp(field_type):
        if isinstance(value, str):
            try:
                value = datetime.fromisoformat(value.replace("Z", "+00:00"))
            except ValueError as exc:
                raise ValueError(
                    f"stream {stream!r}: field {field.name!r} has an unparseable "
                    f"timestamp {value!r}"
                ) from exc
        if not isinstance(value, datetime):
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} must be a datetime, "
                f"got {type(value).__name__}"
            )
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)
    if pa.types.is_date32(field_type):
        if isinstance(value, str):
            try:
                return date.fromisoformat(value)
            except ValueError as exc:
                raise ValueError(
                    f"stream {stream!r}: field {field.name!r} has an unparseable "
                    f"date {value!r}"
                ) from exc
        return value
    if pa.types.is_floating(field_type):
        try:
            return float(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} is not numeric: {value!r}"
            ) from exc
    return value


def _batch(rows: list[dict[str, Any]], spec: StreamSpec) -> pa.RecordBatch:
    ordered = sorted(rows, key=lambda row: (row["updatedDate"], row["id"] or ""))
    return pa.RecordBatch.from_pylist(ordered, schema=spec.schema)


def _send(
    transport: Transport,
    method: str,
    url: str,
    headers: Mapping[str, str],
    body: bytes | None,
    label: str,
) -> bytes:
    """One transport call with Zuora-aware error translation."""
    try:
        return transport(method, url, headers, body)
    except HTTPError as exc:
        detail = _error_detail(exc)
        message = f"{label} {url} failed with HTTP {exc.code} {exc.reason}"
        if detail:
            message = f"{message}: {detail}"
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
    """Zuora response reasons from an HTTPError body, else a truncated raw body."""
    fp = getattr(exc, "fp", None)
    raw = fp.read() if fp is not None else b""
    if not raw:
        return ""
    try:
        payload = json.loads(raw)
    except ValueError:
        payload = None
    if isinstance(payload, dict) and isinstance(payload.get("reasons"), list):
        messages = [
            reason.get("message", "") if isinstance(reason, dict) else str(reason)
            for reason in payload["reasons"]
        ]
        text = "; ".join(message for message in messages if message)
        if text:
            return text
    return raw.decode("utf-8", errors="replace")[:300]
