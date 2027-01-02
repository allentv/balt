"""Commercetools source connector: fixed-schema, window-bounded platform streams.

Extracts ``products``, ``orders``, and ``customers`` from the commercetools
platform APIs — ``GET https://api.{region}.commercetools.com/{projectKey}/<resource>``
— with a server-side ``where`` pre-filter on the immutable ``createdAt`` field,
an exact client-side half-open ``[start, end)`` re-check, ``limit``/``offset``
pagination sorted ``(createdAt, id)`` under ``withTotal=false``, and a midpoint
window split (never truncation) when a page would exceed the documented
10,000-offset ceiling. Rows materialize for the whole window before the first
batch and emit as deterministic 10,000-row batches sorted by ``(createdAt, id)``.

Authentication is OAuth 2.0 client credentials: one
``POST https://auth.{region}.commercetools.com/oauth/token`` per ``extract()``
call with HTTP Basic credentials and
``grant_type=client_credentials&scope=manage_project:{projectKey}``, sent as
``Authorization: Bearer`` on every data request. Configuration comes from
constructor arguments falling back to ``BALT_COMMERCETOOLS_PROJECT_KEY``,
``BALT_COMMERCETOOLS_REGION``, ``BALT_COMMERCETOOLS_CLIENT_ID``,
``BALT_COMMERCETOOLS_CLIENT_SECRET``, and optional ``BALT_COMMERCETOOLS_SCOPE``
— constructor values win; no credentials are ever hardcoded.

HTTP uses the standard library behind an injectable ``transport=`` seam (there
is no official commercetools Python SDK, so core stays pyarrow +
pydantic-settings with no new extra); tests swap in a canned fake instead of
touching the network. There is no in-process retry: rate limits surface as
actionable errors and the orchestrator owns backoff (reruns are idempotent).
"""

import base64
import json
import logging
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.commercetools.schemas import (
    CUSTOMERS_SPEC,
    ORDERS_SPEC,
    PRODUCTS_SPEC,
)
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "CommercetoolsAPIError",
    "CommercetoolsConnector",
    "CommercetoolsSettings",
    "CommercetoolsStream",
    "Transport",
]

_ENV_PREFIX = "BALT_COMMERCETOOLS_"
_PROJECT_KEY_ENV = _ENV_PREFIX + "PROJECT_KEY"
_REGION_ENV = _ENV_PREFIX + "REGION"
_CLIENT_ID_ENV = _ENV_PREFIX + "CLIENT_ID"
_CLIENT_SECRET_ENV = _ENV_PREFIX + "CLIENT_SECRET"
_SCOPE_ENV = _ENV_PREFIX + "SCOPE"

_PAGE_SIZE = 500  # documented maximum value of limit
_OFFSET_MAX = 10_000  # documented maximum value of offset
_MAX_SPLIT_DEPTH = 32
_BATCH_ROWS = 10_000
_EVENT_DATE = "event_date"

#: One HTTP round-trip: ``(method, url, headers, body) -> response bytes``.
#: Non-2xx responses raise ``urllib.error.HTTPError``; connection-level
#: failures raise ``urllib.error.URLError`` — the connector translates both.
Transport = Callable[[str, str, Mapping[str, str], bytes | None], bytes]


class CommercetoolsSettings(BaseSettings):
    """Environment configuration for the Commercetools connector.

    ``CommercetoolsSettings()`` reads the ``BALT_COMMERCETOOLS_*`` variables
    with no other arguments; the connector composes explicit constructor
    arguments on top (init values win over the environment). Every field
    description names its exact environment variable so the settings surface
    in IDEs.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    project_key: str = Field(
        min_length=1,
        description=(
            "commercetools project key (the path segment of every data request); "
            f"environment variable {_PROJECT_KEY_ENV}."
        ),
    )
    region: str = Field(
        min_length=1,
        description=(
            "commercetools region hosting the project, e.g. us-central1.gcp; hosts are "
            f"derived as https://api.<region>.commercetools.com/{{projectKey}} and "
            f"https://auth.<region>.commercetools.com/oauth/token; environment variable {_REGION_ENV}."
        ),
    )
    client_id: str = Field(
        min_length=1,
        description=(
            "OAuth2 client-credentials client id sent as HTTP Basic to "
            f"POST https://auth.<region>.commercetools.com/oauth/token; environment variable {_CLIENT_ID_ENV}."
        ),
    )
    client_secret: str = Field(
        min_length=1,
        description=(
            "OAuth2 client-credentials client secret sent as HTTP Basic to "
            f"POST https://auth.<region>.commercetools.com/oauth/token; environment variable {_CLIENT_SECRET_ENV}."
        ),
    )
    scope: str | None = Field(
        default=None,
        min_length=1,
        description=(
            "Optional OAuth2 scope overriding the default manage_project:<projectKey>; "
            f"environment variable {_SCOPE_ENV}."
        ),
    )


# Pydantic validation errors name fields; operators need the full variable.
_SETTING_HINTS = {
    "project_key": ("project key", "project_key", _PROJECT_KEY_ENV),
    "region": ("region", "region", _REGION_ENV),
    "client_id": ("client id", "client_id", _CLIENT_ID_ENV),
    "client_secret": ("client secret", "client_secret", _CLIENT_SECRET_ENV),
}


def _settings_error(exc: ValidationError) -> ValueError:
    problems = []
    for error in exc.errors():
        loc = error["loc"] or ("settings",)
        label, ctor, env_var = _SETTING_HINTS.get(
            str(loc[-1]), ("settings", "settings", str(loc[-1]))
        )
        problems.append(f"no Commercetools {label}: pass {ctor}=... to the constructor or set {env_var}")
    return ValueError("; ".join(problems))


class CommercetoolsAPIError(Exception):
    """A failed commercetools API response; carries status, endpoint, and body message."""


@dataclass(frozen=True, slots=True)
class CommercetoolsStream:
    """Binds a declared stream spec to its platform resource and column mapping.

    ``paths`` maps every declared column (except the derived ``event_date``)
    to its dotted source path in the response representation; ``lengths`` are
    columns computed as the length of the required array at their path;
    ``json_columns`` are ``LocalizedString`` columns serialized as canonical
    JSON (deterministic ``sort_keys`` / compact separators).
    """

    spec: StreamSpec
    resource: str
    paths: Mapping[str, str]
    lengths: frozenset[str] = frozenset()
    json_columns: frozenset[str] = frozenset()


_DEFAULT_STREAMS: tuple[CommercetoolsStream, ...] = (
    CommercetoolsStream(
        spec=PRODUCTS_SPEC,
        resource="products",
        paths={
            "id": "id",
            "version": "version",
            "created_at": "createdAt",
            "last_modified_at": "lastModifiedAt",
            "product_type_id": "productType.id",
            "name": "masterData.current.name",
            "slug": "masterData.current.slug",
            "published": "masterData.published",
            "has_staged_changes": "masterData.hasStagedChanges",
        },
        json_columns=frozenset({"name", "slug"}),
    ),
    CommercetoolsStream(
        spec=ORDERS_SPEC,
        resource="orders",
        paths={
            "id": "id",
            "version": "version",
            "created_at": "createdAt",
            "last_modified_at": "lastModifiedAt",
            "order_state": "orderState",
            "total_price_cent_amount": "totalPrice.centAmount",
            "total_price_currency": "totalPrice.currencyCode",
            "line_item_count": "lineItems",
        },
        lengths=frozenset({"line_item_count"}),
    ),
    CommercetoolsStream(
        spec=CUSTOMERS_SPEC,
        resource="customers",
        paths={
            "id": "id",
            "version": "version",
            "created_at": "createdAt",
            "last_modified_at": "lastModifiedAt",
            "email": "email",
            "is_email_verified": "isEmailVerified",
            "address_count": "addresses",
            "authentication_mode": "authenticationMode",
        },
        lengths=frozenset({"address_count"}),
    ),
)


class CommercetoolsConnector:
    """Extract window-bounded ``products``/``orders``/``customers`` from commercetools.

    Configuration resolves constructor-first (``project_key``, ``region``,
    ``client_id``, ``client_secret``, ``scope``) with a fallback to the
    ``BALT_COMMERCETOOLS_*`` environment variables; missing values raise
    naming the variable. ``transport=`` swaps the default stdlib HTTP
    implementation for a canned-response fake in tests.
    """

    name = "commercetools"

    def __init__(
        self,
        project_key: str | None = None,
        region: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
        scope: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._project_key = project_key
        self._region = region
        self._client_id = client_id
        self._client_secret = client_secret
        self._scope = scope
        self._transport: Transport = transport if transport is not None else _stdlib_transport
        self._by_name = {definition.spec.name: definition for definition in _DEFAULT_STREAMS}

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(definition.spec for definition in self._by_name.values())

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        project_key, region, client_id, client_secret, scope = self._config()
        token = _fetch_token(self._transport, client_id, client_secret, region, scope)
        start = window.start.astimezone(UTC)
        end = window.end.astimezone(UTC)
        headers = {"Accept": "application/json", "Authorization": f"Bearer {token}"}
        hint = (
            f"verify a read scope: view_products:{project_key}, view_orders:{project_key}, "
            f"view_customers:{project_key}, or manage_project:{project_key}"
        )
        # The whole window is fetched before the first batch is yielded: a
        # failed page raises here and can never emit partial results.
        rows = self._fetch_window(definition, project_key, region, headers, start, end, hint, depth=0)
        rows.sort(key=lambda row: (row["created_at"], row["id"] or ""))
        return _batches(rows, definition.spec)

    def _resolve(self, stream: str) -> CommercetoolsStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}") from None

    def _config(self) -> tuple[str, str, str, str, str]:
        # Explicit constructor arguments are init kwargs, which pydantic-settings
        # ranks above the environment; None means "not provided".
        overrides: dict[str, str] = {}
        for name, value in (
            ("project_key", self._project_key),
            ("region", self._region),
            ("client_id", self._client_id),
            ("client_secret", self._client_secret),
            ("scope", self._scope),
        ):
            if value is not None:
                overrides[name] = value
        try:
            settings = CommercetoolsSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        scope = settings.scope or f"manage_project:{settings.project_key}"
        return settings.project_key, settings.region, settings.client_id, settings.client_secret, scope

    def _fetch_window(
        self,
        definition: CommercetoolsStream,
        project_key: str,
        region: str,
        headers: Mapping[str, str],
        start: datetime,
        end: datetime,
        hint: str,
        *,
        depth: int,
    ) -> list[dict[str, Any]]:
        """Page through one time range, splitting it at the offset ceiling."""
        rows: list[dict[str, Any]] = []
        offset = 0
        while True:
            if offset > _OFFSET_MAX:
                return self._split_window(definition, project_key, region, headers, start, end, hint, depth=depth)
            url = _page_url(project_key, region, definition, start, end, offset)
            raw = _send(self._transport, "GET", url, headers, None, "commercetools request to", hint)
            records, page_rows = _parse_page(definition, raw, url, start, end)
            rows.extend(page_rows)
            if len(records) < _PAGE_SIZE:
                return rows  # short page: no further records to page through
            offset += _PAGE_SIZE

    def _split_window(
        self,
        definition: CommercetoolsStream,
        project_key: str,
        region: str,
        headers: Mapping[str, str],
        start: datetime,
        end: datetime,
        hint: str,
        *,
        depth: int,
    ) -> list[dict[str, Any]]:
        """Split the range at its midpoint and re-query each half from offset 0.

        Sub-windows are half-open and client-side filtering is exact, so each
        record lands in exactly one half; results merge in ``(createdAt, id)``
        order in ``extract``. Never truncates: an unsplittable window raises
        an actionable error naming the window.
        """
        if depth >= _MAX_SPLIT_DEPTH:
            raise CommercetoolsAPIError(
                f"commercetools offset ceiling {_OFFSET_MAX} reached at split depth {depth} for "
                f"window {start.isoformat()}..{end.isoformat()}; extract a smaller ExtractWindow"
            )
        mid = start + (end - start) / 2
        if mid <= start or mid >= end:
            raise CommercetoolsAPIError(
                f"commercetools offset ceiling {_OFFSET_MAX} reached for a window too small to "
                f"split: {start.isoformat()}..{end.isoformat()}; extract a smaller ExtractWindow"
            )
        left = self._fetch_window(definition, project_key, region, headers, start, mid, hint, depth=depth + 1)
        right = self._fetch_window(definition, project_key, region, headers, mid, end, hint, depth=depth + 1)
        return left + right


def _stdlib_transport(method: str, url: str, headers: Mapping[str, str], body: bytes | None) -> bytes:
    """Default transport: one HTTP round-trip via ``urllib`` (HTTPError/URLError propagate)."""
    request = urllib.request.Request(url, data=body, headers=dict(headers), method=method)
    with urllib.request.urlopen(request) as response:  # noqa: S310 - URL comes from connector config
        return response.read()


def _fetch_token(
    transport: Transport, client_id: str, client_secret: str, region: str, scope: str
) -> str:
    """POST the client-credentials grant once per extract(); return the bearer token."""
    url = f"https://auth.{region}.commercetools.com/oauth/token"
    body = urllib.parse.urlencode({"grant_type": "client_credentials", "scope": scope}).encode()
    credentials = base64.b64encode(f"{client_id}:{client_secret}".encode()).decode("ascii")
    headers = {
        "Accept": "application/json",
        "Authorization": f"Basic {credentials}",
        "Content-Type": "application/x-www-form-urlencoded",
    }
    raw = _send(transport, "POST", url, headers, body, "commercetools token request to", None)
    payload = _decode(raw, url, "commercetools token response")
    if isinstance(payload, dict):
        token = payload.get("access_token")
        if isinstance(token, str) and token:
            return token
    raise ValueError(
        f"commercetools token response from {url} does not carry a non-empty access_token "
        f"(got {type(payload).__name__})"
    )


def _page_url(
    project_key: str,
    region: str,
    definition: CommercetoolsStream,
    start: datetime,
    end: datetime,
    offset: int,
) -> str:
    """Build one page URL: strict millisecond pre-filter, compound sort, offset page.

    The ``where`` bounds use the documented strict ``>``/``<`` operators at
    millisecond precision (``start − 1ms`` floors, ``end`` ceils), so the
    pre-filter may over-include ≤ 1 ms per edge — the exact client-side
    ``[start, end)`` re-check decides membership.
    """
    where = (
        f'createdAt > "{_fmt_bound(start - timedelta(milliseconds=1))}" '
        f'and createdAt < "{_fmt_bound(_ceil_ms(end))}"'
    )
    query = urllib.parse.urlencode(
        {
            "where": [where],
            "sort": ["createdAt asc", "id asc"],
            "limit": str(_PAGE_SIZE),
            "offset": str(offset),
            "withTotal": "false",
        },
        doseq=True,
    )
    return f"https://api.{region}.commercetools.com/{project_key}/{definition.resource}?{query}"


def _fmt_bound(value: datetime) -> str:
    """ISO-8601 UTC instant at millisecond precision with a ``Z`` suffix."""
    return value.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _ceil_ms(value: datetime) -> datetime:
    """Round a UTC instant up to the next whole millisecond (a pre-filter bound)."""
    remainder = value.microsecond % 1000
    if remainder:
        value = value + timedelta(milliseconds=1) - timedelta(microseconds=remainder)
    return value


def _send(
    transport: Transport,
    method: str,
    url: str,
    headers: Mapping[str, str],
    body: bytes | None,
    label: str,
    scope_hint: str | None,
) -> bytes:
    """One transport call with commercetools-aware error translation (never retried)."""
    try:
        return transport(method, url, headers, body)
    except urllib.error.HTTPError as exc:
        detail = _error_detail(exc)
        message = f"{label} {url} failed with status {exc.code}"
        if detail:
            message = f"{message}: {detail}"
        if exc.code in (401, 403) and scope_hint is not None:
            raise PermissionError(f"{message}; {scope_hint}") from exc
        if exc.code == 429:
            retry_after = exc.headers.get("Retry-After") if exc.headers is not None else None
            if retry_after:
                message = f"{message} (Retry-After: {retry_after})"
            raise CommercetoolsAPIError(f"{message}; not retried in-process — rerun the same window") from exc
        raise CommercetoolsAPIError(message) from exc
    except urllib.error.URLError as exc:
        raise ConnectionError(f"{label} {url} could not be reached: {exc.reason}") from exc


def _error_detail(exc: urllib.error.HTTPError) -> str:
    """The error body's ``message`` and ``errors[].message`` entries, else a raw snippet."""
    try:
        raw = exc.read()
    except Exception:  # a drained/absent body still yields an actionable error
        return ""
    if not raw:
        return ""
    try:
        payload = json.loads(raw)
    except ValueError:
        payload = None
    parts: list[str] = []
    if isinstance(payload, dict):
        message = payload.get("message")
        if isinstance(message, str) and message:
            parts.append(message)
        errors = payload.get("errors")
        if isinstance(errors, list):
            for error in errors:
                if isinstance(error, dict):
                    nested = error.get("message")
                    if isinstance(nested, str) and nested:
                        parts.append(nested)
    if parts:
        return "; ".join(dict.fromkeys(parts))
    return raw.decode("utf-8", errors="replace")[:200]


def _decode(body: bytes, url: str, what: str) -> object:
    """Decode one JSON response body, failing naming what and where."""
    try:
        return json.loads(body)
    except ValueError as exc:
        raise ValueError(f"{what} from {url} is not valid JSON: {exc}") from exc


def _decode_records(body: bytes, url: str) -> list[dict[str, Any]]:
    """Decode one page body: a JSON object carrying a ``results`` list of objects."""
    payload = _decode(body, url, "commercetools response")
    if not isinstance(payload, dict):
        raise ValueError(f"commercetools response from {url} must be a JSON object, got {type(payload).__name__}")
    results = payload.get("results")
    if not isinstance(results, list):
        raise ValueError(f"commercetools response from {url} has no 'results' list")
    records: list[dict[str, Any]] = []
    for item in results:
        if not isinstance(item, dict):
            raise ValueError(
                f"commercetools response from {url} contains a non-object record entry ({type(item).__name__})"
            )
        records.append(cast(dict[str, Any], item))
    return records


def _parse_page(
    definition: CommercetoolsStream,
    body: bytes,
    url: str,
    start: datetime,
    end: datetime,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Decode one page: return ``(raw records, projected rows inside [start, end))``."""
    records = _decode_records(body, url)
    _require_declared_fields(definition, records, url)
    rows: list[dict[str, Any]] = []
    for record in records:
        when = _window_time(definition, record)
        if when is None or not (start <= when < end):
            continue  # exact half-open filtering, independent of API inclusiveness
        rows.append(_project(definition, record, when))
    return records, rows


def _require_declared_fields(definition: CommercetoolsStream, records: list[dict[str, Any]], url: str) -> None:
    """Raise before any batch if a declared column is absent from every record of a page.

    ``event_date`` is derived locally, so it is never expected from the source.
    """
    if not records:
        return
    for field in definition.spec.schema:
        if field.name == _EVENT_DATE:
            continue
        path = definition.paths[field.name]
        if all(_lookup(record, path) is _MISSING for record in records):
            raise ValueError(
                f"stream {definition.spec.name!r}: declared column {field.name!r} missing from "
                f"the commercetools response for {url}"
            )


def _window_time(definition: CommercetoolsStream, record: Mapping[str, Any]) -> datetime | None:
    """Parse the stream's window time field; null/absent excludes the record."""
    value = _lookup(record, definition.paths["created_at"])
    if value is _MISSING or value is None:
        return None  # SQL NULL semantics: never invent a window time
    return _parse_timestamp(value, definition.spec.name, "created_at")


def _parse_timestamp(value: Any, stream: str, column: str) -> datetime:
    """Parse an ISO-8601 value to a tz-aware UTC datetime, failing naming stream/column."""
    if not isinstance(value, str):
        raise ValueError(
            f"stream {stream!r}: field {column!r} must be an ISO-8601 string, got {type(value).__name__}"
        )
    text = value.strip()
    if text[-1:] in ("Z", "z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(f"stream {stream!r}: field {column!r} is not a valid ISO-8601 timestamp: {value!r}") from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _project(definition: CommercetoolsStream, record: Mapping[str, Any], when: datetime) -> dict[str, Any]:
    """Project one record onto exactly the declared columns (undeclared fields dropped)."""
    spec = definition.spec
    row: dict[str, Any] = {}
    for field in spec.schema:
        name = field.name
        if name == _EVENT_DATE:
            row[name] = when.date()  # derived UTC partition column
        elif name == "created_at":
            row[name] = when
        else:
            value = _lookup(record, definition.paths[name])
            if value is _MISSING or value is None:
                # Record-level sparsity ≡ SQL NULL (the page-level presence
                # check above already rejected columns missing from *every*
                # record of the page).
                row[name] = None
            elif name in definition.lengths:
                row[name] = _length_of(value, spec.name, name)
            elif name in definition.json_columns:
                row[name] = json.dumps(value, sort_keys=True, separators=(",", ":"))
            else:
                row[name] = _coerce(field, value, spec.name)
    return row


def _length_of(value: Any, stream: str, column: str) -> int:
    """Take the length of a required array column, failing naming stream/column."""
    if not isinstance(value, list):
        raise ValueError(
            f"stream {stream!r}: column {column!r} must be a list to take its length, got {type(value).__name__}"
        )
    return len(value)


def _coerce(field: pa.Field, value: Any, stream: str) -> Any:
    """Convert one JSON value to its declared Arrow type, or fail naming the field."""
    if value is None:
        return None
    field_type = field.type
    if pa.types.is_timestamp(field_type):
        return _parse_timestamp(value, stream, field.name)
    if pa.types.is_boolean(field_type):
        if not isinstance(value, bool):
            raise ValueError(f"stream {stream!r}: field {field.name!r} must be a boolean, got {type(value).__name__}")
        return value
    if pa.types.is_integer(field_type):
        if not isinstance(value, int) or isinstance(value, bool):
            raise ValueError(f"stream {stream!r}: field {field.name!r} must be an integer, got {type(value).__name__}")
        return value
    if pa.types.is_string(field_type):
        if not isinstance(value, str):
            raise ValueError(f"stream {stream!r}: field {field.name!r} must be a string, got {type(value).__name__}")
        return value
    return value


class _Missing:
    """Sentinel for an absent JSON key (distinct from an explicit ``null``)."""

    def __repr__(self) -> str:
        return "<missing>"


_MISSING = _Missing()


def _lookup(record: Any, path: str) -> Any:
    """Resolve a dotted path in one record; return ``_MISSING`` when a key is absent.

    A null ancestor (e.g. ``"masterData": null``) resolves to ``None`` — the
    field is present as null, not absent, so record-level nullability never
    counts as schema drift.
    """
    node = record
    for part in path.split("."):
        if node is None:
            return None
        if not isinstance(node, dict) or part not in node:
            return _MISSING
        node = node[part]
    return node


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> Iterator[pa.RecordBatch]:
    for offset in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=spec.schema)
