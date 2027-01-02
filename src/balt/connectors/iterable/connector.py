"""Iterable source connector: window-bounded campaigns and catalog items.

Extracts fixed-schema streams from Iterable's REST API:

* ``campaigns`` — ``GET {base_url}/api/campaigns`` with ``page``,
  ``pageSize=1000`` and ``sort=+createdAt`` (ascending), following
  ``nextPageUrl`` verbatim until the API reports no further page, and
  stopping paging at the first page whose earliest ``createdAt`` is at or
  after ``window.end`` (the client-side half-open filter keeps rows correct
  even if the server ever ignored the sort).
* ``catalog_items`` — ``GET {base_url}/api/catalogs/{catalogName}/items``
  with ``page``/``pageSize`` pagination over a caller-bound catalog
  (``catalogs={"<stream-name>": "<catalog-name>"}``), full-scanned and
  filtered client-side on ``lastModified`` because the endpoint exposes no
  time filter.

Authentication is the ``Api-Key`` header on every request. The key comes
from ``api_key`` or ``BALT_ITERABLE_API_KEY``; the base URL from
``base_url`` or ``BALT_ITERABLE_BASE_URL`` (default
``https://api.iterable.com``; EU projects use
``https://api.eu.iterable.com``). Each setting is also a constructor
argument that overrides the environment, loaded through the
``IterableSettings`` class (``pydantic-settings``), whose field descriptions
name the exact variables. HTTP comes from the standard library behind an
injectable ``transport=`` seam, so core stays pyarrow-only and tests never
touch the network.

Window bounds derive solely from the ``ExtractWindow`` (never the wall
clock). Every parsed window timestamp (``createdAt``/``lastModified``, epoch
milliseconds) is re-checked against the half-open ``[start, end)`` interval
during row construction, so boundary decisions belong to the connector, not
the API. Projection is spec-driven: undeclared response fields are dropped,
and a declared field missing from a successful response raises before any
batch is emitted. Rows are ordered by ``(created_at, id)`` for campaigns
and ``item_id`` for catalog items, then batched at 10,000 rows, so
re-extracting an unchanged window is deterministic. Non-2xx responses raise
``IterableAPIError`` with status, endpoint, and the API's ``code``/``msg``;
malformed payloads raise ``ValueError``; transport failures become a chained
``ConnectionError("iterable connection failed: ...")``.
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

from balt.connectors.iterable.schemas import CAMPAIGNS_SPEC, catalog_items_spec
from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["IterableAPIError", "IterableConnector", "IterableSettings", "Transport", "TransportResponse"]

_BASE_URL_ENV = "BALT_ITERABLE_BASE_URL"
_API_KEY_ENV = "BALT_ITERABLE_API_KEY"
_DEFAULT_BASE_URL = "https://api.iterable.com"
_CAMPAIGNS_PATH = "/api/campaigns"
_PAGE_SIZE = 1000
# Mirrors _BATCH_ROWS in the postgres connector.
_BATCH_ROWS = 10_000
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_CAMPAIGNS_LIST = "campaigns"
_ITEMS_LIST = "catalogItemsWithProperties"
_MISSING = object()


class IterableSettings(BaseSettings):
    """Environment configuration for the Iterable connector, loadable via ``IterableSettings()``.

    Every field description names its ``BALT_ITERABLE_*`` environment variable so
    the class surfaces the exact variable in IDEs; explicit ``IterableConnector``
    constructor arguments take precedence over these environment values.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_ITERABLE_")

    api_key: str = Field(
        description=(
            "Iterable API key sent in the 'Api-Key' header on every request "
            f"(environment variable: {_API_KEY_ENV})."
        )
    )
    base_url: str = Field(
        default=_DEFAULT_BASE_URL,
        description=(
            "Iterable API base URL, e.g. https://api.iterable.com (USDC) or "
            f"https://api.eu.iterable.com (EDC) (environment variable: {_BASE_URL_ENV})."
        ),
    )


_ENV_VARS = {
    "api_key": _API_KEY_ENV,
    "base_url": _BASE_URL_ENV,
}


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """One HTTP response surfaced by a transport: status, body text, and headers."""

    status: int
    body: str
    headers: Mapping[str, str] = field(default_factory=dict)


#: One synchronous HTTP call: ``(url, headers) -> response``.
Transport = Callable[[str, Mapping[str, str]], TransportResponse]


class IterableAPIError(Exception):
    """A non-2xx Iterable API response: HTTP status, endpoint, and API detail."""

    def __init__(self, status: int, endpoint: str, detail: str) -> None:
        super().__init__(f"iterable request failed: HTTP {status} from {endpoint}; {detail}")
        self.status = status
        self.endpoint = endpoint


#: Declared column -> Iterable source field, per stream (buildkite precedent).
_CAMPAIGNS_FIELDS: dict[str, str] = {
    "id": "id",
    "name": "name",
    "type": "type",
    "campaign_state": "campaignState",
    "message_medium": "messageMedium",
    "template_id": "templateId",
    "created_at": "createdAt",
    "updated_at": "updatedAt",
    "start_at": "startAt",
    "ended_at": "endedAt",
    "send_size": "sendSize",
    "labels": "labels",
}

_CATALOG_FIELDS: dict[str, str] = {
    "catalog_name": "catalogName",
    "item_id": "itemId",
    "last_modified": "lastModified",
    "value": "value",
}

#: String columns rendered as compact JSON when the source value is structured.
_JSON_COLUMNS = frozenset({"labels", "value"})


class IterableConnector:
    """Extract window-bounded campaign and catalog-item streams from Iterable.

    The ``campaigns`` stream is fixed; each entry of
    ``catalogs={"<stream-name>": "<catalog-name>"}`` declares one
    ``catalog_items`` stream bound to that catalog (stream names double as
    dataset names, so callers choose readable ones). Configuration comes from
    ``api_key``/``base_url`` falling back to the ``BALT_ITERABLE_*``
    environment variables; ``transport`` swaps the stdlib HTTP call for a
    test double.
    """

    name = "iterable"

    def __init__(
        self,
        api_key: str | None = None,
        base_url: str | None = None,
        *,
        catalogs: Mapping[str, str] | None = None,
        transport: Transport | None = None,
    ) -> None:
        self._api_key = api_key
        self._base_url = base_url
        self._transport: Transport = transport if transport is not None else _stdlib_transport
        bindings = dict(catalogs or {})
        if CAMPAIGNS_SPEC.name in bindings:
            raise ValueError(
                f"stream {CAMPAIGNS_SPEC.name!r} is fixed; bind catalogs to other stream names"
            )
        self._bindings = bindings
        self._specs: dict[str, StreamSpec] = {
            stream: catalog_items_spec(stream) for stream in bindings
        }

    def streams(self) -> tuple[StreamSpec, ...]:
        return (CAMPAIGNS_SPEC, *self._specs.values())

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        catalog_name: str | None
        if stream == CAMPAIGNS_SPEC.name:
            spec, catalog_name = CAMPAIGNS_SPEC, None
        elif stream in self._specs:
            spec, catalog_name = self._specs[stream], self._bindings[stream]
        else:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: "
                f"{sorted({CAMPAIGNS_SPEC.name, *self._specs})}"
            )
        base_url, api_key = self._config()
        headers = {"Api-Key": api_key, "Accept": "application/json"}
        return self._extract(spec, catalog_name, base_url, headers, window)

    def _config(self) -> tuple[str, str]:
        # Explicit constructor arguments win over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        overrides = {
            name: value
            for name, value in (("api_key", self._api_key), ("base_url", self._base_url))
            if value is not None
        }
        try:
            settings = IterableSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.base_url, settings.api_key

    def _extract(
        self,
        spec: StreamSpec,
        catalog_name: str | None,
        base_url: str,
        headers: dict[str, str],
        window: ExtractWindow,
    ) -> Iterator[pa.RecordBatch]:
        base = base_url.rstrip("/")
        campaigns = catalog_name is None
        list_key = _CAMPAIGNS_LIST if campaigns else _ITEMS_LIST
        end_ms = _epoch_ms(window.end)
        if catalog_name is None:
            url: str | None = _campaigns_url(base, 1)
        else:
            url = _items_url(base, catalog_name, 1)
        page = 1
        rows: list[dict[str, Any]] = []
        while url is not None:
            payload = self._fetch(url, headers, list_key, spec)
            records = payload[list_key]
            if catalog_name is None:
                rows.extend(_page_rows(spec, records, _CAMPAIGNS_FIELDS, "created_at", window))
                # The ascending createdAt sort makes the earliest record of a
                # page a floor for every later page: once it reaches
                # window.end, no later page can hold in-window records.
                earliest = _earliest_epoch_ms(records, "createdAt")
                if earliest is not None and earliest >= end_ms:
                    break
                next_url = payload.get("nextPageUrl")
                url = next_url if isinstance(next_url, str) and next_url else None
            else:
                rows.extend(_page_rows(spec, records, _CATALOG_FIELDS, "last_modified", window))
                if len(records) < _PAGE_SIZE:  # short/empty page: catalog exhausted
                    break
                page += 1
                url = _items_url(base, catalog_name, page)
        # Page arrival order is not contractual: collect everything first,
        # then order and batch so reruns of an unchanged window are identical.
        if campaigns:
            rows.sort(key=lambda row: (row["created_at"], row["id"]))
        else:
            rows.sort(key=lambda row: row["item_id"])
        for offset in range(0, len(rows), _BATCH_ROWS):
            yield pa.RecordBatch.from_pylist(
                rows[offset : offset + _BATCH_ROWS], schema=spec.schema
            )

    def _fetch(
        self, url: str, headers: dict[str, str], list_key: str, spec: StreamSpec
    ) -> dict[str, Any]:
        """Return one decoded page, raising on transport, HTTP, or payload failure."""
        try:
            response = self._transport(url, dict(headers))
        except urllib.error.URLError as exc:
            raise ConnectionError(f"iterable connection failed: {exc}") from exc
        if not 200 <= response.status < 300:
            raise IterableAPIError(response.status, url, _error_context(response.body))
        try:
            payload = json.loads(response.body)
        except json.JSONDecodeError as exc:
            raise ValueError(f"iterable returned malformed JSON from {url}: {exc}") from exc
        if (
            not isinstance(payload, dict)
            or not isinstance(payload.get(list_key), list)
            or not all(isinstance(record, dict) for record in payload[list_key])
        ):
            raise ValueError(
                f"iterable response from {url} is not the expected JSON object "
                f"with a {list_key!r} list (stream {spec.name!r})"
            )
        return payload


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_ITERABLE_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field] for field in missing if field in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid Iterable configuration: {exc}")
    if len(variables) == 1:
        missing_field = next(name for name in missing if name in _ENV_VARS)
        override = f"pass {missing_field}=... to the constructor or "
    else:
        override = "pass api_key=/base_url= to the constructor or "
    return ValueError(f"no Iterable configuration: {override}set {', '.join(variables)}")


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


def _campaigns_url(base: str, page: int) -> str:
    """First campaigns request: ascending createdAt sort is part of the contract."""
    params = {"page": page, "pageSize": _PAGE_SIZE, "sort": "+createdAt"}
    return f"{base}{_CAMPAIGNS_PATH}?{urllib.parse.urlencode(params)}"


def _items_url(base: str, catalog_name: str, page: int) -> str:
    quoted = urllib.parse.quote(catalog_name, safe="")
    params = {"page": page, "pageSize": _PAGE_SIZE}
    return f"{base}/api/catalogs/{quoted}/items?{urllib.parse.urlencode(params)}"


def _epoch_ms(moment: datetime) -> int:
    """Exact epoch milliseconds of a tz-aware datetime (no float rounding)."""
    return (moment - _EPOCH) // timedelta(milliseconds=1)


def _earliest_epoch_ms(records: list[Any], key: str) -> int | None:
    """Smallest integer ``key`` across a page; ``None`` when none is usable."""
    values: list[int] = []
    for record in records:
        value = record.get(key) if isinstance(record, dict) else None
        if isinstance(value, int) and not isinstance(value, bool):
            values.append(value)
    return min(values) if values else None


def _error_context(body: str) -> str:
    """The response's ``code``/``msg`` context, falling back to a body snippet."""
    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        payload = None
    parts: list[str] = []
    if isinstance(payload, dict):
        code = payload.get("code")
        msg = payload.get("msg")
        if code:
            parts.append(f"code: {code}")
        if msg:
            parts.append(f"msg: {msg}")
    if not parts:
        snippet = " ".join(body.split())[:200]
        if snippet:
            parts.append(snippet)
    return "; ".join(parts)


def _page_rows(
    spec: StreamSpec,
    records: list[Any],
    fields: dict[str, str],
    window_column: str,
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    """Project one page to declared rows with an exact ``[start, end)`` filter."""
    for column, key in fields.items():
        if records and all(key not in record for record in records):
            raise ValueError(
                f"stream {spec.name!r}: declared field {column!r} is missing from the "
                f"Iterable response (dropped or renamed?)"
            )
    rows: list[dict[str, Any]] = []
    for record in records:
        row: dict[str, Any] = {}
        for column, key in fields.items():
            value = record.get(key, _MISSING)
            if value is _MISSING or value is None:
                row[column] = None
            elif isinstance(spec.schema.field(column).type, pa.TimestampType):
                row[column] = _parse_epoch_ms(value, spec.name, column)
            elif spec.schema.field(column).type == pa.int64():
                if isinstance(value, bool) or not isinstance(value, int):
                    raise ValueError(
                        f"stream {spec.name!r}: field {column!r} expected an integer, "
                        f"got {type(value).__name__}"
                    )
                row[column] = value
            elif column in _JSON_COLUMNS:
                row[column] = (
                    value if isinstance(value, str) else json.dumps(value, separators=(",", ":"))
                )
            elif isinstance(value, str):
                row[column] = value
            else:
                raise ValueError(
                    f"stream {spec.name!r}: field {column!r} expected a string, "
                    f"got {type(value).__name__}"
                )
        moment = row[window_column]
        if moment is None or not (window.start <= moment < window.end):
            continue
        row["event_date"] = moment.date()
        rows.append(row)
    return rows


def _parse_epoch_ms(value: Any, stream: str, column: str) -> datetime:
    """Parse an Iterable epoch-millisecond integer to a tz-aware UTC datetime."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(
            f"stream {stream!r}: field {column!r} expected epoch milliseconds, "
            f"got {type(value).__name__}"
        )
    return _EPOCH + timedelta(milliseconds=value)
