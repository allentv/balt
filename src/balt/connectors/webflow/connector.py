"""Webflow source connector: window-bounded sites, collections, and CMS items over HTTP.

Reads three read-only streams from the Webflow Data API v2:

``GET https://api.webflow.com/v2/sites`` — every site the token can access,
``GET https://api.webflow.com/v2/sites/{site_id}/collections`` — the configured
site's collections, and
``GET https://api.webflow.com/v2/collections/{collection_id}/items`` — every
collection of the configured site, paged with ``offset``/``limit`` (max 100).

API versioning is pinned through the URI namespace: every request targets a
``/v2/`` path (never ``/beta/``) with ``Accept: application/json``; the retired
v1 ``accept-version``/``api_version`` request headers are never sent. An exact
client-side ``[start, end)`` filter on each row's ``last_updated`` keeps the
half-open window semantics exact (the item endpoint's date filters have no
documented range semantics, so bounds are enforced client-side).

Authentication is a Webflow API token sent as ``Authorization: Bearer
<access_token>``. Configuration comes from constructor arguments falling back
to the ``BALT_WEBFLOW_ACCESS_TOKEN`` and ``BALT_WEBFLOW_SITE_ID`` environment
variables; no credentials are ever hardcoded.

HTTP uses the standard library; environment configuration loads through a
``pydantic-settings`` ``BaseSettings`` class (``WebflowSettings``) whose field
descriptions name each variable, so ``WebflowSettings()`` loads directly from
the environment. Tests inject a fake through the ``transport=`` constructor
seam instead of touching the network.
"""

import json
import logging
from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, datetime
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.webflow.schemas import COLLECTIONS_SPEC, ITEMS_SPEC, SITES_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "Transport",
    "WebflowConnector",
    "WebflowSettings",
]

_ACCESS_TOKEN_ENV = "BALT_WEBFLOW_ACCESS_TOKEN"
_SITE_ID_ENV = "BALT_WEBFLOW_SITE_ID"
_ENDPOINT = "https://api.webflow.com"
_PAGE_SIZE = 100
_BATCH_ROWS = 10_000
_EVENT_DATE = "event_date"

Transport = Callable[[str, Mapping[str, str]], tuple[int, bytes]]
"""Performs one GET ``url`` with ``headers`` and returns ``(status, raw body)``.

Connection-level failures raise ``urllib.error.URLError``; non-2xx statuses
come back as status codes so failures surface with status, endpoint, and body
snippet regardless of the exact error envelope.
"""


class WebflowSettings(BaseSettings):
    """Webflow credentials loaded from the ``BALT_WEBFLOW_*`` environment.

    ``WebflowSettings()`` reads the environment with no other arguments;
    the connector composes explicit constructor arguments on top (init values
    win over the environment). Every field description names its exact
    environment variable so the settings surface in IDEs.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_WEBFLOW_")

    access_token: str = Field(
        min_length=1,
        description=(
            "Webflow Data API token sent as 'Authorization: Bearer <token>' on "
            f"every request; environment variable {_ACCESS_TOKEN_ENV}."
        ),
    )
    site_id: str = Field(
        min_length=1,
        description=(
            "Site whose collections and CMS items the 'collections' and 'items' "
            f"streams read; environment variable {_SITE_ID_ENV}."
        ),
    )


# Pydantic validation errors name fields; operators need the full variable.
_SETTING_HINTS = {
    "access_token": ("access token", "access_token", _ACCESS_TOKEN_ENV),
    "site_id": ("site id", "site_id", _SITE_ID_ENV),
}


def _settings_error(exc: ValidationError) -> ValueError:
    problems = []
    for error in exc.errors():
        loc = error["loc"] or ("settings",)
        label, ctor, env_var = _SETTING_HINTS.get(
            str(loc[-1]), ("settings", "settings", str(loc[-1]))
        )
        problems.append(
            f"no Webflow {label}: pass {ctor}=... to the constructor or set {env_var}"
        )
    return ValueError("; ".join(problems))


def _stdlib_transport(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
    """Default transport: one stdlib GET returning ``(status, body)``."""
    request = Request(url, headers=dict(headers), method="GET")
    try:
        with urlopen(request, timeout=30) as response:  # noqa: S310 - URL from connector config
            return response.status, response.read()
    except HTTPError as exc:
        return exc.code, exc.read()


_STREAMS: tuple[StreamSpec, ...] = (SITES_SPEC, COLLECTIONS_SPEC, ITEMS_SPEC)
_BY_NAME: dict[str, StreamSpec] = {spec.name: spec for spec in _STREAMS}


class WebflowConnector:
    """Extract window-bounded Webflow sites, collections, and CMS items.

    Three fixed streams are declared up front (``sites``, ``collections``,
    ``items``). Credentials come from constructor arguments, falling back to
    the ``BALT_WEBFLOW_*`` environment variables, and are resolved when
    ``extract()`` is called.
    """

    name = "webflow"

    def __init__(
        self,
        access_token: str | None = None,
        site_id: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._access_token = access_token
        self._site_id = site_id
        self._transport = transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return _STREAMS

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        token, site_id = self._config()
        transport = _stdlib_transport if self._transport is None else self._transport
        headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
        # The whole window is buffered before the first batch: a failed page or
        # a drifted row raises here and can never emit partial results.
        if spec is SITES_SPEC:
            rows = _fetch_sites(transport, headers, spec, window)
            rows.sort(key=lambda row: row["id"])
        elif spec is COLLECTIONS_SPEC:
            rows = _fetch_collections(transport, headers, site_id, spec, window)
            rows.sort(key=lambda row: row["id"])
        else:
            rows = _fetch_items(transport, headers, site_id, spec, window)
            rows.sort(key=lambda row: (row["collection_id"], row["id"]))
        return iter(_batches(rows, spec))

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return _BY_NAME[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; declared streams: {sorted(_BY_NAME)}"
            ) from None

    def _config(self) -> tuple[str, str]:
        # Explicit constructor arguments are init kwargs, which pydantic-settings
        # ranks above the environment; None means "not provided".
        overrides = {
            name: value
            for name, value in (
                ("access_token", self._access_token),
                ("site_id", self._site_id),
            )
            if value is not None
        }
        try:
            settings = WebflowSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.access_token, settings.site_id


# Declared column -> source key in the JSON envelope. Columns the connector
# stamps itself (site_id, collection_id) resolve from the context mapping
# before the source keys are consulted.
_SITE_KEYS = {
    "id": "id",
    "display_name": "displayName",
    "short_name": "shortName",
    "workspace_id": "workspaceId",
    "time_zone": "timeZone",
    "created_on": "createdOn",
    "last_updated": "lastUpdated",
    "last_published": "lastPublished",
}
_COLLECTION_KEYS = {
    "id": "id",
    "site_id": "site_id",  # stamped from configuration, never read from the body
    "display_name": "displayName",
    "singular_name": "singularName",
    "slug": "slug",
    "created_on": "createdOn",
    "last_updated": "lastUpdated",
    "fields": "fields",
}
_ITEM_KEYS = {
    "id": "id",
    "collection_id": "collection_id",  # stamped from the enumerating read
    "cms_locale_id": "cmsLocaleId",
    "name": "name",  # promoted from fieldData before projection
    "slug": "slug",
    "created_on": "createdOn",
    "last_updated": "lastUpdated",
    "last_published": "lastPublished",
    "is_draft": "isDraft",
    "is_archived": "isArchived",
    "field_data": "field_data",  # rendered from fieldData before projection
}
_SITE_NULLABLE = frozenset({"time_zone", "last_published"})
_ITEM_NULLABLE = frozenset({"cms_locale_id", "last_published"})
# collections' field definitions are optional; absent -> an empty JSON list.
_COLLECTION_DEFAULTS = {"fields": "[]"}
_COMPACT_JSON = {"sort_keys": True, "separators": (",", ":")}


def _fetch_sites(
    transport: Transport,
    headers: Mapping[str, str],
    spec: StreamSpec,
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    """Read ``GET /v2/sites`` and keep the rows inside the half-open window."""
    url = f"{_ENDPOINT}/v2/sites"
    rows = []
    for record in _fetch_list(transport, url, headers, "sites"):
        row = _project(record, spec, _SITE_KEYS, nullable=_SITE_NULLABLE)
        if window.start <= row["last_updated"] < window.end:
            rows.append(row)
    return rows


def _fetch_collections(
    transport: Transport,
    headers: Mapping[str, str],
    site_id: str,
    spec: StreamSpec,
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    """Read ``GET /v2/sites/{site_id}/collections`` for the configured site."""
    url = f"{_ENDPOINT}/v2/sites/{site_id}/collections"
    rows = []
    for record in _fetch_list(transport, url, headers, "collections"):
        row = _project(
            record,
            spec,
            _COLLECTION_KEYS,
            defaults=_COLLECTION_DEFAULTS,
            context={"site_id": site_id},
        )
        if window.start <= row["last_updated"] < window.end:
            rows.append(row)
    return rows


def _fetch_items(
    transport: Transport,
    headers: Mapping[str, str],
    site_id: str,
    spec: StreamSpec,
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    """Read items from every collection of the configured site, fully paged."""
    collections_url = f"{_ENDPOINT}/v2/sites/{site_id}/collections"
    rows = []
    for record in _fetch_list(transport, collections_url, headers, "collections"):
        collection_id = _collection_id(record, spec)
        rows.extend(
            _fetch_collection_items(transport, headers, spec, window, collection_id)
        )
    return rows


def _collection_id(record: object, spec: StreamSpec) -> str:
    """Read the collection id that scopes an items read."""
    if not isinstance(record, dict):
        raise ValueError(
            f"stream {spec.name!r}: expected a JSON object collection row, "
            f"got {type(record).__name__}"
        )
    collection_id = record.get("id")
    if not isinstance(collection_id, str) or not collection_id:
        raise ValueError(
            f"stream {spec.name!r}: collection row has no usable 'id'; "
            "cannot read its items"
        )
    return collection_id


def _fetch_collection_items(
    transport: Transport,
    headers: Mapping[str, str],
    spec: StreamSpec,
    window: ExtractWindow,
    collection_id: str,
) -> list[dict[str, Any]]:
    """Page one collection with ``offset``/``limit`` until every item is read."""
    rows = []
    offset = 0
    while True:
        url = (
            f"{_ENDPOINT}/v2/collections/{collection_id}/items?"
            f"{urlencode({'offset': offset, 'limit': _PAGE_SIZE})}"
        )
        payload = _fetch_payload(transport, url, headers)
        items = payload.get("items")
        pagination = payload.get("pagination")
        if not isinstance(items, list) or not isinstance(pagination, dict):
            raise ValueError(
                f"webflow response from {url} is not the expected JSON object "
                "with 'items' and 'pagination'"
            )
        total = pagination.get("total")
        if not isinstance(total, int):
            raise ValueError(
                f"webflow response from {url} has no numeric 'pagination.total' "
                f"(got {type(total).__name__})"
            )
        for record in items:
            row = _project_item(record, spec, collection_id)
            if window.start <= row["last_updated"] < window.end:
                rows.append(row)
        offset += len(items)
        # Page completion is judged from records fetched vs total (the
        # response's `limit` echoes the request); an empty page only ends a
        # race where the collection shrank mid-extract.
        if offset >= total or not items:
            return rows


def _fetch_payload(
    transport: Transport, url: str, headers: Mapping[str, str]
) -> dict[str, Any]:
    """GET one URL and return its JSON object payload, or raise actionably."""
    try:
        status, body = transport(url, headers)
    except URLError as exc:
        raise ConnectionError(
            f"webflow request to {url} could not be reached: {exc.reason}"
        ) from exc
    try:
        payload = json.loads(body)
    except ValueError as exc:
        if not 200 <= status < 300:
            raise _http_error(status, url, body) from exc
        raise ValueError(f"webflow response from {url} is not valid JSON: {exc}") from exc
    if not 200 <= status < 300:
        raise _http_error(status, url, body)
    if not isinstance(payload, dict):
        raise ValueError(
            f"webflow response from {url} is not the expected JSON object "
            f"(got {type(payload).__name__})"
        )
    return payload


def _fetch_list(
    transport: Transport, url: str, headers: Mapping[str, str], key: str
) -> list[Any]:
    """GET one envelope URL and return its ``<key>`` list."""
    records = _fetch_payload(transport, url, headers).get(key)
    if not isinstance(records, list):
        raise ValueError(
            f"webflow response from {url} is not the expected JSON object "
            f"with a {key!r} list"
        )
    return records


def _http_error(status: int, url: str, body: bytes) -> Exception:
    """HTTP-level failure with status, endpoint, and a body snippet."""
    snippet = " ".join(body.decode("utf-8", errors="replace").split())[:200]
    message = f"webflow request to {url} failed with HTTP {status}"
    if snippet:
        message = f"{message}: {snippet}"
    if status in (401, 403):
        return PermissionError(message)
    return RuntimeError(message)


def _project(
    record: object,
    spec: StreamSpec,
    source_keys: Mapping[str, str],
    *,
    nullable: frozenset[str] = frozenset(),
    defaults: Mapping[str, Any] | None = None,
    context: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Project one envelope row onto exactly ``spec.schema`` (spec-driven)."""
    if not isinstance(record, dict):
        raise ValueError(
            f"stream {spec.name!r}: expected a JSON object row, "
            f"got {type(record).__name__}"
        )
    row: dict[str, Any] = {}
    for column in spec.schema:
        name = column.name
        if name == _EVENT_DATE:
            continue  # derived from last_updated, which the schema must declare
        if context is not None and name in context:
            row[name] = context[name]
            continue
        key = source_keys[name]
        if key not in record or record[key] is None:
            if defaults is not None and name in defaults:
                row[name] = defaults[name]
                continue
            if name in nullable:
                row[name] = None
                continue
            raise ValueError(
                f"stream {spec.name!r}: declared field {name!r} missing from the "
                "response; the source schema has drifted (field dropped or renamed?)"
            )
        if defaults is not None and name in defaults:
            # JSON-valued columns render as one compact, rerun-stable string.
            row[name] = json.dumps(record[key], **_COMPACT_JSON)
            continue
        row[name] = _coerce(record[key], column, spec)
    row[_EVENT_DATE] = row["last_updated"].date()
    return row


def _project_item(record: object, spec: StreamSpec, collection_id: str) -> dict[str, Any]:
    """Project one CMS item: promote name/slug, compact-JSON the whole fieldData."""
    if not isinstance(record, dict):
        raise ValueError(
            f"stream {spec.name!r}: expected a JSON object item row, "
            f"got {type(record).__name__}"
        )
    field_data = record.get("fieldData")
    if not isinstance(field_data, dict):
        raise ValueError(
            f"stream {spec.name!r}: item {record.get('id')!r} has no object "
            f"'fieldData' payload (got {type(field_data).__name__}); "
            "cannot project 'field_data'"
        )
    working = dict(record)
    working.update(
        {key: field_data[key] for key in ("name", "slug") if key in field_data}
    )
    working["field_data"] = json.dumps(field_data, **_COMPACT_JSON)
    return _project(
        working, spec, _ITEM_KEYS, nullable=_ITEM_NULLABLE, context={"collection_id": collection_id}
    )


def _coerce(value: Any, column: pa.Field, spec: StreamSpec) -> Any:
    """Convert one JSON value to its declared Arrow type, or fail naming the field."""
    if pa.types.is_timestamp(column.type):
        if not isinstance(value, str):
            raise ValueError(
                f"stream {spec.name!r}: field {column.name!r} must be a date string, "
                f"got {type(value).__name__}"
            )
        try:
            parsed = datetime.fromisoformat(value.strip())
        except ValueError as exc:
            raise ValueError(
                f"stream {spec.name!r}: field {column.name!r} has an unparseable "
                f"timestamp {value!r}"
            ) from exc
        if parsed.tzinfo is None:
            raise ValueError(
                f"stream {spec.name!r}: field {column.name!r} timestamp {value!r} "
                "carries no timezone offset"
            )
        return parsed.astimezone(UTC)
    return value


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> list[pa.RecordBatch]:
    """Flush sorted rows in fixed-size batches matching ``spec.schema``."""
    return [
        pa.RecordBatch.from_pylist(rows[start : start + _BATCH_ROWS], schema=spec.schema)
        for start in range(0, len(rows), _BATCH_ROWS)
    ]
