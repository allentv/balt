"""Fixed stream declarations for the Kisi connector.

Schemas are declared here, never introspected from the API: every field is
explicit, every timestamp uses ``tz="UTC"``, and each stream derives
``event_date`` (the UTC date of ``created_at``) so writers can partition on
it. Column sets come from the official Kisi OpenAPI document
(https://api.kisi.io/docs): ``required`` arrays of the ``Group``, ``User``,
``Lock``, and ``Event`` schemas, minus deprecated fields (``members_count``),
arbitrary object maps (``metadata``, ``details``, ``via``), and nested
``place`` objects whose top-level ``place_id`` is declared instead.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "EVENTS_SCHEMA",
    "EVENTS_SPEC",
    "GROUPS_SCHEMA",
    "GROUPS_SPEC",
    "LOCKS_SCHEMA",
    "LOCKS_SPEC",
    "USERS_SCHEMA",
    "USERS_SPEC",
]

#: ``GET /groups`` projected onto declared group columns: identity, window
#: times, membership counts, and the restriction flags from the required array.
GROUPS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("name", pa.string()),
        pa.field("description", pa.string()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("updated_at", pa.timestamp("us", tz="UTC")),
        pa.field("users_count", pa.int64()),
        pa.field("place_id", pa.int64()),
        pa.field("geofence_restriction_enabled", pa.bool_()),
        pa.field("geofence_restriction_radius", pa.float64()),
        pa.field("primary_device_restriction_enabled", pa.bool_()),
        pa.field("managed_device_restriction_enabled", pa.bool_()),
        pa.field("proximity_restriction_enabled", pa.bool_()),
        pa.field("time_restriction_enabled", pa.bool_()),
        pa.field("time_restriction_time_zone", pa.string()),
        pa.field("tap_to_access_restriction_enabled", pa.bool_()),
        pa.field("login_enabled", pa.bool_()),
        pa.field("reader_restriction_enabled", pa.bool_()),
        pa.field("event_date", pa.date32()),
    ]
)

#: Windowed on ``created_at`` (immutable), partitioned by the derived
#: ``event_date``.
GROUPS_SPEC = StreamSpec(
    name="groups",
    schema=GROUPS_SCHEMA,
    partition_by=("event_date",),
)

#: ``GET /users`` projected onto declared member columns (``metadata`` is an
#: arbitrary object map and is deliberately not declared).
USERS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("name", pa.string()),
        pa.field("email", pa.string()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("updated_at", pa.timestamp("us", tz="UTC")),
        pa.field("access_enabled", pa.bool_()),
        pa.field("scim_access_enabled", pa.bool_()),
        pa.field("last_accessed_at", pa.timestamp("us", tz="UTC")),
        pa.field("notes", pa.string()),
        pa.field("organization_id", pa.int64()),
        pa.field("event_date", pa.date32()),
    ]
)

#: Windowed on ``created_at`` (immutable), partitioned by the derived
#: ``event_date``.
USERS_SPEC = StreamSpec(
    name="users",
    schema=USERS_SCHEMA,
    partition_by=("event_date",),
)

#: ``GET /locks`` (Kisi's doors) projected onto declared lock columns: the
#: required identity/state fields plus restriction flags.
LOCKS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("name", pa.string()),
        pa.field("description", pa.string()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("updated_at", pa.timestamp("us", tz="UTC")),
        pa.field("place_id", pa.int64()),
        pa.field("floor_id", pa.int64()),
        pa.field("configured", pa.bool_()),
        pa.field("online", pa.bool_()),
        pa.field("geofence_restriction_enabled", pa.bool_()),
        pa.field("geofence_restriction_radius", pa.float64()),
        pa.field("proximity_restriction_enabled", pa.bool_()),
        pa.field("time_restriction_enabled", pa.bool_()),
        pa.field("time_restriction_time_zone", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

#: Windowed on ``created_at`` (immutable), partitioned by ``event_date``.
LOCKS_SPEC = StreamSpec(
    name="locks",
    schema=LOCKS_SCHEMA,
    partition_by=("event_date",),
)

#: ``POST /event_sets`` + ``GET /event_sets/{id}`` (the documented successor
#: of the retired ``GET /events``) projected onto declared event columns; the
#: event ``uuid`` replaces the retired event ``id``.
EVENTS_SCHEMA = pa.schema(
    [
        pa.field("uuid", pa.string()),
        pa.field("type", pa.string()),
        pa.field("action", pa.string()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("success", pa.bool_()),
        pa.field("actor_type", pa.string()),
        pa.field("actor_id", pa.int64()),
        pa.field("actor_name", pa.string()),
        pa.field("actor_email", pa.string()),
        pa.field("authenticated_by_type", pa.string()),
        pa.field("authenticated_by_id", pa.int64()),
        pa.field("object_type", pa.string()),
        pa.field("object_id", pa.int64()),
        pa.field("object_name", pa.string()),
        pa.field("organization_id", pa.int64()),
        pa.field("place_id", pa.int64()),
        pa.field("message", pa.string()),
        pa.field("sequence", pa.string()),
        pa.field("error_code", pa.string()),
        pa.field("error_message", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

#: Windowed on each event's ``created_at`` (the API's own interval filter
#: field), partitioned by ``event_date``.
EVENTS_SPEC = StreamSpec(
    name="events",
    schema=EVENTS_SCHEMA,
    partition_by=("event_date",),
)
